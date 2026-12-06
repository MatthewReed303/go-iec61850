// SPDX-License-Identifier: MIT

package iec61850

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"
	"sync"

	"github.com/otfabric/go-mms"

	"github.com/otfabric/go-iec61850/internal/obs"
	"github.com/otfabric/go-iec61850/internal/servermodel"
	"github.com/otfabric/go-iec61850/sv"
)

// ErrSV indicates a server-side Sampled Values configuration or
// runtime failure. Errors from [Server.EnableSV] wrap it.
var ErrSV = errors.New("iec61850: SV error")

// DefaultSVMaxSamplesPerSecond is the default of
// [SVOptions.MaxSamplesPerSecond]: 96000 samples/s, the highest of the
// IEC 61869-9 preferred sample rates (4800, 14400 and 96000 samples/s).
const DefaultSVMaxSamplesPerSecond = 96000

// SVOptions configures [Server.EnableSV].
type SVOptions struct {
	// Transport sends the SV frames (required). Use [sv.Open] for a
	// network interface or a [sv.Hub] port for tests.
	Transport sv.Transport

	// StartDisabled leaves SvEna false for every MSVCB; clients (or
	// [SVEngine.SetEnabled]) enable publishing. By default every MSVCB
	// with a valid address and dataset publishes immediately.
	StartDisabled bool

	// SmpSynch is the smpSynch value sent (0 none, 1 local, 2 global,
	// 5-254 PTP grandmaster). Change it at runtime with
	// [sv.Publisher.SetSmpSynch].
	SmpSynch uint8

	// NominalFrequency is the power system frequency for SmpPerPeriod
	// (default 50 Hz).
	NominalFrequency float64

	// MaxSamplesPerSecond bounds the sample rate an MMS client can
	// select through the SmpRate and SmpMod of an MSVCB, in samples per
	// second at NominalFrequency. Enabling an MSVCB (SvEna TRUE, or
	// [SVEngine.SetEnabled]) whose SmpRate and SmpMod give a higher
	// rate is refused with object-value-invalid. SmpRate and SmpMod
	// writes are not refused on their own, since a client changes them
	// one at a time. The rate configured for the MSVCB in SCL is always
	// allowed. Zero means
	// [DefaultSVMaxSamplesPerSecond]; a negative value removes the
	// bound.
	MaxSamplesPerSecond float64

	// Logger receives SV diagnostics. Nil uses the server logger.
	Logger *slog.Logger

	// Metrics receives publisher counters. Nil disables metrics.
	Metrics sv.Metrics
}

// SVEngine publishes the multicast Sampled Values control blocks of a
// [Server]'s model.
//
// Every MSVCB (SCL SampledValueControl in LLN0 with an SMV address)
// gets an [sv.Publisher] that sends the current dataset values at
// SmpRate. When a dataset member changes through [Server.SetValue] or
// an MMS client write, the next samples carry the new value. For
// waveform data, take the publisher with [SVEngine.Publisher] and feed
// it directly ([sv.Publisher.UpdateSample]).
//
// The MSVCB attributes are served over MMS under the MS functional
// constraint: SvEna, MsvID, DatSet, SmpRate, OptFlds and SmpMod are
// writable (all but SvEna only while SvEna is false; a DatSet change
// increments ConfRev); ConfRev, DstAddress and noASDU are read-only.
// A change that would take ConfRev past 4294967295 (INT32U) is refused,
// and SvEna TRUE is refused while SmpRate and SmpMod select more than
// [SVOptions.MaxSamplesPerSecond].
// Unicast SV (USVCB) is not supported.
//
// The Logger is called without any lock of the engine or of an MSVCB
// held, and the publishers call the Transport, the Metrics and the Logger
// without one: a slow transport or hook does not delay [Server.SetValue],
// an MMS write or another association.
type SVEngine struct {
	s    *Server
	opts SVOptions
	src  sv.MAC // opts.Transport.HardwareAddr(), read by EnableSV
	log  *slog.Logger
	logs *obs.Logs // the queue of SVOptions.Logger; nil: the server's

	ctx    context.Context
	cancel context.CancelFunc
	// wg holds the publishers' Run goroutines (see GOOSEEngine.wg).
	wg          goroutineGroup
	closeCtx    context.Context
	closeCancel context.CancelFunc
	// abandoned sums the Runs held by a Transport or Source that the
	// closes of the publishers stopped waiting for.
	abandoned abandonCounts

	mu    sync.RWMutex
	svcbs map[string]*svcbRuntime // key: store-key prefix "LD/LLN0$MS$name"
}

type svcbRuntime struct {
	e      *SVEngine
	ldName string
	lnName string
	def    servermodel.SvCBDef
	prefix string

	mu      sync.Mutex
	members []*servermodel.MemberNode
	layout  sv.Layout
	keys    map[string]bool
	pub     *sv.Publisher
	stop    context.CancelFunc
}

// EnableSV creates the SV engine and starts publishing. Call it after
// [NewServer]; [Server.Close] stops it.
func (s *Server) EnableSV(opts SVOptions) (*SVEngine, error) {
	if opts.Transport == nil {
		return nil, fmt.Errorf("%w: nil transport", ErrSV)
	}
	if s.svEngine != nil {
		return nil, fmt.Errorf("%w: already enabled", ErrSV)
	}
	var logs *obs.Logs
	if opts.Logger == nil {
		opts.Logger = s.logger
	} else {
		// Queued as the server's: the engine logs on the goroutines of
		// SetValue and of MMS writes. Server.FlushLogs flushes it too.
		logs = obs.NewLogs(opts.Logger, nil)
		opts.Logger = logs.Logger()
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &SVEngine{s: s, opts: opts, src: opts.Transport.HardwareAddr(), log: opts.Logger, logs: logs, ctx: ctx, cancel: cancel, svcbs: map[string]*svcbRuntime{}}
	e.closeCtx, e.closeCancel = context.WithCancel(context.Background())
	for i := range s.model.LogicalDevices {
		ld := &s.model.LogicalDevices[i]
		for j := range ld.LogicalNodes {
			ln := &ld.LogicalNodes[j]
			for k := range ln.SvCBs {
				rt := &svcbRuntime{e: e, ldName: ld.Name, lnName: ln.Name, def: ln.SvCBs[k]}
				rt.prefix = servermodel.StoreKey(ld.Name, servermodel.SvCBItemID(ln.Name, rt.def.Name))
				e.svcbs[rt.prefix] = rt
			}
		}
	}
	s.svEngine = e
	for _, rt := range e.sorted() {
		rt.mu.Lock()
		err := rt.resolveLocked()
		rt.mu.Unlock()
		if err != nil {
			e.log.Warn("iec61850: SvCB needs commissioning", "svcbRef", rt.prefix, "error", err)
			continue
		}
		if !opts.StartDisabled {
			if err := rt.setEnabled(true); err != nil {
				e.Stop()
				s.svEngine = nil
				return nil, fmt.Errorf("%w: %s: %w", ErrSV, rt.prefix, err)
			}
		}
	}
	e.log.Info("iec61850: SV engine enabled", "svcbs", len(e.svcbs))
	return e, nil
}

// SVEngine returns the SV engine, or nil if [Server.EnableSV] has not
// been called.
func (s *Server) SVEngine() *SVEngine { return s.svEngine }

func (e *SVEngine) sorted() []*svcbRuntime {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]*svcbRuntime, 0, len(e.svcbs))
	for _, rt := range e.svcbs {
		out = append(out, rt)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].prefix < out[j].prefix })
	return out
}

// ControlBlocks returns the references ("LD/LLN0$MS$name") of all
// MSVCBs.
func (e *SVEngine) ControlBlocks() []string {
	var out []string
	for _, rt := range e.sorted() {
		out = append(out, rt.prefix)
	}
	return out
}

func (e *SVEngine) lookup(ref string) (*svcbRuntime, error) {
	e.mu.RLock()
	rt := e.svcbs[ref]
	e.mu.RUnlock()
	if rt == nil {
		return nil, fmt.Errorf("%w: SvCB %q: %w", ErrSV, ref, ErrNotFound)
	}
	return rt, nil
}

// Publisher returns the publisher of an MSVCB ("LD/LLN0$MS$name"), or
// nil while it is disabled.
func (e *SVEngine) Publisher(ref string) (*sv.Publisher, error) {
	rt, err := e.lookup(ref)
	if err != nil {
		return nil, err
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.pub, nil
}

// SetEnabled sets SvEna of an MSVCB, exactly like an MMS client write.
func (e *SVEngine) SetEnabled(ref string, enabled bool) error {
	rt, err := e.lookup(ref)
	if err != nil {
		return err
	}
	return rt.setEnabled(enabled)
}

// Stop stops all publishers. It is idempotent; [Server.Close] calls it.
// It closes the publishers ([sv.Publisher.CloseContext]) and waits for
// their goroutines, at most 5 seconds in all (see [Server.Close]): a
// publisher whose Transport or Source does not return is abandoned (it
// ends when the call returns), counted in
// [ServerStats].PublisherCallsAbandoned and, until it returns,
// PublisherCallsAbandonedRunning, and logged at Warn (since v1.36.0;
// before, only logged). Before v1.32.0 Stop waited for them without a
// bound.
func (e *SVEngine) Stop() {
	ctx, cancel := context.WithTimeout(context.Background(), closeTaskBudget)
	defer cancel()
	_ = e.stop(ctx)
}

// stop stops all publishers, closes them and waits for their goroutines
// until ctx ends; it then returns ctx's error.
func (e *SVEngine) stop(ctx context.Context) error {
	e.cancel()
	e.mu.RLock()
	rts := make([]*svcbRuntime, 0, len(e.svcbs))
	for _, rt := range e.svcbs {
		rts = append(rts, rt)
	}
	e.mu.RUnlock()
	sort.Slice(rts, func(i, j int) bool { return rts[i].prefix < rts[j].prefix })
	var err error
	for _, rt := range rts {
		rt.mu.Lock()
		pub := rt.pub
		rt.mu.Unlock()
		if pub != nil {
			if cerr := e.retire(ctx, rt.prefix, pub); cerr != nil && err == nil {
				err = cerr
			}
		}
	}
	stopClosing := context.AfterFunc(ctx, e.closeCancel)
	defer stopClosing()
	// Those still closing when the wait ends stop waiting then.
	defer e.closeCancel()
	_, werr := e.wg.wait(ctx, false)
	return cmp.Or(err, werr)
}

// retire closes pub within ctx, keeps its counts of abandoned calls and
// logs a Run held by the Transport or the Source it stopped waiting for.
func (e *SVEngine) retire(ctx context.Context, ref string, pub *sv.Publisher) error {
	err := pub.CloseContext(ctx)
	added := e.abandoned.record(pub, func() (uint64, int) {
		st := pub.State()
		return st.SendAbandoned + st.ClockAbandoned, st.SendAbandonedRunning + st.ClockAbandonedRunning
	})
	if added > 0 {
		e.log.Warn("iec61850: SV publisher closed without waiting for its Transport or Source", "svcbRef", ref, "abandoned", added, "error", err)
	}
	return err
}

func (rt *svcbRuntime) key(field string) string { return rt.prefix + "$" + field }

func (rt *svcbRuntime) get(field string) *mms.Value { return rt.e.s.store.Get(rt.key(field)) }

func (rt *svcbRuntime) str(field string) string {
	v, _ := rt.get(field).VisibleString()
	return v
}

func (rt *svcbRuntime) uint(field string) uint64 {
	v, _ := rt.get(field).Uint64()
	return v
}

// resolveLocked resolves the current DatSet to member layouts.
func (rt *svcbRuntime) resolveLocked() error {
	rt.members, rt.layout, rt.keys = nil, nil, nil
	if !rt.def.HasAddress {
		return errors.New("no SMV address")
	}
	ds := rt.str("DatSet")
	if ds == "" {
		return errors.New("empty DatSet")
	}
	def, _ := rt.e.s.model.FindDataSet(rt.ldName, ds)
	if def == nil {
		return fmt.Errorf("dataset %q not found", ds)
	}
	members := make([]*servermodel.MemberNode, len(def.Members))
	var layout sv.Layout
	keys := map[string]bool{}
	for i, m := range def.Members {
		n, err := rt.e.s.model.ResolveMember(rt.ldName, m)
		if err != nil {
			return err
		}
		members[i] = n
		for _, l := range n.Leaves() {
			k, ok := sv.KindOf(l.BType)
			if !ok {
				return fmt.Errorf("member %s: basic type %q cannot be sampled", l.Key, l.BType)
			}
			layout = append(layout, k)
			keys[l.Key] = true
		}
	}
	rt.members, rt.layout, rt.keys = members, layout, keys
	return nil
}

// values returns the current leaf values of the dataset, in layout
// order.
func (rt *svcbRuntime) values() []*mms.Value {
	out := make([]*mms.Value, 0, len(rt.layout))
	for _, m := range rt.members {
		for _, l := range m.Leaves() {
			out = append(out, rt.e.s.store.ReadMember(l))
		}
	}
	return out
}

// setEnabled implements SvEna. It logs the change after mu is released.
func (rt *svcbRuntime) setEnabled(on bool) error {
	svID, leaves, changed, err := rt.enable(on, rt.e.src)
	switch {
	case !changed:
	case on:
		rt.e.log.Info("iec61850: SvCB enabled", "svcbRef", rt.prefix, "svID", svID, "leaves", leaves)
	default:
		rt.e.log.Info("iec61850: SvCB disabled", "svcbRef", rt.prefix)
	}
	return err
}

// enable sets SvEna under mu. It returns whether a publisher was started
// or SvEna set to false, and the svID and dataset leaves of a started
// publisher. src is the transport address read by EnableSV: the
// publisher it creates calls no application code (Transport, Logger,
// Clock) under mu.
func (rt *svcbRuntime) enable(on bool, src sv.MAC) (svID string, leaves int, changed bool, err error) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if !on {
		// Run returns and its goroutine closes the publisher: the close
		// is never made under mu.
		if rt.stop != nil {
			rt.stop()
			rt.stop = nil
		}
		rt.pub = nil
		rt.e.s.store.Set(rt.key("SvEna"), mms.NewBoolean(false))
		return "", 0, true, nil
	}
	if rt.pub != nil {
		return "", 0, false, nil
	}
	if rt.members == nil {
		return "", 0, false, &mms.DataAccessError{Code: mms.DataAccessErrorTemporarilyUnavailable}
	}
	if err := rt.e.ctx.Err(); err != nil {
		return "", 0, false, err
	}
	opts, _ := servermodel.SvOptFldsFromValue(rt.get("OptFlds"))
	smpMod, _ := rt.get("SmpMod").Int64()
	confRev, smpRate, noASDU := rt.uint("ConfRev"), rt.uint("SmpRate"), rt.uint("noASDU")
	// IEC 61850-7-2 MSVCB: ConfRev INT32U, SmpRate and noASDU INT16U,
	// SmpMod ENUMERATED. handleWrite keeps client writes in range; this
	// also covers values set directly in the store.
	if confRev > math.MaxUint32 || smpRate > math.MaxUint16 || noASDU > math.MaxUint16 || smpMod < 0 || smpMod > math.MaxUint16 {
		return "", 0, false, fmt.Errorf("%w: %s: ConfRev %d / SmpRate %d / SmpMod %d / noASDU %d out of range", ErrSV, rt.prefix, confRev, smpRate, smpMod, noASDU)
	}
	if !rt.rateAllowed(smpRate, smpMod) {
		return "", 0, false, fmt.Errorf("%w: %s: SmpRate %d / SmpMod %d exceeds %v samples/s: %w", ErrSV, rt.prefix, smpRate, smpMod, rt.maxRate(),
			&mms.DataAccessError{Code: mms.DataAccessErrorObjectValueInvalid})
	}
	cfg := sv.PublisherConfig{
		Dst:              sv.MAC(rt.def.DstAddr),
		AppID:            rt.def.AppID,
		SvID:             rt.str("MsvID"),
		ConfRev:          uint32(confRev),
		SmpRate:          uint16(smpRate),
		SmpMod:           sv.SmpMod(smpMod),
		NoASDU:           int(noASDU),
		NominalFrequency: rt.e.opts.NominalFrequency,
		SmpSynch:         rt.e.opts.SmpSynch,
		RefrTm:           opts.RefreshTime,
		SendSmpRate:      opts.SampleRate,
		SendSmpMod:       opts.SampleRate && smpMod != 0,
		Layout:           rt.layout,
		Logger:           rt.e.log,
		Metrics:          rt.e.opts.Metrics,
		Clock:            stampFunc(rt.e.s.engineClock()),
	}
	if opts.DataSet {
		cfg.DatSet = rt.str("DatSet")
	}
	if rt.def.HasVLAN {
		cfg.VLAN = &sv.VLAN{Priority: rt.def.VLANPriority, ID: rt.def.VLANID}
	}
	sample, err := rt.layout.Encode(nil, rt.values())
	if err != nil {
		return "", 0, false, fmt.Errorf("%w: %s: %w", ErrSV, rt.prefix, err)
	}
	cfg.Sample = sample
	pub, err := sv.NewPublisher(addrTransport{rt.e.opts.Transport, src}, cfg)
	if err != nil {
		return "", 0, false, err
	}
	ctx, cancel := context.WithCancel(rt.e.ctx)
	rt.pub, rt.stop = pub, cancel
	rt.e.s.store.Set(rt.key("SvEna"), mms.NewBoolean(true))
	rt.e.wg.Go(func() {
		// The configuration's Clock or Transport may end the goroutine
		// (runtime.Goexit): the publisher is closed by a deferred call.
		returned := false
		defer func() {
			_ = rt.e.retire(rt.e.closeCtx, rt.prefix, pub)
			if !returned {
				rt.e.s.cb.exited("SV publisher", "svcbRef", rt.prefix)
			}
		}()
		if err := pub.Run(ctx); err != nil {
			rt.e.log.Warn("iec61850: SV publisher stopped", "svcbRef", rt.prefix, "error", err)
		}
		returned = true
	})
	return cfg.SvID, len(rt.layout), true, nil
}

// maxRate returns the highest sample rate, in samples per second, a
// client may select for this MSVCB: SVOptions.MaxSamplesPerSecond (or
// its default), raised to the SCL-configured rate when that is higher.
// A negative option means no bound (+Inf).
func (rt *svcbRuntime) maxRate() float64 {
	limit := rt.e.opts.MaxSamplesPerSecond
	if limit < 0 {
		return math.Inf(1)
	}
	if limit == 0 {
		limit = DefaultSVMaxSamplesPerSecond
	}
	if rt.def.SmpRate > 0 {
		limit = max(limit, sv.SamplesPerSecond(rt.def.SmpRate, sv.SmpMod(rt.def.SmpMod), rt.e.opts.NominalFrequency))
	}
	return limit
}

// rateAllowed reports whether SmpRate smpRate in units of SmpMod
// smpMod stays within maxRate. The caller has range-checked both.
func (rt *svcbRuntime) rateAllowed(smpRate uint64, smpMod int64) bool {
	return sv.SamplesPerSecond(uint16(smpRate), sv.SmpMod(smpMod), rt.e.opts.NominalFrequency) <= rt.maxRate()
}

// notify refreshes the sample of every enabled MSVCB whose dataset
// contains storeKey.
func (e *SVEngine) notify(storeKey string) {
	if e.ctx.Err() != nil {
		return
	}
	for _, rt := range e.sorted() {
		if err := rt.update(storeKey); err != nil {
			e.log.Warn("iec61850: SV sample update failed", "svcbRef", rt.prefix, "error", err)
		}
	}
}

// update refreshes the sample under mu when the MSVCB publishes and its
// dataset contains storeKey.
func (rt *svcbRuntime) update(storeKey string) error {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.pub == nil || !rt.keys[storeKey] {
		return nil
	}
	return rt.pub.Update(rt.values())
}

// handleWrite processes an MMS client write to an MSVCB attribute.
// handled=false means the attribute is not an MSVCB attribute.
func (e *SVEngine) handleWrite(storeKey string, val *mms.Value) (bool, error) {
	i := strings.LastIndex(storeKey, "$")
	if i < 0 {
		return false, nil
	}
	e.mu.RLock()
	rt := e.svcbs[storeKey[:i]]
	e.mu.RUnlock()
	if rt == nil {
		return false, nil
	}
	field := storeKey[i+1:]
	if field == "SvEna" {
		on, _ := val.Bool()
		return true, rt.setEnabled(on)
	}
	handled, unusable, err := rt.writeConfig(field, storeKey, val)
	if unusable != nil {
		e.log.Warn("iec61850: SvCB DatSet unusable", "svcbRef", rt.prefix, "error", unusable)
	}
	return handled, err
}

// writeConfig writes an MSVCB attribute other than SvEna under mu.
// unusable is why a written DatSet cannot be published, logged by the
// caller after mu is released.
func (rt *svcbRuntime) writeConfig(field, storeKey string, val *mms.Value) (handled bool, unusable, err error) {
	e := rt.e
	invalid := &mms.DataAccessError{Code: mms.DataAccessErrorObjectValueInvalid}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.pub != nil {
		return true, nil, &mms.DataAccessError{Code: mms.DataAccessErrorTemporarilyUnavailable}
	}
	switch field {
	case "MsvID":
		if s, _ := val.VisibleString(); s == "" {
			return true, nil, invalid
		}
	case "SmpRate":
		// INT16U (IEC 61850-7-2 MSVCB SmpRate).
		// The rate it gives with SmpMod is checked when SvEna is set
		// (setEnabled): a client reconfiguring both writes them one at
		// a time, in either order.
		if r, _ := val.Uint64(); r == 0 || r > math.MaxUint16 {
			return true, nil, invalid
		}
	case "SmpMod":
		if m, _ := val.Int64(); m < 0 || m > 2 {
			return true, nil, invalid
		}
	case "OptFlds":
	case "DatSet":
		ds, _ := val.VisibleString()
		def, ln := e.s.model.FindDataSet(rt.ldName, ds)
		if def == nil {
			return true, nil, invalid
		}
		// The MSVCB and the ASDU datSet carry the IEC reference of the
		// dataset (9-2 Table 9), also when written by its bare name.
		qds := servermodel.QualifiedDatSet(rt.ldName, ln.Name, def.Name)
		if qds == rt.str("DatSet") {
			return true, nil, nil
		}
		if rt.uint("ConfRev") >= math.MaxUint32 {
			return true, nil, invalid
		}
		e.s.store.Set(storeKey, mms.NewVisibleString(qds))
		e.s.store.Set(rt.key("ConfRev"), mms.NewUnsigned(rt.uint("ConfRev")+1))
		return true, rt.resolveLocked(), nil
	default:
		return false, nil, nil
	}
	// 7-2 19.2.1.6: any change of the value of MsvID, DatSet, SmpMod,
	// SmpRate or OptFlds is counted in ConfRev.
	if !val.Equal(e.s.store.Get(storeKey)) {
		// ConfRev is INT32U: a change that would pass it is refused, so
		// the MSVCB stays enablable.
		if rt.uint("ConfRev") >= math.MaxUint32 {
			return true, nil, invalid
		}
		e.s.store.Set(rt.key("ConfRev"), mms.NewUnsigned(rt.uint("ConfRev")+1))
	}
	e.s.store.Set(storeKey, val)
	return true, nil, nil
}
