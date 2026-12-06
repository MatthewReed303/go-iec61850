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
	"time"

	"github.com/otfabric/go-mms"

	"github.com/otfabric/go-iec61850/goose"
	"github.com/otfabric/go-iec61850/internal/obs"
	"github.com/otfabric/go-iec61850/internal/servermodel"
)

// ErrGOOSE indicates a server-side GOOSE configuration or runtime
// failure. Errors from [Server.EnableGOOSE] wrap it.
var ErrGOOSE = errors.New("iec61850: GOOSE error")

// GOOSEOptions configures [Server.EnableGOOSE].
type GOOSEOptions struct {
	// Transport sends the GOOSE frames (required). Use [goose.Open] for
	// a network interface or a [goose.Hub] port for tests.
	Transport goose.Transport

	// StartDisabled leaves GoEna false for every GoCB; clients (or
	// [GOOSEEngine.SetEnabled]) enable publishing. By default every GoCB
	// with a valid address and dataset publishes immediately.
	StartDisabled bool

	// Logger receives GOOSE diagnostics. Nil uses the server logger.
	Logger *slog.Logger

	// Metrics receives publisher counters. Nil disables metrics.
	Metrics goose.Metrics

	// TimeQuality, when non-zero, is the TimeQuality octet of T in
	// every GOOSE message, overriding the quality of
	// [ServerOptions.Clock]. Zero uses the clock's quality; the
	// default [SystemClock] gives goose.DefaultTimeQuality (clock not
	// synchronised). T itself always comes from the server's Clock.
	TimeQuality uint8
}

// GOOSEEngine publishes the GOOSE control blocks of a [Server]'s model.
//
// Every GoCB (SCL GSEControl in LLN0 with a GSE address) gets a
// [goose.Publisher]. When a dataset member changes through
// [Server.SetValue] or an MMS client write, the engine publishes a new
// state if the member values differ from the last published ones.
//
// The GoCB attributes are served over MMS under the GO functional
// constraint: GoEna, GoID and DatSet are writable (GoID and DatSet only
// while GoEna is false; every DatSet write increments ConfRev, 7-2
// 18.2.1.6, and one that would take it past 4294967295 is refused),
// all other attributes are read-only. GoID and DatSet are
// writable as in IEC 61850-7-2 Table 42, although the 8-1 Table 73
// mapping lists them read-only.
//
// A GoCB whose address is unconfigured (00-00-00-00-00-00, 8-1 Annex B)
// or not multicast, whose ConfRev is 0 (7-2 18.2.1.3) or whose dataset
// cannot be resolved has NdsCom TRUE and cannot be enabled. A GoCB with
// FixedOffs TRUE publishes the fixed-length encoding of 8-1 Annex A.3.
//
// The Transport, the Metrics, the Logger and the ServerOptions.Clock
// stamping a new state are called only by goroutines of the GoCB's
// publisher ([goose.Publisher]), never by [Server.SetValue], an MMS write
// or a control's Operate that publishes a new state, and without any
// lock of the engine or of a GoCB held: a slow transport or hook delays
// only the frames of that GoCB (which are queued, and dropped and
// counted once the queue is full), never a SetValue, an MMS request or
// another GoCB. The transport's HardwareAddr is read once, by
// [Server.EnableGOOSE]. Before v1.32.0 the goroutine that published a
// state sent its frame, under a lock of the GoCB that the next state of
// that GoCB waited for.
type GOOSEEngine struct {
	s       *Server
	t       goose.Transport
	src     goose.MAC // t.HardwareAddr(), read by EnableGOOSE
	logger  *slog.Logger
	logs    *obs.Logs // the queue of GOOSEOptions.Logger; nil: the server's
	metrics goose.Metrics
	tq      uint8

	ctx    context.Context
	cancel context.CancelFunc
	// wg holds the publishers' Run goroutines, which close their
	// publisher when Run returns, within closeCtx: stop ends closeCtx
	// when its own context ends, so that none outlives stop's bound by
	// more than the end of a wait.
	wg          goroutineGroup
	closeCtx    context.Context
	closeCancel context.CancelFunc
	// abandoned sums the Transport calls the closes of the publishers
	// stopped waiting for.
	abandoned abandonCounts

	mu    sync.RWMutex
	gocbs map[string]*gocbRuntime // key: store-key prefix "LD/LLN0$GO$name"
}

type gocbRuntime struct {
	e      *GOOSEEngine
	ldName string
	lnName string
	def    servermodel.GoCBDef
	prefix string // store key prefix "LD/LLN0$GO$name"

	// pubMu orders the states notify publishes: it is held from reading
	// the dataset values until their frame has been sent, without mu.
	pubMu sync.Mutex

	mu      sync.Mutex
	members []*servermodel.MemberNode
	keys    map[string]bool
	pub     *goose.Publisher
	stop    context.CancelFunc
	last    []*mms.Value
}

// EnableGOOSE creates the GOOSE engine and starts publishing. Call it
// after [NewServer]; [Server.Close] stops it.
func (s *Server) EnableGOOSE(opts GOOSEOptions) (*GOOSEEngine, error) {
	if opts.Transport == nil {
		return nil, fmt.Errorf("%w: nil transport", ErrGOOSE)
	}
	if s.gooseEngine != nil {
		return nil, fmt.Errorf("%w: already enabled", ErrGOOSE)
	}
	logger := s.logger
	var logs *obs.Logs
	if opts.Logger != nil {
		// Queued as the server's: the engine logs on the goroutines of
		// SetValue and of MMS writes. Server.FlushLogs flushes it too.
		logs = obs.NewLogs(opts.Logger, nil)
		logger = logs.Logger()
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &GOOSEEngine{
		s: s, t: opts.Transport, src: opts.Transport.HardwareAddr(), logger: logger, logs: logs, metrics: opts.Metrics, tq: opts.TimeQuality,
		ctx: ctx, cancel: cancel, gocbs: map[string]*gocbRuntime{},
	}
	e.closeCtx, e.closeCancel = context.WithCancel(context.Background())
	for i := range s.model.LogicalDevices {
		ld := &s.model.LogicalDevices[i]
		for j := range ld.LogicalNodes {
			ln := &ld.LogicalNodes[j]
			for k := range ln.GoCBs {
				rt := &gocbRuntime{e: e, ldName: ld.Name, lnName: ln.Name, def: ln.GoCBs[k]}
				rt.prefix = servermodel.StoreKey(ld.Name, servermodel.GoCBItemID(ln.Name, rt.def.Name))
				e.gocbs[rt.prefix] = rt
			}
		}
	}
	s.gooseEngine = e
	for _, rt := range e.sorted() {
		rt.mu.Lock()
		err := rt.resolveLocked()
		rt.mu.Unlock()
		if err != nil {
			logger.Warn("iec61850: GoCB needs commissioning", "gocbRef", rt.ref(), "error", err)
		}
		if err == nil && !opts.StartDisabled {
			if err := rt.setEnabled(true); err != nil {
				// One unusable GoCB does not stop the others: it needs
				// commissioning (7-2 18.2.1.7 NdsCom).
				logger.Warn("iec61850: GoCB cannot be enabled, needs commissioning", "gocbRef", rt.ref(), "error", err)
				s.store.Set(rt.key("NdsCom"), mms.NewBoolean(true))
			}
		}
	}
	logger.Info("iec61850: GOOSE engine enabled", "gocbs", len(e.gocbs))
	return e, nil
}

// GOOSEEngine returns the GOOSE engine, or nil if [Server.EnableGOOSE]
// has not been called.
func (s *Server) GOOSEEngine() *GOOSEEngine { return s.gooseEngine }

func (e *GOOSEEngine) sorted() []*gocbRuntime {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]*gocbRuntime, 0, len(e.gocbs))
	for _, rt := range e.gocbs {
		out = append(out, rt)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].prefix < out[j].prefix })
	return out
}

// ControlBlocks returns the references ("LD/LLN0$GO$name") of all GoCBs.
func (e *GOOSEEngine) ControlBlocks() []string {
	var out []string
	for _, rt := range e.sorted() {
		out = append(out, rt.ref())
	}
	return out
}

func (e *GOOSEEngine) lookup(ref string) (*gocbRuntime, error) {
	e.mu.RLock()
	rt := e.gocbs[ref]
	e.mu.RUnlock()
	if rt == nil {
		return nil, fmt.Errorf("%w: GoCB %q: %w", ErrGOOSE, ref, ErrNotFound)
	}
	return rt, nil
}

// Publisher returns the publisher of a GoCB ("LD/LLN0$GO$name"), or nil
// while the GoCB has never been enabled.
func (e *GOOSEEngine) Publisher(ref string) (*goose.Publisher, error) {
	rt, err := e.lookup(ref)
	if err != nil {
		return nil, err
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.pub, nil
}

// SetEnabled sets GoEna of a GoCB, exactly like an MMS client write.
func (e *GOOSEEngine) SetEnabled(ref string, enabled bool) error {
	rt, err := e.lookup(ref)
	if err != nil {
		return err
	}
	return rt.setEnabled(enabled)
}

// Stop stops all publishers. It is idempotent; [Server.Close] calls it.
// It closes the publishers ([goose.Publisher.CloseContext]) and waits for
// their goroutines, at most 5 seconds in all (see [Server.Close]): the
// frames, Metrics calls and log records still queued then are dropped and
// counted, and a Transport call that has not returned is abandoned,
// counted in [ServerStats].PublisherCallsAbandoned and, until it returns,
// PublisherCallsAbandonedRunning, and logged at Warn (since v1.36.0;
// before, Stop did not wait for the Transport, Metrics and Logger calls
// and counted none).
func (e *GOOSEEngine) Stop() {
	ctx, cancel := context.WithTimeout(context.Background(), closeTaskBudget)
	defer cancel()
	_ = e.stop(ctx)
}

// stop stops all publishers, closes them and waits for their goroutines
// until ctx ends; it then returns ctx's error.
func (e *GOOSEEngine) stop(ctx context.Context) error {
	e.cancel()
	var err error
	for _, rt := range e.sorted() {
		rt.mu.Lock()
		pub := rt.pub
		rt.mu.Unlock()
		if pub != nil {
			if cerr := e.retire(ctx, rt.ref(), pub); cerr != nil && err == nil {
				err = cerr
			}
		}
	}
	// The goroutines close their publisher too, within closeCtx: it ends
	// with ctx, and then they return without waiting.
	stopClosing := context.AfterFunc(ctx, e.closeCancel)
	defer stopClosing()
	// Those still closing when the wait ends stop waiting then.
	defer e.closeCancel()
	_, werr := e.wg.wait(ctx, false)
	return cmp.Or(err, werr)
}

// retire closes pub within ctx, keeps its counts of abandoned calls and
// logs a Transport call it stopped waiting for.
func (e *GOOSEEngine) retire(ctx context.Context, ref string, pub *goose.Publisher) error {
	err := pub.CloseContext(ctx)
	added := e.abandoned.record(pub, func() (uint64, int) {
		st := pub.State()
		return st.SendAbandoned + st.ClockAbandoned, st.SendAbandonedRunning + st.ClockAbandonedRunning
	})
	if added > 0 {
		e.logger.Warn("iec61850: GOOSE publisher closed without waiting for its Transport", "gocbRef", ref, "abandoned", added, "error", err)
	}
	return err
}

func (rt *gocbRuntime) ref() string { return rt.prefix }

func (rt *gocbRuntime) key(field string) string { return rt.prefix + "$" + field }

func (rt *gocbRuntime) get(field string) *mms.Value { return rt.e.s.store.Get(rt.key(field)) }

func (rt *gocbRuntime) str(field string) string {
	v, _ := rt.get(field).VisibleString()
	return v
}

func (rt *gocbRuntime) boolean(field string) bool {
	v, _ := rt.get(field).Bool()
	return v
}

// resolveLocked resolves the current DatSet to member layouts and sets
// NdsCom accordingly.
func (rt *gocbRuntime) resolveLocked() error {
	err := func() error {
		if !rt.def.HasAddress {
			return errors.New("no GSE address")
		}
		if rt.def.DstAddr == ([6]byte{}) {
			// 8-1 Annex B: 00-00-00-00-00-00 means "not configured".
			return errors.New("MAC-Address 00-00-00-00-00-00 (not configured)")
		}
		if rt.def.DstAddr[0]&0x01 == 0 {
			// 8-1 Table 12: the multicast bit shall be set.
			return fmt.Errorf("MAC-Address %x is not multicast", rt.def.DstAddr)
		}
		if cr, _ := rt.get("ConfRev").Uint64(); cr == 0 {
			// 7-2 18.2.1.3: GoEna TRUE shall fail while ConfRev is 0
			// (18.2.1.6: the value 0 is reserved).
			return errors.New("ConfRev 0")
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
		keys := map[string]bool{}
		for i, m := range def.Members {
			n, err := rt.e.s.model.ResolveMember(rt.ldName, m)
			if err != nil {
				return err
			}
			members[i] = n
			for _, k := range n.Keys() {
				keys[k] = true
			}
		}
		rt.members, rt.keys = members, keys
		return nil
	}()
	if err != nil {
		rt.members, rt.keys = nil, nil
	}
	rt.e.s.store.Set(rt.key("NdsCom"), mms.NewBoolean(err != nil))
	return err
}

func (rt *gocbRuntime) readValues() []*mms.Value {
	vals := make([]*mms.Value, len(rt.members))
	for i, n := range rt.members {
		vals[i] = rt.e.s.store.ReadMember(n)
	}
	return vals
}

// setEnabled implements GoEna. It logs the change after mu is released.
func (rt *gocbRuntime) setEnabled(on bool) error {
	members, changed, err := rt.enable(on, rt.e.src)
	switch {
	case !changed:
	case on:
		rt.e.logger.Info("iec61850: GoCB enabled", "gocbRef", rt.ref(), "members", members)
	default:
		rt.e.logger.Info("iec61850: GoCB disabled", "gocbRef", rt.ref())
	}
	return err
}

// enable sets GoEna under mu. It returns whether GoEna changed and the
// number of dataset members of an enabled GoCB. src is the transport
// address read by EnableGOOSE: the publisher it creates calls no
// application code (Transport, Logger) under mu.
func (rt *gocbRuntime) enable(on bool, src goose.MAC) (members int, changed bool, err error) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if on == rt.boolean("GoEna") && (rt.pub != nil) == on {
		return 0, false, nil
	}
	if !on {
		// Run returns and its goroutine closes the publisher: the close
		// waits for the Transport (bounded), never under mu.
		if rt.stop != nil {
			rt.stop()
			rt.stop = nil
		}
		rt.pub = nil
		rt.e.s.store.Set(rt.key("GoEna"), mms.NewBoolean(false))
		return 0, true, nil
	}
	if rt.boolean("NdsCom") || rt.members == nil {
		return 0, false, &mms.DataAccessError{Code: mms.DataAccessErrorTemporarilyUnavailable}
	}
	if err := rt.e.ctx.Err(); err != nil {
		return 0, false, err
	}
	cfg := goose.PublisherConfig{
		Dst:     goose.MAC(rt.def.DstAddr),
		AppID:   rt.def.AppID,
		GocbRef: rt.ref(),
		DatSet:  rt.str("DatSet"),
		GoID:    rt.str("GoID"),
		MinTime: time.Duration(rt.def.MinTime) * time.Millisecond,
		MaxTime: time.Duration(rt.def.MaxTime) * time.Millisecond,
		Values:  rt.readValues(),
		Logger:  rt.e.logger,
		Metrics: rt.e.metrics,

		Clock:     goosePublisherClock(rt.e.s.engineClock(), rt.e.tq),
		FixedOffs: rt.def.FixedOffs,
	}
	if cfg.FixedOffs {
		cfg.MemberTypes = make([]mms.TypeSpec, len(rt.members))
		for i, n := range rt.members {
			cfg.MemberTypes[i] = n.Type
		}
	}
	if cfg.MinTime > cfg.MaxTime && cfg.MaxTime > 0 {
		cfg.MinTime = cfg.MaxTime
	}
	if cr, ok := rt.get("ConfRev").Uint64(); ok {
		// ConfRev is INT32U (IEC 61850-7-2); a value past it (only
		// reachable by incrementing from 2^32-1 on a DatSet change)
		// cannot be published without wrapping.
		if cr > math.MaxUint32 {
			return 0, false, &mms.DataAccessError{Code: mms.DataAccessErrorObjectValueInvalid}
		}
		cfg.ConfRev = uint32(cr)
	}
	if rt.def.HasVLAN {
		cfg.VLAN = &goose.VLAN{Priority: rt.def.VLANPriority, ID: rt.def.VLANID}
	}
	pub, err := goose.NewPublisher(addrTransport{rt.e.t, src}, cfg)
	if err != nil {
		return 0, false, err
	}
	ctx, cancel := context.WithCancel(rt.e.ctx)
	rt.pub, rt.stop, rt.last = pub, cancel, cfg.Values
	rt.e.s.store.Set(rt.key("GoEna"), mms.NewBoolean(true))
	rt.e.wg.Go(func() {
		// The publisher is closed by a deferred call, within closeCtx,
		// also should Run end the goroutine (runtime.Goexit).
		returned := false
		defer func() {
			_ = rt.e.retire(rt.e.closeCtx, rt.ref(), pub)
			if !returned {
				rt.e.s.cb.exited("GOOSE publisher", "gocbRef", rt.ref())
			}
		}()
		_ = pub.Run(ctx)
		returned = true
	})
	return len(rt.members), true, nil
}

// notify publishes a new state for every GoCB whose dataset contains
// storeKey and whose member values changed.
func (e *GOOSEEngine) notify(storeKey string) {
	if e.ctx.Err() != nil {
		return
	}
	e.mu.RLock()
	rts := make([]*gocbRuntime, 0, len(e.gocbs))
	for _, rt := range e.gocbs {
		rts = append(rts, rt)
	}
	e.mu.RUnlock()
	for _, rt := range rts {
		if rt.tracks(storeKey) {
			rt.publishChange(storeKey)
		}
	}
}

// tracks reports whether the GoCB publishes and its dataset contains
// storeKey.
func (rt *gocbRuntime) tracks(storeKey string) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.pub != nil && rt.keys[storeKey]
}

// publishChange publishes a new state when the member values differ
// from the last published ones; it logs a failure after the locks are
// released.
func (rt *gocbRuntime) publishChange(storeKey string) {
	// ErrClosed: GoEna was set to false meanwhile.
	if err := rt.publishLocked(storeKey); err != nil && !errors.Is(err, goose.ErrClosed) {
		rt.e.logger.Warn("iec61850: GOOSE publish failed", "gocbRef", rt.ref(), "error", err)
	}
}

// publishLocked publishes under pubMu, which keeps the states in the
// order the values were read; mu is held only to read and record them.
// Publish only builds and queues the frame (goose.Publisher): no
// application code runs under pubMu.
func (rt *gocbRuntime) publishLocked(storeKey string) error {
	rt.pubMu.Lock()
	defer rt.pubMu.Unlock()
	pub, vals := rt.changedValues(storeKey)
	if pub == nil {
		return nil
	}
	if err := pub.Publish(vals); err != nil {
		return err
	}
	rt.mu.Lock()
	if rt.pub == pub {
		rt.last = vals
	}
	rt.mu.Unlock()
	return nil
}

// changedValues returns the publisher and the member values when the
// GoCB still publishes, its dataset contains storeKey and the values
// differ from the last published ones; otherwise a nil publisher.
func (rt *gocbRuntime) changedValues(storeKey string) (*goose.Publisher, []*mms.Value) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.pub != nil && rt.keys[storeKey] {
		vals := rt.readValues()
		for i := range vals {
			if !vals[i].Equal(rt.last[i]) {
				return rt.pub, vals
			}
		}
	}
	return nil, nil
}

// handleWrite processes an MMS client write to a GoCB attribute.
// handled=false means the attribute is not a GoCB attribute.
func (e *GOOSEEngine) handleWrite(storeKey string, val *mms.Value) (bool, error) {
	i := strings.LastIndex(storeKey, "$")
	if i < 0 {
		return false, nil
	}
	e.mu.RLock()
	rt := e.gocbs[storeKey[:i]]
	e.mu.RUnlock()
	if rt == nil {
		return false, nil
	}
	field := storeKey[i+1:]
	switch field {
	case "GoEna":
		on, _ := val.Bool()
		return true, rt.setEnabled(on)
	case "GoID", "DatSet":
		unusable, err := rt.writeConfig(field, storeKey, val)
		if unusable != nil {
			e.logger.Warn("iec61850: GoCB DatSet unusable", "gocbRef", rt.ref(), "error", unusable)
		}
		return true, err
	}
	return false, nil
}

// writeConfig writes GoID or DatSet under mu. unusable is why a written
// DatSet cannot be published, logged by the caller after mu is released.
func (rt *gocbRuntime) writeConfig(field, storeKey string, val *mms.Value) (unusable, err error) {
	e := rt.e
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.boolean("GoEna") {
		return nil, &mms.DataAccessError{Code: mms.DataAccessErrorTemporarilyUnavailable}
	}
	if field == "GoID" {
		e.s.store.Set(storeKey, val)
		return nil, nil
	}
	ds, _ := val.VisibleString()
	def, ln := e.s.model.FindDataSet(rt.ldName, ds)
	if def == nil {
		return nil, &mms.DataAccessError{Code: mms.DataAccessErrorObjectValueInvalid}
	}
	// 7-2 18.2.1.6: ConfRev is incremented also when DatSet is set
	// to the same value. ConfRev is INT32U: once it would pass
	// 4294967295 the write is refused, so the GoCB stays enablable.
	cr, _ := rt.get("ConfRev").Uint64()
	if cr >= math.MaxUint32 {
		return nil, &mms.DataAccessError{Code: mms.DataAccessErrorObjectValueInvalid}
	}
	// The GoCB and the PDU carry the ObjectReference of the dataset
	// (8-1 Table 73, 18.1.2.5.2), also when written by its bare
	// name.
	e.s.store.Set(storeKey, mms.NewVisibleString(servermodel.QualifiedDatSet(rt.ldName, ln.Name, def.Name)))
	e.s.store.Set(rt.key("ConfRev"), mms.NewUnsigned(cr+1))
	return rt.resolveLocked(), nil
}

// goosePublisherClock stamps T from clk with clk's quality, or with tq
// when it is non-zero (GOOSEOptions.TimeQuality).
func goosePublisherClock(clk Clock, tq uint8) func() (time.Time, uint8) {
	stamp := stampFunc(clk)
	if tq == 0 {
		return stamp
	}
	return func() (time.Time, uint8) {
		t, _ := stamp()
		return t, tq
	}
}

// addrTransport is a Transport whose HardwareAddr returns an address
// read before (by EnableGOOSE or EnableSV): a publisher created under a
// control block lock, on the goroutine of an MMS write, does not call
// the application's HardwareAddr. The GOOSE and SV transport types are
// the same type (l2.Transport).
type addrTransport struct {
	goose.Transport
	mac goose.MAC
}

func (t addrTransport) HardwareAddr() goose.MAC { return t.mac }
