// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-iec61850/internal/oncall"
	"github.com/otfabric/go-iec61850/internal/stamp"
	"github.com/otfabric/go-mms"
)

// DefaultNominalFrequency is the nominal power system frequency used to
// convert a SmpPerPeriod sample rate into samples per second.
const DefaultNominalFrequency = 50.0

// DefaultMaxBurst is the default number of frames a late publisher sends
// back-to-back to catch up with its schedule before it skips samples.
const DefaultMaxBurst = 16

// DefaultTimeQuality is the TimeQuality octet of refrTm when
// PublisherConfig.TimeQuality is zero: ClockNotSynchronized (0x20) with
// 10 bits of sub-second accuracy (IEC 61850-8-1 Table 32), as GOOSE's
// default. The publisher cannot know whether the host clock is
// synchronised, so it does not claim it. Before v1.18.0 refrTm was sent
// with the octet 0x00.
const DefaultTimeQuality uint8 = 0x2a

// PublisherConfig configures a [Publisher].
type PublisherConfig struct {
	// Dst is the destination address (usually in 01-0C-CD-04-00-00 to
	// 01-0C-CD-04-01-FF). Src defaults to the transport address.
	Dst, Src MAC

	// VLAN, when non-nil, tags frames with 802.1Q.
	VLAN *VLAN

	// AppID is the APPID (SV range 0x4000-0x7FFF recommended).
	AppID uint16

	// Simulation sets the Reserved1 simulation bit.
	Simulation bool

	// SvID is the MsvID/UsvID (required).
	SvID string

	// DatSet is sent in every ASDU when non-empty (OptFlds dataSet).
	DatSet string

	// ConfRev is the configuration revision.
	ConfRev uint32

	// SmpRate and SmpMod define the sample rate (required, SmpRate > 0):
	// samples per nominal period (SmpPerPeriod, with NominalFrequency),
	// samples per second (SmpPerSec) or seconds per sample (SecPerSmp).
	SmpRate uint16
	SmpMod  SmpMod

	// NominalFrequency is the power system frequency in Hz for
	// SmpPerPeriod (default [DefaultNominalFrequency]).
	NominalFrequency float64

	// NoASDU is the number of samples per frame (default 1).
	NoASDU int

	// SmpSynch is the initial synchronization state. The values 3, 4
	// and 255 are reserved (9-2 Table 14) and rejected.
	SmpSynch uint8

	// Optional ASDU fields (the OptFlds of the SVCB): RefrTm sends the
	// sample time as refrTm, SendSmpRate sends smpRate, SendSmpMod sends
	// smpMod, and GmIdentity, when non-nil, is sent as gmIdentity.
	RefrTm      bool
	SendSmpRate bool
	SendSmpMod  bool
	GmIdentity  *[8]byte

	// SmpCntWrap is the smpCnt modulus. Zero means the number of samples
	// per second when that is a whole number of at most 65536 (so that,
	// with AlignSecond, smpCnt 0 falls on the second), else 65536.
	SmpCntWrap int

	// AlignSecond starts the schedule at the next full second (of the host clock)
	// with smpCnt 0, as synchronized merging units do.
	AlignSecond bool

	// Layout describes the sample for [Publisher.Update]. Optional when
	// samples are given as bytes ([Publisher.UpdateSample], Sample or
	// Source).
	Layout Layout

	// Sample is the initial sample. Nil means a zero sample of
	// Layout.Size() octets.
	Sample []byte

	// Source, when non-nil, produces every sample instead of the last
	// value given to Update: it appends the sample for info to dst and
	// returns it. It runs on the publisher goroutine and must not block.
	Source func(info SampleInfo, dst []byte) []byte

	// Disabled starts the publisher with SvEna false.
	Disabled bool

	// MaxBurst bounds catch-up after a late wake-up (default
	// [DefaultMaxBurst] frames); samples beyond it are skipped.
	MaxBurst int

	// Now, when non-nil and Clock is nil, is the source of refrTm, with
	// TimeQuality, read as Clock is. The samples are paced on the host
	// clock (time.Now, whose monotonic reading a step of the wall clock
	// does not change) whatever Now returns. Before v1.32.0 Now paced the
	// samples and was called on Run's goroutine.
	Now func() time.Time

	// TimeQuality is the TimeQuality octet of refrTm without Clock.
	// Zero uses [DefaultTimeQuality] (clock not synchronised).
	TimeQuality uint8

	// Clock, when non-nil, is the source of refrTm: the time and
	// TimeQuality octet it returns stamp the frame's last sample, and
	// earlier samples of the frame are stamped one sample period apart
	// before it. The sample schedule stays on the host clock, so a step
	// of Clock does not change the sample rate. The server's SV engine
	// sets it from ServerOptions.Clock.
	//
	// Clock is never called by Run, nor under a lock: the publisher
	// reads it on a goroutine of its own, at most one call at a time,
	// whenever its last reading is older than 100 ms when a frame is
	// stamped. A refrTm is that reading advanced by the host's monotonic
	// clock since it was taken. When no reading is available (the first
	// frame waits at most 10 ms for the first one) or the last one is
	// older than 10 s (a Clock that blocks), refrTm is the host time with
	// TimeQuality and ClockNotSynchronized set. Before v1.32.0 Clock was
	// called on Run's goroutine for every frame.
	Clock func() (t time.Time, quality uint8)

	// Logger receives diagnostics; nil disables logging. Its records are
	// delivered off Run's goroutine (see [ObservationStats]).
	Logger *slog.Logger

	// Metrics receives counters; nil disables metrics. Its calls are
	// delivered off Run's goroutine (see [Metrics]); [PublisherState]
	// counts the same frames without application code.
	Metrics Metrics

	// ObservationQueue is the number of Metrics calls queued for the
	// goroutine that makes them; zero means [DefaultObservationQueue].
	// Negative values are invalid.
	ObservationQueue int
}

// SampleInfo describes the sample a [PublisherConfig].Source produces.
type SampleInfo struct {
	// Index counts samples since Run started (0-based, not wrapped).
	Index uint64

	// SmpCnt is the sample counter sent with the sample.
	SmpCnt uint16

	// Time is the scheduled sampling instant.
	Time time.Time
}

// PublisherState is a snapshot of a publisher.
type PublisherState struct {
	Enabled  bool
	SmpSynch uint8

	// NextSmpCnt is the counter of the next sample.
	NextSmpCnt uint16

	// Samples and Frames count what was sent; Skipped counts samples
	// dropped to catch up after the publisher fell behind; Late counts
	// frames sent after their scheduled time plus one sample period;
	// SendErrors counts frames the transport rejected.
	Samples, Frames, Skipped, Late, SendErrors uint64

	// Rate is the configured rate in samples per second.
	Rate float64

	// SendAbandoned counts the Runs that a [Publisher.CloseContext] (or
	// Close) stopped waiting for at its bound, held by the Transport's
	// Send or the Source; it only grows. SendAbandonedRunning is how many
	// of them have not returned yet. Since v1.36.0.
	SendAbandoned        uint64
	SendAbandonedRunning int

	// ClockAbandoned counts the calls of PublisherConfig.Clock (or Now)
	// that a [Publisher.CloseContext] (or Close) stopped waiting for at
	// its bound; it only grows. ClockAbandonedRunning is how many of them
	// have not returned yet. Since v1.36.0.
	ClockAbandoned        uint64
	ClockAbandonedRunning int
}

// Publisher sends a Sampled Values stream at its configured rate.
// Create it with [NewPublisher], then call [Publisher.Run]. Update,
// UpdateSample and the Set methods are safe for concurrent use.
type Publisher struct {
	t      Transport
	cfg    PublisherConfig
	period float64 // ns per sample
	wrap   uint64  // smpCnt modulus, 1..65536
	noASDU uint64  // samples per frame, 1..65535 (cfg.NoASDU)
	obs    *observer
	logger *slog.Logger   // queued, with the svID attribute
	clock  *stamp.Sampler // nil without PublisherConfig.Clock

	mu       sync.Mutex
	sample   []byte
	spare    []byte
	enabled  bool
	smpSynch uint8
	sim      bool
	nextCnt  uint16
	wake     chan struct{}

	// Scratch storage of the sending goroutine.
	buf   []byte
	cur   []byte
	src   []byte
	asdus []ASDU
	offs  []int

	closed  chan struct{}
	closeMu sync.Once
	running atomic.Bool

	// run is the Run in progress, nil when none runs; self is its
	// goroutine, so that a Close called from the Transport or the Source
	// does not wait for itself. A Run that a Close stopped waiting for is
	// counted in abandoned and, until it returns, abandonedRunning.
	run              atomic.Pointer[runCall]
	self             oncall.Group
	abandoned        atomic.Uint64
	abandonedRunning atomic.Int64

	samples, frames, skipped, late, sendErrs atomic.Uint64
}

// NewPublisher validates cfg and returns a publisher on t.
func NewPublisher(t Transport, cfg PublisherConfig) (*Publisher, error) {
	if t == nil {
		return nil, configErr("Transport", "nil transport")
	}
	if cfg.SvID == "" || !isVisible(cfg.SvID) {
		return nil, configErr("SvID", "required VisibleString")
	}
	if len(cfg.SvID) > MaxIDLength {
		return nil, configErr("SvID", "%d octets, at most %d", len(cfg.SvID), MaxIDLength)
	}
	if len(cfg.DatSet) > MaxIDLength {
		return nil, configErr("DatSet", "%d octets, at most %d", len(cfg.DatSet), MaxIDLength)
	}
	if !isVisible(cfg.DatSet) {
		return nil, configErr("DatSet", "must be a VisibleString")
	}
	if cfg.SmpRate == 0 {
		return nil, configErr("SmpRate", "must be positive")
	}
	if ReservedSmpSynch(cfg.SmpSynch) {
		return nil, configErr("SmpSynch", "%d is reserved (9-2 Table 14)", cfg.SmpSynch)
	}
	if cfg.SmpMod > SecPerSmp {
		return nil, configErr("SmpMod", "unknown sample mode %d", cfg.SmpMod)
	}
	if cfg.NominalFrequency == 0 {
		cfg.NominalFrequency = DefaultNominalFrequency
	}
	if cfg.NominalFrequency < 0 || math.IsNaN(cfg.NominalFrequency) || math.IsInf(cfg.NominalFrequency, 0) {
		return nil, configErr("NominalFrequency", "invalid %v", cfg.NominalFrequency)
	}
	if cfg.NoASDU == 0 {
		cfg.NoASDU = 1
	}
	noASDU := cfg.NoASDU
	if noASDU < 0 || noASDU > 0xffff {
		return nil, configErr("NoASDU", "%d out of range", noASDU)
	}
	if cfg.VLAN != nil {
		if _, ok := cfg.VLAN.TCI(); !ok {
			return nil, configErr("VLAN", "priority %d / id %d out of range", cfg.VLAN.Priority, cfg.VLAN.ID)
		}
	}
	if err := cfg.Layout.Validate(); err != nil {
		return nil, err
	}
	if cfg.MaxBurst <= 0 {
		cfg.MaxBurst = DefaultMaxBurst
	}
	if cfg.ObservationQueue < 0 {
		return nil, configErr("ObservationQueue", "negative")
	}
	if cfg.ObservationQueue == 0 {
		cfg.ObservationQueue = DefaultObservationQueue
	}
	if cfg.TimeQuality == 0 {
		cfg.TimeQuality = DefaultTimeQuality
	}
	if cfg.Src.IsZero() {
		cfg.Src = t.HardwareAddr()
	}
	rate := SamplesPerSecond(cfg.SmpRate, cfg.SmpMod, cfg.NominalFrequency)
	wrap := cfg.SmpCntWrap
	if wrap == 0 {
		wrap = DefaultSmpCntWrap(rate)
	}
	if wrap < 1 || wrap > 65536 {
		return nil, configErr("SmpCntWrap", "%d out of range 1..65536", wrap)
	}
	sample := cfg.Sample
	if sample == nil {
		sample = make([]byte, cfg.Layout.Size())
	} else {
		sample = clone(sample)
	}
	if len(cfg.Layout) > 0 && len(sample) != cfg.Layout.Size() {
		return nil, configErr("Sample", "%d octets, layout needs %d", len(sample), cfg.Layout.Size())
	}

	p := &Publisher{
		t: t, cfg: cfg, period: 1e9 / rate, wrap: uint64(wrap), noASDU: uint64(noASDU),
		sample: sample, enabled: !cfg.Disabled, smpSynch: cfg.SmpSynch, sim: cfg.Simulation,
		wake: make(chan struct{}, 1), closed: make(chan struct{}),
	}
	p.obs = newObserver(cfg.Metrics, cfg.Logger, cfg.ObservationQueue, nil)
	p.logger = p.obs.log.With("svID", cfg.SvID) // no application code: see ObservationStats
	p.asdus = make([]ASDU, cfg.NoASDU)
	p.offs = make([]int, cfg.NoASDU+1)
	p.buf = make([]byte, 0, MaxPayload+32)
	// Check that a frame fits before Run. Neither the Source nor the
	// Clock is called here: a refrTm has the same size whatever its value.
	p.cur = append(p.cur[:0], sample...)
	src := p.cfg.Source
	p.cfg.Source = nil
	_, err := p.encodeAt(nil, 0, time.Unix(0, 0), 0, cfg.SmpSynch, cfg.Simulation)
	p.cfg.Source = src
	if err != nil {
		return nil, err
	}
	p.clock = stampSource(cfg.Clock, cfg.Now, cfg.TimeQuality)
	return p, nil
}

// SamplesPerSecond converts a sample rate to samples per second.
func SamplesPerSecond(smpRate uint16, mod SmpMod, nominalFrequency float64) float64 {
	switch mod {
	case SmpPerSec:
		return float64(smpRate)
	case SecPerSmp:
		return 1 / float64(smpRate)
	default:
		if nominalFrequency == 0 {
			nominalFrequency = DefaultNominalFrequency
		}
		return float64(smpRate) * nominalFrequency
	}
}

// DefaultSmpCntWrap returns the smpCnt modulus for a rate in samples per
// second: the rate when it is a whole number in 1..65536, else 65536.
func DefaultSmpCntWrap(rate float64) int {
	if r := math.Round(rate); r >= 1 && r <= 65536 && math.Abs(r-rate) < 1e-9 {
		return int(r)
	}
	return 65536
}

// Config returns the effective configuration.
func (p *Publisher) Config() PublisherConfig { return p.cfg }

// Update sets the sample from one MMS value per Layout leaf. The new
// sample is sent from the next scheduled sample on.
func (p *Publisher) Update(values []*mms.Value) error {
	if len(p.cfg.Layout) == 0 {
		return configErr("Layout", "Update needs a Layout; use UpdateSample")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	b, err := p.cfg.Layout.Encode(p.spare[:0], values)
	if err != nil {
		return err
	}
	p.sample, p.spare = b, p.sample
	return nil
}

// UpdateSample sets the encoded sample. With a Layout, its size must
// match. The slice is copied.
func (p *Publisher) UpdateSample(sample []byte) error {
	if len(p.cfg.Layout) > 0 && len(sample) != p.cfg.Layout.Size() {
		return errValue("sample of %d octets, layout needs %d", len(sample), p.cfg.Layout.Size())
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.spare = append(p.spare[:0], sample...)
	p.sample, p.spare = p.spare, p.sample
	return nil
}

// SetEnabled starts (SvEna true) or stops sending. When enabled again
// the schedule restarts at the current time and smpCnt continues.
func (p *Publisher) SetEnabled(enabled bool) {
	p.mu.Lock()
	p.enabled = enabled
	p.mu.Unlock()
	p.poke()
}

// ReservedSmpSynch reports whether s is a reserved smpSynch value:
// 3, 4 and 255 "Reserved values – Do not use" (9-2 Table 14).
func ReservedSmpSynch(s uint8) bool { return s == 3 || s == 4 || s == 255 }

// SetSmpSynch sets the synchronization state sent from the next frame.
// A reserved value ([ReservedSmpSynch]) is ignored and logged: the
// state is left unchanged.
func (p *Publisher) SetSmpSynch(s uint8) {
	if ReservedSmpSynch(s) {
		p.logger.Warn("sv: reserved smpSynch value ignored (9-2 Table 14)", "smpSynch", s)
		return
	}
	p.mu.Lock()
	p.smpSynch = s
	p.mu.Unlock()
}

// SetSimulation sets the simulation bit from the next frame.
func (p *Publisher) SetSimulation(sim bool) {
	p.mu.Lock()
	p.sim = sim
	p.mu.Unlock()
}

// State returns a snapshot of the publisher.
func (p *Publisher) State() PublisherState {
	var clockAbandoned uint64
	var clockRunning int
	if p.clock != nil {
		clockAbandoned, clockRunning = p.clock.Abandoned()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return PublisherState{
		Enabled: p.enabled, SmpSynch: p.smpSynch, NextSmpCnt: p.nextCnt,
		Samples: p.samples.Load(), Frames: p.frames.Load(), Skipped: p.skipped.Load(),
		Late: p.late.Load(), SendErrors: p.sendErrs.Load(), Rate: 1e9 / p.period,
		SendAbandoned: p.abandoned.Load(), SendAbandonedRunning: int(p.abandonedRunning.Load()),
		ClockAbandoned: clockAbandoned, ClockAbandonedRunning: clockRunning,
	}
}

func (p *Publisher) poke() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Close stops Run. It does not close the transport. Close is
// CloseContext with a context of [DefaultCloseTimeout].
func (p *Publisher) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultCloseTimeout)
	defer cancel()
	return p.CloseContext(ctx)
}

// CloseContext stops Run, as Close does, and drains the publisher within
// a bound: it waits for a Run in progress to return (it returns at once
// unless the Transport's Send or the Source holds it), for a call of the
// Clock in progress and for the Metrics calls and log records already
// queued, until ctx is done and at most [DefaultCloseTimeout] in all,
// whatever ctx. It then returns nil, or ctx's error or
// context.DeadlineExceeded when it stopped waiting: the observations
// still queued are dropped and counted ([ObservationStats].Dropped), and
// a Run held by the Transport or the Source, or a call of the Clock, that
// has not returned is abandoned and counted ([PublisherState].
// SendAbandoned and SendAbandonedRunning, ClockAbandoned and
// ClockAbandonedRunning) until it returns.
//
// Called from the Transport's Send or the Source, it does not wait for
// the Run it is called from; called from a Metrics method or the Logger's
// handler, it does not wait for that call's queue. CloseContext is safe
// to call more than once and from several goroutines; each call waits as
// above, and a Run is counted as abandoned once.
//
// Since v1.36.0. Before, Close did not wait: the observations queued were
// delivered after it returned, and a Send or Source call that did not
// return was counted nowhere.
func (p *Publisher) CloseContext(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, DefaultCloseTimeout)
	defer cancel()
	p.closeMu.Do(func() {
		close(p.closed)
		p.obs.shut()
	})
	var err error
	if c := p.run.Load(); c != nil {
		switch oncall.Self(oncall.Publish, &p.self) {
		case oncall.Own:
			// Called from the Transport or the Source: Run returns after.
		case oncall.Maybe:
			p.abandonRun(c)
		case oncall.Elsewhere:
			if e := oncall.Wait(ctx, c.done); e != nil {
				p.abandonRun(c)
				err = e
			}
		}
	}
	if p.clock != nil {
		if e := p.clock.Wait(ctx); e != nil && err == nil {
			err = e
		}
	}
	if e := p.obs.close(ctx); e != nil && err == nil {
		err = e
	}
	return err
}

// runCall is one call of Run.
type runCall struct {
	done chan struct{} // closed when Run has returned (or ended)

	mu        sync.Mutex
	returned  bool
	abandoned bool
}

// abandonRun counts c as abandoned, once, unless it has returned.
func (p *Publisher) abandonRun(c *runCall) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.returned || c.abandoned {
		return
	}
	c.abandoned = true
	p.abandoned.Add(1)
	p.abandonedRunning.Add(1)
}

// ObservationStats returns the counts of the publisher's Metrics calls
// and log records.
func (p *Publisher) ObservationStats() ObservationStats { return p.obs.stats() }

// FlushObservations waits until the Metrics calls and log records queued
// before the call have been delivered or dropped, or until ctx is done,
// and then returns ctx's error. Called from a Metrics method or the
// Logger's handler, it does not wait for its own queue.
func (p *Publisher) FlushObservations(ctx context.Context) error { return p.obs.flush(ctx) }

// Run sends the stream until ctx is done (returning nil) or the
// publisher is closed (returning nil). Transport errors are counted and
// logged but do not stop Run, except [ErrClosed] from the transport,
// which is returned. Run may be called only once at a time.
func (p *Publisher) Run(ctx context.Context) (err error) {
	if !p.running.CompareAndSwap(false, true) {
		return configErr("Run", "already running")
	}
	defer p.running.Store(false)
	c := &runCall{done: make(chan struct{})}
	p.run.Store(c)
	defer func() {
		// Also when the Transport or the Source ends the goroutine
		// (runtime.Goexit).
		p.run.CompareAndSwap(c, nil)
		c.mu.Lock()
		c.returned = true
		if c.abandoned {
			p.abandonedRunning.Add(-1)
		}
		c.mu.Unlock()
		close(c.done)
	}()
	oncall.Run(oncall.Publish, &p.self, func() { err = p.runLoop(ctx) })
	return err
}

// runLoop is Run's loop, on Run's goroutine inside the trampoline of
// internal/oncall.
func (p *Publisher) runLoop(ctx context.Context) error {
	select {
	case <-p.closed:
		return ErrClosed
	default:
	}
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()

	for {
		// Wait until enabled.
		for !p.isEnabled() {
			select {
			case <-ctx.Done():
				return nil
			case <-p.closed:
				return nil
			case <-p.wake:
			}
		}
		t0 := time.Now()
		if p.cfg.AlignSecond {
			t0 = t0.Truncate(time.Second).Add(time.Second)
			p.mu.Lock()
			p.nextCnt = 0
			p.mu.Unlock()
		}
		var k uint64 // next sample index relative to t0
		for p.isEnabled() {
			due := p.at(t0, k+p.noASDU-1)
			if d := time.Until(due); d > 0 {
				timer.Reset(d)
				select {
				case <-ctx.Done():
					return nil
				case <-p.closed:
					return nil
				case <-p.wake:
					timer.Stop() // Go 1.23+ timers: no stale value to drain
					continue
				case <-timer.C:
				}
			} else {
				// Behind schedule: still honour ctx and Close.
				select {
				case <-ctx.Done():
					return nil
				case <-p.closed:
					return nil
				default:
				}
			}
			now := time.Now()
			for n := 0; n < p.cfg.MaxBurst; n++ {
				last := k + p.noASDU - 1
				if p.at(t0, last).After(now) {
					break
				}
				if now.Sub(p.at(t0, last)) > time.Duration(p.period) {
					p.late.Add(1)
				}
				if err := p.sendFrame(t0, k); errors.Is(err, ErrClosed) {
					return err
				}
				k += p.noASDU
			}
			// Still behind after a full burst: skip to the present.
			if behind := p.index(t0, now); behind > k+p.noASDU {
				skip := behind - k
				skip -= skip % p.noASDU
				p.skipped.Add(skip)
				p.mu.Lock()
				p.nextCnt = nextSmpCnt(uint64(p.nextCnt)+skip, p.wrap)
				p.mu.Unlock()
				k += skip
				p.logger.Warn("sv: publisher behind schedule, samples skipped", "skipped", skip)
			}
		}
	}
}

// nextSmpCnt reduces x modulo the smpCnt wrap w (1..65536, checked by
// NewPublisher), so the result always fits the 16-bit smpCnt (INT16U
// in the IEC 61850-9-2 savPdu); the mask only makes that explicit.
func nextSmpCnt(x, w uint64) uint16 { return uint16((x % w) & 0xffff) }

func (p *Publisher) isEnabled() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.enabled
}

// at returns the scheduled time of sample k.
func (p *Publisher) at(t0 time.Time, k uint64) time.Time {
	return t0.Add(time.Duration(math.Round(float64(k) * p.period)))
}

// index returns the index of the last sample due at now.
func (p *Publisher) index(t0, now time.Time) uint64 {
	d := now.Sub(t0)
	if d < 0 {
		return 0
	}
	return uint64(float64(d) / p.period)
}

func (p *Publisher) sendFrame(t0 time.Time, k uint64) error {
	p.mu.Lock()
	cnt := p.nextCnt
	p.nextCnt = nextSmpCnt(uint64(cnt)+p.noASDU, p.wrap)
	if p.cfg.Source == nil {
		p.cur = append(p.cur[:0], p.sample...)
	}
	synch, sim := p.smpSynch, p.sim
	p.mu.Unlock()

	var err error
	p.buf, err = p.encodeAt(p.buf[:0], cnt, t0, k, synch, sim)
	if err != nil {
		p.sendErrs.Add(1)
		p.obs.sendError(p.cfg.SvID, err)
		p.logger.Warn("sv: encode failed", "error", err)
		return err
	}
	if err := p.t.Send(p.buf); err != nil {
		p.sendErrs.Add(1)
		p.obs.sendError(p.cfg.SvID, err)
		p.logger.Debug("sv: send failed", "error", err)
		return err
	}
	p.frames.Add(1)
	p.samples.Add(p.noASDU)
	p.obs.frameSent(p.cfg.SvID, p.cfg.NoASDU)
	return nil
}

// encodeAt encodes the frame of samples k..k+NoASDU-1 (smpCnt from cnt)
// into dst, reusing the publisher's scratch storage. With a Source the
// samples are produced into p.src; otherwise every ASDU carries p.cur.
// Only one goroutine may call it at a time (Run, or NewPublisher before
// Run).
func (p *Publisher) encodeAt(dst []byte, cnt uint16, t0 time.Time, k uint64, synch uint8, sim bool) ([]byte, error) {
	n := p.cfg.NoASDU
	f := Frame{Dst: p.cfg.Dst, Src: p.cfg.Src, VLAN: p.cfg.VLAN, AppID: p.cfg.AppID, Simulation: sim}
	f.PDU.ASDUs = p.asdus[:n]
	if p.cfg.Source != nil {
		p.src = p.src[:0]
	}
	// refrTm: the schedule time, or the Clock's time of the last
	// sample (read off this goroutine: see PublisherConfig.Clock).
	var wall, last time.Time
	tq := p.cfg.TimeQuality
	if p.cfg.RefrTm && p.clock != nil {
		wall, tq = p.clock.Now(time.Now(), true)
		last = p.at(t0, k+p.noASDU-1)
	}
	for i := range n {
		ti := p.at(t0, k+uint64(i))
		c := nextSmpCnt(uint64(cnt)+uint64(i), p.wrap)
		a := &f.PDU.ASDUs[i]
		*a = ASDU{SvID: p.cfg.SvID, DatSet: p.cfg.DatSet, SmpCnt: c, ConfRev: p.cfg.ConfRev, SmpSynch: synch, Sample: p.cur}
		if p.cfg.RefrTm {
			a.RefrTm, a.RefrTmQuality, a.HasRefrTm = ti, tq, true
			if p.clock != nil {
				a.RefrTm = wall.Add(ti.Sub(last))
			}
		}
		if p.cfg.SendSmpRate {
			a.SmpRate, a.HasSmpRate = p.cfg.SmpRate, true
		}
		if p.cfg.SendSmpMod {
			a.SmpMod, a.HasSmpMod = p.cfg.SmpMod, true
		}
		if p.cfg.GmIdentity != nil {
			a.GmIdentity, a.HasGmIdentity = *p.cfg.GmIdentity, true
		}
		if p.cfg.Source != nil {
			p.offs[i] = len(p.src)
			p.src = p.cfg.Source(SampleInfo{Index: k + uint64(i), SmpCnt: c, Time: ti}, p.src)
		}
	}
	if p.cfg.Source != nil {
		// Slice only after all appends: p.src may have been reallocated.
		p.offs[n] = len(p.src)
		for i := range n {
			f.PDU.ASDUs[i].Sample = p.src[p.offs[i]:p.offs[i+1]]
		}
	}
	return AppendFrame(dst, &f)
}
