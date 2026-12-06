// SPDX-License-Identifier: MIT

package goose

import (
	"context"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-iec61850/internal/obs"
	"github.com/otfabric/go-iec61850/internal/stamp"
	"github.com/otfabric/go-mms"
)

// Default retransmission parameters (IEC 61850-8-1 Annex C leaves the
// values to configuration; these match common SCL MinTime/MaxTime
// defaults).
const (
	// timeQuality is the TimeQuality of zero values (ZeroValue): no
	// flags, 10 bits of sub-second accuracy.
	timeQuality uint8 = 0x0a

	// DefaultTimeQuality is the TimeQuality octet of T when
	// PublisherConfig.TimeQuality is zero: ClockNotSynchronized (0x20,
	// 7-2 TimeQuality / 8-1 8.1.3.7) with 10 bits of sub-second
	// accuracy. The publisher cannot know whether the host clock is
	// synchronised, so it does not claim it.
	DefaultTimeQuality uint8 = 0x2a

	// MaxRefLen and MaxGoIDLen are the maximum gocbRef/datSet and goID
	// lengths (IEC 61850-8-1 18.1.2.5.2: VISIBLE-STRING up to 129 and
	// 65 octets).
	MaxRefLen  = 129
	MaxGoIDLen = 65

	// MaxRetransmission bounds MaxTime: the retransmission interval
	// stays below 60 s (IEC 61850-8-1 18.1.2.5.1 Figure 10 key 4).
	MaxRetransmission = 60 * time.Second

	DefaultMinTime = 10 * time.Millisecond
	DefaultMaxTime = 1000 * time.Millisecond
)

// PublisherConfig configures a [Publisher].
type PublisherConfig struct {
	// Dst is the destination address (required). IEC 61850-8-1
	// recommends 01-0C-CD-01-00-00..01-0C-CD-01-01-FF.
	Dst MAC

	// Src is the source address. Zero uses the transport address.
	Src MAC

	// VLAN, when non-nil, adds an 802.1Q tag.
	VLAN *VLAN

	// AppID is the GOOSE APPID.
	AppID uint16

	// GocbRef is the GoCB reference (required), e.g.
	// "IED1LD0/LLN0$GO$gcb1".
	GocbRef string

	// DatSet is the dataset reference, e.g. "IED1LD0/LLN0$ds1".
	// Required unless NdsCom is set.
	DatSet string

	// GoID is the GOOSE identifier, at most [MaxGoIDLen] octets. Empty
	// uses GocbRef (not length-checked).
	GoID string

	// ConfRev is the configuration revision.
	ConfRev uint32

	// MinTime is the interval of the first retransmission after a
	// state change. Subsequent intervals double until MaxTime.
	// Zero uses [DefaultMinTime].
	MinTime time.Duration

	// MaxTime is the heartbeat interval in the steady state. Zero uses
	// [DefaultMaxTime].
	MaxTime time.Duration

	// TimeAllowedToLive is sent in every message. Zero uses 2*MaxTime.
	// It must be at least 1 ms and greater than MaxTime (8-1 18.1.2.5.1
	// Figure 10 key 2: the retransmission time is less than the
	// timeAllowedToLive).
	TimeAllowedToLive time.Duration

	// TimeQuality is the TimeQuality octet of T. Zero uses
	// [DefaultTimeQuality] (clock not synchronised); set it (for
	// example 0x0a) when the host clock is known to be synchronised.
	TimeQuality uint8

	// FixedOffs selects the fixed-length encoding of IEC 61850-8-1
	// Annex A.3 (SCL fixedOffs="true", see [EncodePDUFixedLength]).
	FixedOffs bool

	// MemberTypes are the MMS types of the dataset members, used by
	// FixedOffs for the integer and float widths. Optional.
	MemberTypes []mms.TypeSpec

	// Test sets the goosePdu test/simulation field.
	Test bool

	// Simulation sets the Reserved1 simulation bit.
	Simulation bool

	// NdsCom sets the needs-commissioning flag.
	NdsCom bool

	// InitialStNum is the state number of the first message. Zero
	// uses 1.
	InitialStNum uint32

	// Values are the initial dataset values. When set, [Publisher.Run]
	// sends them immediately and later calls to [Publisher.Publish]
	// must keep the same number and types of members.
	Values []*mms.Value

	// Logger receives publisher diagnostics. Nil disables logging. Its
	// records are delivered off the goroutines that send (see
	// [ObservationStats]).
	Logger *slog.Logger

	// Metrics receives counters. Nil disables metrics. Its calls are
	// delivered off the goroutines that send (see [Metrics]);
	// [PublisherState] counts the same frames without application code.
	Metrics Metrics

	// ObservationQueue is the number of Metrics calls queued for the
	// goroutine that makes them; zero means [DefaultObservationQueue].
	// Negative values are invalid.
	ObservationQueue int

	// SendQueue is the number of frames that wait for the Transport
	// (see [Publisher]); zero means [DefaultSendQueue]. Negative values
	// are invalid.
	SendQueue int

	// Now, when non-nil and Clock is nil, is the source of T, with
	// TimeQuality, read as Clock is. The retransmissions are paced on the
	// host clock (time.Now, whose monotonic reading a step of the wall
	// clock does not change) whatever Now returns. Before v1.32.0 Now
	// paced the retransmissions and was called under the publisher's
	// lock, on Run's goroutine too.
	Now func() time.Time

	// Clock, when non-nil, is the source of T: the time and TimeQuality
	// octet it returns replace the host time and TimeQuality. The server's
	// GOOSE engine sets it from ServerOptions.Clock.
	//
	// Clock is never called by Publish, SetFlags, SetEnabled or Run, nor
	// under a lock: the publisher reads it on a goroutine of its own, at
	// most one call at a time, whenever its last reading is older than
	// 100 ms when a T is needed. T is that reading advanced by the host's
	// monotonic clock since it was taken. When no reading is available
	// (the first state waits at most 10 ms for the first one) or the last
	// one is older than 10 s (a Clock that blocks), T is the host time
	// with TimeQuality and ClockNotSynchronized set. A Clock that panics
	// or calls runtime.Goexit is not called again until the next
	// reading. Before v1.32.0 Clock was called under the publisher's
	// lock on the goroutine that changed the state, Run's included.
	Clock func() (t time.Time, quality uint8)
}

func (c *PublisherConfig) normalize() error {
	if c.Dst.IsZero() {
		return configErr("Dst", "destination address required")
	}
	if c.Dst[0]&0x01 == 0 {
		// 8-1 Table 12: DstAddress must be a multicast Ethernet
		// address.
		return configErr("Dst", "%s is not a multicast address", c.Dst)
	}
	if c.GocbRef == "" {
		return configErr("GocbRef", "required")
	}
	if len(c.GocbRef) > MaxRefLen || len(c.DatSet) > MaxRefLen {
		return configErr("GocbRef/DatSet", "longer than %d octets (8-1 18.1.2.5.2)", MaxRefLen)
	}
	if c.DatSet == "" && !c.NdsCom {
		return configErr("DatSet", "required unless NdsCom is set")
	}
	if c.VLAN != nil && (c.VLAN.Priority > 7 || c.VLAN.ID > 0x0fff) {
		return configErr("VLAN", "priority %d / id %d out of range", c.VLAN.Priority, c.VLAN.ID)
	}
	if c.MinTime < 0 || c.MaxTime < 0 || c.TimeAllowedToLive < 0 {
		return configErr("MinTime/MaxTime", "negative duration")
	}
	if c.MinTime == 0 {
		c.MinTime = DefaultMinTime
	}
	if c.MaxTime == 0 {
		c.MaxTime = DefaultMaxTime
	}
	if c.MinTime > c.MaxTime {
		return configErr("MinTime", "%v greater than MaxTime %v", c.MinTime, c.MaxTime)
	}
	if c.MaxTime >= MaxRetransmission {
		return configErr("MaxTime", "%v not less than %v (8-1 18.1.2.5.1)", c.MaxTime, MaxRetransmission)
	}
	if c.TimeAllowedToLive == 0 {
		c.TimeAllowedToLive = 2 * c.MaxTime
	}
	if c.TimeAllowedToLive < time.Millisecond {
		return configErr("TimeAllowedToLive", "%v below 1 ms (8-1 18.1.2.5.2: 1..2^32-1 ms)", c.TimeAllowedToLive)
	}
	if c.TimeAllowedToLive/time.Millisecond > 0xffffffff {
		return configErr("TimeAllowedToLive", "exceeds 2^32-1 ms")
	}
	if c.TimeAllowedToLive <= c.MaxTime {
		return configErr("TimeAllowedToLive", "%v not greater than MaxTime %v (8-1 18.1.2.5.1 Figure 10)", c.TimeAllowedToLive, c.MaxTime)
	}
	if len(c.GoID) > MaxGoIDLen {
		return configErr("GoID", "longer than %d octets (8-1 18.1.2.5.2)", MaxGoIDLen)
	}
	if c.GoID == "" {
		// The default GoID is the GoCB reference (8-1 Table 73), which
		// may be longer than 65 octets; it is sent as is.
		c.GoID = c.GocbRef
	}
	if c.TimeQuality == 0 {
		c.TimeQuality = DefaultTimeQuality
	}
	if c.InitialStNum == 0 {
		c.InitialStNum = 1
	}
	if c.ObservationQueue < 0 {
		return configErr("ObservationQueue", "negative")
	}
	if c.SendQueue < 0 {
		return configErr("SendQueue", "negative")
	}
	if c.SendQueue == 0 {
		c.SendQueue = DefaultSendQueue
	}
	if c.ObservationQueue == 0 {
		c.ObservationQueue = DefaultObservationQueue
	}
	return nil
}

// PublisherState is a snapshot of a publisher's sequence state.
type PublisherState struct {
	StNum, SqNum uint32
	T            time.Time // time of the last state change
	Enabled      bool
	Interval     time.Duration // current retransmission interval
	Sent         uint64        // frames sent
	SendErrors   uint64        // frames the transport rejected (or panicked on)
	SendDropped  uint64        // frames not sent: SendQueue was full, or Close

	// SendAbandoned counts the calls of the Transport's Send that a
	// [Publisher.CloseContext] (or Close) stopped waiting for at its bound;
	// it only grows. SendAbandonedRunning is how many of them have not
	// returned yet. Since v1.36.0.
	SendAbandoned        uint64
	SendAbandonedRunning int

	// ClockAbandoned counts the calls of PublisherConfig.Clock (or Now)
	// that a [Publisher.CloseContext] (or Close) stopped waiting for at
	// its bound; it only grows. ClockAbandonedRunning is how many of them
	// have not returned yet. Since v1.36.0.
	ClockAbandoned        uint64
	ClockAbandonedRunning int
}

// DefaultSendQueue is the default of PublisherConfig.SendQueue.
const DefaultSendQueue = 32

// Publisher sends one GOOSE control block's messages: a new state
// (stNum+1, sqNum 0) on every [Publisher.Publish] followed by
// retransmissions at MinTime, 2*MinTime, 4*MinTime ... up to the
// MaxTime heartbeat (IEC 61850-8-1 Annex C).
//
// A Publisher is safe for concurrent use. [Publisher.Run] drives
// retransmissions.
//
// The Transport is called by a goroutine of the publisher only, never by
// Publish, SetFlags, SetEnabled or Run, and without any lock held: a
// frame is built under the publisher's lock and queued (at most
// PublisherConfig.SendQueue frames), and the goroutine sends the queued
// frames one at a time, in the order of their states and sequence
// numbers. A Transport that blocks holds that goroutine only: Publish
// and the other state changes return without waiting for it, Run keeps
// its schedule, and a frame that finds the queue full is dropped and
// counted ([PublisherState].SendDropped); a retransmission is not built
// while a frame waits for the Transport. The goroutine runs while frames
// are queued. A Transport that panics or calls runtime.Goexit is
// counted in SendErrors and logged; the next frame is sent by a new
// goroutine. Before v1.32.0 Publish, SetFlags, SetEnabled and Run sent
// on their own goroutine and waited for the frames of the others.
//
// The Metrics and the Logger are not called by the goroutines that send
// either: their calls are queued (see [ObservationStats]). The Clock is
// read off those goroutines too (see PublisherConfig.Clock).
type Publisher struct {
	t       Transport
	obs     *observer
	logger  *slog.Logger   // queued, with the gocbRef attribute
	clock   *stamp.Sampler // nil without PublisherConfig.Clock
	gocbRef string
	errs    atomic.Uint64 // frames the transport rejected
	sender  *obs.Lane[outFrame]

	mu       sync.Mutex
	cfg      PublisherConfig
	values   []*mms.Value
	stNum    uint32
	sqNum    uint32
	tChange  time.Time
	tq       uint8 // TimeQuality of tChange
	interval time.Duration
	nextAt   time.Time
	enabled  bool
	started  bool // a first state has been sent
	sent     uint64
	spares   [][]byte // frame buffers free for reuse, at most SendQueue+1
	frame    Frame
	fx       *fixedLength // non-nil for FixedOffs

	wake      chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

// NewPublisher validates cfg and returns a publisher bound to t. It
// sends nothing until [Publisher.Run] or [Publisher.Publish] is called.
func NewPublisher(t Transport, cfg PublisherConfig) (*Publisher, error) {
	if t == nil {
		return nil, configErr("Transport", "nil transport")
	}
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	if cfg.Src.IsZero() {
		cfg.Src = t.HardwareAddr()
	}

	p := &Publisher{
		t:       t,
		gocbRef: cfg.GocbRef,
		cfg:     cfg,
		stNum:   cfg.InitialStNum - 1,
		enabled: true,
		wake:    make(chan struct{}, 1),
		closed:  make(chan struct{}),
	}
	p.obs = newObserver(cfg.Metrics, cfg.Logger, cfg.ObservationQueue, nil)
	p.logger = p.obs.log.With("gocbRef", cfg.GocbRef) // no application code: see ObservationStats
	p.clock = stampSource(cfg.Clock, cfg.Now, cfg.TimeQuality)
	// Frames are queued under p.mu, so they reach the Transport in the
	// order they were built.
	p.sender = obs.New(cfg.SendQueue, p.sendFrame, p.sendPanicked, p.sendExited)
	if cfg.FixedOffs {
		p.fx = &fixedLength{types: cfg.MemberTypes}
	}
	if cfg.Values != nil {
		p.values = cloneValues(cfg.Values)
		// Validate encodability up front.
		if _, err := p.fx.encodeAllData(p.values); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// Config returns the effective configuration (defaults applied).
func (p *Publisher) Config() PublisherConfig {
	p.mu.Lock()
	defer p.mu.Unlock()
	c := p.cfg
	c.Values = cloneValues(p.values)
	return c
}

// State returns the current sequence state.
func (p *Publisher) State() PublisherState {
	sendAbandoned, sendRunning := p.sender.CallsAbandoned()
	var clockAbandoned uint64
	var clockRunning int
	if p.clock != nil {
		clockAbandoned, clockRunning = p.clock.Abandoned()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return PublisherState{
		StNum: p.stNum, SqNum: p.sqNum, T: p.tChange, Enabled: p.enabled, Interval: p.interval,
		Sent: p.sent, SendErrors: p.errs.Load(), SendDropped: p.sender.Stats().Dropped,
		SendAbandoned: sendAbandoned, SendAbandonedRunning: sendRunning,
		ClockAbandoned: clockAbandoned, ClockAbandonedRunning: clockRunning,
	}
}

// Publish starts a new state with the given dataset values: stNum is
// incremented (rolling over to 1), sqNum reset to 0, T set to now, and
// the message queued for the Transport at once. The retransmission
// curve restarts.
//
// T increases strictly with the states: when the time sampled for a new
// state is not after the T of the state before it on the UtcTime grid
// (2^-24 s), as when two calls sample the time in the other order than
// they make their states, or the clock goes back, the new state's T is
// that T plus 2^-24 s.
//
// The number of values and their types must match the previous state
// (or PublisherConfig.Values); otherwise Publish fails with
// [ErrInvalidValue] and nothing is sent. The values are deep-copied.
//
// Publish does not wait for the Transport: an error of Send is counted
// ([PublisherState].SendErrors) and reported to the Metrics and the
// Logger. Before v1.32.0 Publish sent the frame and returned Send's
// error.
func (p *Publisher) Publish(values []*mms.Value) error {
	if err := p.checkOpen(); err != nil {
		return err
	}
	return p.publish(cloneValues(values), p.now())
}

// stampedNow is the time a new state is built at and its T.
type stampedNow struct {
	now time.Time
	t   time.Time
	tq  uint8
}

// now returns the current time and the T of a state built now. It calls
// no application code and takes no lock.
func (p *Publisher) now() stampedNow {
	n := time.Now()
	if p.clock == nil {
		return stampedNow{now: n, t: n.Round(0), tq: p.cfg.TimeQuality}
	}
	t, tq := p.clock.Now(n, true)
	return stampedNow{now: n, t: t, tq: tq}
}

// publish makes vals the new state under the lock and queues its frame.
func (p *Publisher) publish(vals []*mms.Value, now stampedNow) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.values != nil {
		if len(vals) != len(p.values) {
			return errValue("got %d values, dataset has %d members", len(vals), len(p.values))
		}
		for i := range vals {
			if !SameShape(vals[i], p.values[i]) {
				return &EncodeError{Field: "values", Index: i, Err: errValue("type differs from dataset member")}
			}
		}
	}
	if _, err := p.fx.encodeAllData(vals); err != nil {
		return err
	}
	p.values = vals
	return p.newStateLocked(now)
}

// SetFlags changes the test, simulation and needs-commissioning flags.
// The change is sent as a new state.
func (p *Publisher) SetFlags(test, simulation, ndsCom bool) error {
	if err := p.checkOpen(); err != nil {
		return err
	}
	return p.setFlags(test, simulation, ndsCom, p.now())
}

func (p *Publisher) setFlags(test, simulation, ndsCom bool, now stampedNow) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cfg.Test == test && p.cfg.Simulation == simulation && p.cfg.NdsCom == ndsCom {
		return nil
	}
	p.cfg.Test, p.cfg.Simulation, p.cfg.NdsCom = test, simulation, ndsCom
	if !p.started {
		return nil
	}
	return p.newStateLocked(now)
}

// SetEnabled starts or stops transmission (GoEna). Re-enabling queues
// the current values as a new state with stNum 1: enabling GoEna
// restarts StNum at 1 (IEC 61850-7-2 18.2.3.6). Disabling returns after
// the frames queued before it have been sent (or dropped): no frame
// follows it. It waits for the Transport only then, on the caller's
// goroutine.
func (p *Publisher) SetEnabled(enabled bool) (err error) {
	if err := p.checkOpen(); err != nil {
		return err
	}
	changed, err := p.setEnabled(enabled, p.now())
	if !changed {
		return nil
	}
	if !enabled {
		_ = p.sender.Flush(context.Background())
	}
	p.logger.Info("goose: publisher enabled changed", "enabled", enabled)
	return err
}

// setEnabled changes enabled under the lock and queues the frame of the
// new state, if any. It returns whether it changed.
func (p *Publisher) setEnabled(enabled bool, now stampedNow) (changed bool, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.enabled == enabled {
		return false, nil
	}
	p.enabled = enabled
	if enabled && p.values != nil {
		p.stNum = 0 // newStateLocked makes it 1 (7-2 18.2.3.6)
		return true, p.newStateLocked(now)
	}
	p.signal()
	return true, nil
}

// newStateLocked starts a new state built at now. Must be called with
// p.mu held.
func (p *Publisher) newStateLocked(now stampedNow) error {
	p.stNum++
	if p.stNum == 0 {
		p.stNum = 1
	}
	p.sqNum = 0
	p.tChange, p.tq = stateTime(p.tChange, now.t), now.tq
	p.started = true
	p.interval = p.cfg.MinTime
	p.nextAt = now.now.Add(p.interval)
	p.signal()
	if !p.enabled {
		return nil
	}
	return p.queueLocked(false)
}

// stateTime is the T of a new state sampled at t whose previous state has
// T prev (zero before the first state): t, or prev plus one UtcTime unit
// (2^-24 s) when t is not after prev on the UtcTime grid. The time is
// sampled before the publisher's lock is taken, so two state changes may
// sample it in the other order; T is decided under the lock, in the order
// of the states, and increases strictly with them (IEC 61850-7-2 18.2.3.5:
// T is the time of the last state change).
func stateTime(prev, t time.Time) time.Time {
	if prev.IsZero() {
		return t
	}
	if u := utcUnits(prev); utcUnits(t) <= u {
		return utcTimeOfUnits(u + 1)
	}
	return t
}

func (p *Publisher) signal() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// outFrame is a frame built under the publisher's lock and sent by the
// sender goroutine.
type outFrame struct {
	buf          []byte
	stNum, sqNum uint32
	retrans      bool
}

// queueLocked encodes the frame of the current state and queues it for
// the Transport. Must be called with p.mu held: frames are queued in the
// order they are built. A frame that finds the queue full is dropped
// (counted by the queue); its state is sent by the next retransmission.
func (p *Publisher) queueLocked(retrans bool) error {
	c := &p.cfg
	p.frame = Frame{
		Dst: c.Dst, Src: c.Src, VLAN: c.VLAN, AppID: c.AppID, Simulation: c.Simulation,
		PDU: PDU{
			GocbRef:           c.GocbRef,
			TimeAllowedToLive: talMillis(c.TimeAllowedToLive),
			DatSet:            c.DatSet,
			GoID:              c.GoID,
			T:                 p.tChange,
			TimeQuality:       p.tq,
			StNum:             p.stNum,
			SqNum:             p.sqNum,
			Test:              c.Test,
			ConfRev:           c.ConfRev,
			NdsCom:            c.NdsCom,
			AllData:           p.values,
		},
	}
	var spare []byte
	if n := len(p.spares); n > 0 {
		spare, p.spares[n-1] = p.spares[n-1], nil
		p.spares = p.spares[:n-1]
	}
	buf, err := appendFrame(spare[:0], &p.frame, p.fx)
	if err != nil {
		p.keepLocked(spare)
		return err
	}
	if !p.sender.Put(outFrame{buf: buf, stNum: p.stNum, sqNum: p.sqNum, retrans: retrans}) {
		p.keepLocked(buf) // dropped, counted by the queue
	}
	return nil
}

// keepLocked keeps buf for a later frame, unless enough are kept.
// Must be called with p.mu held.
func (p *Publisher) keepLocked(buf []byte) {
	if buf != nil && len(p.spares) <= p.cfg.SendQueue {
		p.spares = append(p.spares, buf)
	}
}

// sendFrame sends f on the sender goroutine, with no lock held, keeps
// its buffer for the next frame and queues its observations.
func (p *Publisher) sendFrame(f outFrame) {
	err := p.t.Send(f.buf)
	p.mu.Lock()
	p.keepLocked(f.buf)
	if err == nil {
		p.sent++
	}
	p.mu.Unlock()
	if err != nil {
		p.errs.Add(1)
		p.obs.sendError(p.gocbRef, err)
		p.logger.Warn("goose: send failed", "stNum", f.stNum, "sqNum", f.sqNum, "error", err)
		return
	}
	p.obs.frameSent(p.gocbRef, f.retrans)
	if p.logger.Enabled(context.Background(), slog.LevelDebug) {
		p.logger.Debug("goose: sent", "stNum", f.stNum, "sqNum", f.sqNum, "retransmission", f.retrans)
	}
}

// sendPanicked counts a Send that panicked; the sender goes on.
func (p *Publisher) sendPanicked(v any, stack []byte) {
	p.errs.Add(1)
	p.logger.Error("goose: transport panicked", "panic", v, "stack", string(stack))
}

// sendExited counts a Send that called runtime.Goexit; a new sender
// goroutine sends the next frame.
func (p *Publisher) sendExited() {
	p.errs.Add(1)
	p.logger.Error("goose: transport ended the sending goroutine (runtime.Goexit)")
}

// retransmit queues the next retransmission under the lock if it is due
// and returns the time of the following one (zero if nothing is
// scheduled). While a frame waits for the Transport no retransmission is
// built: it would repeat a state that is still to be sent; the curve
// goes on.
func (p *Publisher) retransmit(now time.Time) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.started || !p.enabled {
		return time.Time{}
	}
	if now.Before(p.nextAt) {
		return p.nextAt
	}
	if p.sender.Len() > 0 {
		p.nextAt = now.Add(p.interval)
		return p.nextAt
	}
	p.sqNum++
	if p.sqNum == 0 {
		p.sqNum = 1
	}
	p.interval *= 2
	if p.interval > p.cfg.MaxTime {
		p.interval = p.cfg.MaxTime
	}
	p.nextAt = now.Add(p.interval)
	_ = p.queueLocked(true) // the state's values were encodable when it was built
	return p.nextAt
}

// initialState queues the initial state of Run.
func (p *Publisher) initialState(now stampedNow) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.started && p.values != nil {
		_ = p.newStateLocked(now) // the values were encodable at NewPublisher
	}
}

// Run drives retransmissions until ctx is done or the publisher is
// closed; it then returns nil. If PublisherConfig.Values was set and no
// state has been published yet, Run first sends the initial state.
func (p *Publisher) Run(ctx context.Context) error {
	if err := p.checkOpen(); err != nil {
		return err
	}
	p.initialState(p.now())
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		next := p.retransmit(time.Now())
		wait := time.Hour
		if !next.IsZero() {
			wait = max(time.Until(next), 0)
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(wait)
		select {
		case <-ctx.Done():
			return nil
		case <-p.closed:
			return nil
		case <-p.wake:
		case <-timer.C:
		}
	}
}

// Close stops the publisher: Run returns and further calls fail with
// [ErrClosed]. The transport is not closed. Close is CloseContext with a
// context of [DefaultCloseTimeout].
func (p *Publisher) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultCloseTimeout)
	defer cancel()
	return p.CloseContext(ctx)
}

// CloseContext stops the publisher, as Close does, and drains it within a
// bound: it waits for the frames already queued to be sent, for a call of
// the Clock in progress and for the Metrics calls and log records already
// queued, until ctx is done and at most [DefaultCloseTimeout] in all,
// whatever ctx. It then returns nil, or ctx's error or
// context.DeadlineExceeded when it stopped waiting: the frames and
// observations still queued are dropped and counted
// ([PublisherState].SendDropped, [ObservationStats].Dropped), and a call
// of the Transport's Send or of the Clock that has not returned is
// abandoned and counted ([PublisherState].SendAbandoned and
// SendAbandonedRunning, ClockAbandoned and ClockAbandonedRunning) until it
// returns. A frame built after Close (by a Publish in progress) is
// dropped and counted.
//
// Called from the Transport's Send, a Metrics method or the Logger's
// handler, it does not wait for the call it is made from: what that
// goroutine still has queued is delivered after the call returns.
// CloseContext is safe to call more than once and from several
// goroutines; each call waits as above, and a call of application code
// is counted as abandoned once.
//
// Since v1.36.0. Before, Close did not wait: the frames and observations
// queued were delivered after it returned, and a Send or Clock call that
// did not return was counted nowhere.
func (p *Publisher) CloseContext(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, DefaultCloseTimeout)
	defer cancel()
	p.closeOnce.Do(func() {
		close(p.closed)
		p.sender.Shut()
		p.obs.shut()
	})
	err := p.sender.Close(ctx)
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

// ObservationStats returns the counts of the publisher's Metrics calls
// and log records.
func (p *Publisher) ObservationStats() ObservationStats { return p.obs.stats() }

// FlushObservations waits until the Metrics calls and log records queued
// before the call have been delivered or dropped, or until ctx is done,
// and then returns ctx's error. Called from a Metrics method or the
// Logger's handler, it does not wait for its own queue.
func (p *Publisher) FlushObservations(ctx context.Context) error { return p.obs.flush(ctx) }

func (p *Publisher) checkOpen() error {
	select {
	case <-p.closed:
		return ErrClosed
	default:
		return nil
	}
}

func cloneValues(vs []*mms.Value) []*mms.Value {
	if vs == nil {
		return nil
	}
	out := make([]*mms.Value, len(vs))
	for i, v := range vs {
		if v != nil {
			out[i] = v.Clone()
		}
	}
	return out
}

// SameShape reports whether a and b have the same MMS type and, for
// structures and arrays, recursively the same element shapes. Values
// are not compared.
func SameShape(a, b *mms.Value) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Type() != b.Type() {
		return false
	}
	switch a.Type() {
	case mms.ValueTypeStructure:
		ea, _ := a.Structure()
		eb, _ := b.Structure()
		if len(ea) != len(eb) {
			return false
		}
		for i := range ea {
			if !SameShape(ea[i], eb[i]) {
				return false
			}
		}
	case mms.ValueTypeArray:
		ea, _ := a.ArrayElements()
		eb, _ := b.ArrayElements()
		if len(ea) != len(eb) {
			return false
		}
		for i := range ea {
			if !SameShape(ea[i], eb[i]) {
				return false
			}
		}
	default:
		// Scalars: equal types are the same shape.
	}
	return true
}

// talMillis converts TimeAllowedToLive to the goosePdu
// timeAllowedToLive milliseconds. normalize already rejects values
// above 2^32-1 ms; the clamp only makes that bound visible at the
// conversion and never changes an accepted value.
func talMillis(d time.Duration) uint32 {
	return uint32(min(max(d/time.Millisecond, 0), math.MaxUint32))
}
