// SPDX-License-Identifier: MIT

package goose

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"runtime/debug"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-iec61850/internal/callq"
	"github.com/otfabric/go-iec61850/internal/oncall"
	"github.com/otfabric/go-iec61850/internal/panicval"
	"github.com/otfabric/go-iec61850/internal/stamp"
	"github.com/otfabric/go-iec61850/l2"
	"github.com/otfabric/go-mms"
)

// EventKind classifies subscriber events.
type EventKind int

const (
	// EventMessage is an accepted, valid message. Event.NewState
	// reports whether it starts a new state (stNum changed).
	EventMessage EventKind = iota + 1

	// EventTimeout reports that TimeAllowedToLive elapsed without a
	// message.
	EventTimeout

	// EventStNumGap reports that one or more state changes were missed
	// (stNum advanced by more than one). The message itself is also
	// delivered as EventMessage.
	EventStNumGap

	// EventSqNumGap reports missed retransmissions within a state (or a
	// new state that did not start at sqNum 0). The message is also
	// delivered.
	EventSqNumGap

	// EventDuplicate reports a repeated stNum/sqNum pair. The message
	// is not delivered.
	EventDuplicate

	// EventOutOfOrder reports a message older than the last accepted
	// one. The message is not delivered, and it neither refreshes the
	// stream's TimeAllowedToLive supervision nor sets its status (since
	// v1.36.0; before, it did both and the status stayed
	// [StatusOK]).
	EventOutOfOrder

	// EventRestart reports that the publisher restarted: stNum went
	// back to 0 or 1, or stNum/sqNum did not advance, and T is after
	// that of the last accepted state. The message is also delivered.
	// With an older or equal T such a message is [EventOutOfOrder] while
	// the TimeAllowedToLive of the last accepted message runs: a
	// publisher's T must not go back across a restart (IEC 61850-7-2
	// 18.2.3.5). One whose T does go back (a clock that restarts at the
	// same or an earlier time) is taken for restarted once that
	// TimeAllowedToLive has passed: its frames are out of order until
	// then, the stream reaches [StatusTimeout] ([EventTimeout]), and its
	// next message with a lower stNum, or a lower sqNum of the same
	// stNum, is a restart (since v1.36.0; before, its frames were out of
	// order until its stNum passed the last accepted one, and the status
	// stayed [StatusOK]).
	EventRestart

	// EventInvalid reports a message that failed validation; Event.Err
	// is a [*ValidationError]. The message is not delivered.
	EventInvalid

	// EventSupervision reports a change of Event.State.Status.
	EventSupervision
)

var eventKindNames = map[EventKind]string{
	EventMessage: "message", EventTimeout: "timeout", EventStNumGap: "stnum-gap",
	EventSqNumGap: "sqnum-gap", EventDuplicate: "duplicate", EventOutOfOrder: "out-of-order",
	EventRestart: "restart", EventInvalid: "invalid", EventSupervision: "supervision",
}

func (k EventKind) String() string {
	if s, ok := eventKindNames[k]; ok {
		return s
	}
	return "EventKind(" + strconv.Itoa(int(k)) + ")"
}

// Status is the supervision status of a GOOSE stream.
type Status int

const (
	// StatusWaiting means no message has been received yet.
	StatusWaiting Status = iota

	// StatusOK means valid messages are received within
	// TimeAllowedToLive.
	StatusOK

	// StatusTimeout means TimeAllowedToLive elapsed without a message.
	StatusTimeout

	// StatusInvalid means the last message failed validation (confRev,
	// datSet, goID or member layout).
	StatusInvalid

	// StatusNeedsCommissioning means the last message had ndsCom set.
	StatusNeedsCommissioning
)

func (s Status) String() string {
	switch s {
	case StatusWaiting:
		return "waiting"
	case StatusOK:
		return "ok"
	case StatusTimeout:
		return "timeout"
	case StatusInvalid:
		return "invalid"
	case StatusNeedsCommissioning:
		return "ndscom"
	default:
		return "Status(" + strconv.Itoa(int(s)) + ")"
	}
}

// StreamKey identifies one received GOOSE stream.
type StreamKey struct {
	Src     MAC
	AppID   uint16
	GocbRef string
}

// Supervision is the supervision state of one stream, modelled on the
// LGOS logical node (IEC 61850-7-4).
type Supervision struct {
	Stream StreamKey
	Status Status

	// St is true while the subscription is valid (LGOS.St).
	St bool

	// SimSt is true when simulated messages are being accepted
	// (LGOS.SimSt).
	SimSt bool

	// NdsCom mirrors the last received ndsCom flag (LGOS.NdsCom).
	NdsCom bool

	// LastStNum and LastSqNum are the sequence numbers of the last
	// accepted message (LGOS.LastStNum).
	LastStNum, LastSqNum uint32

	// ConfRevNum is the expected configuration revision
	// (LGOS.ConfRevNum); RxConfRevNum is the last received one
	// (LGOS.RxConfRevNum).
	ConfRevNum, RxConfRevNum uint32

	// LastRx is the time of the last received message and
	// TimeAllowedToLive the TAL it carried.
	LastRx            time.Time
	TimeAllowedToLive time.Duration

	// LastErr is the last validation error, if any.
	LastErr error

	// Counters.
	Messages, StateChanges, Duplicates, OutOfOrder, StNumGaps, SqNumGaps,
	Restarts, Timeouts, Invalid, DroppedEvents uint64
}

// Event is delivered to a subscription's handler or channel.
type Event struct {
	Kind EventKind

	// Received is the local receive time (or the expiry time for
	// EventTimeout).
	Received time.Time

	// Frame is the received frame; nil for EventTimeout and for
	// EventSupervision events caused by a timeout.
	Frame *Frame

	// NewState is true for an EventMessage that starts a new state.
	NewState bool

	// PrevStNum and PrevSqNum are the sequence numbers of the previously
	// accepted message.
	PrevStNum, PrevSqNum uint32

	// State is the supervision snapshot after processing.
	State Supervision

	// Err is the validation error for EventInvalid.
	Err error

	// LostBefore is the number of events of this stream that the
	// subscription's queue dropped right before this one because it was
	// full (counted in Supervision.DroppedEvents). Zero when none was
	// lost. A GOOSE message carries the whole data set, so the next
	// EventMessage after a loss carries the publisher's current state:
	// with OnlyStateChanges, the first message after a loss is delivered
	// even when it is a retransmission (NewState false), so that the
	// application does not keep a state it missed the change of.
	LostBefore uint64
}

// SubscriptionConfig selects and validates GOOSE messages.
//
// Filters with a zero value match everything; a subscription without
// any filter receives every GOOSE frame (monitor mode). Validation
// fields with a zero value are not checked.
type SubscriptionConfig struct {
	// Dst filters on the destination address.
	Dst MAC

	// AppIDs filters on any of the listed APPIDs.
	AppIDs []uint16

	// GocbRef filters on the GoCB reference.
	GocbRef string

	// Src filters on the source address.
	Src MAC

	// DatSet, GoID and ConfRev are the expected values.
	DatSet  string
	GoID    string
	ConfRev uint32

	// Members, when non-nil, is the expected dataset layout: the
	// number of entries and the MMS type of each.
	Members []mms.TypeSpec

	// AcceptSimulation corresponds to LPHD.Sim: when false, frames with
	// the simulation bit are ignored; when true they are accepted and,
	// once one is seen on a stream, non-simulated frames of that
	// stream are ignored.
	AcceptSimulation bool

	// OnlyStateChanges delivers EventMessage only for new states;
	// retransmissions still feed supervision. After the queue dropped
	// an event of a stream, its next message is delivered all the same
	// (see Event.LostBefore).
	OnlyStateChanges bool

	// Handler, when non-nil, is called for every event on a dedicated
	// goroutine, in order. Otherwise events are read from
	// [Subscription.Events]. A call that does not return normally is
	// recovered: it is logged at error level with its stack and counted
	// in SubscriptionCounters.CallbacksRecovered, and the Handler is
	// called with the next event.
	Handler func(Event)

	// QueueSize bounds the event queue (default 256). The receiving
	// goroutine never waits for it: when it is full, the event is
	// dropped, counted in Supervision.DroppedEvents, reported to
	// Metrics.Event and logged, and the next event of the stream that is
	// queued carries the number dropped in Event.LostBefore.
	QueueSize int

	// MaxStreams bounds the streams the subscription supervises; zero
	// means [DefaultMaxStreams]. While the subscription supervises
	// MaxStreams streams, a frame of a stream it has not seen is
	// dropped: it is counted in SubscriptionCounters.StreamsRefused and
	// reported to Metrics.FrameDropped with the reason "streams". A
	// stream seen once keeps its entry until the subscription is closed;
	// no stream is replaced by a new one. A simulated frame dropped
	// because AcceptSimulation is false creates no stream.
	MaxStreams int
}

// DefaultMaxStreams is the default of SubscriptionConfig.MaxStreams. A
// subscription without filters (monitor mode) sees every GOOSE stream
// of its network; the largest substations publish a few thousand
// streams in all, so the default is above that, and it bounds the
// supervision state a subscription keeps for streams it never asked for.
const DefaultMaxStreams = 4096

// SubscriptionCounters are the counters of a subscription as a whole;
// [Supervision] has those of each stream.
type SubscriptionCounters struct {
	// StreamsRefused counts frames dropped because they belong to a
	// stream not seen before while the subscription supervises
	// MaxStreams streams.
	StreamsRefused uint64

	// CallbacksRecovered counts events whose Handler call did not
	// return normally. Each is logged at error level with its stack;
	// the Handler goes on receiving the following events.
	CallbacksRecovered uint64

	// CloseAbandoned counts the [Subscription.CloseContext] calls that
	// returned while the Handler's goroutine still ran: at their context,
	// at DefaultCloseTimeout, or called from the Handler of another
	// subscription while this one's Handler ran, which they do not wait
	// for. It only grows.
	CloseAbandoned uint64
}

// SubscriberConfig configures a [Subscriber].
type SubscriberConfig struct {
	// Limits bounds decoding (zero uses [DefaultLimits]).
	Limits Limits

	// Logger receives diagnostics. Nil disables logging. Its records
	// are delivered off the receiving goroutine and the supervision
	// timers (see [ObservationStats]).
	Logger *slog.Logger

	// Metrics receives counters. Nil disables metrics. Its calls are
	// delivered off the receiving goroutine and the supervision timers
	// (see [Metrics]); [Subscriber.Counters] counts the same frames
	// without application code.
	Metrics Metrics

	// ObservationQueue is the number of Metrics calls queued for the
	// goroutine that makes them; zero means [DefaultObservationQueue].
	// Negative values are invalid.
	ObservationQueue int

	// OnDecodeError, when non-nil, is called with frames that are not
	// valid GOOSE (non-GOOSE EtherTypes are ignored silently).
	//
	// A call of OnDecodeError or of a Metrics method that does not
	// return normally is recovered: it is logged at error level with its
	// stack and counted in [Subscriber.CallbacksRecovered], and the
	// subscriber goes on.
	OnDecodeError func(raw []byte, err error)

	// DecodeErrorQueue is the number of OnDecodeError calls queued for
	// the subscriber's goroutine that makes them; zero means
	// [DefaultDecodeErrorQueue]. OnDecodeError is never called on the
	// goroutine that received the frame (Run's): the calls are queued
	// and made one at a time in the order of the frames; one that
	// arrives while the queue is full is dropped and counted in
	// [Subscriber.DecodeErrorsDropped]. raw is a copy that the call
	// owns. The goroutine is started for a queued call and ends when the
	// queue is empty. Close stops the calls: no call is queued after it,
	// and it waits for the calls queued before it (bounded as Close is;
	// called from OnDecodeError it does not wait), so that none runs
	// after Close returns unless the wait was abandoned (counted in
	// [Subscriber.DecodeErrorsAbandoned]). A call that calls
	// runtime.Goexit is counted in [Subscriber.CallbacksRecovered] and
	// the next call runs on a new goroutine. Negative values are invalid.
	//
	// Before v1.31.0 zero called OnDecodeError on the receiving
	// goroutine; no value does now. With a positive value, Close did not
	// wait for the calls.
	DecodeErrorQueue int

	// Now, when non-nil, is the source of the receive times
	// (Event.Received, Supervision.LastRx); nil uses the host clock
	// (time.Now). timeAllowedToLive is supervised on the Go runtime's
	// monotonic clock whatever Now returns.
	//
	// Now is never called on the receiving goroutine or a supervision
	// timer: the subscriber reads it on a goroutine of its own, at most
	// one call at a time, whenever its last reading is older than 100
	// ms when a frame is received. A receive time is that reading
	// advanced by the host's monotonic clock since it was taken; before
	// the first reading, or when the last one is older than 10 s (a Now
	// that blocks), it is the host time. Before v1.32.0 Now was called on
	// the receiving goroutine for every frame and on the timers.
	Now func() time.Time
}

// Subscriber receives GOOSE frames from a transport and dispatches them
// to subscriptions.
type Subscriber struct {
	t      Transport
	cfg    SubscriberConfig
	logger *slog.Logger // queued: see ObservationStats
	obs    *observer
	clock  *stamp.Sampler // of SubscriberConfig.Now; nil: the host clock

	// The library's counters (Counters).
	received, droppedDecode, droppedSimulation, droppedFiltered, droppedStreams,
	events, eventsDropped atomic.Uint64

	mu     sync.RWMutex
	subs   []*Subscription
	closed bool

	// recovered counts OnDecodeError and Metrics calls that did not
	// return normally.
	recovered atomic.Uint64

	// decodeErrs queues the OnDecodeError calls.
	decodeErrs *callq.Queue
}

// DefaultDecodeErrorQueue is the default of
// SubscriberConfig.DecodeErrorQueue. Each queued call holds a copy of
// its frame, so the queue holds at most this many frames of the size the
// transport delivers (about 96 KiB of 1522-octet frames).
const DefaultDecodeErrorQueue = 64

// NewSubscriber returns a subscriber reading from t. Call
// [Subscriber.Run] to start receiving.
func NewSubscriber(t Transport, cfg SubscriberConfig) (*Subscriber, error) {
	if t == nil {
		return nil, configErr("Transport", "nil transport")
	}
	if cfg.Limits.MaxDepth <= 0 {
		cfg.Limits.MaxDepth = DefaultLimits.MaxDepth
	}
	if cfg.Limits.MaxElements <= 0 {
		cfg.Limits.MaxElements = DefaultLimits.MaxElements
	}
	if cfg.DecodeErrorQueue < 0 {
		return nil, configErr("DecodeErrorQueue", "negative")
	}
	if cfg.ObservationQueue < 0 {
		return nil, configErr("ObservationQueue", "negative")
	}
	if cfg.DecodeErrorQueue == 0 {
		cfg.DecodeErrorQueue = DefaultDecodeErrorQueue
	}
	if cfg.ObservationQueue == 0 {
		cfg.ObservationQueue = DefaultObservationQueue
	}
	s := &Subscriber{t: t, cfg: cfg}
	s.obs = newObserver(cfg.Metrics, cfg.Logger, cfg.ObservationQueue, &s.recovered)
	s.logger = s.obs.log
	if cfg.Now != nil {
		s.clock = stamp.NewTime(cfg.Now)
	}
	s.decodeErrs = callq.New(cfg.DecodeErrorQueue, nil)
	return s, nil
}

// CallbacksRecovered returns the number of OnDecodeError and Metrics
// calls of the subscriber that did not return normally.
func (s *Subscriber) CallbacksRecovered() uint64 { return s.recovered.Load() }

// SubscriberCounters are the subscriber's own counts of the frames it
// handled and the events of its subscriptions. They are kept on the
// receiving goroutine without application code, and count what
// [Metrics] is told, whether or not a Metrics is configured or its calls
// were dropped.
type SubscriberCounters struct {
	// Received counts the decoded frames that matched at least one
	// subscription (Metrics.FrameReceived).
	Received uint64

	// DroppedDecode, DroppedSimulation, DroppedFiltered and
	// DroppedStreams count the frames dropped for the reasons
	// Metrics.FrameDropped reports as "decode", "simulation",
	// "filtered" and "streams".
	DroppedDecode, DroppedSimulation, DroppedFiltered, DroppedStreams uint64

	// Events counts the events of the subscriptions (Metrics.Event);
	// EventsDropped those dropped because the event queue was full.
	Events, EventsDropped uint64

	// ClockAbandoned counts the calls of SubscriberConfig.Now that a
	// Close stopped waiting for at its bound; it only grows.
	// ClockAbandonedRunning is how many of them have not returned yet.
	// Since v1.36.0.
	ClockAbandoned        uint64
	ClockAbandonedRunning int
}

// Counters returns the subscriber's counters.
func (s *Subscriber) Counters() SubscriberCounters {
	c := SubscriberCounters{
		Received: s.received.Load(), DroppedDecode: s.droppedDecode.Load(), DroppedSimulation: s.droppedSimulation.Load(),
		DroppedFiltered: s.droppedFiltered.Load(), DroppedStreams: s.droppedStreams.Load(),
		Events: s.events.Load(), EventsDropped: s.eventsDropped.Load(),
	}
	if s.clock != nil {
		c.ClockAbandoned, c.ClockAbandonedRunning = s.clock.Abandoned()
	}
	return c
}

// ObservationStats returns the counts of the subscriber's Metrics calls
// and log records.
func (s *Subscriber) ObservationStats() ObservationStats { return s.obs.stats() }

// FlushObservations waits until the Metrics calls and log records queued
// before the call have been delivered or dropped, or until ctx is done,
// and then returns ctx's error. Called from a Metrics method or the
// Logger's handler, it does not wait for its own queue.
func (s *Subscriber) FlushObservations(ctx context.Context) error { return s.obs.flush(ctx) }

// now returns the receive time: the host time, or the time of
// SubscriberConfig.Now read off this goroutine.
func (s *Subscriber) now() time.Time {
	n := time.Now()
	if s.clock == nil {
		return n
	}
	t, _ := s.clock.Now(n, false)
	return t
}

// dropped counts a frame dropped for reason and reports it to Metrics.
func (s *Subscriber) dropped(reason string) {
	switch reason {
	case reasonDecode:
		s.droppedDecode.Add(1)
	case reasonSimulation:
		s.droppedSimulation.Add(1)
	case reasonFiltered:
		s.droppedFiltered.Add(1)
	case reasonStreams:
		s.droppedStreams.Add(1)
	}
	s.obs.frameDropped(reason)
}

// The reasons of Metrics.FrameDropped.
const (
	reasonDecode     = "decode"
	reasonSimulation = "simulation"
	reasonFiltered   = "filtered"
	reasonStreams    = "streams"
)

// Subscribe adds a subscription.
func (s *Subscriber) Subscribe(cfg SubscriptionConfig) (*Subscription, error) {
	if cfg.QueueSize < 0 {
		return nil, configErr("QueueSize", "negative")
	}
	if cfg.QueueSize == 0 {
		cfg.QueueSize = 256
	}
	if cfg.MaxStreams < 0 {
		return nil, configErr("MaxStreams", "negative")
	}
	if cfg.MaxStreams == 0 {
		cfg.MaxStreams = DefaultMaxStreams
	}
	cfg.AppIDs = slices.Clone(cfg.AppIDs)
	cfg.Members = slices.Clone(cfg.Members)
	sub := &Subscription{
		s:       s,
		cfg:     cfg,
		streams: map[StreamKey]*stream{},
		events:  make(chan Event, cfg.QueueSize),
		done:    make(chan struct{}),
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	s.subs = append(s.subs, sub)
	s.mu.Unlock()
	if cfg.Handler != nil {
		sub.handlerDone = make(chan struct{})
		sub.wg.Go(sub.runHandler)
	}
	s.logger.Info("goose: subscription created", "gocbRef", cfg.GocbRef, "dst", cfg.Dst.String(), "appIDs", cfg.AppIDs)
	return sub, nil
}

// Run receives frames until ctx is done or the transport is closed (both
// return nil), or the transport fails. [Subscriber.Close] closes the
// subscriptions and does not stop Run: end it with ctx or by closing the
// transport.
func (s *Subscriber) Run(ctx context.Context) error {
	sr, _ := s.t.(l2.SourceReceiver)
	for {
		raw, from, err := s.recv(ctx, sr)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrClosed) {
				return nil //nolint:nilerr // cancellation and Close are a normal stop
			}
			return err
		}
		s.HandleFrameFrom(raw, from)
	}
}

// recv receives from sr when the transport reports senders, from the
// transport otherwise.
func (s *Subscriber) recv(ctx context.Context, sr l2.SourceReceiver) ([]byte, netip.AddrPort, error) {
	if sr != nil {
		return sr.RecvFrom(ctx)
	}
	raw, err := s.t.Recv(ctx)
	return raw, netip.AddrPort{}, err
}

// HandleFrame decodes and dispatches one raw Ethernet frame. Run calls
// it for every received frame; it is exported for callers that own the
// receive loop.
func (s *Subscriber) HandleFrame(raw []byte) { s.HandleFrameFrom(raw, netip.AddrPort{}) }

// HandleFrameFrom is [Subscriber.HandleFrame] for a frame received from
// the network address from, which is reported as Frame.From. Run calls
// it when the transport is an [l2.SourceReceiver].
func (s *Subscriber) HandleFrameFrom(raw []byte, from netip.AddrPort) {
	now := s.now()
	f, err := DecodeWithLimits(raw, s.cfg.Limits)
	if err != nil {
		if errors.Is(err, ErrNotGOOSE) {
			return
		}
		s.dropped(reasonDecode)
		s.logger.Debug("goose: decode failed", "error", err)
		if s.cfg.OnDecodeError != nil {
			s.callOnDecodeError(raw, err)
		}
		return
	}
	f.From = from
	s.mu.RLock()
	subs := s.subs
	s.mu.RUnlock()
	matched := false
	for _, sub := range subs {
		if sub.matches(f) {
			matched = true
			sub.process(f, now)
		}
	}
	if matched {
		s.received.Add(1)
		s.obs.frameReceived(f.PDU.GocbRef)
	} else {
		s.dropped(reasonFiltered)
	}
}

// Close closes all subscriptions. The transport is not closed; Run
// returns when the transport is closed or its context is cancelled.
// Close may be called from a Handler: see [Subscription.Close].
//
// Close waits for the Handlers' goroutines, the OnDecodeError calls, a
// call of SubscriberConfig.Now in progress (since v1.36.0) and the
// Metrics calls and log records queued before it at most
// [DefaultCloseTimeout] in all, as [Subscriber.CloseContext] does with a
// context of that timeout, and then returns [context.DeadlineExceeded].
func (s *Subscriber) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultCloseTimeout)
	defer cancel()
	return s.CloseContext(ctx)
}

// CloseContext is [Subscriber.Close] with a bound on the waits for the
// Handlers: it closes every subscription as
// [Subscription.CloseContext] does, stops the OnDecodeError calls (see
// [SubscriberConfig.DecodeErrorQueue]) and the observations (see
// [ObservationStats]), waits for the Handlers' goroutines, the
// OnDecodeError calls, a call of SubscriberConfig.Now in progress and the
// observations queued only until ctx is done, and then returns ctx's
// error. Observations still queued then are dropped and counted in
// ObservationStats; those of frames handled after Close are dropped and
// counted too; a call of Now that has not returned is counted in
// [SubscriberCounters].ClockAbandoned (since v1.36.0). Called from a Metrics method or the
// Logger's handler, it does not wait for that call's queue.
func (s *Subscriber) CloseContext(ctx context.Context) error {
	s.mu.Lock()
	subs := s.subs
	s.subs = nil
	s.closed = true
	s.mu.Unlock()
	s.decodeErrs.Close()
	var err error
	for _, sub := range subs {
		if e := sub.CloseContext(ctx); e != nil && err == nil {
			err = e
		}
	}
	if e := s.decodeErrs.Wait(ctx); e != nil && err == nil {
		err = e
	}
	if s.clock != nil {
		if e := s.clock.Wait(ctx); e != nil && err == nil {
			err = e
		}
	}
	if e := s.obs.close(ctx); e != nil && err == nil {
		err = e
	}
	return err
}

func (s *Subscriber) remove(sub *Subscription) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subs = slices.DeleteFunc(slices.Clone(s.subs), func(x *Subscription) bool { return x == sub })
}

// Subscription is one set of filters with per-stream supervision.
type Subscription struct {
	s   *Subscriber
	cfg SubscriptionConfig

	mu      sync.Mutex
	streams map[StreamKey]*stream
	closed  bool
	// refused counts frames of new streams dropped at MaxStreams;
	// refusedLogged records that the first one was logged.
	refused       uint64
	refusedLogged bool
	// recovered counts Handler calls that did not return normally.
	recovered atomic.Uint64

	events    chan Event
	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
	// handler is the goroutine that calls the Handler, so that a Close
	// called from the Handler does not wait for itself.
	handler oncall.Group
	// handlerDone is closed when the Handler's goroutine has ended after
	// the event channel was closed; nil without a Handler.
	handlerDone chan struct{}
	// closeAbandoned counts CloseContext calls that stopped waiting.
	closeAbandoned atomic.Uint64
}

type stream struct {
	sup      Supervision
	have     bool // a message has been accepted
	timer    *time.Timer
	gen      uint64
	simSeen  bool
	lastT    time.Time // T of the last accepted message
	lastSent Status    // last status reported via EventSupervision
	// lost counts the events of this stream dropped since the last one
	// queued; the next queued event announces them (Event.LostBefore).
	lost uint64
}

// Events returns the event channel. It is closed by
// [Subscription.Close]. When a Handler is configured the channel is
// drained internally and must not be read.
func (sub *Subscription) Events() <-chan Event { return sub.events }

// Supervision returns a snapshot of every stream seen so far, ordered by
// gocbRef then source address.
func (sub *Subscription) Supervision() []Supervision {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	out := make([]Supervision, 0, len(sub.streams))
	for _, st := range sub.streams {
		out = append(out, st.sup)
	}
	slices.SortFunc(out, func(a, b Supervision) int {
		if a.Stream.GocbRef != b.Stream.GocbRef {
			if a.Stream.GocbRef < b.Stream.GocbRef {
				return -1
			}
			return 1
		}
		return slices.Compare(a.Stream.Src[:], b.Stream.Src[:])
	})
	return out
}

// Counters returns the counters of the subscription as a whole.
func (sub *Subscription) Counters() SubscriptionCounters {
	sub.mu.Lock()
	refused := sub.refused
	sub.mu.Unlock()
	return SubscriptionCounters{StreamsRefused: refused, CallbacksRecovered: sub.recovered.Load(), CloseAbandoned: sub.closeAbandoned.Load()}
}

// runHandler runs handleEvents on the Handler's goroutine.
func (sub *Subscription) runHandler() { oncall.Run(oncall.Handler, &sub.handler, sub.handleEvents) }

// handleEvents hands the queued events to the Handler until the queue is
// closed. A Handler that calls runtime.Goexit ends the goroutine: it is
// logged and counted in CallbacksRecovered, and a new goroutine hands
// the next events on.
func (sub *Subscription) handleEvents() {
	returned := false
	defer func() {
		if !returned {
			sub.recovered.Add(1)
			sub.s.logger.Error("goose: Handler callback called runtime.Goexit", "gocbRef", sub.cfg.GocbRef)
			sub.wg.Go(sub.runHandler)
		}
	}()
	for ev := range sub.events {
		sub.callHandler(ev)
	}
	returned = true
	close(sub.handlerDone)
}

// callHandler hands ev to the Handler. A call that does not return
// normally is logged with its stack and counted; the next event is
// handed to the Handler as usual.
func (sub *Subscription) callHandler(ev Event) {
	defer func() {
		if r := recover(); r != nil {
			sub.recovered.Add(1)
			sub.s.logger.Error("goose: Handler callback recovered", "gocbRef", ev.State.Stream.GocbRef,
				"kind", ev.Kind.String(), "value", panicval.String(r), "stack", string(debug.Stack()))
		}
	}()
	sub.cfg.Handler(ev)
}

// callOnDecodeError queues an OnDecodeError call with a copy of raw.
func (s *Subscriber) callOnDecodeError(raw []byte, err error) {
	owned := slices.Clone(raw)
	s.decodeErrs.Put(func() { s.runOnDecodeError(owned, err) })
}

// runOnDecodeError makes one OnDecodeError call. A call that does not
// return normally is logged and counted: a panic is recovered; a
// runtime.Goexit cannot be stopped and ends the goroutine.
func (s *Subscriber) runOnDecodeError(raw []byte, err error) {
	normal := false
	defer func() {
		if r := recover(); r != nil {
			s.recovered.Add(1)
			s.logger.Error("goose: OnDecodeError callback recovered", "value", panicval.String(r), "stack", string(debug.Stack()))
			return
		}
		if !normal {
			s.recovered.Add(1)
			s.logger.Error("goose: OnDecodeError callback called runtime.Goexit")
		}
	}()
	s.cfg.OnDecodeError(raw, err)
	normal = true
}

// DecodeErrorsDropped returns the number of OnDecodeError calls dropped
// because the queue of [SubscriberConfig.DecodeErrorQueue] was full.
func (s *Subscriber) DecodeErrorsDropped() uint64 { return s.decodeErrs.Dropped() }

// DecodeErrorsAbandoned returns the number of closes that stopped
// waiting for the OnDecodeError calls because their bound ended first.
func (s *Subscriber) DecodeErrorsAbandoned() uint64 { return s.decodeErrs.Abandoned() }

// Close removes the subscription, stops its timers and closes the event
// channel. With a Handler it returns after the events still queued have
// been handed to the Handler and the Handler's goroutine has ended.
//
// Close may be called from the Handler. It then returns without waiting
// for its own goroutine: the events still queued are handed to the
// Handler after the current call returns, and the goroutine ends then. A
// Close from another goroutine waits for that. Close is safe to call more
// than once and from multiple goroutines.
//
// Close waits for the Handler at most [DefaultCloseTimeout], as
// [Subscription.CloseContext] does with a context of that timeout: a
// Handler that has not returned by then is abandoned, counted in
// SubscriptionCounters.CloseAbandoned, and Close returns
// [context.DeadlineExceeded]. The subscription is closed all the same.
// Before v1.31.0 Close waited without a bound.
func (sub *Subscription) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultCloseTimeout)
	defer cancel()
	return sub.CloseContext(ctx)
}

// DefaultCloseTimeout bounds how long [Subscription.Close] and
// [Subscriber.Close] wait for a Handler's goroutine to hand on the events
// still queued and end. A Handler that ignores its subscription being
// closed is abandoned after it, and counted. It also bounds
// [Publisher.Close] and [Publisher.CloseContext] (since v1.36.0).
const DefaultCloseTimeout = 5 * time.Second

// CloseContext is [Subscription.Close] with a bound on the wait for the
// Handler: it waits for the Handler's goroutine only until ctx is done,
// and at most DefaultCloseTimeout whatever ctx (since v1.33.0). It then
// returns ctx's error or context.DeadlineExceeded and counts the call in
// SubscriptionCounters.CloseAbandoned; the subscription is closed all the
// same (no event is queued any more), and the Handler's goroutine hands
// the events still queued to the Handler and ends once the Handler
// returns. Called from the Handler, CloseContext returns at once, as
// Close does. Called from the Handler of another subscription while this
// one's Handler runs, it cannot tell the two apart: it returns at once
// and counts the call in CloseAbandoned. Without a Handler there is
// nothing to wait for.
func (sub *Subscription) CloseContext(ctx context.Context) error {
	sub.s.remove(sub)
	sub.shut()
	if sub.handlerDone == nil {
		return nil
	}
	switch oncall.Self(oncall.Handler, &sub.handler) {
	case oncall.Own:
		return nil
	case oncall.Maybe:
		sub.closeAbandoned.Add(1)
		return nil
	case oncall.Elsewhere:
		// Not recognised as one of the caller's own: wait, bounded, below.
	}
	if err := oncall.Wait(ctx, sub.handlerDone); err != nil {
		sub.closeAbandoned.Add(1)
		return err
	}
	return nil
}

// shut closes the subscription without waiting for the Handler.
func (sub *Subscription) shut() {
	sub.closeOnce.Do(func() {
		sub.mu.Lock()
		sub.closed = true
		for _, st := range sub.streams {
			if st.timer != nil {
				st.timer.Stop()
			}
		}
		close(sub.events)
		sub.mu.Unlock()
		close(sub.done)
	})
}

func (sub *Subscription) matches(f *Frame) bool {
	c := &sub.cfg
	if !c.Dst.IsZero() && f.Dst != c.Dst {
		return false
	}
	if !c.Src.IsZero() && f.Src != c.Src {
		return false
	}
	if len(c.AppIDs) > 0 && !slices.Contains(c.AppIDs, f.AppID) {
		return false
	}
	if c.GocbRef != "" && f.PDU.GocbRef != c.GocbRef {
		return false
	}
	return true
}

// observations holds the Metrics calls and log lines of one frame or one
// timeout of a subscription. They are taken while sub.mu is held and
// queued by report once it is released. It lives on the caller's stack:
// a frame allocates nothing for it.
type observations struct {
	events  [4]eventObservation // a frame emits at most 4 events (process)
	n       int
	more    []eventObservation // never used while process emits at most 4
	dropped string             // the FrameDropped reason, "" for none

	refused    bool // log the first frame refused at MaxStreams
	maxStreams int
	key        StreamKey
	timeout    bool // log the expiry of timeAllowedToLive of key
}

type eventObservation struct {
	gocbRef string
	kind    EventKind
	dropped bool
}

func (o *observations) event(e eventObservation) {
	if o.n < len(o.events) {
		o.events[o.n] = e
		o.n++
		return
	}
	o.more = append(o.more, e)
}

// report counts the observations and queues them for the Metrics and
// the Logger; sub.mu is not held.
func (o *observations) report(s *Subscriber) {
	for _, e := range o.events[:o.n] {
		e.report(s)
	}
	for _, e := range o.more {
		e.report(s)
	}
	if o.dropped != "" {
		s.dropped(o.dropped)
	}
	if o.refused {
		s.logger.Warn("goose: subscription supervises MaxStreams streams, frames of further streams are dropped",
			"maxStreams", o.maxStreams, "gocbRef", o.key.GocbRef, "src", o.key.Src.String())
	}
	if o.timeout {
		s.logger.Warn("goose: timeAllowedToLive expired", "gocbRef", o.key.GocbRef, "src", o.key.Src.String())
	}
}

func (e eventObservation) report(s *Subscriber) {
	s.events.Add(1)
	s.obs.event(e.gocbRef, e.kind, e.dropped)
	if e.dropped {
		s.eventsDropped.Add(1)
		s.logger.Warn("goose: event queue full, event dropped", "gocbRef", e.gocbRef, "kind", e.kind.String())
	}
}

// emit queues an event; the caller holds sub.mu.
func (sub *Subscription) emit(st *stream, ev Event, o *observations) {
	if sub.closed {
		return
	}
	ev.State = st.sup
	ev.LostBefore = st.lost
	select {
	case sub.events <- ev:
		st.lost = 0
		o.event(eventObservation{gocbRef: st.sup.Stream.GocbRef, kind: ev.Kind})
	default:
		st.sup.DroppedEvents++
		st.lost++
		o.event(eventObservation{gocbRef: st.sup.Stream.GocbRef, kind: ev.Kind, dropped: true})
	}
}

// setStatus updates the status and emits EventSupervision on change.
func (sub *Subscription) setStatus(st *stream, s Status, now time.Time, f *Frame, o *observations) {
	st.sup.Status = s
	st.sup.St = s == StatusOK
	if s != st.lastSent {
		st.lastSent = s
		sub.emit(st, Event{Kind: EventSupervision, Received: now, Frame: f}, o)
	}
}

// process supervises one frame of the subscription.
func (sub *Subscription) process(f *Frame, now time.Time) {
	var o observations
	sub.mu.Lock()
	sub.processLocked(f, now, &o)
	sub.mu.Unlock()
	o.report(sub.s)
}

func (sub *Subscription) processLocked(f *Frame, now time.Time, o *observations) {
	if sub.closed {
		return
	}
	// Simulation handling (LPHD.Sim / LGOS.SimSt). A simulated frame the
	// subscription does not accept is dropped before it can create a
	// stream, so it takes none of the MaxStreams slots.
	if f.Simulation && !sub.cfg.AcceptSimulation {
		o.dropped = reasonSimulation
		return
	}
	key := StreamKey{Src: f.Src, AppID: f.AppID, GocbRef: f.PDU.GocbRef}
	st := sub.streams[key]
	if st == nil {
		if len(sub.streams) >= sub.cfg.MaxStreams {
			// No stream is replaced: the streams supervised keep
			// their state, the frame of the new one is dropped.
			sub.refused++
			if !sub.refusedLogged {
				sub.refusedLogged = true
				o.refused, o.maxStreams, o.key = true, sub.cfg.MaxStreams, key
			}
			o.dropped = reasonStreams
			return
		}
		st = &stream{sup: Supervision{Stream: key, ConfRevNum: sub.cfg.ConfRev}}
		sub.streams[key] = st
	}

	if f.Simulation {
		st.simSeen = true
		st.sup.SimSt = true
	} else if st.simSeen && sub.cfg.AcceptSimulation {
		o.dropped = reasonSimulation
		return
	}

	p := &f.PDU
	// refresh restarts the supervision of the stream with this frame's
	// TimeAllowedToLive. A frame the order rules reject (out of order)
	// does not refresh it (since v1.36.0): a stream of which only such
	// frames arrive reaches StatusTimeout when the TimeAllowedToLive of
	// the last accepted frame has passed.
	refresh := func() {
		st.sup.LastRx = now
		st.sup.TimeAllowedToLive = time.Duration(p.TimeAllowedToLive) * time.Millisecond
		st.sup.RxConfRevNum = p.ConfRev
		st.sup.NdsCom = p.NdsCom
		sub.armTimer(key, st)
	}

	if verr := sub.validate(p); verr != nil {
		refresh()
		st.sup.Invalid++
		st.sup.LastErr = verr
		status := StatusInvalid
		if errors.Is(verr, ErrNeedsCommissioning) {
			status = StatusNeedsCommissioning
		}
		sub.emit(st, Event{Kind: EventInvalid, Received: now, Frame: f, Err: verr, PrevStNum: st.sup.LastStNum, PrevSqNum: st.sup.LastSqNum}, o)
		sub.setStatus(st, status, now, f, o)
		return
	}
	st.sup.LastErr = nil

	prevSt, prevSq := st.sup.LastStNum, st.sup.LastSqNum
	base := Event{Received: now, Frame: f, PrevStNum: prevSt, PrevSqNum: prevSq}
	newState := !st.have
	var extra []EventKind
	// restartT: T (7-2 18.2.3.5) only changes with a new state, so a
	// frame whose T is newer than that of the last accepted state but
	// whose stNum/sqNum would otherwise be a duplicate or out of order
	// comes from a publisher that restarted (7-2 18.2.3.6: StNum
	// restarts at 1 on GoEna TRUE / power-up, or a persisted lower
	// value). 8-1 18.1.2.5.1 Fig. 11 key 3: a valid GOOSE message makes
	// the subscriber VALID; the order rule is local (8-1 18.1.2.5.1).
	restartT := st.have && p.T.After(st.lastT)
	// timedOut: the TimeAllowedToLive of the last accepted frame has
	// passed with no frame accepted since. A publisher that restarted
	// with a T not after the last accepted one (its T went back) is then
	// taken for a restart; while that TimeAllowedToLive runs, a lower
	// stNum or sqNum needs a later T (since v1.36.0).
	timedOut := st.have && st.sup.Status == StatusTimeout
	if st.have {
		switch {
		case p.StNum == prevSt && !seqAfter(p.SqNum, prevSq) && (restartT || (timedOut && p.SqNum != prevSq)):
			st.sup.Restarts++
			extra = append(extra, EventRestart)
			newState = true
		case p.StNum == prevSt:
			switch {
			case p.SqNum == prevSq:
				refresh()
				st.sup.Duplicates++
				sub.emit(st, withKind(base, EventDuplicate), o)
				sub.setStatus(st, StatusOK, now, f, o)
				return
			case seqAfter(p.SqNum, prevSq):
				if p.SqNum != nextSeq(prevSq) {
					st.sup.SqNumGaps++
					extra = append(extra, EventSqNumGap)
				}
			default:
				// Rejected: neither the supervision nor the status
				// changes (since v1.36.0).
				st.sup.OutOfOrder++
				sub.emit(st, withKind(base, EventOutOfOrder), o)
				return
			}
		case p.StNum == nextSeq(prevSt):
			newState = true
			if p.SqNum != 0 {
				st.sup.SqNumGaps++
				extra = append(extra, EventSqNumGap)
			}
		case p.StNum <= 1 && prevSt > 1 && p.T.After(st.lastT):
			// A reset to stNum 0/1 with a T after that of the last
			// state is a restart; an older or equal T is a late frame
			// (T increases with the states, 7-2 18.2.3.5).
			st.sup.Restarts++
			extra = append(extra, EventRestart)
			newState = true
		case seqAfter(p.StNum, prevSt):
			newState = true
			if p.StNum != nextSeq(prevSt) {
				st.sup.StNumGaps++
				extra = append(extra, EventStNumGap)
			}
			if p.SqNum != 0 {
				st.sup.SqNumGaps++
				extra = append(extra, EventSqNumGap)
			}
		case restartT || timedOut:
			// Lower stNum (>1) with a newer T: restart of a publisher
			// that persisted stNum (see restartT above); or any lower
			// stNum once the stream timed out (see timedOut).
			st.sup.Restarts++
			extra = append(extra, EventRestart)
			newState = true
		default:
			// Rejected: neither the supervision nor the status changes
			// (since v1.36.0).
			st.sup.OutOfOrder++
			sub.emit(st, withKind(base, EventOutOfOrder), o)
			return
		}
	}
	refresh()
	st.have = true
	st.lastT = p.T
	st.sup.LastStNum, st.sup.LastSqNum = p.StNum, p.SqNum
	st.sup.Messages++
	if newState {
		st.sup.StateChanges++
	}
	sub.setStatus(st, StatusOK, now, f, o)
	for _, k := range extra {
		sub.emit(st, withKind(base, k), o)
	}
	// After a loss, a retransmission carries the state whose change may
	// have been lost: it is delivered also with OnlyStateChanges.
	if newState || !sub.cfg.OnlyStateChanges || st.lost > 0 {
		ev := withKind(base, EventMessage)
		ev.NewState = newState
		sub.emit(st, ev, o)
	}
}

func withKind(e Event, k EventKind) Event {
	e.Kind = k
	return e
}

// seqAfter reports whether a follows b in a 32-bit sequence space where
// 0 is only used before the first rollover (rollover goes to 1).
func seqAfter(a, b uint32) bool {
	return a != b && a-b < 1<<31
}

func nextSeq(x uint32) uint32 {
	if x == 0xffffffff {
		return 1
	}
	return x + 1
}

func (sub *Subscription) validate(p *PDU) error {
	c := &sub.cfg
	ve := func(field, want, got string, err error) error {
		return &ValidationError{GocbRef: p.GocbRef, Field: field, Want: want, Got: got, Err: err}
	}
	if p.NdsCom {
		return ve("ndsCom", "false", "true", ErrNeedsCommissioning)
	}
	if c.ConfRev != 0 && p.ConfRev != c.ConfRev {
		return ve("confRev", strconv.FormatUint(uint64(c.ConfRev), 10), strconv.FormatUint(uint64(p.ConfRev), 10), ErrConfRevMismatch)
	}
	if c.DatSet != "" && p.DatSet != c.DatSet {
		return ve("datSet", c.DatSet, p.DatSet, ErrDatSetMismatch)
	}
	if c.GoID != "" && p.GoID != c.GoID {
		return ve("goID", c.GoID, p.GoID, ErrGoIDMismatch)
	}
	if int(p.NumDatSetEntries) != len(p.AllData) {
		return ve("numDatSetEntries", strconv.Itoa(len(p.AllData)), strconv.FormatUint(uint64(p.NumDatSetEntries), 10), ErrMemberMismatch)
	}
	if c.Members != nil {
		if len(c.Members) != len(p.AllData) {
			return ve("allData", fmt.Sprintf("%d members", len(c.Members)), fmt.Sprintf("%d members", len(p.AllData)), ErrMemberMismatch)
		}
		for i, ts := range c.Members {
			if !MatchesType(p.AllData[i], ts) {
				return ve(fmt.Sprintf("allData[%d]", i), typeSpecString(ts), p.AllData[i].Type().String(), ErrMemberMismatch)
			}
		}
	}
	return nil
}

func (sub *Subscription) armTimer(key StreamKey, st *stream) {
	st.gen++
	gen := st.gen
	if st.timer != nil {
		st.timer.Stop()
		st.timer = nil
	}
	tal := st.sup.TimeAllowedToLive
	if tal <= 0 {
		return
	}
	st.timer = time.AfterFunc(tal, func() { sub.expire(key, gen) })
}

func (sub *Subscription) expire(key StreamKey, gen uint64) {
	now := sub.s.now()
	var o observations
	sub.mu.Lock()
	sub.expireLocked(key, gen, now, &o)
	sub.mu.Unlock()
	o.report(sub.s)
}

func (sub *Subscription) expireLocked(key StreamKey, gen uint64, now time.Time, o *observations) {
	st := sub.streams[key]
	if sub.closed || st == nil || st.gen != gen {
		return
	}
	st.sup.Timeouts++
	st.timer = nil
	sub.emit(st, Event{Kind: EventTimeout, Received: now, PrevStNum: st.sup.LastStNum, PrevSqNum: st.sup.LastSqNum}, o)
	sub.setStatus(st, StatusTimeout, now, nil, o)
	o.timeout, o.key = true, key
}

// MatchesType reports whether v conforms to the MMS type ts. Sizes are
// checked for bit strings with a fixed size; integer widths are not
// enforced, and floats of either width match FLOAT32/FLOAT64.
func MatchesType(v *mms.Value, ts mms.TypeSpec) bool {
	if v == nil {
		return false
	}
	if v.Type() != ts.Type {
		return false
	}
	switch ts.Type {
	case mms.ValueTypeStructure:
		elems, _ := v.Structure()
		if len(elems) != len(ts.Elements) {
			return false
		}
		for i, e := range ts.Elements {
			if !MatchesType(elems[i], e.Type) {
				return false
			}
		}
	case mms.ValueTypeArray:
		elems, _ := v.ArrayElements()
		if ts.Count > 0 && len(elems) != ts.Count {
			return false
		}
		if ts.Element != nil {
			for _, e := range elems {
				if !MatchesType(e, *ts.Element) {
					return false
				}
			}
		}
	case mms.ValueTypeBitString:
		n, _ := v.BitStringLength()
		if ts.Size > 0 && n != ts.Size {
			return false
		}
	default:
		// Scalars: the type check above is sufficient.
	}
	return true
}

func typeSpecString(ts mms.TypeSpec) string {
	if ts.Type == mms.ValueTypeStructure {
		return fmt.Sprintf("Structure(%d)", len(ts.Elements))
	}
	if ts.Size > 0 {
		return fmt.Sprintf("%v(%d)", ts.Type, ts.Size)
	}
	return ts.Type.String()
}
