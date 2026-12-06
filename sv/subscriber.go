// SPDX-License-Identifier: MIT

package sv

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
	"github.com/otfabric/go-iec61850/internal/panicval"
	"github.com/otfabric/go-iec61850/internal/stamp"
	"github.com/otfabric/go-iec61850/l2"
)

// DefaultTimeout is the default stream supervision timeout.
const DefaultTimeout = 100 * time.Millisecond

// DefaultEventQueue is the default event channel capacity.
const DefaultEventQueue = 256

// rateWindow is the window of the rate estimator.
const rateWindow = 500 * time.Millisecond

// SubscriberConfig configures a [Subscriber].
type SubscriberConfig struct {
	// Limits bounds the decoder; a zero field takes its value from
	// [DefaultLimits].
	Limits Limits

	// AcceptSimulation accepts frames with the simulation bit set. By
	// default they are dropped, as by a device not in simulation mode
	// (LPHD.Sim false).
	AcceptSimulation bool

	// SupervisionInterval is how often Run checks stream timeouts
	// (default 10 ms).
	SupervisionInterval time.Duration

	// OnDecodeError, when non-nil, is called for every frame with EtherType
	// 0x88BA that fails to decode.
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

	// Now, when non-nil, is the source of the receive times (Event.Time,
	// Sample.Received, Stats.First and Last); nil uses the host clock
	// (time.Now). Timeouts and the rate are measured on the Go runtime's
	// monotonic clock whatever Now returns.
	//
	// Now is never called on the receiving goroutine or the supervision
	// goroutine: the subscriber reads it on a goroutine of its own, at
	// most one call at a time, whenever its last reading is older than
	// 100 ms when a time is needed. A receive time is that reading
	// advanced by the host's monotonic clock since it was taken; before
	// the first reading, or when the last one is older than 10 s (a Now
	// that blocks), it is the host time. Before v1.32.0 Now was called on
	// the receiving goroutine for every frame and on the supervision
	// goroutine, and also measured timeouts and the rate.
	Now func() time.Time

	// Logger receives diagnostics; nil disables logging. Its records are
	// delivered off the receiving and supervision goroutines (see
	// [ObservationStats]).
	Logger *slog.Logger

	// Metrics receives counters; nil disables metrics. Its calls are
	// delivered off the receiving and supervision goroutines (see
	// [Metrics]); [Subscriber.Counters] counts the same frames without
	// application code.
	Metrics Metrics

	// ObservationQueue is the number of Metrics calls queued for the
	// goroutine that makes them; zero means [DefaultObservationQueue].
	// Negative values are invalid.
	ObservationQueue int
}

// SubscriptionConfig selects and supervises one or more SV streams.
// Zero-valued filters match anything.
type SubscriptionConfig struct {
	// Dst and Src filter on the Ethernet addresses.
	Dst, Src MAC

	// AppIDs filters on the APPID.
	AppIDs []uint16

	// SvID filters on the svID.
	SvID string

	// Validation: DatSet (when non-empty, checked against ASDUs that
	// carry datSet), ConfRev (when non-zero),
	// SmpRate/SmpMod (when SmpRate is non-zero, checked against ASDUs
	// that carry smpRate) and SampleSize (when non-zero; Layout.Size()
	// when a Layout is given). An ASDU failing validation produces an
	// EventInvalid and is not delivered.
	DatSet     string
	ConfRev    uint32
	SmpRate    uint16
	SmpMod     SmpMod
	SampleSize int
	Layout     Layout

	// NominalFrequency converts a SmpPerPeriod rate (default 50 Hz).
	NominalFrequency float64

	// SmpCntWrap is the expected smpCnt modulus. Zero derives it from
	// SmpRate (or from the smpRate field of the stream); without either
	// the subscriber assumes 65536 and learns the modulus from the first
	// wrap to 0.
	SmpCntWrap int

	// Timeout is the supervision timeout: a stream that sends nothing
	// for this long reports EventTimeout (default [DefaultTimeout]).
	Timeout time.Duration

	// OnASDU, when non-nil, is called for every accepted ASDU, in the
	// order received, one call at a time, on a goroutine of the
	// subscription: never on the goroutine that receives the frames, so
	// a call that blocks holds neither Run nor the other subscriptions.
	// The frames wait for it in a queue of ASDUQueue frames; when the
	// queue is full a frame's ASDUs are dropped, counted in
	// Stats.QueueDrops, and the next ASDU of the stream that is
	// delivered carries the number dropped in Sample.Dropped. The
	// [Sample] and the slices it references are only valid during the
	// call; copy what you keep. Once the queue's buffers have grown to
	// the frame size this path does not allocate. A call that does not
	// return normally is recovered: it is logged at error level with its
	// stack and counted in SubscriptionCounters.CallbacksRecovered, and
	// OnASDU is called with the next ASDU. OnASDU may call any method of
	// the subscription and the subscriber, Close included.
	//
	// Before v1.31.0 OnASDU was called on the receiving goroutine.
	OnASDU func(s *Sample)

	// ASDUQueue is the number of received frames whose ASDUs wait for
	// OnASDU; zero means [DefaultASDUQueue]. Negative values are invalid.
	ASDUQueue int

	// SampleQueue, when positive and OnASDU is nil, delivers accepted
	// ASDUs on [Subscription.Samples] as owned copies (allocating per
	// ASDU). When the queue is full, samples are dropped, counted in
	// Stats.QueueDrops, and the next sample of the stream that is queued
	// carries the number dropped in Sample.Dropped.
	SampleQueue int

	// EventQueue is the capacity of the event channel (default
	// [DefaultEventQueue]). Events are dropped when it is full; the next
	// event queued carries the number dropped in Event.LostBefore.
	EventQueue int

	// MaxStreams bounds the streams the subscription supervises; zero
	// means [DefaultMaxStreams]. While the subscription supervises
	// MaxStreams streams, an ASDU of a stream it has not seen is
	// dropped: it is counted in SubscriptionCounters.StreamsRefused and
	// reported to Metrics.FrameDropped with the reason "streams". A
	// stream seen once keeps its entry until the subscription is closed;
	// no stream is replaced by a new one.
	MaxStreams int
}

// DefaultMaxStreams is the default of SubscriptionConfig.MaxStreams. A
// merging unit publishes a few streams; a subscription without filters
// on the process bus of the largest substations sees some hundreds. The
// default is well above that, and it bounds the supervision state (and
// the timeout scan of every SupervisionInterval) of a subscription for
// streams it never asked for.
const DefaultMaxStreams = 4096

// SubscriptionCounters are the counters of a subscription as a whole;
// [Stats] has those of each stream.
type SubscriptionCounters struct {
	// StreamsRefused counts ASDUs dropped because they belong to a
	// stream not seen before while the subscription supervises
	// MaxStreams streams.
	StreamsRefused uint64

	// CallbacksRecovered counts OnASDU calls that did not return
	// normally. Each is logged at error level with its stack; the ASDU
	// is not delivered again, and OnASDU goes on receiving the
	// following ASDUs.
	CallbacksRecovered uint64

	// CloseAbandoned counts the closes of the subscription that stopped
	// waiting for an OnASDU call in progress at DefaultCloseTimeout (or
	// the end of the Subscriber's Close context), and those called from
	// the OnASDU of another subscription while this one delivered, which
	// do not wait for it. It only grows.
	CloseAbandoned uint64
}

// StreamKey identifies a stream within a subscription.
type StreamKey struct {
	Src   MAC
	AppID uint16
	SvID  string
}

// String formats the key for logs.
func (k StreamKey) String() string {
	return k.SvID + "@" + k.Src.String() + "/0x" + strconv.FormatUint(uint64(k.AppID), 16)
}

// Sample is one received ASDU with its stream context.
type Sample struct {
	Stream   StreamKey
	Received time.Time

	// Frame is the frame the ASDU came in; Index is the ASDU's position
	// in it.
	Frame *Frame
	Index int

	// ASDU is the decoded ASDU (ASDU.Sample holds the dataset).
	ASDU *ASDU

	// Lost is the number of samples missing just before this one
	// (smpCnt gap), 0 normally.
	Lost int

	// Dropped is the number of samples of this stream that were
	// received and accepted just before this one but dropped by the
	// subscription because its queue was full (counted in
	// Stats.QueueDrops); 0 normally. Lost and Dropped together are the
	// samples the application did not get.
	Dropped int
}

// Status is the supervision status of a stream.
type Status int

// Stream statuses.
const (
	// StatusOK: samples arrive within the timeout.
	StatusOK Status = iota + 1
	// StatusTimeout: no sample within the timeout.
	StatusTimeout
	// StatusInvalid: the last ASDU failed validation.
	StatusInvalid
)

// String returns the status name.
func (s Status) String() string {
	switch s {
	case StatusOK:
		return "ok"
	case StatusTimeout:
		return "timeout"
	case StatusInvalid:
		return "invalid"
	default:
		return "Status(" + strconv.Itoa(int(s)) + ")"
	}
}

// EventKind classifies a subscription [Event].
type EventKind int

// Event kinds.
const (
	// EventStart: the first ASDU of a stream was received.
	EventStart EventKind = iota + 1
	// EventGap: smpCnt skipped samples (Event.Lost of them).
	EventGap
	// EventDuplicate: an smpCnt was received again.
	EventDuplicate
	// EventOutOfOrder: an smpCnt older than the last one arrived.
	EventOutOfOrder
	// EventTimeout: no ASDU within the supervision timeout.
	EventTimeout
	// EventRestored: ASDUs resumed after a timeout.
	EventRestored
	// EventSynch: smpSynch changed (Event.SmpSynch is the new value).
	EventSynch
	// EventConfRev: confRev changed (Event.ConfRev is the new value).
	EventConfRev
	// EventInvalid: an ASDU failed validation (Event.Err).
	EventInvalid
	// EventResync: the stream was resynchronised to the counter of
	// this ASDU, which is delivered. It is reported when smpCnt went
	// back to 0 out of sequence (9-2 Table 14: the counter is set to
	// zero by a synchronising pulse; also a publisher restart) or after
	// [ResyncAfter] consecutive out-of-order counters. The number of
	// lost samples is unknown (Event.Lost is 0).
	EventResync
)

// ResyncAfter is the number of consecutive out-of-order smpCnt values
// after which a stream resynchronises to the received counter
// ([EventResync]) instead of discarding it: a genuinely reordered ASDU
// is followed by in-sequence ones, a counter that jumped back is not.
const ResyncAfter = 3

var eventNames = map[EventKind]string{
	EventStart: "start", EventGap: "gap", EventDuplicate: "duplicate", EventOutOfOrder: "out-of-order",
	EventTimeout: "timeout", EventRestored: "restored", EventSynch: "synch", EventConfRev: "confrev",
	EventInvalid: "invalid", EventResync: "resync",
}

// String returns the event kind name.
func (k EventKind) String() string {
	if s, ok := eventNames[k]; ok {
		return s
	}
	return "EventKind(" + strconv.Itoa(int(k)) + ")"
}

// Event is a supervision event of a stream.
type Event struct {
	Kind   EventKind
	Stream StreamKey
	Time   time.Time

	// SmpCnt is the counter of the ASDU that caused the event (not set
	// for EventTimeout).
	SmpCnt uint16

	// Lost is the number of missing samples (EventGap).
	Lost int

	// SmpSynch and ConfRev carry the new values (EventSynch,
	// EventConfRev) and the current ones otherwise.
	SmpSynch uint8
	ConfRev  uint32

	// Err is the validation error (EventInvalid).
	Err error

	// LostBefore is the number of events of the subscription that the
	// event channel dropped right before this one because it was full.
	LostBefore uint64
}

// Stats are the counters of one stream.
type Stats struct {
	Stream StreamKey
	Status Status

	// Frames and ASDUs count what was received; Lost counts samples
	// missing from smpCnt gaps; Duplicates and OutOfOrder count repeated
	// and late counters; Invalid counts ASDUs that failed validation;
	// Timeouts counts timeout transitions; QueueDrops counts samples not
	// delivered because the OnASDU queue or the sample queue was full.
	Frames, ASDUs, Lost, Duplicates, OutOfOrder, Invalid, Timeouts, QueueDrops uint64

	// Resyncs counts [EventResync] resynchronisations of smpCnt.
	Resyncs uint64

	// LastSmpCnt, SmpSynch, ConfRev and Simulation are the values of the
	// last accepted ASDU.
	LastSmpCnt uint16
	SmpSynch   uint8
	ConfRev    uint32
	Simulation bool

	// SmpCntWrap is the smpCnt modulus in use (configured, derived from
	// smpRate or learned).
	SmpCntWrap int

	// Rate is the measured rate in ASDUs per second (over ~0.5 s).
	Rate float64

	// First and Last are the receive times of the first and last ASDU.
	First, Last time.Time
}

// Subscriber receives SV frames from a transport and dispatches them to
// subscriptions. Create it with [NewSubscriber], add subscriptions with
// [Subscriber.Subscribe] and call [Subscriber.Run]. Frames may instead
// be fed with [Subscriber.HandleFrame] (for example from an l2.Demux
// port read elsewhere).
type Subscriber struct {
	t      Transport
	cfg    SubscriberConfig
	logger *slog.Logger // queued: see ObservationStats
	obs    *observer
	clock  *stamp.Sampler // of SubscriberConfig.Now; nil: the host clock

	// The library's counters (Counters).
	asdus, droppedDecode, droppedSimulation, droppedFiltered, droppedStreams,
	events, eventsDropped atomic.Uint64

	mu     sync.RWMutex
	subs   []*Subscription
	closed bool
	// done is closed by Close: it ends Run, also while its Recv waits
	// on a transport that delivers nothing.
	done chan struct{}

	// recovered counts OnDecodeError and Metrics calls that did not
	// return normally.
	recovered atomic.Uint64

	// decodeErrs queues the OnDecodeError calls.
	decodeErrs *callq.Queue

	// Receive-goroutine state.
	frame Frame
}

// DefaultDecodeErrorQueue is the default of
// SubscriberConfig.DecodeErrorQueue. Each queued call holds a copy of
// its frame, so the queue holds at most this many frames of the size the
// transport delivers (about 96 KiB of 1522-octet frames).
const DefaultDecodeErrorQueue = 64

// NewSubscriber returns a subscriber reading from t. t may be nil when
// frames are fed with HandleFrame only.
func NewSubscriber(t Transport, cfg SubscriberConfig) (*Subscriber, error) {
	if cfg.Limits.MaxASDUs == 0 {
		cfg.Limits.MaxASDUs = DefaultLimits.MaxASDUs
	}
	if cfg.Limits.MaxSample == 0 {
		cfg.Limits.MaxSample = DefaultLimits.MaxSample
	}
	if cfg.Limits.MaxASDUs < 0 || cfg.Limits.MaxSample < 0 {
		return nil, configErr("Limits", "negative limit")
	}
	if cfg.DecodeErrorQueue < 0 {
		return nil, configErr("DecodeErrorQueue", "negative")
	}
	if cfg.SupervisionInterval <= 0 {
		cfg.SupervisionInterval = 10 * time.Millisecond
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
	s := &Subscriber{t: t, cfg: cfg, done: make(chan struct{})}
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

// SubscriberCounters are the subscriber's own counts of the frames and
// ASDUs it handled and the events of its subscriptions. They are kept on
// the receiving and supervision goroutines without application code, and
// count what [Metrics] is told, whether or not a Metrics is configured or
// its calls were dropped.
type SubscriberCounters struct {
	// ASDUs counts the received ASDUs that matched a subscription
	// (Metrics.ASDUReceived).
	ASDUs uint64

	// DroppedDecode, DroppedSimulation, DroppedFiltered and
	// DroppedStreams count the frames (for "streams" and a simulation
	// mismatch of one stream: the ASDUs) dropped for the reasons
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
		ASDUs: s.asdus.Load(), DroppedDecode: s.droppedDecode.Load(), DroppedSimulation: s.droppedSimulation.Load(),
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

// The reasons of Metrics.FrameDropped.
const (
	reasonDecode     = "decode"
	reasonSimulation = "simulation"
	reasonFiltered   = "filtered"
	reasonStreams    = "streams"
)

// stampAt returns the receive time of host time mono: mono itself, or
// the time of SubscriberConfig.Now read off this goroutine.
func (s *Subscriber) stampAt(mono time.Time) time.Time {
	if s.clock == nil {
		return mono
	}
	t, _ := s.clock.Now(mono, false)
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

// Subscription is a set of streams selected by a [SubscriptionConfig].
type Subscription struct {
	s       *Subscriber
	cfg     SubscriptionConfig
	events  chan Event
	samples chan Sample

	mu      sync.Mutex
	streams map[StreamKey]*stream
	closed  bool
	// refused counts ASDUs of new streams dropped at MaxStreams;
	// refusedLogged records that the first one was logged.
	refused       uint64
	refusedLogged bool
	// recovered counts OnASDU calls that did not return normally.
	recovered atomic.Uint64
	// closeAbandoned counts closes that stopped waiting for OnASDU.
	closeAbandoned atomic.Uint64
	// evLost counts the events dropped since the last one queued.
	evLost uint64

	// asdus delivers to OnASDU; nil without OnASDU. pend holds the
	// ASDUs of the frame being processed (receiving goroutine only).
	asdus *asduQueue
	pend  []pendingASDU
}

type stream struct {
	st      Stats
	have    bool
	wrap    int // 0 = unknown (65536 assumed, learnable)
	learned bool
	ooo     int       // consecutive out-of-order counters
	simSeen bool      // a simulated ASDU was accepted (SV-07)
	winAt   time.Time // host time (monotonic) of the rate window
	winN    uint64
	// lastMono is the host time (monotonic) of the last ASDU, for the
	// timeout.
	lastMono time.Time
	// dropped counts the samples dropped by the queue since the last
	// one queued (receiving goroutine only).
	dropped int
}

// Subscribe adds a subscription.
func (s *Subscriber) Subscribe(cfg SubscriptionConfig) (*Subscription, error) {
	if err := cfg.Layout.Validate(); err != nil {
		return nil, err
	}
	if len(cfg.Layout) > 0 {
		if cfg.SampleSize != 0 && cfg.SampleSize != cfg.Layout.Size() {
			return nil, configErr("SampleSize", "%d disagrees with Layout size %d", cfg.SampleSize, cfg.Layout.Size())
		}
		cfg.SampleSize = cfg.Layout.Size()
	}
	if cfg.SmpCntWrap < 0 || cfg.SmpCntWrap > 65536 {
		return nil, configErr("SmpCntWrap", "%d out of range", cfg.SmpCntWrap)
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.EventQueue <= 0 {
		cfg.EventQueue = DefaultEventQueue
	}
	if cfg.MaxStreams < 0 {
		return nil, configErr("MaxStreams", "negative")
	}
	if cfg.MaxStreams == 0 {
		cfg.MaxStreams = DefaultMaxStreams
	}
	if cfg.NominalFrequency == 0 {
		cfg.NominalFrequency = DefaultNominalFrequency
	}
	if cfg.ASDUQueue < 0 {
		return nil, configErr("ASDUQueue", "negative")
	}
	if cfg.ASDUQueue == 0 {
		cfg.ASDUQueue = DefaultASDUQueue
	}
	sub := &Subscription{s: s, cfg: cfg, events: make(chan Event, cfg.EventQueue), streams: map[StreamKey]*stream{}}
	if cfg.OnASDU == nil && cfg.SampleQueue > 0 {
		sub.samples = make(chan Sample, cfg.SampleQueue)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	if cfg.OnASDU != nil {
		sub.asdus = newASDUQueue(sub, cfg.ASDUQueue)
	}
	s.subs = append(s.subs, sub)
	return sub, nil
}

// Close stops Run and closes every subscription. It does not close the
// transport. Run returns nil, also when it is waiting for a frame on a
// transport that delivers none: Close ends the context Run gives to the
// transport's Recv. Close does not wait for Run to return. It waits for
// the OnASDU calls in progress as [Subscription.Close] does, and stops
// the OnDecodeError calls and waits for those queued (see
// [SubscriberConfig.DecodeErrorQueue]), and waits for a call of
// SubscriberConfig.Now in progress (since v1.36.0; one that has not
// returned is counted in [SubscriberCounters].ClockAbandoned), at most
// [DefaultCloseTimeout] in all, and then returns
// [context.DeadlineExceeded]. Close is safe to call
// more than once and from multiple goroutines, OnASDU and OnDecodeError
// included.
func (s *Subscriber) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	subs := s.subs
	s.subs = nil
	if s.done != nil {
		close(s.done)
	}
	s.mu.Unlock()
	s.decodeErrs.Close()
	ctx, cancel := context.WithTimeout(context.Background(), DefaultCloseTimeout)
	defer cancel()
	var err error
	for _, sub := range subs {
		if e := sub.closeWait(ctx); e != nil && err == nil {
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

// Run receives frames until ctx is done or the subscriber is closed
// (both return nil), or the transport fails. It also runs timeout
// supervision, in a goroutine that has ended when Run returns.
func (s *Subscriber) Run(ctx context.Context) error {
	if s.t == nil {
		return configErr("Transport", "nil transport; use HandleFrame")
	}
	ctx, cancel := context.WithCancel(ctx)
	var supervision sync.WaitGroup
	defer supervision.Wait() // after cancel
	defer cancel()
	supervision.Go(func() { s.supervise(ctx, cancel) })
	sr, _ := s.t.(l2.SourceReceiver)
	for {
		raw, from, err := s.recv(ctx, sr)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrClosed) || s.isClosed() {
				return nil //nolint:nilerr // cancellation and Close are a normal stop
			}
			return err
		}
		s.HandleFrameFrom(raw, from)
		if s.isClosed() {
			return nil
		}
	}
}

func (s *Subscriber) isClosed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closed
}

// supervise runs the timeout checks until ctx is done or the subscriber
// is closed; on Close it calls stop, which ends Run's context and with it
// a Recv that waits for a frame. It calls no application code: the
// Metrics calls and log records of a timeout are queued (see
// ObservationStats).
func (s *Subscriber) supervise(ctx context.Context, stop context.CancelFunc) {
	t := time.NewTicker(s.cfg.SupervisionInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.done:
			stop()
			return
		case <-t.C:
			s.CheckTimeouts()
		}
	}
}

// CheckTimeouts runs one timeout check (Run calls it periodically).
func (s *Subscriber) CheckTimeouts() {
	mono := time.Now()
	now := s.stampAt(mono)
	s.mu.RLock()
	subs := s.subs
	s.mu.RUnlock()
	for _, sub := range subs {
		sub.checkTimeouts(now, mono)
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

// HandleFrame decodes and dispatches one raw Ethernet frame. Frames of
// other EtherTypes are ignored. It must not be called concurrently with
// itself or with Run (the decoder reuses its storage).
func (s *Subscriber) HandleFrame(raw []byte) { s.HandleFrameFrom(raw, netip.AddrPort{}) }

// HandleFrameFrom is [Subscriber.HandleFrame] for a frame received from
// the network address from, which is reported as Frame.From. Run calls
// it when the transport is an [l2.SourceReceiver]. It must not be
// called concurrently with itself, HandleFrame or Run.
func (s *Subscriber) HandleFrameFrom(raw []byte, from netip.AddrPort) {
	mono := time.Now()
	now := s.stampAt(mono)
	f := &s.frame
	if err := DecodeInto(f, raw, s.cfg.Limits); err != nil {
		if errors.Is(err, ErrNotSV) {
			return
		}
		s.dropped(reasonDecode)
		s.logger.Debug("sv: decode failed", "error", err)
		if s.cfg.OnDecodeError != nil {
			s.callOnDecodeError(raw, err)
		}
		return
	}
	f.From = from
	if f.Simulation && !s.cfg.AcceptSimulation {
		s.dropped(reasonSimulation)
		return
	}
	s.mu.RLock()
	subs := s.subs
	s.mu.RUnlock()
	matched := false
	for _, sub := range subs {
		if sub.process(f, now, mono) {
			matched = true
		}
	}
	if !matched {
		s.dropped(reasonFiltered)
	}
}

func (sub *Subscription) matchesFrame(f *Frame) bool {
	c := &sub.cfg
	if !c.Dst.IsZero() && c.Dst != f.Dst {
		return false
	}
	if !c.Src.IsZero() && c.Src != f.Src {
		return false
	}
	if len(c.AppIDs) > 0 && !slices.Contains(c.AppIDs, f.AppID) {
		return false
	}
	return true
}

// process handles the ASDUs of f that match; it reports whether any did.
// The ASDUs accepted for OnASDU are queued together, with one copy of f.
func (sub *Subscription) process(f *Frame, now, mono time.Time) bool {
	if !sub.matchesFrame(f) {
		return false
	}
	matched := false
	for i := range f.PDU.ASDUs {
		a := &f.PDU.ASDUs[i]
		if sub.cfg.SvID != "" && a.SvID != sub.cfg.SvID {
			continue
		}
		matched = true
		sub.s.asdus.Add(1)
		sub.s.obs.asduReceived(a.SvID)
		sub.handleASDU(f, i, a, now, mono)
	}
	if len(sub.pend) > 0 {
		sub.asdus.put(f, now, sub.pend)
		clear(sub.pend)
		sub.pend = sub.pend[:0]
	}
	return matched
}

func (sub *Subscription) handleASDU(f *Frame, idx int, a *ASDU, now, mono time.Time) {
	key := StreamKey{Src: f.Src, AppID: f.AppID, SvID: a.SvID}
	sub.mu.Lock()
	if sub.closed {
		sub.mu.Unlock()
		return
	}
	st := sub.streams[key]
	if st == nil {
		if len(sub.streams) >= sub.cfg.MaxStreams {
			// No stream is replaced: the streams supervised keep
			// their state, the ASDU of the new one is dropped.
			sub.refused++
			first := !sub.refusedLogged
			sub.refusedLogged = true
			sub.mu.Unlock()
			if first {
				sub.s.logger.Warn("sv: subscription supervises MaxStreams streams, ASDUs of further streams are dropped",
					"maxStreams", sub.cfg.MaxStreams, "stream", key.String())
			}
			sub.s.dropped(reasonStreams)
			return
		}
		st = &stream{st: Stats{Stream: key, SmpCntWrap: 65536}}
		st.wrap = sub.cfg.SmpCntWrap
		sub.streams[key] = st
	}
	// Simulation (9-2 5.3.3.4.4 S bit, 7-4 LPHD.Sim): as for GOOSE, once
	// a simulated ASDU of this stream was accepted the real ones are
	// ignored, so the two streams are not interleaved.
	if f.Simulation {
		st.simSeen = true
	} else if st.simSeen {
		sub.mu.Unlock()
		sub.s.dropped(reasonSimulation)
		return
	}
	if idx == 0 || st.st.Frames == 0 {
		st.st.Frames++
	}
	st.st.ASDUs++
	if st.st.First.IsZero() {
		st.st.First = now
	}
	st.st.Last = now
	st.lastMono = mono
	sub.updateRate(st, mono)

	if err := sub.validate(a); err != nil {
		st.st.Invalid++
		st.st.Status = StatusInvalid
		ev := Event{Kind: EventInvalid, Stream: key, Time: now, SmpCnt: a.SmpCnt, SmpSynch: a.SmpSynch, ConfRev: a.ConfRev, Err: err}
		sub.mu.Unlock()
		sub.emit(ev)
		return
	}

	var evs [4]Event
	ne := 0
	base := Event{Stream: key, Time: now, SmpCnt: a.SmpCnt, SmpSynch: a.SmpSynch, ConfRev: a.ConfRev}
	restored := st.st.Status == StatusTimeout
	if restored {
		ev := base
		ev.Kind = EventRestored
		evs[ne] = ev
		ne++
	}
	st.st.Status = StatusOK
	st.st.Simulation = f.Simulation
	if st.wrap == 0 && a.HasSmpRate && a.SmpRate > 0 {
		mod := SmpPerPeriod
		if a.HasSmpMod {
			mod = a.SmpMod
		}
		st.wrap = DefaultSmpCntWrap(SamplesPerSecond(a.SmpRate, mod, sub.cfg.NominalFrequency))
	}
	if st.wrap == 0 && sub.cfg.SmpRate > 0 {
		st.wrap = DefaultSmpCntWrap(SamplesPerSecond(sub.cfg.SmpRate, sub.cfg.SmpMod, sub.cfg.NominalFrequency))
	}
	lost := 0
	deliver := true
	if !st.have {
		st.have = true
		ev := base
		ev.Kind = EventStart
		evs[ne] = ev
		ne++
	} else {
		if a.SmpSynch != st.st.SmpSynch {
			ev := base
			ev.Kind = EventSynch
			evs[ne] = ev
			ne++
		}
		if a.ConfRev != st.st.ConfRev {
			ev := base
			ev.Kind = EventConfRev
			evs[ne] = ev
			ne++
		}
		kind, n := st.sequence(a.SmpCnt)
		if restored && (kind == EventOutOfOrder || kind == EventDuplicate) {
			// After a timeout an older or equal counter is a restarted
			// publisher, not a late ASDU: accept it (EventRestored was
			// reported). A forward jump is still reported as a gap.
			kind = 0
		}
		if kind == EventOutOfOrder {
			st.ooo++
			if a.SmpCnt == 0 || st.ooo >= ResyncAfter {
				kind = EventResync
			}
		}
		if kind != EventOutOfOrder {
			st.ooo = 0
		}
		switch kind {
		case EventResync:
			st.st.Resyncs++
			ev := base
			ev.Kind = EventResync
			evs[ne] = ev
			ne++
		case EventGap:
			lost = n
			st.st.Lost += uint64(max(n, 0)) // sequence reports gaps as 1..w/2
			ev := base
			ev.Kind, ev.Lost = EventGap, n
			evs[ne] = ev
			ne++
		case EventDuplicate:
			st.st.Duplicates++
			deliver = false
			ev := base
			ev.Kind = EventDuplicate
			evs[ne] = ev
			ne++
		case EventOutOfOrder:
			st.st.OutOfOrder++
			deliver = false
			ev := base
			ev.Kind = EventOutOfOrder
			evs[ne] = ev
			ne++
		default: // in sequence
		}
	}
	if deliver {
		st.st.LastSmpCnt = a.SmpCnt
	}
	st.st.SmpSynch = a.SmpSynch
	st.st.ConfRev = a.ConfRev
	if st.wrap > 0 {
		st.st.SmpCntWrap = st.wrap
	}
	sub.mu.Unlock()

	for i := 0; i < ne; i++ {
		sub.emit(evs[i])
	}
	if !deliver {
		return
	}
	if sub.asdus != nil {
		sub.pend = append(sub.pend, pendingASDU{idx: idx, key: key, lost: lost, st: st})
		return
	}
	if sub.samples != nil {
		ac := *a
		ac.Sample = clone(a.Sample)
		fc := *f
		fc.PDU.ASDUs = nil
		fc.PDU.Security = clone(f.PDU.Security)
		fc.strs = nil
		if f.VLAN != nil {
			v := *f.VLAN // DecodeInto reuses the tag
			fc.VLAN = &v
		}
		sub.mu.Lock()
		if !sub.closed {
			select {
			case sub.samples <- Sample{Stream: key, Received: now, Frame: &fc, Index: idx, ASDU: &ac, Lost: lost, Dropped: st.dropped}:
				st.dropped = 0
			default:
				st.st.QueueDrops++
				st.dropped++
			}
		}
		sub.mu.Unlock()
	}
}

// sequence classifies cnt against the last accepted counter.
func (st *stream) sequence(cnt uint16) (EventKind, int) {
	last := int(st.st.LastSmpCnt)
	c := int(cnt)
	w := st.wrap
	if w == 0 {
		w = 65536
		// Learn the modulus from the first wrap to 0.
		if c == 0 && last > 0 && last < 65535 && !st.learned {
			st.learned = true
			st.wrap = last + 1
			return 0, 0
		}
	}
	if c == last {
		return EventDuplicate, 0
	}
	if c >= w || last >= w {
		// Counter outside the expected modulus: resynchronize.
		return 0, 0
	}
	exp := (last + 1) % w
	d := (c - exp + w) % w
	switch {
	case d == 0:
		return 0, 0
	case d < w/2:
		return EventGap, d
	default:
		return EventOutOfOrder, 0
	}
}

func (sub *Subscription) updateRate(st *stream, now time.Time) {
	if st.winAt.IsZero() {
		st.winAt = now
	}
	st.winN++
	if el := now.Sub(st.winAt); el >= rateWindow {
		st.st.Rate = float64(st.winN) / el.Seconds()
		st.winAt, st.winN = now, 0
	}
}

func (sub *Subscription) validate(a *ASDU) error {
	c := &sub.cfg
	if c.DatSet != "" && a.DatSet != "" && a.DatSet != c.DatSet { // datSet is optional on the wire
		return &ValidationError{SvID: a.SvID, Field: "datSet", Want: c.DatSet, Got: a.DatSet, Err: ErrDatSetMismatch}
	}
	if c.ConfRev != 0 && a.ConfRev != c.ConfRev {
		return &ValidationError{SvID: a.SvID, Field: "confRev", Want: fmt.Sprint(c.ConfRev), Got: fmt.Sprint(a.ConfRev), Err: ErrConfRevMismatch}
	}
	if c.SmpRate != 0 && a.HasSmpRate && (a.SmpRate != c.SmpRate || (a.HasSmpMod && a.SmpMod != c.SmpMod)) {
		return &ValidationError{SvID: a.SvID, Field: "smpRate", Want: fmt.Sprintf("%d %v", c.SmpRate, c.SmpMod), Got: fmt.Sprintf("%d %v", a.SmpRate, a.SmpMod), Err: ErrSmpRateMismatch}
	}
	if c.SampleSize != 0 && len(a.Sample) != c.SampleSize {
		return &ValidationError{SvID: a.SvID, Field: "sample", Want: fmt.Sprint(c.SampleSize), Got: fmt.Sprint(len(a.Sample)), Err: ErrSampleSizeMismatch}
	}
	return nil
}

func (sub *Subscription) checkTimeouts(now, mono time.Time) {
	sub.mu.Lock()
	var evs []Event
	for k, st := range sub.streams {
		if st.st.Status != StatusTimeout && mono.Sub(st.lastMono) > sub.cfg.Timeout {
			st.st.Status = StatusTimeout
			st.st.Timeouts++
			st.st.Rate = 0
			st.winAt, st.winN = time.Time{}, 0
			evs = append(evs, Event{Kind: EventTimeout, Stream: k, Time: now, SmpSynch: st.st.SmpSynch, ConfRev: st.st.ConfRev})
		}
	}
	sub.mu.Unlock()
	for _, ev := range evs {
		sub.emit(ev)
	}
}

func (sub *Subscription) emit(ev Event) {
	sub.mu.Lock()
	if sub.closed {
		sub.mu.Unlock()
		return
	}
	// Non-blocking send under the lock, so shut cannot close the
	// channel concurrently.
	dropped := false
	ev.LostBefore = sub.evLost
	select {
	case sub.events <- ev:
		sub.evLost = 0
	default:
		dropped = true
		sub.evLost++
	}
	sub.mu.Unlock()
	sub.s.events.Add(1)
	if dropped {
		sub.s.eventsDropped.Add(1)
	}
	sub.s.obs.event(ev.Stream.SvID, ev.Kind, dropped)
}

// callOnASDU hands smp to OnASDU. A call that does not return normally
// is logged with its stack and counted; the next ASDU is handed to
// OnASDU as usual.
func (sub *Subscription) callOnASDU(smp *Sample) {
	defer sub.recoverOnASDU(smp)
	sub.cfg.OnASDU(smp)
}

// recoverOnASDU is deferred by callOnASDU, so that recover is called by
// the deferred function itself.
func (sub *Subscription) recoverOnASDU(smp *Sample) {
	if r := recover(); r != nil {
		sub.recovered.Add(1)
		sub.s.logger.Error("sv: OnASDU callback recovered", "stream", smp.Stream.String(), "value", panicval.String(r), "stack", string(debug.Stack()))
	}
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
			s.logger.Error("sv: OnDecodeError callback recovered", "value", panicval.String(r), "stack", string(debug.Stack()))
			return
		}
		if !normal {
			s.recovered.Add(1)
			s.logger.Error("sv: OnDecodeError callback called runtime.Goexit")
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

// Counters returns the counters of the subscription as a whole.
func (sub *Subscription) Counters() SubscriptionCounters {
	sub.mu.Lock()
	refused := sub.refused
	sub.mu.Unlock()
	return SubscriptionCounters{StreamsRefused: refused, CallbacksRecovered: sub.recovered.Load(), CloseAbandoned: sub.closeAbandoned.Load()}
}

// Events returns the supervision event channel. It is closed when the
// subscription or the subscriber is closed.
func (sub *Subscription) Events() <-chan Event { return sub.events }

// Samples returns the sample channel (nil unless SampleQueue > 0 and
// OnASDU is nil). It is closed with the subscription.
func (sub *Subscription) Samples() <-chan Sample { return sub.samples }

// Stats returns the counters of every stream seen, sorted by key.
func (sub *Subscription) Stats() []Stats {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	out := make([]Stats, 0, len(sub.streams))
	for _, st := range sub.streams {
		out = append(out, st.st)
	}
	slices.SortFunc(out, func(a, b Stats) int {
		if c := compareStr(a.Stream.SvID, b.Stream.SvID); c != 0 {
			return c
		}
		if c := compareStr(a.Stream.Src.String(), b.Stream.Src.String()); c != 0 {
			return c
		}
		return int(a.Stream.AppID) - int(b.Stream.AppID)
	})
	return out
}

func compareStr(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// Close removes the subscription and closes its channels. No OnASDU
// call starts after Close, and the frames still queued for OnASDU are
// not delivered. Close waits for an OnASDU call in progress at most
// [DefaultCloseTimeout]: a call that has not returned by then is
// abandoned, counted in SubscriptionCounters.CloseAbandoned, and Close
// returns [context.DeadlineExceeded]; the subscription's goroutine ends
// when the call returns. Called from OnASDU, Close does not wait for its
// own call. Close is safe to call more than once.
func (sub *Subscription) Close() error {
	s := sub.s
	s.mu.Lock()
	if i := slices.Index(s.subs, sub); i >= 0 {
		s.subs = slices.Delete(slices.Clone(s.subs), i, i+1)
	}
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), DefaultCloseTimeout)
	defer cancel()
	return sub.closeWait(ctx)
}

// closeWait closes the subscription and waits for its OnASDU goroutine
// until ctx is done.
func (sub *Subscription) closeWait(ctx context.Context) error {
	sub.shut()
	if sub.asdus == nil {
		return nil
	}
	return sub.asdus.wait(ctx)
}

func (sub *Subscription) shut() {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if sub.closed {
		return
	}
	sub.closed = true
	close(sub.events)
	if sub.samples != nil {
		close(sub.samples)
	}
	if sub.asdus != nil {
		sub.asdus.close()
	}
}
