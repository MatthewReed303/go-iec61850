// SPDX-License-Identifier: MIT

package goose

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-iec61850/internal/obs"
	"github.com/otfabric/go-iec61850/internal/panicval"
	"github.com/otfabric/go-iec61850/internal/stamp"
)

// Metrics receives counters from publishers and subscribers. Embed
// [NopMetrics] to implement only the hooks you need.
//
// The methods are never called on the goroutine that sends or receives
// frames, nor on a supervision timer: each call is queued, in order, for
// a goroutine of the publisher or subscriber that makes the calls one at
// a time (see [ObservationStats]). A queued call holds no lock of the
// library, so a method may call any method of the publisher or
// subscriber. A call that arrives while the queue holds
// [DefaultObservationQueue] calls (or the configured ObservationQueue)
// is dropped and counted in ObservationStats.Dropped; the library's own
// counters ([Subscriber.Counters], [PublisherState]) count every frame.
// Before v1.32.0 the methods were called on the sending and receiving
// goroutines.
type Metrics interface {
	// FrameSent is called after a frame has been handed to the
	// transport. retransmission is false for the first frame of a new
	// state (sqNum 0).
	FrameSent(gocbRef string, retransmission bool)

	// SendError is called when the transport rejected a frame.
	SendError(gocbRef string, err error)

	// FrameReceived is called for every decoded frame that matched at
	// least one subscription.
	FrameReceived(gocbRef string)

	// FrameDropped is called for a received frame that was discarded
	// before reaching a subscription. reason is one of "decode",
	// "simulation", "filtered", or "streams" (a subscription that
	// supervises SubscriptionConfig.MaxStreams streams dropped the frame
	// of a new stream).
	FrameDropped(reason string)

	// Event is called for every subscriber event, including events
	// dropped because the event queue was full (dropped == true).
	Event(gocbRef string, kind EventKind, dropped bool)
}

// NopMetrics is a [Metrics] implementation that does nothing.
type NopMetrics struct{}

// FrameSent implements [Metrics].
func (NopMetrics) FrameSent(string, bool) {}

// SendError implements [Metrics].
func (NopMetrics) SendError(string, error) {}

// FrameReceived implements [Metrics].
func (NopMetrics) FrameReceived(string) {}

// FrameDropped implements [Metrics].
func (NopMetrics) FrameDropped(string) {}

// Event implements [Metrics].
func (NopMetrics) Event(string, EventKind, bool) {}

// DefaultObservationQueue is the default of
// SubscriberConfig.ObservationQueue and PublisherConfig.ObservationQueue:
// the number of Metrics calls queued for the goroutine that makes them.
const DefaultObservationQueue = 1024

// ObservationStats counts the observations of a publisher or subscriber:
// its [Metrics] calls and the records of its Logger.
//
// Both are delivered off the sending and receiving goroutines, each in
// order on a goroutine of its own that is started when an observation is
// queued and ends when none is left: the Metrics calls through a queue
// of ObservationQueue calls, the log records through a queue of 256.
// The two are not ordered with respect to each other. The Logger's
// handler (Enabled, Handle, WithAttrs, WithGroup) runs only on the
// delivering goroutine: a record is queued unless the handler declined
// its level when last asked, less than a second ago (so a level enabled
// later is seen within a second), and its values are formatted when it
// is delivered. Close stops the deliveries: it waits for the
// observations queued before it within its bound, and later ones are
// dropped.
type ObservationStats struct {
	// Delivered is the number of Metrics calls and log records
	// delivered.
	Delivered uint64

	// Dropped is the number of observations not delivered: queued while
	// the queue was full or after Close, or still queued when Close
	// stopped waiting. A log record dropped is not built at all.
	Dropped uint64

	// Recovered is the number of Metrics calls and log handler calls
	// that panicked. A Metrics panic is logged at error level with its
	// stack (through the log queue).
	Recovered uint64

	// Exited is the number of those calls that called runtime.Goexit;
	// the next observation is delivered on a new goroutine.
	Exited uint64

	// Abandoned is the number of closes that stopped waiting for the
	// observations because their bound ended first.
	Abandoned uint64
}

// obsOp is a Metrics method.
type obsOp uint8

const (
	opFrameSent obsOp = iota + 1
	opSendError
	opFrameReceived
	opFrameDropped
	opEvent
)

var obsOpNames = [...]string{opFrameSent: "FrameSent", opSendError: "SendError", opFrameReceived: "FrameReceived", opFrameDropped: "FrameDropped", opEvent: "Event"}

// observation is one queued Metrics call. It holds strings the frame or
// the configuration already holds, so queueing it allocates nothing.
type observation struct {
	op   obsOp
	flag bool // retransmission (FrameSent), dropped (Event)
	kind EventKind
	ref  string // gocbRef, or the FrameDropped reason
	err  error
}

// observer delivers the Metrics calls and log records of a publisher or
// subscriber off its sending and receiving goroutines.
type observer struct {
	m         Metrics
	lane      *obs.Lane[observation] // nil without Metrics
	logs      *obs.Logs
	log       *slog.Logger
	recovered *atomic.Uint64 // CallbacksRecovered of the owner; may be nil
	cur       obsOp          // the call being delivered (lane goroutine only)
}

func newObserver(m Metrics, logger *slog.Logger, queue int, recovered *atomic.Uint64) *observer {
	o := &observer{m: m, recovered: recovered}
	o.logs = obs.NewLogs(logger, nil)
	o.log = o.logs.Logger()
	if m != nil {
		o.lane = obs.New(queue, o.deliver, o.panicked, o.exited)
	}
	return o
}

func (o *observer) deliver(ob observation) {
	o.cur = ob.op
	switch ob.op {
	case opFrameSent:
		o.m.FrameSent(ob.ref, ob.flag)
	case opSendError:
		o.m.SendError(ob.ref, ob.err)
	case opFrameReceived:
		o.m.FrameReceived(ob.ref)
	case opFrameDropped:
		o.m.FrameDropped(ob.ref)
	case opEvent:
		o.m.Event(ob.ref, ob.kind, ob.flag)
	}
}

func (o *observer) panicked(v any, stack []byte) {
	if o.recovered != nil {
		o.recovered.Add(1)
	}
	o.log.Error("goose: Metrics callback recovered", "hook", obsOpNames[o.cur], "value", panicval.String(v), "stack", string(stack))
}

func (o *observer) exited() {
	if o.recovered != nil {
		o.recovered.Add(1)
	}
	o.log.Error("goose: Metrics callback called runtime.Goexit", "hook", obsOpNames[o.cur])
}

func (o *observer) put(ob observation) {
	if o.lane != nil {
		o.lane.Put(ob)
	}
}

func (o *observer) frameSent(gocbRef string, retrans bool) {
	o.put(observation{op: opFrameSent, ref: gocbRef, flag: retrans})
}

func (o *observer) sendError(gocbRef string, err error) {
	o.put(observation{op: opSendError, ref: gocbRef, err: err})
}

func (o *observer) frameReceived(gocbRef string) {
	o.put(observation{op: opFrameReceived, ref: gocbRef})
}

func (o *observer) frameDropped(reason string) {
	o.put(observation{op: opFrameDropped, ref: reason})
}

func (o *observer) event(gocbRef string, kind EventKind, dropped bool) {
	o.put(observation{op: opEvent, ref: gocbRef, kind: kind, flag: dropped})
}

func (o *observer) stats() ObservationStats {
	st := o.logs.Stats()
	if o.lane != nil {
		st = st.Add(o.lane.Stats())
	}
	return ObservationStats(st)
}

func (o *observer) flush(ctx context.Context) error {
	if o.lane != nil {
		if err := o.lane.Flush(ctx); err != nil {
			return err
		}
	}
	return o.logs.Flush(ctx)
}

// stampSource returns the sampler of clock, or of now with quality tq,
// or nil (the host clock) when both are nil.
func stampSource(clock func() (time.Time, uint8), now func() time.Time, tq uint8) *stamp.Sampler {
	switch {
	case clock != nil:
		return stamp.New(clock, tq).Prime()
	case now != nil:
		return stamp.New(func() (time.Time, uint8) { return now(), tq }, tq).Prime()
	}
	return nil
}

// shut stops queueing; what is queued is still delivered.
func (o *observer) shut() {
	if o.lane != nil {
		o.lane.Shut()
	}
	o.logs.Shut()
}

// close stops the deliveries, waiting for what is queued within ctx.
func (o *observer) close(ctx context.Context) error {
	var err error
	if o.lane != nil {
		err = o.lane.Close(ctx)
	}
	if e := o.logs.Close(ctx); e != nil && err == nil {
		err = e
	}
	return err
}
