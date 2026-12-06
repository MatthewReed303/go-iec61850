// SPDX-License-Identifier: MIT

// Package obs delivers observations (the calls of an application's
// Metrics and the records of its slog.Handler) off the goroutine that
// made them: a protocol worker puts an observation in a bounded lane and
// goes on at once; one goroutine of the lane makes the calls, in order,
// one at a time. A lane that is full drops the observation and counts
// it. Putting an observation allocates nothing once the lane's ring has
// been allocated (on first use).
//
// The goroutine is started when an observation is queued and none runs,
// and ends when the lane is empty, so a lane leaves no goroutine behind
// once its calls have returned. A call that blocks holds only that
// goroutine.
package obs

import (
	"context"
	"runtime/debug"
	"sync"
	"sync/atomic"

	"github.com/otfabric/go-iec61850/internal/oncall"
)

// Stats counts the observations of one or more lanes.
type Stats struct {
	// Delivered is the number of observations whose call returned.
	Delivered uint64
	// Dropped is the number of observations not delivered: queued while
	// the lane was full or closed, or still queued when a Close stopped
	// waiting.
	Dropped uint64
	// Recovered is the number of calls that panicked.
	Recovered uint64
	// Exited is the number of calls that called runtime.Goexit.
	Exited uint64
	// Abandoned is the number of Close calls that stopped waiting for the
	// lane because their context or the wait's bound (5 s) ended first,
	// of Flush calls that stopped at the bound, and of Close and Flush
	// calls on a goroutine of another lane while this lane delivered,
	// which do not wait for it. It only grows.
	Abandoned uint64
}

// Add returns the sum of s and o.
func (s Stats) Add(o Stats) Stats {
	return Stats{
		Delivered: s.Delivered + o.Delivered,
		Dropped:   s.Dropped + o.Dropped,
		Recovered: s.Recovered + o.Recovered,
		Exited:    s.Exited + o.Exited,
		Abandoned: s.Abandoned + o.Abandoned,
	}
}

// Lane is a bounded queue of observations of type T and the goroutine
// that delivers them. The zero value is not usable; use New.
type Lane[T any] struct {
	size    int
	deliver func(T)
	onPanic func(value any, stack []byte)
	onExit  func()
	run     func() // loop, kept as a func value: starting it allocates nothing

	mu       sync.Mutex
	ring     []T // allocated on the first Put
	head, n  int
	running  bool
	closed   bool // Put drops
	discard  bool // the goroutine drops what is queued
	idle     chan struct{}
	accepted uint64    // observations queued so far
	taken    uint64    // observations taken off the ring so far
	barriers []barrier // Flush calls waiting for taken to reach a count

	self oncall.Group // the delivering goroutine

	// calling is set while a deliver call runs; callAbandoned when a Close
	// stopped waiting for that call (counted in callsAbandoned and, until
	// it returns, callsRunning).
	calling, callAbandoned bool
	callsAbandoned         atomic.Uint64
	callsRunning           atomic.Int64

	delivered, dropped, recovered, exited, abandoned atomic.Uint64
}

type barrier struct {
	at   uint64
	done chan struct{}
}

// New returns a lane of at most size observations (size > 0) that calls
// deliver for each. onPanic, if not nil, is called on the lane's
// goroutine with the value and stack of a deliver call that panicked;
// onExit, if not nil, when a deliver call called runtime.Goexit, after a
// new goroutine took over the lane. Neither may call application code
// that can block: they run on the lane's goroutine with the next
// observations waiting.
func New[T any](size int, deliver func(T), onPanic func(any, []byte), onExit func()) *Lane[T] {
	q := &Lane[T]{size: size, deliver: deliver, onPanic: onPanic, onExit: onExit}
	q.run = func() { oncall.Run(oncall.Lane, &q.self, q.loop) }
	return q
}

// Put queues v and reports true, or drops it, counted, and reports false
// when the lane is full or closed. It never waits for a call.
func (q *Lane[T]) Put(v T) bool {
	q.mu.Lock()
	if q.closed || q.n == q.size {
		q.mu.Unlock()
		q.dropped.Add(1)
		return false
	}
	if q.ring == nil {
		q.ring = make([]T, q.size)
	}
	q.ring[(q.head+q.n)%q.size] = v
	q.n++
	q.accepted++
	start := !q.running
	q.running = true
	q.mu.Unlock()
	if start {
		go q.run()
	}
	return true
}

// Full reports whether a Put would drop. It counts nothing.
func (q *Lane[T]) Full() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.closed || q.n == q.size
}

// Len returns the number of observations queued and not yet taken by
// the goroutine.
func (q *Lane[T]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.n
}

// Idle reports whether nothing is queued and no goroutine delivers.
func (q *Lane[T]) Idle() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.n == 0 && !q.running
}

// Drop counts one observation dropped before it reached the lane.
func (q *Lane[T]) Drop() { q.dropped.Add(1) }

// CallsAbandoned returns the number of deliver calls a Close stopped
// waiting for (it only grows) and how many of them have not returned yet.
// A call is counted once, however many Close calls stop waiting for it.
func (q *Lane[T]) CallsAbandoned() (total uint64, running int) {
	return q.callsAbandoned.Load(), int(q.callsRunning.Load())
}

// abandonCallLocked counts the deliver call in progress, if any, as
// abandoned; q.mu is held.
func (q *Lane[T]) abandonCallLocked() {
	if q.calling && !q.callAbandoned {
		q.callAbandoned = true
		q.callsAbandoned.Add(1)
		q.callsRunning.Add(1)
	}
}

// callEndedLocked records that the deliver call in progress ended; q.mu
// is held.
func (q *Lane[T]) callEndedLocked() {
	q.calling = false
	if q.callAbandoned {
		q.callAbandoned = false
		q.callsRunning.Add(-1)
	}
}

// Stats returns the counts of the lane.
func (q *Lane[T]) Stats() Stats {
	return Stats{
		Delivered: q.delivered.Load(),
		Dropped:   q.dropped.Load(),
		Recovered: q.recovered.Load(),
		Exited:    q.exited.Load(),
		Abandoned: q.abandoned.Load(),
	}
}

// Flush waits until every observation queued before the call has been
// delivered or dropped, or until ctx is done or 5 s have passed: then it
// returns ctx's error or context.DeadlineExceeded, and counts itself in
// Abandoned at the 5 s. Called from the lane's goroutine it returns
// nil at once: it would wait for itself. Called from the goroutine of
// another lane while this one delivers, it cannot tell the two apart: it
// returns nil at once and counts itself in Abandoned.
func (q *Lane[T]) Flush(ctx context.Context) error {
	q.mu.Lock()
	if q.taken == q.accepted && !q.running {
		q.mu.Unlock()
		return nil
	}
	if q.skip() {
		q.mu.Unlock()
		return nil
	}
	b := barrier{at: q.accepted, done: make(chan struct{})}
	q.barriers = append(q.barriers, b)
	q.mu.Unlock()
	atBound, err := oncall.WaitBound(ctx, b.done)
	if atBound {
		q.abandoned.Add(1) // the bound, not the caller's context
	}
	return err
}

// skip reports whether a Flush or Close is called on the lane's goroutine
// and must not wait for it; a goroutine that may be another lane's is
// counted in Abandoned.
func (q *Lane[T]) skip() bool {
	switch oncall.Self(oncall.Lane, &q.self) {
	case oncall.Own:
		return true
	case oncall.Maybe:
		q.abandoned.Add(1)
		return true
	case oncall.Elsewhere:
		// Not recognised as one of the caller's own: the caller waits.
	}
	return false
}

// Close makes Put drop further observations and waits, until ctx is
// done and at most 5 s, for the goroutine to deliver those already
// queued and end. When ctx or the 5 s end first, the goroutine drops what
// is still queued (counted) and ends once the call in progress returns;
// Close counts itself in Abandoned, counts the call in progress in
// CallsAbandoned, and returns ctx's error or context.DeadlineExceeded.
// Called from the lane's goroutine it returns nil at once: the goroutine
// delivers what is queued after the call returns. Called from the
// goroutine of another lane while this one delivers, it returns nil at
// once as well and counts itself in Abandoned and the call in progress
// in CallsAbandoned.
func (q *Lane[T]) Close(ctx context.Context) error {
	q.mu.Lock()
	q.closed = true
	if !q.running {
		q.mu.Unlock()
		return nil
	}
	if q.idle == nil {
		q.idle = make(chan struct{})
	}
	idle := q.idle
	q.mu.Unlock()
	switch oncall.Self(oncall.Lane, &q.self) {
	case oncall.Own:
		return nil
	case oncall.Maybe:
		// Possibly another lane's goroutine: not waited for, and the
		// call in progress is counted as abandoned.
		q.mu.Lock()
		q.abandonCallLocked()
		q.mu.Unlock()
		q.abandoned.Add(1)
		return nil
	case oncall.Elsewhere:
		// Not recognised as the lane's own goroutine: wait, bounded.
	}
	if err := oncall.Wait(ctx, idle); err != nil {
		q.mu.Lock()
		q.discard = true
		q.abandonCallLocked()
		q.mu.Unlock()
		q.abandoned.Add(1)
		return err
	}
	return nil
}

// Shut makes Put drop further observations; those already queued are
// still delivered. It does not wait.
func (q *Lane[T]) Shut() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
}

// Abort makes Put drop further observations and the goroutine drop what
// is queued (counted); it does not wait.
func (q *Lane[T]) Abort() {
	q.mu.Lock()
	q.closed, q.discard = true, true
	q.mu.Unlock()
}

// releaseLocked closes the barriers that taken has reached; q.mu is held.
func (q *Lane[T]) releaseLocked() {
	if len(q.barriers) == 0 {
		return
	}
	kept := q.barriers[:0]
	for _, b := range q.barriers {
		if q.taken >= b.at {
			close(b.done)
			continue
		}
		kept = append(kept, b)
	}
	clear(q.barriers[len(kept):])
	q.barriers = kept
}

// stoppedLocked records that the goroutine ends; q.mu is held.
func (q *Lane[T]) stoppedLocked() {
	q.running = false
	q.releaseLocked()
	if q.idle != nil {
		close(q.idle)
		q.idle = nil
	}
}

func (q *Lane[T]) loop() {
	normal := false
	defer func() {
		if normal {
			return
		}
		// A call ended this goroutine with runtime.Goexit: a new one
		// takes over. onExit runs first, on this goroutine, so that it
		// never runs beside a deliver call; it runs no application code.
		q.exited.Add(1)
		if q.onExit != nil {
			q.onExit()
		}
		q.mu.Lock()
		q.callEndedLocked()
		q.taken++
		q.releaseLocked()
		more := q.n > 0
		if !more {
			q.stoppedLocked()
		}
		q.mu.Unlock()
		if more {
			go q.run()
		}
	}()
	var zero T
	for {
		q.mu.Lock()
		if q.n == 0 {
			q.stoppedLocked()
			q.mu.Unlock()
			normal = true
			return
		}
		v := q.ring[q.head]
		q.ring[q.head] = zero
		q.head = (q.head + 1) % q.size
		q.n--
		discard := q.discard
		if discard {
			q.taken++
			q.releaseLocked()
		} else {
			q.calling = true
		}
		q.mu.Unlock()
		if discard {
			q.dropped.Add(1)
			continue
		}
		if q.call(v) {
			q.delivered.Add(1)
		}
		q.mu.Lock()
		q.callEndedLocked()
		q.taken++
		q.releaseLocked()
		q.mu.Unlock()
	}
}

// call delivers v and reports whether the call returned normally. A
// panic is recovered and counted; a runtime.Goexit is not stopped.
func (q *Lane[T]) call(v T) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			q.recovered.Add(1)
			if q.onPanic != nil {
				q.onPanic(r, debug.Stack())
			}
		}
	}()
	q.deliver(v)
	return true
}
