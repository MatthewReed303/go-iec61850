// SPDX-License-Identifier: MIT

// Package callq runs observational application callbacks off the
// goroutine that observed the event: in order, one at a time, on one
// goroutine, through a bounded queue whose overflow is dropped and
// counted.
//
// The goroutine is started when a call is queued and none runs, and ends
// when the queue is empty, so a Queue leaves no goroutine behind once its
// calls have returned. A call that blocks holds only the goroutine of the
// queue: further calls are queued up to the limit, then dropped. Close
// stops the queue taking calls, and Wait waits, within a context, for the
// calls already queued.
package callq

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/otfabric/go-iec61850/internal/goid"
)

// Queue is a bounded queue of calls. The zero value is not usable; use
// New.
type Queue struct {
	mu      sync.Mutex
	items   []func()
	limit   int
	running bool
	closed  bool          // Put discards
	idle    chan struct{} // closed when running becomes false; made by Wait
	id      atomic.Uint64 // the goroutine that runs the calls

	onExit func() // called when a call ended its goroutine (runtime.Goexit)

	dropped   atomic.Uint64
	exited    atomic.Uint64
	abandoned atomic.Uint64
}

// New returns a queue of at most limit calls (limit > 0). onExit, if not
// nil, is called on the goroutine of the queue when a call ended it with
// runtime.Goexit; the queue then goes on with the next call on a new
// goroutine.
func New(limit int, onExit func()) *Queue {
	return &Queue{limit: limit, onExit: onExit}
}

// Put queues fn and reports true, or drops it, counted, and reports false
// when the queue holds its limit. After Close it discards fn, uncounted,
// and reports false. It never waits for a call.
func (q *Queue) Put(fn func()) bool {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return false
	}
	if len(q.items) >= q.limit {
		q.mu.Unlock()
		q.dropped.Add(1)
		return false
	}
	q.items = append(q.items, fn)
	start := !q.running
	q.running = true
	q.mu.Unlock()
	if start {
		go q.run()
	}
	return true
}

// Dropped returns the number of calls Put dropped.
func (q *Queue) Dropped() uint64 { return q.dropped.Load() }

// Exited returns the number of calls that called runtime.Goexit.
func (q *Queue) Exited() uint64 { return q.exited.Load() }

// Abandoned returns the number of Wait calls that ended with their
// context while a call was queued or running.
func (q *Queue) Abandoned() uint64 { return q.abandoned.Load() }

// Idle reports whether no call is queued or running.
func (q *Queue) Idle() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return !q.running
}

// Close makes Put discard further calls. The calls already queued still
// run.
func (q *Queue) Close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
}

// Wait waits until no call is queued or running, or until ctx is done:
// then it counts the wait in Abandoned and returns ctx's error. Called
// from a call of the queue it returns nil at once: that call would wait
// for itself.
func (q *Queue) Wait(ctx context.Context) error {
	q.mu.Lock()
	if !q.running {
		q.mu.Unlock()
		return nil
	}
	if q.idle == nil {
		q.idle = make(chan struct{})
	}
	idle := q.idle
	q.mu.Unlock()
	if goid.ID() == q.id.Load() {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		q.abandoned.Add(1)
		return ctx.Err()
	}
}

// stoppedLocked records that no call runs; q.mu is held.
func (q *Queue) stoppedLocked() {
	q.running = false
	if q.idle != nil {
		close(q.idle)
		q.idle = nil
	}
}

func (q *Queue) run() {
	q.id.Store(goid.ID())
	normal := false
	defer func() {
		if normal {
			return
		}
		// A call ended this goroutine with runtime.Goexit.
		q.exited.Add(1)
		if q.onExit != nil {
			q.onExit()
		}
		q.mu.Lock()
		more := len(q.items) > 0
		if !more {
			q.stoppedLocked()
		}
		q.mu.Unlock()
		if more {
			go q.run()
		}
	}()
	for {
		q.mu.Lock()
		if len(q.items) == 0 {
			q.stoppedLocked()
			q.mu.Unlock()
			normal = true
			return
		}
		fn := q.items[0]
		q.items[0] = nil
		q.items = q.items[1:]
		q.mu.Unlock()
		fn()
	}
}
