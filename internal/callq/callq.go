// SPDX-License-Identifier: MIT

// Package callq runs observational application callbacks off the
// goroutine that observed the event: in order, one at a time, on one
// goroutine, through a bounded queue whose overflow is dropped and
// counted.
//
// The goroutine is started when a call is queued and none runs, and ends
// when the queue is empty, so a Queue needs no Close and leaves no
// goroutine behind once its calls have returned. A call that blocks holds
// only the goroutine of the queue: further calls are queued up to the
// limit, then dropped.
package callq

import (
	"sync"
	"sync/atomic"
)

// Queue is a bounded queue of calls. The zero value is not usable; use
// New.
type Queue struct {
	mu      sync.Mutex
	items   []func()
	limit   int
	running bool

	onExit func() // called when a call ended its goroutine (runtime.Goexit)

	dropped atomic.Uint64
	exited  atomic.Uint64
}

// New returns a queue of at most limit calls (limit > 0). onExit, if not
// nil, is called on the goroutine of the queue when a call ended it with
// runtime.Goexit; the queue then goes on with the next call on a new
// goroutine.
func New(limit int, onExit func()) *Queue {
	return &Queue{limit: limit, onExit: onExit}
}

// Put queues fn and reports true, or drops it, counted, and reports false
// when the queue holds its limit. It never waits for a call.
func (q *Queue) Put(fn func()) bool {
	q.mu.Lock()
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

// Idle reports whether no call is queued or running.
func (q *Queue) Idle() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return !q.running
}

func (q *Queue) run() {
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
		q.running = more
		q.mu.Unlock()
		if more {
			go q.run()
		}
	}()
	for {
		q.mu.Lock()
		if len(q.items) == 0 {
			q.running = false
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
