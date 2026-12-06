// SPDX-License-Identifier: MIT

// Package stamp keeps a library-owned reading of an application's clock,
// so that protocol timestamps carry the application's time and
// TimeQuality without a protocol worker calling the application.
//
// The application's clock is called on a goroutine of the Sampler, at
// most one at a time, when the last reading is older than [Refresh]. A
// timestamp is the last reading advanced by the Go runtime's monotonic
// clock since it was taken; a reading older than [MaxAge] (the clock
// blocks, or has not answered yet) is not used: the timestamp is then
// the host time with the fallback TimeQuality and ClockNotSynchronized
// set, since the library cannot vouch for the application's
// synchronisation.
//
// A wait for the Sampler ([Sampler.Wait], called by a Close) waits for a
// call of the clock in progress within its context and the bound of
// internal/oncall; a call it stops waiting for is counted as abandoned
// until it returns ([Sampler.Abandoned]).
package stamp

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-iec61850/internal/oncall"
)

const (
	// Refresh is the age of the last reading at which a timestamp asks
	// for a new one.
	Refresh = 100 * time.Millisecond

	// MaxAge is the age past which a reading is not used.
	MaxAge = 10 * time.Second

	// FirstWait bounds how long the first timestamp of a Sampler made by
	// New waits for the clock's first reading.
	FirstWait = 10 * time.Millisecond

	// NotSynchronized is the ClockNotSynchronized bit of the TimeQuality
	// octet (IEC 61850-8-1 8.1.3.7).
	NotSynchronized uint8 = 0x20
)

// Sampler reads an application clock off the callers' goroutines.
type Sampler struct {
	clock     func() (time.Time, uint8)
	fallback  uint8
	firstWait time.Duration
	readFn    func()

	cur      atomic.Pointer[reading]
	inflight atomic.Bool
	firstBy  atomic.Pointer[time.Time] // until when stamps wait for the first reading
	first    chan struct{}
	once     sync.Once

	reads, failed atomic.Uint64
	failedAt      atomic.Pointer[time.Time] // the host time of the last failed call

	// call is the call of the clock in progress, nil between calls.
	call atomic.Pointer[clockCall]
	// self is the goroutine that calls the clock, so that a Wait called
	// from the clock does not wait for itself.
	self oncall.Group
	// abandoned counts the calls a Wait stopped waiting for; running is
	// how many of them have not returned yet.
	abandoned atomic.Uint64
	running   atomic.Int64
}

// clockCall is one call of the clock.
type clockCall struct {
	done chan struct{} // closed when the call has returned (or ended)

	mu        sync.Mutex
	returned  bool
	abandoned bool
}

type reading struct {
	wall time.Time // the application's time, without a monotonic reading
	mono time.Time // the host time when it was read, with one
	q    uint8
}

// NewTime returns a Sampler of a clock without a TimeQuality.
func NewTime(now func() time.Time) *Sampler {
	return New(func() (time.Time, uint8) { return now(), 0 }, 0)
}

// New returns a Sampler of clock; fallback is the TimeQuality octet of
// the host time when no recent reading is available (NotSynchronized is
// added to it). The first reading starts with the first Now, or with
// Prime.
func New(clock func() (time.Time, uint8), fallback uint8) *Sampler {
	return NewWait(clock, fallback, FirstWait)
}

// NewWait is New with firstWait in place of FirstWait.
func NewWait(clock func() (time.Time, uint8), fallback uint8, firstWait time.Duration) *Sampler {
	s := &Sampler{clock: clock, fallback: fallback | NotSynchronized, firstWait: firstWait, first: make(chan struct{})}
	s.readFn = s.read
	return s
}

// Prime starts the first reading, on the Sampler's goroutine, and
// returns s.
func (s *Sampler) Prime() *Sampler {
	s.firstDeadline()
	s.refresh()
	return s
}

// firstDeadline returns until when stamps wait for the first reading:
// firstWait after the Sampler was primed or first asked for a stamp.
func (s *Sampler) firstDeadline() time.Time {
	if p := s.firstBy.Load(); p != nil {
		return *p
	}
	t := time.Now().Add(s.firstWait)
	s.firstBy.CompareAndSwap(nil, &t)
	return *s.firstBy.Load()
}

// Stats returns the number of clock calls that returned and of those
// that did not return normally (panic or runtime.Goexit).
func (s *Sampler) Stats() (reads, failed uint64) { return s.reads.Load(), s.failed.Load() }

// Now returns the timestamp for the host time now (from time.Now) and
// its TimeQuality octet. It never calls the clock. With wait, a call
// before the clock's first reading waits for it, until the first wait
// has passed since the Sampler was primed or first asked (so every early
// caller waits, all of them together at most the first wait); without,
// or later, such a call returns the host time. A stamp that waited for
// the first reading is that reading.
//
// now may be before the reading (a reading stored meanwhile, or a host
// time of the past): the stamp is then the reading moved back by the
// difference. A reading more than MaxAge from now, either way, is not
// used.
func (s *Sampler) Now(now time.Time, wait bool) (time.Time, uint8) {
	r := s.cur.Load()
	if r == nil {
		s.refresh()
		if d := time.Until(s.firstDeadline()); wait && d > 0 {
			t := time.NewTimer(d)
			select {
			case <-s.first:
			case <-t.C:
			}
			t.Stop()
			if r = s.cur.Load(); r != nil && now.Before(r.mono) {
				now = r.mono // the caller waited for this reading
			}
		}
		if r == nil {
			return now.Round(0), s.fallback
		}
	}
	age := now.Sub(r.mono)
	if age >= Refresh {
		s.refresh()
	}
	if age > MaxAge || age < -MaxAge {
		return now.Round(0), s.fallback
	}
	return r.wall.Add(age), r.q
}

// refresh starts a reading unless one is in progress or the clock
// failed less than Refresh ago.
func (s *Sampler) refresh() {
	if f := s.failedAt.Load(); f != nil && time.Since(*f) < Refresh {
		return // a clock that failed is called again Refresh later
	}
	if s.inflight.CompareAndSwap(false, true) {
		c := &clockCall{done: make(chan struct{})}
		s.call.Store(c)
		go oncall.Run(oncall.Clock, &s.self, func() { s.readCall(c) })
	}
}

// readCall runs readFn as the call c and records its end, also when the
// clock ends the goroutine with runtime.Goexit.
func (s *Sampler) readCall(c *clockCall) {
	defer func() {
		s.call.CompareAndSwap(c, nil)
		c.mu.Lock()
		c.returned = true
		if c.abandoned {
			s.running.Add(-1)
		}
		c.mu.Unlock()
		close(c.done)
	}()
	s.readFn()
}

// Wait waits for the call of the clock in progress, if any, until it
// returns, ctx is done or the bound of internal/oncall has passed; it
// then returns nil, ctx's error or context.DeadlineExceeded. A call it
// stops waiting for is counted in Abandoned, once, until it returns.
// Called from the clock it returns nil at once: the call returns after
// it; called from another Sampler's clock while this one's runs, it
// cannot tell the two apart and counts the call as abandoned.
func (s *Sampler) Wait(ctx context.Context) error {
	c := s.call.Load()
	if c == nil {
		return nil
	}
	switch oncall.Self(oncall.Clock, &s.self) {
	case oncall.Own:
		return nil
	case oncall.Maybe:
		s.abandon(c)
		return nil
	case oncall.Elsewhere:
		// Not recognised as the clock's goroutine: wait, bounded, below.
	}
	if err := oncall.Wait(ctx, c.done); err != nil {
		s.abandon(c)
		return err
	}
	return nil
}

// abandon counts c as abandoned, once, unless it has returned.
func (s *Sampler) abandon(c *clockCall) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.returned || c.abandoned {
		return
	}
	c.abandoned = true
	s.abandoned.Add(1)
	s.running.Add(1)
}

// Abandoned returns the number of calls of the clock a Wait stopped
// waiting for (it only grows) and how many of them have not returned yet.
func (s *Sampler) Abandoned() (total uint64, running int) {
	return s.abandoned.Load(), int(s.running.Load())
}

// read calls the clock once. A call that panics or calls runtime.Goexit
// is counted; the previous reading stays (and ages).
func (s *Sampler) read() {
	normal := false
	defer func() {
		_ = recover()
		if !normal {
			s.failed.Add(1)
			now := time.Now()
			s.failedAt.Store(&now)
		}
		s.inflight.Store(false)
		s.once.Do(func() { close(s.first) })
	}()
	t, q := s.clock()
	s.cur.Store(&reading{wall: t.Round(0), mono: time.Now(), q: q})
	s.reads.Add(1)
	normal = true
}
