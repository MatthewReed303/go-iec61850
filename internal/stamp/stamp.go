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
package stamp

import (
	"sync"
	"sync/atomic"
	"time"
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
	waited   atomic.Bool
	first    chan struct{}
	once     sync.Once

	reads, failed atomic.Uint64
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
	s.refresh()
	return s
}

// Stats returns the number of clock calls that returned and of those
// that did not return normally (panic or runtime.Goexit).
func (s *Sampler) Stats() (reads, failed uint64) { return s.reads.Load(), s.failed.Load() }

// Now returns the timestamp for the host time now (from time.Now) and
// its TimeQuality octet. It never calls the clock. With wait, the first
// such call of the Sampler waits at most its first wait for the clock's first
// reading; without, a call before the first reading returns the host
// time.
func (s *Sampler) Now(now time.Time, wait bool) (time.Time, uint8) {
	r := s.cur.Load()
	if r == nil {
		s.refresh()
		if wait && !s.waited.Swap(true) {
			t := time.NewTimer(s.firstWait)
			select {
			case <-s.first:
			case <-t.C:
			}
			t.Stop()
			r = s.cur.Load()
		}
		if r == nil {
			return now.Round(0), s.fallback
		}
	}
	age := now.Sub(r.mono)
	if age >= Refresh || age < 0 {
		s.refresh()
	}
	if age > MaxAge || age < 0 {
		return now.Round(0), s.fallback
	}
	return r.wall.Add(age), r.q
}

// refresh starts a reading unless one is in progress.
func (s *Sampler) refresh() {
	if s.inflight.CompareAndSwap(false, true) {
		go s.readFn()
	}
}

// read calls the clock once. A call that panics or calls runtime.Goexit
// is counted; the previous reading stays (and ages).
func (s *Sampler) read() {
	normal := false
	defer func() {
		_ = recover()
		if !normal {
			s.failed.Add(1)
		}
		s.inflight.Store(false)
		s.once.Do(func() { close(s.first) })
	}()
	t, q := s.clock()
	s.cur.Store(&reading{wall: t.Round(0), mono: time.Now(), q: q})
	s.reads.Add(1)
	normal = true
}
