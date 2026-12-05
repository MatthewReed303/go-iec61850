// SPDX-License-Identifier: MIT

package stamp

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

var base = time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)

// A stamp is the last reading advanced by the host time since; the clock
// is read again once the reading is Refresh old.
func TestSampler_AdvancesAndRefreshes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads atomic.Int32
		s := New(func() (time.Time, uint8) {
			reads.Add(1)
			return base, 0x0a
		}, 0x0a)
		got, q := s.Now(time.Now(), true)
		if !got.Equal(base) || q != 0x0a {
			t.Fatalf("first stamp %v %#x", got, q)
		}
		time.Sleep(Refresh / 2)
		if got, _ := s.Now(time.Now(), false); !got.Equal(base.Add(Refresh / 2)) {
			t.Fatalf("stamp %v, want the reading advanced by %v", got, Refresh/2)
		}
		time.Sleep(Refresh)
		_, _ = s.Now(time.Now(), false) // starts a new reading
		synctest.Wait()
		if n := reads.Load(); n != 2 {
			t.Fatalf("%d reads, want 2", n)
		}
		if got, _ := s.Now(time.Now(), false); !got.Equal(base) {
			t.Fatalf("stamp %v after the new reading, want %v", got, base)
		}
		if r, f := s.Stats(); r != 2 || f != 0 {
			t.Fatalf("Stats %d %d", r, f)
		}
	})
}

func TestSampler_NewTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewTime(func() time.Time { return base })
		if got, q := s.Now(time.Now(), true); !got.Equal(base) || q != 0 {
			t.Fatalf("stamp %v %#x", got, q)
		}
	})
}

// A clock that does not answer: the first stamp waits at most FirstWait,
// later ones not at all, and without a reading the stamp is the host
// time, not synchronised.
func TestSampler_FirstWaitBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		s := New(func() (time.Time, uint8) { <-release; return base, 0 }, 0x0a)
		start := time.Now()
		now := time.Now()
		got, q := s.Now(now, true)
		if time.Since(start) != FirstWait || !got.Equal(now.Round(0)) || q != 0x0a|NotSynchronized {
			t.Fatalf("first stamp %v %#x after %v", got, q, time.Since(start))
		}
		start = time.Now()
		if _, q := s.Now(time.Now(), true); time.Since(start) != 0 || q != 0x0a|NotSynchronized {
			t.Fatalf("second stamp waited %v, q %#x", time.Since(start), q)
		}
		close(release)
		synctest.Wait()
		if got, q := s.Now(time.Now(), false); !got.Equal(base) || q != 0 {
			t.Fatalf("stamp %v %#x after the reading", got, q)
		}
	})
}

// A reading older than MaxAge (the clock blocks) is not used, nor is one
// taken more than MaxAge after the host time asked for; one taken a little
// after it is moved back.
func TestSampler_StaleReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var blocked atomic.Bool
		release := make(chan struct{})
		s := New(func() (time.Time, uint8) {
			if blocked.Load() {
				<-release
			}
			return base, 0
		}, 0).Prime()
		synctest.Wait() // the first reading
		blocked.Store(true)
		time.Sleep(MaxAge + time.Second)
		now := time.Now()
		if got, q := s.Now(now, false); !got.Equal(now.Round(0)) || q != NotSynchronized {
			t.Fatalf("stamp %v %#x with a reading older than MaxAge", got, q)
		}
		close(release)
		synctest.Wait()
		earlier := now.Add(-time.Hour)
		if got, q := s.Now(earlier, false); !got.Equal(earlier.Round(0)) || q != NotSynchronized {
			t.Fatalf("stamp %v %#x for a time an hour before the reading", got, q)
		}
		if got, q := s.Now(now.Add(-time.Second), false); !got.Equal(base.Add(-time.Second)) || q != 0 {
			t.Fatalf("stamp %v %#x for a time a second before the reading, want %v", got, q, base.Add(-time.Second))
		}
		synctest.Wait()
	})
}

// A clock that panics or ends the goroutine is counted; the previous
// reading stays.
func TestSampler_ClockFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mode atomic.Int32
		s := New(func() (time.Time, uint8) {
			switch mode.Load() {
			case 1:
				panic("test value")
			case 2:
				runtime.Goexit()
			}
			return base, 0
		}, 0).Prime()
		synctest.Wait()
		for _, m := range []int32{1, 2} {
			mode.Store(m)
			time.Sleep(Refresh)
			_, _ = s.Now(time.Now(), false)
			synctest.Wait()
		}
		if r, f := s.Stats(); r != 1 || f != 2 {
			t.Fatalf("Stats %d %d, want 1 read and 2 failed", r, f)
		}
		if got, _ := s.Now(time.Now(), false); !got.Equal(base.Add(2 * Refresh)) {
			t.Fatalf("stamp %v, want the first reading advanced", got)
		}
		synctest.Wait()
	})
}

// Stamps that waited for the first reading are that reading.
func TestSampler_FirstWaitGetsTheReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(func() (time.Time, uint8) {
			time.Sleep(FirstWait / 2)
			return base, 0x0a
		}, 0)
		var wg sync.WaitGroup
		for range 2 { // every early caller waits, not only the first
			wg.Go(func() {
				if got, q := s.Now(time.Now(), true); !got.Equal(base) || q != 0x0a {
					t.Errorf("early stamp %v %#x, want the reading %v", got, q, base)
				}
			})
		}
		wg.Wait()
	})
}

// A clock that failed is not called again for Refresh, however many
// stamps ask for a reading.
func TestSampler_FailedClockBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		s := New(func() (time.Time, uint8) {
			calls.Add(1)
			panic("test value")
		}, 0)
		for range 5 {
			_, _ = s.Now(time.Now(), false)
			synctest.Wait()
		}
		if n := calls.Load(); n != 1 {
			t.Fatalf("%d calls within Refresh, want 1", n)
		}
		time.Sleep(Refresh)
		_, _ = s.Now(time.Now(), false)
		synctest.Wait()
		if n := calls.Load(); n != 2 {
			t.Fatalf("%d calls after Refresh, want 2", n)
		}
	})
}
