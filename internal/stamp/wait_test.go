// SPDX-License-Identifier: MIT

package stamp

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// heldReadings returns a clock whose calls wait for release while armed,
// and reports each held call on entered.
func heldReadings(armed func() bool, entered chan<- struct{}, release <-chan struct{}) func() (time.Time, uint8) {
	return func() (time.Time, uint8) {
		if armed() {
			entered <- struct{}{}
			<-release
		}
		return base, 0
	}
}

// Wait returns nil at once without a call in progress, and nil once a
// call that returns within its bound has returned.
func TestSamplerWait_ReturnsWithTheCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		s := New(func() (time.Time, uint8) { <-release; return base, 0 }, 0)
		if err := s.Wait(context.Background()); err != nil {
			t.Fatalf("Wait without a call = %v", err)
		}
		s.Now(time.Now(), false) // starts the first reading
		go func() {
			time.Sleep(time.Second)
			close(release)
		}()
		start := time.Now()
		if err := s.Wait(context.Background()); err != nil || time.Since(start) != time.Second {
			t.Errorf("Wait = %v after %v, want nil after 1s", err, time.Since(start))
		}
		if total, running := s.Abandoned(); total != 0 || running != 0 {
			t.Errorf("Abandoned = %d, %d; want 0, 0", total, running)
		}
	})
}

// A call that does not return within ctx: Wait returns ctx's error and
// counts the call in Abandoned once, as running until it returns.
func TestSamplerWait_CountsTheCallItStopsWaitingFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		s := New(heldReadings(func() bool { return true }, entered, release), 0)
		s.Now(time.Now(), false)
		<-entered
		for range 2 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			err := s.Wait(ctx)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Wait = %v, want context.DeadlineExceeded", err)
			}
			if total, running := s.Abandoned(); total != 1 || running != 1 {
				t.Errorf("Abandoned = %d, %d; want 1, 1", total, running)
			}
		}
		close(release)
		synctest.Wait()
		if total, running := s.Abandoned(); total != 1 || running != 0 {
			t.Errorf("after the call returned: Abandoned = %d, %d; want 1, 0", total, running)
		}
	})
}

// Called from the clock of the same Sampler, Wait returns nil at once and
// counts nothing; called from the clock of another Sampler while this
// one's call runs, it cannot tell the two apart: it returns nil at once
// and counts this one's call as abandoned until it returns.
func TestSamplerWait_FromAClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		waited := make(chan error, 1)
		var a *Sampler
		a = New(func() (time.Time, uint8) {
			waited <- a.Wait(context.Background())
			return base, 0
		}, 0)
		start := time.Now()
		a.Now(time.Now(), false)
		if err := <-waited; err != nil || time.Since(start) != 0 {
			t.Errorf("Wait from its own clock = %v after %v, want nil at once", err, time.Since(start))
		}
		synctest.Wait()
		if total, running := a.Abandoned(); total != 0 || running != 0 {
			t.Errorf("own clock: Abandoned = %d, %d; want 0, 0", total, running)
		}

		// b's call is held until release; c's clock waits for b.
		bEntered := make(chan struct{}, 1)
		release := make(chan struct{})
		b := New(heldReadings(func() bool { return true }, bEntered, release), 0)
		b.Now(time.Now(), false)
		<-bEntered
		c := New(func() (time.Time, uint8) {
			waited <- b.Wait(context.Background())
			return base, 0
		}, 0)
		c.Now(time.Now(), false)
		if err := <-waited; err != nil || time.Since(start) != 0 {
			t.Errorf("Wait from another clock = %v after %v, want nil at once", err, time.Since(start))
		}
		if total, running := b.Abandoned(); total != 1 || running != 1 {
			t.Errorf("b: Abandoned = %d, %d; want 1, 1", total, running)
		}
		close(release)
		synctest.Wait()
		if total, running := b.Abandoned(); total != 1 || running != 0 {
			t.Errorf("b after its call returned: Abandoned = %d, %d; want 1, 0", total, running)
		}
	})
}

// A call that returned as the bound came is not counted.
func TestSamplerAbandon_ReturnedCall(t *testing.T) {
	s := New(func() (time.Time, uint8) { return base, 0 }, 0)
	s.abandon(&clockCall{done: make(chan struct{}), returned: true})
	if total, running := s.Abandoned(); total != 0 || running != 0 {
		t.Errorf("Abandoned = %d, %d; want 0, 0", total, running)
	}
}
