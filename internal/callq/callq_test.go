// SPDX-License-Identifier: MIT

package callq

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

// Calls run in order on one goroutine; a call that blocks holds only the
// queue: Put never waits, the calls beyond the limit are dropped and
// counted, and the goroutine ends when the queue is empty.
func TestQueue_OrderBlockAndDrop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(2, nil)
		release := make(chan struct{})
		var got []int
		q.Put(func() { <-release; got = append(got, 1) })
		synctest.Wait() // the first call runs and blocks
		if !q.Put(func() { got = append(got, 2) }) || !q.Put(func() { got = append(got, 3) }) {
			t.Fatal("Put refused below the limit")
		}
		if q.Put(func() { got = append(got, 4) }) {
			t.Fatal("Put accepted beyond the limit")
		}
		if q.Dropped() != 1 || q.Idle() {
			t.Fatalf("Dropped = %d, Idle = %v; want 1, false", q.Dropped(), q.Idle())
		}
		close(release)
		synctest.Wait()
		if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
			t.Errorf("calls ran %v, want [1 2 3]", got)
		}
		if !q.Idle() {
			t.Error("the goroutine did not end with the queue empty")
		}
		q.Put(func() { got = append(got, 5) }) // a new goroutine
		synctest.Wait()
		if len(got) != 4 {
			t.Errorf("calls ran %v after the queue was idle", got)
		}
	})
}

// A call that calls runtime.Goexit ends the goroutine: it is counted,
// onExit is called and the next call runs on a new goroutine.
func TestQueue_Goexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exits := 0
		q := New(4, func() { exits++ })
		ran := false
		hold := make(chan struct{})
		q.Put(func() { <-hold; runtime.Goexit() })
		q.Put(func() { ran = true })
		close(hold)
		synctest.Wait()
		if !ran || q.Exited() != 1 || exits != 1 || !q.Idle() {
			t.Errorf("ran = %v, Exited = %d, onExit = %d, Idle = %v", ran, q.Exited(), exits, q.Idle())
		}
		q.Put(func() { runtime.Goexit() }) // the last call: nothing to restart
		synctest.Wait()
		if q.Exited() != 2 || !q.Idle() {
			t.Errorf("Exited = %d, Idle = %v; want 2, true", q.Exited(), q.Idle())
		}
	})
}

// Wait returns once the calls queued have run; within its context only,
// counted when it ends first. Called from a call it does not wait.
// After Close, Put discards, uncounted, and the calls already queued run.
func TestQueue_CloseAndWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(4, nil)
		if err := q.Wait(context.Background()); err != nil {
			t.Fatalf("Wait on an idle queue = %v", err)
		}
		release := make(chan struct{})
		var got []int
		fromCall := errors.New("not called")
		q.Put(func() { fromCall = q.Wait(context.Background()); <-release; got = append(got, 1) })
		q.Put(func() { got = append(got, 2) })
		synctest.Wait()
		if fromCall != nil {
			t.Errorf("Wait from a call = %v, want nil", fromCall)
		}
		q.Close()
		if q.Put(func() { got = append(got, 3) }) || q.Dropped() != 0 {
			t.Errorf("Put after Close accepted, or counted (Dropped %d)", q.Dropped())
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := q.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) || q.Abandoned() != 1 {
			t.Fatalf("Wait with a held call = %v, Abandoned %d; want DeadlineExceeded, 1", err, q.Abandoned())
		}
		done := make(chan error, 1)
		go func() { done <- q.Wait(context.Background()) }()
		synctest.Wait() // Wait blocks until the held call returns
		close(release)
		if err := <-done; err != nil {
			t.Errorf("Wait = %v", err)
		}
		if len(got) != 2 || got[0] != 1 || got[1] != 2 {
			t.Errorf("calls ran %v, want [1 2]", got)
		}
	})
}

// Wait also returns when the last call ended the goroutine with
// runtime.Goexit.
func TestQueue_WaitAfterGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(4, nil)
		hold := make(chan struct{})
		q.Put(func() { <-hold; runtime.Goexit() })
		synctest.Wait()
		done := make(chan error, 1)
		go func() { done <- q.Wait(context.Background()) }()
		synctest.Wait() // Wait blocks until the goroutine ends
		close(hold)
		if err := <-done; err != nil || !q.Idle() {
			t.Errorf("Wait = %v, Idle = %v", err, q.Idle())
		}
	})
}

// Wait called from a call of another queue while this queue runs a call
// cannot tell that call's goroutine from this queue's own: it returns at
// once and counts itself in Abandoned, so that two queues never wait for
// each other.
func TestQueue_WaitFromAnotherQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := New(4, nil)
		release := make(chan struct{})
		b.Put(func() { <-release })
		synctest.Wait()
		a := New(4, nil)
		fromA := make(chan error, 1)
		a.Put(func() { fromA <- b.Wait(context.Background()) })
		if err := <-fromA; err != nil {
			t.Fatalf("b.Wait from a call of a = %v, want nil", err)
		}
		if b.Abandoned() != 1 || a.Abandoned() != 0 {
			t.Fatalf("Abandoned: b %d, a %d; want 1, 0", b.Abandoned(), a.Abandoned())
		}
		close(release)
		if err := b.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}
