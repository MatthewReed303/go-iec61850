// SPDX-License-Identifier: MIT

package callq

import (
	"runtime"
	"testing"
	"testing/synctest"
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
