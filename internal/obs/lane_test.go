// SPDX-License-Identifier: MIT

package obs

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// recorder delivers into a slice; a value of hold waits for release.
type recorder struct {
	mu      sync.Mutex
	got     []int
	hold    int
	release chan struct{}
}

func (r *recorder) deliver(v int) {
	if v == r.hold {
		<-r.release
	}
	r.mu.Lock()
	r.got = append(r.got, v)
	r.mu.Unlock()
}

func (r *recorder) values() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int(nil), r.got...)
}

func TestLane_DeliversInOrderAndDropsWhenFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{hold: 0, release: make(chan struct{})}
		q := New(2, r.deliver, nil, nil)
		if !q.Idle() {
			t.Fatal("a new lane is not idle")
		}
		if !q.Put(0) {
			t.Fatal("Put(0) dropped")
		}
		synctest.Wait() // 0 is taken and held
		if q.Idle() {
			t.Fatal("idle while a call is held")
		}
		if q.Len() != 0 || q.Full() {
			t.Fatalf("Len %d Full %v with the held value taken", q.Len(), q.Full())
		}
		q.Put(1)
		q.Put(2)
		if !q.Full() || q.Put(3) {
			t.Fatal("a full lane took 3")
		}
		q.Drop()
		close(r.release)
		if err := q.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := r.values(); len(got) != 3 || got[0] != 0 || got[1] != 1 || got[2] != 2 {
			t.Fatalf("delivered %v", got)
		}
		if st := q.Stats(); st != (Stats{Delivered: 3, Dropped: 2}) {
			t.Fatalf("stats %+v", st)
		}
		synctest.Wait() // the goroutine ends when the lane is empty
		if !q.Idle() {
			t.Fatal("not idle once the goroutine ended")
		}
	})
}

func TestLane_FlushBoundedAndFromItsGoroutine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var q *Lane[int]
		release := make(chan struct{})
		flushed := make(chan error, 1)
		q = New(4, func(v int) {
			if v == 1 {
				flushed <- q.Flush(context.Background()) // does not wait for itself
				<-release
			}
		}, nil, nil)
		if err := q.Flush(t.Context()); err != nil {
			t.Fatalf("Flush of an idle lane = %v", err)
		}
		q.Put(1)
		if err := <-flushed; err != nil {
			t.Fatalf("Flush from the lane's goroutine = %v", err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := q.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Flush while a call is held = %v", err)
		}
		close(release)
		if err := q.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLane_CloseDrainsOrAbandons(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{hold: 0, release: make(chan struct{})}
		q := New(4, r.deliver, nil, nil)
		if err := q.Close(t.Context()); err != nil {
			t.Fatalf("Close of an idle lane = %v", err)
		}
		if q.Put(5) {
			t.Fatal("Put after Close queued")
		}

		q = New(4, r.deliver, nil, nil)
		q.Put(0)
		q.Put(1)
		q.Put(2)
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := q.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close while a call is held = %v", err)
		}
		close(r.release)
		synctest.Wait()
		// 1 and 2 were dropped by the goroutine once Close stopped waiting.
		if st := q.Stats(); st.Abandoned != 1 || st.Dropped != 2 || st.Delivered != 1 {
			t.Fatalf("stats %+v", st)
		}

		r2 := &recorder{hold: -1}
		q = New(4, r2.deliver, nil, nil)
		q.Put(7)
		q.Put(8)
		if err := q.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := r2.values(); len(got) != 2 {
			t.Fatalf("Close did not drain: %v", got)
		}
	})
}

func TestLane_CloseFromItsGoroutine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var q *Lane[int]
		closed := make(chan error, 1)
		var got []int
		q = New(4, func(v int) {
			got = append(got, v)
			if v == 1 {
				closed <- q.Close(context.Background())
			}
		}, nil, nil)
		q.Put(1)
		q.Put(2)
		if err := <-closed; err != nil {
			t.Fatalf("Close from the lane's goroutine = %v", err)
		}
		synctest.Wait()
		if len(got) != 2 {
			t.Fatalf("delivered %v, want the value queued before Close too", got)
		}
	})
}

func TestLane_ShutAndAbort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{hold: 0, release: make(chan struct{})}
		q := New(4, r.deliver, nil, nil)
		q.Put(0)
		q.Put(1)
		synctest.Wait()
		q.Shut()
		if q.Put(2) {
			t.Fatal("Put after Shut queued")
		}
		close(r.release)
		synctest.Wait()
		if got := r.values(); len(got) != 2 {
			t.Fatalf("Shut did not deliver the queued values: %v", got)
		}

		r = &recorder{hold: 0, release: make(chan struct{})}
		q = New(4, r.deliver, nil, nil)
		q.Put(0)
		q.Put(1)
		synctest.Wait()
		q.Abort()
		close(r.release)
		synctest.Wait()
		if st := q.Stats(); st.Delivered != 1 || st.Dropped != 1 {
			t.Fatalf("stats after Abort %+v", st)
		}
	})
}

func TestLane_PanicAndGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var panics []any
		exits := 0
		var got []int
		q := New(8, func(v int) {
			switch v {
			case 1:
				panic("test value")
			case 2:
				runtime.Goexit()
			}
			got = append(got, v)
		}, func(v any, stack []byte) {
			if len(stack) == 0 {
				t.Error("no stack")
			}
			panics = append(panics, v)
		}, func() { exits++ })
		for _, v := range []int{1, 2, 3} {
			q.Put(v)
		}
		if err := q.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(panics) != 1 || exits != 1 || len(got) != 1 || got[0] != 3 {
			t.Fatalf("panics %v exits %d delivered %v", panics, exits, got)
		}
		if st := q.Stats(); st.Recovered != 1 || st.Exited != 1 || st.Delivered != 1 {
			t.Fatalf("stats %+v", st)
		}
		// A Goexit of the last queued value leaves no goroutine.
		q.Put(2)
		if err := q.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// A panic without onPanic is only counted.
		q2 := New(1, func(int) { panic("x") }, nil, nil)
		q2.Put(0)
		if err := q2.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		if st := q2.Stats(); st.Recovered != 1 {
			t.Fatalf("stats %+v", st)
		}
		// Without onExit a Goexit is counted.
		q3 := New(1, func(int) { runtime.Goexit() }, nil, nil)
		q3.Put(0)
		if err := q3.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		if st := q3.Stats(); st.Exited != 1 {
			t.Fatalf("stats %+v", st)
		}
	})
}

func TestStats_Add(t *testing.T) {
	a := Stats{1, 2, 3, 4, 5}
	if got := a.Add(Stats{10, 20, 30, 40, 50}); got != (Stats{11, 22, 33, 44, 55}) {
		t.Fatalf("Add = %+v", got)
	}
}

// Putting a value allocates nothing once the ring exists, also when it
// starts the goroutine (the goroutine ends after each value here).
func TestLane_PutAllocatesNothing(t *testing.T) {
	q := New(64, func(int) {}, nil, nil)
	q.Put(0)
	_ = q.Flush(context.Background())
	busy := func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.running
	}
	allocs := testing.AllocsPerRun(1000, func() {
		q.Put(1)
		for busy() {
			runtime.Gosched()
		}
	})
	if allocs != 0 {
		t.Fatalf("%v allocations per Put that starts the goroutine", allocs)
	}
	if n := testing.AllocsPerRun(1000, func() { q.Put(1) }); n != 0 {
		t.Fatalf("%v allocations per Put", n)
	}
}
