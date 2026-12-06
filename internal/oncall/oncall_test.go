// SPDX-License-Identifier: MIT

package oncall

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

var allKinds = []Kind{Lane, Queue, ASDU, Handler, Conn, Task, Clock, Publish}

// Every trampoline is a frame of its own, so that Self recognises the
// goroutine of its group: under the default inlining (this run) and, run
// by TestTrampolinesNotInlined_NoInlining, with -gcflags=all=-l.
func TestTrampolinesNotInlined(t *testing.T) {
	for _, k := range allKinds {
		var g Group
		var got, on Where
		var onOther bool
		Run(k, &g, func() {
			got = Self(k, &g)
			onOther = On((k + 1) % kinds)
		})
		on = Self(k, &g)
		if got != Own {
			t.Errorf("kind %d: Self inside Run = %d, want Own", k, got)
		}
		if on != Elsewhere {
			t.Errorf("kind %d: Self after Run = %d, want Elsewhere", k, on)
		}
		if onOther {
			t.Errorf("kind %d: On(kind %d) inside Run of kind %d", k, (k+1)%kinds, k)
		}
		if g.Running() != 0 || active[k].Load() != 0 {
			t.Errorf("kind %d: counts after Run: group %d, kind %d", k, g.Running(), active[k].Load())
		}
	}
}

// The pin of TestTrampolinesNotInlined with inlining disabled
// everywhere. It runs the package's tests in a child go test.
func TestTrampolinesNotInlined_NoInlining(t *testing.T) {
	if os.Getenv("ONCALL_CHILD") != "" {
		t.Skip("the child run")
	}
	if testing.Short() {
		t.Skip("builds the package again")
	}
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skipf("no go command: %v", err)
	}
	cmd := exec.Command(gobin, "test", "-count=1", "-gcflags=all=-l", "-run", "^TestTrampolinesNotInlined$|^TestSelf_", ".")
	cmd.Env = append(os.Environ(), "ONCALL_CHILD=1", "GOFLAGS=")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go test -gcflags=all=-l: %v\n%s", err, out)
	}
}

// Outside Run, and on a goroutine of the kind that runs for another
// group only, Self reports Elsewhere for a group with no goroutine; with
// goroutines of two groups of the kind running, each sees the other as
// Maybe.
func TestSelf_GroupsOfOneKind(t *testing.T) {
	var a, b Group
	if w := Self(Lane, &a); w != Elsewhere {
		t.Errorf("Self outside Run = %d, want Elsewhere", w)
	}
	inA, inB := make(chan struct{}), make(chan struct{})
	release := make(chan struct{})
	results := make(chan [3]Where, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		Run(Lane, &b, func() {
			close(inB)
			<-release
		})
	})
	<-inB
	wg.Go(func() {
		Run(Lane, &a, func() {
			close(inA)
			var empty Group
			results <- [3]Where{Self(Lane, &a), Self(Lane, &b), Self(Lane, &empty)}
		})
	})
	<-inA
	got := <-results
	close(release)
	wg.Wait()
	// A runs beside B: it may be either's goroutine as far as the frames
	// tell, so both are Maybe; a group with no goroutine is Elsewhere.
	if got != [3]Where{Maybe, Maybe, Elsewhere} {
		t.Errorf("Self from A with B running = %v, want [Maybe Maybe Elsewhere]", got)
	}
	// Alone, A is Own again.
	var alone Where
	Run(Lane, &a, func() { alone = Self(Lane, &a) })
	if alone != Own {
		t.Errorf("Self from A alone = %d, want Own", alone)
	}
}

// The frames are walked until the stack is exhausted: a trampoline far
// below the caller is found.
func TestSelf_DeepStack(t *testing.T) {
	var g Group
	var got Where
	var deep func(n int)
	deep = func(n int) {
		if n == 0 {
			got = Self(Task, &g)
			return
		}
		deep(n - 1)
	}
	Run(Task, &g, func() { deep(5000) })
	if got != Own {
		t.Errorf("Self 5000 frames above the trampoline = %d, want Own", got)
	}
}

// A goroutine that ends with runtime.Goexit inside Run gives its counts
// back.
func TestRun_GoexitGivesCountsBack(t *testing.T) {
	var g Group
	done := make(chan struct{})
	go func() {
		defer close(done)
		Run(Handler, &g, runtime.Goexit)
	}()
	<-done
	if g.Running() != 0 || active[Handler].Load() != 0 {
		t.Errorf("counts after a Goexit: group %d, kind %d", g.Running(), active[Handler].Load())
	}
}

func TestRun_UnknownKind(t *testing.T) {
	var g Group
	defer func() {
		if recover() == nil {
			t.Error("Run of an unknown kind did not panic")
		}
		if g.Running() != 0 {
			t.Errorf("group count after the panic = %d", g.Running())
		}
	}()
	Run(kinds, &g, func() {})
}

// Wait returns nil when done is closed, ctx's error when ctx ends first,
// and context.DeadlineExceeded at Bound whatever its context.
func TestWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		done := make(chan struct{})
		close(done)
		if err := Wait(context.Background(), done); err != nil {
			t.Fatalf("Wait on a closed channel = %v", err)
		}
		open := make(chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := Wait(ctx, open); !errors.Is(err, context.Canceled) {
			t.Fatalf("Wait with a cancelled context = %v", err)
		}
		start := time.Now()
		if err := Wait(context.Background(), open); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != Bound {
			t.Fatalf("Wait without a deadline = %v after %v, want DeadlineExceeded at %v", err, time.Since(start), Bound)
		}
	})
}

// WaitAllBut waits until at most keep channels are open, and reports
// those still open; at ctx's end or at Bound it reports them with the
// error.
func TestWaitAllBut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		chans := []chan struct{}{make(chan struct{}), make(chan struct{}), make(chan struct{})}
		done := make([]<-chan struct{}, len(chans))
		for i, c := range chans {
			done[i] = c
		}
		go func() {
			time.Sleep(time.Second)
			close(chans[0])
			time.Sleep(time.Second)
			close(chans[2])
		}()
		open, err := WaitAllBut(context.Background(), done, 1)
		if err != nil || len(open) != 1 || open[0] != 1 {
			t.Fatalf("WaitAllBut keep 1 = %v, %v; want [1], nil", open, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if open, err := WaitAllBut(ctx, done, 0); !errors.Is(err, context.DeadlineExceeded) || len(open) != 1 || open[0] != 1 {
			t.Fatalf("WaitAllBut at its context = %v, %v", open, err)
		}
		start := time.Now()
		if open, err := WaitAllBut(context.Background(), done, 0); !errors.Is(err, context.DeadlineExceeded) || len(open) != 1 || time.Since(start) != Bound {
			t.Fatalf("WaitAllBut without a deadline = %v, %v after %v; want [1] at %v", open, err, time.Since(start), Bound)
		}
		close(chans[1])
		if open, err := WaitAllBut(context.Background(), done, 0); err != nil || len(open) != 0 {
			t.Fatalf("WaitAllBut with all closed = %v, %v", open, err)
		}
		synctest.Wait() // the watchers of the earlier calls have returned
	})
}

// WaitBound reports a wait that ended at Bound only when its context would
// not have ended it by then.
func TestWaitBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		open := make(chan struct{})
		if at, err := WaitBound(context.Background(), open); !at || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("no deadline: %v, %v; want true, DeadlineExceeded", at, err)
		}
		later, cancel := context.WithTimeout(context.Background(), 2*Bound)
		defer cancel()
		if at, err := WaitBound(later, open); !at || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("later deadline: %v, %v; want true, DeadlineExceeded", at, err)
		}
		same, cancel2 := context.WithTimeout(context.Background(), Bound)
		defer cancel2()
		if at, err := WaitBound(same, open); at || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("deadline at the bound: %v, %v; want false, DeadlineExceeded", at, err)
		}
		closed := make(chan struct{})
		close(closed)
		if at, err := WaitBound(context.Background(), closed); at || err != nil {
			t.Errorf("closed: %v, %v", at, err)
		}
	})
}
