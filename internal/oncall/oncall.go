// SPDX-License-Identifier: MIT

// Package oncall lets the library tell whether a wait would wait for the
// goroutine it is called on, without goroutine identifiers and without
// reading stack text.
//
// The goroutines that run application code and that a Close, Flush,
// Shutdown or Wait waits for (an observation lane, a callback queue, the
// SV OnASDU and GOOSE Handler goroutines, the connection goroutines of
// ListenAndServe, the background tasks of controls, the reading of a clock
// sampler, the Run of an SV publisher) run their work through Run. Run calls it from a trampoline of the goroutine's kind,
// a function that is never inlined, so that the trampoline's frame is on
// the goroutine's stack while the work runs. Self walks the stack of the
// calling goroutine with runtime.Callers and runtime.CallersFrames,
// until the stack is exhausted, and compares the entry address of each
// frame's function with the trampoline's (since v1.36.0; before, their
// names).
//
// A frame identifies the kind, not the instance: two lanes delivering at
// the same time both run in the lane trampoline. Run therefore also
// counts the goroutines of each kind and of each Group in Run, and Self
// reports Own only when every goroutine of the kind that is in Run
// belongs to the group: the caller, which is one of them, then belongs to
// it. When the caller is on a goroutine of the kind while other groups'
// goroutines of that kind run too, Self reports Maybe: a wait that skips
// its group's goroutine then counts the skip as abandoned, since that
// goroutine may be another's. A caller that Self does not recognise (a
// false negative, for example a trampoline frame the runtime did not
// report) waits as for any other goroutine: every such wait in the
// library is bounded and counts what it stops waiting for.
package oncall

import (
	"context"
	"reflect"
	"runtime"
	"sync/atomic"
	"time"
)

// Kind is a kind of library goroutine that runs application code.
type Kind uint8

// The kinds, one trampoline each.
const (
	Lane    Kind = iota // internal/obs observation lane
	Queue               // internal/callq callback queue
	ASDU                // sv OnASDU delivery goroutine
	Handler             // goose Handler goroutine
	Conn                // connection goroutine of Server.ListenAndServe
	Task                // background task of a control
	Clock               // internal/stamp reading of a clock
	Publish             // sv Publisher.Run
	kinds
)

// Group is a set of goroutines a wait waits for: one lane, one queue, the
// connection goroutines of one server, the background tasks of one
// server. The zero value is ready to use; a Group must not be copied
// after first use.
type Group struct {
	n     atomic.Int64  // goroutines of the group in Run
	epoch atomic.Uint64 // changes on every entry to and exit from Run
}

// Running returns the number of goroutines of g in Run.
func (g *Group) Running() int64 { return g.n.Load() }

var active [kinds]atomic.Int64 // goroutines of each kind in Run

// Run calls fn on the calling goroutine inside the trampoline of k (one
// of the kinds above; another panics) and
// counts the goroutine in k and g while fn runs. It returns when fn
// returns; when fn ends the goroutine with runtime.Goexit, the counts are
// still taken back.
func Run(k Kind, g *Group, fn func()) {
	active[k].Add(1)
	g.n.Add(1)
	g.epoch.Add(1)
	defer func() {
		g.n.Add(-1)
		g.epoch.Add(1)
		active[k].Add(-1)
	}()
	switch k {
	case Lane:
		runLane(fn)
	case Queue:
		runQueue(fn)
	case ASDU:
		runASDU(fn)
	case Handler:
		runHandler(fn)
	case Conn:
		runConn(fn)
	case Clock:
		runClock(fn)
	case Publish:
		runPublish(fn)
	default: // Task: another kind panicked indexing active
		runTask(fn)
	}
}

// The trampolines. Each must stay a frame of its own: TestTrampolinesNotInlined
// pins it under the default inlining and with -gcflags=all=-l.

//go:noinline
func runLane(fn func()) { fn() }

//go:noinline
func runQueue(fn func()) { fn() }

//go:noinline
func runASDU(fn func()) { fn() }

//go:noinline
func runHandler(fn func()) { fn() }

//go:noinline
func runConn(fn func()) { fn() }

//go:noinline
func runTask(fn func()) { fn() }

//go:noinline
func runClock(fn func()) { fn() }

//go:noinline
func runPublish(fn func()) { fn() }

// trampoline holds the entry address of each kind's trampoline: the
// Entry of its frames.
var trampoline = [kinds]uintptr{
	Lane:    entry(runLane),
	Queue:   entry(runQueue),
	ASDU:    entry(runASDU),
	Handler: entry(runHandler),
	Conn:    entry(runConn),
	Task:    entry(runTask),
	Clock:   entry(runClock),
	Publish: entry(runPublish),
}

func entry(f func(func())) uintptr { return reflect.ValueOf(f).Pointer() }

// Where says how the calling goroutine relates to a Group.
type Where uint8

const (
	// Elsewhere: the caller is not recognised as a goroutine of the group.
	// It may still be one (a false negative): a wait then waits within
	// its bound and counts what it stops waiting for.
	Elsewhere Where = iota
	// Own: the caller is one of the group's goroutines.
	Own
	// Maybe: the caller is a goroutine of the group's kind, and goroutines
	// of other groups of that kind run too: it may be one of the group's
	// or another's.
	Maybe
)

// Self reports whether the calling goroutine runs inside Run(k, g, ...).
func Self(k Kind, g *Group) Where {
	if g.n.Load() == 0 || !On(k) {
		return Elsewhere
	}
	// Run takes the kind's count before the group's and gives it back
	// after, and changes the epoch at both, so that with an unchanged
	// epoch a caller outside g sees active > n.
	e := g.epoch.Load()
	n := g.n.Load()
	a := active[k].Load()
	if g.epoch.Load() == e && a == n {
		return Own
	}
	return Maybe
}

// On reports whether the calling goroutine runs inside Run(k, ...), of
// any group. It walks the whole stack.
func On(k Kind) bool {
	pc := trampoline[k]
	var small [64]uintptr
	pcs := small[:]
	for {
		n := runtime.Callers(1, pcs)
		if n < len(pcs) {
			pcs = pcs[:n]
			break
		}
		pcs = make([]uintptr, 2*len(pcs)) // the stack goes on: look again with room for all of it
	}
	frames := runtime.CallersFrames(pcs)
	for {
		f, more := frames.Next()
		if f.Entry == pc {
			return true
		}
		if !more {
			return false
		}
	}
}

// Bound is the longest a wait of the library for one of these goroutines
// lasts, whatever its context: a wait that does not recognise its own
// goroutine (a false negative of Self) ends at it.
const Bound = 5 * time.Second

// Wait waits until done is closed, ctx is done or Bound has passed, and
// returns nil, ctx's error or context.DeadlineExceeded.
func Wait(ctx context.Context, done <-chan struct{}) error {
	_, err := WaitBound(ctx, done)
	return err
}

// WaitBound is Wait that also reports whether the wait ended at Bound
// before ctx would have ended it: ctx has no deadline or a later one.
// A wait whose ctx ends at the same time as Bound is not reported as
// ended at Bound, so that a caller that counts the waits its own context
// ended does not count it twice.
func WaitBound(ctx context.Context, done <-chan struct{}) (atBound bool, err error) {
	limit := time.Now().Add(Bound)
	t := time.NewTimer(Bound)
	defer t.Stop()
	select {
	case <-done:
		return false, nil
	case <-ctx.Done():
		return false, ctx.Err()
	case <-t.C:
		d, ok := ctx.Deadline()
		return !ok || d.After(limit), context.DeadlineExceeded
	}
}

// WaitAllBut waits until at most keep of done are still open (not
// closed), or until ctx is done or Bound has passed. It returns the
// indexes of the channels still open, and nil, ctx's error or
// context.DeadlineExceeded. A wait called on one of the group's
// goroutines (Self is Own or Maybe) keeps 1: that goroutine cannot end
// while its caller waits.
func WaitAllBut(ctx context.Context, done []<-chan struct{}, keep int) ([]int, error) {
	closed := make(chan struct{}, len(done))
	stop := make(chan struct{})
	defer close(stop)
	for _, d := range done {
		go func() {
			select {
			case <-d:
				closed <- struct{}{}
			case <-stop:
			}
		}()
	}
	t := time.NewTimer(Bound)
	defer t.Stop()
	var err error
	for left := len(done); left > keep && err == nil; {
		select {
		case <-closed:
			left--
		case <-ctx.Done():
			err = ctx.Err()
		case <-t.C:
			err = context.DeadlineExceeded
		}
	}
	var open []int
	for i, d := range done {
		select {
		case <-d:
		default:
			open = append(open, i)
		}
	}
	return open, err
}
