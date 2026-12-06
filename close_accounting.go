// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/otfabric/go-iec61850/internal/oncall"
)

// goroutineGroup tracks the goroutines of an engine, as a sync.WaitGroup
// does, so that a stop waits for them within its context without a
// goroutine of its own: a wait that ends leaves nothing behind. A wait
// that counts what it stops waiting for marks the goroutines still in the
// group as abandoned: each is counted once in total and, until it
// returns, in running; so is a goroutine added after that. The zero value
// is ready to use.
type goroutineGroup struct {
	mu        sync.Mutex
	n         int
	zero      chan struct{} // closed when n drops to 0; nil while none waits
	abandoned bool          // a wait stopped waiting: every goroutine in the group is abandoned

	total   atomic.Uint64
	running atomic.Int64
}

// Add adds delta (1, or -1 as Done) goroutines.
func (g *goroutineGroup) Add(delta int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.n += delta
	if g.abandoned {
		if delta > 0 {
			g.total.Add(uint64(delta))
		}
		g.running.Add(int64(delta))
	}
	if g.n == 0 && g.zero != nil {
		close(g.zero)
		g.zero = nil
	}
}

// Done removes one goroutine.
func (g *goroutineGroup) Done() { g.Add(-1) }

// Go runs f on a goroutine of the group.
func (g *goroutineGroup) Go(f func()) {
	g.Add(1)
	go func() {
		defer g.Done()
		f()
	}()
}

// wait waits until no goroutine of the group runs, ctx is done or the
// bound of internal/oncall has passed, and returns nil, ctx's error or
// context.DeadlineExceeded. With count, the goroutines it stopped waiting
// for are counted as abandoned (see goroutineGroup); it returns how many
// it counted.
func (g *goroutineGroup) wait(ctx context.Context, count bool) (int, error) {
	g.mu.Lock()
	if g.n == 0 {
		g.mu.Unlock()
		return 0, nil
	}
	if g.zero == nil {
		g.zero = make(chan struct{})
	}
	zero := g.zero
	g.mu.Unlock()
	err := oncall.Wait(ctx, zero)
	if err == nil || !count {
		return 0, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.abandoned || g.n == 0 {
		return 0, err
	}
	g.abandoned = true
	g.total.Add(uint64(g.n))
	g.running.Add(int64(g.n))
	return g.n, err
}

// counts returns the goroutines counted as abandoned (it only grows) and
// how many of them still run.
func (g *goroutineGroup) counts() (total uint64, running int) {
	return g.total.Load(), int(g.running.Load())
}

// abandonCounts sums the abandoned calls of application code of the
// publishers an engine closed: the counts of each publisher whose close
// stopped waiting for a call, kept after the engine dropped the
// publisher, so that the totals only grow and the running calls are
// counted until they return.
type abandonCounts struct {
	mu   sync.Mutex
	held map[any]func() (total uint64, running int)
	seen map[any]uint64 // the total of each publisher at its last record
}

// record keeps counts, the counts of the publisher key, when it counted
// an abandoned call, and returns how many calls it counted since the last
// record of key: each is reported once.
func (a *abandonCounts) record(key any, counts func() (uint64, int)) (added uint64) {
	t, _ := counts()
	if t == 0 {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.held == nil {
		a.held = make(map[any]func() (uint64, int))
		a.seen = make(map[any]uint64)
	}
	a.held[key] = counts
	if prev := a.seen[key]; t > prev {
		a.seen[key] = t
		return t - prev
	}
	return 0
}

// counts returns the sums.
func (a *abandonCounts) counts() (total uint64, running int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, f := range a.held {
		t, r := f()
		total += t
		running += r
	}
	return total, running
}
