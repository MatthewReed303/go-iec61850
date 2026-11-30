// SPDX-License-Identifier: MIT

package rsession

import (
	"math/rand/v2"
	"net/netip"
	"testing"
	"time"
)

// replayModel is the specification of replayGuard.accept for one stream
// written without a bitmap: the set of numbers accepted since the
// stream's window last started. A number above the highest is new; one
// at most ReplayWindow-1 below it is new unless in the set; one further
// below is refused unless the stream was silent for resetAfter, which
// starts the window again at that number.
type replayModel struct {
	started bool
	top     uint32
	seen    map[uint32]bool
	last    time.Time
}

func (m *replayModel) accept(n uint32, now time.Time, resetAfter time.Duration) bool {
	switch {
	case !m.started:
		m.started, m.top, m.seen = true, n, map[uint32]bool{n: true}
	case n > m.top:
		m.top = n
		m.seen[n] = true
	case m.top-n < ReplayWindow:
		if m.seen[n] {
			return false
		}
		m.seen[n] = true
	default:
		if resetAfter <= 0 || now.Sub(m.last) < resetAfter {
			return false
		}
		m.top, m.seen = n, map[uint32]bool{n: true}
	}
	m.last = now
	return true
}

// TestReplayWindowMatchesModel drives the replay guard and the model
// with the same pseudo-random (seeded, so reproducible) sequences of
// numbers around the window's edges, with and without resets after
// silence, over several streams, and requires the same decision for
// every number. It also checks the property the window exists for:
// without a reset in between, no number is accepted twice.
func TestReplayWindowMatchesModel(t *testing.T) {
	for _, resetAfter := range []time.Duration{0, time.Second} {
		for seed := range uint64(20) {
			r := rand.New(rand.NewPCG(seed, uint64(resetAfter)))
			g := newReplayGuard(0, resetAfter)
			keys := []streamKey{
				{addr: netip.MustParseAddr("192.0.2.1"), si: SIGOOSE, keyID: 1},
				{addr: netip.MustParseAddr("192.0.2.1"), si: SIGOOSE, keyID: 2},
				{addr: netip.MustParseAddr("192.0.2.2"), si: SISV, keyID: 1},
			}
			models := make([]replayModel, len(keys))
			accepted := make([]map[uint32]int, len(keys))
			resets := make([]int, len(keys))
			for i := range accepted {
				accepted[i] = map[uint32]int{}
			}
			now := time.Unix(1_000_000, 0)
			base := r.Uint32N(1 << 31)
			for step := range 4000 {
				i := r.IntN(len(keys))
				m := &models[i]
				var n uint32
				switch c := r.IntN(10); {
				case !m.started || c == 0:
					n = base + r.Uint32N(1<<20)
				case c < 4: // ahead, inside or beyond the window
					n = m.top + 1 + r.Uint32N(2*ReplayWindow)
				case c < 8: // at or behind the top, around the window's lower edge
					n = m.top - r.Uint32N(ReplayWindow+8)
				default: // far behind
					n = m.top - ReplayWindow - r.Uint32N(1<<16)
				}
				if r.IntN(50) == 0 {
					now = now.Add(time.Duration(r.IntN(3)) * time.Second)
				} else {
					now = now.Add(time.Millisecond)
				}
				before := m.top
				wasStarted := m.started
				want := m.accept(n, now, resetAfter)
				got := g.accept(keys[i], n, now)
				if got != want {
					t.Fatalf("resetAfter %v seed %d step %d stream %d: accept(%d) with top %d = %v, model %v",
						resetAfter, seed, step, i, n, before, got, want)
				}
				if got && wasStarted && n < before && before-n >= ReplayWindow {
					resets[i]++
					accepted[i] = map[uint32]int{}
				}
				if got {
					accepted[i][n]++
					if accepted[i][n] > 1 {
						t.Fatalf("seed %d step %d: %d accepted twice on stream %d without a reset", seed, step, n, i)
					}
				}
			}
			if resetAfter == 0 {
				for i, c := range resets {
					if c != 0 {
						t.Fatalf("stream %d restarted %d times with resetAfter 0", i, c)
					}
				}
			}
		}
	}
}
