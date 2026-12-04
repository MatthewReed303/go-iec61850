// SPDX-License-Identifier: MIT

package rsession

import (
	"testing"
	"time"
)

// fresh reports whether accept accepts n for k.
func (g *replayGuard) fresh(k streamKey, n uint32, now time.Time) bool {
	return g.accept(k, n, now) == accepted
}

func TestReplayWindow(t *testing.T) {
	g := newReplayGuard(0, 0)
	k := streamKey{si: SIGOOSE, keyID: 1, stream: streamOf([]Payload{{Type: PayloadGOOSE, AppID: 1, APDU: tinyGOOSE}})}
	now := time.Unix(1000, 0)
	steps := []struct {
		n    uint32
		want bool
	}{
		{110, true},                    // first
		{110, false},                   // duplicate
		{111, true},                    // next
		{113, true},                    // gap
		{112, true},                    // late, inside the window
		{112, false},                   // duplicate of a late one
		{113 - ReplayWindow + 1, true}, // oldest number still inside
		{113 - ReplayWindow, false},    // just outside
		{113 + 200, true},              // jump beyond the window
		{113, false},                   // now far behind
	}
	for i, s := range steps {
		if got := g.fresh(k, s.n, now); got != s.want {
			t.Fatalf("step %d: accept(%d) = %v, want %v", i, s.n, got, s.want)
		}
	}
	// Streams are independent per SI, key and payload stream.
	if !g.fresh(streamKey{si: SIGOOSE, keyID: 2, stream: k.stream}, 13, now) {
		t.Fatal("new key must start a new window")
	}
	if !g.fresh(streamKey{si: SISV, keyID: 1, stream: k.stream}, 13, now) {
		t.Fatal("other SI must have its own window")
	}
	if !g.fresh(streamKey{si: SIGOOSE, keyID: 1}, 13, now) {
		t.Fatal("other payload stream must have its own window")
	}
}

// TestReplayWrap: numbers are not compared across a wrap. A sender does
// not wrap under one key (Transport.Send refuses), so 0 after 0xffffffff
// is an old number under the same key.
func TestReplayWrap(t *testing.T) {
	g := newReplayGuard(0, 0)
	k := streamKey{si: SIGOOSE, keyID: 1}
	now := time.Unix(0, 0)
	for _, n := range []uint32{0xfffffffe, 0xffffffff} {
		if !g.fresh(k, n, now) {
			t.Fatalf("accept(%#x)", n)
		}
	}
	for _, n := range []uint32{0, 1, 0xffffffff} {
		if g.fresh(k, n, now) {
			t.Fatalf("accept(%#x) under the same key after 0xffffffff", n)
		}
	}
}

func TestReplayResetAfter(t *testing.T) {
	g := newReplayGuard(0, time.Second)
	k := streamKey{si: SIGOOSE, keyID: 1}
	t0 := time.Unix(0, 0)
	g.fresh(k, 1000, t0)
	if g.fresh(k, 1, t0.Add(500*time.Millisecond)) {
		t.Fatal("restart accepted before the silence")
	}
	if !g.fresh(k, 1, t0.Add(2*time.Second)) {
		t.Fatal("restart refused after the silence")
	}
	if !g.fresh(k, 2, t0.Add(2*time.Second)) || g.fresh(k, 1, t0.Add(2*time.Second)) {
		t.Fatal("window not restarted at the new number")
	}
}

// TestReplayEviction: a full guard refuses a new stream rather than
// forget one whose key is held (no held function: every key is held);
// the streams kept go on.
func TestReplayEviction(t *testing.T) {
	g := newReplayGuard(2, 0)
	t0 := time.Unix(0, 0)
	a := streamKey{keyID: 1}
	b := streamKey{keyID: 2}
	c := streamKey{keyID: 3}
	g.fresh(a, 5, t0)
	g.fresh(b, 5, t0.Add(time.Second))
	if v := g.accept(c, 5, t0.Add(2*time.Second)); v != full {
		t.Fatalf("third stream: %v, want full", v)
	}
	if len(g.windows) != 2 {
		t.Fatalf("%d windows", len(g.windows))
	}
	if g.fresh(a, 5, t0.Add(3*time.Second)) || !g.fresh(a, 6, t0.Add(3*time.Second)) {
		t.Fatal("least recent stream forgotten")
	}
}
