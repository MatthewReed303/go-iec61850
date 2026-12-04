// SPDX-License-Identifier: MIT

package rsession

import (
	"crypto/sha256"
	"sync"
	"time"
)

// ReplayWindow is the number of SPDU numbers below the highest accepted
// one that may still arrive once each (reordering on the network).
const ReplayWindow = 64

// DefaultMaxSenders bounds the replay state a [Transport] keeps: the
// number of streams it keeps a replay window for.
const DefaultMaxSenders = 1024

// streamKey identifies one stream of SPDU numbers by what the signature
// covers: the session identifier, the key ID and the stream identity of
// the payloads (streamOf; zero with Config.SingleSenderPerKey). The
// source address, which the signature does not cover, is not part of it.
type streamKey struct {
	si     SessionID
	keyID  uint32
	stream [sha256.Size]byte
}

// window is the sliding replay window of one stream (RFC 4303 3.4.3).
// SPDU numbers are compared as plain 32-bit unsigned values: a sender
// does not wrap its number under one key ([Transport.Send] refuses to,
// as an IPsec sender must not cycle its sequence counter under one SA,
// RFC 4303 3.3.3), so a number below the window is old, never ahead.
type window struct {
	top    uint32
	bitmap uint64 // bit i: top-i was accepted
	last   time.Time
}

// verdict is the replay guard's decision on one SPDU.
type verdict uint8

const (
	// accepted: the SPDU number is new for its stream.
	accepted verdict = iota
	// replayed: the number was accepted before, or is older than the
	// window.
	replayed
	// full: the SPDU starts a stream, and the guard keeps its maximum
	// of windows, none of a key ID that is no longer held.
	full
	// keyGone: the SPDU starts a stream under a key ID that is no
	// longer held (it was removed after the SPDU verified).
	keyGone
)

// replayGuard keeps the replay windows of a transport's streams.
//
// A window is not forgotten while SPDUs under its key ID can verify:
// forgetting it would let an SPDU that was accepted once start a new
// window and be accepted again. The windows of a key ID are forgotten
// when the key is no longer held, so that key rotation frees them:
// retire forgets them when the key cache learns it from the provider,
// and accept forgets them, when it needs room, for the key IDs that held
// reports as no longer held if forgetUnheld is set. With no room left, a
// new stream is refused (full) and the streams kept go on.
type replayGuard struct {
	mu         sync.Mutex
	windows    map[streamKey]*window
	perKey     map[uint32]int // windows by key ID
	max        int
	resetAfter time.Duration

	// held reports whether a key ID is held; nil holds every key ID.
	// forgetUnheld: a key ID that held does not report is gone for good
	// (a KeyRing's keys), and its windows may be forgotten.
	held         func(keyID uint32) bool
	forgetUnheld bool
}

func newReplayGuard(max int, resetAfter time.Duration) *replayGuard {
	if max <= 0 {
		max = DefaultMaxSenders
	}
	return &replayGuard{
		windows: make(map[streamKey]*window), perKey: make(map[uint32]int),
		max: max, resetAfter: resetAfter,
	}
}

// accept records n for k and decides on it. Call it only for SPDUs whose
// signature verified, so a forged SPDU cannot move a window.
func (g *replayGuard) accept(k streamKey, n uint32, now time.Time) verdict {
	g.mu.Lock()
	defer g.mu.Unlock()
	w, ok := g.windows[k]
	if !ok {
		if g.held != nil && !g.held(k.keyID) {
			return keyGone
		}
		if len(g.windows) >= g.max && !g.forgetUnheldLocked() {
			return full
		}
		g.windows[k] = &window{top: n, bitmap: 1, last: now}
		g.perKey[k.keyID]++
		return accepted
	}
	switch {
	case n > w.top:
		if d := n - w.top; d >= ReplayWindow {
			w.bitmap = 1
		} else {
			w.bitmap = w.bitmap<<d | 1
		}
		w.top = n
	case w.top-n < ReplayWindow:
		bit := uint64(1) << (w.top - n)
		if w.bitmap&bit != 0 {
			return replayed
		}
		w.bitmap |= bit
	default:
		// Older than the window: a replay, or a sender that restarted
		// its numbering. Accept the latter only after silence.
		if g.resetAfter <= 0 || now.Sub(w.last) < g.resetAfter {
			return replayed
		}
		w.top, w.bitmap = n, 1
	}
	w.last = now
	return accepted
}

// forgetUnheldLocked forgets the windows of the key IDs that are no
// longer held, when forgetUnheld, and reports whether it forgot any.
func (g *replayGuard) forgetUnheldLocked() bool {
	if !g.forgetUnheld || g.held == nil {
		return false
	}
	forgot := false
	for id := range g.perKey {
		if !g.held(id) {
			g.retireLocked(id)
			forgot = true
		}
	}
	return forgot
}

// retire forgets the windows of key ID id, which is no longer held.
func (g *replayGuard) retire(id uint32) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.retireLocked(id)
}

func (g *replayGuard) retireLocked(id uint32) {
	if g.perKey[id] == 0 {
		return
	}
	for k := range g.windows {
		if k.keyID == id {
			delete(g.windows, k)
		}
	}
	delete(g.perKey, id)
}
