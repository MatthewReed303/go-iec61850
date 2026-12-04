// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"runtime"
	"testing"
	"time"
)

// waitDecodeErrors waits until the OnDecodeError calls queued so far
// have returned (the queue's goroutine has ended), at most 5 s.
func waitDecodeErrors(t *testing.T, s *Subscriber) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !s.decodeErrs.Idle() {
		if time.Now().After(deadline) {
			t.Fatal("the OnDecodeError calls did not return within 5s")
		}
		runtime.Gosched()
	}
}

// waitASDUs waits until every subscription of s has handed the frames
// queued so far to OnASDU and the calls have returned, at most 5 s.
func waitASDUs(t testing.TB, s *Subscriber) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.mu.RLock()
		subs := s.subs
		s.mu.RUnlock()
		idle := true
		for _, sub := range subs {
			if sub.asdus != nil && !sub.asdus.idle() {
				idle = false
			}
		}
		if idle {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the OnASDU calls did not return within 5s")
		}
		runtime.Gosched()
	}
}

// handleSync feeds raw to s and waits until OnASDU has been called for
// its ASDUs, as the subscriber did synchronously before v1.31.0.
func handleSync(t testing.TB, s *Subscriber, raw []byte) {
	t.Helper()
	s.HandleFrame(raw)
	waitASDUs(t, s)
	// The Metrics calls of the frame are delivered (off the receiving
	// goroutine) before the test reads them.
	if err := s.FlushObservations(context.Background()); err != nil {
		t.Fatal(err)
	}
}
