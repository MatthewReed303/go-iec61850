// SPDX-License-Identifier: MIT

package goose

import (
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
