// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// A Now that calls runtime.Goexit in a timeout check ends the
// supervision goroutine: it is counted, a new one supervises on, and Run
// returns when its context ends.
func TestSupervision_Goexit(t *testing.T) {
	var calls atomic.Int32
	s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{
		SupervisionInterval: time.Millisecond,
		Now: func() time.Time {
			if calls.Add(1) == 1 {
				runtime.Goexit()
			}
			return time.Now()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	deadline := time.After(5 * time.Second)
	for calls.Load() < 3 {
		select {
		case <-deadline:
			t.Fatal("supervision stopped after the Goexit")
		case <-time.After(time.Millisecond):
		}
	}
	if s.CallbacksRecovered() != 1 {
		t.Errorf("CallbacksRecovered = %d, want 1", s.CallbacksRecovered())
	}
	cancel()
	if err := <-done; err != nil {
		t.Errorf("Run = %v", err)
	}
	_ = s.Close()
}
