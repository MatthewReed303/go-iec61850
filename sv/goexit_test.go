// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// A Metrics.Event that calls runtime.Goexit for a timeout ends only the
// goroutine that delivers the observations: it is counted, the next
// observation is delivered on a new goroutine, supervision goes on, and
// Run returns when its context ends.
func TestSupervision_MetricsGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &goexitTimeouts{}
		hub := NewHub()
		port, tx := hub.NewPort(MAC{}), hub.NewPort(MAC{2, 0, 0, 0, 0, 9})
		s, err := NewSubscriber(port, SubscriberConfig{SupervisionInterval: time.Millisecond, Metrics: m})
		if err != nil {
			t.Fatal(err)
		}
		sub, err := s.Subscribe(SubscriptionConfig{Timeout: 10 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		synctest.Wait()
		for range 2 { // two timeouts of the stream
			if err := tx.Send(frameWith(t, nil, 1)); err != nil {
				t.Fatal(err)
			}
			time.Sleep(50 * time.Millisecond)
		}
		if err := s.FlushObservations(t.Context()); err != nil {
			t.Fatal(err)
		}
		if st := sub.Stats(); len(st) != 1 || st[0].Timeouts != 2 {
			t.Errorf("stats %+v, want two timeouts", st)
		}
		if n := m.calls.Load(); n != 2 {
			t.Errorf("%d timeout calls, want 2", n)
		}
		if s.CallbacksRecovered() != 2 || s.ObservationStats().Exited != 2 {
			t.Errorf("CallbacksRecovered = %d, ObservationStats %+v; want 2 exits", s.CallbacksRecovered(), s.ObservationStats())
		}
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run = %v", err)
		}
		_ = s.Close()
	})
}

type goexitTimeouts struct {
	NopMetrics
	calls atomic.Int32
}

func (m *goexitTimeouts) Event(_ string, kind EventKind, _ bool) {
	if kind == EventTimeout {
		m.calls.Add(1)
		runtime.Goexit()
	}
}
