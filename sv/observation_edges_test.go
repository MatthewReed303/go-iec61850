// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// edgeMetrics holds FrameSent until release is closed.
type edgeMetrics struct {
	NopMetrics
	release chan struct{}
}

func (m edgeMetrics) FrameSent(string, int) { <-m.release }

// C6: FlushObservations is bounded by its context while a Metrics call
// is held, and ObservationStats counts the call once it returns.
func TestPublisher_HeldMetricsFlushBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		cfg := pubConfig()
		cfg.Metrics = edgeMetrics{release: release}
		p, err := NewPublisher(discard{}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = p.Close() }()
		if err := p.sendFrame(time.Now(), 0); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		if err := p.FlushObservations(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("FlushObservations while a Metrics call is held = %v", err)
		}
		cancel()
		close(release)
		if err := p.FlushObservations(t.Context()); err != nil {
			t.Fatal(err)
		}
		if st := p.ObservationStats(); st.Delivered != 1 {
			t.Errorf("ObservationStats %+v, want 1 delivered", st)
		}
	})
}
