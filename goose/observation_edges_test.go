// SPDX-License-Identifier: MIT

package goose

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

// edgeMetrics holds FrameReceived until release is closed; goexit makes
// it call runtime.Goexit instead.
type edgeMetrics struct {
	NopMetrics
	release chan struct{}
	goexit  bool
}

func (m edgeMetrics) FrameReceived(string) {
	if m.goexit {
		runtime.Goexit()
	}
	<-m.release
}

// edgeHandler holds every record until release is closed.
type edgeHandler struct{ release chan struct{} }

func (h edgeHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (h edgeHandler) Handle(context.Context, slog.Record) error { <-h.release; return nil }
func (h edgeHandler) WithAttrs([]slog.Attr) slog.Handler        { return h }
func (h edgeHandler) WithGroup(string) slog.Handler             { return h }

// C6, C10, C11: FlushObservations and CloseContext are bounded by their
// context while a Metrics call or a log record is held; a Metrics call
// that calls runtime.Goexit is logged and counted, and the next is made.
func TestObservations_HeldFlushCloseAndGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frame, err := Encode(streamFrame(0, 1, 0))
		if err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{Metrics: edgeMetrics{release: release}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Subscribe(SubscriptionConfig{}); err != nil {
			t.Fatal(err)
		}
		s.HandleFrame(frame)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		if err := s.FlushObservations(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("FlushObservations while a Metrics call is held = %v", err)
		}
		cancel()
		close(release)
		if err := s.FlushObservations(t.Context()); err != nil {
			t.Fatal(err)
		}
		if st := s.ObservationStats(); st.Delivered == 0 {
			t.Errorf("ObservationStats %+v after the held call returned", st)
		}
		_ = s.Close()

		// A Logger that does not return holds CloseContext only within ctx.
		release = make(chan struct{})
		s, err = NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{Logger: slog.New(edgeHandler{release: release})})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Subscribe(SubscriptionConfig{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		ctx, cancel = context.WithTimeout(t.Context(), time.Second)
		if err := s.CloseContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("CloseContext while a log record is held = %v", err)
		}
		cancel()
		close(release)
		synctest.Wait()

		// Goexit.
		s, err = NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{Metrics: edgeMetrics{goexit: true}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Subscribe(SubscriptionConfig{}); err != nil {
			t.Fatal(err)
		}
		s.HandleFrame(frame)
		if err := s.FlushObservations(t.Context()); err != nil {
			t.Fatal(err)
		}
		if st := s.ObservationStats(); st.Exited != 1 || s.CallbacksRecovered() != 1 {
			t.Errorf("after a Goexit: ObservationStats %+v, CallbacksRecovered %d", st, s.CallbacksRecovered())
		}
		_ = s.Close()
	})
}

type panicTransport struct{ Transport }

func (panicTransport) Send([]byte) error { panic("transport test value") }

// C10: a Transport that panics is counted in SendErrors; the publisher
// goes on and its ObservationStats count the log records.
func TestPublisher_TransportPanicCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := pubConfig()
		cfg.Logger = slog.New(slog.DiscardHandler)
		p, err := NewPublisher(panicTransport{NewHub().NewPort(MAC{})}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = p.Close() }()
		if err := p.Publish(cfg.Values); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if st := p.State(); st.SendErrors == 0 {
			t.Errorf("SendErrors %d after a panicking Send", st.SendErrors)
		}
		if err := p.FlushObservations(t.Context()); err != nil {
			t.Fatal(err)
		}
		if st := p.ObservationStats(); st.Delivered == 0 {
			t.Errorf("ObservationStats %+v: the panic was not logged", st)
		}
	})
}
