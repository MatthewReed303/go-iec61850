// SPDX-License-Identifier: MIT

package goose

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Callback isolation (otfabric/engineering standards/concurrency.md, rows
// C1 to C12) of the GOOSE subscriber: the Metrics, Logger and clock of a
// subscription run without its lock; OnDecodeError with a queue; the
// bounded close of a subscription with a Handler.

// lockedProbe records calls made while the subscription's lock is held.
type lockedProbe struct {
	sub  atomic.Pointer[Subscription]
	n    atomic.Int64
	held atomic.Int64
}

func (p *lockedProbe) probe() {
	sub := p.sub.Load()
	if sub == nil {
		return
	}
	p.n.Add(1)
	if !lockFreeWithin(&sub.mu) {
		p.held.Add(1)
	}
}

// lockFreeWithin reports whether mu can be taken within a second. A hook
// called with mu held by its own goroutine never can; since v1.32.0 the
// Metrics, Logger and clock run on goroutines of their own, where the
// receiving goroutine may hold mu for a moment.
func lockFreeWithin(mu *sync.Mutex) bool {
	deadline := time.Now().Add(time.Second)
	for !mu.TryLock() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	mu.Unlock()
	return true
}

func (p *lockedProbe) check(t *testing.T, what string) {
	t.Helper()
	if p.n.Load() == 0 {
		t.Fatalf("no %s call", what)
	}
	if h := p.held.Load(); h != 0 {
		t.Errorf("%d of %d %s calls made under the subscription's lock", h, p.n.Load(), what)
	}
}

type probeMetrics struct {
	NopMetrics
	p *lockedProbe
}

func (m probeMetrics) FrameDropped(string)           { m.p.probe() }
func (m probeMetrics) Event(string, EventKind, bool) { m.p.probe() }

type probeHandler struct{ p *lockedProbe }

func (h probeHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (h probeHandler) Handle(context.Context, slog.Record) error { h.p.probe(); return nil }
func (h probeHandler) WithAttrs([]slog.Attr) slog.Handler        { return h }
func (h probeHandler) WithGroup(string) slog.Handler             { return h }

// C1, C2, C8 (IEC-6, IEC-5): the Metrics and the Logger of the subscriber
// are called without the subscription's lock, so they may call
// Supervision or Counters, and the clock of an expiry too. Covers the
// events, a full event queue, a stream refused at MaxStreams, a simulated
// frame and the expiry of timeAllowedToLive.
func TestSubscription_ObservationsNotUnderLock(t *testing.T) {
	metrics, logs, clock := &lockedProbe{}, &lockedProbe{}, &lockedProbe{}
	s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{
		Metrics: probeMetrics{p: metrics},
		Logger:  slog.New(probeHandler{p: logs}),
		Now:     func() time.Time { clock.probe(); return time.Unix(1000, 0) },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	sub, err := s.Subscribe(SubscriptionConfig{MaxStreams: 1, QueueSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	metrics.sub.Store(sub)
	logs.sub.Store(sub)
	clock.sub.Store(sub)
	now := time.Unix(1000, 0)
	sub.process(streamFrame(0, 1, 0), now) // events; the queue of 1 is full
	sub.process(streamFrame(0, 2, 0), now)
	sub.process(streamFrame(1, 1, 0), now) // refused at MaxStreams
	sim := streamFrame(0, 3, 0)
	sim.Simulation = true
	sub.process(sim, now) // simulated, not accepted
	sub.mu.Lock()
	var key StreamKey
	var gen uint64
	for k, st := range sub.streams {
		key, gen = k, st.gen
	}
	sub.mu.Unlock()
	sub.expire(key, gen)
	if err := s.FlushObservations(t.Context()); err != nil {
		t.Fatal(err)
	}
	metrics.check(t, "Metrics")
	logs.check(t, "Logger")
	if h := clock.held.Load(); h != 0 {
		t.Errorf("%d clock calls made under the subscription's lock", h)
	}
	if c := sub.Counters(); c.StreamsRefused != 1 {
		t.Errorf("StreamsRefused = %d, want 1", c.StreamsRefused)
	}
}

// badFrame returns a GOOSE frame that does not decode.
func badFrame(t *testing.T) []byte {
	t.Helper()
	bad := mustEncode(t, streamFrame(0, 1, 0))
	bad[22] = 0xff // the APDU tag
	return bad
}

// C1, C5 (IEC-9): with DecodeErrorQueue, an OnDecodeError that blocks
// holds only the queue's goroutine: the receiving goroutine goes on, the
// calls beyond the queue are dropped and counted, and each call owns its
// copy of the frame.
func TestDecodeErrorQueue_BlockedCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan []byte, 4)
		release := make(chan struct{})
		s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{
			DecodeErrorQueue: 1,
			OnDecodeError: func(raw []byte, _ error) {
				entered <- raw
				<-release
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		sub, err := s.Subscribe(SubscriptionConfig{})
		if err != nil {
			t.Fatal(err)
		}
		bad := badFrame(t)
		s.HandleFrame(bad)
		first := <-entered // held
		s.HandleFrame(bad) // queued
		s.HandleFrame(bad) // dropped
		bad[0] ^= 0xff     // the receive buffer is reused
		s.HandleFrame(mustEncode(t, streamFrame(0, 1, 0)))
		if sups := sub.Supervision(); len(sups) != 1 || sups[0].Messages != 1 {
			t.Errorf("supervision %+v while OnDecodeError is held, want one message", sups)
		}
		if n := s.DecodeErrorsDropped(); n != 1 {
			t.Errorf("DecodeErrorsDropped = %d, want 1", n)
		}
		close(release)
		second := <-entered
		if first[0] == bad[0] || second[0] == bad[0] {
			t.Error("OnDecodeError saw the caller's buffer, not its own copy")
		}
		synctest.Wait()
		if !s.decodeErrs.Idle() {
			t.Error("the queue's goroutine did not end with the queue empty")
		}
	})
}

// C10 (IEC-9): an OnDecodeError that calls runtime.Goexit is counted. With
// a queue the next call runs on a new goroutine; without one, the call's
// goroutine ends (the receiving goroutine, documented).
func TestDecodeErrorQueue_Goexit(t *testing.T) {
	t.Run("queue", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var calls atomic.Int32
			s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{
				DecodeErrorQueue: 4,
				OnDecodeError: func([]byte, error) {
					calls.Add(1)
					runtime.Goexit()
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			s.HandleFrame(badFrame(t))
			s.HandleFrame(badFrame(t))
			synctest.Wait()
			if calls.Load() != 2 || s.CallbacksRecovered() != 2 {
				t.Errorf("calls = %d, CallbacksRecovered = %d; want 2, 2", calls.Load(), s.CallbacksRecovered())
			}
		})
	})
	t.Run("default queue", func(t *testing.T) {
		s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{
			OnDecodeError: func([]byte, error) { runtime.Goexit() },
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		s.HandleFrame(badFrame(t))
		waitDecodeErrors(t, s)
		if n := s.CallbacksRecovered(); n != 1 {
			t.Errorf("CallbacksRecovered = %d, want 1", n)
		}
	})
	if _, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{DecodeErrorQueue: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("DecodeErrorQueue -1: %v, want ErrInvalidConfig", err)
	}
}

// C11, C4 (IEC-7): CloseContext waits for a Handler that does not return
// only until its context ends, counts it, and the Handler's goroutine
// ends when it returns. Called from the Handler it returns at once. Close
// keeps its documented wait.
func TestSubscription_CloseContext(t *testing.T) {
	t.Run("held Handler", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{})
			if err != nil {
				t.Fatal(err)
			}
			sub, err := s.Subscribe(SubscriptionConfig{Handler: func(Event) {
				select {
				case <-entered:
				default:
					close(entered)
				}
				<-release
			}})
			if err != nil {
				t.Fatal(err)
			}
			sub.process(streamFrame(0, 1, 0), time.Unix(1000, 0))
			<-entered
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			if err := s.CloseContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("CloseContext = %v, want DeadlineExceeded", err)
			}
			if c := sub.Counters(); c.CloseAbandoned != 1 {
				t.Errorf("CloseAbandoned = %d, want 1", c.CloseAbandoned)
			}
			close(release)
			synctest.Wait()
			if err := sub.CloseContext(context.Background()); err != nil {
				t.Errorf("CloseContext after the Handler returned = %v", err)
			}
		})
	})
	t.Run("from the Handler", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			done := make(chan error, 1)
			var sub *Subscription
			var once sync.Once
			ready := make(chan struct{})
			sub, err = s.Subscribe(SubscriptionConfig{Handler: func(Event) {
				<-ready
				once.Do(func() { done <- sub.CloseContext(context.Background()) })
			}})
			if err != nil {
				t.Fatal(err)
			}
			close(ready)
			sub.process(streamFrame(0, 1, 0), time.Unix(1000, 0))
			if err := <-done; err != nil {
				t.Errorf("CloseContext from the Handler = %v", err)
			}
		})
	})
	t.Run("held Handler, no deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{})
			if err != nil {
				t.Fatal(err)
			}
			sub, err := s.Subscribe(SubscriptionConfig{Handler: func(Event) {
				close(entered)
				<-release
			}})
			if err != nil {
				t.Fatal(err)
			}
			sub.process(streamFrame(0, 1, 0), time.Unix(1000, 0))
			<-entered
			start := time.Now()
			if err := sub.CloseContext(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("CloseContext(context.Background()) = %v, want DeadlineExceeded", err)
			}
			if d := time.Since(start); d != DefaultCloseTimeout {
				t.Errorf("CloseContext waited %v, want DefaultCloseTimeout", d)
			}
			if c := sub.Counters(); c.CloseAbandoned != 1 {
				t.Errorf("CloseAbandoned = %d, want 1", c.CloseAbandoned)
			}
			close(release)
			synctest.Wait()
			_ = s.Close()
		})
	})
	t.Run("from another subscription's Handler", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{})
			if err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{})
			release := make(chan struct{})
			b, err := s.Subscribe(SubscriptionConfig{GocbRef: "B", Handler: func(Event) {
				close(entered)
				<-release
			}})
			if err != nil {
				t.Fatal(err)
			}
			b.process(streamFrame(0, 1, 0), time.Unix(1000, 0))
			<-entered
			done := make(chan error, 1)
			var once sync.Once
			a, err := s.Subscribe(SubscriptionConfig{GocbRef: "A", Handler: func(Event) {
				once.Do(func() { done <- b.CloseContext(context.Background()) })
			}})
			if err != nil {
				t.Fatal(err)
			}
			a.process(streamFrame(0, 1, 0), time.Unix(1000, 0))
			if err := <-done; err != nil {
				t.Fatalf("b.CloseContext from a's Handler = %v, want nil", err)
			}
			if c := b.Counters(); c.CloseAbandoned != 1 {
				t.Errorf("b CloseAbandoned = %d, want 1", c.CloseAbandoned)
			}
			if c := a.Counters(); c.CloseAbandoned != 0 {
				t.Errorf("a CloseAbandoned = %d, want 0", c.CloseAbandoned)
			}
			close(release)
			_ = s.Close()
		})
	})
	t.Run("no Handler", func(t *testing.T) {
		s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{})
		if err != nil {
			t.Fatal(err)
		}
		sub, err := s.Subscribe(SubscriptionConfig{})
		if err != nil {
			t.Fatal(err)
		}
		if err := sub.CloseContext(context.Background()); err != nil {
			t.Errorf("CloseContext = %v", err)
		}
		if err := s.CloseContext(context.Background()); err != nil {
			t.Errorf("Subscriber.CloseContext = %v", err)
		}
	})
}

type orderMetrics struct {
	NopMetrics
	mu   sync.Mutex
	refs []string
}

func (m *orderMetrics) Event(ref string, _ EventKind, _ bool) {
	m.mu.Lock()
	m.refs = append(m.refs, ref)
	m.mu.Unlock()
}

// Observations beyond the fixed array of a frame are kept and reported in
// order; without a DecodeErrorQueue nothing is counted as dropped.
func TestObservations_BeyondTheArray(t *testing.T) {
	m := &orderMetrics{}
	s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	var o observations
	want := []string{"a", "b", "c", "d", "e", "f"}
	for _, ref := range want {
		o.event(eventObservation{gocbRef: ref})
	}
	o.report(s)
	if err := s.FlushObservations(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(m.refs, want) {
		t.Errorf("reported %v, want %v", m.refs, want)
	}
	if n := s.DecodeErrorsDropped(); n != 0 {
		t.Errorf("DecodeErrorsDropped without a queue = %d, want 0", n)
	}
}
