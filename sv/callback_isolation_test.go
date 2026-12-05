// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Callback isolation (otfabric/engineering standards/concurrency.md, rows
// C1 to C12) of the SV subscriber: Metrics without the subscription's
// lock, OnDecodeError with a queue.

type lockMetrics struct {
	NopMetrics
	sub     atomic.Pointer[Subscription]
	n, held atomic.Int64
}

func (m *lockMetrics) Event(string, EventKind, bool) {
	sub := m.sub.Load()
	if sub == nil {
		return
	}
	m.n.Add(1)
	if !lockFreeWithin(&sub.mu) {
		m.held.Add(1)
	}
}

// C1, C2, C8 (IEC-6): Metrics.Event is called without the subscription's
// lock, so it may call Stats or Counters; also for an event the full
// queue drops.
func TestSubscription_EventMetricsNotUnderLock(t *testing.T) {
	m := &lockMetrics{}
	s, err := NewSubscriber(nil, SubscriberConfig{Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	sub, err := s.Subscribe(SubscriptionConfig{EventQueue: 1})
	if err != nil {
		t.Fatal(err)
	}
	m.sub.Store(sub)
	for _, cnt := range []uint16{0, 5, 9} { // a new stream, then gaps: events beyond the queue of 1
		s.HandleFrame(frameWith(t, nil, cnt))
	}
	if err := s.FlushObservations(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m.n.Load() < 2 {
		t.Fatalf("%d Event calls, want at least 2", m.n.Load())
	}
	if h := m.held.Load(); h != 0 {
		t.Errorf("%d of %d Event calls made under the subscription's lock", h, m.n.Load())
	}
}

// badFrame returns an SV frame that does not decode.
func badFrame(t *testing.T) []byte {
	t.Helper()
	bad := frameWith(t, nil, 0)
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
		s, err := NewSubscriber(nil, SubscriberConfig{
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
		var delivered atomic.Int32
		if _, err := s.Subscribe(SubscriptionConfig{OnASDU: func(*Sample) { delivered.Add(1) }}); err != nil {
			t.Fatal(err)
		}
		bad := badFrame(t)
		s.HandleFrame(bad)
		first := <-entered // held
		s.HandleFrame(bad) // queued
		s.HandleFrame(bad) // dropped
		bad[0] ^= 0xff     // the receive buffer is reused
		s.HandleFrame(frameWith(t, nil, 0))
		synctest.Wait() // OnASDU has run on the subscription's goroutine
		if delivered.Load() != 1 {
			t.Errorf("%d ASDUs delivered while OnDecodeError is held, want 1", delivered.Load())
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
// goroutine ends (documented).
func TestDecodeErrorQueue_Goexit(t *testing.T) {
	t.Run("queue", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var calls atomic.Int32
			s, err := NewSubscriber(nil, SubscriberConfig{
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
		s, err := NewSubscriber(nil, SubscriberConfig{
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
	if _, err := NewSubscriber(nil, SubscriberConfig{DecodeErrorQueue: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("DecodeErrorQueue -1: %v, want ErrInvalidConfig", err)
	}
	if s, err := NewSubscriber(nil, SubscriberConfig{}); err != nil || s.DecodeErrorsDropped() != 0 {
		t.Errorf("DecodeErrorsDropped without a queue = %d, %v", s.DecodeErrorsDropped(), err)
	}
}

// pubProbe checks, in every call of the publisher into application code,
// that the publisher's lock is free, and calls the publisher back.
type pubProbe struct {
	NopMetrics
	p     atomic.Pointer[Publisher]
	calls atomic.Int64
	held  sync.Map // the hooks that found the lock taken
}

func (pr *pubProbe) check(hook string) {
	p := pr.p.Load()
	if p == nil {
		return
	}
	pr.calls.Add(1)
	if !lockFreeWithin(&p.mu) {
		pr.held.Store(hook, true)
	}
}

// lockFreeWithin reports whether mu can be taken within a second. A hook
// called with mu held by its own goroutine never can; since v1.32.0 the
// Metrics, Logger and clocks run on goroutines of their own, where the
// sending goroutine may hold mu for a moment.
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

func (pr *pubProbe) FrameSent(string, int)   { pr.check("Metrics.FrameSent") }
func (pr *pubProbe) SendError(string, error) { pr.check("Metrics.SendError") }
func (pr *pubProbe) Enabled(context.Context, slog.Level) bool {
	pr.check("Handler.Enabled")
	return true
}
func (pr *pubProbe) Handle(context.Context, slog.Record) error {
	pr.check("Handler.Handle")
	return nil
}
func (pr *pubProbe) WithAttrs([]slog.Attr) slog.Handler { return pr }
func (pr *pubProbe) WithGroup(string) slog.Handler      { return pr }

type probeSendTransport struct {
	Transport
	pr    *pubProbe
	fail  atomic.Bool
	sent  chan struct{}
	count atomic.Int64
}

func (tr *probeSendTransport) Send(b []byte) error {
	tr.pr.check("Transport.Send")
	if p := tr.pr.p.Load(); p != nil {
		// The application may call the publisher from its transport.
		n := 64
		if l := p.Config().Layout; len(l) > 0 {
			n = l.Size()
		}
		_ = p.UpdateSample(make([]byte, n))
		_ = p.State()
	}
	if tr.count.Add(1) == 3 {
		close(tr.sent)
	}
	if tr.fail.Load() {
		return errors.New("transport refused")
	}
	return tr.Transport.Send(b)
}

// C1, C2, C3, C8: the SV publisher calls its Transport, Metrics, Logger,
// Now, Clock and Source with its lock free, so they may call
// UpdateSample or State (Update, which takes the same lock, is what the server's MSVCB calls when a
// value of its data set changes, with the MSVCB's lock held).
func TestPublisher_ApplicationCodeNotUnderLock(t *testing.T) {
	for _, withSource := range []bool{false, true} {
		t.Run(fmt.Sprintf("source=%v", withSource), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pr := &pubProbe{}
				tr := &probeSendTransport{Transport: NewHub().NewPort(MAC{}), pr: pr, sent: make(chan struct{})}
				tr.fail.Store(true) // SendError and the Logger first
				pc := pubConfig()
				pc.Metrics = pr
				pc.Logger = slog.New(pr)
				pc.RefrTm = true
				pc.Now = func() time.Time { pr.check("Now"); return time.Now() }
				pc.Clock = func() (time.Time, uint8) { pr.check("Clock"); return time.Now(), 0 }
				if withSource {
					pc.Layout = nil
					pc.Source = func(_ SampleInfo, dst []byte) []byte {
						pr.check("Source")
						return append(dst, make([]byte, 64)...)
					}
				}
				p, err := NewPublisher(tr, pc)
				if err != nil {
					t.Fatal(err)
				}
				pr.p.Store(p)
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan struct{})
				go func() { defer close(done); _ = p.Run(ctx) }()
				<-tr.sent
				tr.fail.Store(false)
				time.Sleep(10 * time.Millisecond) // frames sent
				cancel()
				<-done
				_ = p.Close()
				// A Metrics call queued before Close may still be probing
				// the lock (lockFreeWithin sleeps between tries); fake time
				// past its bound lets it return before the bubble ends.
				time.Sleep(2 * time.Second)
				if pr.calls.Load() == 0 {
					t.Fatal("no application code was called")
				}
				pr.held.Range(func(k, _ any) bool {
					t.Errorf("%v was called with the publisher's lock held", k)
					return true
				})
			})
		})
	}
}

// A subscription closed while a frame is processed queues no event and
// reports none to Metrics.
func TestSubscription_EmitAfterCloseReportsNothing(t *testing.T) {
	m := &lockMetrics{}
	s, err := NewSubscriber(nil, SubscriberConfig{Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	sub, err := s.Subscribe(SubscriptionConfig{EventQueue: 1})
	if err != nil {
		t.Fatal(err)
	}
	m.sub.Store(sub)
	_ = sub.Close()
	sub.emit(Event{})
	if n := m.n.Load(); n != 0 {
		t.Errorf("%d Event calls after Close, want 0", n)
	}
}
