// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Publisher.Close and Subscriber.Close are bounded drains that count the
// application code they stop waiting for (policy 1.10 CONC-R01, lifecycle
// Close contract items 4 and 7). The times are the fake time of the
// synctest bubble.

// countOf returns the integer field name of v, 0 when v has no such field.
func countOf(v any, name string) int64 {
	f := reflect.ValueOf(v).FieldByName(name)
	switch {
	case !f.IsValid():
		return 0
	case f.CanUint():
		return int64(f.Uint())
	case f.CanInt():
		return f.Int()
	}
	return 0
}

// wantCounted checks the total and running count of field in v.
func wantCounted(t *testing.T, v any, field string, total, running int64) {
	t.Helper()
	if got := countOf(v, field); got != total {
		t.Errorf("%s = %d, want %d", field, got, total)
	}
	if got := countOf(v, field+"Running"); got != running {
		t.Errorf("%sRunning = %d, want %d", field, got, running)
	}
}

// heldCall holds the first call that passes it while armed, until open.
type heldCall struct {
	armed   atomic.Bool
	taken   atomic.Bool
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newHeldCall() *heldCall {
	return &heldCall{entered: make(chan struct{}), release: make(chan struct{})}
}

func (h *heldCall) pass() {
	if h.armed.Load() && h.taken.CompareAndSwap(false, true) {
		close(h.entered)
		<-h.release
	}
}

func (h *heldCall) open() { h.once.Do(func() { close(h.release) }) }

type heldSendTransport struct {
	Transport
	h *heldCall
}

func (t heldSendTransport) Send(b []byte) error {
	t.h.pass()
	return t.Transport.Send(b)
}

// A Run held by the Transport's Send, the Source or the Clock when Close
// is called: Close waits for it within DefaultCloseTimeout, then returns
// context.DeadlineExceeded and counts it in SendAbandoned (Send, Source)
// or ClockAbandoned, and in its Running count until it returns.
func TestPublisherClose_CountsAbandonedCalls(t *testing.T) {
	for _, hook := range []string{"Send", "Source", "Clock"} {
		t.Run(hook, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHeldCall()
				defer h.open()
				cfg := pubConfig()
				var tr Transport = NewHub().NewPort(MAC{})
				field := "SendAbandoned"
				switch hook {
				case "Send":
					tr = heldSendTransport{Transport: tr, h: h}
				case "Source":
					cfg.Layout = nil
					cfg.Source = func(_ SampleInfo, dst []byte) []byte {
						h.pass()
						return append(dst, make([]byte, 64)...)
					}
				case "Clock":
					field = "ClockAbandoned"
					cfg.RefrTm = true
					cfg.Clock = func() (time.Time, uint8) {
						h.pass()
						return time.Now(), 0x0a
					}
				}
				p, err := NewPublisher(tr, cfg)
				if err != nil {
					t.Fatal(err)
				}
				synctest.Wait() // a first reading of the Clock, if any, has returned
				h.armed.Store(true)
				ran := make(chan error, 1)
				go func() { ran <- p.Run(context.Background()) }()
				<-h.entered
				start := time.Now()
				err = p.Close()
				if d := time.Since(start); d != DefaultCloseTimeout {
					t.Errorf("Close returned after %v, want its bound %v", d, DefaultCloseTimeout)
				}
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Close = %v, want context.DeadlineExceeded", err)
				}
				wantCounted(t, p.State(), field, 1, 1)
				_ = p.Close() // counted once
				wantCounted(t, p.State(), field, 1, 1)
				h.open()
				if err := <-ran; err != nil {
					t.Errorf("Run = %v, want nil", err)
				}
				synctest.Wait()
				wantCounted(t, p.State(), field, 1, 0)
			})
		})
	}
}

// closingSendTransport calls Close of the publisher in p from Send, once.
type closingSendTransport struct {
	Transport
	p      atomic.Pointer[Publisher]
	closed chan error
	once   sync.Once
}

func (c *closingSendTransport) Send(b []byte) error {
	if p := c.p.Load(); p != nil {
		c.once.Do(func() { c.closed <- p.CloseContext(context.Background()) })
	}
	return c.Transport.Send(b)
}

// CloseContext called from the Transport's Send of the same publisher
// returns at once: it does not wait for the Run it is called from, and
// counts nothing; Run then returns.
func TestPublisherCloseContext_FromOwnSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &closingSendTransport{Transport: NewHub().NewPort(MAC{}), closed: make(chan error, 1)}
		p, err := NewPublisher(tr, pubConfig())
		if err != nil {
			t.Fatal(err)
		}
		tr.p.Store(p)
		ran := make(chan error, 1)
		go func() { ran <- p.Run(context.Background()) }()
		err = <-tr.closed
		start := time.Now()
		if err != nil {
			t.Errorf("CloseContext from Send = %v, want nil", err)
		}
		if err := <-ran; err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("Run returned %v after the CloseContext", d)
		}
		wantCounted(t, p.State(), "SendAbandoned", 0, 0)
	})
}

// CloseContext called from the Send of another publisher while this one's
// Run is held by its own Send cannot tell the two Runs apart: it returns
// at once and counts this publisher's Run as abandoned until it returns.
func TestPublisherCloseContext_FromAnotherSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hub := NewHub()
		h := newHeldCall()
		defer h.open()
		h.armed.Store(true)
		b, err := NewPublisher(heldSendTransport{Transport: hub.NewPort(MAC{}), h: h}, pubConfig())
		if err != nil {
			t.Fatal(err)
		}
		ranB := make(chan error, 1)
		go func() { ranB <- b.Run(context.Background()) }()
		<-h.entered // b's Run is held in its Send
		tr := &closingSendTransport{Transport: hub.NewPort(MAC{}), closed: make(chan error, 1)}
		a, err := NewPublisher(tr, pubConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = a.Close() }()
		tr.p.Store(b)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() { _ = a.Run(ctx) }()
		start := time.Now()
		if err := <-tr.closed; err != nil || time.Since(start) != 0 {
			t.Errorf("CloseContext from another Send = %v after %v, want nil at once", err, time.Since(start))
		}
		wantCounted(t, b.State(), "SendAbandoned", 1, 1)
		h.open()
		if err := <-ranB; err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
		wantCounted(t, b.State(), "SendAbandoned", 1, 0)
	})
}

// A SubscriberConfig.Now that does not return when Close is called:
// Close waits for it within DefaultCloseTimeout and counts it in
// ClockAbandoned, and in its Running count until it returns.
func TestSubscriberClose_CountsAbandonedNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHeldCall()
		defer h.open()
		s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{Now: func() time.Time {
			h.pass()
			return time.Now()
		}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Subscribe(SubscriptionConfig{}); err != nil {
			t.Fatal(err)
		}
		h.armed.Store(true)
		s.HandleFrame(frameWith(t, nil, 1))
		<-h.entered
		start := time.Now()
		if err := s.Close(); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close = %v, want context.DeadlineExceeded", err)
		}
		if d := time.Since(start); d != DefaultCloseTimeout {
			t.Errorf("Close returned after %v, want its bound %v", d, DefaultCloseTimeout)
		}
		wantCounted(t, s.Counters(), "ClockAbandoned", 1, 1)
		h.open()
		synctest.Wait()
		wantCounted(t, s.Counters(), "ClockAbandoned", 1, 0)
	})
}

type heldSentMetrics struct {
	NopMetrics
	h *heldCall
}

func (m heldSentMetrics) FrameSent(string, int) { m.h.pass() }

// A Metrics call that does not return: Close waits for the observations
// within DefaultCloseTimeout and then returns context.DeadlineExceeded;
// Run is not counted as abandoned.
func TestPublisherClose_ObservationsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHeldCall()
		defer h.open()
		cfg := pubConfig()
		cfg.Metrics = heldSentMetrics{h: h}
		p, err := NewPublisher(NewHub().NewPort(MAC{}), cfg)
		if err != nil {
			t.Fatal(err)
		}
		h.armed.Store(true)
		ran := make(chan error, 1)
		go func() { ran <- p.Run(context.Background()) }()
		<-h.entered
		start := time.Now()
		if err := p.Close(); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close = %v, want context.DeadlineExceeded", err)
		}
		if d := time.Since(start); d != DefaultCloseTimeout {
			t.Errorf("Close returned after %v, want its bound %v", d, DefaultCloseTimeout)
		}
		if err := <-ran; err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
		wantCounted(t, p.State(), "SendAbandoned", 0, 0)
	})
}
