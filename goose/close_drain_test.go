// SPDX-License-Identifier: MIT

package goose

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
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

func newRecordTransport() *recordTransport {
	return &recordTransport{Transport: NewHub().NewPort(MAC{})}
}

// heldClockSource returns a clock whose calls wait for release once armed.
func heldClockSource(g *holdGate) func() (time.Time, uint8) {
	return func() (time.Time, uint8) {
		g.pass()
		return time.Now(), 0x0a
	}
}

// A Transport's Send or a Clock that does not return when Close is
// called: Close waits for it within DefaultCloseTimeout, then returns
// context.DeadlineExceeded and counts the call in SendAbandoned or
// ClockAbandoned, and in its Running count until it returns.
func TestPublisherClose_CountsAbandonedCalls(t *testing.T) {
	for _, hook := range []string{"Send", "Clock"} {
		t.Run(hook, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newHoldGate()
				defer g.open()
				g.armed.Store(true)
				cfg := pubConfig()
				var tr Transport = newRecordTransport()
				if hook == "Send" {
					tr = &heldTransport{recordTransport: recordTransport{Transport: NewHub().NewPort(MAC{})}, g: g}
				} else {
					cfg.Clock = heldClockSource(g)
				}
				p, err := NewPublisher(tr, cfg)
				if err != nil {
					t.Fatal(err)
				}
				go func() { _ = p.Publish([]*mms.Value{mms.NewBoolean(true), mms.NewInteger(2)}) }()
				<-g.entered
				start := time.Now()
				err = p.Close()
				if d := time.Since(start); d != DefaultCloseTimeout {
					t.Errorf("Close returned after %v, want its bound %v", d, DefaultCloseTimeout)
				}
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Close = %v, want context.DeadlineExceeded", err)
				}
				wantCounted(t, p.State(), hook+"Abandoned", 1, 1)
				_ = p.Close() // counted once
				wantCounted(t, p.State(), hook+"Abandoned", 1, 1)
				g.open()
				synctest.Wait()
				wantCounted(t, p.State(), hook+"Abandoned", 1, 0)
			})
		})
	}
}

// slowTransport takes a second of the bubble's time per frame.
type slowTransport struct{ recordTransport }

func (s *slowTransport) Send(b []byte) error {
	time.Sleep(time.Second)
	return s.recordTransport.Send(b)
}

// Close waits for the frames queued before it: when it returns they
// have been sent, and no call of the Transport runs any more.
func TestPublisherClose_SendsQueuedFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &slowTransport{recordTransport{Transport: NewHub().NewPort(MAC{})}}
		p, err := NewPublisher(tr, pubConfig())
		if err != nil {
			t.Fatal(err)
		}
		for i := range int64(3) {
			if err := p.Publish([]*mms.Value{mms.NewBoolean(i%2 == 0), mms.NewInteger(i)}); err != nil {
				t.Fatal(err)
			}
		}
		if err := p.Close(); err != nil {
			t.Fatalf("Close = %v", err)
		}
		if n := len(tr.sent()); n != 3 {
			t.Errorf("%d frames sent when Close returned, want the 3 queued before it", n)
		}
		if st := p.State(); st.SendDropped != 0 {
			t.Errorf("SendDropped = %d, want 0", st.SendDropped)
		}
	})
}

// closingTransport calls Close of its publisher from Send.
type closingTransport struct {
	recordTransport
	p      atomic.Pointer[Publisher]
	closed chan error
	once   sync.Once
}

func (c *closingTransport) Send(b []byte) error {
	if p := c.p.Load(); p != nil {
		c.once.Do(func() { c.closed <- p.CloseContext(context.Background()) })
	}
	return c.recordTransport.Send(b)
}

// CloseContext called from the Transport's Send returns at once: it does
// not wait for the call it is made from, and counts nothing.
func TestPublisherCloseContext_FromSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &closingTransport{recordTransport: recordTransport{Transport: NewHub().NewPort(MAC{})}, closed: make(chan error, 1)}
		p, err := NewPublisher(tr, pubConfig())
		if err != nil {
			t.Fatal(err)
		}
		tr.p.Store(p)
		start := time.Now()
		if err := p.Publish([]*mms.Value{mms.NewBoolean(true), mms.NewInteger(2)}); err != nil {
			t.Fatal(err)
		}
		if err := <-tr.closed; err != nil {
			t.Errorf("CloseContext from Send = %v, want nil", err)
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("CloseContext from Send took %v", d)
		}
		synctest.Wait()
		if st := p.State(); st.SendAbandoned != 0 {
			t.Errorf("SendAbandoned = %d, want 0", st.SendAbandoned)
		}
	})
}

// CloseContext with a context that ends first stops waiting then: the
// Send in progress is counted as abandoned, and the frames still queued
// are dropped and counted when it returns.
func TestPublisherCloseContext_Context(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &slowTransport{recordTransport{Transport: NewHub().NewPort(MAC{})}}
		p, err := NewPublisher(tr, pubConfig())
		if err != nil {
			t.Fatal(err)
		}
		for i := range int64(3) {
			_ = p.Publish([]*mms.Value{mms.NewBoolean(i%2 == 0), mms.NewInteger(i)})
		}
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		defer cancel()
		if err := p.CloseContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("CloseContext = %v, want context.DeadlineExceeded", err)
		}
		if st := p.State(); st.SendAbandoned != 1 || st.SendAbandonedRunning != 1 {
			t.Errorf("SendAbandoned %d, running %d; want 1 and 1 (the second frame's Send)", st.SendAbandoned, st.SendAbandonedRunning)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		st := p.State()
		if st.SendAbandonedRunning != 0 || st.Sent != 2 || st.SendDropped != 1 {
			t.Errorf("after the Send returned: running %d, sent %d, dropped %d; want 0, 2 and 1 (the third frame)", st.SendAbandonedRunning, st.Sent, st.SendDropped)
		}
	})
}

// A SubscriberConfig.Now that does not return when Close is called:
// Close waits for it within DefaultCloseTimeout and counts it in
// ClockAbandoned, and in its Running count until it returns.
func TestSubscriberClose_CountsAbandonedNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newHoldGate()
		defer g.open()
		s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{Now: func() time.Time {
			g.pass()
			return time.Now()
		}})
		if err != nil {
			t.Fatal(err)
		}
		g.armed.Store(true)
		s.HandleFrame(mustEncode(t, &Frame{Dst: testDst, AppID: 1, PDU: PDU{GocbRef: "g", DatSet: "d", T: time.Unix(0, 0), AllData: []*mms.Value{mms.NewBoolean(true)}}}))
		<-g.entered
		start := time.Now()
		if err := s.Close(); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close = %v, want context.DeadlineExceeded", err)
		}
		if d := time.Since(start); d != DefaultCloseTimeout {
			t.Errorf("Close returned after %v, want its bound %v", d, DefaultCloseTimeout)
		}
		wantCounted(t, s.Counters(), "ClockAbandoned", 1, 1)
		g.open()
		synctest.Wait()
		wantCounted(t, s.Counters(), "ClockAbandoned", 1, 0)
	})
}

// A Metrics call that does not return: Close waits for the observations
// within DefaultCloseTimeout and then returns context.DeadlineExceeded;
// no call of the Transport or the Clock is counted.
func TestPublisherClose_ObservationsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newHoldGate()
		defer g.open()
		cfg := pubConfig()
		cfg.Metrics = heldMetrics{g: g}
		p, err := NewPublisher(newRecordTransport(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		g.armed.Store(true)
		if err := p.Publish([]*mms.Value{mms.NewBoolean(true), mms.NewInteger(2)}); err != nil {
			t.Fatal(err)
		}
		<-g.entered
		start := time.Now()
		if err := p.Close(); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close = %v, want context.DeadlineExceeded", err)
		}
		if d := time.Since(start); d != DefaultCloseTimeout {
			t.Errorf("Close returned after %v, want its bound %v", d, DefaultCloseTimeout)
		}
		wantCounted(t, p.State(), "SendAbandoned", 0, 0)
		wantCounted(t, p.State(), "ClockAbandoned", 0, 0)
	})
}
