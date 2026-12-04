// SPDX-License-Identifier: MIT

package goose

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// The defaults of v1.31.0 (otfabric/engineering ADR-0021): OnDecodeError
// never runs on the receiving goroutine, Close is bounded, and a full
// event queue announces what it dropped. Each test uses the default
// configuration and fails with that of v1.30.0.

// C1, C5: with the default configuration an OnDecodeError that blocks
// holds neither the receiving goroutine nor another subscription; a
// flood of undecodable frames beyond the queue is dropped and counted.
func TestDefault_BlockedOnDecodeErrorHoldsNoReception(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{
			OnDecodeError: func([]byte, error) {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		var delivered atomic.Int32
		if _, err := s.Subscribe(SubscriptionConfig{Handler: func(Event) { delivered.Add(1) }}); err != nil {
			t.Fatal(err)
		}
		s.HandleFrame(badFrame(t))
		<-entered // held
		for range DefaultDecodeErrorQueue + 5 {
			s.HandleFrame(badFrame(t))
		}
		s.HandleFrame(mustEncode(t, streamFrame(0, 1, 0)))
		synctest.Wait()
		if delivered.Load() == 0 {
			t.Error("no event delivered while OnDecodeError is held")
		}
		if n := s.DecodeErrorsDropped(); n != 5 {
			t.Errorf("DecodeErrorsDropped = %d, want 5", n)
		}
		close(release)
		synctest.Wait()
	})
}

// C5: a full event queue drops the newest event of a stream, counts it,
// and the next event of the stream that is queued announces it.
func TestEvent_LostBeforeAnnounced(t *testing.T) {
	h := newSubHarness(t, SubscriptionConfig{QueueSize: 2}, SubscriberConfig{})
	h.seq(1, 0) // EventSupervision, EventMessage: the queue is full
	h.seq(1, 1) // dropped
	h.seq(1, 2) // dropped
	evs := h.drain()
	if len(evs) != 2 || evs[0].LostBefore != 0 || evs[1].LostBefore != 0 {
		t.Fatalf("events %v", evs)
	}
	h.seq(1, 3)
	evs = h.drain()
	if len(evs) != 1 || evs[0].Kind != EventMessage || evs[0].LostBefore != 2 || evs[0].Frame.PDU.SqNum != 3 {
		t.Fatalf("event after the loss: %+v, want the message of sqNum 3 with LostBefore 2", evs)
	}
	if sup := h.sub.Supervision(); sup[0].DroppedEvents != 2 {
		t.Errorf("DroppedEvents = %d, want 2", sup[0].DroppedEvents)
	}
	h.seq(1, 4)
	if evs := h.drain(); len(evs) != 1 || evs[0].LostBefore != 0 {
		t.Errorf("event after the announcement: %+v, want LostBefore 0", evs)
	}
}

// With OnlyStateChanges, the first message after a loss is delivered
// even when it is a retransmission: it carries the publisher's current
// state, whose change may be what was lost.
func TestEvent_OnlyStateChangesDeliversTheStateAfterALoss(t *testing.T) {
	h := newSubHarness(t, SubscriptionConfig{QueueSize: 2, OnlyStateChanges: true}, SubscriberConfig{})
	h.seq(1, 0) // EventSupervision, EventMessage: the queue is full
	h.seq(2, 0) // the new state is dropped
	h.drain()
	h.seq(2, 1) // a retransmission of state 2
	evs := h.drain()
	if len(evs) != 1 || evs[0].Kind != EventMessage || evs[0].NewState || evs[0].LostBefore != 1 || evs[0].Frame.PDU.StNum != 2 {
		t.Fatalf("after the loss: %+v, want the retransmission of state 2 with LostBefore 1", evs)
	}
	h.seq(2, 2)
	if evs := h.drain(); len(evs) != 0 {
		t.Errorf("a retransmission without a loss was delivered: %+v", evs)
	}
}

// C11, C6: with the default configuration Close waits for a Handler that
// does not return at most DefaultCloseTimeout, counts it, and returns;
// closing again does not wait again for the same Handler.
func TestDefault_CloseBounded(t *testing.T) {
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
		start := time.Now()
		if err := sub.Close(); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close = %v, want DeadlineExceeded", err)
		}
		if d := time.Since(start); d != DefaultCloseTimeout {
			t.Errorf("Close took %v, want %v", d, DefaultCloseTimeout)
		}
		if err := s.Close(); err != nil { // the subscription is gone
			t.Errorf("Subscriber.Close = %v", err)
		}
		if c := sub.Counters(); c.CloseAbandoned != 1 {
			t.Errorf("CloseAbandoned = %d, want 1", c.CloseAbandoned)
		}
		close(release)
		synctest.Wait()
		if err := sub.Close(); err != nil {
			t.Errorf("Close after the Handler returned = %v", err)
		}
	})
}

// C11: Subscriber.Close is bounded the same way.
func TestDefault_SubscriberCloseBounded(t *testing.T) {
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
		if err := s.Close(); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close = %v, want DeadlineExceeded", err)
		}
		if d := time.Since(start); d != DefaultCloseTimeout {
			t.Errorf("Close took %v, want %v", d, DefaultCloseTimeout)
		}
		close(release)
		synctest.Wait()
	})
}

// C11, C4: Close stops the OnDecodeError calls: the calls queued before
// it run before it returns and none starts after it; a call that does
// not return is waited for at most DefaultCloseTimeout and counted; a
// Close from OnDecodeError does not wait for itself.
func TestDefault_CloseStopsOnDecodeError(t *testing.T) {
	newSub := func(t *testing.T, fn func(n int32, s *Subscriber)) (*Subscriber, *atomic.Int32) {
		t.Helper()
		var calls atomic.Int32
		var s *Subscriber
		s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{
			OnDecodeError: func([]byte, error) { fn(calls.Add(1), s) },
		})
		if err != nil {
			t.Fatal(err)
		}
		return s, &calls
	}
	t.Run("drains", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			hold := make(chan struct{})
			s, calls := newSub(t, func(n int32, _ *Subscriber) {
				if n == 1 {
					<-hold
				}
			})
			s.HandleFrame(badFrame(t))
			s.HandleFrame(badFrame(t)) // queued behind the held call
			synctest.Wait()
			done := make(chan error, 1)
			go func() { done <- s.Close() }()
			synctest.Wait()
			s.HandleFrame(badFrame(t)) // after Close: not queued
			close(hold)
			if err := <-done; err != nil {
				t.Fatalf("Close = %v", err)
			}
			if n := calls.Load(); n != 2 || s.DecodeErrorsDropped() != 0 {
				t.Errorf("%d calls when Close returned, %d dropped; want 2, 0", n, s.DecodeErrorsDropped())
			}
		})
	})
	t.Run("bounded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			s, _ := newSub(t, func(int32, *Subscriber) { <-release })
			s.HandleFrame(badFrame(t))
			synctest.Wait()
			start := time.Now()
			if err := s.Close(); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Close with OnDecodeError held = %v, want DeadlineExceeded", err)
			}
			if d := time.Since(start); d != DefaultCloseTimeout {
				t.Errorf("Close took %v, want %v", d, DefaultCloseTimeout)
			}
			if n := s.DecodeErrorsAbandoned(); n != 1 {
				t.Errorf("DecodeErrorsAbandoned = %d, want 1", n)
			}
			close(release)
			synctest.Wait()
			if err := s.Close(); err != nil {
				t.Errorf("Close after the call returned = %v", err)
			}
		})
	})
	t.Run("from the callback", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			got := make(chan error, 1)
			s, _ := newSub(t, func(_ int32, s *Subscriber) { got <- s.Close() })
			s.HandleFrame(badFrame(t))
			if err := <-got; err != nil {
				t.Errorf("Close from OnDecodeError = %v", err)
			}
			synctest.Wait()
		})
	})
}
