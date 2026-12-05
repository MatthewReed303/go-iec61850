// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Subscriber.Close stops Run while Run waits for a frame on a transport
// that delivers none (L3): Run returns nil, the subscriptions are closed
// and no goroutine of the bubble is left. The times are the fake time of
// the synctest bubble.
func TestSubscriberClose_StopsRunOnQuietTransport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{})
		if err != nil {
			t.Fatal(err)
		}
		sub, err := s.Subscribe(SubscriptionConfig{})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel() // ends Run when the test fails
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()

		time.Sleep(time.Second) // fake time: supervision ticks, no frame arrives
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("Run returned %v before Close", err)
		default:
		}

		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run after Close = %v, want nil", err)
			}
		default:
			t.Fatal("Run has not returned after Close on a transport that delivers nothing")
		}
		if _, open := <-sub.Events(); open {
			t.Error("the event channel is not closed")
		}
		if err := s.Close(); err != nil {
			t.Errorf("second Close = %v, want nil", err)
		}
		// Run on a closed subscriber returns at once.
		if err := s.Run(context.Background()); err != nil {
			t.Errorf("Run on a closed subscriber = %v, want nil", err)
		}
	})
}

// The supervision goroutine runs no application code: with a Now and a
// Metrics that block, timeouts are still detected, and Run (which waits
// for the supervision goroutine) returns as soon as its context ends.
func TestSubscriberRun_SupervisionRunsNoApplicationCode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		releaseOnce := sync.OnceFunc(func() { close(release) })
		defer releaseOnce() // also when the test fails
		var armed atomic.Bool
		hold := func() {
			if armed.Load() {
				<-release
			}
		}
		hub := NewHub()
		port, tx := hub.NewPort(MAC{}), hub.NewPort(MAC{2, 0, 0, 0, 0, 9})
		s, err := NewSubscriber(port, SubscriberConfig{
			Now:     func() time.Time { hold(); return time.Now() },
			Metrics: holdMetrics{hold: hold},
		})
		if err != nil {
			t.Fatal(err)
		}
		sub, err := s.Subscribe(SubscriptionConfig{Timeout: 50 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		synctest.Wait()
		armed.Store(true)
		if err := tx.Send(frameWith(t, nil, 1)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if st := sub.Stats(); len(st) != 1 || st[0].Timeouts != 1 {
			t.Errorf("stats %+v, want one timeout", st)
		}
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run = %v, want nil", err)
			}
		default:
			t.Error("Run waits for application code")
		}
		releaseOnce()
		synctest.Wait()
		_ = s.Close()
	})
}

type holdMetrics struct {
	NopMetrics
	hold func()
}

func (m holdMetrics) ASDUReceived(string)           { m.hold() }
func (m holdMetrics) Event(string, EventKind, bool) { m.hold() }
