// SPDX-License-Identifier: MIT

package goose

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
)

// A Handler that calls runtime.Goexit ends the goroutine that calls it:
// it is counted, and the next events reach the Handler.
func TestHandler_Goexit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	var calls atomic.Int32
	got := make(chan Event, 8)
	sub, err := s.Subscribe(SubscriptionConfig{Handler: func(ev Event) {
		if calls.Add(1) == 1 {
			runtime.Goexit()
		}
		got <- ev
	}})
	if err != nil {
		t.Fatal(err)
	}
	s.HandleFrame(mustEncode(t, streamFrame(0, 1, 0)))
	select {
	case <-got:
	case <-ctx.Done():
		t.Fatal("the Handler received nothing after the Goexit")
	}
	if c := sub.Counters(); c.CallbacksRecovered != 1 {
		t.Errorf("CallbacksRecovered = %d, want 1", c.CallbacksRecovered)
	}
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
}

// A Clock that calls runtime.Goexit ends only the goroutine that reads
// it, never Run's: Run sends the initial state and the retransmissions
// (stamped with the host time, ClockNotSynchronized), and Publish still
// sends.
func TestPublisher_ClockGoexitHoldsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hub := NewHub()
		rx := hub.NewPort(MAC{})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		frames := recvFrames(ctx, t, rx)
		var calls atomic.Int32
		cfg := pubConfig()
		cfg.Clock = func() (time.Time, uint8) {
			calls.Add(1)
			runtime.Goexit()
			return time.Time{}, 0
		}
		p, err := NewPublisher(hub.NewPort(MAC{}), cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = p.Close() }()
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			_ = p.Run(ctx)
		}()
		f := nextFrame(t, frames)
		if f == nil || f.PDU.TimeQuality&0x20 == 0 {
			t.Fatalf("initial frame %+v, want one stamped ClockNotSynchronized", f)
		}
		if err := p.Publish([]*mms.Value{mms.NewBoolean(true), mms.NewInteger(2)}); err != nil {
			t.Fatalf("Publish = %v", err)
		}
		if f := nextFrame(t, frames); f == nil {
			t.Fatal("no frame")
		}
		if calls.Load() == 0 {
			t.Error("the Clock was never read")
		}
		if reads, failed := p.clock.Stats(); reads != 0 || failed == 0 {
			t.Errorf("clock reads %d, failed %d; want 0 and some", reads, failed)
		}
		cancel()
		<-ended
	})
}
