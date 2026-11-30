// SPDX-License-Identifier: MIT

package goose

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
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

// A Now that calls runtime.Goexit while Run sends the initial state
// ends Run's goroutine without holding the publisher's lock: Publish
// still sends.
func TestPublisher_RunGoexitReleasesLock(t *testing.T) {
	hub := NewHub()
	rx := hub.NewPort(MAC{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	frames := recvFrames(ctx, t, rx)
	var armed atomic.Bool
	cfg := pubConfig()
	cfg.Now = func() time.Time {
		if armed.CompareAndSwap(true, false) {
			runtime.Goexit()
		}
		return time.Now()
	}
	p, err := NewPublisher(hub.NewPort(MAC{}), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	armed.Store(true)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		_ = p.Run(ctx)
	}()
	<-ended
	published := make(chan error, 1)
	go func() { published <- p.Publish([]*mms.Value{mms.NewBoolean(true), mms.NewInteger(2)}) }()
	select {
	case err := <-published:
		if err != nil {
			t.Fatalf("Publish = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Publish blocked after the Goexit")
	}
	if f := nextFrame(t, frames); f == nil {
		t.Fatal("no frame")
	}
}
