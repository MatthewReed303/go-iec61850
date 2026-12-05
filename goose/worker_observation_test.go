// SPDX-License-Identifier: MIT

package goose

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
)

// Observational application code (the Metrics, the slog.Handler of the
// Logger, a configured clock) never runs on the receiving goroutine, on
// a supervision timer or on the publisher's Run (CONC-R02): when it
// blocks it holds at most the one goroutine that delivers the
// observations, and the protocol work goes on.

// gate blocks every call made while it is armed, until it is released,
// and records how many calls it held at the same time.
type gate struct {
	armed   atomic.Bool
	release chan struct{}
	once    sync.Once

	mu      sync.Mutex
	held    int
	maxHeld int
}

func newGate() *gate { return &gate{release: make(chan struct{})} }

func (g *gate) wait() {
	if !g.armed.Load() {
		return
	}
	g.mu.Lock()
	g.held++
	g.maxHeld = max(g.maxHeld, g.held)
	g.mu.Unlock()
	<-g.release
	g.mu.Lock()
	g.held--
	g.mu.Unlock()
}

// maxHeldCalls returns how many calls were held at once at most.
func (g *gate) maxHeldCalls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.maxHeld
}

// open releases every held call and lets later calls through.
func (g *gate) open() {
	g.once.Do(func() {
		g.armed.Store(false)
		close(g.release)
	})
}

type gateMetrics struct{ g *gate }

func (m gateMetrics) FrameSent(string, bool)        { m.g.wait() }
func (m gateMetrics) SendError(string, error)       { m.g.wait() }
func (m gateMetrics) FrameReceived(string)          { m.g.wait() }
func (m gateMetrics) FrameDropped(string)           { m.g.wait() }
func (m gateMetrics) Event(string, EventKind, bool) { m.g.wait() }

type gateHandler struct{ g *gate }

func (h gateHandler) Enabled(context.Context, slog.Level) bool  { h.g.wait(); return true }
func (h gateHandler) Handle(context.Context, slog.Record) error { h.g.wait(); return nil }
func (h gateHandler) WithAttrs([]slog.Attr) slog.Handler        { return h }
func (h gateHandler) WithGroup(string) slog.Handler             { return h }

// observed configures one kind of observational application code with
// the gate.
var observed = []struct {
	name string
	sub  func(g *gate, c *SubscriberConfig)
	pub  func(g *gate, c *PublisherConfig)
}{
	{"Metrics",
		func(g *gate, c *SubscriberConfig) { c.Metrics = gateMetrics{g} },
		func(g *gate, c *PublisherConfig) { c.Metrics = gateMetrics{g} }},
	{"Logger",
		func(g *gate, c *SubscriberConfig) { c.Logger = slog.New(gateHandler{g}) },
		func(g *gate, c *PublisherConfig) { c.Logger = slog.New(gateHandler{g}) }},
	{"Now",
		func(g *gate, c *SubscriberConfig) { c.Now = func() time.Time { g.wait(); return time.Now() } },
		func(g *gate, c *PublisherConfig) { c.Now = func() time.Time { g.wait(); return time.Now() } }},
	{"Clock",
		nil,
		func(g *gate, c *PublisherConfig) {
			c.Clock = func() (time.Time, uint8) { g.wait(); return time.Now(), 0x0a }
		}},
}

// The receiving goroutine and the supervision timers go on while the
// subscriber's Metrics, Logger or Now blocks: every frame is supervised,
// timeAllowedToLive expires, and at most one goroutine is held.
func TestWorkers_SubscriberObservationsOffWorkers(t *testing.T) {
	for _, o := range observed {
		if o.sub == nil {
			continue
		}
		t.Run(o.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newGate()
				defer g.open() // also when the test fails
				var cfg SubscriberConfig
				o.sub(g, &cfg)
				s, err := NewSubscriber(NewHub().NewPort(MAC{}), cfg)
				if err != nil {
					t.Fatal(err)
				}
				// A queue of one: events are dropped (logged) as well.
				sub, err := s.Subscribe(SubscriptionConfig{QueueSize: 1, MaxStreams: 1})
				if err != nil {
					t.Fatal(err)
				}
				var frames [][]byte
				for st := uint32(1); st <= 4; st++ {
					f := streamFrame(0, st, 0)
					f.PDU.TimeAllowedToLive = 1000
					frames = append(frames, mustEncode(t, f))
				}
				frames = append(frames, mustEncode(t, streamFrame(1, 1, 0)), badFrame(t)) // refused at MaxStreams; undecodable
				g.armed.Store(true)
				received := make(chan struct{})
				go func() {
					defer close(received)
					for _, raw := range frames {
						s.HandleFrame(raw)
					}
				}()
				synctest.Wait()
				select {
				case <-received:
				default:
					t.Errorf("the receiving goroutine is held by the %s", o.name)
				}
				if sups := sub.Supervision(); len(sups) != 1 || sups[0].Messages != 4 {
					t.Errorf("supervision %+v, want 4 messages of one stream", sups)
				}
				time.Sleep(1100 * time.Millisecond) // timeAllowedToLive expires
				synctest.Wait()
				if sups := sub.Supervision(); len(sups) != 1 || sups[0].Status != StatusTimeout || sups[0].Timeouts != 1 {
					t.Errorf("supervision %+v after timeAllowedToLive, want a timeout", sups)
				}
				if held := g.maxHeldCalls(); held > 1 {
					t.Errorf("the %s held %d goroutines at once, want at most 1", o.name, held)
				}
				g.open()
				synctest.Wait()
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			})
		})
	}
}

// countPort counts the frames a publisher hands to its transport.
type countPort struct {
	Transport
	n atomic.Int64
}

func (c *countPort) Send(b []byte) error {
	c.n.Add(1)
	return c.Transport.Send(b)
}

// The publisher's Run keeps the retransmission curve, and Publish and
// State return, while its Metrics, Logger, Now or Clock blocks; at most
// one goroutine waits for it.
func TestWorkers_PublisherObservationsOffWorkers(t *testing.T) {
	for _, o := range observed {
		t.Run(o.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newGate()
				defer g.open() // also when the test fails
				cfg := pubConfig()
				cfg.MinTime, cfg.MaxTime = 10*time.Millisecond, 100*time.Millisecond
				cfg.Values = []*mms.Value{mms.NewBoolean(false)}
				o.pub(g, &cfg)
				port := &countPort{Transport: NewHub().NewPort(MAC{2, 0, 0, 0, 0, 1})}
				p, err := NewPublisher(port, cfg)
				if err != nil {
					t.Fatal(err)
				}
				g.armed.Store(true)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				ran := make(chan struct{})
				go func() {
					defer close(ran)
					_ = p.Run(ctx)
				}()
				time.Sleep(time.Second)
				synctest.Wait()
				// 10+20+40+80 ms, then every 100 ms: 13 frames in the
				// first second, the initial one included.
				if n := port.n.Load(); n < 10 {
					t.Errorf("%d frames sent in 1 s while the %s blocks, want the retransmission curve", n, o.name)
				}
				// The publisher's lock is free: Publish and State do not
				// wait for the application.
				if !p.mu.TryLock() {
					t.Errorf("the publisher's lock is held while the %s blocks", o.name)
				} else {
					p.mu.Unlock()
					published := make(chan struct{})
					go func() {
						defer close(published)
						_ = p.Publish([]*mms.Value{mms.NewBoolean(true)})
						_ = p.State()
					}()
					time.Sleep(time.Second)
					synctest.Wait()
					select {
					case <-published:
					default:
						t.Errorf("Publish is held by the %s", o.name)
					}
				}
				if held := g.maxHeldCalls(); held > 1 {
					t.Errorf("the %s held %d goroutines at once, want at most 1", o.name, held)
				}
				g.open()
				cancel()
				<-ran
				synctest.Wait()
				_ = p.Close()
			})
		})
	}
}

// A negative ObservationQueue or SendQueue is refused.
func TestQueues_NegativeRefused(t *testing.T) {
	if _, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{ObservationQueue: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("subscriber ObservationQueue -1: %v, want ErrInvalidConfig", err)
	}
	for name, mod := range map[string]func(*PublisherConfig){
		"ObservationQueue": func(c *PublisherConfig) { c.ObservationQueue = -1 },
		"SendQueue":        func(c *PublisherConfig) { c.SendQueue = -1 },
	} {
		cfg := pubConfig()
		mod(&cfg)
		if _, err := NewPublisher(NewHub().NewPort(MAC{}), cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("publisher %s -1: %v, want ErrInvalidConfig", name, err)
		}
	}
}
