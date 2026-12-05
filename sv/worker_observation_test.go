// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Observational application code (the Metrics, the slog.Handler of the
// Logger, a configured clock) never runs on the receiving goroutine, on
// the supervision goroutine or on the publisher's Run (CONC-R02): when it
// blocks it holds at most the one goroutine that delivers the
// observations (or reads the clock), and the protocol work goes on.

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

func (m gateMetrics) FrameSent(string, int)         { m.g.wait() }
func (m gateMetrics) SendError(string, error)       { m.g.wait() }
func (m gateMetrics) ASDUReceived(string)           { m.g.wait() }
func (m gateMetrics) FrameDropped(string)           { m.g.wait() }
func (m gateMetrics) Event(string, EventKind, bool) { m.g.wait() }

type gateHandler struct{ g *gate }

func (h gateHandler) Enabled(context.Context, slog.Level) bool  { h.g.wait(); return true }
func (h gateHandler) Handle(context.Context, slog.Record) error { h.g.wait(); return nil }
func (h gateHandler) WithAttrs([]slog.Attr) slog.Handler        { return h }
func (h gateHandler) WithGroup(string) slog.Handler             { return h }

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

// The receiving goroutine and the supervision goroutine go on while the
// subscriber's Metrics, Logger or Now blocks: every ASDU is supervised,
// timeouts are detected, Run returns at Close, and at most one goroutine
// is held.
func TestWorkers_SubscriberObservationsOffWorkers(t *testing.T) {
	for _, o := range observed {
		if o.sub == nil {
			continue
		}
		t.Run(o.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newGate()
				defer g.open() // also when the test fails
				cfg := SubscriberConfig{SupervisionInterval: 10 * time.Millisecond}
				o.sub(g, &cfg)
				hub := NewHub()
				port, tx := hub.NewPort(MAC{}), hub.NewPort(MAC{2, 0, 0, 0, 0, 9})
				s, err := NewSubscriber(port, cfg)
				if err != nil {
					t.Fatal(err)
				}
				// MaxStreams 1: the second stream is refused (logged).
				sub, err := s.Subscribe(SubscriptionConfig{MaxStreams: 1, Timeout: 50 * time.Millisecond})
				if err != nil {
					t.Fatal(err)
				}
				ran := make(chan error, 1)
				go func() { ran <- s.Run(t.Context()) }()
				synctest.Wait()
				g.armed.Store(true)
				for cnt := range uint16(4) {
					if err := tx.Send(streamRaw(t, 0, cnt)); err != nil {
						t.Fatal(err)
					}
				}
				for _, raw := range [][]byte{streamRaw(t, 1, 0), badFrame(t)} {
					if err := tx.Send(raw); err != nil {
						t.Fatal(err)
					}
				}
				synctest.Wait()
				// The refused stream's ASDU matched the subscription: it is
				// counted in ASDUs (as Metrics.ASDUReceived) and in
				// DroppedStreams.
				if c := s.Counters(); c.ASDUs != 5 || c.DroppedStreams != 1 || c.DroppedDecode != 1 {
					t.Errorf("counters %+v", c)
				}
				if st := sub.Stats(); len(st) != 1 || st[0].ASDUs != 4 {
					t.Errorf("stats %+v while the %s blocks, want 4 ASDUs of one stream", st, o.name)
				}
				time.Sleep(100 * time.Millisecond)
				synctest.Wait()
				if st := sub.Stats(); len(st) != 1 || st[0].Timeouts != 1 {
					t.Errorf("stats %+v while the %s blocks, want a timeout", st, o.name)
				}
				_ = s.Close()
				synctest.Wait()
				select {
				case err := <-ran:
					if err != nil {
						t.Errorf("Run = %v", err)
					}
				default:
					t.Errorf("Run has not returned after Close while the %s blocks", o.name)
				}
				if held := g.maxHeldCalls(); held > 1 {
					t.Errorf("the %s held %d goroutines at once, want at most 1", o.name, held)
				}
			})
		})
	}
}

// The publisher's Run keeps the sample rate while its Metrics, Logger,
// Now or Clock blocks; at most one goroutine waits for it.
func TestWorkers_PublisherObservationsOffWorkers(t *testing.T) {
	for _, o := range observed {
		t.Run(o.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newGate()
				defer g.open() // also when the test fails
				cfg := pubConfig()
				cfg.SmpRate = 1000
				cfg.RefrTm = true
				o.pub(g, &cfg)
				var tr Transport = NewHub().NewPort(MAC{2, 0, 0, 0, 0, 1})
				if o.name == "Logger" {
					tr = failTransportOf(tr) // every frame logs its failure
				}
				p, err := NewPublisher(tr, cfg)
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
				st := p.State()
				if n := st.Frames + st.SendErrors; n < 900 {
					t.Errorf("%d frames in 1 s at 1000/s while the %s blocks", n, o.name)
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

// failing is a transport whose Send fails.
type failing struct{ Transport }

func (failing) Send([]byte) error { return errSendFailed }

var errSendFailed = &ValidationError{Field: "send", Err: ErrInvalidFrame}

func failTransportOf(t Transport) Transport { return failing{t} }

// A negative ObservationQueue is refused.
func TestQueues_NegativeRefused(t *testing.T) {
	if _, err := NewSubscriber(nil, SubscriberConfig{ObservationQueue: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("subscriber ObservationQueue -1: %v, want ErrInvalidConfig", err)
	}
	cfg := pubConfig()
	cfg.ObservationQueue = -1
	if _, err := NewPublisher(discard{}, cfg); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("publisher ObservationQueue -1: %v, want ErrInvalidConfig", err)
	}
}
