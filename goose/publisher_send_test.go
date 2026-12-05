// SPDX-License-Identifier: MIT

package goose

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-mms"
)

// holdGate holds the calls that pass it while it is armed, until it is
// released.
type holdGate struct {
	armed   atomic.Bool
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func newHoldGate() *holdGate {
	return &holdGate{entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *holdGate) pass() {
	if !g.armed.Load() {
		return
	}
	g.once.Do(func() { close(g.entered) })
	<-g.release
}

// open disarms the gate and lets the held calls go on. It is idempotent.
func (g *holdGate) open() {
	if g.armed.CompareAndSwap(true, false) {
		close(g.release)
	}
}

// waitEntered waits until a call is held.
func (g *holdGate) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no call reached the gate")
	}
}

type heldTransport struct {
	recordTransport
	g *holdGate
}

func (h *heldTransport) Send(b []byte) error {
	h.g.pass()
	return h.recordTransport.Send(b)
}

type heldMetrics struct {
	NopMetrics
	g *holdGate
}

func (m heldMetrics) FrameSent(string, bool) { m.g.pass() }

// heldHandler holds the records with message msg.
type heldHandler struct {
	g   *holdGate
	msg string
}

func (h heldHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h heldHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.msg {
		h.g.pass()
	}
	return nil
}
func (h heldHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h heldHandler) WithGroup(string) slog.Handler      { return h }

// returnsWithin runs fn and reports whether it returned within two
// seconds.
func returnsWithin(fn func()) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
		return true
	case <-time.After(2 * time.Second):
		return false
	}
}

// While the Transport, the Metrics or the Logger of a frame does not
// return, State, Config and the state changes of other goroutines do not
// wait for it, and the frames still go out one at a time in state order.
// Publish does not wait for the Transport: the second Publish returns
// while the first frame is held.
func TestPublisherHookOutsideLock(t *testing.T) {
	for _, hook := range []string{"transport", "metrics", "logger"} {
		t.Run(hook, func(t *testing.T) {
			g := newHoldGate()
			tr := &heldTransport{recordTransport: recordTransport{Transport: NewHub().NewPort(MAC{})}, g: g}
			cfg := pubConfig()
			switch hook {
			case "metrics":
				cfg.Metrics = heldMetrics{g: g}
			case "logger":
				cfg.Logger = slog.New(heldHandler{g: g, msg: "goose: sent"})
			}
			if hook != "transport" {
				tr.g = newHoldGate() // never armed
			}
			p, err := NewPublisher(tr, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = p.Close() }()
			defer g.open()

			g.armed.Store(true)
			first := make(chan error, 1)
			go func() { first <- p.Publish([]*mms.Value{mms.NewBoolean(true), mms.NewInteger(2)}) }()
			g.waitEntered(t)

			if !returnsWithin(func() { _ = p.State() }) {
				t.Fatal("State waits for the held " + hook)
			}
			if !returnsWithin(func() { _ = p.Config() }) {
				t.Fatal("Config waits for the held " + hook)
			}
			// A second state is built at once and sent after the first.
			second := make(chan error, 1)
			go func() { second <- p.Publish([]*mms.Value{mms.NewBoolean(false), mms.NewInteger(3)}) }()
			deadline := time.Now().Add(2 * time.Second)
			for p.State().StNum != 2 {
				if time.Now().After(deadline) {
					t.Fatal("the second state waits for the held " + hook)
				}
				time.Sleep(time.Millisecond)
			}
			for _, c := range []chan error{first, second} {
				select {
				case err := <-c:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("Publish waits for the held " + hook)
				}
			}

			g.open()
			flushSends(t, p)
			frames := tr.sent()
			if len(frames) != 2 {
				t.Fatalf("%d frames sent, want 2", len(frames))
			}
			for i, raw := range frames {
				f, err := Decode(raw)
				if err != nil {
					t.Fatal(err)
				}
				if f.PDU.StNum != uint32(i+1) || f.PDU.SqNum != 0 {
					t.Errorf("frame %d: stNum %d sqNum %d", i, f.PDU.StNum, f.PDU.SqNum)
				}
			}
			if st := p.State(); st.Sent != 2 {
				t.Errorf("Sent = %d, want 2", st.Sent)
			}
		})
	}
}

// SetEnabled(false) returns after the frames queued before it have been
// sent, so no frame follows it, and does not hold the publisher's lock
// while it waits.
func TestPublisherDisableWaitsForBuiltFrames(t *testing.T) {
	g := newHoldGate()
	tr := &heldTransport{recordTransport: recordTransport{Transport: NewHub().NewPort(MAC{})}, g: g}
	p, err := NewPublisher(tr, pubConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	defer g.open()

	g.armed.Store(true)
	published := make(chan error, 1)
	go func() { published <- p.Publish([]*mms.Value{mms.NewBoolean(true), mms.NewInteger(2)}) }()
	g.waitEntered(t)
	// A second state waits in the queue behind the held frame.
	if err := p.Publish([]*mms.Value{mms.NewBoolean(false), mms.NewInteger(4)}); err != nil {
		t.Fatal(err)
	}

	disabled := make(chan error, 1)
	go func() { disabled <- p.SetEnabled(false) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		var st PublisherState
		if !returnsWithin(func() { st = p.State() }) {
			t.Fatal("SetEnabled(false) waits for the held transport under the lock")
		}
		if !st.Enabled {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("SetEnabled(false) did not disable")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-disabled:
		t.Fatalf("SetEnabled(false) returned (%v) before the frame built earlier was sent", err)
	case <-time.After(20 * time.Millisecond):
	}
	g.open()
	if err := <-published; err != nil {
		t.Fatal(err)
	}
	if err := <-disabled; err != nil {
		t.Fatal(err)
	}
	n := len(tr.sent())
	if n != 2 {
		t.Fatalf("%d frames sent before SetEnabled(false) returned, want 2", n)
	}
	if err := p.Publish([]*mms.Value{mms.NewBoolean(false), mms.NewInteger(3)}); err != nil {
		t.Fatal(err)
	}
	if got := len(tr.sent()); got != n {
		t.Fatalf("%d frames sent while disabled", got-n)
	}
}

// Concurrent Publish calls and the retransmissions of Run reach the
// transport in the order of their (stNum, sqNum). A state whose frame
// found the send queue full is counted in SendDropped and not sent.
func TestPublisherFrameOrderConcurrent(t *testing.T) {
	tr := &recordTransport{Transport: NewHub().NewPort(MAC{})}
	cfg := pubConfig()
	cfg.MinTime, cfg.MaxTime = time.Millisecond, 2*time.Millisecond
	p, err := NewPublisher(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	run := make(chan error, 1)
	go func() { run <- p.Run(ctx) }()

	const workers, each = 8, 50
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range each {
				if err := p.Publish([]*mms.Value{mms.NewBoolean(i%2 == 0), mms.NewInteger(int64(w*each + i))}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	time.Sleep(5 * time.Millisecond) // a few retransmissions of the last state
	cancel()
	if err := <-run; err != nil {
		t.Fatal(err)
	}
	_ = p.Close()

	var prevSt, prevSq uint32
	states := 0
	for i, raw := range tr.sent() {
		f, err := Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		st, sq := f.PDU.StNum, f.PDU.SqNum
		switch {
		case i == 0:
		case st == prevSt && sq == prevSq+1:
		case st > prevSt:
		default:
			t.Fatalf("frame %d: (stNum %d, sqNum %d) after (%d, %d)", i, st, sq, prevSt, prevSq)
		}
		if sq == 0 {
			states++
		}
		prevSt, prevSq = st, sq
	}
	// Every Publish, and the initial state of Run when Run came first:
	// sent, or dropped and counted.
	st := p.State()
	if got := uint64(states) + st.SendDropped; got != uint64(st.StNum) || st.StNum < workers*each {
		t.Fatalf("%d states sent and %d dropped, want %d (at least %d)", states, st.SendDropped, st.StNum, workers*each)
	}
}

// A Transport that ends the sending goroutine is counted; the next frame
// is sent by a new one.
func TestPublisherTransportGoexitNextFrameSent(t *testing.T) {
	tr := &goexitOnceTransport{recordTransport: recordTransport{Transport: NewHub().NewPort(MAC{})}}
	p, err := NewPublisher(tr, pubConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = p.Publish([]*mms.Value{mms.NewBoolean(true), mms.NewInteger(2)})
	}()
	<-done
	if !returnsWithin(func() {
		if err := p.Publish([]*mms.Value{mms.NewBoolean(false), mms.NewInteger(3)}); err != nil {
			t.Error(err)
		}
	}) {
		t.Fatal("the frame after a Transport that ended the goroutine is not sent")
	}
	flushSends(t, p)
	if n := len(tr.sent()); n != 1 {
		t.Fatalf("%d frames sent, want 1", n)
	}
	if st := p.State(); st.SendErrors != 1 || st.Sent != 1 {
		t.Fatalf("state %+v, want 1 sent and 1 send error", st)
	}
}

type goexitOnceTransport struct {
	recordTransport
	exited atomic.Bool
}

func (g *goexitOnceTransport) Send(b []byte) error {
	if g.exited.CompareAndSwap(false, true) {
		runtime.Goexit()
	}
	return g.recordTransport.Send(b)
}

// A state whose frame exceeds MaxPayload is not sent: Publish returns
// ErrLimitExceeded and the next state is sent as usual.
func TestPublisherOversizedStateNotSent(t *testing.T) {
	tr := &recordTransport{Transport: NewHub().NewPort(MAC{})}
	cfg := pubConfig()
	cfg.Values = []*mms.Value{mms.NewVisibleString("")}
	p, err := NewPublisher(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	big := make([]byte, MaxPayload)
	for i := range big {
		big[i] = 'x'
	}
	if err := p.Publish([]*mms.Value{mms.NewVisibleString(string(big))}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("Publish = %v, want ErrLimitExceeded", err)
	}
	if err := p.Publish([]*mms.Value{mms.NewVisibleString("ok")}); err != nil {
		t.Fatal(err)
	}
	flushSends(t, p)
	if n := len(tr.sent()); n != 1 {
		t.Fatalf("%d frames sent, want 1", n)
	}
}

// Before its first state a publisher schedules no retransmission.
func TestPublisherNoRetransmissionBeforeFirstState(t *testing.T) {
	cfg := pubConfig()
	cfg.Values = nil
	p, err := NewPublisher(&recordTransport{Transport: NewHub().NewPort(MAC{})}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	if next := p.retransmit(time.Now()); !next.IsZero() {
		t.Fatalf("next retransmission at %v", next)
	}
}

// withsHandler counts WithAttrs calls.
type withsHandler struct{ withs *atomic.Int32 }

func (h withsHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (h withsHandler) Handle(context.Context, slog.Record) error { return nil }
func (h withsHandler) WithAttrs([]slog.Attr) slog.Handler {
	h.withs.Add(1)
	return h
}
func (h withsHandler) WithGroup(string) slog.Handler { return h }

// NewPublisher does not call the logger's WithAttrs: the publisher
// derives its logger once, when it first logs.
func TestPublisherLoggerOnFirstUse(t *testing.T) {
	h := withsHandler{withs: new(atomic.Int32)}
	cfg := pubConfig()
	cfg.Logger = slog.New(h)
	p, err := NewPublisher(NewHub().NewPort(MAC{}), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	if n := h.withs.Load(); n != 0 {
		t.Fatalf("NewPublisher called WithAttrs %d times", n)
	}
	for range 3 {
		if err := p.Publish(cfg.Values); err != nil {
			t.Fatal(err)
		}
	}
	flushSends(t, p)
	if err := p.FlushObservations(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := h.withs.Load(); n != 1 {
		t.Fatalf("WithAttrs called %d times, want 1", n)
	}
}

// flushSends waits until the frames queued so far have been sent.
func flushSends(t testing.TB, p *Publisher) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.sender.Flush(ctx); err != nil {
		t.Fatal("the queued frames were not sent:", err)
	}
}
