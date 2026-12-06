// SPDX-License-Identifier: MIT

package iec61850

import (
	"bytes"
	"context"
	"log/slog"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-iec61850/goose"
	"github.com/otfabric/go-iec61850/sv"
	"github.com/otfabric/go-mms"
)

// Close and Shutdown wait for application code only within their bound,
// and count in ServerStats what they stop waiting for: a cumulative total
// and, until the code returns, a running count; each abandonment is
// logged once at Warn (policy 1.10 CONC-R01, lifecycle Close contract
// item 7; TESTING.md C11).

// statCount returns the integer field name of v (a ServerStats or a
// publisher state), 0 when v has no such field.
func statCount(v any, name string) int64 {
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

// wantAbandoned checks that field in st counts one call, and the
// running count of it.
func wantAbandoned(t *testing.T, st any, field string, running int64) {
	t.Helper()
	if got := statCount(st, field); got != 1 {
		t.Errorf("%s = %d, want 1", field, got)
	}
	if got := statCount(st, field+"Running"); got != running {
		t.Errorf("%sRunning = %d, want %d", field, got, running)
	}
}

// logRecorder is a log handler that keeps the messages of the records.
type logRecorder struct {
	mu   sync.Mutex
	buf  bytes.Buffer
	text slog.Handler
}

func newLogRecorder() *logRecorder {
	r := &logRecorder{}
	r.text = slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.buf.Write(p)
	}), &slog.HandlerOptions{Level: slog.LevelWarn})
	return r
}

func (r *logRecorder) count(msg string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Count(r.buf.String(), msg)
}

// libraryWaiters returns the goroutines of the library that wait for the
// goroutines an engine stop stopped waiting for: the helper goroutines
// that ran sync.WaitGroup.Wait for a bounded wait before v1.36.0.
func libraryWaiters() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	n := 0
	for g := range strings.SplitSeq(string(buf), "\n\n") {
		if strings.Contains(g, "sync.(*WaitGroup).Wait") && strings.Contains(g, "go-iec61850.") {
			n++
		}
	}
	return n
}

// firstSendGate holds the first call of Send that passes it while armed,
// until it is opened; the other calls go on.
type firstSendGate struct {
	armed   atomic.Bool
	taken   atomic.Bool
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newFirstSendGate() *firstSendGate {
	return &firstSendGate{entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *firstSendGate) pass() {
	if g.armed.Load() && g.taken.CompareAndSwap(false, true) {
		close(g.entered)
		<-g.release
	}
}

func (g *firstSendGate) open() { g.once.Do(func() { close(g.release) }) }

type firstGOOSETransport struct {
	goose.Transport
	g *firstSendGate
}

func (t firstGOOSETransport) Send(b []byte) error {
	t.g.pass()
	return t.Transport.Send(b)
}

type firstSVTransport struct {
	sv.Transport
	g *firstSendGate
}

func (t firstSVTransport) Send(b []byte) error {
	t.g.pass()
	return t.Transport.Send(b)
}

// The GOOSE and SV publishers of the server: Close stops waiting for a
// Transport.Send that does not return at its bound and counts it in
// PublisherCallsAbandoned and PublisherCallsAbandonedRunning until it
// returns; the abandonment is logged once; no goroutine of the library
// waits for the call.
func TestServerClose_CountsAbandonedPublisherSend(t *testing.T) {
	for _, engine := range []string{"GOOSE", "SV"} {
		t.Run(engine, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newFirstSendGate()
				defer g.open()
				rec := newLogRecorder()
				var h *hookServer
				if engine == "GOOSE" {
					h = newHookServer(t, "goose/testdata/interop-goose.cid", "InteropIED")
					h.srv.logger = slog.New(rec.text)
					if _, err := h.srv.EnableGOOSE(GOOSEOptions{Transport: firstGOOSETransport{Transport: goose.NewHub().NewPort(goose.MAC{}), g: g}}); err != nil {
						t.Fatal(err)
					}
					g.armed.Store(true)
					go h.srv.SetValue(h.ctx, sps1Key, mms.NewBoolean(true))
				} else {
					h = newHookServer(t, "sv/testdata/mu-9-2le.icd", "MUIED")
					h.srv.logger = slog.New(rec.text)
					g.armed.Store(true)
					if _, err := h.srv.EnableSV(SVOptions{Transport: firstSVTransport{Transport: sv.NewHub().NewPort(sv.MAC{}), g: g}}); err != nil {
						t.Fatal(err)
					}
				}
				<-g.entered
				start := time.Now()
				h.srv.Close()
				if d := time.Since(start); d > closeTaskBudget {
					t.Errorf("Close took %v, its bound is %v", d, closeTaskBudget)
				}
				synctest.Wait()
				wantAbandoned(t, h.srv.Stats(), "PublisherCallsAbandoned", 1)
				if n := rec.count("closed without waiting for its Transport"); n != 1 {
					t.Errorf("%d Warn records of the abandoned Transport call, want 1", n)
				}
				if n := libraryWaiters(); n != 0 {
					t.Errorf("%d goroutines of the library wait for the abandoned call", n)
				}
				g.open()
				synctest.Wait()
				wantAbandoned(t, h.srv.Stats(), "PublisherCallsAbandoned", 0)
			})
		})
	}
}

// An application ReportBuffer whose Append does not return: Close stops
// waiting for the report engine at its bound, counts the goroutine in
// ReportBufferCallsAbandoned and ReportBufferCallsAbandonedRunning until
// the Append returns, logs it once, and leaves no goroutine of the
// library waiting for it.
func TestServerClose_CountsAbandonedReportBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := newGatedBuffer()
		rec := newLogRecorder()
		srv, _, _ := stagedServer(t, buf, ServerOptions{Logger: slog.New(rec.text)})
		var once sync.Once
		openGate := buf.close()
		open := func() { once.Do(openGate) }
		defer open()
		srv.SetValue(context.Background(), specModKey, mms.NewInteger(1))
		<-buf.waiting
		start := time.Now()
		srv.Close()
		if d := time.Since(start); d > closeTaskBudget {
			t.Errorf("Close took %v, its bound is %v", d, closeTaskBudget)
		}
		synctest.Wait()
		_ = srv.FlushLogs(context.Background())
		wantAbandoned(t, srv.Stats(), "ReportBufferCallsAbandoned", 1)
		if n := rec.count("stopped waiting for goroutines held by a ReportBuffer"); n != 1 {
			t.Errorf("%d Warn records of the abandoned ReportBuffer, want 1", n)
		}
		if n := libraryWaiters(); n != 0 {
			t.Errorf("%d goroutines of the library wait for the abandoned Append", n)
		}
		open()
		synctest.Wait()
		wantAbandoned(t, srv.Stats(), "ReportBufferCallsAbandoned", 0)
	})
}

// A background task of a control that ignores its context: Close counts
// it in ControlTasksAbandoned and ControlTasksAbandonedRunning until it
// returns, once also when Shutdown stops waiting for it again.
func TestServerClose_CountsAbandonedControlTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		srv := controlServer(t, ControlHandler{
			OnExecute: func(context.Context, ControlRequest) error {
				close(entered)
				<-release
				return nil
			},
		})
		c := controlClient(t, srv)
		operateSBOw(t, c, 4)
		<-entered
		srv.Close()
		wantAbandoned(t, srv.Stats(), "ControlTasksAbandoned", 1)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		wantAbandoned(t, srv.Stats(), "ControlTasksAbandoned", 1)
		close(release)
		srv.bg.waitIdle()
		wantAbandoned(t, srv.Stats(), "ControlTasksAbandoned", 0)
	})
}

// A SettingGroupHandler callback that runs when Close stops the setting
// group engine: counted in SettingGroupCallbacksAbandoned and
// SettingGroupCallbacksAbandonedRunning until it returns.
func TestServerClose_CountsAbandonedSettingGroupCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tc := sgReservationCases[0]
		cb, entered, release := heldCallback()
		srv := sgFixtureServer(t, tc.handler(cb))
		tc.prepare(t, srv)
		done := make(chan error, 1)
		go func() { done <- tc.write(context.Background(), srv.sgEngine) }()
		<-entered
		srv.Close()
		wantAbandoned(t, srv.Stats(), "SettingGroupCallbacksAbandoned", 1)
		srv.Close() // counted once
		wantAbandoned(t, srv.Stats(), "SettingGroupCallbacksAbandoned", 1)
		close(release)
		if err := <-done; err != nil {
			t.Logf("the write returned %v after Close", err) // refused or not: the callback is what is counted
		}
		wantAbandoned(t, srv.Stats(), "SettingGroupCallbacksAbandoned", 0)
	})
}

// heldClock is a ServerOptions.Clock whose calls after the first wait for
// release.
type heldClock struct {
	mu      sync.Mutex
	calls   int
	entered chan struct{}
	release chan struct{}
}

func (c *heldClock) Now() time.Time {
	c.mu.Lock()
	c.calls++
	n := c.calls
	c.mu.Unlock()
	if n == 2 {
		close(c.entered)
		<-c.release
	}
	return time.Now()
}

func (c *heldClock) Quality() TimeQuality { return TimeQuality{TimeAccuracy: 10} }

// A call of ServerOptions.Clock in progress at Close: Close waits for it
// within its bound and then counts it in ClockCallsAbandoned and
// ClockCallsAbandonedRunning until it returns.
func TestServerClose_CountsAbandonedClockCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := &heldClock{entered: make(chan struct{}), release: make(chan struct{})}
		defer close(clk.release)
		srv, err := NewServer(specModel(), ServerOptions{Clock: clk})
		if err != nil {
			t.Fatal(err)
		}
		_ = srv.engineClock().Now() // the first reading
		time.Sleep(time.Second)
		_ = srv.engineClock().Now() // asks for a new one
		<-clk.entered
		start := time.Now()
		srv.Close()
		if d := time.Since(start); d != closeTaskBudget {
			t.Errorf("Close returned after %v, want its bound %v (it waits for the Clock)", d, closeTaskBudget)
		}
		wantAbandoned(t, srv.Stats(), "ClockCallsAbandoned", 1)
		clk.release <- struct{}{}
		synctest.Wait()
		wantAbandoned(t, srv.Stats(), "ClockCallsAbandoned", 0)
	})
}

// A goroutineGroup wait that counts marks the goroutines still running as
// abandoned, once: a later wait counts nothing more, a goroutine added
// after it is counted too, and each leaves the running count when it
// returns.
func TestGoroutineGroup_CountsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g goroutineGroup
		release := make(chan struct{})
		g.Go(func() { <-release })
		for _, want := range []int{1, 0} {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			n, err := g.wait(ctx, true)
			cancel()
			if n != want || err == nil {
				t.Errorf("wait = %d, %v; want %d and an error", n, err, want)
			}
		}
		g.Go(func() { <-release })
		if total, running := g.counts(); total != 2 || running != 2 {
			t.Errorf("counts = %d, %d; want 2, 2", total, running)
		}
		close(release)
		synctest.Wait()
		if total, running := g.counts(); total != 2 || running != 0 {
			t.Errorf("counts after return = %d, %d; want 2, 0", total, running)
		}
		if n, err := g.wait(context.Background(), true); n != 0 || err != nil {
			t.Errorf("wait of an empty group = %d, %v", n, err)
		}
	})
}

// A second stop counts a task an earlier stop counted as abandoned once.
func TestBackgroundTasks_StopCountsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b backgroundTasks
		release := make(chan struct{})
		b.start(func(context.Context) { <-release })
		for _, want := range []int{1, 0} {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			n, err := b.stopCounting(ctx)
			cancel()
			if n != want || err == nil {
				t.Errorf("stopCounting = %d, %v; want %d and an error", n, err, want)
			}
		}
		if got := b.abandoned.Load(); got != 1 {
			t.Errorf("abandoned = %d, want 1", got)
		}
		close(release)
		synctest.Wait()
		if got := b.abandonedRunning.Load(); got != 0 {
			t.Errorf("abandonedRunning = %d after the task returned", got)
		}
	})
}
