// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-mms"
)

// Application code that the report engine reaches (a ReportBuffer, the
// Logger's handler, the Clock) and that does not return holds up the
// call it runs on, and nothing else: SetValue of other keys, the writes
// of other associations and Close go on (policy 1.8, CONC-R01, CONC-R02).

// responsiveWait bounds a call that must not wait for the blocked
// application code.
const responsiveWait = 2 * time.Second

// blockingBuffer is an application ReportBuffer whose Append, once
// armed, waits for release (a slow disk or remote store).
type blockingBuffer struct {
	*MemoryReportBuffer
	armed   atomic.Bool
	once    sync.Once
	entered chan struct{} // closed when an armed Append starts to wait
	release chan struct{}
}

func newBlockingBuffer() *blockingBuffer {
	return &blockingBuffer{
		MemoryReportBuffer: NewMemoryReportBuffer(0, 0),
		entered:            make(chan struct{}),
		release:            make(chan struct{}),
	}
}

func (b *blockingBuffer) Append(e ReportEntry) []ReportEntry {
	if b.armed.Load() {
		b.once.Do(func() { close(b.entered) })
		<-b.release
	}
	return b.MemoryReportBuffer.Append(e)
}

// blockingHandler is a slog handler that waits for release in the first
// record with message match (a log sink that stalls).
type blockingHandler struct {
	match   string
	once    *sync.Once
	entered chan struct{}
	release chan struct{}
}

func newBlockingHandler(match string) *blockingHandler {
	return &blockingHandler{match: match, once: new(sync.Once), entered: make(chan struct{}), release: make(chan struct{})}
}

func (h *blockingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *blockingHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.match {
		first := false
		h.once.Do(func() { first = true; close(h.entered) })
		if first {
			<-h.release
		}
	}
	return nil
}

func (h *blockingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *blockingHandler) WithGroup(string) slog.Handler      { return h }

// blockingClock is a Clock whose first Now after arming waits for
// release.
type blockingClock struct {
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (c *blockingClock) Now() time.Time {
	if c.armed.CompareAndSwap(true, false) {
		close(c.entered)
		<-c.release
	}
	return time.Now()
}

func (c *blockingClock) Quality() TimeQuality { return TimeQuality{} }

// isolationCalls runs calls on goroutines of their own and waits for
// each within its bound. A call past its bound is an error; it keeps
// running and is waited for by finish, after the blocked application
// code has been released.
type isolationCalls struct {
	t    *testing.T
	done []chan struct{}
}

func (c *isolationCalls) run(what string, bound time.Duration, f func()) {
	c.t.Helper()
	done := make(chan struct{})
	c.done = append(c.done, done)
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(bound):
		c.t.Errorf("%s did not return within %v while application code was blocked", what, bound)
	}
}

// start runs f without waiting for it.
func (c *isolationCalls) start(f func()) {
	done := make(chan struct{})
	c.done = append(c.done, done)
	go func() {
		defer close(done)
		f()
	}()
}

// finish waits for every call once release has unblocked the
// application code.
func (c *isolationCalls) finish(release chan struct{}) {
	c.t.Helper()
	close(release)
	for _, done := range c.done {
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			c.t.Fatal("a call did not return after the application code was released")
		}
	}
}

// awaitEntered waits until the application code has started to wait.
func awaitEntered(t *testing.T, entered chan struct{}, what string) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s was not reached", what)
	}
}

// checkServerResponsive checks, while application code reached by the
// report engine is blocked, that SetValue of a key, a value write of
// another association and Close return within their bounds.
func checkServerResponsive(calls *isolationCalls, srv *Server, other *Client) {
	t := calls.t
	t.Helper()
	ctx := context.Background()
	calls.run("SetValue of another key", responsiveWait, func() {
		srv.SetValue(ctx, specBehKey, mms.NewInteger(7))
	})
	calls.run("a value write of another association", responsiveWait, func() {
		if err := rawWrite(other, "LLN0$ST$Beh$stVal", mms.NewInteger(8)); err != nil {
			t.Errorf("write of another association: %v", err)
		}
	})
	calls.run("Close", closeTaskBudget+responsiveWait, srv.Close)
}

// isolationServer serves specModel with opts; client writes of ST values
// are allowed, so that an association can change a value.
func isolationServer(t *testing.T, opts ServerOptions) *Server {
	t.Helper()
	opts.AllowReadOnlyFCWrites = true
	srv, err := NewServer(specModel(), opts)
	if err != nil {
		t.Fatal(err)
	}
	srv.EnableReports()
	t.Cleanup(srv.Close)
	return srv
}

// A ReportBuffer whose Append does not return holds up neither SetValue
// of another key, nor another association's write, nor Close beyond its
// bound.
func TestReportBuffer_BlockingAppendLeavesServerResponsive(t *testing.T) {
	buf := newBlockingBuffer()
	srv := isolationServer(t, ServerOptions{NewReportBuffer: func(_, rcb string) ReportBuffer {
		if rcb == specBRCB {
			return buf
		}
		return nil
	}})
	other := dialLoopback(t, context.Background(), srv)

	calls := &isolationCalls{t: t}
	buf.armed.Store(true)
	// The BRCB buffers while disabled: this change reaches its Append.
	calls.start(func() { srv.SetValue(context.Background(), specModKey, mms.NewInteger(1)) })
	awaitEntered(t, buf.entered, "ReportBuffer.Append")

	checkServerResponsive(calls, srv, other)
	calls.finish(buf.release)
}

// A Logger whose handler does not return holds up only the call that
// logs: the records of the report engine are not written while it holds
// its locks.
func TestReportEngine_BlockingLogHandlerLeavesServerResponsive(t *testing.T) {
	for _, tc := range []struct {
		name, msg string
		buffer    func(ldName, rcbItemID string) ReportBuffer
		trigger   func(t *testing.T, srv *Server, owner *Client)
	}{
		{
			name: "enable",
			msg:  "iec61850: RCB enabled",
			trigger: func(t *testing.T, _ *Server, owner *Client) {
				if err := rawWrite(owner, specBRCB+"$RptEna", mms.NewBoolean(true)); err != nil {
					t.Errorf("enable: %v", err)
				}
			},
		},
		{
			name: "association loss",
			msg:  "iec61850: RCB released after association loss",
			trigger: func(t *testing.T, _ *Server, owner *Client) {
				if err := rawWrite(owner, specBRCB+"$RptEna", mms.NewBoolean(true)); err != nil {
					t.Errorf("enable: %v", err)
				}
				dropAssociation(owner)
			},
		},
		{
			name:   "discard",
			msg:    "iec61850: report buffer full, oldest entry discarded",
			buffer: func(string, string) ReportBuffer { return NewMemoryReportBuffer(1, 0) },
			trigger: func(_ *testing.T, srv *Server, _ *Client) {
				srv.SetValue(context.Background(), specModKey, mms.NewInteger(1))
				srv.SetValue(context.Background(), specModKey, mms.NewInteger(2))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newBlockingHandler(tc.msg)
			srv := isolationServer(t, ServerOptions{Logger: slog.New(h), NewReportBuffer: tc.buffer})
			owner := dialLoopback(t, context.Background(), srv)
			other := dialLoopback(t, context.Background(), srv)

			calls := &isolationCalls{t: t}
			calls.start(func() { tc.trigger(t, srv, owner) })
			awaitEntered(t, h.entered, "the log record "+tc.msg)

			checkServerResponsive(calls, srv, other)
			calls.finish(h.release)
		})
	}
}

// A Clock whose Now does not return holds no report work: the server's
// sampler reads it (since v1.32.0; before, it held up the GI write that
// stamped an entry). The GI write returns while Now is held.
func TestReportEngine_BlockingClockOnGILeavesServerResponsive(t *testing.T) {
	clk := &blockingClock{entered: make(chan struct{}), release: make(chan struct{})}
	srv := isolationServer(t, ServerOptions{Clock: clk})
	owner := dialLoopback(t, context.Background(), srv)
	other := dialLoopback(t, context.Background(), srv)
	if err := rawWrite(owner, specBRCB+"$RptEna", mms.NewBoolean(true)); err != nil {
		t.Fatalf("enable: %v", err)
	}

	calls := &isolationCalls{t: t}
	clk.armed.Store(true)
	// The last reading ages past its refresh: the GI entry's stamp asks
	// the sampler for a new one.
	time.Sleep(200 * time.Millisecond)
	wrote := make(chan struct{})
	calls.start(func() {
		defer close(wrote)
		_ = rawWrite(owner, specBRCB+"$GI", mms.NewBoolean(true))
	})
	awaitEntered(t, clk.entered, "Clock.Now")
	select {
	case <-wrote:
	case <-time.After(5 * time.Second):
		t.Error("the GI write waits for the Clock")
	}

	checkServerResponsive(calls, srv, other)
	calls.finish(clk.release)
}
