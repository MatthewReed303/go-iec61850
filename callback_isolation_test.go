// SPDX-License-Identifier: MIT

package iec61850

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-mms"
	"github.com/otfabric/go-mms/transport/iso"

	"github.com/otfabric/go-iec61850/scl"
)

// Callback isolation (otfabric/engineering standards/concurrency.md, rows
// C1 to C12) of the client's report callbacks, the client's logging, the
// Metrics guard and the rendering of panic values. TESTING.md lists the
// rows and the tests of every callback.

// sendStuckReports sends n InformationReports of RptID "stuck" on the
// first association of srv.
func sendStuckReports(t *testing.T, ctx context.Context, srv *Server, n int) {
	t.Helper()
	waitFor(t, func() bool { return len(srv.MMS().Connections()) == 1 })
	list := mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: ctlLD, ItemID: "LLN0$BR$stuck"}
	for i := range n {
		if err := srv.MMS().Connections()[0].SendInformationReport(ctx, &mms.InformationReportRequest{
			ListName: &list,
			Values: []*mms.Value{
				mms.NewVisibleString("stuck"),
				encodeOptFlds(0),
				mms.NewBitStringWithLength([]byte{0x80}, 1),
				mms.NewInteger(int64(i)),
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// C1, C8 (IEC-4): an OnOverflow that blocks holds only go-mms's report
// delivery goroutine: a request of the client completes while it is
// held, with a configured report queue and, since v1.31.0 (go-mms
// v1.18.0), with the default options. At v1.30.0 the default ran the
// callback on go-mms's reader, and the request waited for its context.
func TestReportQueue_BlockedOnOverflow(t *testing.T) {
	for _, tc := range []struct {
		name  string
		queue mms.ReportQueueOptions
	}{
		{"ReportQueue", mms.ReportQueueOptions{Length: 4}},
		{"default", mms.ReportQueueOptions{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := controlServer(t, ControlHandler{})
			ln, err := iso.Listen("127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			stop := serveISO(t, srv, ln)
			ctx := waitCtx(t)
			c, err := Dial(ctx, ln.Addr().String(), DialOptions{MMS: mms.DialOptions{ReportQueue: tc.queue}})
			if err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{}, 1)
			release := make(chan struct{})
			sub, err := c.SubscribeReport(ctx, "stuck", SubscribeReportOptions{
				QueueSize:      1,
				OverflowPolicy: OverflowCallback,
				OnOverflow: func(*ReportIndication) {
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
			sendStuckReports(t, ctx, srv, 2) // the second overflows
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("OnOverflow was not called")
			}

			rctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			_, err = c.ListLogicalDevices(rctx)
			cancel()
			if err != nil {
				t.Errorf("request while OnOverflow is held = %v, want nil", err)
			}
			close(release)
			_ = sub.Close()
			_ = c.Close(context.Background())
			stop()
		})
	}
}

// C10 (IEC-8): an OnOverflow that calls runtime.Goexit is counted in
// CallbacksRecovered and logged; with ReportQueue, go-mms restarts its
// delivery and the next overflow reaches the callback again.
func TestReportQueue_OnOverflowGoexitCounted(t *testing.T) {
	srv := controlServer(t, ControlHandler{})
	ln, err := iso.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop := serveISO(t, srv, ln)
	ctx := waitCtx(t)
	var logs lockedLog
	c, err := Dial(ctx, ln.Addr().String(), DialOptions{
		MMS:    mms.DialOptions{ReportQueue: mms.ReportQueueOptions{Length: 4}},
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	calls := make(chan struct{}, 4)
	sub, err := c.SubscribeReport(ctx, "stuck", SubscribeReportOptions{
		QueueSize:      1,
		OverflowPolicy: OverflowCallback,
		OnOverflow: func(*ReportIndication) {
			calls <- struct{}{}
			runtime.Goexit()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sendStuckReports(t, ctx, srv, 3) // the second and third overflow
	for range 2 {
		select {
		case <-calls:
		case <-ctx.Done():
			t.Fatal("OnOverflow was not called twice: delivery did not go on after a Goexit")
		}
	}
	waitFor(t, func() bool { return sub.Stats().CallbacksRecovered == 2 })
	if err := c.FlushLogs(ctx); err != nil { // the records are queued
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "OnOverflow callback called runtime.Goexit") {
		t.Errorf("Goexit not logged: %s", logs.String())
	}
	if _, err := c.ListLogicalDevices(ctx); err != nil {
		t.Errorf("association after the Goexits: %v", err)
	}
	_ = sub.Close()
	_ = c.Close(context.Background())
	stop()
}

// lockedLog is a log sink safe for concurrent writers.
type lockedLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// lockProbe is a slog.Handler that records the messages it was handed
// while a lock of the library was held (free reports false).
type lockProbe struct {
	free func() bool
	mu   sync.Mutex
	n    int
	held []string
}

func (p *lockProbe) Enabled(context.Context, slog.Level) bool { return true }

func (p *lockProbe) Handle(_ context.Context, r slog.Record) error {
	free := p.free()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.n++
	if !free {
		p.held = append(p.held, r.Message)
	}
	return nil
}

func (p *lockProbe) WithAttrs([]slog.Attr) slog.Handler { return p }
func (p *lockProbe) WithGroup(string) slog.Handler      { return p }

// check fails the test when no line was logged or one was logged under
// the lock.
func (p *lockProbe) check(t *testing.T) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.n == 0 {
		t.Fatal("nothing was logged")
	}
	if len(p.held) > 0 {
		t.Errorf("logged under the lock: %q", p.held)
	}
}

func mutexFree(m *sync.Mutex) func() bool {
	return func() bool {
		if m.TryLock() {
			m.Unlock()
			return true
		}
		return false
	}
}

// C1, C2 (IEC-5, client): the report subscription logs its drops and its
// segment anomalies after releasing its lock, so a slog.Handler that
// blocks or calls the subscription holds no lock of the client.
func TestReportLogging_NotUnderSubscriptionLock(t *testing.T) {
	t.Run("DropNewest", func(t *testing.T) {
		sub := localSubscription(t, "r", 1, OverflowDropNewest)
		p := &lockProbe{free: mutexFree(&sub.mu)}
		sub.deliver(&ReportIndication{RptID: "r", SeqNum: 1}, discardLogger())
		sub.deliver(&ReportIndication{RptID: "r", SeqNum: 2}, slog.New(p))
		p.check(t)
	})
	t.Run("DropOldest", func(t *testing.T) {
		sub := localSubscription(t, "r", 1, OverflowDropOldest)
		p := &lockProbe{free: mutexFree(&sub.mu)}
		sub.deliver(&ReportIndication{RptID: "r", SeqNum: 1}, discardLogger())
		sub.deliver(&ReportIndication{RptID: "r", SeqNum: 2}, slog.New(p))
		p.check(t)
	})
	t.Run("segments", func(t *testing.T) {
		sub := segmentSubscription(0, time.Minute)
		p := &lockProbe{free: mutexFree(&sub.mu)}
		sub.client.logger = slog.New(p)
		// A segment of a report whose first segment never came.
		if got := sub.handleSegment(segmentFor("A", 7, 1, true, 3)); got != nil {
			t.Fatalf("handleSegment = %+v", got)
		}
		p.check(t)
	})
}

// C1, C2 (IEC-5, client): the control model logs its reports after
// releasing the client's control lock.
func TestControlReportLogging_NotUnderCtlMu(t *testing.T) {
	t.Run("LastApplError", func(t *testing.T) {
		c := &Client{}
		p := &lockProbe{free: mutexFree(&c.ctlMu)}
		c.logger = slog.New(p)
		if !c.handleControlReport(laeReport(ctlLD+"/GGIO1$CO$SPCSO3$Oper", 1, AddCauseBlockedByProcess)) {
			t.Fatal("not a control report")
		}
		p.check(t)
	})
	t.Run("CommandTermination without a waiter", func(t *testing.T) {
		c := &Client{}
		p := &lockProbe{free: mutexFree(&c.ctlMu)}
		c.logger = slog.New(p)
		ind := &mms.InformationReportIndication{
			Variables: []mms.ObjectName{{Scope: mms.ObjectScopeDomain, Domain: ctlLD, ItemID: "GGIO1$CO$SPCSO3$Oper"}},
			Values:    []*mms.Value{mms.NewStructure([]*mms.Value{mms.NewBoolean(true)})},
		}
		if !c.handleControlReport(ind) {
			t.Fatal("not a control report")
		}
		p.check(t)
	})
}

// C1, C2 (IEC-5, server): RegisterControl logs after releasing the
// server's control lock.
func TestRegisterControl_LogsNotUnderControlMu(t *testing.T) {
	doc, err := scl.ParseFile("goose/testdata/interop-goose.cid")
	if err != nil {
		t.Fatal(err)
	}
	model, err := NewServerModelFromSCL(doc, "InteropIED", "")
	if err != nil {
		t.Fatal(err)
	}
	var srvp atomic.Pointer[Server] // read by the server's log goroutine
	p := &lockProbe{free: func() bool {
		srv := srvp.Load()
		if srv == nil { // NewServer's own lines
			return true
		}
		// The handler runs on the server's log goroutine (since
		// v1.32.0), where RegisterControl may hold controlMu for a
		// moment: a record logged under the lock would never see it free.
		deadline := time.Now().Add(time.Second)
		for !srv.controlMu.TryLock() {
			if time.Now().After(deadline) {
				return false
			}
			time.Sleep(time.Millisecond)
		}
		srv.controlMu.Unlock()
		return true
	}}
	srv, err := NewServer(model, ServerOptions{Logger: slog.New(p)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	if err := srv.FlushLogs(t.Context()); err != nil { // NewServer's own lines
		t.Fatal(err)
	}
	srvp.Store(srv)
	p.mu.Lock()
	p.n = 0 // NewServer's own lines
	p.mu.Unlock()
	if err := srv.RegisterControl(ctlLD, "GGIO1.SPCSO2", CtlModelSBONormal, ControlHandler{}); err != nil {
		t.Fatal(err)
	}
	if err := srv.FlushLogs(t.Context()); err != nil { // the records are queued
		t.Fatal(err)
	}
	p.check(t)
}

// dropMetrics is an mms.Metrics that also observes report drops.
type dropMetrics struct {
	mms.NopMetrics
	drops chan mms.ReportDroppedEvent
	panic bool
}

func (m *dropMetrics) ObserveReportDropped(ev mms.ReportDroppedEvent) {
	if m.panic {
		panic("drop observer")
	}
	m.drops <- ev
}

// C8 (IEC-11): the client's Metrics guard keeps go-mms's optional
// ReportDropObserver, so the drops of a full go-mms report queue reach
// the application's Metrics; a call that panics is recovered.
func TestGuardMetrics_KeepsReportDropObserver(t *testing.T) {
	m := &dropMetrics{drops: make(chan mms.ReportDroppedEvent, 1)}
	g := &callbackGuard{logger: discardLogger()}
	guarded := guardMetrics(m, g)
	obs, ok := guarded.(mms.ReportDropObserver)
	if !ok {
		t.Fatalf("guardMetrics(%T) = %T, not a ReportDropObserver", m, guarded)
	}
	if again := guardMetrics(guarded, g); again != guarded {
		t.Error("guardMetrics wrapped a guarded Metrics again")
	}
	obs.ObserveReportDropped(mms.ReportDroppedEvent{Dropped: 3})
	if ev := <-m.drops; ev.Dropped != 3 {
		t.Errorf("event = %+v", ev)
	}
	m.panic = true
	obs.ObserveReportDropped(mms.ReportDroppedEvent{})
	if g.count() != 1 {
		t.Errorf("recovered = %d, want 1", g.count())
	}
	if _, ok := guardMetrics(mms.NopMetrics{}, g).(mms.ReportDropObserver); !ok {
		t.Error("NopMetrics lost ReportDropObserver")
	}
	if _, ok := guardMetrics(plainMetrics{}, g).(mms.ReportDropObserver); ok {
		t.Error("a Metrics without ReportDropObserver gained it")
	}
	if guardMetrics(nil, g) != nil {
		t.Error("guardMetrics(nil) != nil")
	}
}

// plainMetrics implements only mms.Metrics.
type plainMetrics struct{}

func (plainMetrics) ObserveRequest(mms.RequestEvent)       {}
func (plainMetrics) ObserveConnection(mms.ConnectionEvent) {}

// panicValue records whether one of its methods was called.
type panicValue struct{ called *bool }

func (v panicValue) String() string { *v.called = true; return "app" }
func (v panicValue) Error() string  { *v.called = true; return "app" }

// C10: the value of a callback that panicked is logged and reported
// without calling its methods (they are application code).
func TestCallbackPanicValue_NotFormatted(t *testing.T) {
	called := false
	var logs lockedLog
	g := &callbackGuard{logger: slog.New(slog.NewTextHandler(&logs, nil))}
	err := g.recovered("ControlHandler", panicValue{called: &called})
	if called {
		t.Error("a method of the application's panic value was called")
	}
	if !strings.Contains(err.Error(), "panic value of type iec61850.panicValue") ||
		!strings.Contains(logs.String(), "panic value of type iec61850.panicValue") {
		t.Errorf("error %q, log %q: want the type of the value", err, logs.String())
	}
	if err := g.recovered("ControlHandler", "boom"); !strings.Contains(err.Error(), "boom") {
		t.Errorf("a string value is not rendered: %v", err)
	}

	// A SettingGroupHandler callback, with and without the server's guard.
	for _, guarded := range []bool{false, true} {
		called = false
		var sgLogs lockedLog
		lg := slog.New(slog.NewTextHandler(&sgLogs, nil))
		e := &SettingGroupEngine{logger: lg}
		if guarded {
			e.cb = &callbackGuard{logger: lg}
		}
		err := e.callSGHandler(context.Background(), "OnActiveSGChanged", func(context.Context, string, uint8) error {
			panic(panicValue{called: &called})
		}, "LD1", 1)
		if called {
			t.Errorf("guarded=%v: a method of the application's panic value was called", guarded)
		}
		if !errors.Is(err, errSGHandlerRecovered) || !strings.Contains(err.Error(), "panic value of type iec61850.panicValue") ||
			!strings.Contains(sgLogs.String(), "panic value of type iec61850.panicValue") {
			t.Errorf("guarded=%v: error %v, log %q: want the type of the value", guarded, err, sgLogs.String())
		}
	}
}

// C4 (IEC-10): Shutdown called from OnSelect, on the request's goroutine.
// With the request's context, or one derived from it, Shutdown does not
// wait for its own request: it ends the association of that request,
// which gets no response, and returns. With another context it waits for
// the requests in flight, that one included, until the context ends, and
// returns the context's error. The server stops serving either way.
func TestShutdown_FromRequestCallback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		derived bool
	}{{"request context", true}, {"other context", false}} {
		t.Run(tc.name, func(t *testing.T) {
			var srv *Server
			shut := make(chan error, 1)
			srv = controlServer(t, ControlHandler{OnSelect: func(ctx context.Context, _ ControlRequest) error {
				base := context.Background()
				if tc.derived {
					base = context.WithoutCancel(ctx)
				}
				sctx, cancel := context.WithTimeout(base, 200*time.Millisecond)
				defer cancel()
				shut <- srv.Shutdown(sctx)
				return nil
			}})
			c := controlClient(t, srv)
			ctx := waitCtx(t)
			ref := mustParseRef(t, ctlSBOw)
			selErr := c.SelectWithValue(ctx, ref, OperateParams{CtlVal: BoolCtlVal(true), CtlNum: 1})
			select {
			case err := <-shut:
				switch {
				case tc.derived && err != nil:
					t.Errorf("Shutdown from OnSelect with the request's context = %v, want nil", err)
				case !tc.derived && !errors.Is(err, context.DeadlineExceeded):
					t.Errorf("Shutdown from OnSelect with another context = %v, want DeadlineExceeded (it waits for its own request)", err)
				}
			case <-ctx.Done():
				t.Fatal("Shutdown from OnSelect did not return")
			}
			if tc.derived && selErr == nil {
				t.Error("the Select whose callback shut the server down was answered")
			}
		})
	}
}

// C4 (IEC-10): a SettingGroupHandler callback of a client's write calls
// Shutdown with a context derived from the request's: Shutdown does not
// wait for that request, the write is not answered, and Shutdown returns.
func TestShutdown_FromSettingGroupCallback(t *testing.T) {
	var srv *Server
	shut := make(chan error, 1)
	srv = sgFixtureServer(t, SettingGroupHandler{OnActiveSGChanged: func(ctx context.Context, _ string, _ uint8) error {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 200*time.Millisecond)
		defer cancel()
		shut <- srv.Shutdown(sctx)
		return nil
	}})
	c := controlClient(t, srv)
	ctx := waitCtx(t)
	selErr := c.SelectActiveSG(ctx, sgFixtureLD, 2)
	select {
	case err := <-shut:
		if err != nil {
			t.Errorf("Shutdown from OnActiveSGChanged with the request's context = %v, want nil", err)
		}
	case <-ctx.Done():
		t.Fatal("Shutdown from OnActiveSGChanged did not return")
	}
	if selErr == nil {
		t.Error("the ActSG write whose callback shut the server down was answered")
	}
}
