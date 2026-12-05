// SPDX-License-Identifier: MIT

package iec61850

import (
	"bytes"
	"context"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-mms"
	"github.com/otfabric/go-mms/transport/iso"

	"github.com/otfabric/go-iec61850/goose"
	"github.com/otfabric/go-iec61850/l2"
	"github.com/otfabric/go-iec61850/scl"
	"github.com/otfabric/go-iec61850/sv"
)

// A ControlHandler callback that calls runtime.Goexit ends the
// association (go-mms closes it); the control is released, the call is
// counted, and a fresh association can command it.
func TestGoexit_ControlHandlerCallbacks(t *testing.T) {
	type step func(ctx context.Context, c *Client) error
	sbow := func(ctx context.Context, c *Client) error {
		return c.SelectWithValue(ctx, mustParseRef(t, ctlSBOw), boolParams(1))
	}
	check := boolParams(1)
	check.Check = CheckInterlockCheck
	synchro := boolParams(1)
	synchro.Check = CheckSynchroCheck
	for _, tc := range []struct {
		name  string
		set   func(h *ControlHandler, f func(context.Context, ControlRequest) error)
		ref   string
		pre   step
		run   step
		retry step
	}{
		{"OnSelect", func(h *ControlHandler, f func(context.Context, ControlRequest) error) { h.OnSelect = f }, ctlSBOw, nil, sbow, sbow},
		{"OnOperate", func(h *ControlHandler, f func(context.Context, ControlRequest) error) { h.OnOperate = f }, ctlDPC, nil,
			func(ctx context.Context, c *Client) error {
				return c.Operate(ctx, mustParseRef(t, ctlDPC), boolParams(1))
			},
			func(ctx context.Context, c *Client) error {
				return c.Operate(ctx, mustParseRef(t, ctlDPC), boolParams(2))
			}},
		{"CheckInterlock", func(h *ControlHandler, f func(context.Context, ControlRequest) error) { h.CheckInterlock = f }, ctlDPC, nil,
			func(ctx context.Context, c *Client) error { return c.Operate(ctx, mustParseRef(t, ctlDPC), check) },
			func(ctx context.Context, c *Client) error { return c.Operate(ctx, mustParseRef(t, ctlDPC), check) }},
		{"CheckSynchro", func(h *ControlHandler, f func(context.Context, ControlRequest) error) { h.CheckSynchro = f }, ctlDPC, nil,
			func(ctx context.Context, c *Client) error { return c.Operate(ctx, mustParseRef(t, ctlDPC), synchro) },
			func(ctx context.Context, c *Client) error { return c.Operate(ctx, mustParseRef(t, ctlDPC), synchro) }},
		{"OnCancel", func(h *ControlHandler, f func(context.Context, ControlRequest) error) { h.OnCancel = f }, ctlSBOw, sbow,
			func(ctx context.Context, c *Client) error {
				return c.Cancel(ctx, mustParseRef(t, ctlSBOw), cancelParams(1))
			},
			sbow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var exit atomic.Bool
			var h ControlHandler
			tc.set(&h, func(context.Context, ControlRequest) error {
				if exit.Load() {
					runtime.Goexit()
				}
				return nil
			})
			srv := secControlServer(t, ServerOptions{}, h)
			ctx := waitCtx(t)
			a, _ := secPair(t, srv)
			if tc.pre != nil {
				if err := tc.pre(ctx, a); err != nil {
					t.Fatal(err)
				}
			}
			exit.Store(true)
			if err := tc.run(ctx, a); err == nil {
				t.Fatal("the service whose callback called Goexit succeeded")
			}
			exit.Store(false)
			waitFor(t, func() bool { return ctlState(srv, tc.ref) == ctlUnselected })
			if srv.Stats().CallbacksRecovered == 0 {
				t.Error("the Goexit was not counted")
			}
			b, _ := secPair(t, srv)
			if err := tc.retry(ctx, b); err != nil {
				t.Errorf("fresh association after the Goexit: %v", err)
			}
		})
	}
}

// OnExecute and a time activated OnOperate run in the background: one
// that calls runtime.Goexit ends the execution with a negative
// CommandTermination, and the control is free.
func TestGoexit_BackgroundControlCallbacks(t *testing.T) {
	var exitExec, exitOper atomic.Bool
	goexitIf := func(b *atomic.Bool) func(context.Context, ControlRequest) error {
		return func(context.Context, ControlRequest) error {
			if b.Load() {
				runtime.Goexit()
			}
			return nil
		}
	}
	srv := secControlServer(t, ServerOptions{}, ControlHandler{OnExecute: goexitIf(&exitExec), OnOperate: goexitIf(&exitOper)})
	c, _ := secPair(t, srv)
	ctx := waitCtx(t)
	exitExec.Store(true)
	term, err := c.OperateWait(ctx, mustParseRef(t, ctlDirect), boolParams(1))
	if err == nil && term.Positive() {
		t.Fatal("OnExecute Goexit: positive termination")
	}
	waitFor(t, func() bool { return ctlState(srv, ctlDirect) == ctlUnselected })
	exitExec.Store(false)

	exitOper.Store(true)
	p := boolParams(2)
	p.OperTm = time.Now().Add(150 * time.Millisecond)
	term, err = c.OperateWait(ctx, mustParseRef(t, ctlTm), p)
	if err == nil && term.Positive() {
		t.Fatal("time activated OnOperate Goexit: positive termination")
	}
	waitFor(t, func() bool { return ctlState(srv, ctlTm) == ctlUnselected })
	exitOper.Store(false)
	if term, err := c.OperateWait(ctx, mustParseRef(t, ctlDirect), boolParams(3)); err != nil || !term.Positive() {
		t.Errorf("operate after the Goexit = %+v, %v", term, err)
	}
	if n := srv.Stats().CallbacksRecovered; n != 2 {
		t.Errorf("CallbacksRecovered = %d, want 2", n)
	}
}

// After a callback on the association's goroutine called
// runtime.Goexit, Serve's end still runs: OnDisconnect is called and
// ListenAndServe and Shutdown return.
func TestGoexit_ServeEndRuns(t *testing.T) {
	var disconnects atomic.Int32
	model, err := NewServerModelFromSCL(specControlSCL(t, specCF{}), "InteropIED", "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(model, ServerOptions{OnDisconnect: func(ConnectionEvent) { disconnects.Add(1) }})
	if err != nil {
		t.Fatal(err)
	}
	mustRegister(t, srv, "GGIO1.DPCSO1", CtlModelDirectNormal, ControlHandler{OnOperate: func(context.Context, ControlRequest) error {
		runtime.Goexit()
		return nil
	}})
	ln, err := iso.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop := serveISO(t, srv, ln)
	ctx := waitCtx(t)
	c, err := Dial(ctx, ln.Addr().String(), DialOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(context.Background()) }()
	if err := c.Operate(ctx, mustParseRef(t, ctlDPC), boolParams(1)); err == nil {
		t.Fatal("Operate succeeded")
	}
	waitFor(t, func() bool { return disconnects.Load() == 1 })
	stop()
}

// An OnConnect that calls runtime.Goexit ends that call only (since
// v1.32.0; before, the transport was closed): it is counted, the
// association is served and its OnDisconnect is called.
func TestGoexit_OnConnectEndsOnlyItsCall(t *testing.T) {
	var disconnects atomic.Int32
	srv := demoServer(t, ServerOptions{
		OnConnect:    func(ConnectionEvent) { runtime.Goexit() },
		OnDisconnect: func(ConnectionEvent) { disconnects.Add(1) },
	})
	clientT, serverT := loopbackPair(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(context.Background(), serverT)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mc, err := mms.NewClient(ctx, clientT, mms.DialOptions{})
	if err != nil {
		t.Fatalf("association after OnConnect called runtime.Goexit: %v", err)
	}
	_ = mc.Abort(ctx)
	<-done
	if err := srv.FlushObservations(ctx); err != nil {
		t.Fatal(err)
	}
	if disconnects.Load() != 1 {
		t.Errorf("OnDisconnect calls = %d, want 1", disconnects.Load())
	}
	if srv.Stats().CallbacksRecovered == 0 {
		t.Error("the runtime.Goexit of OnConnect is not counted")
	}
}

// trapBuffer is a MemoryReportBuffer whose Append and After panic or call
// runtime.Goexit once when armed.
type trapBuffer struct {
	*MemoryReportBuffer
	append, get atomic.Int32 // 1 Goexit, 2 panic
	appends     atomic.Int32
}

func trip(mode *atomic.Int32) {
	switch mode.Swap(0) {
	case 1:
		runtime.Goexit()
	case 2:
		panic("trapBuffer")
	}
}

func (b *trapBuffer) Append(e ReportEntry) []ReportEntry {
	b.appends.Add(1)
	trip(&b.append)
	return b.MemoryReportBuffer.Append(e)
}

func (b *trapBuffer) Get(id uint64) (ReportEntry, bool) {
	trip(&b.get)
	return b.MemoryReportBuffer.Get(id)
}

// A ReportBuffer that panics is answered as an empty buffer and counted;
// one that calls runtime.Goexit ends the goroutine that applies the
// stage, and a new one takes over. SetValue and Close return, and the
// RCB's sender delivers on.
func TestReportBuffer_PanicAndGoexit(t *testing.T) {
	buf := &trapBuffer{MemoryReportBuffer: NewMemoryReportBuffer(100, 0)}
	srv, err := NewServer(specModel(), ServerOptions{NewReportBuffer: func(string, string) ReportBuffer { return buf }})
	if err != nil {
		t.Fatal(err)
	}
	srv.EnableReports()
	c, _ := secPair(t, srv)
	sub := subscribeRCB(t, c, "rpt_brcb01", "LLN0$BR$brcb01", true)
	set := func(v int64) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			srv.SetValue(context.Background(), specModKey, mms.NewInteger(v))
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatalf("SetValue(%d) blocked", v)
		}
	}
	tripped := func() bool { return buf.append.Load() == 0 }
	buf.append.Store(2)
	set(2)
	waitFor(t, tripped)
	buf.append.Store(1)
	set(3)
	waitFor(t, tripped)
	set(4)
	set(5)
	deadline := time.After(5 * time.Second)
	for got := false; !got; {
		select {
		case r := <-sub.Reports():
			for _, v := range r.Values {
				if i, err := v.Int64(); err == nil && i == 5 {
					got = true
				}
			}
		case <-deadline:
			t.Fatal("no report after the sender's Goexit")
		}
	}
	if n := srv.Stats().CallbacksRecovered; n < 2 {
		t.Errorf("CallbacksRecovered = %d, want at least 2", n)
	}
	closed := make(chan struct{})
	go func() { srv.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close blocked")
	}
}

// The integrity loop whose buffer calls runtime.Goexit is restarted.
func TestReportEngine_IntegrityGoexit(t *testing.T) {
	buf := &trapBuffer{MemoryReportBuffer: NewMemoryReportBuffer(100, 0)}
	srv, err := NewServer(specModel(), ServerOptions{NewReportBuffer: func(string, string) ReportBuffer { return buf }})
	if err != nil {
		t.Fatal(err)
	}
	re := srv.EnableReports()
	rt := re.rcbs["LD1/LLN0$BR$brcb01"]
	buf.append.Store(1)
	rt.locked(func(rt *rcbRuntime) {
		rt.intgPd = 5
		rt.trgOps |= TrgOpIntegrity
		re.restartIntegrityLocked(rt)
	})
	waitFor(t, func() bool { return buf.appends.Load() >= 3 })
	if srv.Stats().CallbacksRecovered == 0 {
		t.Error("Goexit not counted")
	}
	srv.Close()
}

// goexitClock calls runtime.Goexit once in Now.
type goexitClock struct{ calls atomic.Int32 }

func (c *goexitClock) Now() time.Time {
	if c.calls.Add(1) == 1 {
		runtime.Goexit()
	}
	return time.Now()
}

func (c *goexitClock) Quality() TimeQuality { return TimeQuality{} }

// The journal integrity loop whose Clock calls runtime.Goexit is
// restarted, and stops with the engine.
func TestJournalIntegrity_Goexit(t *testing.T) {
	clk := &goexitClock{}
	e := &JournalEngine{stopCh: make(chan struct{}), logger: discardLogger(), clock: clk}
	rt := &lcbRuntime{item: "LLN0$LG$log"}
	e.wg.Add(1)
	go e.integrityLoop(rt, time.Millisecond, make(chan struct{}))
	waitFor(t, func() bool { return clk.calls.Load() >= 3 })
	close(e.stopCh)
	e.wg.Wait()
}

type panicClock struct{}

func (panicClock) Now() time.Time       { panic("Now") }
func (panicClock) Quality() TimeQuality { panic("Quality") }

func TestGuardClock(t *testing.T) {
	g := &callbackGuard{logger: discardLogger()}
	if guardClock(nil, g) != nil {
		t.Error("nil clock guarded")
	}
	if _, ok := guardClock(SystemClock{}, g).(SystemClock); !ok {
		t.Error("SystemClock guarded")
	}
	c := guardClock(panicClock{}, g)
	if c.Now().IsZero() || c.Quality() != (SystemClock{}).Quality() || g.count() != 2 {
		t.Errorf("guarded panicking clock: count %d", g.count())
	}
	srv := &Server{clock: panicClock{}, cb: g}
	if srv.engineClock().Now().IsZero() {
		t.Error("engine clock")
	}
}

// panicBuffer panics in every method.
type panicBuffer struct{}

func (panicBuffer) Append(ReportEntry) []ReportEntry { panic("Append") }
func (panicBuffer) After(uint64) (ReportEntry, bool) { panic("After") }
func (panicBuffer) Get(uint64) (ReportEntry, bool)   { panic("Get") }
func (panicBuffer) Oldest() (ReportEntry, bool)      { panic("Oldest") }
func (panicBuffer) Newest() (ReportEntry, bool)      { panic("Newest") }
func (panicBuffer) Remove(uint64)                    { panic("Remove") }
func (panicBuffer) Purge()                           { panic("Purge") }
func (panicBuffer) Len() int                         { panic("Len") }

func TestGuardedReportBuffer(t *testing.T) {
	g := &callbackGuard{logger: discardLogger()}
	b := g.reportBuffer("LD", "rcb", func(string, string) ReportBuffer { return panicBuffer{} })
	if d := b.Append(ReportEntry{}); d != nil {
		t.Error("Append")
	}
	for _, f := range []func() (ReportEntry, bool){func() (ReportEntry, bool) { return b.After(0) },
		func() (ReportEntry, bool) { return b.Get(0) }, b.Oldest, b.Newest} {
		if _, ok := f(); ok {
			t.Error("found an entry")
		}
	}
	b.Remove(1)
	b.Purge()
	if b.Len() != 0 || g.count() != 8 {
		t.Errorf("Len, count %d", g.count())
	}
	if g.reportBuffer("LD", "rcb", func(string, string) ReportBuffer { panic("new") }) != nil || g.count() != 9 {
		t.Error("panicking NewReportBuffer")
	}
	if g.reportBuffer("LD", "rcb", func(string, string) ReportBuffer { return nil }) != nil {
		t.Error("nil NewReportBuffer result")
	}
	m := NewMemoryReportBuffer(1, 0)
	if g.reportBuffer("LD", "rcb", func(string, string) ReportBuffer { return m }) != m {
		t.Error("MemoryReportBuffer wrapped")
	}
	(*callbackGuard)(nil).exited("x")
}

// DialOptions.ISO reaches the transport: a listener-only option fails
// the dial.
func TestDialOptions_ISO(t *testing.T) {
	_, err := Dial(waitCtx(t), "127.0.0.1:1", DialOptions{ISO: []iso.Option{
		iso.WithConnectionAuthorizer(func(context.Context, iso.ConnectionRequest) error { return nil }),
	}})
	if err == nil {
		t.Fatal("dial with a listener option succeeded")
	}
	ln, err := iso.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := demoServer(t, ServerOptions{})
	stop := serveISO(t, srv, ln)
	defer stop()
	c, err := Dial(waitCtx(t), ln.Addr().String(), DialOptions{ISO: []iso.Option{iso.WithHandshakeTimeout(time.Second)}})
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close(context.Background())
}

// goexitSend is a layer-2 transport whose Send calls runtime.Goexit once
// when armed.
type goexitSend struct {
	l2.Transport
	armed atomic.Bool
}

func (t *goexitSend) Send(frame []byte) error {
	if t.armed.Swap(false) {
		runtime.Goexit()
	}
	return t.Transport.Send(frame)
}

// A GOOSE publisher whose transport calls runtime.Goexit counts the frame
// as a send error and goes on (its frames are sent by a goroutine of the
// publisher since v1.32.0); an SV publisher's stops, is closed and is
// counted. The servers close.
func TestGoexit_Publishers(t *testing.T) {
	gsrv := gooseServerFromCID(t)
	gt := &goexitSend{Transport: goose.NewHub().NewPort(goose.MAC{})}
	gt.armed.Store(true)
	ge, err := gsrv.EnableGOOSE(GOOSEOptions{Transport: gt})
	if err != nil {
		t.Fatal(err)
	}
	sendErrors := func() (n uint64) {
		for _, ref := range ge.ControlBlocks() {
			if p, _ := ge.Publisher(ref); p != nil {
				st := p.State()
				n += st.SendErrors
			}
		}
		return n
	}
	waitFor(t, func() bool { return sendErrors() == 1 })
	gsrv.Close()

	raw, err := os.ReadFile("sv/testdata/mu-9-2le.icd")
	if err != nil {
		t.Fatal(err)
	}
	doc, err := scl.Parse(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	model, err := NewServerModelFromSCL(doc, "MUIED", "")
	if err != nil {
		t.Fatal(err)
	}
	ssrv, err := NewServer(model, ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	st := &goexitSend{Transport: sv.NewHub().NewPort(sv.MAC{})}
	st.armed.Store(true)
	if _, err := ssrv.EnableSV(SVOptions{Transport: st}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return ssrv.Stats().CallbacksRecovered == 1 })
	ssrv.Close()
}

// A report engine loop that ends after the engine stopped is not
// started again.
func TestReportEngine_RestartAfterStop(t *testing.T) {
	srv, err := NewServer(specModel(), ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	re := srv.EnableReports()
	rt := re.rcbs["LD1/LLN0$BR$brcb01"]
	srv.Close()
	re.restart("test", rt, func() { t.Error("restarted after the engine stopped") })
	if srv.Stats().CallbacksRecovered != 1 {
		t.Error("not counted")
	}
}

// The control facts of refusals the server decides before a handler: a
// write of SBO, a malformed Oper, and a time activated operate that
// OnOperate refuses at operTm (a negative CommandTermination).
func TestSecurityEvents_ControlRefusals(t *testing.T) {
	rec := &secRecorder{}
	srv := secControlServer(t, ServerOptions{SecurityEvents: rec.event}, ControlHandler{
		OnOperate: func(_ context.Context, r ControlRequest) error {
			if !r.OperTm.IsZero() {
				return &ControlError{AddCause: AddCauseBlockedByProcess}
			}
			return nil
		},
	})
	c, _ := secPair(t, srv)
	ctx := waitCtx(t)
	// go-mms refuses both before the server's write: the server's own
	// answer is reached directly.
	if err := srv.handleControlWrite(ctx, ctlLD, "GGIO1", []string{"SPCSO2", "SBO"}, "SBO", mms.NewVisibleString("x")); err == nil {
		t.Error("write of SBO succeeded")
	}
	if err := srv.handleControlWrite(ctx, ctlLD, "GGIO1", []string{"SPCSO1", "Oper"}, "Oper", mms.NewInteger(1)); err == nil {
		t.Error("malformed Oper succeeded")
	}
	flushObs(t, srv) // reported on the server's lane: no association
	p := boolParams(1)
	p.OperTm = time.Now().Add(100 * time.Millisecond)
	if term, err := c.OperateWait(ctx, mustParseRef(t, ctlTm), p); err == nil && term.Positive() {
		t.Fatal("refused time activated operate: positive termination")
	}
	flushObs(t, srv)
	ctl := rec.eventsOf(SecurityControl)
	if len(ctl) < 3 || ctl[0].Service != ACSISelect || ctl[0].Err == nil || ctl[1].Service != ACSIOperate || ctl[1].Err == nil {
		t.Errorf("control events = %+v", ctl)
	}
	waitFor(t, func() bool { return len(rec.eventsOf(SecurityCommandTermination)) == 1 })
	if e := rec.eventsOf(SecurityCommandTermination)[0]; e.Service != ACSITimeActivatedOperate || e.Err == nil || e.AddCause != AddCauseBlockedByProcess || !e.HasInvokeID {
		t.Errorf("termination event = %+v", e)
	}
}

// A CommandTermination that cannot be written, since the association
// ended meanwhile, is reported with its WriteErr.
func TestSecurityEvents_TerminationWriteFailed(t *testing.T) {
	rec := &secRecorder{}
	srv := secControlServer(t, ServerOptions{SecurityEvents: rec.event}, ControlHandler{
		OnExecute: func(ctx context.Context, _ ControlRequest) error {
			if sc := mms.ServerConnFromContext(ctx); sc != nil {
				_ = sc.Abort(ctx)
			}
			return nil
		},
	})
	c, _ := secPair(t, srv)
	if err := c.Operate(waitCtx(t), mustParseRef(t, ctlDirect), boolParams(1)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return len(rec.eventsOf(SecurityCommandTermination)) == 1 })
	if e := rec.eventsOf(SecurityCommandTermination)[0]; e.WriteErr == nil {
		t.Errorf("termination event = %+v, want a WriteErr", e)
	}
}

// An integrity loop of a configuration that was replaced ends at its
// next tick.
func TestReportEngine_IntegrityLoopReplaced(t *testing.T) {
	srv, err := NewServer(specModel(), ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	re := srv.EnableReports()
	rt := re.rcbs["LD1/LLN0$BR$brcb01"]
	done := make(chan struct{})
	re.wg.Add(1)
	go func() {
		defer close(done)
		re.integrityLoop(rt, time.Millisecond, make(chan struct{}))
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the loop of a replaced configuration went on")
	}
	srv.Close()
}

// An immediate operate whose control a Cancel ended during the
// operative tests is refused with abortion-by-cancel and leaves the
// control as the Cancel left it.
func TestOperate_EndedDuringTests(t *testing.T) {
	var srv *Server
	check := boolParams(1)
	check.Check = CheckInterlockCheck
	srv = secControlServer(t, ServerOptions{}, ControlHandler{
		CheckInterlock: func(context.Context, ControlRequest) error {
			srv.controlMu.RLock()
			reg := srv.controls[ctlDPC]
			srv.controlMu.RUnlock()
			reg.mu.Lock()
			reg.state = ctlUnselected // as a Cancel ends it
			reg.mu.Unlock()
			return nil
		},
	})
	c, _ := secPair(t, srv)
	refusal(t, "Operate", c.Operate(waitCtx(t), mustParseRef(t, ctlDPC), check), AddCauseAbortionByCancel, mms.DataAccessErrorObjectAccessDenied)
	if st := ctlState(srv, ctlDPC); st != ctlUnselected {
		t.Errorf("state = %v", st)
	}
}
