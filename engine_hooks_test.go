// SPDX-License-Identifier: MIT

package iec61850

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-mms"

	"github.com/otfabric/go-iec61850/goose"
	"github.com/otfabric/go-iec61850/scl"
	"github.com/otfabric/go-iec61850/sv"
)

// hookGate holds the application calls that pass it while it is armed,
// until it is opened.
type hookGate struct {
	armed   atomic.Bool
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func newHookGate() *hookGate {
	return &hookGate{entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *hookGate) pass() {
	if !g.armed.Load() {
		return
	}
	g.once.Do(func() { close(g.entered) })
	<-g.release
}

// open disarms the gate and lets the held calls go on. It is idempotent.
func (g *hookGate) open() {
	if g.armed.CompareAndSwap(true, false) {
		close(g.release)
	}
}

func (g *hookGate) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no call reached the gate")
	}
}

// gatedHandler holds the log records with message msg at the gate.
type gatedHandler struct {
	g   *hookGate
	msg string
}

func (h gatedHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h gatedHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.msg {
		h.g.pass()
	}
	return nil
}
func (h gatedHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h gatedHandler) WithGroup(string) slog.Handler      { return h }

type gatedGOOSETransport struct {
	goose.Transport
	g *hookGate
}

func (t gatedGOOSETransport) Send(b []byte) error {
	t.g.pass()
	return t.Transport.Send(b)
}

type gatedGOOSEMetrics struct {
	goose.NopMetrics
	g *hookGate
}

func (m gatedGOOSEMetrics) FrameSent(string, bool) { m.g.pass() }

// finishes reports whether fn returns within two seconds.
func finishes(fn func()) bool {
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

// hookServer serves model on loopback associations.
type hookServer struct {
	srv *Server
	ctx context.Context
}

func newHookServer(t *testing.T, cid, ied string) *hookServer {
	t.Helper()
	doc, err := scl.ParseFile(cid)
	if err != nil {
		t.Fatal(err)
	}
	model, err := NewServerModelFromSCL(doc, ied, "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(model, ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		srv.Close()
		cancel()
	})
	return &hookServer{srv: srv, ctx: ctx}
}

// associate opens an MMS association to the server.
func (h *hookServer) associate(t *testing.T) *Client {
	t.Helper()
	clientT, serverT := loopbackPair(t)
	go func() { _ = h.srv.Serve(h.ctx, serverT) }()
	mc, err := mms.NewClient(h.ctx, clientT, mms.DialOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(mc, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// While the Transport, the Metrics or the Logger of a GOOSE frame does not
// return, SetValue of a data attribute outside the dataset and another
// association's write go on.
func TestGOOSEEngineHookHoldsNoLock(t *testing.T) {
	const dKey = "InteropIEDInteropLD/GGIO1.SPS1.d[DC]"
	for _, hook := range []string{"transport", "metrics", "logger"} {
		t.Run(hook, func(t *testing.T) {
			g := newHookGate()
			h := newHookServer(t, "goose/testdata/interop-goose.cid", "InteropIED")
			opts := GOOSEOptions{Transport: goose.NewHub().NewPort(goose.MAC{})}
			switch hook {
			case "transport":
				opts.Transport = gatedGOOSETransport{Transport: opts.Transport, g: g}
			case "metrics":
				opts.Metrics = gatedGOOSEMetrics{g: g}
			case "logger":
				opts.Logger = slog.New(gatedHandler{g: g, msg: "goose: sent"})
			}
			if _, err := h.srv.EnableGOOSE(opts); err != nil {
				t.Fatal(err)
			}
			other := h.associate(t)
			defer g.open()

			g.armed.Store(true)
			published := make(chan struct{})
			go func() {
				defer close(published)
				h.srv.SetValue(h.ctx, sps1Key, mms.NewBoolean(true))
			}()
			g.waitEntered(t)

			if !finishes(func() { h.srv.SetValue(h.ctx, dKey, mms.NewVisibleString("local")) }) {
				t.Fatal("SetValue of another data attribute waits for the held GOOSE " + hook)
			}
			if !finishes(func() {
				if err := other.Write(h.ctx, mustParseRef(t, "InteropIEDInteropLD/GGIO1.SPS1.d[DC]"), mms.NewVisibleString("remote")); err != nil {
					t.Error(err)
				}
			}) {
				t.Fatal("another association's write waits for the held GOOSE " + hook)
			}
			g.open()
			<-published
		})
	}
}

// While the Logger does not return for a GoEna write, SetValue and
// another association's write go on.
func TestGOOSEEngineGoEnaLogHoldsNoLock(t *testing.T) {
	g := newHookGate()
	h := newHookServer(t, "goose/testdata/interop-goose.cid", "InteropIED")
	opts := GOOSEOptions{
		Transport: goose.NewHub().NewPort(goose.MAC{}),
		Logger:    slog.New(gatedHandler{g: g, msg: "iec61850: GoCB disabled"}),
	}
	if _, err := h.srv.EnableGOOSE(opts); err != nil {
		t.Fatal(err)
	}
	writer, other := h.associate(t), h.associate(t)
	defer g.open()

	g.armed.Store(true)
	off := false
	written := make(chan error, 1)
	go func() {
		written <- writer.SetGoCB(h.ctx, "InteropIEDInteropLD", "LLN0$GO$gcbAll", GoCBUpdate{GoEna: &off})
	}()
	g.waitEntered(t)

	if !finishes(func() { h.srv.SetValue(h.ctx, sps1Key, mms.NewBoolean(true)) }) {
		t.Fatal("SetValue waits for the held GoEna log")
	}
	if !finishes(func() {
		if err := other.Write(h.ctx, mustParseRef(t, "InteropIEDInteropLD/GGIO1.SPS1.d[DC]"), mms.NewVisibleString("remote")); err != nil {
			t.Error(err)
		}
	}) {
		t.Fatal("another association's write waits for the held GoEna log")
	}
	g.open()
	if err := <-written; err != nil {
		t.Fatal(err)
	}
}

// While the Logger does not return for an SvEna write, SetValue and
// another association's write go on.
func TestSVEngineSvEnaLogHoldsNoLock(t *testing.T) {
	g := newHookGate()
	h := newHookServer(t, "sv/testdata/mu-9-2le.icd", "MUIED")
	opts := SVOptions{
		Transport: sv.NewHub().NewPort(sv.MAC{}),
		Logger:    slog.New(gatedHandler{g: g, msg: "iec61850: SvCB disabled"}),
	}
	if _, err := h.srv.EnableSV(opts); err != nil {
		t.Fatal(err)
	}
	writer, other := h.associate(t), h.associate(t)
	defer g.open()

	g.armed.Store(true)
	off := false
	written := make(chan error, 1)
	go func() {
		written <- writer.SetMSVCB(h.ctx, "MUIEDMU01", "LLN0$MS$MSVCB01", MSVCBUpdate{SvEna: &off})
	}()
	g.waitEntered(t)

	if !finishes(func() { h.srv.SetValue(h.ctx, ia1Key, mms.NewInteger(7)) }) {
		t.Fatal("SetValue waits for the held SvEna log")
	}
	id := "MU01-other"
	if !finishes(func() {
		if err := other.SetMSVCB(h.ctx, "MUIEDMU01", "LLN0$MS$MSVCB01", MSVCBUpdate{MsvID: &id}); err != nil {
			t.Error(err)
		}
	}) {
		t.Fatal("another association's write waits for the held SvEna log")
	}
	g.open()
	if err := <-written; err != nil {
		t.Fatal(err)
	}
}

// errGOOSETransport refuses the frames whose first member is TRUE.
type errGOOSETransport struct{ goose.Transport }

func (t errGOOSETransport) Send(b []byte) error {
	if f, err := goose.Decode(b); err == nil && len(f.PDU.AllData) > 0 {
		if on, _ := f.PDU.AllData[0].Bool(); on {
			return errors.New("link down")
		}
	}
	return t.Transport.Send(b)
}

// A publish the transport refuses is logged, and the change is published
// again on the next SetValue; a GoCB is not enabled after Stop; a DatSet
// written to a GoCB without an address is logged as unusable.
func TestGOOSEEngineEdges(t *testing.T) {
	var logged bytes.Buffer
	var logMu sync.Mutex
	logger := slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		logMu.Lock()
		defer logMu.Unlock()
		return logged.Write(p)
	}), nil))
	doc, err := scl.ParseFile("goose/testdata/interop-goose.cid")
	if err != nil {
		t.Fatal(err)
	}
	model, err := NewServerModelFromSCL(doc, "InteropIED", "")
	if err != nil {
		t.Fatal(err)
	}
	for i := range model.LogicalDevices[0].LogicalNodes[0].GoCBs {
		cb := &model.LogicalDevices[0].LogicalNodes[0].GoCBs[i]
		if cb.Name == "gcbBool" {
			cb.HasAddress = false
		}
	}
	srv, err := NewServer(model, ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	eng, err := srv.EnableGOOSE(GOOSEOptions{Transport: errGOOSETransport{goose.NewHub().NewPort(goose.MAC{})}, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	h := &hookServer{srv: srv, ctx: context.Background()}
	c := h.associate(t)

	srv.SetValue(h.ctx, sps1Key, mms.NewBoolean(true))
	ds := "InteropIEDInteropLD/LLN0$dsGooseAll"
	if err := c.SetGoCB(h.ctx, "InteropIEDInteropLD", "LLN0$GO$gcbBool", GoCBUpdate{DatSet: &ds}); err != nil {
		t.Fatal(err)
	}
	// The transport's error is logged by the GoCB's publisher, off the
	// goroutine of SetValue (since v1.32.0; before, the engine logged
	// the error Publish returned).
	for _, want := range []string{"goose: send failed", "GoCB DatSet unusable"} {
		deadline := time.Now().Add(5 * time.Second)
		for {
			logMu.Lock()
			out := logged.String()
			logMu.Unlock()
			if strings.Contains(out, want) {
				break
			}
			if time.Now().After(deadline) {
				t.Errorf("log lacks %q:\n%s", want, out)
				break
			}
			time.Sleep(time.Millisecond)
		}
	}

	if err := eng.SetEnabled(gcbAllRef, false); err != nil {
		t.Fatal(err)
	}
	// A GoID beyond 65 octets (8-1 18.1.2.5.2) cannot be published.
	long := strings.Repeat("g", goose.MaxGoIDLen+1)
	if err := c.SetGoCB(h.ctx, "InteropIEDInteropLD", "LLN0$GO$gcbAll", GoCBUpdate{GoID: &long}); err != nil {
		t.Fatal(err)
	}
	if err := eng.SetEnabled(gcbAllRef, true); err == nil {
		t.Fatal("GoCB with a GoID beyond 65 octets enabled")
	}
	eng.Stop()
	if err := eng.SetEnabled(gcbAllRef, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("SetEnabled after Stop = %v, want context.Canceled", err)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// An MSVCB is not enabled while its values cannot be encoded; a DatSet
// written to an MSVCB without an address is logged as unusable; a write
// of a read-only attribute while SvEna is false is left to the store.
func TestSVEngineEdges(t *testing.T) {
	var logged bytes.Buffer
	var logMu sync.Mutex
	logger := slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		logMu.Lock()
		defer logMu.Unlock()
		return logged.Write(p)
	}), nil))
	h := newHookServer(t, "sv/testdata/mu-9-2le.icd", "MUIED")
	eng, err := h.srv.EnableSV(SVOptions{Transport: sv.NewHub().NewPort(sv.MAC{}), Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	c := h.associate(t)

	h.srv.SetValue(h.ctx, ia1Key, mms.NewVisibleString("x"))
	if err := eng.SetEnabled(msvcb1Ref, false); err != nil {
		t.Fatal(err)
	}
	if err := eng.SetEnabled(msvcb1Ref, true); !errors.Is(err, ErrSV) {
		t.Fatalf("SetEnabled with an unencodable value = %v, want ErrSV", err)
	}
	if _, err := c.MMS().Write(h.ctx, mms.WriteRequest{DomainID: "MUIEDMU01", ItemID: "LLN0$MS$MSVCB01$ConfRev", Value: mms.NewUnsigned(9)}); err == nil {
		t.Fatal("ConfRev write accepted")
	}
	if handled, err := eng.handleWrite("MUIEDMU01/LLN0$MS$MSVCB01$ConfRev", mms.NewUnsigned(9)); handled || err != nil {
		t.Fatalf("ConfRev handled by the engine: %v %v", handled, err)
	}

	h.srv.ValueStore().Set("MUIEDMU01/LLN0$MS$MSVCB03$DatSet", mms.NewVisibleString(""))
	ds := "MUIEDMU01/LLN0$PhsMeas1"
	if err := c.SetMSVCB(h.ctx, "MUIEDMU01", "LLN0$MS$MSVCB03", MSVCBUpdate{DatSet: &ds}); err != nil {
		t.Fatal(err)
	}
	if err := h.srv.FlushLogs(h.ctx); err != nil { // the records are queued
		t.Fatal(err)
	}
	logMu.Lock()
	out := logged.String()
	logMu.Unlock()
	if !strings.Contains(out, "SvCB DatSet unusable") {
		t.Errorf("log lacks the unusable DatSet:\n%s", out)
	}
}

// gatedAddrTransport holds HardwareAddr at the gate. A GOOSE and an SV
// transport are the same type.
type gatedAddrTransport struct {
	goose.Transport
	g *hookGate
}

func (t gatedAddrTransport) HardwareAddr() goose.MAC {
	t.g.pass()
	return t.Transport.HardwareAddr()
}

// attrsGatedHandler holds WithAttrs at the gate.
type attrsGatedHandler struct{ g *hookGate }

func (h attrsGatedHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (h attrsGatedHandler) Handle(context.Context, slog.Record) error { return nil }
func (h attrsGatedHandler) WithAttrs([]slog.Attr) slog.Handler {
	h.g.pass()
	return h
}
func (h attrsGatedHandler) WithGroup(string) slog.Handler { return h }

// enableHeld starts write and returns once a call reached the gate or
// write returned.
func enableHeld(t *testing.T, g *hookGate, write func() error) <-chan error {
	t.Helper()
	written := make(chan error, 1)
	go func() { written <- write() }()
	select {
	case <-g.entered:
	case err := <-written:
		written <- err
	case <-time.After(5 * time.Second):
		t.Fatal("the write neither returned nor reached the gate")
	}
	return written
}

// While the transport address or the publisher logger's WithAttrs does
// not return for a GoEna write, SetValue and another association's
// write go on.
func TestGOOSEEngineGoEnaSetupHoldsNoLock(t *testing.T) {
	const dKey = "InteropIEDInteropLD/GGIO1$DC$SPS1$d"
	for _, hook := range []string{"address", "attrs"} {
		t.Run(hook, func(t *testing.T) {
			g := newHookGate()
			h := newHookServer(t, "goose/testdata/interop-goose.cid", "InteropIED")
			opts := GOOSEOptions{Transport: goose.NewHub().NewPort(goose.MAC{})}
			switch hook {
			case "address":
				opts.Transport = gatedAddrTransport{Transport: opts.Transport, g: g}
			case "attrs":
				opts.Logger = slog.New(attrsGatedHandler{g: g})
			}
			e, err := h.srv.EnableGOOSE(opts)
			if err != nil {
				t.Fatal(err)
			}
			if err := e.SetEnabled("InteropIEDInteropLD/LLN0$GO$gcbAll", false); err != nil {
				t.Fatal(err)
			}
			writer, other := h.associate(t), h.associate(t)
			defer g.open()

			g.armed.Store(true)
			on := true
			written := enableHeld(t, g, func() error {
				return writer.SetGoCB(h.ctx, "InteropIEDInteropLD", "LLN0$GO$gcbAll", GoCBUpdate{GoEna: &on})
			})

			if !finishes(func() { h.srv.SetValue(h.ctx, dKey, mms.NewVisibleString("local")) }) {
				t.Fatal("SetValue waits for the held GoEna " + hook)
			}
			if !finishes(func() {
				if err := other.Write(h.ctx, mustParseRef(t, "InteropIEDInteropLD/GGIO1.SPS1.d[DC]"), mms.NewVisibleString("remote")); err != nil {
					t.Error(err)
				}
			}) {
				t.Fatal("another association's write waits for the held GoEna " + hook)
			}
			g.open()
			if err := <-written; err != nil {
				t.Fatal(err)
			}
			if p, err := e.Publisher("InteropIEDInteropLD/LLN0$GO$gcbAll"); err != nil || p == nil {
				t.Fatalf("GoCB not enabled: %v", err)
			}
		})
	}
}

// While the transport address or the publisher logger's WithAttrs does
// not return for an SvEna write, SetValue and another association's
// write go on.
func TestSVEngineSvEnaSetupHoldsNoLock(t *testing.T) {
	for _, hook := range []string{"address", "attrs"} {
		t.Run(hook, func(t *testing.T) {
			g := newHookGate()
			h := newHookServer(t, "sv/testdata/mu-9-2le.icd", "MUIED")
			opts := SVOptions{Transport: sv.NewHub().NewPort(sv.MAC{})}
			switch hook {
			case "address":
				opts.Transport = gatedAddrTransport{Transport: opts.Transport, g: g}
			case "attrs":
				opts.Logger = slog.New(attrsGatedHandler{g: g})
			}
			e, err := h.srv.EnableSV(opts)
			if err != nil {
				t.Fatal(err)
			}
			if err := e.SetEnabled("MUIEDMU01/LLN0$MS$MSVCB01", false); err != nil {
				t.Fatal(err)
			}
			writer, other := h.associate(t), h.associate(t)
			defer g.open()

			g.armed.Store(true)
			on := true
			written := enableHeld(t, g, func() error {
				return writer.SetMSVCB(h.ctx, "MUIEDMU01", "LLN0$MS$MSVCB01", MSVCBUpdate{SvEna: &on})
			})

			if !finishes(func() { h.srv.SetValue(h.ctx, ia1Key, mms.NewInteger(7)) }) {
				t.Fatal("SetValue waits for the held SvEna " + hook)
			}
			id := "MU01-other"
			if !finishes(func() {
				// Refused once SvEna is TRUE: only the wait matters.
				_ = other.SetMSVCB(h.ctx, "MUIEDMU01", "LLN0$MS$MSVCB01", MSVCBUpdate{MsvID: &id})
			}) {
				t.Fatal("another association's write waits for the held SvEna " + hook)
			}
			g.open()
			if err := <-written; err != nil {
				t.Fatal(err)
			}
			if p, err := e.Publisher("MUIEDMU01/LLN0$MS$MSVCB01"); err != nil || p == nil {
				t.Fatalf("MSVCB not enabled: %v", err)
			}
		})
	}
}
