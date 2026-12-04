// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/otfabric/go-mms"

	"github.com/otfabric/go-iec61850/goose"
	"github.com/otfabric/go-iec61850/scl"
)

const sgModKey = sgFixtureLD + "/LLN0$ST$Mod$stVal"

// newSGHookServer serves testdata/setting-groups.cid with opts; extra
// runs before EnableSettingGroups.
func newSGHookServer(t *testing.T, opts ServerOptions, extra ...func(*Server)) *hookServer {
	t.Helper()
	doc, err := scl.ParseFile("testdata/setting-groups.cid")
	if err != nil {
		t.Fatal(err)
	}
	model, err := NewServerModelFromSCL(doc, "SGIED", "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(model, opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		srv.Close()
		cancel()
	})
	for _, f := range extra {
		f(srv)
	}
	srv.EnableSettingGroups(SettingGroupHandler{})
	return &hookServer{srv: srv, ctx: ctx}
}

// While the Logger does not return for an SGCB write, SetValue, the
// engine's getters and another association's SGCB write and FC=SE read
// go on.
func TestSettingGroupLogHoldsNoLock(t *testing.T) {
	for _, msg := range []string{"iec61850: active SG changed", "iec61850: edit SG selected"} {
		t.Run(msg, func(t *testing.T) {
			g := newHookGate()
			h := newSGHookServer(t, ServerOptions{Logger: slog.New(gatedHandler{g: g, msg: msg})})
			writer, other := h.associate(t), h.associate(t)
			defer g.open()

			g.armed.Store(true)
			written := make(chan error, 1)
			go func() {
				if msg == "iec61850: active SG changed" {
					written <- writer.SelectActiveSG(h.ctx, sgFixtureLD, 2)
				} else {
					written <- writer.SelectEditSG(h.ctx, sgFixtureLD, 2)
				}
			}()
			g.waitEntered(t)

			e := h.srv.SettingGroupEngine()
			if !finishes(func() { h.srv.SetValue(h.ctx, sgModKey, mms.NewInteger(3)) }) {
				t.Fatal("SetValue waits for the held setting group log")
			}
			if !finishes(func() { _ = e.GetActiveSettingGroup(sgFixtureLD) }) {
				t.Fatal("GetActiveSettingGroup waits for the held setting group log")
			}
			if !finishes(func() { _, _ = other.GetEditSGValue(h.ctx, refStrVal) }) {
				t.Fatal("another association's FC=SE read waits for the held setting group log")
			}
			if !finishes(func() { _ = other.SelectEditSG(h.ctx, sgFixtureLD, 3) }) {
				t.Fatal("another association's SGCB write waits for the held setting group log")
			}
			g.open()
			if err := <-written; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// gatedNewState holds the GOOSE frames of a new state after the first
// one (stNum above 1, sqNum 0) at the gate.
type gatedNewState struct {
	goose.Transport
	g *hookGate
}

func (t gatedNewState) Send(b []byte) error {
	if f, err := goose.Decode(b); err == nil && f.PDU.StNum > 1 && f.PDU.SqNum == 0 {
		t.g.pass()
	}
	return t.Transport.Send(b)
}

// While the GOOSE transport does not return for an active setting that
// SelectActiveSG changed, SetValue, the engine's getters and another
// association's FC=SE read go on; SettingGroupValue waits for the
// activation and then answers with its values.
func TestSettingGroupActivationTransportHoldsNoLock(t *testing.T) {
	g := newHookGate()
	h := newSGHookServer(t, ServerOptions{}, func(srv *Server) {
		if _, err := srv.EnableGOOSE(GOOSEOptions{Transport: gatedNewState{Transport: goose.NewHub().NewPort(goose.MAC{}), g: g}}); err != nil {
			t.Fatal(err)
		}
	})
	writer, other := h.associate(t), h.associate(t)
	defer g.open()

	g.armed.Store(true)
	written := make(chan error, 1)
	go func() { written <- writer.SelectActiveSG(h.ctx, sgFixtureLD, 2) }()
	g.waitEntered(t)

	e := h.srv.SettingGroupEngine()
	if !finishes(func() { h.srv.SetValue(h.ctx, sgModKey, mms.NewInteger(3)) }) {
		t.Fatal("SetValue waits for the held GOOSE transport")
	}
	if !finishes(func() {
		if sg := e.GetActiveSettingGroup(sgFixtureLD); sg != 2 {
			t.Errorf("GetActiveSettingGroup = %d, want 2", sg)
		}
	}) {
		t.Fatal("GetActiveSettingGroup waits for the held GOOSE transport")
	}
	if !finishes(func() { _, _ = other.GetEditSGValue(h.ctx, refStrVal) }) {
		t.Fatal("another association's FC=SE read waits for the held GOOSE transport")
	}

	// The activation's values are read after it.
	value := make(chan float64, 1)
	go func() {
		v, err := e.SettingGroupValue(keyStrSG, 2)
		if err != nil {
			t.Error(err)
		}
		f, _ := v.Float64()
		value <- f
	}()
	select {
	case f := <-value:
		t.Fatalf("SettingGroupValue answered %v during the activation", f)
	case <-time.After(50 * time.Millisecond):
	}
	g.open()
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	if f := <-value; f != 800 {
		t.Fatalf("SettingGroupValue = %v, want 800", f)
	}
}
