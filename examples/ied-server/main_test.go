// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	iec61850 "github.com/otfabric/go-iec61850"
	"github.com/otfabric/go-iec61850/examples/internal/demoied"
	"github.com/otfabric/go-iec61850/goose"
	"github.com/otfabric/go-iec61850/sv"
	"github.com/otfabric/go-mms/transport/iso"
)

// TestRun serves the demo IED with GOOSE and SV on in-memory hubs and
// checks the simulated values, the control and the streams.
func TestRun(t *testing.T) {
	ln, err := iso.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ghub, shub := goose.NewHub(), sv.NewHub()
	gsub, _ := goose.NewSubscriber(ghub.NewPort(goose.MAC{}), goose.SubscriberConfig{})
	gs, err := gsub.Subscribe(goose.SubscriptionConfig{AppIDs: []uint16{0x1001}})
	if err != nil {
		t.Fatal(err)
	}
	ssub, _ := sv.NewSubscriber(shub.NewPort(sv.MAC{}), sv.SubscriberConfig{})
	ss, err := ssub.Subscribe(sv.SubscriptionConfig{AppIDs: []uint16{0x4000}, SampleQueue: 16})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = gsub.Run(ctx) }()
	go func() { _ = ssub.Run(ctx) }()
	var out demoied.Output
	done := make(chan error, 1)
	cfg := config{
		Listener: ln, GOOSE: ghub.NewPort(goose.MAC{}), SV: shub.NewPort(sv.MAC{}),
		Interval: 5 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	go func() { done <- run(ctx, cfg, &out) }()
	out.WaitFor(t, "serving DemoIED", 5*time.Second)
	out.WaitFor(t, "goose", 0)

	c, err := iec61850.Dial(ctx, ln.Addr().String(), iec61850.DialOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ref, _ := iec61850.ParseRef("DemoIEDLD1/GGIO1.SPCSO1")
	if err := c.Operate(ctx, ref, iec61850.OperateParams{CtlVal: iec61850.BoolCtlVal(true)}); err != nil {
		t.Fatal(err)
	}
	out.WaitFor(t, "SPCSO1 operated: true", time.Second)

	// The process values change on the ticks: GGIO1.Ind1 turns true on
	// the tenth.
	ind1, _ := iec61850.ParseRef("DemoIEDLD1/GGIO1.Ind1.stVal[ST]")
	for deadline := time.Now().Add(5 * time.Second); ; {
		v, err := c.Read(ctx, ind1)
		if err != nil {
			t.Fatal(err)
		}
		if on, _ := v.Bool(); on {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("GGIO1.Ind1 not updated")
		}
		time.Sleep(time.Millisecond)
	}
	_ = c.Close(ctx)

	select {
	case <-gs.Events():
	case <-time.After(5 * time.Second):
		t.Fatal("no GOOSE")
	}
	select {
	case <-ss.Samples():
	case <-time.After(5 * time.Second):
		t.Fatal("no SV")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	out.WaitFor(t, "shut down", 0)
}

// TestWait_ShutdownWhenServeReturnsFirst: once ctx is cancelled, the
// result of ListenAndServe (the cancellation) and ctx.Done are ready
// together and select picks either. Each round makes both ready; every
// one must end as a shutdown. An error other than the cancellation is
// returned.
func TestWait_ShutdownWhenServeReturnsFirst(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for i := range 1000 {
		serveErr := make(chan error, 1)
		serveErr <- ctx.Err()
		var out bytes.Buffer
		if err := wait(ctx, serveErr, nil, &out, func(int) {}); err != nil {
			t.Fatalf("round %d: wait = %v, want nil after a cancelled ctx", i, err)
		}
		if out.String() != "shut down\n" {
			t.Fatalf("round %d: output %q, want \"shut down\"", i, out.String())
		}
	}

	// A tick updates; ListenAndServe's error then ends the wait.
	tick := make(chan time.Time, 1)
	tick <- time.Now()
	serveErr := make(chan error, 1)
	var ticks []int
	stopped := errors.New("stopped")
	if err := wait(context.Background(), serveErr, tick, io.Discard, func(n int) {
		ticks = append(ticks, n)
		serveErr <- stopped
	}); !errors.Is(err, stopped) || len(ticks) != 1 || ticks[0] != 1 {
		t.Errorf("wait = %v after ticks %v, want the error of ListenAndServe after tick 1", err, ticks)
	}

	failed := errors.New("listener failed")
	for _, c := range []struct {
		name string
		ctx  context.Context
	}{{"cancelled", ctx}, {"running", context.Background()}} {
		serveErr := make(chan error, 1)
		serveErr <- failed
		if err := wait(c.ctx, serveErr, nil, io.Discard, func(int) {}); !errors.Is(err, failed) {
			t.Errorf("%s: wait = %v, want the error of ListenAndServe", c.name, err)
		}
	}
}
