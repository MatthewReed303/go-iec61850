// SPDX-License-Identifier: MIT

package sv_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-iec61850/goose"
	"github.com/otfabric/go-iec61850/l2"
	"github.com/otfabric/go-iec61850/sv"
	"github.com/otfabric/go-mms"
)

// A blocked subscriber cannot stall the other subscribers of a shared
// receiver (otfabric/engineering ADR-0021): a GOOSE subscriber and an SV
// subscriber share one transport through an l2.Demux. With a GOOSE
// Handler and an SV OnASDU held, a second GOOSE subscription and a
// second SV subscription keep receiving every frame, and so does each
// subscriber's receiving goroutine. Default configuration throughout.
func TestSharedReceiver_BlockedSubscriberStallsNoOther(t *testing.T) {
	synctest.Test(t, sharedReceiver)
}

func sharedReceiver(t *testing.T) {
	hub := l2.NewHub()
	tx := hub.NewPort(l2.MAC{2, 0, 0, 0, 0, 1})
	d := l2.NewDemux(hub.NewPort(l2.MAC{2, 0, 0, 0, 0, 2}), 0)
	defer func() { _ = d.Close() }()
	gport, err := d.Port(goose.EtherType)
	if err != nil {
		t.Fatal(err)
	}
	sport, err := d.Port(sv.EtherType)
	if err != nil {
		t.Fatal(err)
	}

	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	gEntered, sEntered := make(chan struct{}), make(chan struct{})
	var gOnce, sOnce sync.Once

	gs, err := goose.NewSubscriber(gport, goose.SubscriberConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gs.Close() }()
	if _, err := gs.Subscribe(goose.SubscriptionConfig{Handler: func(goose.Event) {
		gOnce.Do(func() { close(gEntered) })
		<-release
	}}); err != nil {
		t.Fatal(err)
	}
	var gOther atomic.Int32
	if _, err := gs.Subscribe(goose.SubscriptionConfig{Handler: func(ev goose.Event) {
		if ev.Kind == goose.EventMessage {
			gOther.Add(1)
		}
	}}); err != nil {
		t.Fatal(err)
	}

	ss, err := sv.NewSubscriber(sport, sv.SubscriberConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ss.Close() }()
	if _, err := ss.Subscribe(sv.SubscriptionConfig{OnASDU: func(*sv.Sample) {
		sOnce.Do(func() { close(sEntered) })
		<-release
	}}); err != nil {
		t.Fatal(err)
	}
	var sOther atomic.Int32
	if _, err := ss.Subscribe(sv.SubscriptionConfig{OnASDU: func(*sv.Sample) { sOther.Add(1) }}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { _ = gs.Run(ctx) })
	wg.Go(func() { _ = ss.Run(ctx) })
	defer wg.Wait()
	defer cancel()

	const n = 50
	send := func(i int) {
		t.Helper()
		gf := &goose.Frame{Dst: goose.MAC{1, 0x0c, 0xcd, 1, 0, 1}, Src: goose.MAC{2, 0, 0, 0, 0, 1}, AppID: 1,
			PDU: goose.PDU{GocbRef: "LD/LLN0$GO$g", DatSet: "LD/LLN0$ds", GoID: "g", T: time.Unix(0, 0),
				StNum: 1, SqNum: uint32(i), ConfRev: 1, AllData: []*mms.Value{mms.NewBoolean(true)}}}
		raw, err := goose.Encode(gf)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Send(raw); err != nil {
			t.Fatal(err)
		}
		sf := &sv.Frame{Dst: sv.MAC{1, 0x0c, 0xcd, 4, 0, 1}, Src: sv.MAC{2, 0, 0, 0, 0, 1}, AppID: 0x4000,
			PDU: sv.PDU{ASDUs: []sv.ASDU{{SvID: "MU01", SmpCnt: uint16(i), ConfRev: 1, Sample: make([]byte, 8)}}}}
		raw, err = sv.Encode(sf)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Send(raw); err != nil {
			t.Fatal(err)
		}
	}
	send(0)
	<-gEntered
	<-sEntered
	for i := 1; i < n; i++ {
		send(i)
	}
	synctest.Wait()
	if gOther.Load() != n || sOther.Load() != n {
		t.Fatalf("with a GOOSE Handler and an SV OnASDU held, the other subscriptions got %d GOOSE and %d SV of %d", gOther.Load(), sOther.Load(), n)
	}
	if st := d.Stats(); st.Overflow != 0 {
		t.Errorf("the demux dropped %d frames: a held callback held a receiving goroutine", st.Overflow)
	}
	once.Do(func() { close(release) })
}
