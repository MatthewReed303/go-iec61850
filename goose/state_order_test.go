// SPDX-License-Identifier: MIT

package goose

import (
	"bytes"
	"context"
	"net"
	"net/netip"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-iec61850/rsession"
	"github.com/otfabric/go-mms"
)

// stateRecorder subscribes to gcb1 of pubConfig and records the stNum of
// each message delivered as a new state, and the out-of-order count.
type stateRecorder struct {
	mu         sync.Mutex
	states     []uint32
	outOfOrder int
}

func (r *stateRecorder) handler(e Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case e.Kind == EventMessage && e.NewState:
		r.states = append(r.states, e.Frame.PDU.StNum)
	case e.Kind == EventOutOfOrder:
		r.outOfOrder++
	}
}

func (r *stateRecorder) snapshot() ([]uint32, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint32(nil), r.states...), r.outOfOrder
}

// subscribeStates runs a subscriber of gcb1 (one integer member) on t
// and returns its recorder.
func subscribeStates(t *testing.T, tr Transport, src MAC) *stateRecorder {
	t.Helper()
	r := &stateRecorder{}
	s, err := NewSubscriber(tr, SubscriberConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Subscribe(SubscriptionConfig{
		GocbRef: "LD/LLN0$GO$gcb1", Src: src, ConfRev: 1,
		Members: []mms.TypeSpec{{Type: mms.ValueTypeInteger}},
		Handler: r.handler,
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done; _ = s.Close() })
	return r
}

func wantStates(t *testing.T, r *stateRecorder, want []uint32, outOfOrder int) {
	t.Helper()
	// Every frame sent has been handled once the states are delivered
	// and the late frame is counted.
	waitFor(t, func() bool {
		got, ooo := r.snapshot()
		return len(got) >= len(want) && ooo >= outOfOrder
	})
	time.Sleep(20 * time.Millisecond) // a frame wrongly delivered would show by now
	got, ooo := r.snapshot()
	if !equalStates(got, want) || ooo != outOfOrder {
		t.Errorf("new states delivered %v with %d out of order, want %v with %d", got, ooo, want, outOfOrder)
	}
}

func equalStates(a, b []uint32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Run's initial state and a Publish sample the time in the other order
// than they make their states: the later state still has the later T,
// so a late copy of the earlier state's frame is not delivered as new.
func TestStateOrder_TimeSampledInOtherOrder(t *testing.T) {
	hub := NewHub()
	tap, late := hub.NewPort(MAC{}), hub.NewPort(MAC{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	frames := recvFrames(ctx, t, tap)
	r := subscribeStates(t, hub.NewPort(MAC{}), MAC{})

	c := pubConfig()
	c.Values = []*mms.Value{mms.NewInteger(0)}
	p, err := NewPublisher(hub.NewPort(MAC{}), c)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	first := p.now()
	time.Sleep(time.Millisecond)
	second := p.now()
	p.initialState(second)                                                    // state 1
	if err := p.publish([]*mms.Value{mms.NewInteger(1)}, first); err != nil { // state 2
		t.Fatal(err)
	}
	f1, f2 := nextFrame(t, frames), nextFrame(t, frames)
	if f1.PDU.StNum != 1 || f2.PDU.StNum != 2 || !f2.PDU.T.After(f1.PDU.T) {
		t.Fatalf("stNum %d T %v, then stNum %d T %v: want 1, 2 with T increasing",
			f1.PDU.StNum, f1.PDU.T.Format(time.RFC3339Nano), f2.PDU.StNum, f2.PDU.T.Format(time.RFC3339Nano))
	}
	waitFor(t, func() bool { got, _ := r.snapshot(); return len(got) == 2 })
	raw, err := Encode(f1)
	if err != nil {
		t.Fatal(err)
	}
	if err := late.Send(raw); err != nil {
		t.Fatal(err)
	}
	wantStates(t, r, []uint32{1, 2}, 1)
}

// A frame of a lower stNum whose T equals that of the last state is out
// of order, also stNum 1 after a stNum above 1.
func TestStateOrder_LowerStNumSameT(t *testing.T) {
	hub := NewHub()
	in := hub.NewPort(MAC{})
	r := subscribeStates(t, hub.NewPort(MAC{}), MAC{})
	ts := time.Unix(1_700_000_000, 0)
	frame := func(st uint32) []byte {
		return mustEncode(t, &Frame{Dst: testDst, AppID: 0x1000, PDU: PDU{
			GocbRef: "LD/LLN0$GO$gcb1", TimeAllowedToLive: 60000, DatSet: "LD/LLN0$ds1", GoID: "gcb1",
			T: ts, StNum: st, ConfRev: 1, AllData: []*mms.Value{mms.NewInteger(int64(st))},
		}})
	}
	for _, st := range []uint32{1, 2, 1} {
		if err := in.Send(frame(st)); err != nil {
			t.Fatal(err)
		}
	}
	wantStates(t, r, []uint32{1, 2}, 1)
}

// R-GOOSE over an authenticated session: the SPDU of the first state,
// delayed on the way until the second state was delivered, is not
// delivered as a new state. The two states are made as in
// TestStateOrder_TimeSampledInOtherOrder.
func TestStateOrder_RGOOSEDelayedSPDU(t *testing.T) {
	keys, err := rsession.NewKeyRing(rsession.Key{ID: 1, Material: bytes.Repeat([]byte{0x11}, 32), MAC: rsession.MACHMACSHA256_128})
	if err != nil {
		t.Fatal(err)
	}
	recv, err := rsession.Open(rsession.Config{SI: rsession.SIGOOSE, Keys: keys, LocalAddr: netip.MustParseAddrPort("127.0.0.1:0")})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = recv.Close() }()

	// A relay between the publisher and the subscriber holds the first
	// datagram back until it is released.
	relay, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:0")))
	if err != nil {
		t.Fatal(err)
	}
	dst := net.UDPAddrFromAddrPort(recv.LocalAddr())
	held := make(chan []byte, 1)
	release := make(chan struct{})
	relayed := make(chan struct{})
	go func() {
		defer close(relayed)
		buf := make([]byte, 65536)
		for n := 0; ; n++ {
			k, _, err := relay.ReadFromUDP(buf)
			if err != nil {
				return
			}
			d := append([]byte(nil), buf[:k]...)
			if n == 0 {
				held <- d
				continue
			}
			_, _ = relay.WriteToUDP(d, dst)
		}
	}()
	go func() {
		select {
		case d := <-held:
			<-release
			_, _ = relay.WriteToUDP(d, dst)
		case <-release:
		}
	}()
	defer func() { _ = relay.Close(); <-relayed }()
	releaseHeld := sync.OnceFunc(func() { close(release) })
	defer releaseHeld()

	send, err := rsession.Open(rsession.Config{SI: rsession.SIGOOSE, Keys: keys, RemoteAddr: relay.LocalAddr().(*net.UDPAddr).AddrPort()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = send.Close() }()
	r := subscribeStates(t, recv, rsession.SourceMAC(netip.MustParseAddr("127.0.0.1")))

	c := pubConfig()
	c.Values = []*mms.Value{mms.NewInteger(0)}
	p, err := NewPublisher(send, c)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	first := p.now()
	time.Sleep(time.Millisecond)
	second := p.now()
	p.initialState(second)
	if err := p.publish([]*mms.Value{mms.NewInteger(1)}, first); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { got, _ := r.snapshot(); return len(got) == 1 })
	releaseHeld()
	wantStates(t, r, []uint32{2}, 1)
	if st := recv.Stats(); st.Replayed != 0 {
		t.Errorf("the session did not pass the late SPDU on (Replayed %d)", st.Replayed)
	}
}

// Publish called from several goroutines at once: T increases strictly
// with stNum on the wire (UtcTime, 2^-24 s), whatever order the calls
// sampled the time in.
func TestStateOrder_ConcurrentPublish(t *testing.T) {
	const goroutines, each = 8, 50
	hub := NewHub()
	tap := hub.NewPort(MAC{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	frames := recvFrames(ctx, t, tap)
	c := pubConfig()
	c.Values = []*mms.Value{mms.NewInteger(0)}
	c.SendQueue = goroutines * each
	p, err := NewPublisher(hub.NewPort(MAC{}), c)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			for i := range each {
				if err := p.Publish([]*mms.Value{mms.NewInteger(int64(g*each + i))}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	ts := map[uint32]time.Time{}
	for len(ts) < goroutines*each {
		f := nextFrame(t, frames)
		ts[f.PDU.StNum] = f.PDU.T
	}
	st := make([]uint32, 0, len(ts))
	for n := range ts {
		st = append(st, n)
	}
	sort.Slice(st, func(i, j int) bool { return st[i] < st[j] })
	for i := 1; i < len(st); i++ {
		if a, b := ts[st[i-1]], ts[st[i]]; !b.After(a) {
			t.Fatalf("stNum %d has T %v, not after T %v of stNum %d", st[i], b.Format(time.RFC3339Nano), a.Format(time.RFC3339Nano), st[i-1])
		}
	}
}

// The T of a new state: the time sampled when it is after the T before
// on the UtcTime grid, else that T plus one unit, also across a second.
func TestStateTime(t *testing.T) {
	base := utcTimeOfUnits(1_700_000_000 << 24)
	unit := func(u int64) time.Time { return utcTimeOfUnits(1_700_000_000<<24 + u) }
	endOfSecond := utcTimeOfUnits(1_700_000_000<<24 | 0xffffff)
	cases := []struct {
		name    string
		prev, t time.Time
		want    time.Time
	}{
		{"first state", time.Time{}, base, base},
		{"later", base, unit(5), unit(5)},
		{"same", base, base, unit(1)},
		{"same unit", base, base.Add(20 * time.Nanosecond), unit(1)},
		{"earlier", unit(5), base, unit(6)},
		{"across a second", endOfSecond, endOfSecond, utcTimeOfUnits(1_700_000_001 << 24)},
		{"rounded up to the cap", endOfSecond, endOfSecond.Add(30 * time.Nanosecond), utcTimeOfUnits(1_700_000_001 << 24)},
	}
	for _, tc := range cases {
		got := stateTime(tc.prev, tc.t)
		if !got.Equal(tc.want) {
			t.Errorf("%s: stateTime = %v, want %v", tc.name, got.Format(time.RFC3339Nano), tc.want.Format(time.RFC3339Nano))
		}
		if u := utcUnits(got); !tc.prev.IsZero() && u <= utcUnits(tc.prev) {
			t.Errorf("%s: %d units, not after %d", tc.name, u, utcUnits(tc.prev))
		}
	}
	for _, u := range []int64{0, 1, 0x7fffff, 0x800000, 0xffffff, 0x1000000, 1_700_000_000<<24 | 0xabcdef} {
		if got := utcUnits(utcTimeOfUnits(u)); got != u {
			t.Errorf("utcUnits(utcTimeOfUnits(%#x)) = %#x", u, got)
		}
		b, _ := encodeUTCTime(utcTimeOfUnits(u), 0)
		if dec, _ := decodeUTCTime(b); !dec.Equal(utcTimeOfUnits(u)) {
			t.Errorf("UtcTime of %#x decodes to %v", u, dec)
		}
	}
}
