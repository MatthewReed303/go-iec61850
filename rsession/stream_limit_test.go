// SPDX-License-Identifier: MIT

package rsession

import (
	"errors"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"
)

// With MaxSenders windows kept under keys still held, an SPDU that
// starts a new stream is refused with ErrLimitExceeded and counted in
// StreamsRefused; the streams kept go on, and none of them is forgotten.
func TestReplayWindow_FullRefusesNewStream(t *testing.T) {
	key := testKey(1, MACHMACSHA256_128)
	reported := make(chan error, 4)
	tr := openHandleOnly(t, Config{MaxSenders: 2, OnReject: func(_ netip.AddrPort, err error) { reported <- err }})
	s1 := Payload{Type: PayloadGOOSE, AppID: 1, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")}
	s2 := Payload{Type: PayloadGOOSE, AppID: 2, APDU: gooseAPDU("IED2LD0/LLN0$GO$gcb1")}
	s3 := Payload{Type: PayloadGOOSE, AppID: 3, APDU: gooseAPDU("IED3LD0/LLN0$GO$gcb1")}
	first := spduOf(t, SIGOOSE, key, 10, s1)
	tr.handle(first, senderA)
	tr.handle(spduOf(t, SIGOOSE, key, 10, s2), senderB)
	tr.handle(spduOf(t, SIGOOSE, key, 10, s3), senderC)
	if err := nextReport(t, reported); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("OnReject: %v, want ErrLimitExceeded", err)
	}
	tr.handle(spduOf(t, SIGOOSE, key, 11, s1), senderA)
	tr.handle(spduOf(t, SIGOOSE, key, 11, s2), senderB)
	tr.handle(first, senderC)
	st := tr.Stats()
	if st.Received != 4 || st.StreamsRefused != 1 || st.Replayed != 1 || st.Malformed != 0 {
		t.Errorf("Received %d, StreamsRefused %d, Replayed %d, Malformed %d; want 4, 1, 1, 0",
			st.Received, st.StreamsRefused, st.Replayed, st.Malformed)
	}
}

// The windows of a key removed from a KeyRing are forgotten when room is
// needed: a stream under the next key is accepted, and an SPDU under the
// removed key is refused as unknown.
func TestReplayWindow_KeyRingRemovalFreesWindows(t *testing.T) {
	old, next := testKey(1, MACHMACSHA256_128), testKey(2, MACHMACSHA256_128)
	ring, err := NewKeyRing(old, next)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := Open(Config{SI: SIGOOSE, LocalAddr: netip.MustParseAddrPort("127.0.0.1:0"), Keys: ring, MaxSenders: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	s1 := Payload{Type: PayloadGOOSE, AppID: 1, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")}
	s2 := Payload{Type: PayloadGOOSE, AppID: 2, APDU: gooseAPDU("IED2LD0/LLN0$GO$gcb1")}
	tr.handle(spduOf(t, SIGOOSE, old, 1, s1), senderA)
	tr.handle(spduOf(t, SIGOOSE, old, 1, s2), senderB)
	tr.handle(spduOf(t, SIGOOSE, next, 1, s1), senderA)
	if st := tr.Stats(); st.Received != 2 || st.StreamsRefused != 1 {
		t.Fatalf("Received %d, StreamsRefused %d; want 2, 1", st.Received, st.StreamsRefused)
	}
	ring.Remove(old.ID)
	tr.handle(spduOf(t, SIGOOSE, next, 2, s1), senderA)
	tr.handle(spduOf(t, SIGOOSE, next, 2, s2), senderB)
	tr.handle(spduOf(t, SIGOOSE, old, 2, s1), senderA)
	if st := tr.Stats(); st.Received != 4 || st.StreamsRefused != 1 || st.UnknownKey != 1 {
		t.Errorf("Received %d, StreamsRefused %d, UnknownKey %d; want 4, 1, 1", st.Received, st.StreamsRefused, st.UnknownKey)
	}
	if n := len(tr.guard.windows); n != 2 {
		t.Errorf("%d windows, want the 2 of the next key", n)
	}
}

// The windows of a key that an application KeyProvider no longer holds
// are forgotten once the transport learns it, from the refresher or from
// the resolver; the windows of other keys are kept.
func TestReplayWindow_ProviderDropFreesWindows(t *testing.T) {
	k1, k2 := testKey(1, MACHMACSHA256_128), testKey(2, MACHMACSHA256_128)
	windows := func(tr *Transport, id uint32) int {
		tr.guard.mu.Lock()
		defer tr.guard.mu.Unlock()
		return tr.guard.perKey[id]
	}
	t.Run("refresher", func(t *testing.T) {
		p := newMapProvider(k1, k2)
		tr := openWith(t, Config{Keys: p, KeyRefresh: 10 * time.Millisecond})
		resolve(t, tr, spduUnder(t, k1, 1))
		resolve(t, tr, spduUnder(t, k2, 1))
		tr.handle(spduUnder(t, k1, 2), senderA)
		tr.handle(spduUnder(t, k2, 2), senderA)
		refreshed, done := make(chan struct{}), make(chan struct{})
		t.Cleanup(func() { close(done) }) // before Close
		tr.keyCache.refreshed.Store(ptr(func() {
			select {
			case refreshed <- struct{}{}:
			case <-done:
			}
		}))
		p.remove(1)
		<-refreshed // a round that may have started before the removal
		<-refreshed // a round that started after it
		if w1, w2 := windows(tr, 1), windows(tr, 2); w1 != 0 || w2 != 1 {
			t.Errorf("windows of key 1: %d, of key 2: %d; want 0, 1", w1, w2)
		}
	})
	t.Run("resolver", func(t *testing.T) {
		var now atomic.Int64
		now.Store(time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC).UnixNano())
		clock := func() time.Time { return time.Unix(0, now.Load()) }
		p := newMapProvider(k1)
		tr := openWith(t, Config{Keys: p, KeyRefresh: time.Hour, Now: clock})
		resolve(t, tr, spduUnder(t, k1, 1))
		tr.handle(spduUnder(t, k1, 2), senderA)
		if w := windows(tr, 1); w != 1 {
			t.Fatalf("windows of key 1: %d, want 1", w)
		}
		// The key expires unconfirmed; the next SPDU under it has it
		// looked up again, and the provider no longer holds it.
		p.remove(1)
		now.Add(int64(keyLifetimes * time.Hour))
		resolve(t, tr, spduUnder(t, k1, 3))
		if w := windows(tr, 1); w != 0 {
			t.Errorf("windows of key 1: %d, want 0", w)
		}
	})
}

// An SPDU that verified under a key that is no longer held when its
// stream's window would start is refused as unknown, so that no window
// starts under a key whose windows may have been forgotten.
func TestReplayWindow_KeyGoneBeforeWindowStarts(t *testing.T) {
	tr := openHandleOnly(t, Config{})
	tr.handle(signedSPDU(t, 1), senderA)
	tr.guard.held = func(uint32) bool { return false } // removed after verification
	tr.handle(spduOf(t, SIGOOSE, testKey(1, MACHMACSHA256_128), 1, Payload{Type: PayloadGOOSE, AppID: 9, APDU: tinyGOOSE}), senderA)
	tr.handle(signedSPDU(t, 2), senderA) // its window exists: accepted
	if st := tr.Stats(); st.Received != 2 || st.UnknownKey != 1 {
		t.Errorf("Received %d, UnknownKey %d; want 2, 1", st.Received, st.UnknownKey)
	}
}

// confirm reports a provider's "not held" also for a key the cache has
// evicted meanwhile, so that its windows are forgotten all the same.
func TestKeyCache_ConfirmReportsGone(t *testing.T) {
	c := newKeyCache(newMapProvider(), time.Hour, time.Now, 0)
	if !c.confirm(7, nil, false) {
		t.Error("confirm of a key not held, answered not held: not reported gone")
	}
	if c.confirm(7, &Key{ID: 7}, true) {
		t.Error("confirm of a key not held, answered held: reported gone")
	}
	c.store(7, &Key{ID: 7}, true, true)
	if !c.holds(7) || c.confirm(7, &Key{ID: 7}, true) {
		t.Error("held key: not held, or reported gone")
	}
	if !c.confirm(7, nil, false) || c.holds(7) {
		t.Error("key answered not held: not reported gone, or still held")
	}
}

// The guard on its own: a window is never forgotten while its key is
// held, also with forgetUnheld; the windows of unheld keys go first.
func TestReplayGuard_ForgetsOnlyUnheldKeys(t *testing.T) {
	g := newReplayGuard(2, 0)
	held := map[uint32]bool{1: true, 2: true}
	g.held = func(id uint32) bool { return held[id] }
	g.forgetUnheld = true
	now := time.Unix(0, 0)
	a, b, c := streamKey{keyID: 1}, streamKey{keyID: 2}, streamKey{keyID: 1, stream: [32]byte{1}}
	if g.accept(a, 5, now) != accepted || g.accept(b, 5, now) != accepted {
		t.Fatal("first windows")
	}
	if v := g.accept(c, 5, now); v != full {
		t.Fatalf("third stream with both keys held: %v, want full", v)
	}
	held[2] = false
	if v := g.accept(c, 5, now); v != accepted {
		t.Fatalf("third stream after key 2 went: %v, want accepted", v)
	}
	if _, ok := g.windows[b]; ok || g.perKey[2] != 0 {
		t.Error("window of key 2 kept")
	}
	if g.accept(a, 5, now) != replayed {
		t.Error("window of key 1 forgotten")
	}
	g.retire(3) // no windows: nothing to do
	g.retire(1)
	if len(g.windows) != 0 || len(g.perKey) != 0 {
		t.Errorf("%d windows, %d keys after retiring key 1", len(g.windows), len(g.perKey))
	}
}

// controlBlockRef finds gocbRef and svID with short and long BER
// lengths, after noASDU and security, and nothing in APDUs that do not
// begin as a goosePdu or savPdu.
func TestControlBlockRef(t *testing.T) {
	long := make([]byte, 200)
	for i := range long {
		long[i] = 'a'
	}
	longGOOSE := append([]byte{0x61, 0x81, 203, 0x80, 0x81, 200}, long...)
	longer := make([]byte, 300)
	longerGOOSE := append([]byte{0x61, 0x82, 0x01, 0x30, 0x80, 0x82, 0x01, 0x2c}, longer...)
	svWithSecurity := []byte{0x60, 0x0d, 0x80, 0x01, 0x01, 0x81, 0x01, 0x00, 0xa2, 0x05, 0x30, 0x03, 0x80, 0x01, 'x'}
	cases := []struct {
		name string
		p    Payload
		want []byte
	}{
		{"GOOSE", Payload{Type: PayloadGOOSE, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")}, []byte("IED1LD0/LLN0$GO$gcb1")},
		{"GOOSE, one length octet", Payload{Type: PayloadGOOSE, APDU: longGOOSE}, long},
		{"GOOSE, two length octets", Payload{Type: PayloadGOOSE, APDU: longerGOOSE}, longer},
		{"SV", Payload{Type: PayloadSV, APDU: svAPDU("MU01")}, []byte("MU01")},
		{"SV with security", Payload{Type: PayloadSV, APDU: svWithSecurity}, []byte("x")},
		{"GOOSE, other tag", Payload{Type: PayloadGOOSE, APDU: []byte{0x60, 0x00}}, nil},
		{"GOOSE, other first field", Payload{Type: PayloadGOOSE, APDU: []byte{0x61, 0x03, 0x81, 0x01, 0x05}}, nil},
		{"GOOSE, empty", Payload{Type: PayloadGOOSE}, nil},
		{"GOOSE, truncated one-octet length", Payload{Type: PayloadGOOSE, APDU: []byte{0x61, 0x81}}, nil},
		{"GOOSE, truncated two-octet length", Payload{Type: PayloadGOOSE, APDU: []byte{0x61, 0x82, 0x00}}, nil},
		{"GOOSE, indefinite length", Payload{Type: PayloadGOOSE, APDU: []byte{0x61, 0x80, 0x00, 0x00}}, nil},
		{"GOOSE, length past the end", Payload{Type: PayloadGOOSE, APDU: []byte{0x61, 0x05, 0x80}}, nil},
		{"SV, other tag", Payload{Type: PayloadSV, APDU: gooseAPDU("x")}, nil},
		{"SV, no seqASDU", Payload{Type: PayloadSV, APDU: []byte{0x60, 0x03, 0x80, 0x01, 0x01}}, nil},
		{"SV, truncated field", Payload{Type: PayloadSV, APDU: []byte{0x60, 0x02, 0x80, 0x05}}, nil},
		{"SV, seqASDU without ASDU", Payload{Type: PayloadSV, APDU: []byte{0x60, 0x04, 0xa2, 0x02, 0x80, 0x00}}, nil},
		{"other payload type", Payload{Type: 0x83, APDU: gooseAPDU("x")}, nil},
	}
	for _, c := range cases {
		if got := controlBlockRef(c.p); string(got) != string(c.want) || (got == nil) != (c.want == nil) {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

// streamOf tells payloads apart by type, APPID and control block
// reference, and by the order and number of payloads; the simulation
// bit and the rest of the APDU do not change the stream.
func TestStreamOf(t *testing.T) {
	g1 := Payload{Type: PayloadGOOSE, AppID: 1, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")}
	same := g1
	same.Simulation = true
	same.APDU = append(gooseAPDU("IED1LD0/LLN0$GO$gcb1"), 0x81, 0x01, 0x05) // timeAllowedToLive
	same.APDU[1] += 3
	if streamOf([]Payload{g1}) != streamOf([]Payload{same}) {
		t.Error("simulation bit or later fields changed the stream")
	}
	otherAppID, otherRef, otherType := g1, g1, g1
	otherAppID.AppID = 2
	otherRef.APDU = gooseAPDU("IED2LD0/LLN0$GO$gcb1")
	otherType.Type = PayloadSV
	seen := map[[32]byte]string{}
	for name, ps := range map[string][]Payload{
		"g1": {g1}, "APPID": {otherAppID}, "gocbRef": {otherRef}, "type": {otherType},
		"g1+APPID": {g1, otherAppID}, "APPID+g1": {otherAppID, g1}, "none": nil,
	} {
		id := streamOf(ps)
		if prev, ok := seen[id]; ok {
			t.Errorf("%s and %s share a stream", prev, name)
		}
		seen[id] = name
	}
}
