// SPDX-License-Identifier: MIT

package rsession

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"testing"
	"time"
)

// The replay window follows the authenticated stream, not the source
// address: the stream is identified by the key ID, the APPID and the
// control block reference, which the signature covers.

// gooseAPDU returns a goosePdu that begins with gocbRef ref.
func gooseAPDU(ref string) []byte {
	return append([]byte{0x61, byte(2 + len(ref)), 0x80, byte(len(ref))}, ref...)
}

// svAPDU returns a savPdu with noASDU 1 and one ASDU that begins with
// svID id.
func svAPDU(id string) []byte {
	asdu := append([]byte{0x30, byte(2 + len(id)), 0x80, byte(len(id))}, id...)
	seq := append([]byte{0xa2, byte(len(asdu))}, asdu...)
	pdu := append([]byte{0x80, 0x01, 0x01}, seq...)
	return append([]byte{0x60, byte(len(pdu))}, pdu...)
}

// nextReport returns the next error reported to OnReject through ch, or
// fails the test when none arrives within 5 seconds.
func nextReport(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Error("no further refusal reported to OnReject")
		return nil
	}
}

// spduOf returns an SPDU numbered number that carries p, signed with key.
func spduOf(t *testing.T, si SessionID, key Key, number uint32, p Payload) []byte {
	t.Helper()
	b, err := Encode(&SPDU{SI: si, Number: number, Payloads: []Payload{p}}, &key)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// replayAddrs are source addresses other than senderA's that a copy of
// an SPDU may arrive from: another IPv4 address, another port of the
// same address, the same address mapped into IPv6, and an IPv6 address.
var replayAddrs = []netip.AddrPort{
	senderB,
	senderC,
	netip.AddrPortFrom(senderA.Addr(), 4102),
	netip.AddrPortFrom(netip.AddrFrom16(senderA.Addr().As16()), 102),
	netip.MustParseAddrPort("[2001:db8::7]:102"),
}

// A signed SPDU accepted once is refused when it arrives again from
// another source address, with a KeyRing and with an application
// KeyProvider, for GOOSE and SV, on a receiver with the default
// configuration.
func TestReplayWindow_RefusedFromNewSourceAddress(t *testing.T) {
	key := testKey(1, MACHMACSHA256_128)
	cases := []struct {
		name string
		si   SessionID
		p    Payload
		keys func() KeyProvider
	}{
		{"GOOSE, KeyRing", SIGOOSE, Payload{Type: PayloadGOOSE, AppID: 0x0001, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")}, func() KeyProvider {
			r, err := NewKeyRing(key)
			if err != nil {
				t.Fatal(err)
			}
			return r
		}},
		{"SV, KeyRing", SISV, Payload{Type: PayloadSV, AppID: 0x4001, APDU: svAPDU("IED1MU01")}, func() KeyProvider {
			r, err := NewKeyRing(key)
			if err != nil {
				t.Fatal(err)
			}
			return r
		}},
		{"GOOSE, KeyProvider", SIGOOSE, Payload{Type: PayloadGOOSE, AppID: 0x0001, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")}, func() KeyProvider {
			return newMapProvider(key)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			reported := make(chan error, 2*len(replayAddrs))
			tr, err := Open(Config{
				SI: c.si, LocalAddr: netip.MustParseAddrPort("127.0.0.1:0"), Keys: c.keys(),
				OnReject: func(_ netip.AddrPort, err error) { reported <- err },
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tr.Close() })
			if tr.keyCache != nil {
				// The first SPDU under the key is refused while the
				// resolver looks the key up.
				resolve(t, tr, spduOf(t, c.si, key, 1, c.p))
				_ = nextReport(t, reported)
			}
			b := spduOf(t, c.si, key, 42, c.p)
			tr.handle(b, senderA)
			for _, from := range replayAddrs {
				tr.handle(b, from)
			}
			st := tr.Stats()
			if st.Received != 1 || st.Replayed != uint64(len(replayAddrs)) {
				t.Errorf("Received %d, Replayed %d; want 1, %d", st.Received, st.Replayed, len(replayAddrs))
			}
			for range replayAddrs {
				if err := nextReport(t, reported); !errors.Is(err, ErrReplay) {
					t.Errorf("OnReject: %v, want ErrReplay", err)
				}
			}
		})
	}
}

// Many source addresses that send other streams under the same key,
// more of them than MaxSenders, and fresh SPDUs of the accepted stream,
// do not make the receiver forget the accepted stream's window: the
// accepted SPDU is still refused from its own address and from new
// ones.
func TestReplayWindow_RefusedAfterStreamPressure(t *testing.T) {
	key := testKey(1, MACHMACSHA256_128)
	for _, single := range []bool{false, true} {
		t.Run(fmt.Sprintf("SingleSenderPerKey %v", single), func(t *testing.T) {
			tr := openHandleOnly(t, Config{MaxSenders: 4, SingleSenderPerKey: single})
			accepted := Payload{Type: PayloadGOOSE, AppID: 1, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")}
			b := spduOf(t, SIGOOSE, key, 1000, accepted)
			tr.handle(b, senderA)
			// Pressure: 256 source addresses, each sending one SPDU of a
			// stream of its own (its own APPID and gocbRef) and one fresh
			// SPDU of the accepted stream.
			for i := range 256 {
				from := netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, byte(i >> 8), byte(i)}), 102)
				other := Payload{Type: PayloadGOOSE, AppID: uint16(0x100 + i), APDU: gooseAPDU(fmt.Sprintf("IED%dLD0/LLN0$GO$gcb1", i))}
				tr.handle(spduOf(t, SIGOOSE, key, uint32(i), other), from)
				tr.handle(spduOf(t, SIGOOSE, key, uint32(2000+i), accepted), from)
			}
			before := tr.Stats()
			replays := append([]netip.AddrPort{senderA}, replayAddrs...)
			for _, from := range replays {
				tr.handle(b, from)
			}
			after := tr.Stats()
			if after.Received != before.Received {
				t.Errorf("%d replays of an accepted SPDU delivered after the pressure", after.Received-before.Received)
			}
			if got := after.Replayed - before.Replayed; got != uint64(len(replays)) {
				t.Errorf("Replayed %d, want %d", got, len(replays))
			}
		})
	}
}

// Two publishers that share a group key, on one host or on two, with
// their own SPDU numbering, are both accepted, in the order sent, when
// their APPIDs differ, when their control blocks (gocbRef, svID) differ
// under one APPID, and for SV.
func TestReplayWindow_PublishersSharingKeyAccepted(t *testing.T) {
	key := testKey(1, MACHMACSHA256_128)
	hostA2 := netip.AddrPortFrom(senderA.Addr(), 4102)
	cases := []struct {
		name   string
		si     SessionID
		p1, p2 Payload
		from2  netip.AddrPort
	}{
		{"APPIDs differ, one host", SIGOOSE,
			Payload{Type: PayloadGOOSE, AppID: 1, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")},
			Payload{Type: PayloadGOOSE, AppID: 2, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")}, hostA2},
		{"gocbRefs differ under one APPID, one host", SIGOOSE,
			Payload{Type: PayloadGOOSE, AppID: 1, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")},
			Payload{Type: PayloadGOOSE, AppID: 1, APDU: gooseAPDU("IED2LD0/LLN0$GO$gcb1")}, hostA2},
		{"gocbRefs differ under one APPID, two hosts", SIGOOSE,
			Payload{Type: PayloadGOOSE, AppID: 1, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")},
			Payload{Type: PayloadGOOSE, AppID: 1, APDU: gooseAPDU("IED2LD0/LLN0$GO$gcb1")}, senderB},
		{"svIDs differ under one APPID, one host", SISV,
			Payload{Type: PayloadSV, AppID: 0x4000, APDU: svAPDU("IED1MU01")},
			Payload{Type: PayloadSV, AppID: 0x4000, APDU: svAPDU("IED2MU01")}, hostA2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ring, err := NewKeyRing(key)
			if err != nil {
				t.Fatal(err)
			}
			tr, err := Open(Config{SI: c.si, LocalAddr: netip.MustParseAddrPort("127.0.0.1:0"), Keys: ring, Queue: 64})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tr.Close() })
			// Publisher 1 numbers from 5000, publisher 2 from 0: far
			// below publisher 1's window.
			type sent struct {
				p    Payload
				from netip.AddrPort
			}
			var order []sent
			for i := range uint32(10) {
				tr.handle(spduOf(t, c.si, key, 5000+i, c.p1), senderA)
				order = append(order, sent{c.p1, senderA})
				tr.handle(spduOf(t, c.si, key, i, c.p2), c.from2)
				order = append(order, sent{c.p2, c.from2})
			}
			if st := tr.Stats(); st.Received != uint64(len(order)) || st.Replayed != 0 {
				t.Fatalf("Received %d, Replayed %d; want %d, 0", st.Received, st.Replayed, len(order))
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			for i, want := range order {
				f, from, err := tr.RecvFrom(ctx)
				if err != nil {
					t.Fatal(err)
				}
				appID := uint16(f[14])<<8 | uint16(f[15])
				apdu := f[22 : 22+len(want.p.APDU)]
				if from != want.from || appID != want.p.AppID || string(apdu) != string(want.p.APDU) {
					t.Fatalf("frame %d: APPID %#x from %v, want APPID %#x from %v", i, appID, from, want.p.AppID, want.from)
				}
			}
		})
	}
}
