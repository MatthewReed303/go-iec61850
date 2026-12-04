// SPDX-License-Identifier: MIT

package rsession

import (
	"context"
	"errors"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"
)

var (
	senderA = netip.MustParseAddrPort("192.0.2.1:102")
	senderB = netip.MustParseAddrPort("192.0.2.2:102")
	senderC = netip.MustParseAddrPort("198.51.100.7:102")
)

// openHandleOnly opens a transport on loopback that receives nothing from
// the network in these tests: datagrams are passed to handle directly,
// with the sender address of the test.
func openHandleOnly(t *testing.T, cfg Config) *Transport {
	t.Helper()
	ring, err := NewKeyRing(testKey(1, MACHMACSHA256_128))
	if err != nil {
		t.Fatal(err)
	}
	cfg.SI = SIGOOSE
	cfg.LocalAddr = netip.MustParseAddrPort("127.0.0.1:0")
	cfg.Keys = ring
	tr, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func signedSPDU(t *testing.T, number uint32) []byte {
	t.Helper()
	k := testKey(1, MACHMACSHA256_128)
	b, err := Encode(&SPDU{SI: SIGOOSE, Number: number, Payloads: []Payload{{Type: PayloadGOOSE, AppID: 1, APDU: tinyGOOSE}}}, &k)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// One verified SPDU, received from A, from A again and from B: which
// copies are delivered and how the others are counted, per option.
func TestHandle_SameSPDUFromSeveralSenders(t *testing.T) {
	cases := []struct {
		name       string
		allowed    []netip.Prefix
		single     bool
		from       []netip.AddrPort
		received   uint64
		replayed   uint64
		notAllowed uint64
		rejects    []error
	}{
		{
			name: "no option: one window per stream, whatever the address", from: []netip.AddrPort{senderA, senderA, senderB},
			received: 1, replayed: 2, rejects: []error{ErrReplay, ErrReplay},
		},
		{
			name: "AllowedSenders: B is not listed", allowed: []netip.Prefix{netip.MustParsePrefix("192.0.2.1/32")},
			from:     []netip.AddrPort{senderA, senderA, senderB},
			received: 1, replayed: 1, notAllowed: 1, rejects: []error{ErrReplay, ErrSenderNotAllowed},
		},
		{
			name: "AllowedSenders: B is listed", allowed: []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")},
			from:     []netip.AddrPort{senderA, senderA, senderB, senderC},
			received: 1, replayed: 2, notAllowed: 1, rejects: []error{ErrReplay, ErrReplay, ErrSenderNotAllowed},
		},
		{
			name: "SingleSenderPerKey", single: true, from: []netip.AddrPort{senderA, senderA, senderB},
			received: 1, replayed: 2, rejects: []error{ErrReplay, ErrReplay},
		},
		{
			name: "SingleSenderPerKey and AllowedSenders", single: true,
			allowed:  []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")},
			from:     []netip.AddrPort{senderA, senderA, senderB, senderC},
			received: 1, replayed: 2, notAllowed: 1, rejects: []error{ErrReplay, ErrReplay, ErrSenderNotAllowed},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			reported := make(chan error, len(c.from))
			tr := openHandleOnly(t, Config{
				AllowedSenders: c.allowed, SingleSenderPerKey: c.single,
				OnReject: func(_ netip.AddrPort, err error) { reported <- err },
			})
			b := signedSPDU(t, 42)
			for _, from := range c.from {
				tr.handle(b, from)
			}
			st := tr.Stats()
			if st.Received != c.received || st.Replayed != c.replayed || st.NotAllowed != c.notAllowed {
				t.Errorf("Received %d, Replayed %d, NotAllowed %d; want %d, %d, %d",
					st.Received, st.Replayed, st.NotAllowed, c.received, c.replayed, c.notAllowed)
			}
			// OnReject runs on the observer, in the order of the refusals,
			// whose number Stats has checked.
			for i, want := range c.rejects {
				if err := nextReport(t, reported); !errors.Is(err, want) {
					t.Errorf("OnReject %d: %v, want %v", i, err, want)
				}
			}
			if got := uint64(len(tr.queue)); got != c.received {
				t.Errorf("%d frames queued, want %d", got, c.received)
			}
		})
	}
}

// SingleSenderPerKey keeps one window per key whatever the payloads: a
// second publisher under the key, with its own APPID and numbering, is
// refused below the first one's window; without it, both are accepted.
func TestSingleSenderPerKey_OneWindowPerKey(t *testing.T) {
	key := testKey(1, MACHMACSHA256_128)
	p1 := Payload{Type: PayloadGOOSE, AppID: 1, APDU: gooseAPDU("IED1LD0/LLN0$GO$gcb1")}
	p2 := Payload{Type: PayloadGOOSE, AppID: 2, APDU: gooseAPDU("IED2LD0/LLN0$GO$gcb1")}
	for _, c := range []struct {
		single             bool
		received, replayed uint64
	}{{false, 4, 0}, {true, 2, 2}} {
		tr := openHandleOnly(t, Config{SingleSenderPerKey: c.single})
		tr.handle(spduOf(t, SIGOOSE, key, 1000, p1), senderA)
		tr.handle(spduOf(t, SIGOOSE, key, 1, p2), senderB)
		tr.handle(spduOf(t, SIGOOSE, key, 1001, p1), senderA)
		tr.handle(spduOf(t, SIGOOSE, key, 2, p2), senderB)
		if st := tr.Stats(); st.Received != c.received || st.Replayed != c.replayed {
			t.Errorf("SingleSenderPerKey %v: Received %d, Replayed %d; want %d, %d", c.single, st.Received, st.Replayed, c.received, c.replayed)
		}
	}
}

// A sender outside AllowedSenders is refused before verification: an
// SPDU that would not verify is counted as not allowed, not as an
// authentication failure.
func TestHandle_NotAllowedBeforeVerification(t *testing.T) {
	tr := openHandleOnly(t, Config{AllowedSenders: []netip.Prefix{netip.MustParsePrefix("192.0.2.1/32")}})
	b := signedSPDU(t, 1)
	b[len(b)-1] ^= 0xff // signature does not verify
	tr.handle(b, senderB)
	tr.handle([]byte{0x01}, senderB) // not an SPDU
	st := tr.Stats()
	if st.NotAllowed != 2 || st.AuthFailed != 0 || st.Malformed != 0 {
		t.Errorf("NotAllowed %d, AuthFailed %d, Malformed %d; want 2, 0, 0", st.NotAllowed, st.AuthFailed, st.Malformed)
	}
	tr.handle(b, senderA)
	if st := tr.Stats(); st.AuthFailed != 1 {
		t.Errorf("AuthFailed = %d for a listed sender, want 1", st.AuthFailed)
	}
}

// IPv4 senders, also given as IPv4-mapped IPv6 addresses, match IPv4
// prefixes and IPv4-mapped IPv6 prefixes alike.
func TestAllowedSenders_IPv4Mapped(t *testing.T) {
	mapped := netip.AddrPortFrom(netip.AddrFrom16(senderA.Addr().As16()), 102)
	for _, prefix := range []string{"192.0.2.0/24", "::ffff:192.0.2.0/120", "::ffff:192.0.2.1/128"} {
		tr := openHandleOnly(t, Config{AllowedSenders: []netip.Prefix{netip.MustParsePrefix(prefix)}})
		tr.handle(signedSPDU(t, 1), mapped)
		tr.handle(signedSPDU(t, 2), senderA)
		tr.handle(signedSPDU(t, 3), senderC)
		if st := tr.Stats(); st.Received != 2 || st.NotAllowed != 1 {
			t.Errorf("%s: Received %d, NotAllowed %d; want 2, 1", prefix, st.Received, st.NotAllowed)
		}
	}
	v6 := netip.MustParseAddrPort("[2001:db8::1]:102")
	tr := openHandleOnly(t, Config{AllowedSenders: []netip.Prefix{netip.MustParsePrefix("2001:db8::/32")}})
	tr.handle(signedSPDU(t, 1), v6)
	tr.handle(signedSPDU(t, 2), senderA)
	if st := tr.Stats(); st.Received != 1 || st.NotAllowed != 1 {
		t.Errorf("IPv6 prefix: Received %d, NotAllowed %d; want 1, 1", st.Received, st.NotAllowed)
	}
}

func TestAllowedSenders_Config(t *testing.T) {
	for _, p := range []netip.Prefix{{}, netip.MustParsePrefix("::ffff:0:0/95")} {
		_, err := Open(Config{SI: SIGOOSE, Insecure: true, LocalAddr: netip.MustParseAddrPort("127.0.0.1:0"), AllowedSenders: []netip.Prefix{p}})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("AllowedSenders %v: Open = %v, want ErrInvalidConfig", p, err)
		}
	}
}

// An OnReject that does not return normally is recovered on the
// observer: it is counted, the next refusal is reported, and the
// transport keeps receiving.
func TestOnReject_CallbackRecovered(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ring, err := NewKeyRing(testKey(1, MACHMACSHA256_128))
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	second := make(chan struct{})
	rx, err := Open(Config{
		SI: SIGOOSE, LocalAddr: netip.MustParseAddrPort("127.0.0.1:0"), Keys: ring,
		OnReject: func(netip.AddrPort, error) {
			if calls.Add(1) == 1 {
				panic("OnReject does not return normally")
			}
			close(second)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rx.Close() }()
	tx, err := Open(Config{SI: SIGOOSE, RemoteAddr: rx.LocalAddr(), Keys: ring})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Close() }()

	bad := signedSPDU(t, 5)
	bad[len(bad)-1] ^= 0xff
	if _, err := tx.conn.WriteToUDPAddrPort(bad, rx.LocalAddr()); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.conn.WriteToUDPAddrPort(signedSPDU(t, 6), rx.LocalAddr()); err != nil {
		t.Fatal(err)
	}
	if _, err := rx.Recv(ctx); err != nil {
		t.Fatalf("Recv after a recovered OnReject: %v", err)
	}
	if _, err := tx.conn.WriteToUDPAddrPort(bad, rx.LocalAddr()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-second:
	case <-ctx.Done():
		t.Fatal("the refusal after the recovered OnReject was not reported")
	}
	st := rx.Stats()
	if st.CallbacksRecovered != 1 || st.AuthFailed != 2 || st.Received != 1 {
		t.Errorf("CallbacksRecovered %d, AuthFailed %d, Received %d; want 1, 2, 1", st.CallbacksRecovered, st.AuthFailed, st.Received)
	}
}

type failingProvider struct{ *KeyRing }

func (failingProvider) LookupKey(uint32) (*Key, bool) { panic("LookupKey does not return normally") }

// A KeyProvider that does not return normally is recovered on the
// resolver: it is counted, the SPDU under the key ID it was asked for is
// refused as unknown, and the transport goes on.
func TestKeyProvider_CallbackRecovered(t *testing.T) {
	ring, err := NewKeyRing(testKey(1, MACHMACSHA256_128))
	if err != nil {
		t.Fatal(err)
	}
	tr, err := Open(Config{SI: SIGOOSE, LocalAddr: netip.MustParseAddrPort("127.0.0.1:0"), Keys: failingProvider{ring}, Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tr.Close() }()
	resolved := make(chan struct{}, 1)
	tr.keyCache.resolved.Store(ptr(func() { resolved <- struct{}{} }))
	tr.handle(signedSPDU(t, 1), senderA)
	<-resolved
	unsecured, err := Encode(&SPDU{SI: SIGOOSE, Number: 2, Payloads: []Payload{{Type: PayloadGOOSE, AppID: 1, APDU: tinyGOOSE}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tr.handle(unsecured, senderA)
	if st := tr.Stats(); st.CallbacksRecovered != 1 || st.UnknownKey != 1 || st.Received != 1 {
		t.Errorf("CallbacksRecovered %d, UnknownKey %d, Received %d; want 1, 1, 1", st.CallbacksRecovered, st.UnknownKey, st.Received)
	}
}
