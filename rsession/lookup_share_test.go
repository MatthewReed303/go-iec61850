// SPDX-License-Identifier: MIT

package rsession

import (
	"net/netip"
	"testing"
	"time"
)

// The share of the key IDs waiting for the resolver that the SPDUs of one
// source hold (Config.KeyLookupsPerSource, DefaultKeyLookupsPerSource):
// one IPv4 address, whatever the port, or one IPv6 /64. The resolver is
// held by a lookup that does not return, so that nothing leaves the
// queue while the tests fill it.

// holdingKey is the key ID whose lookup holds the resolver.
const holdingKey = 99

// heldResolver opens a transport over p whose resolver is held by the
// lookup of holdingKey, from an address of its own; the lookup returns
// when the test ends.
func heldResolver(t *testing.T, p *mapProvider, cfg Config) *Transport {
	t.Helper()
	p.blockID(holdingKey)
	cfg.Keys = p
	if cfg.Queue == 0 {
		cfg.Queue = 4096
	}
	tr := openWith(t, cfg)
	t.Cleanup(func() {
		close(p.release)
		_ = tr.Close()
		<-tr.resolver.done
	})
	tr.handle(spduUnder(t, testKey(holdingKey, MACHMACSHA256_128), 1), netip.MustParseAddrPort("198.51.100.99:102"))
	if id := <-p.entered; id != holdingKey {
		t.Fatalf("held by the lookup of %d, want %d", id, holdingKey)
	}
	return tr
}

// unknownFrom handles an SPDU under key id, which tr does not hold, from
// the address from.
func unknownFrom(t *testing.T, tr *Transport, id uint32, from string) {
	t.Helper()
	tr.handle(spduUnder(t, testKey(id, MACHMACSHA256_128), 1), netip.MustParseAddrPort(from))
}

// waiting is how many key IDs are queued for the resolver.
func waiting(tr *Transport) int { return len(tr.keyCache.requests) }

// One source, from any port, takes at most its share of the waiting key
// IDs while the resolver is held; its other key IDs are refused without
// a lookup, counted, and reported to OnReject off the receive goroutine.
// A key ID that is already waiting takes no further place, whoever sends
// it.
func TestKeyLookupShare_OneSource(t *testing.T) {
	rejected := make(chan error, 64)
	tr := heldResolver(t, newMapProvider(), Config{OnReject: func(_ netip.AddrPort, err error) { rejected <- err }})
	for i := range uint32(10) {
		unknownFrom(t, tr, 100+i, netip.AddrPortFrom(netip.MustParseAddr("192.0.2.1"), uint16(1000+i)).String())
	}
	if got := waiting(tr); got != DefaultKeyLookupsPerSource {
		t.Fatalf("%d key IDs of one source waiting, want %d", got, DefaultKeyLookupsPerSource)
	}
	// Key ID 100 is waiting: another source's SPDU under it takes no
	// place, and that source still has its whole share.
	unknownFrom(t, tr, 100, "192.0.2.3:102")
	unknownFrom(t, tr, 200, "192.0.2.3:102")
	unknownFrom(t, tr, 201, "192.0.2.3:102")
	unknownFrom(t, tr, 202, "192.0.2.3:102")
	if got := waiting(tr); got != 2*DefaultKeyLookupsPerSource {
		t.Fatalf("%d key IDs waiting, want %d", got, 2*DefaultKeyLookupsPerSource)
	}
	st := tr.Stats()
	if st.KeyLookupsDropped != 0 || overShare(tr) != 10-DefaultKeyLookupsPerSource+1 || st.UnknownKey != 1+10+4 {
		t.Errorf("KeyLookupsDropped %d, over the share %d, UnknownKey %d; want 0, %d, %d",
			st.KeyLookupsDropped, overShare(tr), st.UnknownKey, 10-DefaultKeyLookupsPerSource+1, 1+10+4)
	}
	over := 0
	for range 1 + 10 + 4 {
		select {
		case err := <-rejected:
			if isOverShare(err) {
				over++
			}
		case <-time.After(5 * time.Second):
			t.Fatal("refusals not reported")
		}
	}
	if over != 10-DefaultKeyLookupsPerSource+1 {
		t.Errorf("%d refusals reported as over the share, want %d", over, 10-DefaultKeyLookupsPerSource+1)
	}
}

// A source at its share leaves the key IDs of other sources to be looked
// up: a key the transport does not hold yet, under which a second source
// sends, verifies once the resolver goes on.
func TestKeyLookupShare_OtherSourceServed(t *testing.T) {
	legit := testKey(7, MACHMACSHA256_128)
	p := newMapProvider(legit)
	tr := heldResolver(t, p, Config{})
	for i := range uint32(3 * keyLookupQueue) {
		unknownFrom(t, tr, 1000+i, netip.AddrPortFrom(netip.MustParseAddr("192.0.2.1"), uint16(1000+i)).String())
	}
	resolved := make(chan struct{}, 64)
	tr.keyCache.resolved.Store(ptr(func() { resolved <- struct{}{} }))
	tr.handle(spduUnder(t, legit, 1), senderB) // refused, its key looked up
	if st := tr.Stats(); st.KeyLookupsDropped != 0 {
		t.Fatalf("KeyLookupsDropped %d: the second source's key ID was not queued", st.KeyLookupsDropped)
	}
	p.release <- struct{}{} // the held lookup returns
	deadline := time.After(5 * time.Second)
	for !holds(tr, legit.ID) {
		select {
		case <-resolved:
		case <-deadline:
			t.Fatal("the second source's key was not looked up")
		}
	}
	tr.handle(spduUnder(t, legit, 2), senderB)
	if st := tr.Stats(); st.Received != 1 {
		t.Errorf("Received %d of the second source, want 1", st.Received)
	}
}

// It takes 8 sources to fill the queue: 7 sources that each send more
// key IDs than their share leave room for the eighth's, and only then
// does a ninth source's key ID not fit.
func TestKeyLookupShare_EightSourcesFillQueue(t *testing.T) {
	tr := heldResolver(t, newMapProvider(), Config{})
	const sources = keyLookupQueue / DefaultKeyLookupsPerSource
	if sources != 8 {
		t.Fatalf("%d sources fill the queue", sources)
	}
	id := uint32(100)
	for n := 1; n < sources; n++ {
		for range DefaultKeyLookupsPerSource + 1 {
			unknownFrom(t, tr, id, netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, byte(n)}), 102).String())
			id++
		}
	}
	if got, want := waiting(tr), (sources-1)*DefaultKeyLookupsPerSource; got != want {
		t.Fatalf("%d key IDs of 7 sources waiting, want %d", got, want)
	}
	for range DefaultKeyLookupsPerSource {
		unknownFrom(t, tr, id, "192.0.2.8:102")
		id++
	}
	if st := tr.Stats(); waiting(tr) != keyLookupQueue || st.KeyLookupsDropped != 0 {
		t.Fatalf("%d waiting, %d dropped; want the queue of %d full, none dropped", waiting(tr), st.KeyLookupsDropped, keyLookupQueue)
	}
	unknownFrom(t, tr, id, "192.0.2.9:102")
	if st := tr.Stats(); st.KeyLookupsDropped != 1 || overShare(tr) != sources-1 {
		t.Errorf("KeyLookupsDropped %d, over the share %d; want 1, %d", st.KeyLookupsDropped, overShare(tr), sources-1)
	}
}

// IPv6 sources share by /64 prefix, and an IPv4-mapped IPv6 address is
// the IPv4 address.
func TestKeyLookupShare_SourcePrefix(t *testing.T) {
	tr := heldResolver(t, newMapProvider(), Config{})
	id := uint32(1000)
	for _, tc := range []struct {
		from  []string
		other string
	}{
		{[]string{"[2001:db8:0:1::1]:102", "[2001:db8:0:1::2]:103", "[2001:db8:0:1:ffff::3]:102"}, "[2001:db8:0:2::1]:102"},
		{[]string{"192.0.2.1:102", "[::ffff:192.0.2.1]:103", "192.0.2.1:104"}, "192.0.2.2:102"},
	} {
		before, over := waiting(tr), overShare(tr)
		for _, from := range tc.from {
			unknownFrom(t, tr, id, from)
			id++
		}
		if got := waiting(tr) - before; got != DefaultKeyLookupsPerSource {
			t.Errorf("%v: %d key IDs waiting, want %d", tc.from, got, DefaultKeyLookupsPerSource)
		}
		if got := overShare(tr) - over; got != 1 {
			t.Errorf("%v: %d over the share, want 1", tc.from, got)
		}
		unknownFrom(t, tr, id, tc.other)
		id++
		if got := waiting(tr) - before; got != DefaultKeyLookupsPerSource+1 {
			t.Errorf("%s: not queued as a source of its own", tc.other)
		}
	}
}

// holds reports whether tr holds key id.
func holds(tr *Transport, id uint32) bool {
	for _, h := range tr.keyCache.held() {
		if h == id {
			return true
		}
	}
	return false
}
