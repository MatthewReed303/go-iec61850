// SPDX-License-Identifier: MIT

package rsession

import (
	"errors"
	"net/netip"
	"testing"
)

// overShare is Stats.KeyLookupsOverShare of tr.
func overShare(tr *Transport) uint64 { return tr.Stats().KeyLookupsOverShare }

// isOverShare reports whether err refuses an SPDU whose key ID was not
// looked up because its source held its share.
func isOverShare(err error) bool {
	return errors.Is(err, ErrUnknownKey) && errors.Is(err, errLookupOverShare)
}

// Config.KeyLookupsPerSource: zero is the default share, a positive value
// the share, and a negative one no share but the queue's (see also
// TestReceive_BlockingKeyLookupHoldsNoStream). A KeyRing is not bounded:
// it has no resolver.
func TestKeyLookupShare_Config(t *testing.T) {
	for _, tc := range []struct{ in, want int }{{0, DefaultKeyLookupsPerSource}, {1, 1}, {5, 5}, {-1, 0}} {
		if got := keyLookupShare(tc.in); got != tc.want {
			t.Errorf("KeyLookupsPerSource %d: share %d, want %d", tc.in, got, tc.want)
		}
	}
	tr := heldResolver(t, newMapProvider(), Config{KeyLookupsPerSource: 1})
	unknownFrom(t, tr, 100, "192.0.2.1:102")
	unknownFrom(t, tr, 101, "192.0.2.1:103")
	if waiting(tr) != 1 || overShare(tr) != 1 {
		t.Errorf("%d waiting, %d over the share; want 1, 1", waiting(tr), overShare(tr))
	}

	free := heldResolver(t, newMapProvider(), Config{KeyLookupsPerSource: -1})
	for i := range uint32(keyLookupQueue + 1) {
		unknownFrom(t, free, 100+i, "192.0.2.1:102")
	}
	if st := free.Stats(); waiting(free) != keyLookupQueue || st.KeyLookupsDropped != 1 || st.KeyLookupsOverShare != 0 {
		t.Errorf("%d waiting, %d dropped, %d over the share; want %d, 1, 0", waiting(free), st.KeyLookupsDropped, st.KeyLookupsOverShare, keyLookupQueue)
	}
}

// Verify without a Transport has no key cache and no share; with no key
// held by the cache and no source the lookup is queued as before.
func TestKeyLookupShare_NoSource(t *testing.T) {
	tr := heldResolver(t, newMapProvider(), Config{})
	if _, ok := tr.keyCache.LookupKey(100); ok || waiting(tr) != 1 {
		t.Fatalf("%d waiting, want 1", waiting(tr))
	}
	for i := range uint32(DefaultKeyLookupsPerSource + 1) {
		tr.keyCache.LookupKey(200 + i)
	}
	if waiting(tr) != DefaultKeyLookupsPerSource+2 || overShare(tr) != 0 {
		t.Errorf("%d waiting, %d over the share; want %d, 0", waiting(tr), overShare(tr), DefaultKeyLookupsPerSource+2)
	}
	if got := sourceOf(netip.Addr{}); got.IsValid() {
		t.Errorf("source of no address: %v", got)
	}
	if got := sourceOf(netip.MustParseAddr("fe80::1%eth0")); got.String() != "fe80::/64" {
		t.Errorf("source of a zoned address: %v", got)
	}
}
