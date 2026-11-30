// SPDX-License-Identifier: MIT

package rsession

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// TestKeyMACRFC4231 checks the signature of an SPDU against the
// HMAC-SHA-256 test vectors of RFC 4231 section 4 (the file the
// internal/macalg tests also run): MACHMACSHA256_256 must give the full
// result, and MACHMACSHA256_128 and MACHMACSHA256_80 its leftmost 16 and
// 10 octets (RFC 2104 section 5). Key.mac is called directly, so the
// short keys of the RFC (Key.validate requires MinKeySize) are covered.
func TestKeyMACRFC4231(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "internal", "macalg", "testdata", "rfc4231-hmac-sha256.json"))
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Vectors []struct {
			Name, Hash, Key, Data, Tag string
		}
	}
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	if len(f.Vectors) != 7 {
		t.Fatalf("%d vectors, want the 7 of RFC 4231", len(f.Vectors))
	}
	for _, v := range f.Vectors {
		t.Run(v.Name, func(t *testing.T) {
			if v.Hash != "SHA-256" {
				t.Fatalf("hash %q", v.Hash)
			}
			key, _ := hex.DecodeString(v.Key)
			data, _ := hex.DecodeString(v.Data)
			want, _ := hex.DecodeString(v.Tag)
			for _, alg := range []MACAlgorithm{MACHMACSHA256_80, MACHMACSHA256_128, MACHMACSHA256_256} {
				if alg.Size() > len(want) {
					continue // test case 5 publishes 128 bits only
				}
				k := &Key{ID: 1, Material: key, MAC: alg}
				if got := k.mac(data); !bytes.Equal(got, want[:alg.Size()]) {
					t.Errorf("%v: %x, want %x", alg, got, want[:alg.Size()])
				}
			}
		})
	}
}
