// SPDX-License-Identifier: MIT

package macalg

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"hash"
	"os"
	"path/filepath"
	"testing"
)

// The test vectors are files under testdata, one per published source,
// each naming its source. A vector file for another algorithm or
// parameter set is added the same way and needs no new test code: the
// loaders below run every vector of every file that matches.

type hexBytes []byte

func (h *hexBytes) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := hex.DecodeString(s)
	*h = v
	return err
}

type hmacVector struct {
	Name   string   `json:"name"`
	Hash   string   `json:"hash"`
	Key    hexBytes `json:"key"`
	Data   hexBytes `json:"data"`
	TagLen int      `json:"tagLen"`
	Tag    hexBytes `json:"tag"`
}

type gmacVector struct {
	Name   string   `json:"name"`
	Key    hexBytes `json:"key"`
	IV     hexBytes `json:"iv"`
	AAD    hexBytes `json:"aad"`
	TagLen int      `json:"tagLen"`
	Tag    hexBytes `json:"tag"`
}

type vectorFile[V any] struct {
	Source    string `json:"source"`
	Algorithm string `json:"algorithm"`
	Vectors   []V    `json:"vectors"`
}

var hashes = map[string]func() hash.Hash{"SHA-256": sha256.New}

func loadVectors[V any](t *testing.T, algorithm string) map[string]vectorFile[V] {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("testdata", "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]vectorFile[V])
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		var f vectorFile[V]
		if err := json.Unmarshal(b, &f); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		if f.Algorithm != algorithm {
			continue
		}
		if f.Source == "" || len(f.Vectors) == 0 {
			t.Fatalf("%s: a vector file names its source and holds vectors", p)
		}
		out[p] = f
	}
	if len(out) == 0 {
		t.Fatalf("no %s vector files under testdata", algorithm)
	}
	return out
}

func TestHMACVectors(t *testing.T) {
	n := 0
	for path, f := range loadVectors[hmacVector](t, "HMAC (RFC 2104)") {
		for _, v := range f.Vectors {
			t.Run(filepath.Base(path)+"/"+v.Name, func(t *testing.T) {
				newHash, ok := hashes[v.Hash]
				if !ok {
					t.Fatalf("hash %q not mapped", v.Hash)
				}
				if len(v.Tag) != v.TagLen {
					t.Fatalf("vector tag has %d octets, tagLen %d", len(v.Tag), v.TagLen)
				}
				m, err := NewHMAC(newHash, v.Key, v.TagLen)
				if err != nil {
					t.Fatal(err)
				}
				checkHMAC(t, m, v.Data, v.Tag)
				// RFC 2104 section 5: a truncated tag is the leftmost
				// octets of the full one.
				for l := MinHMACTagSize; l < v.TagLen; l++ {
					mt, err := NewHMAC(newHash, v.Key, l)
					if err != nil {
						t.Fatal(err)
					}
					checkHMAC(t, mt, v.Data, v.Tag[:l])
				}
			})
			n++
		}
	}
	if n < 7 {
		t.Fatalf("%d HMAC vectors, want at least the 7 of RFC 4231", n)
	}
}

func checkHMAC(t *testing.T, m *HMAC, data, want []byte) {
	t.Helper()
	prefix := []byte{0xee}
	if got := m.Sum(prefix, data); !bytes.Equal(got[1:], want) || got[0] != 0xee {
		t.Fatalf("Sum = %x, want ee%x", got, want)
	}
	if !m.Verify(data, want) {
		t.Fatal("Verify refuses the vector's tag")
	}
	checkRefusals(t, want, func(tag []byte) bool { return m.Verify(data, tag) })
	if len(data) > 0 {
		d := bytes.Clone(data)
		d[len(d)-1] ^= 1
		if m.Verify(d, want) {
			t.Fatal("Verify accepts the tag for other data")
		}
	}
	if m.Verify(append(bytes.Clone(data), 0), want) {
		t.Fatal("Verify accepts the tag for longer data")
	}
}

// checkRefusals checks that verify refuses every single-bit change of
// tag, the tag without its last octet and the tag with one more.
func checkRefusals(t *testing.T, tag []byte, verify func([]byte) bool) {
	t.Helper()
	for i := range len(tag) * 8 {
		c := bytes.Clone(tag)
		c[i/8] ^= 1 << (i % 8)
		if verify(c) {
			t.Fatalf("Verify accepts the tag with bit %d flipped", i)
		}
	}
	if verify(tag[:len(tag)-1]) {
		t.Fatal("Verify accepts a shortened tag")
	}
	if verify(append(bytes.Clone(tag), 0)) {
		t.Fatal("Verify accepts a lengthened tag")
	}
	if verify(nil) {
		t.Fatal("Verify accepts an empty tag")
	}
}

func TestGMACVectors(t *testing.T) {
	n := 0
	for path, f := range loadVectors[gmacVector](t, "AES-GMAC (NIST SP 800-38D)") {
		for _, v := range f.Vectors {
			t.Run(filepath.Base(path)+"/"+v.Name, func(t *testing.T) {
				if len(v.Tag) != v.TagLen {
					t.Fatalf("vector tag has %d octets, tagLen %d", len(v.Tag), v.TagLen)
				}
				g, err := NewGMAC(v.Key, v.TagLen)
				if err != nil {
					t.Fatal(err)
				}
				if g.TagSize() != v.TagLen {
					t.Fatalf("TagSize = %d", g.TagSize())
				}
				got, err := g.Sum([]byte{0xee}, v.IV, v.AAD)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got[1:], v.Tag) || got[0] != 0xee {
					t.Fatalf("Sum = %x, want ee%x", got, v.Tag)
				}
				if !g.Verify(v.IV, v.AAD, v.Tag) {
					t.Fatal("Verify refuses the vector's tag")
				}
				checkRefusals(t, v.Tag, func(tag []byte) bool { return g.Verify(v.IV, v.AAD, tag) })
				iv := bytes.Clone(v.IV)
				iv[0] ^= 1
				if g.Verify(iv, v.AAD, v.Tag) {
					t.Fatal("Verify accepts the tag under another IV")
				}
				if g.Verify(append(bytes.Clone(v.IV), 0), v.AAD, v.Tag) {
					t.Fatal("Verify accepts an IV of another length")
				}
				if g.Verify(v.IV, append(bytes.Clone(v.AAD), 0), v.Tag) {
					t.Fatal("Verify accepts the tag for longer data")
				}
			})
			n++
		}
	}
	if n < 18 {
		t.Fatalf("%d GMAC vectors, want at least 18", n)
	}
}

func TestLoadVectorsSkipsOtherAlgorithms(t *testing.T) {
	for path := range loadVectors[gmacVector](t, "AES-GMAC (NIST SP 800-38D)") {
		if filepath.Base(path) == "rfc4231-hmac-sha256.json" {
			t.Fatal("an HMAC file loaded as GMAC vectors")
		}
	}
}
