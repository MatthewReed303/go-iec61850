// SPDX-License-Identifier: MIT

package macalg

import (
	"bytes"
	"crypto/sha256"
	"crypto/sha512"
	"errors"
	"hash"
	"testing"
)

func TestNewHMACErrors(t *testing.T) {
	key := bytes.Repeat([]byte{1}, 16)
	for _, c := range []struct {
		name    string
		newHash func() hash.Hash
		key     []byte
		tagLen  int
		want    error
	}{
		{"no hash", nil, key, 16, nil},
		{"empty key", sha256.New, nil, 16, ErrKeySize},
		{"tag below 80 bits", sha256.New, key, MinHMACTagSize - 1, ErrTagSize},
		{"tag zero", sha256.New, key, 0, ErrTagSize},
		{"tag longer than the hash", sha256.New, key, sha256.Size + 1, ErrTagSize},
	} {
		t.Run(c.name, func(t *testing.T) {
			m, err := NewHMAC(c.newHash, c.key, c.tagLen)
			if err == nil || m != nil {
				t.Fatalf("NewHMAC = %v, %v; want an error", m, err)
			}
			if c.want != nil && !errors.Is(err, c.want) {
				t.Fatalf("err = %v, want %v", err, c.want)
			}
		})
	}
	for _, l := range []int{MinHMACTagSize, 16, sha256.Size} {
		m, err := NewHMAC(sha256.New, key, l)
		if err != nil || m.TagSize() != l {
			t.Fatalf("NewHMAC(tagLen %d) = %v, %v", l, m, err)
		}
	}
	// The hash is a parameter: SHA-512 allows 64-octet tags.
	if m, err := NewHMAC(sha512.New, key, sha512.Size); err != nil || len(m.Sum(nil, nil)) != sha512.Size {
		t.Fatalf("NewHMAC(SHA-512) = %v, %v", m, err)
	}
}

func TestNewHMACDoesNotRetainKey(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	m, err := NewHMAC(sha256.New, key, 32)
	if err != nil {
		t.Fatal(err)
	}
	want := m.Sum(nil, []byte("data"))
	clear(key)
	if got := m.Sum(nil, []byte("data")); !bytes.Equal(got, want) {
		t.Fatal("the tag changed after the caller's key was cleared")
	}
}

func TestNewGMACErrors(t *testing.T) {
	for _, c := range []struct {
		name   string
		key    int
		tagLen int
		want   error
	}{
		{"empty key", 0, 16, ErrKeySize},
		{"15-octet key", 15, 16, ErrKeySize},
		{"33-octet key", 33, 16, ErrKeySize},
		{"tag 17", 16, 17, ErrTagSize},
		{"tag 11", 16, 11, ErrTagSize},
		{"tag 0", 16, 0, ErrTagSize},
		{"tag 9", 32, 9, ErrTagSize},
	} {
		t.Run(c.name, func(t *testing.T) {
			g, err := NewGMAC(make([]byte, c.key), c.tagLen)
			if !errors.Is(err, c.want) || g != nil {
				t.Fatalf("NewGMAC = %v, %v; want %v", g, err, c.want)
			}
		})
	}
	for _, k := range []int{16, 24, 32} {
		for _, l := range gmacTagSizes {
			if g, err := NewGMAC(make([]byte, k), l); err != nil || g.TagSize() != l {
				t.Fatalf("NewGMAC(%d, %d) = %v, %v", k, l, g, err)
			}
		}
	}
}

func TestGMACSumIVSize(t *testing.T) {
	g, err := NewGMAC(make([]byte, 16), 16)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{0, 8, 11, 13, 16} {
		dst := []byte{1}
		got, err := g.Sum(dst, make([]byte, n), nil)
		if !errors.Is(err, ErrIVSize) || !bytes.Equal(got, dst) {
			t.Fatalf("Sum(IV %d octets) = %x, %v; want dst unchanged and ErrIVSize", n, got, err)
		}
		if g.Verify(make([]byte, n), nil, make([]byte, 16)) {
			t.Fatalf("Verify accepts an IV of %d octets", n)
		}
	}
}

// TestDeterministic: the same input gives the same tag on a fresh value
// and on a reused one, whatever was computed in between.
func TestDeterministic(t *testing.T) {
	key := bytes.Repeat([]byte{3}, 32)
	iv := bytes.Repeat([]byte{4}, GMACIVSize)
	h1, _ := NewHMAC(sha256.New, key, 16)
	h2, _ := NewHMAC(sha256.New, key, 16)
	g1, _ := NewGMAC(key, 8)
	g2, _ := NewGMAC(key, 8)
	a := h1.Sum(nil, []byte("a"))
	ga, _ := g1.Sum(nil, iv, []byte("a"))
	h1.Sum(nil, bytes.Repeat([]byte("b"), 1000))
	_, _ = g1.Sum(nil, iv, bytes.Repeat([]byte("b"), 1000))
	if !bytes.Equal(h1.Sum(nil, []byte("a")), a) || !bytes.Equal(h2.Sum(nil, []byte("a")), a) {
		t.Fatal("HMAC tag depends on earlier use")
	}
	gb, _ := g1.Sum(nil, iv, []byte("a"))
	gc, _ := g2.Sum(nil, iv, []byte("a"))
	if !bytes.Equal(gb, ga) || !bytes.Equal(gc, ga) {
		t.Fatal("GMAC tag depends on earlier use")
	}
}

// TestAllocationBudget pins the allocation budget of the per-frame
// operations: none for Verify, none for Sum into a buffer with room.
func TestAllocationBudget(t *testing.T) {
	key := bytes.Repeat([]byte{5}, 16)
	iv := make([]byte, GMACIVSize)
	data := bytes.Repeat([]byte{6}, 300)
	h, _ := NewHMAC(sha256.New, key, 10)
	g, _ := NewGMAC(key, 16)
	htag := h.Sum(nil, data)
	gtag, _ := g.Sum(nil, iv, data)
	dst := make([]byte, 0, 64)
	for name, f := range map[string]func(){
		"HMAC.Verify": func() { h.Verify(data, htag) },
		"HMAC.Sum":    func() { h.Sum(dst[:0], data) },
		"GMAC.Verify": func() { g.Verify(iv, data, gtag) },
		"GMAC.Sum":    func() { _, _ = g.Sum(dst[:0], iv, data) },
	} {
		if n := testing.AllocsPerRun(100, f); n != 0 {
			t.Errorf("%s: %v allocations per run, want 0", name, n)
		}
	}
}

func FuzzHMAC(f *testing.F) {
	f.Add([]byte("key material 16o"), []byte("data"), 10, uint(0))
	f.Add([]byte{1}, []byte{}, 32, uint(255))
	f.Fuzz(func(t *testing.T, key, data []byte, tagLen int, bit uint) {
		m, err := NewHMAC(sha256.New, key, tagLen)
		if err != nil {
			if !errors.Is(err, ErrKeySize) && !errors.Is(err, ErrTagSize) {
				t.Fatalf("unexpected error %v", err)
			}
			return
		}
		tag := m.Sum(nil, data)
		if len(tag) != tagLen || !m.Verify(data, tag) {
			t.Fatalf("Verify(Sum) = false, tag %x", tag)
		}
		tag[(bit/8)%uint(len(tag))] ^= 1 << (bit % 8)
		if m.Verify(data, tag) {
			t.Fatal("Verify accepts a changed tag")
		}
	})
}

func FuzzGMAC(f *testing.F) {
	f.Add(make([]byte, 16), make([]byte, GMACIVSize), []byte("aad"), 16, uint(0))
	f.Add(make([]byte, 32), make([]byte, 7), []byte{}, 4, uint(31))
	f.Fuzz(func(t *testing.T, key, iv, aad []byte, tagLen int, bit uint) {
		g, err := NewGMAC(key, tagLen)
		if err != nil {
			if !errors.Is(err, ErrKeySize) && !errors.Is(err, ErrTagSize) {
				t.Fatalf("unexpected error %v", err)
			}
			return
		}
		tag, err := g.Sum(nil, iv, aad)
		if err != nil {
			if !errors.Is(err, ErrIVSize) || len(iv) == GMACIVSize {
				t.Fatalf("Sum: %v", err)
			}
			return
		}
		if len(tag) != tagLen || !g.Verify(iv, aad, tag) {
			t.Fatalf("Verify(Sum) = false, tag %x", tag)
		}
		tag[(bit/8)%uint(len(tag))] ^= 1 << (bit % 8)
		if g.Verify(iv, aad, tag) {
			t.Fatal("Verify accepts a changed tag")
		}
	})
}
