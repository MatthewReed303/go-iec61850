// SPDX-License-Identifier: MIT

// Package macalg holds message authentication primitives whose
// parameters are left to the caller: HMAC (RFC 2104) over a hash the
// caller chooses, truncated to a tag length the caller chooses, and
// AES-GMAC (NIST SP 800-38D, GCM without plaintext) with a tag length
// and an IV the caller chooses.
//
// It implements no protocol and no wire format. Which algorithm, tag
// length, key and IV construction a frame uses, and which octets the
// tag covers, belong to the protocol that calls it. In particular,
// layer-2 IEC 62351-6 security for GOOSE and SV is not implemented by
// this module (KNOWN_LIMITATIONS.md); the normative references of
// IEC 62351-6:2020 (clause 2) name RFC 2104 and NIST SP 800-38D, and
// nothing here states which parameters that standard uses.
//
// A value is deterministic (no clock, no randomness) and is not safe
// for concurrent use: it reuses its state so that [HMAC.Verify],
// [GMAC.Verify] and a Sum into a buffer with enough capacity do not
// allocate.
package macalg

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/subtle"
	"errors"
	"fmt"
	"hash"
	"slices"
)

// Errors returned by the constructors and [GMAC.Sum].
var (
	ErrKeySize = errors.New("macalg: invalid key size")
	ErrTagSize = errors.New("macalg: invalid tag size")
	ErrIVSize  = errors.New("macalg: invalid IV size")
)

// MinHMACTagSize is the shortest HMAC tag accepted, in octets: RFC 2104
// section 5 recommends not less than 80 bits. Its other recommendation,
// not less than half the hash output, is not enforced, because
// HMAC-SHA256 truncated to 80 bits is in use (IEC TR 61850-90-5 MAC
// algorithm 1, package rsession).
const MinHMACTagSize = 10

// HMAC computes and verifies truncated HMAC tags under one key.
type HMAC struct {
	mac     hash.Hash
	tagLen  int
	scratch []byte
}

// NewHMAC returns an HMAC over newHash keyed with key, whose tags are
// the leftmost tagLen octets of the HMAC output (RFC 2104 section 5).
// key must not be empty; tagLen must be between [MinHMACTagSize] and
// the hash output size. The key is not retained.
func NewHMAC(newHash func() hash.Hash, key []byte, tagLen int) (*HMAC, error) {
	if newHash == nil {
		return nil, errors.New("macalg: no hash function")
	}
	if len(key) == 0 {
		return nil, fmt.Errorf("%w: empty key", ErrKeySize)
	}
	m := hmac.New(newHash, key)
	if tagLen < MinHMACTagSize || tagLen > m.Size() {
		return nil, fmt.Errorf("%w: %d octets, want %d to %d", ErrTagSize, tagLen, MinHMACTagSize, m.Size())
	}
	return &HMAC{mac: m, tagLen: tagLen, scratch: make([]byte, 0, m.Size())}, nil
}

// TagSize returns the tag length in octets.
func (h *HMAC) TagSize() int { return h.tagLen }

// Sum appends the tag of data to dst and returns the result.
func (h *HMAC) Sum(dst, data []byte) []byte {
	return append(dst, h.tag(data)...)
}

// Verify reports whether tag is the tag of data, in time independent
// of the tag's content. A tag of another length is refused.
func (h *HMAC) Verify(data, tag []byte) bool {
	if len(tag) != h.tagLen {
		return false
	}
	return subtle.ConstantTimeCompare(h.tag(data), tag) == 1
}

func (h *HMAC) tag(data []byte) []byte {
	h.mac.Reset()
	h.mac.Write(data)
	h.scratch = h.mac.Sum(h.scratch[:0])
	return h.scratch[:h.tagLen]
}

// GMACIVSize is the only IV length accepted, in octets: the 96-bit IV
// that NIST SP 800-38D section 5.2.1.1 recommends. How an IV is built
// and kept unique under a key (section 8) is the caller's protocol.
const GMACIVSize = 12

// gmacTagSizes are the tag lengths of NIST SP 800-38D section 5.2.1.2,
// in octets (32 and 64 bits only under the constraints of Appendix C).
var gmacTagSizes = [...]int{16, 15, 14, 13, 12, 8, 4}

// GMAC computes and verifies AES-GMAC tags under one key: the GCM tag
// of the additional authenticated data with an empty plaintext (NIST
// SP 800-38D section 3), truncated to its leftmost octets (section 7.1
// step 6).
type GMAC struct {
	aead    cipher.AEAD
	tagLen  int
	scratch []byte
}

// NewGMAC returns an AES-GMAC keyed with key (16, 24 or 32 octets for
// AES-128, AES-192 or AES-256) whose tags have tagLen octets, one of
// 16, 15, 14, 13, 12, 8 and 4 (NIST SP 800-38D section 5.2.1.2).
func NewGMAC(key []byte, tagLen int) (*GMAC, error) {
	if !slices.Contains(gmacTagSizes[:], tagLen) {
		return nil, fmt.Errorf("%w: %d octets, want one of %v", ErrTagSize, tagLen, gmacTagSizes)
	}
	// aes.NewCipher refuses a key that is not 16, 24 or 32 octets;
	// cipher.NewGCM accepts every AES block.
	var aead cipher.AEAD
	block, err := aes.NewCipher(key)
	if err == nil {
		aead, err = cipher.NewGCM(block)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrKeySize, err)
	}
	return &GMAC{aead: aead, tagLen: tagLen, scratch: make([]byte, 0, aead.Overhead())}, nil
}

// TagSize returns the tag length in octets.
func (g *GMAC) TagSize() int { return g.tagLen }

// Sum appends the tag of aad under iv to dst and returns the result.
// It fails with [ErrIVSize] unless iv has [GMACIVSize] octets.
func (g *GMAC) Sum(dst, iv, aad []byte) ([]byte, error) {
	if len(iv) != GMACIVSize {
		return dst, fmt.Errorf("%w: %d octets, want %d", ErrIVSize, len(iv), GMACIVSize)
	}
	return append(dst, g.tag(iv, aad)...), nil
}

// Verify reports whether tag is the tag of aad under iv, in time
// independent of the tag's content. An IV or a tag of another length
// is refused.
func (g *GMAC) Verify(iv, aad, tag []byte) bool {
	if len(iv) != GMACIVSize || len(tag) != g.tagLen {
		return false
	}
	return subtle.ConstantTimeCompare(g.tag(iv, aad), tag) == 1
}

func (g *GMAC) tag(iv, aad []byte) []byte {
	g.scratch = g.aead.Seal(g.scratch[:0], iv, nil, aad)
	return g.scratch[:g.tagLen]
}
