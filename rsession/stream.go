// SPDX-License-Identifier: MIT

package rsession

import (
	"crypto/sha256"
	"encoding/binary"
)

// The replay window of a [Transport] follows the authenticated stream,
// not the datagram's source address: a stream is identified by what the
// signature covers, the session identifier, the key ID and the payloads'
// stream identity (streamOf). An SPDU therefore maps to the same window
// whichever address it arrives from, and publishers that share a key
// keep apart by their APPIDs and control blocks.

// streamOf returns the stream identity of an SPDU's payloads: the
// SHA-256 of the type, APPID and control block reference of each
// payload, in order. It is a function of signed octets only.
func streamOf(ps []Payload) [sha256.Size]byte {
	var buf [256]byte
	b := buf[:0]
	for _, p := range ps {
		ref := controlBlockRef(p)
		b = append(b, byte(p.Type))
		b = binary.BigEndian.AppendUint16(b, p.AppID)
		b = binary.BigEndian.AppendUint16(b, u16(len(ref)))
		b = append(b, ref...)
	}
	return sha256.Sum256(b)
}

// BER tags of the start of a goosePdu (IEC 61850-8-1 Annex A) and of a
// savPdu (IEC 61850-9-2 clause 8.5).
const (
	berGoosePDU = 0x61 // goosePdu [APPLICATION 1]
	berGocbRef  = 0x80 // gocbRef [0] VisibleString, the first field
	berSavPDU   = 0x60 // savPdu [APPLICATION 0]
	berASDUSeq  = 0xa2 // seqASDU [2] SEQUENCE OF ASDU
	berASDU     = 0x30 // ASDU ::= SEQUENCE
	berSvID     = 0x80 // svID [0] VisibleString, the first field of an ASDU
)

// controlBlockRef returns the control block reference a payload's APDU
// carries: the gocbRef of a goosePdu, or the svID of the first ASDU of a
// savPdu. It returns nil for an APDU that does not begin as one; such
// payloads are told apart by their type and APPID only.
func controlBlockRef(p Payload) []byte {
	switch p.Type {
	case PayloadGOOSE:
		pdu, ok := berContent(p.APDU, berGoosePDU)
		if !ok {
			return nil
		}
		ref, _ := berContent(pdu, berGocbRef)
		return ref
	case PayloadSV:
		pdu, ok := berContent(p.APDU, berSavPDU)
		if !ok {
			return nil
		}
		for len(pdu) > 0 { // noASDU and security come before seqASDU
			tag, c, rest, ok := berNext(pdu)
			if !ok {
				return nil
			}
			if tag == berASDUSeq {
				asdu, ok := berContent(c, berASDU)
				if !ok {
					return nil
				}
				ref, _ := berContent(asdu, berSvID)
				return ref
			}
			pdu = rest
		}
	}
	return nil
}

// berContent returns the content of the BER element b begins with when
// its tag is tag.
func berContent(b []byte, tag byte) ([]byte, bool) {
	t, c, _, ok := berNext(b)
	if !ok || t != tag {
		return nil, false
	}
	return c, true
}

// berNext splits the BER element b begins with (a one-octet tag and a
// definite length of up to 2 length octets, which covers an APDU) into
// its tag, its content and the octets after it.
func berNext(b []byte) (tag byte, content, rest []byte, ok bool) {
	if len(b) < 2 {
		return 0, nil, nil, false
	}
	tag, n, b := b[0], int(b[1]), b[2:]
	switch n {
	case 0x81:
		if len(b) < 1 {
			return 0, nil, nil, false
		}
		n, b = int(b[0]), b[1:]
	case 0x82:
		if len(b) < 2 {
			return 0, nil, nil, false
		}
		n, b = int(binary.BigEndian.Uint16(b)), b[2:]
	default:
		if n&0x80 != 0 {
			return 0, nil, nil, false
		}
	}
	if n > len(b) {
		return 0, nil, nil, false
	}
	return tag, b[:n], b[n:], true
}
