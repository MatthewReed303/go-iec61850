// SPDX-License-Identifier: MIT

package goose

import (
	"bytes"
	"encoding/hex"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
)

// The golden files under testdata/golden pin the octets of unsecured
// GOOSE frames as this package encodes them, and what it decodes from
// them. They were written by v1.25.2. Any change to an existing golden
// is a wire change and needs a reason in the change that makes it: in
// particular, security added later must leave the frames of a publisher
// or subscriber without security configured octet for octet the same.
// -update-golden rewrites the files from the current encoder.
var updateGolden = flag.Bool("update-golden", false, "rewrite testdata/golden from the current encoder")

func checkGolden(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", "golden", name+".hex")
	if *updateGolden {
		var b strings.Builder
		for s := hex.EncodeToString(got); len(s) > 0; {
			n := min(len(s), 64)
			b.WriteString(s[:n] + "\n")
			s = s[n:]
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want := readGolden(t, name)
	if !bytes.Equal(got, want) {
		t.Fatalf("%s: frame differs from the golden file\n got %x\nwant %x", name, got, want)
	}
}

func readGolden(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "golden", name+".hex"))
	if err != nil {
		t.Fatal(err)
	}
	want, err := hex.DecodeString(strings.Join(strings.Fields(string(b)), ""))
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return want
}

func goldenFrames() map[string]*Frame {
	minimal := &Frame{
		Dst:   MAC{0x01, 0x0c, 0xcd, 0x01, 0x00, 0x01},
		Src:   MAC{0x00, 0x11, 0x22, 0x33, 0x44, 0x55},
		AppID: 0x0001,
		PDU: PDU{
			GocbRef: "A", TimeAllowedToLive: 200, DatSet: "B", GoID: "C",
			T: time.Unix(0, 0).UTC(), StNum: 1, SqNum: 2, ConfRev: 3,
			AllData: []*mms.Value{mms.NewBoolean(true)},
		},
	}
	flags := testFrame()
	flags.Simulation = true
	flags.PDU.Test = true
	flags.PDU.NdsCom = true
	flags.PDU.StNum, flags.PDU.SqNum = 0xfffffffe, 0x01020304
	// Reserved1 (apart from the simulation bit) and Reserved2 are
	// written verbatim; IEC 62351-6 would give them a meaning, and a
	// frame without security configured must keep carrying what the
	// caller set.
	reserved := testFrame()
	reserved.VLAN = nil
	reserved.Reserved1, reserved.Reserved2 = 0x0123, 0xbeef
	return map[string]*Frame{
		"minimal":           minimal,
		"vlan-all-types":    testFrame(),
		"flags":             flags,
		"reserved-verbatim": reserved,
		"padded":            {Dst: Broadcast, PDU: PDU{GocbRef: "g", DatSet: "d", T: time.Unix(0, 0)}},
	}
}

// TestGoldenEncode: Encode gives the golden octets, and Decode of them
// gives a frame that encodes to the same octets.
func TestGoldenEncode(t *testing.T) {
	for name, f := range goldenFrames() {
		t.Run(name, func(t *testing.T) {
			got, err := Encode(f)
			if err != nil {
				t.Fatal(err)
			}
			checkGolden(t, "encode-"+name, got)
			d, err := Decode(got)
			if err != nil {
				t.Fatal(err)
			}
			again, err := Encode(d)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(again, got) {
				t.Fatalf("decode and encode differs\n got %x\nwant %x", again, got)
			}
			if d.Simulation != f.Simulation || d.Reserved1 != f.Reserved1&^SimulationBit || d.Reserved2 != f.Reserved2 {
				t.Fatalf("header: simulation %v reserved %#04x %#04x", d.Simulation, d.Reserved1, d.Reserved2)
			}
		})
	}
}

// TestGoldenEncodeFixedLength pins the IEC 61850-8-1 Annex A.3
// fixed-length encoding.
func TestGoldenEncodeFixedLength(t *testing.T) {
	f := goldenFrames()["minimal"]
	f.PDU.AllData = []*mms.Value{mms.NewBoolean(true), mms.NewInteger(-2), mms.NewFloat(0.5)}
	types := []mms.TypeSpec{
		{Type: mms.ValueTypeBoolean},
		{Type: mms.ValueTypeInteger, Size: 32},
		{Type: mms.ValueTypeFloat, FormatWidth: 32, ExponentWidth: 8},
	}
	got, err := EncodeFixedLength(f, types)
	if err != nil {
		t.Fatal(err)
	}
	checkGolden(t, "encode-fixed-length", got)
	if _, err := Decode(got); err != nil {
		t.Fatal(err)
	}
}

// TestGoldenDecodeIgnoresTrailingOctets pins that octets after the
// GOOSE Length (Ethernet padding, or anything else a sender appends)
// are not decoded and do not change the result.
func TestGoldenDecodeIgnoresTrailingOctets(t *testing.T) {
	raw := readGolden(t, "encode-reserved-verbatim")
	want, err := Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, tail := range [][]byte{{0}, {0xaa, 0xbb, 0xcc, 0xdd}, bytes.Repeat([]byte{0xff}, 64)} {
		got, err := Decode(append(bytes.Clone(raw), tail...))
		if err != nil {
			t.Fatalf("trailing %x: %v", tail, err)
		}
		a, _ := Encode(got)
		b, _ := Encode(want)
		if !bytes.Equal(a, b) {
			t.Fatalf("trailing %x changes the decoded frame", tail)
		}
	}
}

// goldenTransport records every frame sent.
type goldenTransport struct {
	Transport
	frames [][]byte
}

func (g *goldenTransport) Send(b []byte) error {
	g.frames = append(g.frames, bytes.Clone(b))
	return nil
}

func (g *goldenTransport) HardwareAddr() MAC { return MAC{0x02, 0, 0, 0, 0, 0x99} }

// TestGoldenPublisher pins the frames a Publisher sends without security
// configured: a new state, its first retransmission, the next state and
// a change of flags, with and without the fixed-length encoding.
func TestGoldenPublisher(t *testing.T) {
	for _, fixed := range []bool{false, true} {
		name := "publisher"
		if fixed {
			name = "publisher-fixed-length"
		}
		t.Run(name, func(t *testing.T) {
			// In a synctest bubble the host clock advances only with
			// time.Sleep, so T (the Clock's reading advanced by it) is
			// exact.
			synctest.Test(t, func(t *testing.T) {
				now := time.Date(2026, 1, 2, 3, 4, 5, 250_000_000, time.UTC)
				tr := &goldenTransport{}
				cfg := PublisherConfig{
					Dst:     MAC{0x01, 0x0c, 0xcd, 0x01, 0x00, 0x07},
					VLAN:    &VLAN{Priority: 4, ID: 0x00a},
					AppID:   0x3001,
					GocbRef: "IED1LD0/LLN0$GO$gcb1",
					DatSet:  "IED1LD0/LLN0$ds1",
					GoID:    "gcb1",
					ConfRev: 7,
					MinTime: 4 * time.Millisecond,
					MaxTime: time.Second,
					Clock:   func() (time.Time, uint8) { return now, DefaultTimeQuality },
				}
				if fixed {
					cfg.FixedOffs = true
					cfg.MemberTypes = []mms.TypeSpec{{Type: mms.ValueTypeBoolean}, {Type: mms.ValueTypeInteger, Size: 32}}
				}
				p, err := NewPublisher(tr, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = p.Close() }()
				if err := p.Publish([]*mms.Value{mms.NewBoolean(false), mms.NewInteger(10)}); err != nil {
					t.Fatal(err)
				}
				time.Sleep(4 * time.Millisecond)
				p.retransmit(time.Now())
				time.Sleep(time.Millisecond)
				if err := p.Publish([]*mms.Value{mms.NewBoolean(true), mms.NewInteger(-10)}); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Millisecond)
				if err := p.SetFlags(true, true, false); err != nil {
					t.Fatal(err)
				}
				synctest.Wait() // the sender goroutine has sent the queued frames
				if len(tr.frames) != 4 {
					t.Fatalf("%d frames sent, want 4", len(tr.frames))
				}
				for i, fr := range tr.frames {
					checkGolden(t, name+"-"+string(rune('1'+i)), fr)
					d, err := Decode(fr)
					if err != nil {
						t.Fatalf("frame %d: %v", i+1, err)
					}
					checkUnsecured(t, fr, d.Reserved1, d.Reserved2)
				}
			})
		})
	}
}

// checkUnsecured checks what IEC 61850-8-1:2011 Annex C (Figure C.1,
// Figure C.5 and the text after it) requires of a frame sent without
// security: the reserved security bits of Reserved 1 and Reserved 2
// are 0, and no extension field follows the APDU (the frame ends at
// Length, or is padded to the 60-octet Ethernet minimum).
func checkUnsecured(t *testing.T, fr []byte, reserved1, reserved2 uint16) {
	t.Helper()
	if reserved1 != 0 || reserved2 != 0 {
		t.Fatalf("Reserved 1 %#04x, Reserved 2 %#04x; want 0 without security", reserved1, reserved2)
	}
	off := 14
	if fr[12] == 0x81 && fr[13] == 0x00 {
		off = 18
	}
	end := off + (int(fr[off+2])<<8 | int(fr[off+3]))
	if len(fr) != end && (end >= 60 || len(fr) != 60) {
		t.Fatalf("frame of %d octets, Length ends it at %d", len(fr), end)
	}
}
