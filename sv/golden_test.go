// SPDX-License-Identifier: MIT

package sv

import (
	"bytes"
	"encoding/hex"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The golden files under testdata/golden pin the octets of unsecured
// Sampled Values frames as this package encodes them, and what it
// decodes from them. They were written by v1.25.2. Any change to an
// existing golden is a wire change and needs a reason in the change that
// makes it: in particular, security added later must leave the frames
// of a publisher or subscriber without security configured octet for
// octet the same. -update-golden rewrites the files from the current
// encoder.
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
	// fullFrame carries Reserved1 = 1, Reserved2 = 0xbeef and a
	// security field: written verbatim, as the caller set them.
	unsecured := fullFrame()
	unsecured.Simulation = false
	unsecured.Reserved1, unsecured.Reserved2 = 0, 0
	unsecured.PDU.Security = nil
	unsecured.VLAN = nil
	return map[string]*Frame{
		"full-verbatim": fullFrame(),
		"unsecured":     unsecured,
		"minimal":       {Dst: testDst, AppID: 0x4001, PDU: PDU{ASDUs: []ASDU{{SvID: "x", Sample: []byte{1}}}}},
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
			if d.Simulation != f.Simulation || d.Reserved1 != f.Reserved1&^SimulationBit || d.Reserved2 != f.Reserved2 ||
				!bytes.Equal(d.PDU.Security, f.PDU.Security) {
				t.Fatalf("header: simulation %v reserved %#04x %#04x security %x", d.Simulation, d.Reserved1, d.Reserved2, d.PDU.Security)
			}
		})
	}
}

// TestGoldenDecodeIgnoresTrailingOctets pins that octets after the SV
// Length (Ethernet padding, or anything else a sender appends) are not
// decoded and do not change the result.
func TestGoldenDecodeIgnoresTrailingOctets(t *testing.T) {
	raw := readGolden(t, "encode-full-verbatim")
	want, err := Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := Encode(want)
	for _, tail := range [][]byte{{0}, {0xaa, 0xbb, 0xcc, 0xdd}, bytes.Repeat([]byte{0xff}, 64)} {
		got, err := Decode(append(bytes.Clone(raw), tail...))
		if err != nil {
			t.Fatalf("trailing %x: %v", tail, err)
		}
		if a, _ := Encode(got); !bytes.Equal(a, b) {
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

func (g *goldenTransport) HardwareAddr() MAC { return MAC{0x02, 0, 0, 0, 0, 0x98} }

// TestGoldenPublisher pins the frames a Publisher sends without security
// configured: 9-2LE samples, two ASDUs per frame with every optional
// field, then the same after a change of SmpSynch and simulation.
func TestGoldenPublisher(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	gm := [8]byte{8, 7, 6, 5, 4, 3, 2, 1}
	tr := &goldenTransport{}
	var s LESample
	for i := range s.Current {
		s.Current[i] = Point{Value: int32(1000 * (i + 1)), Q: QualityGood}
		s.Voltage[i] = Point{Value: -int32(230000 * (i + 1)), Q: QualityGood}
	}
	p, err := NewPublisher(tr, PublisherConfig{
		Dst: testDst, VLAN: &VLAN{Priority: 4, ID: 0x00b}, AppID: 0x4000,
		SvID: "IED1MU0101", DatSet: "IED1MU/LLN0$PhsMeas1", ConfRev: 1,
		SmpRate: 80, SmpMod: SmpPerPeriod, NoASDU: 2, SmpSynch: SmpSynchLocal,
		RefrTm: true, SendSmpRate: true, SendSmpMod: true, GmIdentity: &gm,
		Layout: LELayout, Sample: s.Append(nil), TimeQuality: 0x0a,
		Now: func() time.Time { return t0 },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	if err := p.sendFrame(t0, 0); err != nil {
		t.Fatal(err)
	}
	if err := p.sendFrame(t0, 2); err != nil {
		t.Fatal(err)
	}
	p.SetSmpSynch(SmpSynchGlobal)
	p.SetSimulation(true)
	if err := p.sendFrame(t0, 4); err != nil {
		t.Fatal(err)
	}
	if len(tr.frames) != 3 {
		t.Fatalf("%d frames sent, want 3", len(tr.frames))
	}
	for i, fr := range tr.frames {
		checkGolden(t, "publisher-"+string(rune('1'+i)), fr)
		d, err := Decode(fr)
		if err != nil {
			t.Fatalf("frame %d: %v", i+1, err)
		}
		checkUnsecured(t, fr, d.Reserved1, d.Reserved2, d.PDU.Security)
	}
}

// checkUnsecured checks what IEC 61850-9-2:2011 5.3.3.4.4 and 5.3.3.4.5
// require of a frame sent without security: the reserved security bits
// of Reserved 1 and Reserved 2 are 0. It also checks that the savPdu
// carries no security field and that the frame ends at Length (or is
// padded to the 60-octet Ethernet minimum).
func checkUnsecured(t *testing.T, fr []byte, reserved1, reserved2 uint16, security []byte) {
	t.Helper()
	if reserved1 != 0 || reserved2 != 0 || security != nil {
		t.Fatalf("Reserved 1 %#04x, Reserved 2 %#04x, security %x; want none without security", reserved1, reserved2, security)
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
