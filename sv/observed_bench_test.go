// SPDX-License-Identifier: MIT

package sv

import (
	"log/slog"
	"testing"
	"time"
)

// benchMetrics is an application Metrics that does nothing.
type benchMetrics struct{ NopMetrics }

// BenchmarkObservedSubscriber measures the receive path of one 4 kHz
// stream with a Metrics and a Logger set: one op is one frame (one
// ASDUReceived call). The Metrics calls are queued since v1.32.0.
func BenchmarkObservedSubscriber(b *testing.B) {
	frames := make([][]byte, 4000)
	for c := range frames {
		f := &Frame{Dst: testDst, Src: testSrc, AppID: 0x4000}
		f.PDU.ASDUs = []ASDU{{SvID: "MU01", SmpCnt: uint16(c), ConfRev: 1, SmpSynch: 1, Sample: leSample(int32(c))}}
		frames[c], _ = Encode(f)
	}
	s, err := NewSubscriber(nil, SubscriberConfig{Metrics: benchMetrics{}, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if _, err := s.Subscribe(SubscriptionConfig{Layout: LELayout, SmpCntWrap: 4000}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.HandleFrame(frames[i%4000])
	}
}

// BenchmarkObservedPublisherFrame measures one paced frame with a
// Metrics and a Logger set: sample copy, encode, send and FrameSent.
func BenchmarkObservedPublisherFrame(b *testing.B) {
	cfg := pubConfig()
	cfg.Metrics = benchMetrics{}
	cfg.Logger = slog.New(slog.DiscardHandler)
	p, err := NewPublisher(discard{}, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	t0 := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.sendFrame(t0, uint64(i)); err != nil {
			b.Fatal(err)
		}
	}
}
