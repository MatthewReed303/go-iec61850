// SPDX-License-Identifier: MIT

package goose

import (
	"encoding/binary"
	"log/slog"
	"testing"
)

// benchMetrics is an application Metrics that does nothing.
type benchMetrics struct{ NopMetrics }

// discardTransport is a transport that drops every frame.
type discardTransport struct{ Transport }

func (discardTransport) Send([]byte) error { return nil }

// BenchmarkObservedSubscriber measures the receive path of one stream
// with a Metrics and a Logger set: one op is one frame (one FrameReceived
// call). The Metrics calls are queued since v1.32.0.
func BenchmarkObservedSubscriber(b *testing.B) {
	frame := benchFrame(b, 0, 4, 1, sqNumBase)
	off := sqNumOffset(b, frame)
	s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{Metrics: benchMetrics{}, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if _, err := s.Subscribe(SubscriptionConfig{OnlyStateChanges: true}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.BigEndian.PutUint32(frame[off:], sqNumBase+uint32(i))
		s.HandleFrame(frame)
	}
}

// BenchmarkObservedPublisher measures a state change with a Metrics and
// a Logger set: one op is one Publish and its frame.
func BenchmarkObservedPublisher(b *testing.B) {
	cfg := pubConfig()
	cfg.Metrics = benchMetrics{}
	cfg.Logger = slog.New(slog.DiscardHandler)
	p, err := NewPublisher(discardTransport{NewHub().NewPort(MAC{})}, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.Publish(cfg.Values); err != nil {
			b.Fatal(err)
		}
	}
}
