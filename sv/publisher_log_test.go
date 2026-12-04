// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// recordHandler counts WithAttrs calls and records the messages with
// the attributes given to WithAttrs.
type recordHandler struct {
	attrs   []slog.Attr
	withs   *atomic.Int32
	mu      *sync.Mutex
	records *[]string
}

func newRecordHandler() recordHandler {
	return recordHandler{withs: new(atomic.Int32), mu: new(sync.Mutex), records: new([]string)}
}

func (h recordHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h recordHandler) Handle(_ context.Context, r slog.Record) error {
	msg := r.Message
	for _, a := range h.attrs {
		msg += " " + a.String()
	}
	h.mu.Lock()
	*h.records = append(*h.records, msg)
	h.mu.Unlock()
	return nil
}
func (h recordHandler) WithAttrs(as []slog.Attr) slog.Handler {
	h.withs.Add(1)
	h.attrs = append(append([]slog.Attr(nil), h.attrs...), as...)
	return h
}
func (h recordHandler) WithGroup(string) slog.Handler { return h }

func (h recordHandler) logged(msg string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range *h.records {
		if r == msg {
			return true
		}
	}
	return false
}

// NewPublisher calls neither the logger's WithAttrs nor the Clock; the
// publisher's records carry its svID.
func TestPublisherLoggerOnFirstUse(t *testing.T) {
	h := newRecordHandler()
	var clocks atomic.Int32
	pc := pubConfig()
	pc.Logger = slog.New(h)
	pc.RefrTm = true
	pc.Clock = func() (time.Time, uint8) {
		clocks.Add(1)
		return time.Unix(0, 0), 0
	}
	p, err := NewPublisher(NewHub().NewPort(MAC{}), pc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	if n := h.withs.Load(); n != 0 {
		t.Errorf("NewPublisher called WithAttrs %d times", n)
	}
	if n := clocks.Load(); n != 0 {
		t.Errorf("NewPublisher called the Clock %d times", n)
	}
	p.SetSmpSynch(3)
	p.SetSmpSynch(255)
	if err := p.FlushObservations(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !h.logged("sv: reserved smpSynch value ignored (9-2 Table 14) svID=MU01") {
		t.Errorf("records %q", *h.records)
	}
	if n := h.withs.Load(); n != 1 {
		t.Errorf("WithAttrs called %d times, want 1", n)
	}
}

// A frame that cannot be encoded is counted and logged.
func TestPublisherEncodeErrorLogged(t *testing.T) {
	h := newRecordHandler()
	pc := pubConfig()
	pc.Logger = slog.New(h)
	pc.Source = func(_ SampleInfo, dst []byte) []byte { return append(dst, make([]byte, MaxPayload)...) }
	p, err := NewPublisher(NewHub().NewPort(MAC{}), pc)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); _ = p.Run(ctx) }()
	defer func() { cancel(); <-done; _ = p.Close() }()
	for p.State().SendErrors == 0 {
		if ctx.Err() != nil {
			t.Fatal("no encode error counted")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	h.mu.Lock()
	defer h.mu.Unlock()
	found := false
	for _, r := range *h.records {
		if len(r) >= len("sv: encode failed") && r[:len("sv: encode failed")] == "sv: encode failed" {
			found = true
		}
	}
	if !found {
		t.Errorf("records %q", *h.records)
	}
}
