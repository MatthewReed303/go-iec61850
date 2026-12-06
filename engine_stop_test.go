// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-iec61850/goose"
	"github.com/otfabric/go-iec61850/sv"
	"github.com/otfabric/go-mms"
)

type gatedSVTransport struct {
	sv.Transport
	g *hookGate
}

func (t gatedSVTransport) Send(b []byte) error {
	t.g.pass()
	return t.Transport.Send(b)
}

// C11 (N1): an SV transport that does not return holds Close only within
// its bound: close stops waiting for the SV publishers when its context
// ends, counts and logs it once and returns the context's error (before
// v1.32.0 Close waited for the publisher without a bound; before v1.36.0
// it was logged only).
func TestServerClose_BlockedSVTransportBounded(t *testing.T) {
	g := newHookGate()
	defer g.open()
	h := newHookServer(t, "sv/testdata/mu-9-2le.icd", "MUIED")
	var mu sync.Mutex
	var logged strings.Builder
	h.srv.logger = slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return logged.Write(p)
	}), nil))
	g.armed.Store(true)
	if _, err := h.srv.EnableSV(SVOptions{Transport: gatedSVTransport{Transport: sv.NewHub().NewPort(sv.MAC{}), g: g}}); err != nil {
		t.Fatal(err)
	}
	g.waitEntered(t)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := h.srv.close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("close with an SV transport held = %v, want context.DeadlineExceeded", err)
	}
	mu.Lock()
	out := logged.String()
	mu.Unlock()
	if strings.Count(out, "SV publisher closed without waiting for its Transport or Source") != 1 {
		t.Errorf("log lacks one record of the abandoned SV publisher:\n%s", out)
	}
	if st := h.srv.Stats(); st.PublisherCallsAbandoned != 1 || st.PublisherCallsAbandonedRunning != 1 {
		t.Errorf("PublisherCallsAbandoned = %d, running %d; want 1 and 1", st.PublisherCallsAbandoned, st.PublisherCallsAbandonedRunning)
	}
}

// The server's sampled clock answers Now and Quality from one reading.
func TestSampledClock_NowAndQuality(t *testing.T) {
	sc := newSampledClock(newStepClock())
	if q := sc.Quality(); q != clockQuality {
		t.Errorf("Quality = %+v, want %+v", q, clockQuality)
	}
	if now := sc.Now(); !nearStamp(now, clockStamp) {
		t.Errorf("Now = %v, want %v", now, clockStamp)
	}
}

// A change the publisher refuses (a member value of another type than the
// data set's, put into the store directly) is logged after the GoCB's
// locks are released; the GoCB stays enabled.
func TestGOOSEEngine_RefusedChangeLogged(t *testing.T) {
	srv := gooseServerFromCID(t)
	var mu sync.Mutex
	var logged strings.Builder
	logger := slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return logged.Write(p)
	}), nil))
	eng, err := srv.EnableGOOSE(GOOSEOptions{Transport: goose.NewHub().NewPort(goose.MAC{}), Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	var rt *gocbRuntime
	for _, r := range eng.sorted() {
		if r.tracks(sps1Key) {
			rt = r
		}
	}
	if rt == nil {
		t.Fatal("no enabled GoCB publishes " + sps1Key)
	}
	srv.ValueStore().Set(sps1Key, mms.NewVisibleString("not a boolean"))
	rt.publishChange(sps1Key)
	if err := srv.FlushLogs(t.Context()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	out := logged.String()
	mu.Unlock()
	if !strings.Contains(out, "iec61850: GOOSE publish failed") {
		t.Errorf("log lacks the refused change:\n%s", out)
	}
	if !rt.tracks(sps1Key) {
		t.Error("the GoCB was disabled by a refused change")
	}
}
