// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
	"github.com/otfabric/go-mms/transport/iso"
)

// heldHandler is a slog.Handler whose Handle waits for release.
type heldHandler struct {
	entered chan struct{}
	release chan struct{}
}

func (h *heldHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *heldHandler) Handle(context.Context, slog.Record) error {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.release
	return nil
}
func (h *heldHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *heldHandler) WithGroup(string) slog.Handler      { return h }

// Shutdown and ListenAndServe stay within their bounds when the listener
// they close takes long to close: an iso.Listener whose log handler is
// held waits for it up to its handshake timeout in Close (go-mms v1.23.0).
// The Close they stopped waiting for is counted while it runs and after.
func TestShutdown_ListenerCloseHeld(t *testing.T) {
	h := &heldHandler{entered: make(chan struct{}, 1), release: make(chan struct{})}
	releaseOnce := sync.OnceFunc(func() { close(h.release) })
	defer releaseOnce()
	const handshake = 3 * time.Second
	ln, err := iso.Listen("127.0.0.1:0", iso.WithHandshakeTimeout(handshake), iso.WithLogger(slog.New(h)))
	if err != nil {
		t.Fatal(err)
	}
	srv := acceptServer(t, ServerOptions{})
	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe(context.Background(), ln) }()

	// A connection that fails its handshake: the listener logs it, and
	// its handler holds the record.
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.Write([]byte{3, 0, 0, 7, 2, 0xff, 0xff}) // not a COTP CR
	_ = c.Close()
	select {
	case <-h.entered:
	case <-time.After(handshake):
		t.Fatal("the listener's log handler was not called")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = srv.Shutdown(ctx)
	if d := time.Since(start); d > handshake/2 {
		t.Errorf("Shutdown took %v with its context's deadline at 200ms (err %v)", d, err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Shutdown = %v, want context.DeadlineExceeded", err)
	}
	select {
	case err := <-served:
		if !errors.Is(err, mms.ErrServerClosed) {
			t.Errorf("ListenAndServe = %v, want ErrServerClosed", err)
		}
	case <-time.After(handshake / 2):
		t.Error("ListenAndServe did not return after Shutdown")
	}
	// The Close Shutdown stopped waiting for is counted once (also by
	// ListenAndServe, which waited for the same Close) and runs on.
	if st := srv.Stats(); st.ListenerClosesAbandoned != 1 || st.ListenerClosesAbandonedRunning != 1 {
		t.Errorf("while the Close is held: abandoned %d, running %d, want 1, 1", st.ListenerClosesAbandoned, st.ListenerClosesAbandonedRunning)
	}
	releaseOnce()
	deadline := time.Now().Add(handshake)
	for srv.Stats().ListenerClosesAbandonedRunning != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if st := srv.Stats(); st.ListenerClosesAbandoned != 1 || st.ListenerClosesAbandonedRunning != 0 {
		t.Errorf("after the Close returned: abandoned %d, running %d, want 1, 0", st.ListenerClosesAbandoned, st.ListenerClosesAbandonedRunning)
	}
}

// heldCloseListener is a scriptedListener whose Close, after closing it,
// waits for release.
type heldCloseListener struct {
	*scriptedListener
	release chan struct{}
}

func (l *heldCloseListener) Close() error {
	_ = l.scriptedListener.Close()
	<-l.release
	return nil
}

// ListenAndServe whose context ended waits for its listener's Close at
// most closeTaskBudget, counts it and returns; the count of those
// running drops when the Close returns. The times are the fake time of
// the synctest bubble.
func TestListenAndServe_ListenerCloseHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := acceptServer(t, ServerOptions{})
		ln := &heldCloseListener{scriptedListener: newScriptedListener(), release: make(chan struct{})}
		ctx, cancel := context.WithCancel(context.Background())
		served := make(chan error, 1)
		go func() { served <- srv.ListenAndServe(ctx, ln) }()
		synctest.Wait()
		start := time.Now()
		cancel()
		if err := <-served; !errors.Is(err, context.Canceled) {
			t.Errorf("ListenAndServe = %v, want context.Canceled", err)
		}
		if d := time.Since(start); d != closeTaskBudget {
			t.Errorf("ListenAndServe returned %v after its context ended, want %v", d, closeTaskBudget)
		}
		if st := srv.Stats(); st.ListenerClosesAbandoned != 1 || st.ListenerClosesAbandonedRunning != 1 {
			t.Errorf("while the Close is held: abandoned %d, running %d, want 1, 1", st.ListenerClosesAbandoned, st.ListenerClosesAbandonedRunning)
		}
		close(ln.release)
		synctest.Wait()
		if st := srv.Stats(); st.ListenerClosesAbandoned != 1 || st.ListenerClosesAbandonedRunning != 0 {
			t.Errorf("after the Close returned: abandoned %d, running %d, want 1, 0", st.ListenerClosesAbandoned, st.ListenerClosesAbandonedRunning)
		}
	})
}
