// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-iec61850/internal/oncall"
	"github.com/otfabric/go-mms"
)

// A connection goroutine of ListenAndServe held by application code that
// does not return (an Authorizer, a variable's Read) bounds neither
// Shutdown nor ListenAndServe (since v1.32.0): Shutdown returns its
// context's error when the context ends, and context.DeadlineExceeded
// after at most 5 s when its context has no deadline; ListenAndServe
// returns at once after it, or 5 s after its own context ended when Close
// was called instead, and the goroutine is counted in
// ConnectionsAbandoned. Close returns within its 5 s. The times are the
// fake time of the synctest bubble.
func TestConnectionHeld_CloseAndShutdownBounded(t *testing.T) {
	for _, held := range []string{"Authorizer", "variable Read"} {
		for _, closer := range []string{"Shutdown", "Shutdown without a deadline", "Close"} {
			t.Run(held+"/"+closer, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHoldCalls()
					defer h.open()
					opts := ServerOptions{}
					if held == "Authorizer" {
						opts.Authorize = func(_ context.Context, req AuthorizationRequest) error {
							if req.Service == ACSIGetDataValues {
								h.hold()
							}
							return nil
						}
					}
					model, err := NewServerModelFromSCL(specControlSCL(t, specCF{}), "InteropIED", "")
					if err != nil {
						t.Fatal(err)
					}
					srv, err := NewServer(model, opts)
					if err != nil {
						t.Fatal(err)
					}
					item := mms.ItemID("GGIO1$ST$DPCSO1$stVal")
					if held == "variable Read" {
						item = "HeldVariable"
						if err := srv.MMS().RegisterVariable(mms.Variable{
							Name:     mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: ctlLD, ItemID: item},
							TypeSpec: mms.TypeSpec{Type: mms.ValueTypeInteger, Size: 32},
							Read: func(context.Context) (*mms.Value, error) {
								h.hold()
								return mms.NewInteger(1), nil
							},
						}); err != nil {
							t.Fatal(err)
						}
					}
					ln := newClosingListener()
					lctx, cancelServe := context.WithCancel(context.Background())
					defer cancelServe()
					served := make(chan error, 1)
					go func() { served <- srv.ListenAndServe(lctx, ln) }()

					_, mc, err := associate(t, ln)
					if err != nil {
						t.Fatal(err)
					}
					go func() {
						_, _ = mc.Read(context.Background(), mms.ReadRequest{DomainID: ctlLD, ItemID: item})
					}()
					<-h.entered

					const limit = 2 * time.Second
					start := time.Now()
					switch closer {
					case "Shutdown":
						ctx, cancel := context.WithTimeout(context.Background(), limit)
						defer cancel()
						if err := srv.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
							t.Errorf("Shutdown with the %s held = %v, want %v", held, err, context.DeadlineExceeded)
						}
						if d := time.Since(start); d > limit {
							t.Errorf("Shutdown took %v, want at most %v", d, limit)
						}
					case "Shutdown without a deadline":
						down := make(chan error, 1)
						go func() { down <- srv.Shutdown(context.Background()) }()
						select {
						case err := <-down:
							if !errors.Is(err, context.DeadlineExceeded) {
								t.Errorf("Shutdown(context.Background()) with the %s held = %v, want %v", held, err, context.DeadlineExceeded)
							}
						case <-time.After(shutdownBudget + time.Second):
							t.Fatalf("Shutdown(context.Background()) did not return with the %s held", held)
						}
						if d := time.Since(start); d > shutdownBudget {
							t.Errorf("Shutdown(context.Background()) took %v, want at most %v", d, shutdownBudget)
						}
					default:
						cancelServe()
						srv.Close()
						if d := time.Since(start); d > closeTaskBudget {
							t.Errorf("Close took %v, want at most %v", d, closeTaskBudget)
						}
					}
					select {
					case err := <-served:
						want := mms.ErrServerClosed
						if closer == "Close" {
							want = context.Canceled
						}
						if !errors.Is(err, want) {
							t.Errorf("ListenAndServe = %v, want %v", err, want)
						}
					case <-time.After(closeTaskBudget + time.Second):
						t.Fatalf("ListenAndServe did not return with the %s held", held)
					}
					if d := time.Since(start); d > closeTaskBudget {
						t.Errorf("ListenAndServe returned %v after %s, want at most %v", d, closer, closeTaskBudget)
					}
					if n := srv.Stats().ConnectionsAbandoned; n != 1 {
						t.Errorf("ConnectionsAbandoned = %d, want 1", n)
					}
					// A later Shutdown counts the goroutine once.
					ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
					defer cancel2()
					_ = srv.Shutdown(ctx2)
					if n := srv.Stats().ConnectionsAbandoned; n != 1 {
						t.Errorf("ConnectionsAbandoned after a second Shutdown = %d, want 1", n)
					}

					// Once the held call returns, the goroutine ends and a
					// Shutdown returns nil.
					h.open()
					ctx3, cancel3 := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel3()
					if err := srv.Shutdown(ctx3); err != nil {
						t.Errorf("Shutdown after the release = %v", err)
					}
					_ = ln.Close()
				})
			})
		}
	}
}

// A connection goroutine that returned before Shutdown or ListenAndServe
// stopped waiting is not counted as abandoned.
func TestConnectionHeld_ReturnedNotAbandoned(t *testing.T) {
	model, err := NewServerModelFromSCL(specControlSCL(t, specCF{}), "InteropIED", "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(model, ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	sc := &servedConn{done: make(chan struct{})}
	close(sc.done)
	srv.abandonConn(sc)
	if n := srv.Stats().ConnectionsAbandoned; n != 0 {
		t.Errorf("ConnectionsAbandoned after a returned goroutine = %d, want 0", n)
	}
}

// Shutdown's wait for the connection goroutines called on a connection
// goroutine (a handler, the Authorizer): on one of this server's it does
// not wait for itself; on another server's, while this server's goroutine
// runs, it cannot tell the two apart, does not wait for this server's and
// counts it in ConnectionsAbandoned.
func TestWaitServedConns_FromConnectionGoroutines(t *testing.T) {
	newSrv := func(t *testing.T) *Server {
		model, err := NewServerModelFromSCL(specControlSCL(t, specCF{}), "InteropIED", "")
		if err != nil {
			t.Fatal(err)
		}
		srv, err := NewServer(model, ServerOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return srv
	}
	// serve registers a connection goroutine of s that runs fn.
	serve := func(s *Server, fn func()) {
		sc := &servedConn{done: make(chan struct{})}
		s.lnMu.Lock()
		if s.conns == nil {
			s.conns = make(map[*servedConn]struct{})
		}
		s.conns[sc] = struct{}{}
		s.lnMu.Unlock()
		go oncall.Run(oncall.Conn, &s.connGoroutines, func() {
			defer func() {
				s.lnMu.Lock()
				delete(s.conns, sc)
				s.lnMu.Unlock()
				close(sc.done)
			}()
			fn()
		})
	}
	t.Run("own server", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := newSrv(t)
			defer s.Close()
			got := make(chan error, 1)
			serve(s, func() { got <- s.waitServedConns(context.Background()) })
			if err := <-got; err != nil {
				t.Fatalf("waitServedConns from its own connection = %v", err)
			}
			if n := s.connsAbandoned.Load(); n != 0 {
				t.Errorf("ConnectionsAbandoned = %d, want 0", n)
			}
		})
	})
	t.Run("another server", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a, b := newSrv(t), newSrv(t)
			defer a.Close()
			defer b.Close()
			release := make(chan struct{})
			serve(b, func() { <-release })
			synctest.Wait()
			got := make(chan error, 1)
			serve(a, func() { got <- b.waitServedConns(context.Background()) })
			if err := <-got; err != nil {
				t.Fatalf("b's wait from a's connection = %v, want nil", err)
			}
			if n := b.connsAbandoned.Load(); n != 1 {
				t.Errorf("b ConnectionsAbandoned = %d, want 1", n)
			}
			select {
			case <-b.gaveUp():
			default:
				t.Error("ListenAndServe of b was not told to stop waiting")
			}
			close(release)
		})
	})
}
