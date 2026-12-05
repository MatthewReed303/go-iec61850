// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
)

// The observers of a Server (SecurityEvents, OnConnect, OnDisconnect) are
// called off the association's goroutine, on a bounded lane of its own
// (since v1.32.0). The tests below hold one observer and check that the
// association it observes, the other associations and the accept loop
// are served meanwhile, that Shutdown stays bounded and counts what it
// stopped waiting for, and that a panic or runtime.Goexit in an observer
// changes nothing but the counters. They run in synctest bubbles: a wait
// that would hang ends with the bubble's fake clock, so a failure is
// reported at once and never depends on the host's speed.

// holdCalls blocks the calls for which match reports true until release
// is called; entered is closed by the first one held.
type holdCalls struct {
	entered   chan struct{}
	enterOnce sync.Once
	release   chan struct{}
	relOnce   sync.Once
	held      atomic.Int64
}

func newHoldCalls() *holdCalls {
	return &holdCalls{entered: make(chan struct{}), release: make(chan struct{})}
}

func (h *holdCalls) hold() {
	h.held.Add(1)
	h.enterOnce.Do(func() { close(h.entered) })
	<-h.release
}

func (h *holdCalls) open() { h.relOnce.Do(func() { close(h.release) }) }

// observedServer serves the spec control model (see secControlServer) on
// an in-process listener with opts and returns the server, the listener
// and the channel ListenAndServe reports its result on.
func observedServer(t *testing.T, opts ServerOptions) (*Server, *closingListener, <-chan error) {
	t.Helper()
	model, err := NewServerModelFromSCL(specControlSCL(t, specCF{}), "InteropIED", "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(model, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.RegisterControl(ctlLD, "GGIO1.DPCSO1", CtlModelDirectNormal, ControlHandler{}); err != nil {
		t.Fatal(err)
	}
	ln := newClosingListener()
	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe(context.Background(), ln) }()
	// A test that failed early leaves nothing running in its bubble.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = ln.Close()
	})
	return srv, ln, served
}

// associate opens an association through ln within the bubble's fake
// time; it returns the error of the association instead of failing.
func associate(t *testing.T, ln *closingListener) (*Client, *mms.Client, error) {
	t.Helper()
	clientT, serverT := loopbackPair(t)
	ln.conns <- serverT
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mc, err := mms.NewClient(ctx, clientT, mms.DialOptions{})
	if err != nil {
		_ = clientT.Close()
		return nil, nil, err
	}
	c, err := NewClient(mc, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mc.Abort(context.Background()) })
	return c, mc, nil
}

// readStatus reads a status attribute of the model on mc.
func readStatus(mc *mms.Client) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := mc.Read(ctx, mms.ReadRequest{DomainID: ctlLD, ItemID: "GGIO1$ST$DPCSO1$stVal"})
	return err
}

// operateAs operates the direct-normal control with the origin ident.
func operateAs(c *Client, ident string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p := boolParams(1)
	p.Origin = &Origin{OrCat: OrCatStationControl, OrIdent: []byte(ident)}
	return c.Operate(ctx, mustParseRefNoT(ctlDPC), p)
}

func mustParseRefNoT(s string) Ref {
	r, err := ParseRef(s)
	if err != nil {
		panic(err)
	}
	return r
}

// A SecurityEvents call held on an event of association A: A's own answer
// is written, another association's Operate of the same control is
// carried out (the refused Operate of A does not keep the control
// reserved), other associations are served and new ones are accepted.
func TestObserverHeld_SecurityEventsKeepServing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHoldCalls()
		defer h.open()
		var allowed atomic.Int64
		srv, ln, served := observedServer(t, ServerOptions{
			Authorize: func(_ context.Context, req AuthorizationRequest) error {
				if req.Control != nil && string(req.Control.Origin.OrIdent) == "A" {
					return errPolicy
				}
				return nil
			},
			SecurityEvents: func(e SecurityEvent) {
				if e.Kind == SecurityDecision && e.Err != nil {
					h.hold()
				}
				if e.Kind == SecurityDecision && e.Err == nil {
					allowed.Add(1)
				}
			},
		})
		a, _, err := associate(t, ln)
		if err != nil {
			t.Fatal(err)
		}
		b, bmc, err := associate(t, ln)
		if err != nil {
			t.Fatal(err)
		}

		// A's answer (a refusal) is written while its event is held.
		if err := operateAs(a, "A"); err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Operate of A while its event is held = %v, want refused", err)
		}
		<-h.entered
		if err := operateAs(b, "B"); err != nil {
			t.Errorf("Operate of B while A's event is held = %v, want carried out", err)
		}
		if err := readStatus(bmc); err != nil {
			t.Errorf("Read of B while A's event is held = %v", err)
		}
		if _, cmc, err := associate(t, ln); err != nil {
			t.Errorf("association accepted while A's event is held = %v", err)
		} else if err := readStatus(cmc); err != nil {
			t.Errorf("Read of a new association while A's event is held = %v", err)
		}
		// The other associations' events are delivered on their own lanes.
		synctest.Wait()
		if allowed.Load() == 0 {
			t.Error("no event of another association delivered while A's event is held")
		}

		h.open()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown = %v", err)
		}
		if err := <-served; !errors.Is(err, mms.ErrServerClosed) {
			t.Errorf("ListenAndServe = %v", err)
		}
	})
}

// A held OnConnect or OnDisconnect delays neither its own association nor
// the accept loop: with MaxConnections 1, the slot of an association that
// has ended is free while its OnDisconnect is held.
func TestObserverHeld_ConnectionHooksKeepAccepting(t *testing.T) {
	t.Run("OnConnect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHoldCalls()
			defer h.open()
			var calls atomic.Int64
			srv, ln, served := observedServer(t, ServerOptions{
				OnConnect: func(ConnectionEvent) {
					if calls.Add(1) == 1 {
						h.hold()
					}
				},
			})
			_, amc, err := associate(t, ln)
			if err != nil {
				t.Fatalf("association whose OnConnect is held = %v", err)
			}
			<-h.entered
			if err := readStatus(amc); err != nil {
				t.Errorf("Read of the association whose OnConnect is held = %v", err)
			}
			if _, bmc, err := associate(t, ln); err != nil {
				t.Errorf("association accepted while OnConnect is held = %v", err)
			} else if err := readStatus(bmc); err != nil {
				t.Errorf("Read of another association = %v", err)
			}
			h.open()
			shutdownServed(t, srv, served)
		})
	})
	t.Run("OnDisconnect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHoldCalls()
			defer h.open()
			var calls atomic.Int64
			srv, ln, served := observedServer(t, ServerOptions{
				MaxConnections: 1,
				OnDisconnect: func(ConnectionEvent) {
					if calls.Add(1) == 1 {
						h.hold()
					}
				},
			})
			_, amc, err := associate(t, ln)
			if err != nil {
				t.Fatal(err)
			}
			_ = amc.Abort(context.Background())
			<-h.entered
			synctest.Wait()
			if n := srv.Stats().Connections; n != 0 {
				t.Errorf("Connections while the ended association's OnDisconnect is held = %d, want 0", n)
			}
			if _, bmc, err := associate(t, ln); err != nil {
				t.Errorf("association while OnDisconnect is held = %v, want accepted", err)
			} else if err := readStatus(bmc); err != nil {
				t.Errorf("Read of the new association = %v", err)
			}
			h.open()
			shutdownServed(t, srv, served)
		})
	})
}

// shutdownServed shuts srv down with a bounded context and checks that
// Shutdown and ListenAndServe return.
func shutdownServed(t *testing.T, srv *Server, served <-chan error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Errorf("Shutdown = %v", err)
	}
	select {
	case err := <-served:
		if !errors.Is(err, mms.ErrServerClosed) {
			t.Errorf("ListenAndServe = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Error("ListenAndServe did not return after Shutdown")
	}
}

// Shutdown is bounded by its context while an observer does not return:
// it returns the context's error, ListenAndServe returns, and the
// observer is counted as abandoned. Once the observer returns, a second
// Shutdown returns nil.
func TestObserverHeld_ShutdownBounded(t *testing.T) {
	for _, hook := range []string{"OnConnect", "OnDisconnect", "SecurityEvents"} {
		t.Run(hook, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHoldCalls()
				defer h.open()
				opts := ServerOptions{}
				switch hook {
				case "OnConnect":
					opts.OnConnect = func(ConnectionEvent) { h.hold() }
				case "OnDisconnect":
					opts.OnDisconnect = func(ConnectionEvent) { h.hold() }
				default:
					opts.Authorize = func(context.Context, AuthorizationRequest) error { return nil }
					opts.SecurityEvents = func(SecurityEvent) { h.hold() }
				}
				srv, ln, served := observedServer(t, opts)
				_, mc, err := associate(t, ln)
				if err != nil {
					t.Fatal(err)
				}
				switch hook {
				case "OnDisconnect":
					_ = mc.Abort(context.Background())
				case "SecurityEvents":
					go func() { _ = readStatus(mc) }()
				}
				<-h.entered

				const limit = 2 * time.Second
				ctx, cancel := context.WithTimeout(context.Background(), limit)
				defer cancel()
				start := time.Now()
				if err := srv.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Shutdown with %s held = %v, want %v", hook, err, context.DeadlineExceeded)
				}
				if d := time.Since(start); d > limit {
					t.Errorf("Shutdown took %v, want at most %v", d, limit)
				}
				select {
				case err := <-served:
					if !errors.Is(err, mms.ErrServerClosed) {
						t.Errorf("ListenAndServe = %v", err)
					}
				case <-time.After(10 * time.Second):
					t.Errorf("ListenAndServe did not return with %s held", hook)
				}
				if n := srv.Stats().ObservationsAbandoned; n == 0 {
					t.Errorf("ObservationsAbandoned = 0 with %s held", hook)
				}

				h.open()
				ctx2, cancel2 := context.WithTimeout(context.Background(), limit)
				defer cancel2()
				if err := srv.Shutdown(ctx2); err != nil {
					t.Errorf("second Shutdown = %v", err)
				}
			})
		})
	}
}

// A panic or runtime.Goexit in an observer is counted and changes nothing
// else: the association is served, its later observations and those of
// the next association are delivered.
func TestObserver_PanicAndGoexitContained(t *testing.T) {
	for _, hook := range []string{"OnConnect", "OnDisconnect", "SecurityEvents"} {
		for _, mode := range []string{"panic", "goexit"} {
			t.Run(hook+"/"+mode, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var calls, events atomic.Int64
					fail := func() {
						if calls.Add(1) > 1 {
							return
						}
						if mode == "panic" {
							panic("observer")
						}
						runtime.Goexit()
					}
					opts := ServerOptions{
						Authorize:      func(context.Context, AuthorizationRequest) error { return nil },
						SecurityEvents: func(SecurityEvent) { events.Add(1) },
					}
					switch hook {
					case "OnConnect":
						opts.OnConnect = func(ConnectionEvent) { fail() }
					case "OnDisconnect":
						opts.OnDisconnect = func(ConnectionEvent) { fail() }
					default:
						opts.SecurityEvents = func(SecurityEvent) { events.Add(1); fail() }
					}
					srv, ln, served := observedServer(t, opts)
					_, amc, err := associate(t, ln)
					if err != nil {
						t.Fatalf("association = %v", err)
					}
					if err := readStatus(amc); err != nil {
						t.Errorf("first Read = %v", err)
					}
					if err := readStatus(amc); err != nil {
						t.Errorf("second Read = %v", err)
					}
					_ = amc.Abort(context.Background())
					_, bmc, err := associate(t, ln)
					if err != nil {
						t.Fatalf("next association = %v", err)
					}
					if err := readStatus(bmc); err != nil {
						t.Errorf("Read of the next association = %v", err)
					}
					_ = bmc.Abort(context.Background())
					shutdownServed(t, srv, served)
					if n := calls.Load(); n < 2 {
						t.Errorf("%s calls = %d, want the later observations delivered", hook, n)
					}
					if n := events.Load(); n < 3 {
						t.Errorf("SecurityEvents calls = %d, want every decision", n)
					}
					if srv.Stats().CallbacksRecovered == 0 {
						t.Errorf("the %s of %s is not counted", mode, hook)
					}
				})
			})
		}
	}
}

// The SecurityEvents of an association beyond its lane's 256 are dropped,
// counted, and announced by the next one delivered (LostBefore); its
// OnDisconnect is still called. Another association's events are not
// dropped.
func TestObserverHeld_SecurityEventsDroppedAndAnnounced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHoldCalls()
		defer h.open()
		var mu sync.Mutex
		var events []SecurityEvent
		var first atomic.Bool
		disconnected := make(chan struct{}, 2)
		srv, ln, served := observedServer(t, ServerOptions{
			Authorize: func(context.Context, AuthorizationRequest) error { return nil },
			SecurityEvents: func(e SecurityEvent) {
				if first.CompareAndSwap(false, true) {
					h.hold()
				}
				mu.Lock()
				events = append(events, e)
				mu.Unlock()
			},
			OnDisconnect: func(ConnectionEvent) { disconnected <- struct{}{} },
		})
		snapshot := func() []SecurityEvent {
			mu.Lock()
			defer mu.Unlock()
			return append([]SecurityEvent(nil), events...)
		}
		_, amc, err := associate(t, ln)
		if err != nil {
			t.Fatal(err)
		}
		const reads = observerQueue + 10
		for i := range reads {
			if err := readStatus(amc); err != nil {
				t.Fatalf("Read %d = %v", i, err)
			}
			if i == 0 {
				<-h.entered
			}
		}
		// reads-1 events were queued behind the held one: the lane takes
		// observerQueue of them.
		const lost = reads - 1 - observerQueue
		if n := srv.Stats().ObservationsDropped; n != lost {
			t.Errorf("ObservationsDropped = %d, want %d", n, lost)
		}
		_, bmc, err := associate(t, ln)
		if err != nil {
			t.Fatal(err)
		}
		if err := readStatus(bmc); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if evs := snapshot(); len(evs) != 1 || evs[0].LostBefore != 0 {
			t.Fatalf("events of B while A's lane is held = %+v, want B's one, nothing lost", evs)
		}

		h.open()
		if err := srv.FlushObservations(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := readStatus(amc); err != nil {
			t.Fatal(err)
		}
		_ = amc.Abort(context.Background())
		_ = bmc.Abort(context.Background())
		synctest.Wait()
		if err := srv.FlushObservations(context.Background()); err != nil {
			t.Fatal(err)
		}
		evs := snapshot()
		if want := 1 + 1 + observerQueue + 1; len(evs) != want {
			t.Fatalf("events delivered = %d, want %d", len(evs), want)
		}
		if last := evs[len(evs)-1]; last.LostBefore != lost {
			t.Errorf("LostBefore of A's next event = %d, want %d", last.LostBefore, lost)
		}
		if len(disconnected) != 2 {
			t.Errorf("OnDisconnect calls = %d, want 2", len(disconnected))
		}
		shutdownServed(t, srv, served)
	})
}

// Close waits for a held observer within its bound and counts the lane as
// abandoned; FlushObservations returns its context's error. After
// Shutdown, the observations of a new connection are dropped and counted.
// A server's security without a lane calls the observer directly.
func TestObserverHeld_CloseBoundedAndAfterShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHoldCalls()
		defer h.open()
		srv, ln, served := observedServer(t, ServerOptions{
			Authorize:      func(context.Context, AuthorizationRequest) error { return nil },
			SecurityEvents: func(SecurityEvent) { h.hold() },
			OnConnect:      func(ConnectionEvent) {},
		})
		_, mc, err := associate(t, ln)
		if err != nil {
			t.Fatal(err)
		}
		if err := readStatus(mc); err != nil {
			t.Fatal(err)
		}
		<-h.entered
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := srv.FlushObservations(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("FlushObservations with an observer held = %v", err)
		}
		start := time.Now()
		srv.Close()
		if d := time.Since(start); d != closeTaskBudget {
			t.Errorf("Close took %v, want %v", d, closeTaskBudget)
		}
		if n := srv.Stats().ObservationsAbandoned; n != 1 {
			t.Errorf("ObservationsAbandoned after Close = %d, want 1", n)
		}
		h.open()
		_ = mc.Abort(context.Background())
		shutdownServed(t, srv, served)

		// A connection served after Shutdown: its OnConnect is dropped.
		before := srv.Stats().ObservationsDropped
		clientT, serverT := loopbackPair(t)
		_ = clientT.Close()
		_ = srv.Serve(context.Background(), serverT)
		if n := srv.Stats().ObservationsDropped; n <= before {
			t.Errorf("ObservationsDropped after Shutdown = %d, want more than %d", n, before)
		}
		lane := srv.newObserverLane()
		lane.put(observation{kind: observeSecurity, sec: SecurityEvent{Kind: SecurityDecision}})
		if n := srv.Stats().ObservationsDropped; n <= before+1 {
			t.Errorf("a SecurityEvent on a closed lane is not counted: %d", n)
		}
	})
	var got atomic.Int64
	sec := &serverSecurity{events: func(SecurityEvent) { got.Add(1) }}
	sec.observe(context.Background(), SecurityEvent{Kind: SecurityDecision})
	if got.Load() != 1 {
		t.Error("observer without a lane not called")
	}
}
