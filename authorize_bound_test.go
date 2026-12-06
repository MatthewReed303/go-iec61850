// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
)

// The Authorizer is bounded by the library at every decision point (an
// MMS service, a variable's Read and Write, a control service) and fails
// closed (policy 1.10: decision hooks are library-bounded and fail
// closed). The times are the fake time of the synctest bubble.

// heldAuthorizer holds the decisions of one service until release is
// closed and allows every other one.
type heldAuthorizer struct {
	svc     ACSIService
	entered chan struct{}
	once    sync.Once
	release chan struct{}
	calls   atomic.Int64
}

func newHeldAuthorizer(svc ACSIService) *heldAuthorizer {
	return &heldAuthorizer{svc: svc, entered: make(chan struct{}), release: make(chan struct{})}
}

func (a *heldAuthorizer) authorize(_ context.Context, req AuthorizationRequest) error {
	a.calls.Add(1)
	if req.Service == a.svc {
		a.once.Do(func() { close(a.entered) })
		<-a.release
	}
	return nil
}

// decisionPoints are the requests of each kind of decision point, made on
// an association of observedServer.
var decisionPoints = []struct {
	name string
	svc  ACSIService
	do   func(c *Client, mc *mms.Client) error
}{
	{"MMS service", ACSIGetServerDirectory, func(_ *Client, mc *mms.Client) error {
		_, err := mc.GetNameList(context.Background(), mms.NameListRequest{ObjectClass: mms.ObjectClassDomain, Scope: mms.ObjectScopeVMD})
		return err
	}},
	{"Read", ACSIGetDataValues, func(_ *Client, mc *mms.Client) error {
		_, err := mc.Read(context.Background(), mms.ReadRequest{DomainID: ctlLD, ItemID: "GGIO1$ST$DPCSO1$stVal"})
		return err
	}},
	{"Operate", ACSIOperate, func(c *Client, _ *mms.Client) error {
		return c.Operate(context.Background(), mustParseRefNoT(ctlDPC), boolParams(1))
	}},
}

// A decision that does not return refuses its request at the library's
// bound (5 s by default, no option set): the request is answered, the
// call counted as abandoned and running until it returns, then as late;
// the association's next request is refused without calling the
// Authorizer while it runs, and asked again once it has returned.
func TestAuthorizer_BoundedAtEveryDecisionPoint(t *testing.T) {
	for _, dp := range decisionPoints {
		t.Run(dp.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a := newHeldAuthorizer(dp.svc)
				defer func() {
					select {
					case <-a.release:
					default:
						close(a.release)
					}
				}()
				srv, ln, _ := observedServer(t, ServerOptions{Authorize: a.authorize})
				c, mc, err := associate(t, ln)
				if err != nil {
					t.Fatal(err)
				}
				answered := make(chan error, 1)
				start := time.Now()
				go func() { answered <- dp.do(c, mc) }()
				<-a.entered
				select {
				case err := <-answered:
					if err == nil {
						t.Errorf("%s allowed by a decision that did not return", dp.name)
					}
					if d := time.Since(start); d != 5*time.Second {
						t.Errorf("%s answered after %v, want the 5s bound", dp.name, d)
					}
				case <-time.After(time.Hour):
					t.Fatalf("%s unanswered an hour after the Authorizer was called: no library bound", dp.name)
				}
				st := srv.Stats()
				wantAbandoned(t, st, "AuthorizerAbandoned", 1)
				if n := statCount(st, "AuthorizerLate"); n != 0 {
					t.Errorf("AuthorizerLate = %d before the call returned", n)
				}

				// The association's next request: refused without a call.
				calls := a.calls.Load()
				if err := readStatus(mc); err == nil {
					t.Error("Read allowed while an abandoned decision of its association runs")
				}
				if n := a.calls.Load(); n != calls {
					t.Errorf("the Authorizer was called %d times while an abandoned call ran", n-calls)
				}
				if n := statCount(srv.Stats(), "AuthorizerNotCalled"); n != 1 {
					t.Errorf("AuthorizerNotCalled = %d, want 1", n)
				}

				close(a.release)
				synctest.Wait()
				st = srv.Stats()
				wantAbandoned(t, st, "AuthorizerAbandoned", 0)
				if n := statCount(st, "AuthorizerLate"); n != 1 {
					t.Errorf("AuthorizerLate = %d, want 1", n)
				}
				if err := readStatus(mc); err != nil {
					t.Errorf("Read after the abandoned decision returned = %v", err)
				}
			})
		})
	}
}

// AuthorizeTimeout sets the bound; the refusal matches
// ErrDecisionTimedOut in the SecurityEvent of the decision, and the
// association's next decision refused without a call matches it too.
func TestAuthorizer_TimeoutOption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newHeldAuthorizer(ACSIGetDataValues)
		defer close(a.release)
		var mu sync.Mutex
		var reasons []error
		srv, ln, _ := observedServer(t, ServerOptions{Authorize: a.authorize, AuthorizeTimeout: time.Second,
			SecurityEvents: func(e SecurityEvent) {
				if e.Kind == SecurityDecision && e.Err != nil {
					mu.Lock()
					reasons = append(reasons, e.Err)
					mu.Unlock()
				}
			}})
		_, mc, err := associate(t, ln)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err := readStatus(mc); err == nil {
			t.Fatal("Read allowed by a decision that did not return")
		}
		if d := time.Since(start); d != time.Second {
			t.Errorf("Read answered after %v, want AuthorizeTimeout 1s", d)
		}
		if err := readStatus(mc); err == nil {
			t.Fatal("Read allowed while an abandoned decision runs")
		}
		if err := srv.FlushObservations(context.Background()); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(reasons) != 2 {
			t.Fatalf("%d refused decisions reported, want 2", len(reasons))
		}
		for i, r := range reasons {
			if !errors.Is(r, ErrDecisionTimedOut) {
				t.Errorf("reason %d = %v, want ErrDecisionTimedOut", i, r)
			}
		}
	})
}

// NewServer refuses an AuthorizeTimeout that is negative or above
// MaxAuthorizeTimeout; zero is the default bound. No value removes it.
func TestNewServer_AuthorizeTimeoutRange(t *testing.T) {
	for _, tc := range []struct {
		d    time.Duration
		ok   bool
		want time.Duration
	}{
		{0, true, DefaultAuthorizeTimeout},
		{time.Nanosecond, true, time.Nanosecond},
		{MaxAuthorizeTimeout, true, MaxAuthorizeTimeout},
		{-1, false, 0},
		{MaxAuthorizeTimeout + 1, false, 0},
	} {
		srv, err := NewServer(specModel(), ServerOptions{AuthorizeTimeout: tc.d})
		if tc.ok != (err == nil) {
			t.Errorf("AuthorizeTimeout %v: NewServer error %v, want ok=%v", tc.d, err, tc.ok)
			continue
		}
		if err != nil {
			if !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("AuthorizeTimeout %v: error %v does not match ErrInvalidArgument", tc.d, err)
			}
			continue
		}
		if srv.sec.timeout != tc.want {
			t.Errorf("AuthorizeTimeout %v: bound %v, want %v", tc.d, srv.sec.timeout, tc.want)
		}
		srv.Close()
	}
}

// A decision that ends its goroutine (runtime.Goexit) still ends the
// association's goroutine, as before the bound; one that panics refuses.
// A decision abandoned at the bound that then calls runtime.Goexit or
// panics is counted as late.
func TestAuthorizer_GoexitAndPanicOnItsGoroutine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mode atomic.Value
		release := make(chan struct{})
		authorize := func(_ context.Context, req AuthorizationRequest) error {
			if req.Service != ACSIGetDataValues {
				return nil
			}
			switch mode.Load() {
			case "panic":
				panic("refuse")
			case "late goexit":
				<-release
				runtime.Goexit()
			case "late panic":
				<-release
				panic("late")
			}
			return nil
		}
		srv, ln, _ := observedServer(t, ServerOptions{Authorize: authorize, AuthorizeTimeout: time.Second})
		_, mc, err := associate(t, ln)
		if err != nil {
			t.Fatal(err)
		}
		mode.Store("panic")
		if err := readStatus(mc); err == nil {
			t.Error("Read allowed by a decision that panicked")
		}
		for i, m := range []string{"late goexit", "late panic"} {
			mode.Store(m)
			if err := readStatus(mc); err == nil {
				t.Errorf("%s: Read allowed by a decision that did not return", m)
			}
			release <- struct{}{}
			synctest.Wait()
			if n := statCount(srv.Stats(), "AuthorizerLate"); n != int64(i+1) {
				t.Errorf("%s: AuthorizerLate = %d, want %d", m, n, i+1)
			}
		}
	})
}

// The reasons say whether the Authorizer was called; a call that returned
// as the bound came is not counted as abandoned.
func TestAuthorizer_TimeoutReasons(t *testing.T) {
	for _, tc := range []struct {
		err  error
		text string
	}{
		{&decisionTimeoutError{bound: time.Second}, "did not return within 1s"},
		{&decisionTimeoutError{bound: time.Second, notCalled: true}, "was not called"},
	} {
		if !errors.Is(tc.err, ErrDecisionTimedOut) || !strings.Contains(tc.err.Error(), tc.text) {
			t.Errorf("%v: want ErrDecisionTimedOut saying %q", tc.err, tc.text)
		}
	}
	sec := &serverSecurity{timeout: time.Second}
	c := &decisionCall{done: make(chan struct{}), returned: true}
	if err := sec.abandon(context.Background(), AuthorizationRequest{}, c); err != nil || c.abandoned || sec.abandoned.Load() != 0 {
		t.Errorf("abandon of a returned call = %v, abandoned %v, counted %d", err, c.abandoned, sec.abandoned.Load())
	}
}

// An MMS request other than a Read, a Write or a control is decided in
// go-mms's Authorizer as well: with MMS.AuthorizeTimeout below
// AuthorizeTimeout, go-mms's bound refuses first, the reason matches
// ErrDecisionTimedOut, and the call is counted here too, so that the
// association's next decision is refused without a call.
func TestAuthorizer_GoMMSBoundFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newHeldAuthorizer(ACSIGetServerDirectory)
		defer close(a.release)
		var mu sync.Mutex
		var reasons []error
		srv, ln, _ := observedServer(t, ServerOptions{Authorize: a.authorize,
			MMS: mms.ServerOptions{AuthorizeTimeout: time.Second},
			SecurityEvents: func(e SecurityEvent) {
				if e.Kind == SecurityDecision && e.Err != nil {
					mu.Lock()
					reasons = append(reasons, e.Err)
					mu.Unlock()
				}
			}})
		_, mc, err := associate(t, ln)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err := decisionPoints[0].do(nil, mc); err == nil {
			t.Fatal("GetNameList allowed by a decision that did not return")
		}
		if d := time.Since(start); d != time.Second {
			t.Errorf("GetNameList answered after %v, want MMS.AuthorizeTimeout 1s", d)
		}
		synctest.Wait()
		wantAbandoned(t, srv.Stats(), "AuthorizerAbandoned", 1)
		if err := readStatus(mc); err == nil {
			t.Error("Read allowed while an abandoned decision of its association runs")
		}
		if err := srv.FlushObservations(context.Background()); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(reasons) == 0 {
			t.Fatal("no refused decision reported")
		}
		for i, r := range reasons {
			if !errors.Is(r, ErrDecisionTimedOut) {
				t.Errorf("reason %d = %v, want ErrDecisionTimedOut", i, r)
			}
		}
	})
}
