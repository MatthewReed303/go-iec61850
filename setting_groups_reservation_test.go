// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
)

// Policy 1.8 (CONC-R01, CONC-R02): SettingGroupHandler callbacks run
// without the SGCB's lock, holding its mutation reservation. The C rows
// are those of otfabric/engineering standards/concurrency.md.

type sgCallback = func(context.Context, string, uint8) error

// sgReservationCase is one SGCB write that reaches one callback.
type sgReservationCase struct {
	name    string
	handler func(sgCallback) SettingGroupHandler
	// prepare brings the SGCB to the state the write needs, without
	// reaching the callback.
	prepare func(t *testing.T, srv *Server)
	write   func(ctx context.Context, e *SettingGroupEngine) error
	// applied reports whether the write changed the SGCB.
	applied func(t *testing.T, srv *Server) bool
}

const sgConfirmValue = 777

var sgReservationCases = []sgReservationCase{
	{
		name:    "OnActiveSGChanged",
		handler: func(f sgCallback) SettingGroupHandler { return SettingGroupHandler{OnActiveSGChanged: f} },
		prepare: func(*testing.T, *Server) {},
		write: func(ctx context.Context, e *SettingGroupEngine) error {
			return e.HandleSGCBWrite(ctx, sgFixtureLD, "ActSG", mms.NewUnsigned(2))
		},
		applied: func(_ *testing.T, srv *Server) bool { return srv.sgEngine.GetActiveSettingGroup(sgFixtureLD) == 2 },
	},
	{
		name:    "OnEditSGSelected",
		handler: func(f sgCallback) SettingGroupHandler { return SettingGroupHandler{OnEditSGSelected: f} },
		prepare: func(*testing.T, *Server) {},
		write: func(ctx context.Context, e *SettingGroupEngine) error {
			return e.HandleSGCBWrite(ctx, sgFixtureLD, "EditSG", mms.NewUnsigned(2))
		},
		applied: func(_ *testing.T, srv *Server) bool { return srv.sgEngine.GetEditSettingGroup(sgFixtureLD) == 2 },
	},
	{
		name:    "OnConfirmEdit",
		handler: func(f sgCallback) SettingGroupHandler { return SettingGroupHandler{OnConfirmEdit: f} },
		prepare: func(t *testing.T, srv *Server) {
			t.Helper()
			if err := srv.sgEngine.HandleSGCBWrite(context.Background(), sgFixtureLD, "EditSG", mms.NewUnsigned(2)); err != nil {
				t.Fatalf("EditSG 2: %v", err)
			}
			srv.ValueStore().Set(keyStrSE, mms.NewFloat(sgConfirmValue))
		},
		write: func(ctx context.Context, e *SettingGroupEngine) error {
			return e.HandleSGCBWrite(ctx, sgFixtureLD, "CnfEdit", mms.NewBoolean(true))
		},
		applied: func(t *testing.T, srv *Server) bool {
			t.Helper()
			v, err := srv.sgEngine.SettingGroupValue(keyStrSG, 2) // also after Close
			if err != nil {
				t.Fatal(err)
			}
			return srv.sgEngine.GetEditSettingGroup(sgFixtureLD) == 0 && floatOf(t, v) == sgConfirmValue
		},
	},
}

// heldCallback returns a callback that signals entered and returns when
// release is closed.
func heldCallback() (cb sgCallback, entered, release chan struct{}) {
	entered, release = make(chan struct{}), make(chan struct{})
	cb = func(context.Context, string, uint8) error {
		close(entered)
		<-release
		return nil
	}
	return cb, entered, release
}

func wantUnavailable(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, ErrWriteTemporarilyUnavailable) {
		t.Errorf("%s = %v, want temporarily-unavailable", what, err)
	}
}

// C1: while a callback blocks, the getters and the group values answer,
// every other SGCB write and every FC=SE write of the LD is refused at
// once, and the write completes when the callback returns.
func TestSettingGroupReservation_HeldCallback(t *testing.T) {
	for _, tc := range sgReservationCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cb, entered, release := heldCallback()
				srv := sgFixtureServer(t, tc.handler(cb))
				e := srv.sgEngine
				tc.prepare(t, srv)
				ctx := context.Background()
				done := make(chan error, 1)
				go func() { done <- tc.write(ctx, e) }()
				<-entered

				if g := e.GetActiveSettingGroup(sgFixtureLD); g != 1 {
					t.Errorf("GetActiveSettingGroup = %d while the callback runs, want 1", g)
				}
				_ = e.GetEditSettingGroup(sgFixtureLD)
				if _, err := e.SettingGroupValue(keyStrSG, 1); err != nil {
					t.Errorf("SettingGroupValue: %v", err)
				}
				for _, w := range []struct {
					sub string
					val *mms.Value
				}{
					{"ActSG", mms.NewUnsigned(3)},
					{"EditSG", mms.NewUnsigned(3)},
					{"EditSG", mms.NewUnsigned(0)},
					{"CnfEdit", mms.NewBoolean(true)},
				} {
					wantUnavailable(t, w.sub+" write while the callback runs", e.HandleSGCBWrite(ctx, sgFixtureLD, w.sub, w.val))
				}
				wantUnavailable(t, "ChangeActiveSettingGroup while the callback runs", srv.ChangeActiveSettingGroup(ctx, sgFixtureLD, 3))
				if err := e.checkEditAccess(ctx, keyStrSE, true); dataAccessCode(err) != mms.DataAccessErrorTemporarilyUnavailable {
					t.Errorf("FC=SE write while the callback runs = %v, want temporarily-unavailable", err)
				}
				if tc.name == "OnConfirmEdit" {
					if err := e.checkEditAccess(ctx, keyStrSE, false); err != nil {
						t.Errorf("FC=SE read while the callback runs = %v, want allowed", err)
					}
				}

				close(release)
				if err := <-done; err != nil {
					t.Fatalf("write = %v", err)
				}
				if !tc.applied(t, srv) {
					t.Error("the write was not applied after its callback returned")
				}
			})
		})
	}
}

// C2, C3: a callback that writes the SGCB again gets temporarily-unavailable
// at once, and one that calls the getters gets an answer; the write it
// runs in then completes.
func TestSettingGroupReservation_CallbackCallsEngine(t *testing.T) {
	for _, tc := range sgReservationCases {
		t.Run(tc.name, func(t *testing.T) {
			var srv *Server
			var again error
			var active uint8
			srv = sgFixtureServer(t, tc.handler(func(ctx context.Context, ld string, _ uint8) error {
				again = srv.ChangeActiveSettingGroup(ctx, ld, 3)
				active = srv.sgEngine.GetActiveSettingGroup(ld)
				if _, err := srv.sgEngine.SettingGroupValue(keyStrSG, 3); err != nil {
					t.Errorf("SettingGroupValue from the callback: %v", err)
				}
				return nil
			}))
			tc.prepare(t, srv)
			if err := tc.write(waitCtx(t), srv.sgEngine); err != nil {
				t.Fatalf("write = %v", err)
			}
			wantUnavailable(t, "ChangeActiveSettingGroup from the callback", again)
			if active != 1 {
				t.Errorf("GetActiveSettingGroup from the callback = %d, want 1", active)
			}
			if !tc.applied(t, srv) {
				t.Error("the write was not applied")
			}
		})
	}
}

// C4: Close from a callback returns; the callback is counted as
// abandoned and its write changes nothing.
func TestSettingGroupReservation_CloseFromCallback(t *testing.T) {
	for _, tc := range sgReservationCases {
		t.Run(tc.name, func(t *testing.T) {
			var srv *Server
			srv = sgFixtureServer(t, tc.handler(func(context.Context, string, uint8) error {
				srv.Close()
				return nil
			}))
			e := srv.sgEngine
			tc.prepare(t, srv)
			wantUnavailable(t, "write whose callback closed the server", tc.write(waitCtx(t), e))
			if tc.applied(t, srv) {
				t.Error("the write was applied after Close")
			}
			if n := e.abandoned.Load(); n != 1 {
				t.Errorf("abandoned = %d, want 1", n)
			}
		})
	}
}

// C11, C7: Close does not wait for a blocked callback. The callback is
// counted as abandoned; when it returns, its write changes nothing, and a
// later write does not reach the callback. Then no goroutine remains (the
// synctest bubble).
func TestSettingGroupReservation_CloseWhileHeld(t *testing.T) {
	for _, tc := range sgReservationCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cb, entered, release := heldCallback()
				var calls atomic.Int32
				srv := sgFixtureServer(t, tc.handler(func(ctx context.Context, ld string, sg uint8) error {
					calls.Add(1)
					return cb(ctx, ld, sg)
				}))
				e := srv.sgEngine
				tc.prepare(t, srv)
				done := make(chan error, 1)
				go func() { done <- tc.write(context.Background(), e) }()
				<-entered

				start := time.Now()
				srv.Close()
				if d := time.Since(start); d != 0 {
					t.Errorf("Close took %v with a blocked callback", d)
				}
				if n := e.abandoned.Load(); n != 1 {
					t.Errorf("abandoned = %d, want 1", n)
				}

				close(release)
				wantUnavailable(t, "write whose callback was abandoned", <-done)
				if tc.applied(t, srv) {
					t.Error("the abandoned callback's write was applied")
				}
				wantUnavailable(t, "write after Close", tc.write(context.Background(), e))
				if n := calls.Load(); n != 1 {
					t.Errorf("callback called %d times, want once (not after Close)", n)
				}
				synctest.Wait()
			})
		})
	}
}

// C11: Shutdown returns at its context while a callback of a client's
// request blocks; the callback is counted as abandoned.
func TestSettingGroupReservation_ShutdownWhileHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb, entered, release := heldCallback()
		srv := sgFixtureServer(t, SettingGroupHandler{OnActiveSGChanged: cb})
		e := srv.sgEngine
		c := controlClient(t, srv)
		done := make(chan error, 1)
		go func() { done <- c.SelectActiveSG(context.Background(), sgFixtureLD, 2) }()
		<-entered

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		if err := srv.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Shutdown = %v, want DeadlineExceeded", err)
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Errorf("Shutdown took %v, its context 1s", d)
		}
		if n := e.abandoned.Load(); n != 1 {
			t.Errorf("abandoned = %d, want 1", n)
		}
		close(release)
		if err := <-done; err == nil {
			t.Error("SelectActiveSG succeeded after Shutdown aborted its association")
		}
		if g := e.GetActiveSettingGroup(sgFixtureLD); g != 1 {
			t.Errorf("active group %d after the abandoned callback returned, want 1", g)
		}
	})
}

// C9: an OnConfirmEdit store that stops responding fences the SGCB: the
// edit reservation does not expire under it (the confirmation arrived
// within ResvTms), and when it returns, the edit is committed. A ResvTms
// expiry during another write's callback takes effect when that returns.
func TestSettingGroupReservation_ExpiryWhileHeld(t *testing.T) {
	const resvTms = 30 * time.Second // testdata/setting-groups.cid
	t.Run("OnConfirmEdit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tc := sgReservationCases[2]
			cb, entered, release := heldCallback()
			srv := sgFixtureServer(t, tc.handler(cb))
			tc.prepare(t, srv)
			done := make(chan error, 1)
			go func() { done <- tc.write(context.Background(), srv.sgEngine) }()
			<-entered
			time.Sleep(resvTms + time.Second) // the synctest clock
			if g := srv.sgEngine.GetEditSettingGroup(sgFixtureLD); g != 2 {
				t.Errorf("edit group %d while the confirmation's callback runs past ResvTms, want 2", g)
			}
			close(release)
			if err := <-done; err != nil {
				t.Fatalf("CnfEdit = %v", err)
			}
			if !tc.applied(t, srv) {
				t.Error("the confirmed edit was not committed")
			}
		})
	})
	t.Run("OnActiveSGChanged", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cb, entered, release := heldCallback()
			srv := sgFixtureServer(t, SettingGroupHandler{OnActiveSGChanged: cb})
			e := srv.sgEngine
			if err := e.HandleSGCBWrite(context.Background(), sgFixtureLD, "EditSG", mms.NewUnsigned(3)); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- sgReservationCases[0].write(context.Background(), e) }()
			<-entered
			time.Sleep(resvTms + time.Second) // the synctest clock
			if g := e.GetEditSettingGroup(sgFixtureLD); g != 3 {
				t.Errorf("edit group %d while a callback runs past ResvTms, want 3", g)
			}
			close(release)
			if err := <-done; err != nil {
				t.Fatalf("ActSG = %v", err)
			}
			if g := e.GetEditSettingGroup(sgFixtureLD); g != 0 {
				t.Errorf("edit group %d after the callback returned past ResvTms, want 0", g)
			}
			if g := e.GetActiveSettingGroup(sgFixtureLD); g != 2 {
				t.Errorf("active group %d, want 2", g)
			}
		})
	})
}

// C10: a callback that ends its goroutine (runtime.Goexit) leaves no lock
// and no reservation held, and changes nothing.
func TestSettingGroupReservation_CallbackGoexit(t *testing.T) {
	for _, tc := range sgReservationCases {
		t.Run(tc.name, func(t *testing.T) {
			var exit atomic.Bool
			exit.Store(true)
			srv := sgFixtureServer(t, tc.handler(func(context.Context, string, uint8) error {
				if exit.CompareAndSwap(true, false) {
					runtime.Goexit()
				}
				return nil
			}))
			e := srv.sgEngine
			tc.prepare(t, srv)
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				_ = tc.write(context.Background(), e)
				t.Error("the write returned after runtime.Goexit")
			}()
			<-ended

			rt := e.sgcbs[sgFixtureLD]
			rt.mu.Lock()
			op := rt.op
			rt.mu.Unlock()
			if op != "" {
				t.Errorf("reservation %q still held", op)
			}
			if tc.applied(t, srv) {
				t.Error("the write was applied")
			}
			if err := tc.write(waitCtx(t), e); err != nil {
				t.Fatalf("the same write afterwards = %v", err)
			}
			if !tc.applied(t, srv) {
				t.Error("the write afterwards was not applied")
			}
		})
	}
}
