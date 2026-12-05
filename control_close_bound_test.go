// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// Policy 1.8 (CONC-R01, CONC-R02), IEC-2: Server.Close and Shutdown wait
// for the background tasks of controls only within their bound, and not
// for the task they are called on. The C rows are those of
// otfabric/engineering standards/concurrency.md.

// operateSBOw selects and operates the enhanced-security control, whose
// OnExecute then runs in the background.
func operateSBOw(t *testing.T, c *Client, n uint8) {
	t.Helper()
	ctx := context.Background()
	ref := mustParseRef(t, ctlSBOw)
	if err := c.SelectWithValue(ctx, ref, boolParams(n)); err != nil {
		t.Fatalf("SelectWithValue: %v", err)
	}
	if err := c.Operate(ctx, ref, boolParams(n)); err != nil {
		t.Fatalf("Operate: %v", err)
	}
}

// C4: Close called from OnExecute returns: it does not wait for the task
// it is called on.
func TestClose_FromOnExecute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var srv *Server
		closed := make(chan struct{})
		srv = controlServer(t, ControlHandler{
			OnExecute: func(context.Context, ControlRequest) error {
				srv.Close()
				close(closed)
				return nil
			},
		})
		c := controlClient(t, srv)
		operateSBOw(t, c, 1)
		select {
		case <-closed:
		case <-time.After(time.Hour):
			t.Fatal("Close from OnExecute did not return")
		}
		if n := srv.bg.abandoned.Load(); n != 0 {
			t.Errorf("abandoned = %d, want 0: Close skipped its own task", n)
		}
		srv.bg.waitIdle()
	})
}

// C4: Shutdown called from OnExecute returns.
func TestShutdown_FromOnExecute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var srv *Server
		shut := make(chan error, 1)
		srv = controlServer(t, ControlHandler{
			OnExecute: func(context.Context, ControlRequest) error {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				shut <- srv.Shutdown(ctx)
				return nil
			},
		})
		c := controlClient(t, srv)
		operateSBOw(t, c, 2)
		select {
		case err := <-shut:
			if err != nil {
				t.Errorf("Shutdown from OnExecute = %v, want nil: it does not wait for its own task", err)
			}
		case <-time.After(time.Hour):
			t.Fatal("Shutdown from OnExecute did not return")
		}
		srv.bg.waitIdle()
	})
}

// C11, C6: an OnExecute that ignores its context does not hold Shutdown
// past its context. The task stays counted as abandoned until it returns,
// and then nothing runs in the background.
func TestShutdown_OnExecuteIgnoresContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		srv := controlServer(t, ControlHandler{
			OnExecute: func(context.Context, ControlRequest) error {
				close(entered)
				<-release
				return nil
			},
		})
		c := controlClient(t, srv)
		operateSBOw(t, c, 3)
		<-entered

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		if err := srv.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown = %v, want DeadlineExceeded", err)
		}
		if d := time.Since(start); d != time.Second {
			t.Errorf("Shutdown took %v, its context 1s", d)
		}
		if n := srv.bg.abandoned.Load(); n != 1 {
			t.Errorf("abandoned = %d, want 1", n)
		}
		srv.bg.mu.Lock()
		running := len(srv.bg.running)
		srv.bg.mu.Unlock()
		if running != 1 {
			t.Errorf("%d background tasks tracked, want the abandoned one", running)
		}

		close(release)
		srv.bg.waitIdle()
		synctest.Wait()
	})
}

// C11: Close waits at most closeTaskBudget for an OnExecute that ignores
// its context.
func TestClose_OnExecuteIgnoresContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		srv := controlServer(t, ControlHandler{
			OnExecute: func(context.Context, ControlRequest) error {
				close(entered)
				<-release
				return nil
			},
		})
		c := controlClient(t, srv)
		operateSBOw(t, c, 4)
		<-entered

		start := time.Now()
		srv.Close()
		if d := time.Since(start); d != closeTaskBudget {
			t.Errorf("Close took %v, its budget %v", d, closeTaskBudget)
		}
		if n := srv.bg.abandoned.Load(); n != 1 {
			t.Errorf("abandoned = %d, want 1", n)
		}
		close(release)
		srv.bg.waitIdle()
	})
}

// C11: past its context, stop counts every task that still runs as
// abandoned, and not one that returned meanwhile.
func TestBackgroundTasks_StopCountsRunningTasks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b backgroundTasks
		release := make(chan struct{})
		b.start(func(context.Context) { <-release })          // ignores its context
		b.start(func(life context.Context) { <-life.Done() }) // returns at stop
		b.start(func(context.Context) { <-release })          // ignores its context
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := b.stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("stop = %v, want DeadlineExceeded", err)
		}
		if n := b.abandoned.Load(); n != 2 {
			t.Errorf("abandoned = %d, want 2 (the task that returned at stop is not)", n)
		}
		close(release)
		b.waitIdle()
	})
}

// stop does not wait for its caller's own task, and stops waiting for the
// others at its context.
func TestBackgroundTasks_StopBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b backgroundTasks
		own := make(chan error, 1)
		release := make(chan struct{})
		b.start(func(context.Context) { <-release })
		b.start(func(context.Context) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			own <- b.stop(ctx)
		})
		if err := <-own; !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("stop from a task = %v, want DeadlineExceeded (the other task ignores its context)", err)
		}
		if n := b.abandoned.Load(); n != 1 {
			t.Errorf("abandoned = %d, want 1", n)
		}
		close(release)
		b.waitIdle()
		if err := b.stop(context.Background()); err != nil {
			t.Errorf("second stop = %v", err)
		}
	})
}

// stop called on a task of another server, while this server's task
// runs, cannot tell its caller from this server's task: it waits until
// one task is left, does not wait for it and counts it as abandoned.
// stop without a deadline ends at the 5 s bound.
func TestBackgroundTasks_StopFromAnotherServersTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var a, b backgroundTasks
		release := make(chan struct{})
		b.start(func(context.Context) { <-release }) // ignores its context
		synctest.Wait()
		fromA := make(chan error, 1)
		a.start(func(context.Context) { fromA <- b.stop(context.Background()) })
		if err := <-fromA; err != nil {
			t.Fatalf("b.stop from a's task = %v, want nil", err)
		}
		if n := b.abandoned.Load(); n != 1 {
			t.Errorf("b abandoned = %d, want 1", n)
		}
		start := time.Now()
		if err := b.stop(context.Background()); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 5*time.Second {
			t.Errorf("stop(context.Background()) with a held task = %v after %v, want DeadlineExceeded at 5s", err, time.Since(start))
		}
		close(release)
		b.waitIdle()
		a.waitIdle()
	})
}

// C4: Close called from a time-activated operate's OnOperate or
// CheckSynchro, which run on a background task after operTm, returns.
func TestClose_FromTimeActivatedCallbacks(t *testing.T) {
	for _, from := range []string{"OnOperate", "CheckSynchro"} {
		t.Run(from, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var srv *Server
				closed := make(chan struct{})
				closeServer := func(context.Context, ControlRequest) error {
					srv.Close()
					close(closed)
					return nil
				}
				h := ControlHandler{}
				if from == "OnOperate" {
					h.OnOperate = closeServer
				} else {
					h.CheckSynchro = closeServer
				}
				srv = specControlServer(t, specCF{}, func(s *Server) {
					mustRegister(t, s, "GGIO1.SPCTm", CtlModelDirectNormal, h)
				})
				c := controlClient(t, srv)
				params := OperateParams{CtlVal: BoolCtlVal(true), CtlNum: 1, OperTm: time.Now().Add(time.Second)}
				if from == "CheckSynchro" {
					params.Check = CheckSynchroCheck
				}
				if err := c.Operate(waitCtx(t), mustParseRef(t, ctlTm), params); err != nil {
					t.Fatalf("Operate: %v", err)
				}
				select {
				case <-closed:
				case <-time.After(time.Hour):
					t.Fatalf("Close from %s did not return", from)
				}
				srv.bg.waitIdle()
			})
		})
	}
}
