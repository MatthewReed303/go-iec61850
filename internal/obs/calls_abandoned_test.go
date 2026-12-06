// SPDX-License-Identifier: MIT

package obs

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

func wantCalls(t *testing.T, q *Lane[int], total uint64, running int) {
	t.Helper()
	if gotTotal, gotRunning := q.CallsAbandoned(); gotTotal != total || gotRunning != running {
		t.Errorf("CallsAbandoned = %d, %d; want %d, %d", gotTotal, gotRunning, total, running)
	}
}

// A deliver call that does not return when Close stops waiting is counted
// in CallsAbandoned once, however many Close calls stop waiting for it,
// and as running until it returns.
func TestLane_CloseCountsTheCallInProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{hold: 0, release: make(chan struct{})}
		q := New(4, r.deliver, nil, nil)
		q.Put(0)
		synctest.Wait()
		for range 2 {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			if err := q.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Close = %v, want context.DeadlineExceeded", err)
			}
			cancel()
			wantCalls(t, q, 1, 1)
		}
		close(r.release)
		synctest.Wait()
		wantCalls(t, q, 1, 0)
	})
}

// Close called from another lane's goroutine while this lane delivers
// counts this lane's call in progress, as it does not wait for it.
func TestLane_CloseFromAnotherLaneCountsTheCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{hold: 1, release: make(chan struct{})}
		b := New(4, r.deliver, nil, nil)
		b.Put(1)
		synctest.Wait()
		closed := make(chan error, 1)
		a := New(4, func(int) { closed <- b.Close(context.Background()) }, nil, nil)
		a.Put(0)
		if err := <-closed; err != nil {
			t.Fatalf("Close from another lane = %v", err)
		}
		wantCalls(t, b, 1, 1)
		close(r.release)
		synctest.Wait()
		wantCalls(t, b, 1, 0)
		wantCalls(t, a, 0, 0)
	})
}

// An abandoned call that ends its goroutine with runtime.Goexit is no
// longer counted as running.
func TestLane_AbandonedCallGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		q := New(4, func(int) {
			<-release
			runtime.Goexit()
		}, nil, nil)
		q.Put(0)
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := q.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close = %v, want context.DeadlineExceeded", err)
		}
		wantCalls(t, q, 1, 1)
		close(release)
		synctest.Wait()
		wantCalls(t, q, 1, 0)
	})
}
