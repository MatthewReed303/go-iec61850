// SPDX-License-Identifier: MIT

package obs

import (
	"context"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// appHandler records what the application's handler is asked, on which
// goroutine, and can hold Handle.
type appHandler struct {
	mu       sync.Mutex
	records  []string
	attrs    []string
	enabled  atomic.Int32 // the lowest level enabled
	asked    atomic.Int32
	derives  atomic.Int32
	hold     chan struct{}
	holding  atomic.Bool
	groupPfx string
}

func newAppHandler() *appHandler {
	h := &appHandler{}
	h.enabled.Store(int32(slog.LevelDebug))
	return h
}

func (h *appHandler) Enabled(_ context.Context, l slog.Level) bool {
	h.asked.Add(1)
	return int32(l) >= h.enabled.Load()
}

func (h *appHandler) Handle(_ context.Context, r slog.Record) error {
	if h.holding.Load() {
		<-h.hold
	}
	var attrs string
	r.Attrs(func(a slog.Attr) bool {
		attrs += a.Key + "=" + a.Value.String() + " "
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, h.groupPfx+r.Message)
	h.attrs = append(h.attrs, attrs)
	h.mu.Unlock()
	return nil
}

func (h *appHandler) WithAttrs(as []slog.Attr) slog.Handler {
	h.derives.Add(1)
	return h
}

func (h *appHandler) WithGroup(name string) slog.Handler {
	h.derives.Add(1)
	return h
}

func (h *appHandler) got() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.records...)
}

func TestLogs_NilBaseDiscards(t *testing.T) {
	x := NewLogs(nil, nil)
	x.Logger().Info("dropped")
	if x.Logger().Enabled(context.Background(), slog.LevelError) {
		t.Error("the discard logger is enabled")
	}
	h := x.Logger().Handler()
	if h.WithAttrs(nil) != h || h.WithGroup("g") != h || h.Handle(context.Background(), slog.Record{}) != nil {
		t.Error("discard handler")
	}
	if x.Stats() != (Stats{}) || x.Flush(context.Background()) != nil || x.Close(context.Background()) != nil {
		t.Error("a Logs without a handler has no lane")
	}
	x.Shut()
}

func TestLogs_DeliversOffTheCallerAndDerivesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAppHandler()
		x := NewLogs(slog.New(h), nil)
		l := x.Logger().With("k", "v").WithGroup("g")
		if hd := x.Logger().Handler(); l != l.WithGroup("") || hd.WithAttrs(nil) != hd || hd.WithGroup("") != hd {
			t.Error("an empty group or attribute list derives a new handler")
		}
		if h.derives.Load() != 0 {
			t.Fatal("With and WithGroup called the application's handler")
		}
		l.Info("one")
		l.Info("two")
		if err := x.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := h.got(); len(got) != 2 || got[0] != "one" || got[1] != "two" {
			t.Fatalf("records %v", got)
		}
		if n := h.derives.Load(); n != 2 {
			t.Fatalf("handler derived %d times, want 2 (once per With)", n)
		}
		if st := x.Stats(); st.Delivered != 2 {
			t.Fatalf("stats %+v", st)
		}
		x.Shut()
		if err := x.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

// A level the application's handler declines is not built for EnabledTTL;
// after it, the handler is asked again (a LevelVar raised meanwhile).
func TestLogs_EnabledFollowsTheHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAppHandler()
		h.enabled.Store(int32(slog.LevelInfo))
		x := NewLogs(slog.New(h), nil)
		l := x.Logger()
		ctx := context.Background()
		if !l.Enabled(ctx, slog.LevelDebug) {
			t.Fatal("a level not asked about yet is not enabled")
		}
		l.Debug("declined")
		if err := x.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(h.got()) != 0 {
			t.Fatal("a declined record was handled")
		}
		if l.Enabled(ctx, slog.LevelDebug) {
			t.Fatal("a declined level is enabled within EnabledTTL")
		}
		if !l.Enabled(ctx, slog.LevelWarn) || !l.Enabled(ctx, slog.LevelDebug+1) {
			t.Fatal("other levels are not enabled")
		}
		h.enabled.Store(int32(slog.LevelDebug))
		time.Sleep(EnabledTTL)
		if !l.Enabled(ctx, slog.LevelDebug) {
			t.Fatal("a declined level is not asked again after EnabledTTL")
		}
		l.Debug("accepted")
		if err := x.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := h.got(); len(got) != 1 || got[0] != "accepted" {
			t.Fatalf("records %v", got)
		}
	})
}

// Each standard level is remembered on its own: declining one does not
// decline the levels the handler was not asked about yet.
func TestLogs_EachStandardLevelDeclinedOnItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAppHandler()
		h.enabled.Store(int32(slog.LevelError + 1))
		x := NewLogs(slog.New(h), nil)
		l := x.Logger()
		ctx := context.Background()
		levels := []slog.Level{slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError}
		for i, lv := range levels {
			for _, next := range levels[i:] {
				if !l.Enabled(ctx, next) {
					t.Fatalf("after declining the levels below %v, %v is not enabled", lv, next)
				}
			}
			l.Log(ctx, lv, "declined")
			if err := x.Flush(t.Context()); err != nil {
				t.Fatal(err)
			}
			if l.Enabled(ctx, lv) {
				t.Fatalf("%v declined by the handler is enabled within EnabledTTL", lv)
			}
		}
		if len(h.got()) != 0 {
			t.Fatalf("declined records were handled: %v", h.got())
		}
	})
}

// While the application's handler is held the caller goes on; records
// beyond the queue are dropped and counted without being built.
func TestLogs_FullQueueDrops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAppHandler()
		h.hold = make(chan struct{})
		h.holding.Store(true)
		x := NewLogs(slog.New(h), nil)
		l := x.Logger()
		l.Info("held")
		synctest.Wait()
		for range LogQueue + 10 {
			l.Info("queued")
		}
		if st := x.Stats(); st.Dropped != 10 {
			t.Fatalf("dropped %d, want 10", st.Dropped)
		}
		h.holding.Store(false)
		close(h.hold)
		if err := x.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		if n := len(h.got()); n != LogQueue+1 {
			t.Fatalf("%d records handled, want %d", n, LogQueue+1)
		}
	})
}

// A handler whose WithAttrs or WithGroup ends the goroutine leaves the
// derived logger discarding; onExit is told.
func TestLogs_DeriveGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exits := 0
		x := NewLogs(slog.New(goexitDerive{}), func() { exits++ })
		x.Logger().With("k", "v").Info("lost")
		x.Logger().Info("kept")
		if err := x.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if exits != 1 || x.Stats().Exited != 1 {
			t.Fatalf("exits %d stats %+v", exits, x.Stats())
		}
	})
}

type goexitDerive struct{}

func (goexitDerive) Enabled(context.Context, slog.Level) bool  { return true }
func (goexitDerive) Handle(context.Context, slog.Record) error { return nil }
func (goexitDerive) WithAttrs([]slog.Attr) slog.Handler        { runtime.Goexit(); return nil }
func (goexitDerive) WithGroup(string) slog.Handler             { runtime.Goexit(); return nil }
