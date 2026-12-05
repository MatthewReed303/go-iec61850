// SPDX-License-Identifier: MIT

package obs

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// LogQueue is the number of log records a Logs lane holds.
const LogQueue = 256

// Logs delivers the records of a *slog.Logger to the application's
// slog.Handler on a lane of its own. The logger it returns never calls
// the application's handler: Handle queues a copy of the record, and
// WithAttrs and WithGroup are applied to the application's handler on
// the lane's goroutine, when a record of the derived logger is
// delivered.
//
// Enabled answers from what the application's handler answered on the
// lane's goroutine: a level the handler has not been asked about yet is
// enabled, and so is one it last declined more than [EnabledTTL] ago,
// so that a level the handler enables later (a slog.LevelVar) is seen
// within that time. Enabled is false while the lane is full (the record
// is counted as dropped and not built).
type Logs struct {
	lane *Lane[logItem]
	l    *slog.Logger
	// declined holds, per standard level (Debug, Info, Warn, Error),
	// the host time in Unix nanoseconds until which the application's
	// handler is taken to decline it; zero when it accepts or was not
	// asked.
	declined [4]atomic.Int64
}

// EnabledTTL is how long a level the application's handler declined is
// taken to stay declined.
const EnabledTTL = time.Second

// levelIndex is the index in Logs.declined of a standard level, or -1.
func levelIndex(l slog.Level) int {
	switch l {
	case slog.LevelDebug:
		return 0
	case slog.LevelInfo:
		return 1
	case slog.LevelWarn:
		return 2
	case slog.LevelError:
		return 3
	}
	return -1
}

type logItem struct {
	h *logHandler
	r slog.Record
}

// NewLogs returns the lane of base's handler. A nil base gives a Logs
// whose logger discards everything and that never starts a goroutine.
// onExit, if not nil, is called when the application's handler called
// runtime.Goexit.
func NewLogs(base *slog.Logger, onExit func()) *Logs {
	x := &Logs{}
	if base == nil {
		x.l = slog.New(discard{})
		return x
	}
	// A handler that panics is not logged through itself: the panic is
	// only counted.
	x.lane = New(LogQueue, x.deliver, nil, onExit)
	x.l = slog.New(&logHandler{x: x, app: base.Handler()})
	return x
}

// Logger returns the logger whose records go through the lane.
func (x *Logs) Logger() *slog.Logger { return x.l }

// Stats returns the counts of the lane; zero without a handler.
func (x *Logs) Stats() Stats {
	if x == nil || x.lane == nil {
		return Stats{}
	}
	return x.lane.Stats()
}

// Flush is [Lane.Flush] of the lane.
func (x *Logs) Flush(ctx context.Context) error {
	if x == nil || x.lane == nil {
		return nil
	}
	return x.lane.Flush(ctx)
}

// Shut is [Lane.Shut] of the lane.
func (x *Logs) Shut() {
	if x != nil && x.lane != nil {
		x.lane.Shut()
	}
}

// Close is [Lane.Close] of the lane.
func (x *Logs) Close(ctx context.Context) error {
	if x == nil || x.lane == nil {
		return nil
	}
	return x.lane.Close(ctx)
}

func (x *Logs) deliver(it logItem) {
	h := it.h.handler()
	ctx := context.Background()
	enabled := h.Enabled(ctx, it.r.Level)
	if i := levelIndex(it.r.Level); i >= 0 {
		until := int64(0)
		if !enabled {
			until = time.Now().Add(EnabledTTL).UnixNano()
		}
		x.declined[i].Store(until)
	}
	if enabled {
		_ = h.Handle(ctx, it.r)
	}
}

// logHandler is the handler of the logger of Logs. The application's
// handler with this handler's attributes and groups is derived once, on
// the lane's goroutine.
type logHandler struct {
	x *Logs

	app    slog.Handler // the application's handler, for the root
	parent *logHandler  // nil for the root
	attrs  []slog.Attr
	group  string

	once    sync.Once
	derived slog.Handler
}

// handler returns the application's handler with h's attributes and
// groups. It runs application code (WithAttrs, WithGroup): only the
// lane's goroutine calls it.
func (h *logHandler) handler() slog.Handler {
	h.once.Do(func() {
		// Kept if WithAttrs or WithGroup does not return normally.
		h.derived = discard{}
		switch {
		case h.parent == nil:
			h.derived = h.app
		case h.group != "":
			h.derived = h.parent.handler().WithGroup(h.group)
		default:
			h.derived = h.parent.handler().WithAttrs(h.attrs)
		}
	})
	return h.derived
}

func (h *logHandler) Enabled(_ context.Context, level slog.Level) bool {
	if i := levelIndex(level); i >= 0 {
		if until := h.x.declined[i].Load(); until != 0 && time.Now().UnixNano() < until {
			return false
		}
	}
	if h.x.lane.Full() {
		h.x.lane.Drop()
		return false
	}
	return true
}

func (h *logHandler) Handle(_ context.Context, r slog.Record) error {
	h.x.lane.Put(logItem{h: h, r: r.Clone()})
	return nil
}

func (h *logHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	return &logHandler{x: h.x, parent: h, attrs: attrs}
}

func (h *logHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return &logHandler{x: h.x, parent: h, group: name}
}

// discard is a slog.Handler that discards everything.
type discard struct{}

func (discard) Enabled(context.Context, slog.Level) bool  { return false }
func (discard) Handle(context.Context, slog.Record) error { return nil }
func (d discard) WithAttrs([]slog.Attr) slog.Handler      { return d }
func (d discard) WithGroup(string) slog.Handler           { return d }
