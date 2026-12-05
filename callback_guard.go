// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-mms"

	"github.com/otfabric/go-iec61850/internal/panicval"
)

// errCallbackRecovered is the error of a call of application code that
// did not return normally.
var errCallbackRecovered = errors.New("iec61850: callback did not return normally")

// callbackGuard records the calls of application code, made on the
// goroutines of this package and of go-mms, that did not return
// normally: each is logged with its stack at error level and counted
// ([ServerStats.CallbacksRecovered] for a server). The process goes on;
// the request concerned is answered with an error.
type callbackGuard struct {
	logger *slog.Logger
	n      atomic.Uint64
}

// recovered logs and counts a call of callback that ended with r and
// returns the error that answers the request. It is called by the
// deferred function that called recover, so the stack it logs is the one
// of the callback. A nil guard (a Server not made by NewServer) only
// returns the error.
func (g *callbackGuard) recovered(callback string, r any, attrs ...any) error {
	if g != nil {
		g.n.Add(1)
		g.logger.Error("iec61850: callback did not return normally",
			append([]any{"callback", callback, "value", panicval.String(r), "stack", string(debug.Stack())}, attrs...)...)
	}
	return fmt.Errorf("%w: %s: %v", errCallbackRecovered, callback, panicval.String(r))
}

// errCallbackExited is the error of a call of application code that
// called runtime.Goexit.
var errCallbackExited = errors.New("iec61850: callback called runtime.Goexit")

// exited logs and counts a call of callback that called runtime.Goexit.
// It is called by a deferred function while the goroutine ends: recover
// does not stop a Goexit, so the caller's deferred cleanup releases what
// the call held. A nil guard does nothing.
func (g *callbackGuard) exited(callback string, attrs ...any) {
	if g == nil {
		return
	}
	g.n.Add(1)
	g.logger.Error("iec61850: callback called runtime.Goexit",
		append([]any{"callback", callback}, attrs...)...)
}

// count returns the number of calls recovered; zero for a nil guard.
func (g *callbackGuard) count() uint64 {
	if g == nil {
		return 0
	}
	return g.n.Load()
}

// accessDenied is the answer to a variable read or write whose callback
// did not return normally: object-access-denied, as for a refused
// SettingGroupHandler callback.
func accessDenied(err error) error {
	return &writeError{err: err, dae: &mms.DataAccessError{Code: mms.DataAccessErrorObjectAccessDenied}}
}

// hook calls the connection hook fn (OnConnect, OnDisconnect) under the
// guard. A hook is a notification: the connection is served on.
func (g *callbackGuard) hook(callback string, fn func(ConnectionEvent), ev ConnectionEvent) {
	normal := false
	defer func() {
		if r := recover(); r != nil {
			_ = g.recovered(callback, r)
		} else if !normal {
			g.exited(callback)
		}
	}()
	fn(ev)
	normal = true
}

// read wraps the Read of a variable.
func (g *callbackGuard) read(domain, item string, fn func(context.Context) (*mms.Value, error)) func(context.Context) (*mms.Value, error) {
	if fn == nil {
		return nil
	}
	return func(ctx context.Context) (v *mms.Value, err error) {
		defer func() {
			if r := recover(); r != nil {
				v, err = nil, accessDenied(g.recovered("Read", r, "domain", domain, "item", item))
			}
		}()
		return fn(ctx)
	}
}

// write wraps the Write of a variable.
func (g *callbackGuard) write(domain, item string, fn func(context.Context, *mms.Value) error) func(context.Context, *mms.Value) error {
	if fn == nil {
		return nil
	}
	return func(ctx context.Context, v *mms.Value) (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = accessDenied(g.recovered("Write", r, "domain", domain, "item", item))
			}
		}()
		return fn(ctx, v)
	}
}

// guardedRegistrar registers the variables of the server model with
// their Read and Write under the guard. The Read and Write of the model
// reach application code: the report buffers, the Clock and the engines'
// handlers.
type guardedRegistrar struct {
	srv *mms.Server
	g   *callbackGuard
	// sec asks the Authorizer before each Read and Write (nil, or without
	// an Authorizer: nothing is added).
	sec *serverSecurity
}

func (r guardedRegistrar) RegisterDomain(name string) error { return r.srv.RegisterDomain(name) }

func (r guardedRegistrar) RegisterNamedVariableList(nvl mms.NamedVariableList) error {
	return r.srv.RegisterNamedVariableList(nvl)
}

func (r guardedRegistrar) RegisterVariable(v mms.Variable) error {
	domain, item := string(v.Name.Domain), string(v.Name.ItemID)
	v.Read = r.g.read(domain, item, r.sec.read(domain, item, v.Read))
	v.Write = r.g.write(domain, item, r.sec.write(domain, item, v.Write))
	return r.srv.RegisterVariable(v)
}

// guardedFileProvider calls an application [mms.FileProvider] under the
// guard: a call that does not return normally answers the file service
// with an error (MMS service error "other").
type guardedFileProvider struct {
	p mms.FileProvider
	g *callbackGuard
}

// done is deferred by every method; it recovers the call and sets *err.
func (f *guardedFileProvider) done(method string, err *error) {
	if r := recover(); r != nil {
		*err = f.g.recovered("FileProvider."+method, r)
	}
}

func (f *guardedFileProvider) List(ctx context.Context, req mms.FileListRequest) (res *mms.FileListResult, err error) {
	defer f.done("List", &err)
	return f.p.List(ctx, req)
}

func (f *guardedFileProvider) Open(ctx context.Context, path string) (h mms.FileHandle, attrs mms.FileAttributes, err error) {
	defer f.done("Open", &err)
	return f.p.Open(ctx, path)
}

func (f *guardedFileProvider) Read(ctx context.Context, h mms.FileHandle, maxBytes int) (data []byte, more bool, err error) {
	defer f.done("Read", &err)
	return f.p.Read(ctx, h, maxBytes)
}

func (f *guardedFileProvider) Close(ctx context.Context, h mms.FileHandle) (err error) {
	defer f.done("Close", &err)
	return f.p.Close(ctx, h)
}

func (f *guardedFileProvider) Delete(ctx context.Context, path string) (err error) {
	defer f.done("Delete", &err)
	return f.p.Delete(ctx, path)
}

func (f *guardedFileProvider) Rename(ctx context.Context, current, next string) (err error) {
	defer f.done("Rename", &err)
	return f.p.Rename(ctx, current, next)
}

func (f *guardedFileProvider) ObtainFile(ctx context.Context, source, destination string) (err error) {
	defer f.done("ObtainFile", &err)
	return f.p.ObtainFile(ctx, source, destination)
}

// authenticator wraps an application [mms.Authenticator]: a call that
// does not return normally rejects the association it was asked about.
func (g *callbackGuard) authenticator(fn mms.Authenticator) mms.Authenticator {
	return func(ctx context.Context, auth *mms.AuthContext) (res mms.AuthResult, err error) {
		defer func() {
			if r := recover(); r != nil {
				res, err = mms.AuthResult{}, g.recovered("Authenticate", r)
			}
		}()
		return fn(ctx, auth)
	}
}

// guardedMetrics calls an application [mms.Metrics] under the guard; a
// call that does not return normally loses that event.
type guardedMetrics struct {
	m mms.Metrics
	g *callbackGuard
}

func (m *guardedMetrics) done(hook string) {
	if r := recover(); r != nil {
		_ = m.g.recovered("Metrics."+hook, r)
	}
}

func (m *guardedMetrics) ObserveRequest(ev mms.RequestEvent) {
	defer m.done("ObserveRequest")
	m.m.ObserveRequest(ev)
}

func (m *guardedMetrics) ObserveConnection(ev mms.ConnectionEvent) {
	defer m.done("ObserveConnection")
	m.m.ObserveConnection(ev)
}

// guardedDropMetrics is a guardedMetrics whose Metrics implements
// [mms.ReportDropObserver]: it keeps that interface, so the report drops
// of [mms.DialOptions.ReportQueue] reach the application's Metrics.
type guardedDropMetrics struct {
	guardedMetrics
	d mms.ReportDropObserver
}

func (m *guardedDropMetrics) ObserveReportDropped(ev mms.ReportDroppedEvent) {
	defer m.done("ObserveReportDropped")
	m.d.ObserveReportDropped(ev)
}

// guardMetrics returns m under g, or nil for a nil m. The result
// implements [mms.ReportDropObserver] when m does.
func guardMetrics(m mms.Metrics, g *callbackGuard) mms.Metrics {
	switch m.(type) {
	case nil, *guardedMetrics, *guardedDropMetrics:
		return m
	}
	if d, ok := m.(mms.ReportDropObserver); ok {
		return &guardedDropMetrics{guardedMetrics: guardedMetrics{m: m, g: g}, d: d}
	}
	return &guardedMetrics{m: m, g: g}
}

// guardedJournal calls an application [mms.JournalProvider] under the
// guard: a call that does not return normally answers the journal
// service with an error. guardJournal keeps the optional interfaces of
// the provider ([mms.JournalQueryProvider], [mms.JournalInitializer]).
type guardedJournal struct {
	p mms.JournalProvider
	g *callbackGuard
}

func (j *guardedJournal) done(method string, err *error) {
	if r := recover(); r != nil {
		*err = j.g.recovered("JournalProvider."+method, r)
	}
}

func (j *guardedJournal) ListJournals(ctx context.Context, domain string) (names []string, err error) {
	defer j.done("ListJournals", &err)
	return j.p.ListJournals(ctx, domain)
}

func (j *guardedJournal) ReadTimeRange(ctx context.Context, domain, journal string, start, stop time.Time, maxEntries int) (res *mms.JournalResult, err error) {
	defer j.done("ReadTimeRange", &err)
	return j.p.ReadTimeRange(ctx, domain, journal, start, stop, maxEntries)
}

func (j *guardedJournal) ReadStartAfter(ctx context.Context, domain, journal string, afterID []byte, afterTime time.Time, maxEntries int) (res *mms.JournalResult, err error) {
	defer j.done("ReadStartAfter", &err)
	return j.p.ReadStartAfter(ctx, domain, journal, afterID, afterTime, maxEntries)
}

func (j *guardedJournal) readJournal(ctx context.Context, q mms.JournalQuery) (res *mms.JournalResult, err error) {
	defer j.done("ReadJournal", &err)
	return j.p.(mms.JournalQueryProvider).ReadJournal(ctx, q)
}

func (j *guardedJournal) initializeJournal(ctx context.Context, domain, journal string, limit *mms.JournalLimit) (deleted uint32, err error) {
	defer j.done("InitializeJournal", &err)
	return j.p.(mms.JournalInitializer).InitializeJournal(ctx, domain, journal, limit)
}

type guardedJournalQuery struct{ *guardedJournal }

func (j guardedJournalQuery) ReadJournal(ctx context.Context, q mms.JournalQuery) (*mms.JournalResult, error) {
	return j.readJournal(ctx, q)
}

type guardedJournalInit struct{ *guardedJournal }

func (j guardedJournalInit) InitializeJournal(ctx context.Context, domain, journal string, limit *mms.JournalLimit) (uint32, error) {
	return j.initializeJournal(ctx, domain, journal, limit)
}

type guardedJournalQueryInit struct{ *guardedJournal }

func (j guardedJournalQueryInit) ReadJournal(ctx context.Context, q mms.JournalQuery) (*mms.JournalResult, error) {
	return j.readJournal(ctx, q)
}

func (j guardedJournalQueryInit) InitializeJournal(ctx context.Context, domain, journal string, limit *mms.JournalLimit) (uint32, error) {
	return j.initializeJournal(ctx, domain, journal, limit)
}

// guardJournal returns p under g with the optional interfaces p has.
func guardJournal(p mms.JournalProvider, g *callbackGuard) mms.JournalProvider {
	j := &guardedJournal{p: p, g: g}
	_, query := p.(mms.JournalQueryProvider)
	_, init := p.(mms.JournalInitializer)
	switch {
	case query && init:
		return guardedJournalQueryInit{j}
	case query:
		return guardedJournalQuery{j}
	case init:
		return guardedJournalInit{j}
	default:
		return j
	}
}

// reportBuffer returns the ReportBuffer newBuffer gives for an RCB, under
// the guard: a call of the buffer or of newBuffer that panics is logged
// and counted. A panicking newBuffer, like a nil result, gives the
// default buffer (nil is returned and the caller installs it).
func (g *callbackGuard) reportBuffer(ldName, rcbItemID string, newBuffer func(ldName, rcbItemID string) ReportBuffer) (buf ReportBuffer) {
	func() {
		defer func() {
			if r := recover(); r != nil {
				_ = g.recovered("NewReportBuffer", r, "rcb", rcbItemID)
				buf = nil
			}
		}()
		buf = newBuffer(ldName, rcbItemID)
	}()
	if buf == nil {
		return nil
	}
	if _, ok := buf.(*MemoryReportBuffer); ok {
		return buf // the library's own: SetRCBBufMax applies to it
	}
	return &guardedReportBuffer{b: buf, g: g, rcb: ldName + "/" + rcbItemID}
}

// guardedReportBuffer calls an application [ReportBuffer] under the
// guard. A call that panics is logged with its stack and counted, and
// answers as an empty buffer would: Append keeps nothing (the entry is
// lost), After, Get, Oldest and Newest find nothing, Len is 0. Report
// delivery for the RCB goes on.
type guardedReportBuffer struct {
	b   ReportBuffer
	g   *callbackGuard
	rcb string
}

func (b *guardedReportBuffer) done(method string) {
	if r := recover(); r != nil {
		_ = b.g.recovered("ReportBuffer."+method, r, "rcb", b.rcb)
	}
}

func (b *guardedReportBuffer) Append(e ReportEntry) (discarded []ReportEntry) {
	defer b.done("Append")
	return b.b.Append(e)
}

func (b *guardedReportBuffer) After(id uint64) (e ReportEntry, ok bool) {
	defer b.done("After")
	return b.b.After(id)
}

func (b *guardedReportBuffer) Get(id uint64) (e ReportEntry, ok bool) {
	defer b.done("Get")
	return b.b.Get(id)
}

func (b *guardedReportBuffer) Oldest() (e ReportEntry, ok bool) {
	defer b.done("Oldest")
	return b.b.Oldest()
}

func (b *guardedReportBuffer) Newest() (e ReportEntry, ok bool) {
	defer b.done("Newest")
	return b.b.Newest()
}

func (b *guardedReportBuffer) Remove(id uint64) {
	defer b.done("Remove")
	b.b.Remove(id)
}

func (b *guardedReportBuffer) Purge() {
	defer b.done("Purge")
	b.b.Purge()
}

func (b *guardedReportBuffer) Len() (n int) {
	defer b.done("Len")
	return b.b.Len()
}

// guardClock returns c under the guard: a Now or Quality that panics is
// logged with its stack and counted and answered by [SystemClock]. Nil
// stays nil ([SystemClock]).
func guardClock(c Clock, g *callbackGuard) Clock {
	if c == nil {
		return nil
	}
	if _, ok := c.(SystemClock); ok {
		return c
	}
	return &guardedClock{c: c, g: g}
}

type guardedClock struct {
	c Clock
	g *callbackGuard
}

func (c *guardedClock) Now() (t time.Time) {
	defer func() {
		if r := recover(); r != nil {
			_ = c.g.recovered("Clock.Now", r)
			t = SystemClock{}.Now()
		}
	}()
	return c.c.Now()
}

// errClockFailed tells the server's sampler that a reading failed.
var errClockFailed = errors.New("iec61850: Clock did not return normally")

// sample is one reading of the Clock for the server's sampler. A call
// that does not return normally is logged and counted as by Now and
// Quality, and then fails the reading: the sampler keeps its previous
// reading (or stamps the host time, not synchronised) and calls the
// Clock again stamp.Refresh later. Since v1.32.0.
func (c *guardedClock) sample() (time.Time, uint8) {
	callback, normal := "Clock.Now", false
	t, q := func() (time.Time, uint8) {
		defer func() {
			if !normal {
				if r := recover(); r != nil {
					_ = c.g.recovered(callback, r) // here, with the Clock's frames in the stack
				} else {
					c.g.exited(callback) // runtime.Goexit: the reading fails as the goroutine ends
				}
			}
		}()
		t := c.c.Now()
		callback = "Clock.Quality"
		q := encodeTimeQuality(c.c.Quality())
		normal = true
		return t, q
	}()
	if !normal {
		panic(errClockFailed)
	}
	return t, q
}

func (c *guardedClock) Quality() (q TimeQuality) {
	defer func() {
		if r := recover(); r != nil {
			_ = c.g.recovered("Clock.Quality", r)
			q = SystemClock{}.Quality()
		}
	}()
	return c.c.Quality()
}
