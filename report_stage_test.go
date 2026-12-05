// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
)

// Tests of the stage of an application ReportBuffer (report_stage.go):
// order, overflow, delivery, the restore option and the bounds of Stop
// and Close.

// stagedServer serves specModel with buf as the BRCB's buffer.
func stagedServer(t *testing.T, buf ReportBuffer, opts ServerOptions) (*Server, *ReportEngine, *rcbRuntime) {
	t.Helper()
	opts.NewReportBuffer = func(_, rcb string) ReportBuffer {
		if rcb == specBRCB {
			return buf
		}
		return nil
	}
	srv, err := NewServer(specModel(), opts)
	if err != nil {
		t.Fatal(err)
	}
	engine := srv.EnableReports()
	t.Cleanup(srv.Close)
	return srv, engine, engine.rcbs["LD1/"+specBRCB]
}

// gatedBuffer is an application ReportBuffer whose Append waits for
// open while a gate is set.
type gatedBuffer struct {
	*MemoryReportBuffer
	mu      sync.Mutex
	gate    chan struct{} // nil: Append does not wait
	waiting chan struct{} // receives once per Append that waits
}

func newGatedBuffer() *gatedBuffer {
	return &gatedBuffer{MemoryReportBuffer: NewMemoryReportBuffer(0, 0), waiting: make(chan struct{}, 64)}
}

// close sets a gate and returns the function that opens it.
func (b *gatedBuffer) close() (open func()) {
	g := make(chan struct{})
	b.mu.Lock()
	b.gate = g
	b.mu.Unlock()
	return func() {
		b.mu.Lock()
		b.gate = nil
		b.mu.Unlock()
		close(g)
	}
}

func (b *gatedBuffer) Append(e ReportEntry) []ReportEntry {
	b.mu.Lock()
	g := b.gate
	b.mu.Unlock()
	if g != nil {
		b.waiting <- struct{}{}
		<-g
	}
	return b.MemoryReportBuffer.Append(e)
}

func awaitWaiting(t *testing.T, b *gatedBuffer) {
	t.Helper()
	select {
	case <-b.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("Append was not called")
	}
}

func reportValue(t *testing.T, r *ReportIndication) int64 {
	t.Helper()
	if len(r.Values) == 0 {
		t.Fatal("report without values")
	}
	v, err := r.Values[0].Int64()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// An entry created while the stage is full is lost: it is counted and,
// as an entry the buffer cannot store, gives BufOvfl=TRUE in the first
// report after the enable (IEC 61850-7-2 §17.2.3.2.2.8). The entries
// staged before it are applied in order and replayed.
func TestReportBufferStage_OverflowSetsBufOvfl(t *testing.T) {
	buf := newGatedBuffer()
	srv, _, rt := stagedServer(t, buf, ServerOptions{ReportBufferStage: 2})
	ctx := context.Background()
	open := buf.close()
	srv.SetValue(ctx, specModKey, mms.NewInteger(1)) // being applied
	awaitWaiting(t, buf)
	for v := range int64(4) {
		srv.SetValue(ctx, specModKey, mms.NewInteger(v+2)) // 2, 3 staged; 4, 5 lost
	}
	if n := srv.Stats().ReportBufferStageOverflows; n != 2 {
		t.Errorf("ReportBufferStageOverflows = %d, want 2", n)
	}
	rt.mu.Lock()
	discarded, staged := rt.discarded, rt.stage.pending()
	rt.mu.Unlock()
	if !discarded || staged != 2 {
		t.Errorf("discarded = %v, %d staged; want true, 2", discarded, staged)
	}
	open()
	waitStageApplied(t, rt)
	if n := bufferLen(rt); n != 3 {
		t.Errorf("buffer holds %d entries, want 3", n)
	}

	c := dialLoopback(t, ctx, srv)
	sub := subscribeRCB(t, c, "rpt_brcb01", specBRCB, true)
	for k, want := range []int64{1, 2, 3} {
		r := recvReport(t, sub)
		if v := reportValue(t, r); v != want {
			t.Errorf("report %d value = %d, want %d", k, v, want)
		}
		if id := decodeEntryID(r.EntryID); id != uint64(want) {
			t.Errorf("report %d EntryID = %d, want %d", k, id, want)
		}
		if r.BufOvfl != (k == 0) {
			t.Errorf("report %d BufOvfl = %v", k, r.BufOvfl)
		}
	}
	expectNoReport(t, sub, 200*time.Millisecond)
}

// A GI removed while the stage is full is not queued; one whose append
// still waits leaves the stage with it.
func TestBufferStage_RemoveAndPurge(t *testing.T) {
	b := NewMemoryReportBuffer(0, 0)
	s := newBufferStage(b, 2)
	if s.limit != 2 || newBufferStage(b, 0).limit != DefaultReportBufferStage {
		t.Fatal("limit")
	}
	if !s.pushAppend(entryOf(1, 1)) || !s.pushAppend(entryOf(2, 2)) || s.pushAppend(entryOf(3, 3)) {
		t.Fatal("pushAppend over the limit")
	}
	s.remove(1) // waits: taken out of the stage
	if _, ok := s.staged(1); ok || s.pending() != 1 {
		t.Fatalf("staged append not removed: %d pending", s.pending())
	}
	s.remove(9) // not staged: queued
	if s.pending() != 2 {
		t.Fatalf("%d pending, want 2", s.pending())
	}
	s.remove(8) // full: dropped
	if s.pending() != 2 {
		t.Fatalf("removal queued over the limit: %d pending", s.pending())
	}
	for {
		applied, discarded := s.applyNext()
		if !applied {
			break
		}
		if discarded != nil {
			t.Errorf("discarded %v", discarded)
		}
	}
	if b.Len() != 1 {
		t.Errorf("buffer holds %d entries, want 1", b.Len())
	}
	s.pushAppend(entryOf(3, 3))
	s.purge()
	if s.pending() != 1 {
		t.Fatalf("purge: %d pending, want 1", s.pending())
	}
	s.applyNext()
	if b.Len() != 0 {
		t.Errorf("purge not applied: %d entries", b.Len())
	}
	if e, ok := s.fetch(3); ok {
		t.Errorf("fetched %d after the purge", e.ID)
	}
}

func TestEntryIndex(t *testing.T) {
	x := &entryIndex{}
	if _, ok := x.oldest(); ok {
		t.Error("oldest of an empty index")
	}
	if _, ok := x.newest(); ok {
		t.Error("newest of an empty index")
	}
	for _, id := range []uint64{2, 4, 3, 1} {
		x.add(entryOf(id))
	}
	gi := entryOf(3)
	gi.GI = true
	x.add(gi) // replaces 3
	var ids []uint64
	for m, ok := x.after(0); ok; m, ok = x.after(m.id) {
		ids = append(ids, m.id)
	}
	if fmt.Sprint(ids) != "[1 2 3 4]" {
		t.Fatalf("ids = %v", ids)
	}
	if m, _ := x.after(2); !m.gi || !m.entry().GI || m.entry().TimeOfEntry != entryOf(3).TimeOfEntry {
		t.Error("entry 3 not replaced by the GI entry")
	}
	if _, ok := x.after(^uint64(0)); ok {
		t.Error("an entry after the largest ID")
	}
	if !x.remove(3) || x.remove(3) || x.has(3) || !x.remove(1) || x.remove(7) {
		t.Error("remove")
	}
	if o, _ := x.oldest(); o.id != 2 {
		t.Errorf("oldest = %d", o.id)
	}
	if n, _ := x.newest(); n.id != 4 {
		t.Errorf("newest = %d", n.id)
	}
	x.reset()
	if x.has(2) {
		t.Error("reset")
	}
}

// The entries of an application buffer are delivered while its Append
// does not return: the stage holds them.
func TestReportBufferStage_DeliversWhileAppendWaits(t *testing.T) {
	buf := newGatedBuffer()
	srv, _, _ := stagedServer(t, buf, ServerOptions{})
	ctx := context.Background()
	c := dialLoopback(t, ctx, srv)
	sub := subscribeRCB(t, c, "rpt_brcb01", specBRCB, true)
	open := buf.close()
	defer open()
	srv.SetValue(ctx, specModKey, mms.NewInteger(5))
	awaitWaiting(t, buf)
	if v := reportValue(t, recvReport(t, sub)); v != 5 {
		t.Errorf("value = %d, want 5", v)
	}
}

// Entries already applied to the buffer are read back with Get: a
// resync to one of them and the replay that follows.
func TestReportBufferStage_ReplaysAppliedEntries(t *testing.T) {
	buf := &trapBuffer{MemoryReportBuffer: NewMemoryReportBuffer(0, 0)}
	srv, _, rt := stagedServer(t, buf, ServerOptions{})
	ctx := context.Background()
	for v := range int64(3) {
		srv.SetValue(ctx, specModKey, mms.NewInteger(v+1))
	}
	waitStageApplied(t, rt)
	c := dialLoopback(t, ctx, srv)
	if err := rawWrite(c, specBRCB+"$EntryID", mms.NewOctetString(encodeEntryID(1))); err != nil {
		t.Fatalf("resync: %v", err)
	}
	if err := rawWrite(c, specBRCB+"$EntryID", mms.NewOctetString(encodeEntryID(9))); err == nil {
		t.Error("resync to an unknown entry accepted")
	}
	if err := rawWrite(c, specBRCB+"$EntryID", mms.NewOctetString(encodeEntryID(1))); err != nil {
		t.Fatalf("resync: %v", err)
	}
	buf.get.Store(1) // the sender's first Get ends its goroutine
	sub := subscribeRCB(t, c, "rpt_brcb01", specBRCB, true)
	for _, want := range []int64{2, 3} {
		r := recvReport(t, sub)
		if v := reportValue(t, r); v != want || r.BufOvfl {
			t.Errorf("value = %d BufOvfl = %v, want %d, false", v, r.BufOvfl, want)
		}
	}
	expectNoReport(t, sub, 200*time.Millisecond)
	if srv.Stats().CallbacksRecovered == 0 {
		t.Error("the Goexit in Get was not counted")
	}
}

// holeBuffer has lost some entries (a corrupt store): Get does not find
// them although Append kept them.
type holeBuffer struct {
	*MemoryReportBuffer
	missing map[uint64]bool
}

func (b *holeBuffer) Get(id uint64) (ReportEntry, bool) {
	if b.missing[id] {
		return ReportEntry{}, false
	}
	return b.MemoryReportBuffer.Get(id)
}

// An entry the buffer no longer has when it is to be sent is a loss:
// the next report carries BufOvfl=TRUE.
func TestReportBufferStage_EntryGoneFromBufferSetsBufOvfl(t *testing.T) {
	buf := &holeBuffer{MemoryReportBuffer: NewMemoryReportBuffer(0, 0), missing: map[uint64]bool{1: true}}
	srv, _, rt := stagedServer(t, buf, ServerOptions{})
	ctx := context.Background()
	srv.SetValue(ctx, specModKey, mms.NewInteger(1))
	srv.SetValue(ctx, specModKey, mms.NewInteger(2))
	waitStageApplied(t, rt)
	c := dialLoopback(t, ctx, srv)
	sub := subscribeRCB(t, c, "rpt_brcb01", specBRCB, true)
	r := recvReport(t, sub)
	if v := reportValue(t, r); v != 2 || !r.BufOvfl || decodeEntryID(r.EntryID) != 2 {
		t.Errorf("value = %d BufOvfl = %v EntryID = %d, want 2, true, 2", v, r.BufOvfl, decodeEntryID(r.EntryID))
	}
	expectNoReport(t, sub, 200*time.Millisecond)
}

// orderBuffer records the IDs appended, and is slow.
type orderBuffer struct {
	*MemoryReportBuffer
	mu  sync.Mutex
	ids []uint64
}

func (b *orderBuffer) Append(e ReportEntry) []ReportEntry {
	time.Sleep(50 * time.Microsecond)
	b.mu.Lock()
	b.ids = append(b.ids, e.ID)
	b.mu.Unlock()
	return b.MemoryReportBuffer.Append(e)
}

// The entries of an RCB reach the buffer and the client in the order
// they were created, whether delivered from the stage or read back from
// the buffer.
func TestReportBufferStage_KeepsOrder(t *testing.T) {
	const n = 300
	buf := &orderBuffer{MemoryReportBuffer: NewMemoryReportBuffer(0, 0)}
	srv, _, rt := stagedServer(t, buf, ServerOptions{})
	ctx := context.Background()
	c := dialLoopback(t, ctx, srv)
	sub := subscribeRCB(t, c, "rpt_brcb01", specBRCB, true)
	for v := range int64(n) {
		srv.SetValue(ctx, specModKey, mms.NewInteger(v+1))
	}
	for k := range int64(n) {
		r := recvReport(t, sub)
		if v, id := reportValue(t, r), decodeEntryID(r.EntryID); v != k+1 || id != uint64(k+1) || r.BufOvfl {
			t.Fatalf("report %d: value %d EntryID %d BufOvfl %v", k, v, id, r.BufOvfl)
		}
	}
	waitStageApplied(t, rt)
	buf.mu.Lock()
	defer buf.mu.Unlock()
	if len(buf.ids) != n {
		t.Fatalf("%d appends, want %d", len(buf.ids), n)
	}
	for i, id := range buf.ids {
		if id != uint64(i+1) {
			t.Fatalf("append %d has ID %d", i, id)
		}
	}
}

// lockProbeBuffer records, for each Append, whether it ran on the
// goroutine that called SetValue and whether the RCB's lock was held.
type lockProbeBuffer struct {
	*MemoryReportBuffer
	rt       atomic.Pointer[rcbRuntime]
	sameG    atomic.Bool
	locked   atomic.Bool
	appended chan struct{}
}

func (b *lockProbeBuffer) Append(e ReportEntry) []ReportEntry {
	b.sameG.Store(calledFrom("TestReportBuffer_SynchronousOptionIgnored"))
	if rt := b.rt.Load(); rt != nil {
		// Another goroutine takes the RCB's lock: it gets it unless the
		// caller holds it while Append runs. A TryLock here would also fail
		// while another goroutine held the lock for a moment.
		got := make(chan struct{})
		go func() {
			rt.mu.Lock()
			close(got)
			rt.mu.Unlock()
		}()
		select {
		case <-got:
			b.locked.Store(false)
		case <-time.After(time.Second):
			b.locked.Store(true)
		}
	}
	b.appended <- struct{}{}
	return b.MemoryReportBuffer.Append(e)
}

// calledFrom reports whether a function whose name contains fn is on the
// calling goroutine's stack, walked until it is exhausted.
func calledFrom(fn string) bool {
	pcs := make([]uintptr, 64)
	for {
		n := runtime.Callers(1, pcs)
		if n < len(pcs) {
			pcs = pcs[:n]
			break
		}
		pcs = make([]uintptr, 2*len(pcs))
	}
	frames := runtime.CallersFrames(pcs)
	for {
		f, more := frames.Next()
		if strings.Contains(f.Function, fn) {
			return true
		}
		if !more {
			return false
		}
	}
}

// An application buffer is called on the engine's goroutine with no lock
// held, also with SynchronousReportBuffer set: since v1.32.0 no option
// restores the calls on the goroutine of SetValue with the RCB's lock
// held (ADR-0021).
func TestReportBuffer_SynchronousOptionIgnored(t *testing.T) {
	for _, synchronous := range []bool{false, true} {
		t.Run(fmt.Sprintf("synchronous=%v", synchronous), func(t *testing.T) {
			buf := &lockProbeBuffer{MemoryReportBuffer: NewMemoryReportBuffer(0, 0), appended: make(chan struct{}, 1)}
			srv, _, rt := stagedServer(t, buf, ServerOptions{SynchronousReportBuffer: synchronous})
			buf.rt.Store(rt)
			srv.SetValue(context.Background(), specModKey, mms.NewInteger(1))
			select {
			case <-buf.appended:
			case <-time.After(5 * time.Second):
				t.Fatal("Append was not called")
			}
			if buf.sameG.Load() || buf.locked.Load() {
				t.Errorf("SynchronousReportBuffer %v: on the caller's goroutine %v, under the RCB's lock %v; want neither",
					synchronous, buf.sameG.Load(), buf.locked.Load())
			}
		})
	}
}

// Stop and Close wait for an Append that does not return at most
// closeTaskBudget; once it returns, the stage is applied and no
// goroutine of the engine is left (synctest fails the test otherwise).
func TestReportEngine_StopBoundedWithBlockedBuffer(t *testing.T) {
	for _, viaClose := range []bool{false, true} {
		t.Run(fmt.Sprintf("close=%v", viaClose), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				buf := newGatedBuffer()
				srv, err := NewServer(specModel(), ServerOptions{NewReportBuffer: func(string, string) ReportBuffer { return buf }})
				if err != nil {
					t.Fatal(err)
				}
				engine := srv.EnableReports()
				rt := engine.rcbs["LD1/"+specBRCB]
				open := buf.close()
				srv.SetValue(context.Background(), specModKey, mms.NewInteger(1))
				<-buf.waiting
				srv.SetValue(context.Background(), specModKey, mms.NewInteger(2))

				start := time.Now()
				if viaClose {
					srv.Close()
				} else {
					engine.Stop()
				}
				if d := time.Since(start); d != closeTaskBudget {
					t.Errorf("stop took %v, its bound %v", d, closeTaskBudget)
				}
				open()
				synctest.Wait()
				if rt.stage.pending() != 0 || buf.Len() != 2 {
					t.Errorf("after the stop: %d staged, %d in the buffer; want 0, 2", rt.stage.pending(), buf.Len())
				}
			})
		})
	}
}

// Log records made under a lock are written once it is released; an
// engine without a logger writes none.
func TestReportEngine_EmitWithoutLogger(t *testing.T) {
	re := &ReportEngine{}
	rt := &rcbRuntime{}
	rt.logLocked(slog.LevelInfo, "x")
	re.emit(rt.takeLogsLocked())
	if rt.logs != nil {
		t.Error("records kept after they were taken")
	}
}

// A GI entry not yet sent is removed from the buffer by the next GI
// (§17.2.2.13 Figure 28), and PurgeBuf empties it (§17.2.2.14), both
// through the stage.
func TestReportBufferStage_GIRemovalAndPurge(t *testing.T) {
	buf := &appBuffer{NewMemoryReportBuffer(0, 0)}
	srv, engine, rt := stagedServer(t, buf, ServerOptions{})
	ctx := context.Background()
	srv.SetValue(ctx, specModKey, mms.NewInteger(1))
	// Enabled locally: nothing is sent, so the GI stays pending.
	write := func(attr string, v bool) {
		t.Helper()
		if err := engine.HandleRCBWrite(ctx, "LD1", specBRCB, attr, mms.NewBoolean(v)); err != nil {
			t.Fatalf("%s: %v", attr, err)
		}
	}
	write("RptEna", true)
	write("GI", true)
	write("GI", true)
	waitStageApplied(t, rt)
	ids := func() []uint64 {
		rt.stage.callMu.Lock()
		defer rt.stage.callMu.Unlock()
		var ids []uint64
		for _, e := range buf.Entries() {
			ids = append(ids, e.ID)
		}
		return ids
	}
	if got := fmt.Sprint(ids()); got != "[1 3]" {
		t.Errorf("entries %s, want [1 3]: the first GI is removed", got)
	}
	write("RptEna", false)
	write("PurgeBuf", true)
	waitStageApplied(t, rt)
	if got := ids(); len(got) != 0 {
		t.Errorf("entries %v after PurgeBuf", got)
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if _, ok := rt.index.newest(); ok {
		t.Error("index not empty after PurgeBuf")
	}
}

// fetch answers from the stage while an append waits.
func TestBufferStage_FetchStaged(t *testing.T) {
	s := newBufferStage(panicBuffer{}, 0)
	s.pushAppend(entryOf(7, 7))
	if e, ok := s.fetch(7); !ok || e.ID != 7 {
		t.Errorf("fetch = %d, %v", e.ID, ok)
	}
}
