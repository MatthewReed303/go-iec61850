// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"
)

// The report engine runs no application code while it holds its locks
// (re.mu, an RCB's rt.mu): not an application [ReportBuffer], not the
// Logger's handler, not the Clock (policy 1.8, CONC-R01). A blocked or
// slow call then holds up only the goroutine it runs on.
//
//   - Log records made under a lock are collected on the RCB (logLocked)
//     and written once the locks are released (unlockRCB, eachRCB).
//   - Times are taken before the lock.
//   - An application ReportBuffer is staged: under the lock the engine
//     updates its index of the buffer's entries and queues the change in
//     a bounded stage; one goroutine per RCB applies the stage to the
//     buffer in order, and the delivery goroutine reads entries the stage
//     no longer holds with Get. Neither holds a lock of the engine while
//     it calls the buffer.

// DefaultReportBufferStage is the default
// [ServerOptions.ReportBufferStage]: the changes of an application
// [ReportBuffer] that may wait to be applied, per BRCB.
const DefaultReportBufferStage = 1000

// logRecord is a log record made while a lock of the engine was held.
type logRecord struct {
	level slog.Level
	msg   string
	args  []any
}

// logLocked records a log record of rt, written when rt.mu is released.
// Caller holds rt.mu.
func (rt *rcbRuntime) logLocked(level slog.Level, msg string, args ...any) {
	rt.logs = append(rt.logs, logRecord{level: level, msg: msg, args: args})
}

// takeLogsLocked returns and forgets the records of rt. Caller holds
// rt.mu.
func (rt *rcbRuntime) takeLogsLocked() []logRecord {
	logs := rt.logs
	rt.logs = nil
	return logs
}

// emit writes records collected under a lock. The caller holds no lock
// of the engine.
func (re *ReportEngine) emit(logs []logRecord) {
	if re.logger == nil {
		return
	}
	for _, r := range logs {
		re.logger.Log(context.Background(), r.level, r.msg, r.args...)
	}
}

// unlockRCB releases rt.mu and then writes the records made under it.
// It is deferred after rt.mu.Lock, so that application code that calls
// runtime.Goexit leaves no lock held.
func (re *ReportEngine) unlockRCB(rt *rcbRuntime) {
	logs := rt.takeLogsLocked()
	rt.mu.Unlock()
	re.emit(logs)
}

// entryMeta is what the engine keeps of an entry of a staged buffer: its
// ID, TimeOfEntry and GI flag.
type entryMeta struct {
	id   uint64
	time time.Time
	gi   bool
}

func metaOf(e ReportEntry) entryMeta { return entryMeta{id: e.ID, time: e.TimeOfEntry, gi: e.GI} }

// entry returns the entry without its member values.
func (m entryMeta) entry() ReportEntry {
	return ReportEntry{ID: m.id, TimeOfEntry: m.time, GI: m.gi}
}

// entryIndex is the engine's view of the entries of a staged buffer, in
// ID order: the entries appended and neither removed, purged nor
// returned as discarded. It answers what the engine needs under rt.mu
// without calling the buffer.
type entryIndex struct {
	m []entryMeta
}

// find returns the position of the oldest entry with ID ≥ id.
func (x *entryIndex) find(id uint64) int {
	i, _ := slices.BinarySearchFunc(x.m, id, func(m entryMeta, id uint64) int {
		switch {
		case m.id < id:
			return -1
		case m.id > id:
			return 1
		}
		return 0
	})
	return i
}

// add inserts e in ID order; an entry already present is replaced.
func (x *entryIndex) add(e ReportEntry) {
	if n := len(x.m); n == 0 || x.m[n-1].id < e.ID {
		x.m = append(x.m, metaOf(e))
		return
	}
	i := x.find(e.ID)
	if i < len(x.m) && x.m[i].id == e.ID {
		x.m[i] = metaOf(e)
		return
	}
	x.m = slices.Insert(x.m, i, metaOf(e))
}

// has reports whether the entry with id is present.
func (x *entryIndex) has(id uint64) bool {
	i := x.find(id)
	return i < len(x.m) && x.m[i].id == id
}

// remove deletes the entry with id and reports whether it was present.
func (x *entryIndex) remove(id uint64) bool {
	i := x.find(id)
	if i >= len(x.m) || x.m[i].id != id {
		return false
	}
	if i == 0 {
		x.m[0] = entryMeta{}
		x.m = x.m[1:]
		return true
	}
	x.m = slices.Delete(x.m, i, i+1)
	return true
}

// after returns the oldest entry with an ID greater than id.
func (x *entryIndex) after(id uint64) (entryMeta, bool) {
	if id == ^uint64(0) {
		return entryMeta{}, false
	}
	i := x.find(id + 1)
	if i >= len(x.m) {
		return entryMeta{}, false
	}
	return x.m[i], true
}

func (x *entryIndex) oldest() (entryMeta, bool) {
	if len(x.m) == 0 {
		return entryMeta{}, false
	}
	return x.m[0], true
}

func (x *entryIndex) newest() (entryMeta, bool) {
	if len(x.m) == 0 {
		return entryMeta{}, false
	}
	return x.m[len(x.m)-1], true
}

func (x *entryIndex) reset() { x.m = nil }

// stageOpKind is the kind of a staged change of a buffer.
type stageOpKind uint8

const (
	stageAppend stageOpKind = iota
	stageRemove
	stagePurge
)

// stageOp is one change of a buffer that waits to be applied.
type stageOp struct {
	kind stageOpKind
	e    ReportEntry // stageAppend
	id   uint64      // stageRemove
}

// bufferStage holds the changes of an application ReportBuffer that wait
// to be applied, at most limit of them, in the order they were made.
type bufferStage struct {
	buf   ReportBuffer
	limit int

	// callMu serialises the calls of buf: the drainer's and the delivery
	// goroutine's. It is never taken with a lock of the engine held, and
	// mu is never held while buf is called.
	callMu sync.Mutex

	mu  sync.Mutex
	ops []stageOp
	// cur is the change being applied, taken from ops: an append stays
	// visible to staged until the buffer has it.
	cur  *stageOp
	wake chan struct{} // signalled when an op is queued
}

func newBufferStage(buf ReportBuffer, limit int) *bufferStage {
	if limit <= 0 {
		limit = DefaultReportBufferStage
	}
	return &bufferStage{buf: buf, limit: limit, wake: make(chan struct{}, 1)}
}

// pushAppend queues the append of e. It reports false, queuing nothing,
// when the stage is full.
func (s *bufferStage) pushAppend(e ReportEntry) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.ops) >= s.limit {
		return false
	}
	s.ops = append(s.ops, stageOp{kind: stageAppend, e: e})
	signal(s.wake)
	return true
}

// remove queues the removal of the entry with id. An entry whose append
// still waits is taken out of the stage instead (not one being applied).
// When the stage is full the removal is not queued: the buffer keeps the
// entry, which the engine no longer reports (it only removes GI entries,
// which are not replayed after a restart either).
func (s *bufferStage) remove(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, op := range s.ops {
		if op.kind == stageAppend && op.e.ID == id {
			s.ops = slices.Delete(s.ops, i, i+1)
			return
		}
	}
	if len(s.ops) >= s.limit {
		return
	}
	s.ops = append(s.ops, stageOp{kind: stageRemove, id: id})
	signal(s.wake)
}

// purge replaces every waiting change by a purge of the buffer.
func (s *bufferStage) purge() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.ops)
	s.ops = append(s.ops[:0], stageOp{kind: stagePurge})
	signal(s.wake)
}

// staged returns the entry with id while its append waits in the stage
// or is being applied.
func (s *bufferStage) staged(id uint64) (ReportEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.cur; c != nil && c.kind == stageAppend && c.e.ID == id {
		return c.e, true
	}
	for _, op := range s.ops {
		if op.kind == stageAppend && op.e.ID == id {
			return op.e, true
		}
	}
	return ReportEntry{}, false
}

// pending returns the number of changes that wait, not counting the one
// being applied.
func (s *bufferStage) pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.ops)
}

// pop takes the oldest waiting change as the one being applied. Caller
// holds callMu.
func (s *bufferStage) pop() (stageOp, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.ops) == 0 {
		return stageOp{}, false
	}
	op := s.ops[0]
	s.ops[0] = stageOp{}
	s.ops = s.ops[1:]
	if len(s.ops) == 0 {
		s.ops = nil
	}
	s.cur = &op
	return op, true
}

// applied ends the change being applied.
func (s *bufferStage) applied() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cur = nil
}

// applyNext applies the oldest waiting change to the buffer and returns
// the entries an append discarded; applied is false when none waits.
func (s *bufferStage) applyNext() (applied bool, discarded []ReportEntry) {
	s.callMu.Lock()
	defer s.callMu.Unlock()
	op, ok := s.pop()
	if !ok {
		return false, nil
	}
	defer s.applied()
	switch op.kind {
	case stageAppend:
		discarded = s.buf.Append(op.e)
	case stageRemove:
		s.buf.Remove(op.id)
	case stagePurge:
		s.buf.Purge()
	}
	return true, discarded
}

// fetch returns the entry with id: from the stage while its append
// waits or is being applied, from the buffer once applied. Caller holds
// no lock of the engine.
func (s *bufferStage) fetch(id uint64) (ReportEntry, bool) {
	if e, ok := s.staged(id); ok {
		return e, true
	}
	// Applied: callMu waits for nothing but other calls of the buffer.
	s.callMu.Lock()
	defer s.callMu.Unlock()
	return s.buf.Get(id)
}

// indexBuffer returns the index of the entries buf holds, read with
// After from the oldest on. It is called before the RCB is in use, with
// no lock held.
func indexBuffer(buf ReportBuffer) *entryIndex {
	x := &entryIndex{}
	for e, ok := buf.After(0); ok; e, ok = buf.After(e.ID) {
		x.add(e)
	}
	return x
}

// drainLoop applies the stage of rt to its buffer until the engine
// stops and the stage is empty. Application code that calls
// runtime.Goexit ends the goroutine; a new loop takes over.
func (re *ReportEngine) drainLoop(rt *rcbRuntime) {
	defer re.wg.Done()
	returned := false
	defer func() {
		if !returned {
			re.restart("stage", rt, func() { re.drainLoop(rt) })
		}
	}()
	re.drain(rt)
	returned = true
}

// drain applies the waiting changes of rt's stage in order. When the
// engine stops it applies what waits and returns.
func (re *ReportEngine) drain(rt *rcbRuntime) {
	st := rt.stage
	for {
		applied, discarded := st.applyNext()
		if !applied {
			if re.stopped() {
				return
			}
			select {
			case <-st.wake:
			case <-re.stopCh:
			}
			continue
		}
		if len(discarded) > 0 {
			rt.mu.Lock()
			re.bufferDiscardedLocked(rt, discarded)
			re.unlockRCB(rt)
		}
	}
}

// bufferDiscardedLocked accounts for the entries a staged buffer
// discarded when an append was applied: those still in the index are
// lost (§17.2.3.2.2.8). Caller holds rt.mu.
func (re *ReportEngine) bufferDiscardedLocked(rt *rcbRuntime, discarded []ReportEntry) {
	changed := false
	for _, d := range discarded {
		if rt.index.remove(d.ID) {
			changed = true
			re.discardedLocked(rt, d)
		}
	}
	if changed && rt.buffered && !rt.enabled && !rt.resync {
		re.publishNewestEntryLocked(rt)
	}
}

// --- buffer access under rt.mu -------------------------------------------

// bufAppendLocked appends e: to the buffer, or to the index and the stage
// of a staged one. It returns the entries discarded; lost reports that e
// itself could not be staged (the stage was full), which is counted.
func (re *ReportEngine) bufAppendLocked(rt *rcbRuntime, e ReportEntry) (discarded []ReportEntry, lost bool) {
	if rt.stage == nil {
		return rt.buf.Append(e), false
	}
	if !rt.stage.pushAppend(e) {
		if re.stageOverflows != nil {
			re.stageOverflows.Add(1)
		}
		return nil, true
	}
	rt.index.add(e)
	return nil, false
}

// bufRemoveLocked deletes the entry with id.
func (rt *rcbRuntime) bufRemoveLocked(id uint64) {
	if rt.stage == nil {
		rt.buf.Remove(id)
		return
	}
	rt.index.remove(id)
	rt.stage.remove(id)
}

// bufPurgeLocked deletes every entry.
func (rt *rcbRuntime) bufPurgeLocked() {
	if rt.stage == nil {
		rt.buf.Purge()
		return
	}
	rt.index.reset()
	rt.stage.purge()
}

// bufHasLocked reports whether the entry with id is in the buffer.
func (rt *rcbRuntime) bufHasLocked(id uint64) bool {
	if rt.stage == nil {
		_, ok := rt.buf.Get(id)
		return ok
	}
	return rt.index.has(id)
}

// bufOldestLocked returns the oldest entry; of a staged buffer without
// its member values.
func (rt *rcbRuntime) bufOldestLocked() (ReportEntry, bool) {
	if rt.stage == nil {
		return rt.buf.Oldest()
	}
	m, ok := rt.index.oldest()
	return m.entry(), ok
}

// bufNewestLocked returns the newest entry; of a staged buffer without
// its member values.
func (rt *rcbRuntime) bufNewestLocked() (ReportEntry, bool) {
	if rt.stage == nil {
		return rt.buf.Newest()
	}
	m, ok := rt.index.newest()
	return m.entry(), ok
}

// bufAfterLocked returns the oldest entry with an ID greater than id.
// full reports whether e carries its member values; when it does not
// (an entry of a staged buffer that was applied), they are read with
// [bufferStage.fetch] once rt.mu is released.
func (rt *rcbRuntime) bufAfterLocked(id uint64) (e ReportEntry, full, ok bool) {
	if rt.stage == nil {
		e, ok = rt.buf.After(id)
		return e, true, ok
	}
	m, ok := rt.index.after(id)
	if !ok {
		return ReportEntry{}, false, false
	}
	if e, staged := rt.stage.staged(m.id); staged {
		return e, true, true
	}
	return m.entry(), false, true
}
