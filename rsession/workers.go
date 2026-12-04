// SPDX-License-Identifier: MIT

package rsession

import (
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-iec61850/internal/panicval"
)

// The receive goroutine of a Transport runs no application code (policy
// 1.8, CONC-R01): it verifies each datagram with keys it holds, counts
// refusals and queues frames. Application code runs on the transport's
// workers, each with a bounded queue that the receive goroutine never
// waits on:
//
//   - the observer calls Config.OnReject and Config.Logger with the
//     refusals and diagnostics of the receive goroutine;
//   - the resolver looks up key IDs that the transport does not hold,
//     one at a time;
//   - the refresher looks up the keys the transport holds again, every
//     Config.KeyRefresh.
//
// Close never waits for a worker while it runs application code: such a
// worker is counted in Stats.CallbacksAbandoned and ends when that code
// returns, without running more of it.

// DefaultKeyRefresh is how often a [Transport] looks up again the keys
// of its [KeyProvider] that it holds.
const DefaultKeyRefresh = time.Second

const (
	// keyLookupQueue bounds the key IDs waiting for the resolver.
	keyLookupQueue = 16
	// DefaultKeyLookupsPerSource is how many of the key IDs pending for
	// the resolver (queued or being looked up) the datagrams of one
	// source hold at most when Config.KeyLookupsPerSource is zero: an
	// eighth of the resolver's queue of 16, so that it takes at least 8
	// sources to fill it.
	DefaultKeyLookupsPerSource = max(1, keyLookupQueue/8)
	// maxCachedKeys bounds the keys a transport holds; maxKeyMisses
	// the key IDs it remembers as not held.
	maxCachedKeys = 1024
	maxKeyMisses  = 1024
	// eventQueue bounds the refusals and diagnostics waiting for the
	// observer.
	eventQueue = 256
	// keyLifetimes is how many refresh periods a looked-up key is used
	// for without being confirmed by the provider.
	keyLifetimes = 3
)

// errLookupOverShare is wrapped, with ErrUnknownKey, by the refusal of an
// SPDU whose key ID was not looked up because its source held its share
// of the key IDs waiting for the resolver.
var errLookupOverShare = errors.New("not looked up: key lookups of its source pending")

// worker is a goroutine of a Transport that runs application code.
type worker struct {
	state atomic.Uint32 // workerRunning, workerStopped
	done  chan struct{} // closed when the worker has ended
}

const (
	workerRunning uint32 = 1 << iota
	workerStopped
)

// enter marks the worker as running application code; false once it was
// stopped.
func (w *worker) enter() bool { return w.state.CompareAndSwap(0, workerRunning) }

// leave marks the application code as returned; false when the worker
// was stopped meanwhile.
func (w *worker) leave() bool { return w.state.CompareAndSwap(workerRunning, 0) }

// stop stops the worker. It reports whether it runs application code now
// (Close does not wait for it then) and whether this call stopped it.
func (w *worker) stop() (running, first bool) {
	for {
		s := w.state.Load()
		if s&workerStopped != 0 {
			return s&workerRunning != 0, false
		}
		if w.state.CompareAndSwap(s, s|workerStopped) {
			return s&workerRunning != 0, true
		}
	}
}

// startWorker runs loop on a new goroutine for w. When application code
// ends the goroutine (runtime.Goexit), a new goroutine goes on with loop,
// unless the worker was stopped.
func (t *Transport) startWorker(w *worker, loop func()) {
	go func() {
		returned := false
		defer func() {
			if !returned && w.state.Load()&workerStopped == 0 {
				t.startWorker(w, loop)
				return
			}
			close(w.done)
		}()
		loop()
		returned = true
	}()
}

// call runs fn, application code, on worker w. A panic is recovered and
// a runtime.Goexit ends the goroutine, each logged with error level and
// counted in Stats.CallbacksRecovered. It reports false when the worker
// is to end: it was stopped before or during fn.
func (t *Transport) call(w *worker, fn func()) bool {
	if !w.enter() {
		return false
	}
	exited := true
	defer func() {
		if exited {
			t.callbacksRecovered.Add(1)
			t.logger.Error("rsession: callback called runtime.Goexit")
			w.leave()
		}
	}()
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.callbacksRecovered.Add(1)
				t.logger.Error("rsession: callback recovered", "value", panicval.String(r), "stack", string(debug.Stack()))
			}
		}()
		fn()
	}()
	exited = false
	return w.leave()
}

// stopWorkers stops the workers. It waits for those that run no
// application code, which end at once, and counts the others as
// abandoned.
func (t *Transport) stopWorkers() {
	for _, w := range []*worker{t.observer, t.resolver, t.refresher} {
		if w == nil {
			continue
		}
		running, first := w.stop()
		if running {
			if first {
				t.callbacksAbandoned.Add(1)
			}
			continue
		}
		<-w.done
	}
}

// event is a refusal (err wrapping one of the refusal errors, reject
// true) or a diagnostic of the receive goroutine for the observer.
type event struct {
	reject bool
	from   netip.AddrPort
	err    error
	level  slog.Level
	msg    string
}

// report queues ev for the observer, or counts it in Stats.EventsDropped
// when the queue is full. Without OnReject and Logger there is no
// observer.
func (t *Transport) report(ev event) {
	if t.events == nil {
		return
	}
	select {
	case t.events <- ev:
	default:
		t.eventsDropped.Add(1)
	}
}

// observe is the observer's loop.
func (t *Transport) observe() {
	for {
		select {
		case <-t.closed:
			return
		case ev := <-t.events:
			if !t.call(t.observer, func() { t.deliver(ev) }) {
				return
			}
		}
	}
}

func (t *Transport) deliver(ev event) {
	if !ev.reject {
		t.logger.Log(context.Background(), ev.level, ev.msg, "error", ev.err)
		return
	}
	t.logger.Debug("rsession: SPDU refused", "from", ev.from, "error", ev.err)
	if t.cfg.OnReject != nil {
		t.cfg.OnReject(ev.from, ev.err)
	}
}

// keyCache is the KeyProvider the receive goroutine verifies with when
// Config.Keys is an application's provider: it answers from the keys
// the resolver and the refresher looked up, and asks the resolver for a
// key ID it does not hold. A key the provider has not confirmed within
// keyLifetimes refresh periods is no longer used (fail closed). The
// embedded provider is never called through keyCache's method set except
// for CurrentKey, which Verify does not use.
type keyCache struct {
	KeyProvider
	refresh time.Duration
	now     func() time.Time

	// share is how many pending key IDs one source holds at most; 0 for
	// no bound but the queue's.
	share int

	mu     sync.RWMutex
	keys   map[uint32]*cachedKey
	misses map[uint32]time.Time // key IDs the provider did not hold, until
	// pending holds the key IDs queued for the resolver or being looked
	// up, each with the source whose share it takes (not valid for
	// none); bySource counts them by source.
	pending  map[uint32]netip.Prefix
	bySource map[netip.Prefix]int

	requests  chan uint32
	dropped   atomic.Uint64 // key IDs not looked up: the queue was full
	overShare atomic.Uint64 // key IDs not looked up: their source held its share

	// resolved and refreshed, when set, are called after a lookup of
	// the resolver and a round of the refresher. Tests only.
	resolved, refreshed atomic.Pointer[func()]
}

type cachedKey struct {
	key     *Key
	expires time.Time // guarded by keyCache.mu
	used    atomic.Int64
}

// newKeyCache returns the key cache over p. share bounds the pending key
// IDs of one source; 0 leaves only the queue's bound.
func newKeyCache(p KeyProvider, refresh time.Duration, now func() time.Time, share int) *keyCache {
	return &keyCache{
		KeyProvider: p, refresh: refresh, now: now, share: share,
		keys:     make(map[uint32]*cachedKey),
		misses:   make(map[uint32]time.Time),
		pending:  make(map[uint32]netip.Prefix),
		bySource: make(map[netip.Prefix]int),
		requests: make(chan uint32, keyLookupQueue),
	}
}

// LookupKey answers from the keys held, as lookupFrom without a source.
func (c *keyCache) LookupKey(id uint32) (*Key, bool) {
	k, ok, _ := c.lookupFrom(id, netip.Addr{})
	return k, ok
}

// lookupFrom answers from the keys held. For a key ID it does not hold
// (or no longer holds) it queues a lookup for an SPDU from the address
// from and reports it as unknown: the SPDU is refused, later ones verify
// once the provider answered. overShare reports that the lookup was not
// queued because from's source held its share of the pending lookups.
func (c *keyCache) lookupFrom(id uint32, from netip.Addr) (k *Key, ok, overShare bool) {
	now := c.now()
	c.mu.RLock()
	e := c.keys[id]
	if e != nil && now.Before(e.expires) {
		k = e.key
		e.used.Store(now.UnixNano())
	}
	until, miss := c.misses[id]
	c.mu.RUnlock()
	if k != nil {
		return k, true, false
	}
	if !miss || !now.Before(until) {
		overShare = !c.request(id, from)
	}
	return nil, false, overShare
}

// request queues id for the resolver once: a key ID already pending is
// not queued again and takes no further place, whatever its source. A
// key ID whose source (sourceOf(from)) holds its share of the pending
// ones is counted in overShare and request reports false; one that does
// not fit the queue is counted in dropped.
func (c *keyCache) request(id uint32, from netip.Addr) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.pending[id]; ok {
		return true
	}
	src := sourceOf(from)
	if c.share > 0 && src.IsValid() && c.bySource[src] >= c.share {
		c.overShare.Add(1)
		return false
	}
	select {
	case c.requests <- id:
		c.pending[id] = src
		if src.IsValid() {
			c.bySource[src]++
		}
	default:
		c.dropped.Add(1)
	}
	return true
}

// sourceOf is the source whose share of the pending key lookups the
// SPDUs from the address a take: an IPv4 address (an IPv4 address mapped
// into IPv6 counts as the IPv4 address), or the /64 prefix of an IPv6
// address, which one host commonly holds whole. It is not valid for an
// address that is not valid.
func sourceOf(a netip.Addr) netip.Prefix {
	a = a.Unmap().WithZone("")
	if !a.IsValid() {
		return netip.Prefix{}
	}
	bits := 32
	if a.Is6() {
		bits = 64
	}
	p, _ := a.Prefix(bits) // cannot fail: bits is within the address
	return p
}

// holds reports whether the cache holds key id, also one that has
// expired and waits for the provider to confirm it.
func (c *keyCache) holds(id uint32) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, ok := c.keys[id]
	return ok
}

// store records the provider's answer for id; without an answer (the
// lookup did not return normally) it only lets id be looked up again.
// It reports whether the provider answered that it does not hold id.
func (c *keyCache) store(id uint32, k *Key, ok, answered bool) (gone bool) {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if src, ok := c.pending[id]; ok {
		delete(c.pending, id)
		if src.IsValid() {
			if c.bySource[src]--; c.bySource[src] == 0 {
				delete(c.bySource, src)
			}
		}
	}
	if !answered {
		return false
	}
	if !ok || k == nil {
		delete(c.keys, id)
		c.missLocked(id, now)
		return true
	}
	delete(c.misses, id)
	if e := c.keys[id]; e != nil {
		e.key, e.expires = k, now.Add(keyLifetimes*c.refresh)
		return false
	}
	if len(c.keys) >= maxCachedKeys {
		c.evictLocked()
	}
	e := &cachedKey{key: k, expires: now.Add(keyLifetimes * c.refresh)}
	e.used.Store(now.UnixNano())
	c.keys[id] = e
	return false
}

// missLocked remembers that the provider does not hold id, for one
// refresh period, when there is room.
func (c *keyCache) missLocked(id uint32, now time.Time) {
	if len(c.misses) >= maxKeyMisses {
		for m, until := range c.misses {
			if !now.Before(until) {
				delete(c.misses, m)
			}
		}
		if len(c.misses) >= maxKeyMisses {
			return
		}
	}
	c.misses[id] = now.Add(c.refresh)
}

// evictLocked forgets the key used least recently.
func (c *keyCache) evictLocked() {
	var oldest uint32
	first := true
	var at int64
	for id, e := range c.keys {
		if u := e.used.Load(); first || u < at {
			oldest, at, first = id, u, false
		}
	}
	delete(c.keys, oldest)
}

// held returns the IDs of the keys held.
func (c *keyCache) held() []uint32 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ids := make([]uint32, 0, len(c.keys))
	for id := range c.keys {
		ids = append(ids, id)
	}
	return ids
}

// confirm records the provider's answer for a held key: a key it no
// longer holds is forgotten at once. It reports whether the provider
// answered that it does not hold id.
func (c *keyCache) confirm(id uint32, k *Key, ok bool) (gone bool) {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	gone = !ok || k == nil
	e := c.keys[id]
	if e == nil {
		return gone // evicted meanwhile
	}
	if gone {
		delete(c.keys, id)
		c.missLocked(id, now)
		return true
	}
	e.key, e.expires = k, now.Add(keyLifetimes*c.refresh)
	return false
}

// resolve is the resolver's loop.
func (t *Transport) resolve() {
	c := t.keyCache
	for {
		select {
		case <-t.closed:
			return
		case id := <-c.requests:
			if !t.lookup(id) {
				return
			}
		}
	}
}

// lookup asks the provider for key id on the resolver, and records its
// answer, also when the lookup ends the goroutine: a key the provider
// does not hold leaves the cache before its replay windows are forgotten,
// so that no SPDU under it starts a window again. It reports false when
// the resolver is to end.
func (t *Transport) lookup(id uint32) bool {
	c := t.keyCache
	var k *Key
	var ok, answered bool
	defer func() {
		if c.store(id, k, ok, answered) {
			t.guard.retire(id)
		}
		if f := c.resolved.Load(); f != nil {
			(*f)()
		}
	}()
	return t.call(t.resolver, func() {
		k, ok = c.KeyProvider.LookupKey(id)
		answered = true
	})
}

// refreshKeys is the refresher's loop.
func (t *Transport) refreshKeys() {
	c := t.keyCache
	tick := time.NewTicker(c.refresh)
	defer tick.Stop()
	for {
		select {
		case <-t.closed:
			return
		case <-tick.C:
		}
		for _, id := range c.held() {
			var k *Key
			var ok bool
			if !t.call(t.refresher, func() { k, ok = c.KeyProvider.LookupKey(id) }) {
				return
			}
			if c.confirm(id, k, ok) {
				t.guard.retire(id) // after the cache dropped it, as in lookup
			}
		}
		if f := c.refreshed.Load(); f != nil {
			(*f)()
		}
	}
}
