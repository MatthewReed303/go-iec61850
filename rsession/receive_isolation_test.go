// SPDX-License-Identifier: MIT

package rsession

import (
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Policy 1.8 (CONC-R01, CONC-R02): the receive goroutine runs no
// application code. The C rows are those of otfabric/engineering
// standards/concurrency.md. The tests call handle, the receive
// goroutine's work for one datagram, on the test goroutine: a handle
// that waited for application code would not return.

// mapProvider is an application KeyProvider over a map. LookupKey of an
// ID in block waits for release (key-server I/O that does not answer).
type mapProvider struct {
	mu      sync.Mutex
	keys    map[uint32]*Key
	block   map[uint32]bool
	entered chan uint32
	release chan struct{}
	lookups atomic.Int32
}

func newMapProvider(keys ...Key) *mapProvider {
	p := &mapProvider{keys: map[uint32]*Key{}, block: map[uint32]bool{}, entered: make(chan uint32, 64), release: make(chan struct{})}
	for _, k := range keys {
		p.keys[k.ID] = &k
	}
	return p
}

func (p *mapProvider) CurrentKey() (*Key, error) { return nil, ErrNoKey }

func (p *mapProvider) LookupKey(id uint32) (*Key, bool) {
	p.lookups.Add(1)
	p.mu.Lock()
	blocked := p.block[id]
	k, ok := p.keys[id]
	p.mu.Unlock()
	if blocked {
		p.entered <- id
		<-p.release
	}
	return k, ok
}

func (p *mapProvider) remove(id uint32) {
	p.mu.Lock()
	delete(p.keys, id)
	p.mu.Unlock()
}

func (p *mapProvider) blockID(id uint32) {
	p.mu.Lock()
	p.block[id] = true
	p.mu.Unlock()
}

func spduUnder(t *testing.T, key Key, number uint32) []byte {
	t.Helper()
	b, err := Encode(&SPDU{SI: SIGOOSE, Number: number, Payloads: []Payload{{Type: PayloadGOOSE, AppID: 1, APDU: tinyGOOSE}}}, &key)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func openWith(t *testing.T, cfg Config) *Transport {
	t.Helper()
	cfg.SI = SIGOOSE
	cfg.LocalAddr = netip.MustParseAddrPort("127.0.0.1:0")
	tr, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// resolve makes tr hold key id: the first SPDU under it is refused while
// the resolver looks it up.
func resolve(t *testing.T, tr *Transport, b []byte) {
	t.Helper()
	resolved := make(chan struct{}, 1)
	tr.keyCache.resolved.Store(ptr(func() { resolved <- struct{}{} }))
	tr.handle(b, senderA)
	<-resolved
	tr.keyCache.resolved.Store(nil)
}

// C1, C3: the receive goroutine calls no application clock. A Config.Now
// that does not return holds neither an authenticated stream nor Close:
// since v1.32.0 the replay windows and the key cache use the host's
// monotonic clock, and Now is not called.
func TestReceive_BlockingNowHoldsNothing(t *testing.T) {
	good := testKey(1, MACHMACSHA256_128)
	release := make(chan struct{})
	defer close(release) // before the cleanup's Close, also when the test fails
	var calls atomic.Int32
	now := func() time.Time {
		calls.Add(1)
		<-release
		return time.Now()
	}
	tr := openWith(t, Config{Keys: newMapProvider(good), Now: now})
	first, second := spduUnder(t, good, 1), spduUnder(t, good, 2)
	handled := make(chan struct{})
	go func() {
		defer close(handled)
		resolve(t, tr, first)
		tr.handle(second, senderA)
	}()
	select {
	case <-handled:
	case <-time.After(2 * time.Second):
		t.Fatal("the receive goroutine's work waits for Config.Now")
	}
	if st := tr.Stats(); st.Received != 1 {
		t.Errorf("Received %d, want 1", st.Received)
	}
	closed := make(chan error, 1)
	go func() { closed <- tr.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Errorf("Close = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close waits for Config.Now")
	}
	if n := calls.Load(); n != 0 {
		t.Errorf("Config.Now called %d times", n)
	}
}

// C1, C11: a KeyProvider that blocks on an unknown key ID holds neither
// the receive goroutine nor the established authenticated stream, which
// keeps its authentication and replay checks. Further unknown key IDs
// wait in a bounded queue or are dropped and counted. Close does not wait
// for the blocked lookup: it is counted as abandoned, and its goroutine
// ends when the lookup returns. Without the bound per source
// (KeyLookupsPerSource negative, the behaviour before v1.27.0) one
// source fills the queue.
func TestReceive_BlockingKeyLookupHoldsNoStream(t *testing.T) {
	good := testKey(1, MACHMACSHA256_128)
	p := newMapProvider(good)
	p.blockID(99)
	tr := openWith(t, Config{Keys: p, Queue: 4096, KeyLookupsPerSource: -1})
	resolve(t, tr, spduUnder(t, good, 1))

	tr.handle(spduUnder(t, testKey(99, MACHMACSHA256_128), 1), senderB)
	if id := <-p.entered; id != 99 {
		t.Fatalf("blocked lookup of %d, want 99", id)
	}
	const unknown = 40
	for i := range uint32(unknown) {
		tr.handle(spduUnder(t, testKey(100+i, MACHMACSHA256_128), 1), senderB)
	}
	for n := uint32(2); n <= 1000; n++ {
		tr.handle(spduUnder(t, good, n), senderA)
	}
	tr.handle(spduUnder(t, good, 1000), senderA) // a replay
	forged := spduUnder(t, good, 1001)
	forged[len(forged)-1] ^= 0xff
	tr.handle(forged, senderA)

	st := tr.Stats()
	if st.Received != 999 {
		t.Errorf("Received %d of the authenticated stream while a lookup blocks, want 999", st.Received)
	}
	if st.Replayed != 1 || st.AuthFailed != 1 {
		t.Errorf("Replayed %d, AuthFailed %d; want 1, 1", st.Replayed, st.AuthFailed)
	}
	if st.UnknownKey != 1+1+unknown {
		t.Errorf("UnknownKey %d, want %d", st.UnknownKey, 1+1+unknown)
	}
	if want := uint64(unknown - keyLookupQueue); st.KeyLookupsDropped != want || st.KeyLookupsOverShare != 0 {
		t.Errorf("KeyLookupsDropped %d, KeyLookupsOverShare %d; want %d (queue %d), 0", st.KeyLookupsDropped, st.KeyLookupsOverShare, want, keyLookupQueue)
	}

	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	if n := tr.Stats().CallbacksAbandoned; n != 1 {
		t.Errorf("CallbacksAbandoned %d, want 1", n)
	}
	lookups := p.lookups.Load()
	close(p.release)
	<-tr.resolver.done // the abandoned lookup's goroutine ends
	if got := p.lookups.Load(); got != lookups {
		t.Errorf("%d lookups after Close, want none", got-lookups)
	}
}

// blockingHandler is a slog.Handler whose Handle waits for release.
type blockingHandler struct {
	entered chan struct{}
	release chan struct{}
	once    *sync.Once
}

func (h blockingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h blockingHandler) Handle(context.Context, slog.Record) error {
	h.once.Do(func() { close(h.entered) })
	<-h.release
	return nil
}
func (h blockingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h blockingHandler) WithGroup(string) slog.Handler      { return h }

// C1, C11: a Logger (debug level) or an OnReject that blocks holds
// neither the receive goroutine nor the authenticated stream; refusals
// wait in a bounded queue or are dropped and counted, and are counted in
// Stats either way. Close does not wait for the blocked call.
func TestReceive_BlockingObserverHoldsNoStream(t *testing.T) {
	for _, name := range []string{"Logger", "OnReject"} {
		t.Run(name, func(t *testing.T) {
			good := testKey(1, MACHMACSHA256_128)
			ring, err := NewKeyRing(good)
			if err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			cfg := Config{Keys: ring, Queue: 4096}
			if name == "Logger" {
				cfg.Logger = slog.New(blockingHandler{entered: entered, release: release, once: new(sync.Once)})
			} else {
				var once sync.Once
				cfg.OnReject = func(netip.AddrPort, error) {
					once.Do(func() { close(entered) })
					<-release
				}
			}
			tr := openWith(t, cfg)

			tr.handle([]byte{0x01, 0x40}, senderB) // malformed
			<-entered
			const refused = eventQueue + 44
			for range refused {
				tr.handle([]byte{0x01, 0x40}, senderB)
			}
			for n := uint32(1); n <= 1000; n++ {
				tr.handle(spduUnder(t, good, n), senderA)
			}
			st := tr.Stats()
			if st.Received != 1000 || st.Malformed != refused+1 {
				t.Errorf("Received %d, Malformed %d; want 1000, %d", st.Received, st.Malformed, refused+1)
			}
			if st.EventsDropped != refused-eventQueue {
				t.Errorf("EventsDropped %d, want %d (queue %d)", st.EventsDropped, refused-eventQueue, eventQueue)
			}

			if err := tr.Close(); err != nil {
				t.Fatal(err)
			}
			if n := tr.Stats().CallbacksAbandoned; n != 1 {
				t.Errorf("CallbacksAbandoned %d, want 1", n)
			}
			close(release)
			<-tr.observer.done
		})
	}
}

// A key the provider no longer holds is refused once the refresher has
// looked it up again; a key the provider stops confirming is refused
// after three refresh periods (fail closed, no fallback).
func TestReceive_KeyRefresh(t *testing.T) {
	good := testKey(1, MACHMACSHA256_128)
	t.Run("removed", func(t *testing.T) {
		p := newMapProvider(good)
		tr := openWith(t, Config{Keys: p, KeyRefresh: 10 * time.Millisecond})
		resolve(t, tr, spduUnder(t, good, 1))
		tr.handle(spduUnder(t, good, 2), senderA)
		refreshed, done := make(chan struct{}), make(chan struct{})
		t.Cleanup(func() { close(done) }) // before Close
		tr.keyCache.refreshed.Store(ptr(func() {
			select {
			case refreshed <- struct{}{}:
			case <-done:
			}
		}))
		p.remove(1)
		<-refreshed // a round that may have started before the removal
		<-refreshed // a round that started after it
		tr.handle(spduUnder(t, good, 3), senderA)
		if st := tr.Stats(); st.Received != 1 || st.UnknownKey != 2 {
			t.Errorf("Received %d, UnknownKey %d; want 1, 2", st.Received, st.UnknownKey)
		}
	})
	t.Run("not confirmed", func(t *testing.T) {
		var now atomic.Int64
		now.Store(time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC).UnixNano())
		clock := func() time.Time { return time.Unix(0, now.Load()) }
		p := newMapProvider(good)
		tr := openWith(t, Config{Keys: p, KeyRefresh: time.Hour, now: clock})
		resolve(t, tr, spduUnder(t, good, 1))
		p.blockID(1) // the provider stops answering
		now.Add(int64(keyLifetimes*time.Hour - time.Nanosecond))
		tr.handle(spduUnder(t, good, 2), senderA)
		now.Add(int64(time.Nanosecond))
		tr.handle(spduUnder(t, good, 3), senderA)
		<-p.entered // the expired key is looked up again, and blocks
		tr.handle(spduUnder(t, good, 4), senderA)
		if st := tr.Stats(); st.Received != 1 || st.UnknownKey != 3 {
			t.Errorf("Received %d, UnknownKey %d; want 1, 3", st.Received, st.UnknownKey)
		}
		close(p.release)
	})
}

// closingProvider calls Close from LookupKey.
type closingProvider struct {
	tr     atomic.Pointer[Transport]
	closed chan error
}

func (p *closingProvider) CurrentKey() (*Key, error) { return nil, ErrNoKey }
func (p *closingProvider) LookupKey(uint32) (*Key, bool) {
	p.closed <- p.tr.Load().Close()
	return nil, false
}

// C4: Close called from the KeyProvider returns, and counts the lookup
// it is called from as abandoned.
func TestReceive_CloseFromKeyProvider(t *testing.T) {
	p := &closingProvider{closed: make(chan error, 1)}
	tr := openWith(t, Config{Keys: p})
	p.tr.Store(tr)
	tr.handle(spduUnder(t, testKey(7, MACHMACSHA256_128), 1), senderA)
	if err := <-p.closed; err != nil {
		t.Errorf("Close from LookupKey = %v", err)
	}
	<-tr.resolver.done
	if n := tr.Stats().CallbacksAbandoned; n != 1 {
		t.Errorf("CallbacksAbandoned %d, want 1", n)
	}
	if _, err := tr.Recv(context.Background()); !errors.Is(err, ErrClosed) {
		t.Errorf("Recv after Close = %v, want ErrClosed", err)
	}
}

// goexitProvider ends the goroutine of its first lookup.
type goexitProvider struct {
	*mapProvider
	exited atomic.Bool
}

func (p *goexitProvider) LookupKey(id uint32) (*Key, bool) {
	if p.exited.CompareAndSwap(false, true) {
		runtime.Goexit()
	}
	return p.mapProvider.LookupKey(id)
}

// C10: a lookup that ends its goroutine is counted; a new resolver goes
// on, and the key is looked up again at the next SPDU under it.
func TestReceive_KeyProviderGoexit(t *testing.T) {
	good := testKey(1, MACHMACSHA256_128)
	p := &goexitProvider{mapProvider: newMapProvider(good)}
	tr := openWith(t, Config{Keys: p})
	resolved := make(chan struct{}, 1)
	tr.keyCache.resolved.Store(ptr(func() { resolved <- struct{}{} }))
	tr.handle(spduUnder(t, good, 1), senderA)
	<-resolved // ended by runtime.Goexit
	tr.handle(spduUnder(t, good, 2), senderA)
	<-resolved
	tr.handle(spduUnder(t, good, 3), senderA)
	if st := tr.Stats(); st.Received != 1 || st.UnknownKey != 2 || st.CallbacksRecovered != 1 {
		t.Errorf("Received %d, UnknownKey %d, CallbacksRecovered %d; want 1, 2, 1", st.Received, st.UnknownKey, st.CallbacksRecovered)
	}
}

// C12: a datagram under a held key allocates no more through the key
// cache of an application provider than through a KeyRing.
func TestReceive_KeyCacheAllocs(t *testing.T) {
	good := testKey(1, MACHMACSHA256_128)
	ring, err := NewKeyRing(good)
	if err != nil {
		t.Fatal(err)
	}
	const runs = 200
	spdus := make([]([]byte), runs+2)
	for i := range spdus {
		spdus[i] = spduUnder(t, good, uint32(i+2))
	}
	measure := func(tr *Transport) float64 {
		i := 0
		return testing.AllocsPerRun(runs, func() {
			tr.handle(spdus[i], senderA)
			i++
		})
	}
	viaRing := measure(openWith(t, Config{Keys: ring, Queue: 4096}))
	cached := openWith(t, Config{Keys: newMapProvider(good), Queue: 4096})
	resolve(t, cached, spduUnder(t, good, 1))
	if viaCache := measure(cached); viaCache > viaRing {
		t.Errorf("%v allocations per datagram through the key cache, %v through a KeyRing", viaCache, viaRing)
	}
}

// The key cache's bounds: the key used least recently is forgotten
// first, key IDs not held are remembered while there is room, and a key
// ID is queued for the resolver once.
func TestKeyCache_Bounds(t *testing.T) {
	var now atomic.Int64
	clock := func() time.Time { return time.Unix(0, now.Add(1)) }
	c := newKeyCache(newMapProvider(), time.Hour, clock, DefaultKeyLookupsPerSource)
	for id := range uint32(maxCachedKeys) {
		c.store(id, &Key{ID: id}, true, true)
	}
	if _, ok := c.LookupKey(0); !ok { // key 0 is now the most recent
		t.Fatal("key 0 not held")
	}
	c.store(maxCachedKeys, &Key{ID: maxCachedKeys}, true, true)
	if _, ok := c.keys[1]; ok || len(c.keys) != maxCachedKeys {
		t.Errorf("key 1 held: %v, %d keys; want the least recently used forgotten", ok, len(c.keys))
	}
	c.store(maxCachedKeys, &Key{ID: maxCachedKeys}, true, true) // renewed in place
	c.confirm(1, &Key{ID: 1}, true)                             // forgotten meanwhile: ignored
	c.confirm(maxCachedKeys, &Key{ID: maxCachedKeys}, true)     // confirmed
	c.confirm(0, nil, false)                                    // no longer held
	if _, ok := c.keys[0]; ok {
		t.Error("key 0 held after the provider no longer did")
	}

	for id := range uint32(maxKeyMisses) {
		c.store(10_000+id, nil, false, true)
	}
	c.store(20_000, nil, false, true) // full of misses that have not expired
	if _, ok := c.misses[20_000]; ok {
		t.Error("a miss recorded beyond the bound")
	}
	now.Add(int64(time.Hour))
	c.store(20_001, nil, false, true) // the expired misses make room
	if _, ok := c.misses[20_001]; !ok || len(c.misses) != 1 {
		t.Errorf("miss recorded %v, %d misses; want the expired ones forgotten", ok, len(c.misses))
	}
	if _, ok := c.LookupKey(20_001); ok || len(c.requests) != 0 {
		t.Error("a remembered miss was looked up again")
	}
	c.LookupKey(30_000)
	c.LookupKey(30_000)
	if len(c.requests) != 1 {
		t.Errorf("%d lookups queued for one key ID, want 1", len(c.requests))
	}
}

// C11: a refresh lookup that blocks holds no stream, and Close does not
// wait for it: it is counted as abandoned, and the refresher ends when
// the lookup returns.
func TestReceive_BlockingRefreshAbandoned(t *testing.T) {
	good := testKey(1, MACHMACSHA256_128)
	p := newMapProvider(good)
	tr := openWith(t, Config{Keys: p, KeyRefresh: 10 * time.Millisecond})
	resolve(t, tr, spduUnder(t, good, 1))
	p.blockID(1)
	<-p.entered // the refresher's lookup
	tr.handle(spduUnder(t, good, 2), senderA)
	if st := tr.Stats(); st.Received != 1 {
		t.Errorf("Received %d while a refresh blocks, want 1", st.Received)
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	if n := tr.Stats().CallbacksAbandoned; n != 1 {
		t.Errorf("CallbacksAbandoned %d, want 1", n)
	}
	close(p.release)
	<-tr.refresher.done
}

// A receive error of the socket is counted and logged on the observer;
// the transport goes on receiving.
func TestReceive_ErrorLoggedOnObserver(t *testing.T) {
	logged := make(chan struct{})
	var once sync.Once
	tr := openWith(t, Config{Insecure: true, Logger: slog.New(signalHandler{f: func(r slog.Record) {
		if r.Message == "rsession: receive failed" {
			once.Do(func() { close(logged) })
		}
	}})})
	if err := tr.conn.SetReadDeadline(time.Unix(1, 0)); err != nil { // every read fails
		t.Fatal(err)
	}
	<-logged
	if err := tr.conn.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	if tr.Stats().OtherErrors == 0 {
		t.Error("the receive error was not counted")
	}
}

type signalHandler struct{ f func(slog.Record) }

func (h signalHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h signalHandler) Handle(_ context.Context, r slog.Record) error {
	h.f(r)
	return nil
}
func (h signalHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h signalHandler) WithGroup(string) slog.Handler      { return h }

// A stopped worker runs no more application code.
func TestWorker_StoppedRunsNothing(t *testing.T) {
	tr := openWith(t, Config{Insecure: true})
	w := &worker{done: make(chan struct{})}
	if running, first := w.stop(); running || !first {
		t.Errorf("stop = %v, %v; want false, true", running, first)
	}
	if tr.call(w, func() { t.Error("called after stop") }) {
		t.Error("call on a stopped worker = true")
	}
}

func ptr[T any](v T) *T { return &v }
