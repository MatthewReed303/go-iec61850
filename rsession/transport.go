// SPDX-License-Identifier: MIT

package rsession

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-iec61850/l2"
)

// DefaultPort is the UDP port of R-GOOSE and R-SV.
const DefaultPort = 102

// DefaultQueue is the receive queue length of a [Transport].
const DefaultQueue = 1024

// Config configures a [Transport].
type Config struct {
	// SI selects what the transport carries: [SIGOOSE] (layer-2 frames
	// of EtherType 0x88B8) or [SISV] (0x88BA). Required.
	SI SessionID

	// LocalAddr is the address to bind. The zero value binds the
	// wildcard address, on [DefaultPort] when Groups is set and on an
	// ephemeral port otherwise (enough for a sender). Binding port 102
	// needs privileges on most systems.
	LocalAddr netip.AddrPort

	// RemoteAddr is where [Transport.Send] sends: a unicast address or a
	// multicast group. The zero value makes the transport receive-only.
	// A zero port means [DefaultPort].
	RemoteAddr netip.AddrPort

	// Groups are multicast groups to join for receiving.
	Groups []netip.Addr

	// Interface names the network interface for multicast: the groups
	// are joined on it and multicast is sent from it. Empty lets the
	// system choose.
	Interface string

	// MulticastTTL is the IPv4 TTL or IPv6 hop limit of multicast sent;
	// 0 keeps the system default (1, which does not cross a router).
	MulticastTTL int

	// Keys secures what is sent and verifies what is received. Nil
	// requires Insecure.
	//
	// A [KeyRing] is used directly. The receive goroutine does not call
	// any other provider: it verifies with the keys the transport holds,
	// which a resolver goroutine looks up, one key ID at a time, when an
	// SPDU arrives under a key ID the transport does not hold (that SPDU
	// is refused as [ErrUnknownKey]; the next ones under that key verify
	// once the provider has answered). A refresher goroutine looks up the
	// held keys again every KeyRefresh: a key the provider no longer holds
	// is refused from then on, and a key the provider has not confirmed
	// for three KeyRefresh periods is refused as well. Key IDs waiting for
	// the resolver are bounded; those that do not fit are not looked up
	// and are counted in Stats.KeyLookupsDropped, and the SPDUs of one
	// source hold at most KeyLookupsPerSource of them. A key ID already
	// waiting is not queued again. CurrentKey is called by Send, on the
	// caller's goroutine.
	Keys KeyProvider

	// KeyLookupsPerSource bounds the key IDs that wait for the resolver
	// (queued or being looked up) for the SPDUs of one source: one IPv4
	// address, whatever the port (an IPv4-mapped IPv6 address counts as
	// the IPv4 address), or one IPv6 /64 prefix. An SPDU under a key ID
	// that is not held, from a source that holds this many, is refused
	// as [ErrUnknownKey] without a lookup and counted in
	// Stats.KeyLookupsOverShare; the SPDUs of other sources are still
	// looked up. Zero means [DefaultKeyLookupsPerSource] (2 of the queue
	// of 16, so that it takes 8 sources to fill the queue); a negative
	// value removes this bound and leaves only the queue's (the behaviour
	// before v1.27.0). The source is the datagram's UDP source address,
	// which a sender that forges addresses chooses: the bound applies to
	// senders that do not, and the queue bounds the rest. Unused with a
	// [KeyRing] or without Keys.
	KeyLookupsPerSource int

	// KeyRefresh is how often the keys looked up from a provider other
	// than a [KeyRing] are looked up again; zero means
	// [DefaultKeyRefresh].
	KeyRefresh time.Duration

	// Insecure is the explicit opt-in to unsecured SPDUs: with Keys nil
	// they are sent unsecured, and in any case unsecured SPDUs are
	// accepted on receipt. Secured SPDUs are still verified.
	Insecure bool

	// Version is the session protocol version sent, 1 or 2; 0 means 2.
	// Both are received.
	Version uint16

	// InitialSPDUNumber is the number of the first SPDU sent. A
	// publisher that restarts can continue from a persisted
	// [Transport.NextSPDUNumber] so that receivers do not take its
	// SPDUs for replays.
	InitialSPDUNumber uint32

	// ReplayResetAfter, when positive, lets a sender restart its SPDU
	// numbering: an SPDU older than the replay window is accepted if
	// nothing was accepted from that sender and key for this long.
	// Zero refuses it until the key changes.
	ReplayResetAfter time.Duration

	// MaxSenders bounds the replay state: the number of streams the
	// transport keeps a replay window for; zero means
	// [DefaultMaxSenders]. A stream is identified by what the signature
	// covers: the session identifier, the key ID, and the type, APPID and
	// control block reference (gocbRef, or the svID of the first ASDU) of
	// each payload. A window is not forgotten while its key is held, so
	// that an SPDU accepted once is not accepted again. When MaxSenders
	// windows are kept, those of key IDs that are no longer held are
	// forgotten (the windows of a key the provider stops holding are
	// forgotten at once); if there are none, an SPDU that starts a new
	// stream is refused with an error that wraps [ErrLimitExceeded] and
	// counted in Stats.StreamsRefused, and the streams kept go on.
	MaxSenders int

	// AllowedSenders, when not empty, lists the source addresses that
	// datagrams are accepted from. A datagram from any other address is
	// refused before it is decoded or verified: it is counted in
	// Stats.NotAllowed and reported to OnReject with an error that wraps
	// [ErrSenderNotAllowed]. An IPv4 sender matches an IPv4 prefix
	// (also one written as an IPv4-mapped IPv6 prefix). Empty accepts
	// every sender.
	//
	// The replay window does not depend on the source address (see
	// MaxSenders): an SPDU accepted once is refused from every address.
	AllowedSenders []netip.Prefix

	// SingleSenderPerKey keeps one replay window per session identifier
	// and key ID, whatever the payloads: an SPDU number accepted under a
	// key is refused for every APPID and control block. Set it when every
	// key ID is used by one publisher only; publishers that share a key
	// would refuse each other's SPDUs. False keeps one window per stream
	// (see MaxSenders), so that publishers that share a key are accepted
	// side by side.
	SingleSenderPerKey bool

	// Queue is the receive queue length; zero means [DefaultQueue].
	// Frames that do not fit are dropped and counted.
	Queue int

	// FrameDst is the destination address of the frames [Transport.Recv]
	// returns; zero means [l2.Broadcast]. The source address is
	// [SourceMAC] of the sender.
	FrameDst l2.MAC

	// HardwareAddr is returned by [Transport.HardwareAddr], the default
	// source address of a publisher. It is not sent.
	HardwareAddr l2.MAC

	// OnReject, when non-nil, is called with every refused datagram's
	// sender and the reason, for a security event log. It runs on an
	// observer goroutine, not the receive goroutine, in the order of the
	// refusals: refusals wait for it in a bounded queue, and those that
	// do not fit are counted in Stats.EventsDropped and not reported. A
	// refusal is counted in Stats before it is queued. OnReject may call
	// [Transport.Close], which does not wait for it.
	//
	// A call of OnReject or of the [KeyProvider] that does not return
	// normally is recovered: it is logged at error level with its stack
	// and counted in Stats.CallbacksRecovered, and the transport goes on.
	OnReject func(from netip.AddrPort, err error)

	// Logger receives transport diagnostics. Nil disables logging. The
	// diagnostics of the receive goroutine (the refusals, at debug level,
	// and receive errors) are logged on the observer goroutine, through
	// the queue of OnReject.
	Logger *slog.Logger

	// Now is not called.
	//
	// Deprecated: since v1.32.0 the transport measures the replay reset
	// interval (ReplayResetAfter) and the key lifetimes (KeyRefresh) on
	// the host's monotonic clock, so that its receive goroutine calls no
	// application code; before, it called Now there. Tests control time
	// with testing/synctest.
	Now func() time.Time

	// now is the clock of the replay windows and of the key cache; nil
	// uses time.Now. Tests of this package set it.
	now func() time.Time
}

// Stats counts transport activity. A frame is counted in Received
// before [Transport.Recv] can return it, and an SPDU in Sent before a
// peer can receive it, so Stats taken after either event counts it;
// a refusal is counted before OnReject is called.
type Stats struct {
	Sent        uint64 // SPDUs sent
	SendErrors  uint64 // SPDUs that could not be sent
	Received    uint64 // frames delivered to Recv
	Dropped     uint64 // frames dropped because the queue was full
	Ignored     uint64 // valid SPDUs of another session identifier or payload type
	Malformed   uint64 // datagrams refused by the decoder or as unsupported
	Unsecured   uint64 // unsecured SPDUs refused
	UnknownKey  uint64 // SPDUs under a key the provider does not hold
	AuthFailed  uint64 // SPDUs whose signature did not verify
	Replayed    uint64 // SPDUs refused by the replay window
	OtherErrors uint64 // receive errors of the socket

	// NotAllowed counts datagrams refused because their source address
	// is outside Config.AllowedSenders.
	NotAllowed uint64

	// CallbacksRecovered counts calls of OnReject, the Logger's handler
	// or the KeyProvider that did not return normally.
	CallbacksRecovered uint64

	// KeyLookupsDropped counts key IDs that were not looked up because
	// the resolver's queue was full; their SPDUs are refused as
	// UnknownKey.
	KeyLookupsDropped uint64

	// StreamsRefused counts SPDUs refused because they started a new
	// stream while the transport kept Config.MaxSenders replay windows,
	// none of a key ID that is no longer held.
	StreamsRefused uint64

	// KeyLookupsOverShare counts key IDs that were not looked up because
	// their SPDU's source held its share of the key IDs waiting for the
	// resolver (Config.KeyLookupsPerSource); their SPDUs are refused as
	// UnknownKey.
	KeyLookupsOverShare uint64

	// EventsDropped counts refusals and diagnostics that were not passed
	// to OnReject and the Logger because the observer's queue was full.
	// The refusals are counted all the same.
	EventsDropped uint64

	// CallbacksAbandoned counts the goroutines that ran application code
	// (OnReject, the Logger, the KeyProvider) when Close was called:
	// Close did not wait for them, and each ends when that code returns.
	CallbacksAbandoned uint64
}

var _ l2.SourceReceiver = (*Transport)(nil)

// Transport carries GOOSE or SV over UDP as R-GOOSE or R-SV. It
// implements [l2.Transport] (goose.Transport, sv.Transport), so the
// goose and sv publishers and subscribers run over it unchanged:
// [Transport.Send] takes the layer-2 frame a publisher builds and sends
// its APDU in an SPDU; [Transport.Recv] returns a layer-2 frame for each
// APDU of every SPDU that verifies, and [Transport.RecvFrom] that frame
// with the sender's address ([l2.SourceReceiver]), which the goose and
// sv subscribers report as Frame.From.
//
// A Transport is safe for concurrent use.
type Transport struct {
	cfg       Config
	conn      *net.UDPConn
	remote    netip.AddrPort
	etherType uint16
	payload   PayloadType
	logger    *slog.Logger
	guard     *replayGuard

	// seq is the send state: the number of the next SPDU (low 32 bits)
	// and the ID of the key whose SPDU numbers are used up (high 32
	// bits, 0 for none). One word, so that taking a number and marking
	// the key used up are one CompareAndSwap.
	seq   atomic.Uint64
	queue chan received

	sent, sendErrors, received, dropped, ignored           atomic.Uint64
	malformed, unsecured, unknownKey, authFailed, replayed atomic.Uint64
	otherErrors, notAllowed, callbacksRecovered            atomic.Uint64
	eventsDropped, callbacksAbandoned, streamsRefused      atomic.Uint64

	// verifyKeys is what the receive goroutine verifies with: a KeyRing
	// itself, or keyCache over another provider; nil without keys.
	verifyKeys KeyProvider
	keyCache   *keyCache
	// events queues refusals and diagnostics for the observer; nil
	// without OnReject and Logger.
	events chan event
	// The workers that run application code; nil when not needed.
	observer, resolver, refresher *worker

	// allowed is Config.AllowedSenders with IPv4-mapped prefixes
	// unmapped; empty accepts every sender.
	allowed []netip.Prefix

	closed    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup // the receive goroutine

	// queued, when non-nil, is called on the receive goroutine right
	// after a frame was queued for Recv. Tests only: it lets a test act
	// at the moment the frame becomes visible to Recv.
	queued func()
}

// Open validates cfg, binds the socket, joins the multicast groups and
// starts receiving.
func Open(cfg Config) (*Transport, error) {
	t := &Transport{cfg: cfg, closed: make(chan struct{})}
	switch cfg.SI {
	case SIGOOSE:
		t.etherType, t.payload = l2.EtherTypeGOOSE, PayloadGOOSE
	case SISV:
		t.etherType, t.payload = l2.EtherTypeSV, PayloadSV
	default:
		return nil, configErr("SI", "%v is not GOOSE or SV", cfg.SI)
	}
	if cfg.Keys == nil && !cfg.Insecure {
		return nil, configErr("Keys", "no key provider; set Insecure to send and accept unsecured SPDUs")
	}
	if cfg.Version > 2 {
		return nil, configErr("Version", "protocol version %d", cfg.Version)
	}
	if cfg.MulticastTTL < 0 || cfg.MulticastTTL > 255 {
		return nil, configErr("MulticastTTL", "%d out of range 0..255", cfg.MulticastTTL)
	}
	if cfg.Queue < 0 || cfg.MaxSenders < 0 || cfg.ReplayResetAfter < 0 || cfg.KeyRefresh < 0 {
		return nil, configErr("Queue/MaxSenders/ReplayResetAfter/KeyRefresh", "negative")
	}
	allowed, err := allowedPrefixes(cfg.AllowedSenders)
	if err != nil {
		return nil, err
	}
	t.allowed = allowed
	if cfg.Queue == 0 {
		cfg.Queue = DefaultQueue
	}
	if cfg.FrameDst.IsZero() {
		cfg.FrameDst = l2.Broadcast
	}
	if cfg.now == nil {
		cfg.now = time.Now
	}
	if cfg.KeyRefresh == 0 {
		cfg.KeyRefresh = DefaultKeyRefresh
	}
	t.cfg = cfg
	t.logger = cfg.Logger
	if t.logger == nil {
		t.logger = slog.New(slog.DiscardHandler)
	}
	t.remote = cfg.RemoteAddr
	if t.remote.IsValid() && t.remote.Port() == 0 {
		t.remote = netip.AddrPortFrom(t.remote.Addr(), DefaultPort)
	}
	for _, g := range cfg.Groups {
		if !g.IsMulticast() {
			return nil, configErr("Groups", "%v is not a multicast address", g)
		}
	}
	local, network, err := t.localAddr()
	if err != nil {
		return nil, err
	}
	var ifi *net.Interface
	if cfg.Interface != "" {
		if ifi, err = net.InterfaceByName(cfg.Interface); err != nil {
			return nil, fmt.Errorf("%w: rsession: interface %q: %w", l2.ErrInterfaceNotFound, cfg.Interface, err)
		}
	}
	conn, err := net.ListenUDP(network, net.UDPAddrFromAddrPort(local))
	if err != nil {
		return nil, fmt.Errorf("rsession: listen %v: %w", local, err)
	}
	t.conn = conn
	if err := t.setupMulticast(ifi); err != nil {
		_ = conn.Close()
		return nil, err
	}
	t.guard = newReplayGuard(cfg.MaxSenders, cfg.ReplayResetAfter)
	t.seq.Store(uint64(cfg.InitialSPDUNumber))
	t.queue = make(chan received, cfg.Queue)
	switch k := cfg.Keys.(type) {
	case nil:
	case *KeyRing:
		t.verifyKeys = k // library code: used on the receive goroutine
		t.guard.held = func(id uint32) bool { _, ok := k.LookupKey(id); return ok }
		t.guard.forgetUnheld = true
	default:
		t.keyCache = newKeyCache(k, cfg.KeyRefresh, cfg.now, keyLookupShare(cfg.KeyLookupsPerSource))
		t.verifyKeys = t.keyCache
		t.guard.held = t.keyCache.holds
		t.resolver = &worker{done: make(chan struct{})}
		t.refresher = &worker{done: make(chan struct{})}
		t.startWorker(t.resolver, t.resolve)
		t.startWorker(t.refresher, t.refreshKeys)
	}
	if cfg.OnReject != nil || cfg.Logger != nil {
		t.events = make(chan event, eventQueue)
		t.observer = &worker{done: make(chan struct{})}
		t.startWorker(t.observer, t.observe)
	}
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		t.receive()
	}()
	return t, nil
}

// localAddr returns the address to bind and the network ("udp4" or
// "udp6") that the configured addresses imply.
func (t *Transport) localAddr() (netip.AddrPort, string, error) {
	c := &t.cfg
	var fam netip.Addr
	switch {
	case c.LocalAddr.Addr().IsValid():
		fam = c.LocalAddr.Addr()
	case len(c.Groups) > 0:
		fam = c.Groups[0]
	case t.remote.IsValid():
		fam = t.remote.Addr()
	default:
		fam = netip.IPv4Unspecified()
	}
	v4 := fam.Unmap().Is4()
	check := func(a netip.Addr, field string) error {
		if a.IsValid() && a.Unmap().Is4() != v4 {
			return configErr(field, "%v is not in the address family of %v", a, fam)
		}
		return nil
	}
	for _, g := range c.Groups {
		if err := check(g, "Groups"); err != nil {
			return netip.AddrPort{}, "", err
		}
	}
	if err := check(t.remote.Addr(), "RemoteAddr"); err != nil {
		return netip.AddrPort{}, "", err
	}
	network := "udp6"
	if v4 {
		network = "udp4"
	}
	if c.LocalAddr.Addr().IsValid() {
		return netip.AddrPortFrom(c.LocalAddr.Addr().Unmap(), c.LocalAddr.Port()), network, nil
	}
	port := uint16(0)
	if len(c.Groups) > 0 {
		port = DefaultPort
	}
	if c.LocalAddr.Port() != 0 {
		port = c.LocalAddr.Port()
	}
	if v4 {
		return netip.AddrPortFrom(netip.IPv4Unspecified(), port), network, nil
	}
	return netip.AddrPortFrom(netip.IPv6Unspecified(), port), network, nil
}

func (t *Transport) setupMulticast(ifi *net.Interface) error {
	for _, g := range t.cfg.Groups {
		if err := joinGroup(t.conn, g.Unmap(), ifi); err != nil {
			return fmt.Errorf("rsession: join %v: %w", g, err)
		}
	}
	if !t.remote.Addr().IsMulticast() {
		return nil
	}
	v6 := !t.remote.Addr().Unmap().Is4()
	if ifi != nil {
		if err := setMulticastInterface(t.conn, ifi, v6); err != nil {
			return fmt.Errorf("rsession: multicast interface %s: %w", ifi.Name, err)
		}
	}
	if t.cfg.MulticastTTL > 0 {
		if err := setMulticastTTL(t.conn, t.cfg.MulticastTTL, v6); err != nil {
			return fmt.Errorf("rsession: multicast TTL: %w", err)
		}
	}
	return nil
}

// LocalAddr returns the address the transport is bound to.
func (t *Transport) LocalAddr() netip.AddrPort {
	return t.conn.LocalAddr().(*net.UDPAddr).AddrPort()
}

// NextSPDUNumber returns the number the next SPDU sent will carry.
// After the numbers of a key are used up (see [Transport.Send]) it is 0,
// the number the first SPDU under the next key carries.
func (t *Transport) NextSPDUNumber() uint32 {
	next, _ := seqParts(t.seq.Load())
	return next
}

// takeNumber returns the number of the next SPDU secured with the key
// keyID (0: unsecured). SPDU numbers do not repeat under one key: once
// 0xffffffff was sent under a key, taking another number under it fails
// with [ErrLimitExceeded] until a key with another ID is current. The
// numbering then goes on at 0. Unsecured SPDUs wrap, as there is no
// replay window for them.
func (t *Transport) takeNumber(keyID uint32) (uint32, error) {
	for {
		old := t.seq.Load()
		n, spent := seqParts(old)
		if keyID != 0 && spent == keyID {
			return 0, fmt.Errorf("%w: the SPDU numbers of key %d are used up: make a key with another ID current", ErrLimitExceeded, keyID)
		}
		spent = 0
		if n == math.MaxUint32 {
			spent = keyID
		}
		if t.seq.CompareAndSwap(old, uint64(spent)<<32|uint64(n+1)) {
			return n, nil
		}
	}
}

// HardwareAddr implements [l2.Transport]: it returns
// Config.HardwareAddr.
func (t *Transport) HardwareAddr() l2.MAC { return t.cfg.HardwareAddr }

// Stats returns the transport counters.
func (t *Transport) Stats() Stats {
	return Stats{
		Sent: t.sent.Load(), SendErrors: t.sendErrors.Load(), Received: t.received.Load(),
		Dropped: t.dropped.Load(), Ignored: t.ignored.Load(), Malformed: t.malformed.Load(),
		Unsecured: t.unsecured.Load(), UnknownKey: t.unknownKey.Load(), AuthFailed: t.authFailed.Load(),
		Replayed: t.replayed.Load(), OtherErrors: t.otherErrors.Load(),
		NotAllowed: t.notAllowed.Load(), CallbacksRecovered: t.callbacksRecovered.Load(),
		StreamsRefused:    t.streamsRefused.Load(),
		KeyLookupsDropped: t.keyLookupsDropped(), KeyLookupsOverShare: t.keyLookupsOverShare(),
		EventsDropped:      t.eventsDropped.Load(),
		CallbacksAbandoned: t.callbacksAbandoned.Load(),
	}
}

func (t *Transport) keyLookupsDropped() uint64 {
	if t.keyCache == nil {
		return 0
	}
	return t.keyCache.dropped.Load()
}

func (t *Transport) keyLookupsOverShare() uint64 {
	if t.keyCache == nil {
		return 0
	}
	return t.keyCache.overShare.Load()
}

// keyLookupShare is the share of Config.KeyLookupsPerSource n: 0 (no
// share) for a negative n.
func keyLookupShare(n int) int {
	switch {
	case n == 0:
		return DefaultKeyLookupsPerSource
	case n < 0:
		return 0
	default:
		return n
	}
}

// Send implements [l2.Transport]. frame is a layer-2 GOOSE or SV frame
// (optionally 802.1Q tagged) of the transport's kind; its APPID,
// simulation bit and APDU are sent in one SPDU to Config.RemoteAddr,
// secured with the provider's current key. The Ethernet addresses, VLAN
// tag and Reserved 2 are not carried.
//
// SPDU numbers do not repeat under one key: after the SPDU numbered
// 0xffffffff was sent under a key, Send fails with an error wrapping
// [ErrLimitExceeded] until the provider's current key has another ID;
// numbering then goes on at 0 under that key. Rotate keys well before
// 2^32 SPDUs (about 10 days of an R-SV stream at 4800 SPDUs per second).
// Unsecured SPDUs (Config.Insecure without keys) wrap at 2^32.
func (t *Transport) Send(frame []byte) error {
	select {
	case <-t.closed:
		return ErrClosed
	default:
	}
	if !t.remote.IsValid() {
		return configErr("RemoteAddr", "not set: the transport is receive-only")
	}
	p, err := t.parseFrame(frame)
	if err != nil {
		return err
	}
	var key *Key
	if t.cfg.Keys != nil {
		if key, err = t.cfg.Keys.CurrentKey(); err != nil {
			t.sendErrors.Add(1)
			return fmt.Errorf("rsession: send: %w", err)
		}
		if key == nil {
			t.sendErrors.Add(1)
			return fmt.Errorf("rsession: send: %w", ErrNoKey)
		}
	}
	var keyID uint32
	if key != nil {
		keyID = key.ID
	}
	n, err := t.takeNumber(keyID)
	if err != nil {
		t.sendErrors.Add(1)
		return fmt.Errorf("rsession: send: %w", err)
	}
	s := SPDU{SI: t.cfg.SI, Number: n, Version: t.cfg.Version, Payloads: []Payload{p}}
	b, err := Encode(&s, key)
	if err != nil {
		t.sendErrors.Add(1)
		return err
	}
	// Sent counts the SPDU before it is written: a peer can receive it
	// before the write returns, and the Stats of a goroutine that saw it
	// arrive must count it. A write that fails uncounts it again.
	t.sent.Add(1)
	if _, err := t.conn.WriteToUDPAddrPort(b, t.remote); err != nil {
		t.sent.Add(^uint64(0))
		if errors.Is(err, net.ErrClosed) {
			return ErrClosed // Close ran during the send
		}
		t.sendErrors.Add(1)
		return fmt.Errorf("rsession: send to %v: %w", t.remote, err)
	}
	return nil
}

// parseFrame extracts the APDU of a layer-2 frame (IEC 61850-8-1
// Annex C, 9-2 5.3.3).
func (t *Transport) parseFrame(b []byte) (Payload, error) {
	if len(b) < 14 {
		return Payload{}, fmt.Errorf("%w: frame of %d octets", ErrInvalidFrame, len(b))
	}
	pos := 12
	et := binary.BigEndian.Uint16(b[pos:])
	if et == l2.EtherTypeVLAN {
		pos += 4
		if len(b) < pos+2 {
			return Payload{}, fmt.Errorf("%w: truncated 802.1Q tag", ErrInvalidFrame)
		}
		et = binary.BigEndian.Uint16(b[pos:])
	}
	pos += 2
	if et != t.etherType {
		return Payload{}, fmt.Errorf("%w: EtherType 0x%04X on a %v transport", ErrInvalidFrame, et, t.cfg.SI)
	}
	if len(b) < pos+8 {
		return Payload{}, fmt.Errorf("%w: truncated header", ErrInvalidFrame)
	}
	appID := binary.BigEndian.Uint16(b[pos:])
	length := int(binary.BigEndian.Uint16(b[pos+2:]))
	r1 := binary.BigEndian.Uint16(b[pos+4:])
	if length < 8 || pos+length > len(b) {
		return Payload{}, fmt.Errorf("%w: length %d", ErrInvalidFrame, length)
	}
	return Payload{
		Type:       t.payload,
		Simulation: r1&0x8000 != 0,
		AppID:      appID,
		APDU:       b[pos+8 : pos+length],
	}, nil
}

// received is one queued frame and the address it came from.
type received struct {
	frame []byte
	from  netip.AddrPort
}

// Recv implements [l2.Transport]: it returns the next layer-2 frame
// rebuilt from a verified SPDU. [Transport.RecvFrom] also returns the
// sender's address.
func (t *Transport) Recv(ctx context.Context) ([]byte, error) {
	f, _, err := t.RecvFrom(ctx)
	return f, err
}

// RecvFrom implements [l2.SourceReceiver]: it is [Transport.Recv] that
// also returns the UDP address and port of the sender of the SPDU the
// frame came from (an IPv4 address unmapped from IPv6). The frame's
// source address is [SourceMAC] of that address, which carries neither
// the port nor, for IPv6, the address itself. On error the address is
// zero.
func (t *Transport) RecvFrom(ctx context.Context) ([]byte, netip.AddrPort, error) {
	select {
	case <-t.closed:
		return nil, netip.AddrPort{}, ErrClosed
	default:
	}
	select {
	case r := <-t.queue:
		return r.frame, r.from, nil
	case <-ctx.Done():
		return nil, netip.AddrPort{}, ctx.Err()
	case <-t.closed:
		return nil, netip.AddrPort{}, ErrClosed
	}
}

// Close implements [l2.Transport]. Blocked Recv calls return
// [ErrClosed]; the socket is closed and the receive goroutine has ended
// when Close returns. Close is safe to call more than once and from
// multiple goroutines.
//
// Close does not wait for application code: an OnReject, Logger or
// KeyProvider call that runs when Close is called (also the one Close is
// called from) is counted in Stats.CallbacksAbandoned, and its goroutine
// ends when it returns, without calling application code again.
// Refusals still queued for OnReject are not reported.
func (t *Transport) Close() error {
	var err error
	t.closeOnce.Do(func() {
		close(t.closed)
		err = t.conn.Close()
	})
	t.wg.Wait()
	t.stopWorkers()
	return err
}

// receive reads and handles datagrams until the transport is closed.
func (t *Transport) receive() {
	buf := make([]byte, 65536)
	for {
		n, from, err := t.conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			select {
			case <-t.closed:
				return
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			t.otherErrors.Add(1)
			t.report(event{level: slog.LevelWarn, msg: "rsession: receive failed", err: err})
			continue
		}
		t.handle(buf[:n], from)
	}
}

// allowedPrefixes validates Config.AllowedSenders and unmaps
// IPv4-mapped IPv6 prefixes, so that they match the unmapped IPv4
// sender addresses the transport compares with.
func allowedPrefixes(in []netip.Prefix) ([]netip.Prefix, error) {
	out := make([]netip.Prefix, 0, len(in))
	for _, p := range in {
		if !p.IsValid() {
			return nil, configErr("AllowedSenders", "invalid prefix %v", p)
		}
		if a := p.Addr(); a.Is4In6() {
			if p.Bits() < 96 {
				return nil, configErr("AllowedSenders", "%v covers more than IPv4-mapped addresses", p)
			}
			p = netip.PrefixFrom(a.Unmap(), p.Bits()-96)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

// senderAllowed reports whether addr (unmapped) is in one of the
// allowed prefixes, or whether every sender is allowed.
func (t *Transport) senderAllowed(addr netip.Addr) bool {
	if len(t.allowed) == 0 {
		return true
	}
	for _, p := range t.allowed {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// handle verifies one datagram and queues its frames.
func (t *Transport) handle(b []byte, from netip.AddrPort) {
	if !t.senderAllowed(from.Addr().Unmap()) {
		t.reject(from, fmt.Errorf("%w: %v", ErrSenderNotAllowed, from))
		return
	}
	s, key, err := verify(b, VerifyOptions{Keys: t.verifyKeys, AllowUnsecured: t.cfg.Insecure}, t.keyCache, from.Addr())
	if err == nil && key != nil {
		// The window follows the authenticated stream, not the source
		// address, which the signature does not cover.
		k := streamKey{si: s.SI, keyID: key.ID}
		if !t.cfg.SingleSenderPerKey {
			k.stream = streamOf(s.Payloads)
		}
		switch t.guard.accept(k, s.Number, t.cfg.now()) {
		case accepted:
		case replayed:
			err = fmt.Errorf("%w: SPDU number %d from %v", ErrReplay, s.Number, from)
		case full:
			err = fmt.Errorf("%w: SPDU number %d from %v starts a stream, and the replay windows of %d streams are kept under keys still held",
				ErrLimitExceeded, s.Number, from, t.guard.max)
		case keyGone:
			err = fmt.Errorf("%w: %d, no longer held", ErrUnknownKey, key.ID)
		}
	}
	if err != nil {
		t.reject(from, err)
		return
	}
	if s.SI != t.cfg.SI {
		t.ignored.Add(1)
		return
	}
	from = netip.AddrPortFrom(from.Addr().Unmap(), from.Port())
	src := SourceMAC(from.Addr())
	for _, p := range s.Payloads {
		if p.Type != t.payload {
			t.ignored.Add(1)
			continue
		}
		f, ok := t.buildFrame(p, src)
		if !ok {
			t.malformed.Add(1)
			continue
		}
		t.enqueue(received{frame: f, from: from})
	}
}

// enqueue queues r for Recv, or counts it as dropped when the queue is
// full. Received counts r before r is queued: a Recv can return r as
// soon as it is in the queue, and Stats taken after that Recv must count
// it. A frame that does not fit is uncounted again before it is counted
// in Dropped.
func (t *Transport) enqueue(r received) {
	t.received.Add(1)
	select {
	case t.queue <- r:
		if t.queued != nil {
			t.queued()
		}
	default:
		t.received.Add(^uint64(0))
		t.dropped.Add(1)
	}
}

func (t *Transport) reject(from netip.AddrPort, err error) {
	switch {
	case errors.Is(err, ErrUnsecured):
		t.unsecured.Add(1)
	case errors.Is(err, ErrUnknownKey):
		t.unknownKey.Add(1)
	case errors.Is(err, ErrAuthentication):
		t.authFailed.Add(1)
	case errors.Is(err, ErrReplay):
		t.replayed.Add(1)
	case errors.Is(err, ErrSenderNotAllowed):
		t.notAllowed.Add(1)
	case errors.Is(err, ErrLimitExceeded):
		t.streamsRefused.Add(1)
	default:
		t.malformed.Add(1)
	}
	t.report(event{reject: true, from: from, err: err})
}

// buildFrame returns the layer-2 frame of one APDU: FrameDst, src, the
// transport's EtherType, APPID, Length, Reserved 1 with the simulation
// bit, Reserved 2 zero, the APDU, padded to 60 octets.
func (t *Transport) buildFrame(p Payload, src l2.MAC) ([]byte, bool) {
	length := 8 + len(p.APDU)
	if length > 0xffff {
		return nil, false
	}
	f := make([]byte, 0, max(60, 14+length))
	f = append(f, t.cfg.FrameDst[:]...)
	f = append(f, src[:]...)
	f = binary.BigEndian.AppendUint16(f, t.etherType)
	f = binary.BigEndian.AppendUint16(f, p.AppID)
	f = binary.BigEndian.AppendUint16(f, uint16(length))
	r1 := uint16(0)
	if p.Simulation {
		r1 = 0x8000
	}
	f = binary.BigEndian.AppendUint16(f, r1)
	f = append(f, 0, 0)
	f = append(f, p.APDU...)
	for len(f) < 60 {
		f = append(f, 0)
	}
	return f, true
}

// SourceMAC returns the source address of the frames [Transport.Recv]
// rebuilds from SPDUs sent by addr, so that subscribers keep the streams
// of different senders apart and can filter on them. It is a locally
// administered unicast address: 02-00 followed by the four octets of an
// IPv4 address, or 02 followed by the first five octets of the SHA-256
// of an IPv6 address.
func SourceMAC(addr netip.Addr) l2.MAC {
	addr = addr.Unmap()
	var m l2.MAC
	m[0] = 0x02
	if addr.Is4() {
		a := addr.As4()
		copy(m[2:], a[:])
		return m
	}
	a := addr.As16()
	h := sha256.Sum256(a[:])
	copy(m[1:], h[:5])
	return m
}
