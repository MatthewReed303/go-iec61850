// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"log/slog"
	"math"
	"net"

	"github.com/otfabric/go-mms"
	"github.com/otfabric/go-mms/transport/iso"
)

// DialOptions configures an IEC 61850 client connection established
// via [Dial].
type DialOptions struct {
	// MMS holds the underlying MMS dial options. These are passed
	// through to [iso.Dial] via [iso.WithClientDialOptions].
	//
	// go-mms calls the report callbacks of the client
	// ([SubscribeReportOptions.OnOverflow], and the wait of
	// [OverflowBlock] for a consumer) on its report delivery goroutine,
	// through the bounded queue of MMS.ReportQueue: one that blocks holds
	// the reports queued behind it, not the responses to the client's
	// requests. A report that queue loses is announced to every
	// subscription ([ReportIndication.ClientLostBefore]). The reports of
	// the control model are still taken on the reader, in order with the
	// responses. Before v1.31.0 (go-mms before v1.18.0) the zero value of
	// MMS.ReportQueue ran the callbacks on the reader, which read no
	// response while they ran.
	//
	// MMS.MMS.AbandonedRequestTimeout bounds how long a request whose
	// context ended stays unanswered before the association ends (see
	// [Dial]); zero means 30 s, and a negative value is an error of
	// [Dial]. Before v1.34.0 (go-mms before v1.24.0) such a request
	// stayed outstanding until the server answered it.
	MMS mms.DialOptions

	// Logger, when non-nil, enables structured logging for IEC 61850
	// operations. When nil (the default), no logging is emitted.
	//
	// When [DialOptions.MMS].Logger is also nil, the client's logger is
	// passed through to the underlying [mms.Client]. ISO transport
	// logging ([iso.WithLogger]) is independent and is not set from here.
	//
	// The handler is called as [ClientOptions].Logger says.
	Logger *slog.Logger

	// Strictness controls validation behavior.
	Strictness StrictnessOptions

	// Cache controls the client-side caching strategy for model
	// discovery results. The default ([CacheNone]) disables caching.
	Cache CacheStrategy

	// IEDName, when non-empty, is the IED identifier prefix used by
	// the target server to form MMS domain names.
	//
	// Compliant IEC 61850-8-1 servers form MMS domain names by
	// concatenating the IED name and the LD instance name (e.g.
	// IEDName="InteropIED" + LDInst="InteropLD" →
	// domain="InteropIEDInteropLD"). When IEDName is set, the
	// client automatically strips the prefix when reporting logical
	// device names and prepends it when making MMS requests, so
	// callers can always use the bare LD instance name.
	IEDName string

	// Retry controls how [Dial] retries a failed connection attempt; it
	// is passed to [iso.WithRetry], so one attempt covers the TCP connect,
	// the COTP handshake and the MMS association, and errors another
	// attempt cannot fix (see [mms.IsRetryable]) are returned at once.
	// Each retry is logged at Warn before RetryPolicy.OnRetry is called.
	// The zero value makes a single attempt; [mms.DefaultRetryPolicy] is
	// a sensible reconnect policy.
	Retry mms.RetryPolicy

	// Metrics, when non-nil, receives the MMS request and connection
	// events of the client (see [mms.Metrics]). It is a convenience field
	// equivalent to MMS.Metrics, which takes precedence when both are set.
	// Either is called under a recover: a call that does not return
	// normally is logged with its stack at error level and loses that
	// event.
	Metrics mms.Metrics

	// MaxTPDULength is the COTP TPDU size proposed in the connection
	// request, passed to [iso.WithMaxTPDULength]. Zero means the go-mms
	// default, 1024 octets; 65531 omits the parameter (the RFC 1006
	// default). Valid values are 128..65531.
	MaxTPDULength int

	// Dialer, when non-nil, opens the TCP connection in place of a zero
	// [net.Dialer]'s DialContext; it is passed to [iso.WithDialer]. Use it
	// for a destination allowlist checked against the resolved IP, a
	// proxy, custom socket options, or an in-memory transport in tests.
	// It is called once per attempt (see Retry) with network "tcp" and
	// the address given to [Dial]. The context carries the caller's
	// deadline and cancellation; a custom dialer must honour it. Like
	// [net.Dialer], it returns a non-nil connection exactly when the error
	// is nil: a connection returned with an error is closed, and a nil
	// connection with a nil error fails the dial. The returned connection
	// is owned and closed by the client. An error it returns is wrapped by
	// [Dial] and can be matched with [errors.Is]. Nil keeps the default
	// dialer.
	Dialer func(ctx context.Context, network, addr string) (net.Conn, error)

	// Clock stamps the T member of control commands (see
	// [ClientOptions.Clock]). Nil is [SystemClock].
	Clock Clock

	// FileLimits bounds the file services of the client (see
	// [ClientOptions.FileLimits]). The zero value uses the defaults.
	FileLimits FileLimits

	// JournalLimits bounds what the client accumulates from a journal
	// (see [ClientOptions.JournalLimits]). The zero value uses the
	// defaults.
	JournalLimits JournalLimits

	// ISO holds further options of the go-mms ISO transport
	// ([iso.Dial]), applied after the ones Dial derives from the fields
	// above: for example [iso.WithTLSConfig] for MMS over TLS (IEC
	// 62351-4 profiles; certificate verification is the tls.Config's),
	// [iso.WithCallingTSelector], [iso.WithCalledTSelector] or
	// [iso.WithHandshakeTimeout]. An option that does not apply to a
	// dial fails it; a negative handshake timeout is an error of [Dial]
	// before it dials (since v1.34.0). Since v1.25.0.
	ISO []iso.Option
}

// ClientOptions configures an IEC 61850 client created via [NewClient]
// from an existing [mms.Client].
type ClientOptions struct {
	// Logger, when non-nil, enables structured logging for IEC 61850
	// operations. When nil (the default), no logging is emitted.
	//
	// The Logger's handler is called on a goroutine of the client, one
	// record at a time, never on the goroutine that logs: a record is
	// queued (at most 256), and one that finds the queue full is dropped.
	// Enabled is answered from the handler's last answer for that level
	// (a level it declined is asked again after a second).
	// [Client.FlushLogs] waits for the queue. Before v1.32.0 the handler
	// was called on the goroutine that logged, the MMS client's reader
	// among them (a LastApplError or CommandTermination it received).
	Logger *slog.Logger

	// Strictness controls validation behavior.
	Strictness StrictnessOptions

	// Cache controls the client-side caching strategy for model
	// discovery results (logical devices, logical nodes, data
	// objects, tree). The default ([CacheNone]) disables caching.
	Cache CacheStrategy

	// IEDName, when non-empty, is the IED identifier prefix used by
	// the target server to form MMS domain names. See [DialOptions.IEDName].
	IEDName string

	// Clock stamps the T member (time and TimeQuality) of Operate,
	// SelectWithValue and Cancel (IEC 61850-7-2 20.5.2.5). Nil is
	// [SystemClock]: the host time, "clock not synchronised". A
	// per-call OperateParams.TQuality or CancelParams.TQuality
	// overrides the clock's quality.
	Clock Clock

	// FileLimits bounds what [Client.ReadFile] and [Client.DownloadFile]
	// accept from the server. The zero value uses the defaults.
	FileLimits FileLimits

	// JournalLimits bounds what [Client.ReadJournalAll] and
	// [Client.ReadJournalAfterAll] accumulate from the server. The zero
	// value uses the defaults.
	JournalLimits JournalLimits
}

// Defaults of [FileLimits].
const (
	// DefaultMaxFileSize is the size of the largest file [Client.ReadFile]
	// reads into memory: 256 MiB.
	DefaultMaxFileSize int64 = 256 << 20

	// DefaultFileSizeTolerance is how many bytes more than the size the
	// server announced when it opened the file a file read accepts:
	// 64 MiB.
	DefaultFileSizeTolerance int64 = 64 << 20

	// DefaultMaxEmptyFileChunks is the number of consecutive FileRead
	// answers without data that announce more data a file read accepts.
	DefaultMaxEmptyFileChunks = 64
)

// FileLimits bounds the file services of a [Client]. A field that is
// zero or less uses its default. A read that goes beyond a limit is
// given up with an error that wraps [ErrLimitExceeded], and the file is
// closed on the server (FileClose).
type FileLimits struct {
	// MaxSize is the size of the largest file [Client.ReadFile] reads
	// into memory; zero or less means [DefaultMaxFileSize]. A file whose
	// announced size is larger is refused before it is read. It does not
	// apply to [Client.DownloadFile], which streams.
	MaxSize int64

	// SizeTolerance is how many bytes more than the size announced when
	// the file was opened [Client.ReadFile] and [Client.DownloadFile]
	// accept; zero or less means [DefaultFileSizeTolerance].
	SizeTolerance int64

	// MaxEmptyChunks is the number of consecutive FileRead answers that
	// carry no data and announce more (MoreFollows) a read accepts; zero
	// or less means [DefaultMaxEmptyFileChunks].
	MaxEmptyChunks int
}

// resolved returns the limits with the defaults filled in.
func (l FileLimits) resolved() FileLimits {
	if l.MaxSize <= 0 {
		l.MaxSize = DefaultMaxFileSize
	}
	if l.SizeTolerance <= 0 {
		l.SizeTolerance = DefaultFileSizeTolerance
	}
	if l.MaxEmptyChunks <= 0 {
		l.MaxEmptyChunks = DefaultMaxEmptyFileChunks
	}
	return l
}

// Defaults of [JournalLimits].
const (
	// DefaultMaxJournalEntries is the number of entries
	// [Client.ReadJournalAll] and [Client.ReadJournalAfterAll] accept:
	// 1,000,000.
	DefaultMaxJournalEntries = 1_000_000

	// DefaultMaxJournalBytes is the estimated memory of the entries
	// [Client.ReadJournalAll] and [Client.ReadJournalAfterAll] accept:
	// 256 MiB.
	DefaultMaxJournalBytes int64 = 256 << 20
)

// JournalLimits bounds the entries [Client.ReadJournalAll] and
// [Client.ReadJournalAfterAll] collect over the pages of a journal. A
// field that is zero uses its default; a negative field means no limit.
// A read that goes beyond a limit is given up with an error that wraps
// [ErrLimitExceeded]. The single-page reads ([Client.ReadJournal],
// [Client.ReadJournalAfter]) are bounded by the MMS PDU size.
type JournalLimits struct {
	// MaxEntries is the number of entries accepted; zero means
	// [DefaultMaxJournalEntries].
	MaxEntries int

	// MaxBytes is the estimated memory of the entries accepted (entry
	// IDs, tags and decoded values); zero means
	// [DefaultMaxJournalBytes].
	MaxBytes int64
}

// resolved returns the limits with the defaults filled in; no limit is
// the largest value of the field.
func (l JournalLimits) resolved() JournalLimits {
	switch {
	case l.MaxEntries == 0:
		l.MaxEntries = DefaultMaxJournalEntries
	case l.MaxEntries < 0:
		l.MaxEntries = math.MaxInt
	}
	switch {
	case l.MaxBytes == 0:
		l.MaxBytes = DefaultMaxJournalBytes
	case l.MaxBytes < 0:
		l.MaxBytes = math.MaxInt64
	}
	return l
}

// CacheStrategy controls client-side caching of IEC 61850 model
// discovery results to reduce server load during repeated browse
// operations.
type CacheStrategy int

const (
	// CacheNone disables caching. Every browse/discovery call hits
	// the server. This is the default.
	CacheNone CacheStrategy = iota

	// CacheExplicit enables a cache that is only populated via
	// explicit calls to [Client.RefreshCache] or
	// [Client.RefreshLDCache]. Browse methods consult the cache
	// if populated, otherwise fetch from the server without
	// storing the result. Use [Client.InvalidateCache] to clear.
	CacheExplicit

	// CacheLazy transparently caches results on first access.
	// Subsequent accesses reuse cached data. Explicit invalidation
	// and refresh are still available via [Client.InvalidateCache]
	// and [Client.RefreshCache].
	CacheLazy
)

// StrictnessOptions controls how strictly the client validates server
// responses and reference formats. The zero value uses pragmatic
// defaults suitable for interop with real-world IEC 61850 servers.
type StrictnessOptions struct {
	// RejectUnknownFC, when true, causes browse and tree operations
	// to return an error when an item ID contains a functional
	// constraint that is not in the IEC 61850 standard set. When
	// false (the default), unknown FCs are silently accepted and
	// stored as-is.
	RejectUnknownFC bool

	// VerifyReportCandidates, when true, causes [Client.ListReports]
	// to read and decode each heuristic RCB candidate, excluding
	// items that fail to decode as valid RCB structures. When false
	// (the default), discovery uses the fast naming-heuristic only.
	VerifyReportCandidates bool
}
