// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-mms"

	"github.com/otfabric/go-iec61850/internal/obs"
	"github.com/otfabric/go-iec61850/internal/oncall"
	"github.com/otfabric/go-iec61850/internal/servermodel"
	"github.com/otfabric/go-iec61850/scl"
)

// Server is an IEC 61850 MMS server built from an SCL data model.
//
// # Stability
//
// The server API is stable as of v1.0.0. It supports variable
// registration, control operations (direct normal, SBO normal, and SBOw
// enhanced security with connection-scoped ownership enforcement),
// runtime report delivery (data-change, quality-change, integrity-period,
// GI triggers, BRCB replay on re-enable), setting groups (active/edit
// selection, confirmation, handler callbacks), and journal services
// (runtime log entry generation with in-memory storage).
//
// # Known limitations
//
//   - SCL array/count attributes are parsed but not expanded during
//     server model registration. DA elements with count > 1 are
//     registered as scalar variables.
//   - Enum BTypes are mapped to generic integers (INT8) without
//     stronger enum-type semantics.
//   - Dataset and report cross-references are validated only within
//     the same logical node. Cross-LN dataset references are not
//     supported.
//   - Runtime report engine sends URCBs to the enabling connection
//     and broadcasts BRCBs to all connections. Multi-client URCB
//     arbitration and segmented report generation are not yet
//     implemented.
//   - BRCB buffering is in-memory with configurable depth. There is
//     no persistent buffer storage or replay-on-reconnect.
//   - Control handlers support SBO ownership enforcement and
//     enhanced-security ctlNum verification, but interlocking,
//     synchrocheck, and command termination are application
//     responsibility via callbacks.
//
// # Architecture
//
// The Server wraps a [mms.Server] and populates its variable registry
// from an IEC 61850 data model derived from an SCL file. Data
// attribute values are stored in a thread-safe [ValueStore] that backs
// the MMS read/write callbacks. Call [Server.Close] for orderly
// shutdown of runtime engines when the server is no longer needed.
type Server struct {
	logs   *obs.Logs
	logger *slog.Logger
	model  *servermodel.Model
	store  *servermodel.ValueStore
	mms    *mms.Server

	controlMu sync.RWMutex
	// controlLife orders control-model value writes (stSeld, the default
	// operate) before Close; controlClosed is set by Close.
	controlLife   sync.RWMutex
	controlClosed bool
	controls      map[string]*controlRegistration

	// enginesClosed is set by Close: JournalEngine and SettingGroupEngine
	// return nil from then on.
	enginesClosed atomic.Bool

	reportEngine       *ReportEngine
	reportMaxPDU       int // MMS MaxPDUSize bounding one InformationReport
	newReportBuffer    func(ldName, rcbItemID string) ReportBuffer
	reportBufferStage  int    // ServerOptions.ReportBufferStage
	minIntgPd          uint32 // ms; ServerOptions.MinIntegrityPeriod, 0 = no minimum
	sgEngine           *SettingGroupEngine
	journalEngine      *JournalEngine
	mmsJournalProvider *MemoryJournalProvider
	gooseEngine        *GOOSEEngine
	svEngine           *SVEngine

	hasFileProvider bool
	hasIdentity     bool
	onConnect       func(ConnectionEvent)
	onDisconnect    func(ConnectionEvent)

	// hookListeners are the listeners of the hook-routing accept loop,
	// closed by Shutdown (mms.Server only tracks its own listeners).
	// conns are the connection goroutines that loop started and that have
	// not returned; Shutdown waits for them. No goroutine is added once
	// shutdown is set. All three are guarded by lnMu.
	lnMu          sync.Mutex
	hookListeners map[mms.TransportListener]struct{}
	shutdown      bool
	conns         map[*servedConn]struct{}
	// downCh is closed when shutdown is set; it ends the accept backoff
	// of ListenAndServe. Guarded by lnMu, created on first use.
	downCh chan struct{}
	// gaveUpCh is closed when a Shutdown stopped waiting for the
	// connection goroutines (its context ended): ListenAndServe then
	// stops waiting for them too. Guarded by lnMu, created on first use.
	gaveUpCh   chan struct{}
	gaveUpOnce sync.Once

	// maxConns bounds conns (ServerOptions.MaxConnections, default
	// filled in).
	maxConns int

	// Counters of Stats.
	connsRefused   atomic.Uint64
	connsAbandoned atomic.Uint64
	// lnCloses are the listener Closes started by Shutdown or
	// ListenAndServe and not returned yet, one per listener. Guarded by
	// lnMu.
	lnCloses map[mms.TransportListener]*listenerClose
	// lnClosesAbandoned and lnClosesRunning count the listener Closes
	// that Shutdown or ListenAndServe stopped waiting for, and those of
	// them still running (ServerStats.ListenerClosesAbandoned and
	// ListenerClosesAbandonedRunning).
	lnClosesAbandoned atomic.Uint64
	lnClosesRunning   atomic.Int64
	// connGoroutines are the connection goroutines of ListenAndServe, so
	// that a Shutdown called on one of them does not wait for itself.
	connGoroutines       oncall.Group
	reportStageOverflows atomic.Uint64

	// cb calls application code under a recover and counts the calls
	// that did not return normally (ServerStats.CallbacksRecovered).
	cb *callbackGuard

	// bg tracks background sends (CommandTermination) stopped by Close.
	bg backgroundTasks

	// clock stamps protocol values (ServerOptions.Clock); nil is
	// SystemClock. Timers never use it.
	sampled lazySampledClock // engineClock
	clock   Clock

	// observers holds the lanes on which OnConnect, OnDisconnect and
	// SecurityEvents are called (see observerLane).
	observers observers

	// sec is the Authorizer and the SecurityEvents observer.
	sec *serverSecurity
	// stopping is set when Shutdown starts: a decision returned later
	// refuses.
	stopping atomic.Bool
}

// servedConn is one connection goroutine of [Server.ListenAndServe].
type servedConn struct {
	done chan struct{} // closed when the goroutine returns
	// abandoned is set when Shutdown or ListenAndServe stopped waiting
	// for the goroutine; it is counted once.
	abandoned atomic.Bool
}

// abandonConn counts sc in ConnectionsAbandoned unless it has returned
// or was counted before.
func (s *Server) abandonConn(sc *servedConn) {
	select {
	case <-sc.done:
		return
	default:
	}
	if sc.abandoned.CompareAndSwap(false, true) {
		s.connsAbandoned.Add(1)
		s.logger.Warn("iec61850: stopped waiting for a connection goroutine held by application code")
	}
}

// gaveUp returns the channel closed when a Shutdown stopped waiting for
// the connection goroutines.
func (s *Server) gaveUp() chan struct{} {
	s.lnMu.Lock()
	defer s.lnMu.Unlock()
	if s.gaveUpCh == nil {
		s.gaveUpCh = make(chan struct{})
	}
	return s.gaveUpCh
}

// ServerOptions configures the IEC 61850 server.
//
// The server calls application code under a recover: OnConnect and
// OnDisconnect, the FileProvider, Authenticate, Metrics and a
// JournalProvider set in MMS, the [ControlHandler] and
// [SettingGroupHandler] callbacks, and the code a variable read or write
// reaches (the report buffers, the Clock). A call that does not return
// normally is logged with its stack at error level and counted in
// [ServerStats.CallbacksRecovered], and the request is answered with an
// error: object-access-denied for a variable read or write, a service
// error for a file or journal service, a rejection of the association
// for Authenticate and a refusal for a control service. A connection
// hook or a Metrics call loses that event. The connection, the other
// associations and the process go on. Code registered directly on
// [Server.MMS] is called by go-mms as it is.
//
// A call that ends its goroutine with runtime.Goexit is logged and
// counted the same way. On an association's goroutine (a handler, the
// Authorizer) it ends that association, as go-mms ends it
// ([mms.ErrCallbackExited]); a control it held is released and OnDisconnect
// is called. In an observer (OnConnect, OnDisconnect, SecurityEvents) it
// ends that call only: the observers are called on a lane of the
// association (since v1.32.0, see SecurityEvents). On a goroutine of the
// server's own (a CommandTermination's
// OnExecute, a time activated operate, the report and log engines, the
// SV publishers) it ends that one piece of work: a control's execution
// ends with a negative CommandTermination, a report engine loop is
// started again, an SV publisher stops. A GOOSE publisher's Transport is
// called by a goroutine of the publisher: a call that ends it is counted
// as a send error, and the next frame is sent (since v1.32.0). A report
// buffer that panics is answered as an empty buffer (since v1.25.0).
// The Clock is read by a goroutine of its own and never by a request or
// an engine (since v1.32.0, see [ServerOptions].Clock): a Clock that
// panics or calls runtime.Goexit is logged and counted, and the stamps
// it would have given are the host time, flagged ClockNotSynchronized.
type ServerOptions struct {
	// Logger, when non-nil, enables structured logging. When
	// [ServerOptions.MMS].Logger is also nil, the server's logger is
	// passed through to the underlying [mms.Server]. ISO transport
	// logging ([iso.WithLogger]) is independent and is not set from here.
	//
	// The Logger's handler is called on a goroutine of the server, one
	// record at a time, never on the goroutine that logs: a record is
	// queued (at most 256), and one that finds the queue full is dropped
	// and counted ([ServerStats].LogRecordsDropped). Enabled is answered
	// from the handler's last answer for that level (a level it declined
	// is asked again after a second). [Server.FlushLogs] waits for the
	// queue. Before v1.32.0 the handler was called on the goroutine that
	// logged: the goroutines of the associations, the engines and the
	// accept loop.
	Logger *slog.Logger

	// Identity, when non-nil, registers the MMS Identify handler so
	// that clients can query vendor/model/revision. Without this,
	// Identify requests are rejected with service-unsupported.
	Identity *ServerIdentity

	// FileProvider, when non-nil, enables MMS file services
	// (FileOpen, FileRead, FileClose, FileDelete, FileDirectory).
	// This is a convenience field; it is equivalent to setting
	// MMS.FileProvider.
	FileProvider mms.FileProvider

	// Authenticate, when non-nil, is called during association
	// establishment to accept or reject peers. This is a convenience
	// field; it is equivalent to setting MMS.Authenticate.
	Authenticate mms.Authenticator

	// OnConnect, when non-nil, is called for each transport connection
	// [Server.Serve] serves, queued when Serve starts, before the MMS
	// association handshake. This fires even if the association
	// subsequently fails. It is called on the association's observer
	// lane, as SecurityEvents is, and the association is served
	// meanwhile (since v1.32.0; before, Serve waited for it, and a
	// runtime.Goexit in it closed the transport).
	OnConnect func(ConnectionEvent)

	// OnDisconnect, when non-nil, is called after a transport
	// connection's [Server.Serve] call has ended (the connection is
	// fully closed regardless of how it ended), also when a callback of
	// that connection called runtime.Goexit (since v1.25.0). It is
	// queued on the association's observer lane after its OnConnect and
	// SecurityEvents, and called there; Serve returns, and the
	// connection's [ServerOptions.MaxConnections] place is free, without
	// waiting for it (since v1.32.0; before, Serve returned after it).
	// [Server.Shutdown] waits for it within its context.
	OnDisconnect func(ConnectionEvent)

	// AllowReadOnlyFCWrites, when true, lets MMS clients write data
	// attributes of the read-only functional constraints: status (ST),
	// measurands (MX), setting-group values (SG), service responses
	// (SR), operate-received (OR) and extended definitions (EX). IEC
	// 61850-7-2 makes them read-only to clients, and by default a write
	// is answered with object-access-denied; the application changes
	// them with [Server.SetValue]. Set it only for a simulator or a test
	// fixture whose peers drive status values over MMS. It is not
	// conformant and lets any associated client change process data.
	AllowReadOnlyFCWrites bool

	// AllowEmptyReportDatSet serves report control blocks that have no data
	// set (SCL datSet absent or empty), which SCL and IEC 61850-7-2 allow:
	// a client writes DatSet before it enables the RCB. By default such a
	// model is refused, because the RCB cannot report as configured.
	// Enabling an RCB while its DatSet is still empty is refused either way.
	AllowEmptyReportDatSet bool

	// NewReportBuffer, when non-nil, returns the buffer of each buffered
	// report control block (ldName is the logical device, rcbItemID the
	// MMS item such as "LLN0$BR$brcb01"); [Server.EnableReports] calls it
	// once per BRCB. A nil result, or a nil NewReportBuffer, uses
	// [NewMemoryReportBuffer] with 1000 entries and no byte limit. URCBs
	// always use the in-memory queue.
	//
	// A buffer that is not a [*MemoryReportBuffer] is staged: the report
	// engine calls it on goroutines of its own with none of its locks
	// held (see [ReportBuffer]), so that a slow or blocked buffer delays
	// only its own RCB.
	NewReportBuffer func(ldName, rcbItemID string) ReportBuffer

	// ReportBufferStage bounds, per BRCB, the changes (appends, removals,
	// purges) of a staged [ReportBuffer] that wait to be applied. An entry
	// created while the stage is full is lost: like an entry the buffer
	// cannot store, it sets BufOvfl in the next report, and it is counted
	// in [ServerStats.ReportBufferStageOverflows]. Zero or less means
	// [DefaultReportBufferStage] (1000). Since v1.29.0.
	ReportBufferStage int

	// SynchronousReportBuffer is ignored: a [ReportBuffer] that
	// [ServerOptions.NewReportBuffer] returns is always staged (see
	// NewReportBuffer).
	//
	// Deprecated: from v1.29.0 to v1.31.0 it made the report engine call
	// the buffer with its locks held, on the goroutine that changed the
	// value, as releases before v1.29.0 did; a buffer call that did not
	// return then blocked [Server.SetValue] of every key, the writes and
	// controls of every association, report delivery and [Server.Close].
	// No option restores that. A buffer that relied on being called on
	// the goroutine of SetValue reads its context from the [ReportEntry]
	// instead.
	SynchronousReportBuffer bool

	// Metrics, when non-nil, receives the MMS request and connection
	// events of the server (see [mms.Metrics]). It is a convenience field
	// equivalent to MMS.Metrics, which takes precedence when both are set.
	Metrics mms.Metrics

	// MMS holds the underlying MMS server options. Fields set here
	// take precedence over convenience fields above (FileProvider,
	// Authenticate) when both are set.
	//
	// A negative MMS.AssociationTimeout or MMS.WriteTimeout is an error
	// of [NewServer], matching [ErrInvalidArgument] and
	// [mms.ErrInvalidArgument] ([mms.ServerOptions.Validate]); zero means
	// the default (30 s, 10 s). Before v1.34.0 a negative value meant the
	// default (go-mms v1.23.0), and before v1.33.0 no bound.
	MMS mms.ServerOptions

	// Clock stamps the protocol times the server sets: the `t` the
	// default operate writes (also at the end of a ProcessResponse
	// travel), report TimeStamp and BRCB TimeOfEntry,
	// journal entry times, SGCB LActTm, and GOOSE T and SV RefrTm
	// (with their TimeQuality). Nil is [SystemClock]: the host time,
	// "clock not synchronised". Timers (sboTimeout, operTm, IntgPd,
	// BufTm, ResvTms) run on the monotonic clock and ignore it; see
	// [Clock].
	//
	// The server's goroutines (the requests of the associations, the
	// control model, the engines) do not call the Clock: it is read on a
	// goroutine of the server, at most one call at a time, whenever its
	// last reading is older than 100 ms when a stamp is needed, and a
	// stamp is that reading advanced by the host's monotonic clock. When
	// no reading is available (the first stamp waits at most 100 ms for
	// the first one) or the last one is older than 10 s (a Clock that
	// blocks), the stamp is the host time with ClockNotSynchronized and
	// 10 bits of accuracy. A step of the Clock shows in the stamps within
	// 100 ms. Before v1.32.0 the goroutine that stamped called Now and
	// Quality.
	Clock Clock

	// MaxConnections bounds the connections [Server.ListenAndServe]
	// serves at once, over all its listeners; zero or less means
	// [DefaultMaxConnections]. A connection accepted beyond it is closed
	// at once, before OnConnect and the association, and counted in
	// [ServerStats.ConnectionsRefused]. Connections given to
	// [Server.Serve] by the caller are not counted.
	//
	// It is also the bound on the associations the server holds at a
	// time, those of connections given to [Server.Serve] included, unless
	// MMS.MaxAssociations is set ([mms.ServerOptions]). That bound is at
	// most [mms.MaxAssociationsLimit] (65535): [NewServer] refuses a
	// larger MaxConnections when MMS.MaxAssociations is not set, and a
	// larger MMS.MaxAssociations (since v1.35.0).
	//
	// MMS.MaxAssociationsPerSource is the share of these associations of
	// one source (an IPv4 address, an IPv6 /64): by default 8 or the bound
	// less one when that is smaller (go-mms v1.25.0, since go-iec61850
	// v1.35.0; 8 since v1.33.0). [NewServer] refuses a share of the bound
	// or more when the bound is above 1. A device that serves one upstream, such as a gateway, with
	// every association sets MaxConnections (or MMS.MaxAssociations) to
	// 1, or lets that upstream take its share.
	MaxConnections int

	// MinIntegrityPeriod is the smallest non-zero IntgPd that may be
	// written to a BRCB, URCB or LCB, by an MMS client or through
	// [ReportEngine.HandleRCBWrite] and [JournalEngine.HandleLCBWrite];
	// a smaller non-zero value is refused with object-value-invalid,
	// so a client cannot make the server produce integrity reports or
	// journal entries at an unbounded rate. IntgPd 0 (no integrity
	// period) is always accepted, and periods configured in the model
	// (SCL) are not checked. Zero means [DefaultMinIntegrityPeriod]; a
	// negative value removes the minimum. It is rounded up to whole
	// milliseconds, the unit of IntgPd.
	MinIntegrityPeriod time.Duration

	// Authorize, when non-nil, is asked before the server carries out an
	// ACSI operation of an association: a Read or Write of a variable,
	// each control service, and every other confirmed MMS request. See
	// [Authorizer] for where it runs, what it is given, what it grants and
	// how a refusal is answered. Nil asks nothing. A
	// [mms.ServerOptions].Authorize set in MMS is asked first, with the MMS
	// request. Since v1.25.0.
	Authorize Authorizer

	// AuthorizeTimeout bounds each call of Authorize: a call that has not
	// returned by then refuses its operation (the reason matches
	// [ErrDecisionTimedOut]), and is abandoned and counted
	// ([ServerStats].AuthorizerAbandoned); see [Authorizer]. Zero means
	// [DefaultAuthorizeTimeout] (5 s); a negative value, or one above
	// [MaxAuthorizeTimeout] (1 minute), is refused by [NewServer]
	// ([ErrInvalidArgument]). No value waits without a bound. Since
	// v1.36.0; before, the server waited for the Authorizer until it
	// returned or [Server.Shutdown] stopped waiting.
	AuthorizeTimeout time.Duration

	// SecurityEvents, when non-nil, receives the security-relevant facts
	// of the IEC 61850 layer: the decisions of Authorize, the answers the
	// server decided for control services and the CommandTerminations it
	// wrote (see [SecurityEvent]). Since v1.25.0.
	//
	// It is called on the observer lane of the association the event
	// belongs to (since v1.32.0; before, it was called on the goroutine
	// that decided, and the association, and a control it had reserved,
	// waited for it). The goroutine that decided queues the event and
	// goes on: the answer may be written before the event is delivered.
	// Each association served by [Server.Serve] has its own lane, which
	// calls OnConnect, SecurityEvents and OnDisconnect of that
	// association in order, one call at a time; the lanes of different
	// associations run independently, so a call that does not return
	// holds only the observations of its own association. Up to 256
	// SecurityEvents of an association wait for the observer; one more
	// is dropped, counted in [ServerStats].ObservationsDropped, and the
	// next one delivered carries the number lost in
	// [SecurityEvent].LostBefore. OnConnect and OnDisconnect are never
	// dropped for SecurityEvents. [Server.FlushObservations] waits for
	// the lanes; [Server.Shutdown] waits for them within its context and
	// counts a lane it stopped waiting for in
	// [ServerStats].ObservationsAbandoned. A call that panics or calls
	// runtime.Goexit is logged and counted in CallbacksRecovered; it
	// cannot change an outcome, and the lane goes on.
	SecurityEvents func(SecurityEvent)
}

// DefaultMaxConnections is the default [ServerOptions.MaxConnections].
const DefaultMaxConnections = 1024

// DefaultMinIntegrityPeriod is the default
// [ServerOptions.MinIntegrityPeriod].
const DefaultMinIntegrityPeriod = 100 * time.Millisecond

// minIntgPdMillis returns ServerOptions.MinIntegrityPeriod in whole
// milliseconds (rounded up), 0 for no minimum.
func minIntgPdMillis(d time.Duration) uint32 {
	switch {
	case d < 0:
		return 0
	case d == 0:
		d = DefaultMinIntegrityPeriod
	}
	if d >= math.MaxUint32*time.Millisecond {
		return math.MaxUint32
	}
	return uint32((d + time.Millisecond - 1) / time.Millisecond)
}

// ServerStats counts connections and callbacks of a [Server]; see
// [Server.Stats].
type ServerStats struct {
	// Connections is the number of connections [Server.ListenAndServe]
	// serves now.
	Connections int

	// ConnectionsRefused counts the connections closed at once because
	// [ServerOptions.MaxConnections] were served.
	ConnectionsRefused uint64

	// CallbacksRecovered counts the calls of application code (hooks,
	// providers, handlers, metrics) that did not return normally (see
	// [ServerOptions]).
	CallbacksRecovered uint64

	// ReportBufferStageOverflows counts the report entries lost because
	// the stage of an application [ReportBuffer] was full (see
	// [ServerOptions.ReportBufferStage]). Since v1.29.0.
	ReportBufferStageOverflows uint64

	// LogRecordsDropped counts the log records of the server (and of the
	// MMS server, when it uses the server's logger, and of the GOOSE and
	// SV engines) that were not
	// delivered to the Logger's handler because its queue was full
	// (see [ServerOptions].Logger). Since v1.32.0.
	LogRecordsDropped uint64

	// ConnectionsAbandoned counts the connection goroutines of
	// ListenAndServe that Shutdown or ListenAndServe stopped waiting for
	// because application code on them (a handler) had
	// not returned: Shutdown when its context ended, ListenAndServe 5 s
	// after its context ended or its listener failed. Each is counted
	// once; it returns on its own when that code does. Since v1.32.0.
	ConnectionsAbandoned uint64

	// ObservationsDropped counts the observer calls (SecurityEvents,
	// OnConnect, OnDisconnect) not made: a SecurityEvent that found its
	// association's lane full, an observation queued after Shutdown
	// closed the lanes, and the observations still queued when Shutdown
	// stopped waiting (see [ServerOptions].SecurityEvents). Since
	// v1.32.0.
	ObservationsDropped uint64

	// ObservationsAbandoned counts the observer lanes that Close or
	// Shutdown stopped waiting for because an observer had not returned
	// within its bound. Since v1.32.0.
	ObservationsAbandoned uint64

	// ListenerClosesAbandoned counts the Closes of listeners of
	// ListenAndServe that Shutdown or ListenAndServe stopped waiting for
	// at their bound, each once: an iso.Listener's Close waits for its
	// log handler and security events up to its handshake timeout
	// (go-mms v1.23.0). ListenerClosesAbandonedRunning is how many of
	// them have not returned yet; it drops when one returns. Since
	// v1.33.0.
	ListenerClosesAbandoned        uint64
	ListenerClosesAbandonedRunning int

	// ControlTasksAbandoned counts the background tasks of controls
	// (OnExecute, a time-activated operate and its checks, the travel of
	// a normal-security operate) that Close or Shutdown stopped waiting
	// for at their bound, each once; ControlTasksAbandonedRunning is how
	// many of them have not returned yet. Since v1.36.0 (before, counted
	// internally and logged only).
	ControlTasksAbandoned        uint64
	ControlTasksAbandonedRunning int

	// SettingGroupCallbacksAbandoned counts the [SettingGroupHandler]
	// callbacks that ran when Close or Shutdown stopped the setting group
	// engine, which does not wait for them (they run on the goroutine of
	// the association that wrote), each once;
	// SettingGroupCallbacksAbandonedRunning is how many of them have not
	// returned yet. Since v1.36.0 (before, counted internally and logged
	// only).
	SettingGroupCallbacksAbandoned        uint64
	SettingGroupCallbacksAbandonedRunning int

	// ReportBufferCallsAbandoned counts the goroutines of the report
	// engine that Close, Shutdown or [ReportEngine.Stop] stopped waiting
	// for at their bound, held by an application [ReportBuffer], each
	// once; ReportBufferCallsAbandonedRunning is how many of them have
	// not returned yet. Since v1.36.0 (before, logged only).
	ReportBufferCallsAbandoned        uint64
	ReportBufferCallsAbandonedRunning int

	// PublisherCallsAbandoned counts the calls of application code of the
	// publishers of the GOOSE and SV engines (the Transport's Send, an SV
	// Source) that the close of a publisher stopped waiting for at its
	// bound: at Close, Shutdown, [GOOSEEngine.Stop], [SVEngine.Stop], or
	// GoEna or SvEna set to false; each once.
	// PublisherCallsAbandonedRunning is how many of them have not
	// returned yet. Since v1.36.0 (before, logged only).
	PublisherCallsAbandoned        uint64
	PublisherCallsAbandonedRunning int

	// ClockCallsAbandoned counts the calls of [ServerOptions].Clock that
	// Close or Shutdown stopped waiting for at their bound, each once;
	// ClockCallsAbandonedRunning is how many of them have not returned
	// yet. Since v1.36.0.
	ClockCallsAbandoned        uint64
	ClockCallsAbandonedRunning int

	// AuthorizerAbandoned counts the calls of [ServerOptions].Authorize
	// the server stopped waiting for: at [ServerOptions].AuthorizeTimeout,
	// or when the request's association or the server ended first. Each
	// refused its operation. AuthorizerAbandonedRunning is how many of
	// them have not returned yet. AuthorizerLate counts the abandoned
	// calls that
	// have returned since (their decision was discarded);
	// AuthorizerNotCalled the operations refused without calling the
	// Authorizer because an abandoned call for their association still
	// ran. Since v1.36.0.
	AuthorizerAbandoned        uint64
	AuthorizerAbandonedRunning int
	AuthorizerLate             uint64
	AuthorizerNotCalled        uint64
}

// Stats returns the counters of the server. It is safe to call from any
// goroutine.
func (s *Server) Stats() ServerStats {
	s.lnMu.Lock()
	n := len(s.conns)
	s.lnMu.Unlock()
	ost, flushAbandoned := s.observers.stats()
	st := ServerStats{
		Connections:                n,
		ConnectionsRefused:         s.connsRefused.Load(),
		ConnectionsAbandoned:       s.connsAbandoned.Load(),
		CallbacksRecovered:         s.cb.count(),
		ReportBufferStageOverflows: s.reportStageOverflows.Load(),
		LogRecordsDropped:          s.logStats().Dropped,
		ObservationsDropped:        ost.Dropped,
		ObservationsAbandoned:      ost.Abandoned + flushAbandoned,

		ListenerClosesAbandoned:        s.lnClosesAbandoned.Load(),
		ListenerClosesAbandonedRunning: int(s.lnClosesRunning.Load()),

		ControlTasksAbandoned:        s.bg.abandoned.Load(),
		ControlTasksAbandonedRunning: int(s.bg.abandonedRunning.Load()),

		AuthorizerAbandoned:        s.sec.abandoned.Load(),
		AuthorizerAbandonedRunning: int(s.sec.abandonedRunning.Load()),
		AuthorizerLate:             s.sec.late.Load(),
		AuthorizerNotCalled:        s.sec.notCalled.Load(),
	}
	if e := s.sgEngine; e != nil {
		st.SettingGroupCallbacksAbandoned = e.abandoned.Load()
		st.SettingGroupCallbacksAbandonedRunning = int(e.abandonedRunning.Load())
	}
	st.ReportBufferCallsAbandoned, st.ReportBufferCallsAbandonedRunning = s.reportEngine.abandonedCounts()
	if e := s.gooseEngine; e != nil {
		t, r := e.abandoned.counts()
		st.PublisherCallsAbandoned += t
		st.PublisherCallsAbandonedRunning += r
	}
	if e := s.svEngine; e != nil {
		t, r := e.abandoned.counts()
		st.PublisherCallsAbandoned += t
		st.PublisherCallsAbandonedRunning += r
	}
	if c, ok := s.sampled.loaded(); ok {
		st.ClockCallsAbandoned, st.ClockCallsAbandonedRunning = c.s.Abandoned()
	}
	return st
}

// FlushLogs waits until the log records of the server queued before the
// call have been delivered to the Logger's handler (or dropped), or
// until ctx is done, and then returns ctx's error. It also waits for the
// records of the GOOSE and SV engines given a Logger of their own
// (GOOSEOptions.Logger, SVOptions.Logger). Called from a handler, it does
// not wait for that handler's queue. Since v1.32.0.
func (s *Server) FlushLogs(ctx context.Context) error {
	for _, l := range s.allLogs() {
		if err := l.Flush(ctx); err != nil {
			return err
		}
	}
	return nil
}

// allLogs returns the log queues of the server and of its engines.
func (s *Server) allLogs() []*obs.Logs {
	out := []*obs.Logs{s.logs}
	if e := s.gooseEngine; e != nil && e.logs != nil {
		out = append(out, e.logs)
	}
	if e := s.svEngine; e != nil && e.logs != nil {
		out = append(out, e.logs)
	}
	return out
}

// logStats sums the counts of the server's and engines' log queues.
func (s *Server) logStats() obs.Stats {
	var st obs.Stats
	for _, l := range s.allLogs() {
		st = st.Add(l.Stats())
	}
	return st
}

// NewServer creates an IEC 61850 server from the given data model.
//
// The model is typically built via [NewServerModelFromSCL]. After
// construction, call [Server.Serve] or [Server.ListenAndServe] to
// accept client connections.
//
// Options go-mms refuses ([mms.ServerOptions.Validate]: a negative
// MMS.AssociationTimeout or MMS.WriteTimeout, since v1.34.0; an
// MMS.AuthorizeTimeout out of its range, an association bound above
// [mms.MaxAssociationsLimit], or an MMS.MaxAssociationsPerSource of the
// association bound or more, since v1.35.0) are an error matching
// [ErrInvalidArgument] and [mms.ErrInvalidArgument]. The association
// bound is MMS.MaxAssociations, or MaxConnections when it is not set.
func NewServer(model *servermodel.Model, opts ServerOptions) (*Server, error) {
	if model == nil {
		return nil, fmt.Errorf("iec61850: nil server model")
	}
	// go-mms refuses these options (v1.24.0, v1.25.0); NewServer refuses
	// them here, where it can return an error, before anything is built,
	// with the association bound it will give go-mms.
	if err := validateServerMMS(opts); err != nil {
		return nil, err
	}

	if errs := model.ValidateWith(servermodel.ValidateOptions{AllowEmptyReportDatSet: opts.AllowEmptyReportDatSet}); len(errs) > 0 {
		return nil, fmt.Errorf("iec61850: model validation failed (%d errors): %w", len(errs), errors.Join(errs...))
	}
	authTimeout, err := authorizeTimeout(opts.AuthorizeTimeout)
	if err != nil {
		return nil, err
	}

	// The server's records reach the application's handler on a
	// goroutine of their own: no request, worker or engine goroutine
	// waits for the handler (CONC-R02).
	logs := obs.NewLogs(opts.Logger, nil)
	logger := logs.Logger()

	mmsOpts := opts.MMS
	if mmsOpts.Logger == nil {
		mmsOpts.Logger = logger
	}

	if opts.FileProvider != nil && mmsOpts.FileProvider == nil {
		mmsOpts.FileProvider = opts.FileProvider
	}
	if opts.Metrics != nil && mmsOpts.Metrics == nil {
		mmsOpts.Metrics = opts.Metrics
	}
	if opts.Authenticate != nil && mmsOpts.Authenticate == nil {
		mmsOpts.Authenticate = opts.Authenticate
	}

	var mjp *MemoryJournalProvider
	if jp, ok := mmsOpts.JournalProvider.(*MemoryJournalProvider); ok {
		mjp = jp
	} else if mmsOpts.JournalProvider == nil && modelHasLogs(model) {
		mjp = NewMemoryJournalProvider()
		mmsOpts.JournalProvider = mjp
	}

	// Application code that go-mms calls on its goroutines runs under a
	// recover (see ServerOptions).
	cb := &callbackGuard{logger: logger}
	if mmsOpts.FileProvider != nil {
		mmsOpts.FileProvider = &guardedFileProvider{p: mmsOpts.FileProvider, g: cb}
	}
	if mmsOpts.Authenticate != nil {
		mmsOpts.Authenticate = cb.authenticator(mmsOpts.Authenticate)
	}
	mmsOpts.Metrics = guardMetrics(mmsOpts.Metrics, cb)
	if mmsOpts.JournalProvider != nil && mjp == nil {
		mmsOpts.JournalProvider = guardJournal(mmsOpts.JournalProvider, cb)
	}
	sec := &serverSecurity{authorize: opts.Authorize, events: opts.SecurityEvents, cb: cb, logger: logger, timeout: authTimeout}
	if opts.Authorize != nil {
		mmsOpts.Authorize = sec.mmsAuthorizer(mmsOpts.Authorize)
	}

	// go-mms bounds the associations a server holds (100 when
	// MaxAssociations is zero). Unless MMS.MaxAssociations is set, the
	// bound is MaxConnections, so that every connection ListenAndServe
	// serves can associate.
	maxConns := maxConnsOrDefault(opts.MaxConnections)
	if mmsOpts.MaxAssociations == 0 {
		mmsOpts.MaxAssociations = maxConns
	}

	mmsSrv := mms.NewServer(mmsOpts)

	vs, err := servermodel.RegisterModel(guardedRegistrar{srv: mmsSrv, g: cb, sec: sec}, model, servermodel.NewValueStoreWithOptions(servermodel.ValueStoreOptions{
		AllowReadOnlyFCWrites: opts.AllowReadOnlyFCWrites,
	}))
	if err != nil {
		return nil, fmt.Errorf("iec61850: register model: %w", err)
	}

	s := &Server{
		logs:               logs,
		logger:             logger,
		model:              model,
		store:              vs,
		mms:                mmsSrv,
		controls:           make(map[string]*controlRegistration),
		mmsJournalProvider: mjp,
		hasFileProvider:    mmsOpts.FileProvider != nil,
		onConnect:          opts.OnConnect,
		onDisconnect:       opts.OnDisconnect,
		reportMaxPDU:       mmsOpts.MMS.MaxPDUSize,
		clock:              clockOrSystem(opts.Clock),
		newReportBuffer:    opts.NewReportBuffer,
		reportBufferStage:  opts.ReportBufferStage,
		minIntgPd:          minIntgPdMillis(opts.MinIntegrityPeriod),
		maxConns:           maxConns,
		cb:                 cb,
		sec:                sec,
	}
	sec.ended = func() bool { return s.stopping.Load() || s.enginesClosed.Load() }
	if sec.events != nil {
		// The events of a context without an association lane (an
		// association served by the MMS server directly) have a lane of
		// the server.
		sec.fallback = s.newObserverLane()
		sec.fallback.end()
	}

	if opts.Identity != nil {
		s.HandleIdentify(*opts.Identity)
	}
	s.HandleStatus()
	s.installWriteInterceptor()
	vs.SetWriteGuard(s.guardControlWrite)

	logger.Info("iec61850: server created",
		"logical_devices", len(model.LogicalDevices))

	return s, nil
}

// engineClock is the server's Clock as the server's goroutines use it:
// the report, journal, setting group, GOOSE and SV engines, the control
// model and the requests of the associations. ServerOptions.Clock is read
// by a sampler under the guard (a Now or Quality that panics is logged,
// counted and answered by [SystemClock]); see sampledClock. Before
// v1.32.0 these goroutines called the Clock themselves, and on a
// request's goroutine a Clock that panicked refused the request.
func (s *Server) engineClock() Clock {
	return s.sampled.get(clockOrSystem(guardClock(s.clock, s.cb)))
}

// Model returns the server's data model. The returned pointer is
// shared with the server internals. The caller must not modify the
// model after server creation — doing so may corrupt the MMS
// variable registry and cause undefined runtime behaviour.
func (s *Server) Model() *servermodel.Model {
	return s.model
}

// ValueStore returns the server's value store for direct value
// manipulation (e.g., updating data attribute values from process
// inputs).
//
// When reports are enabled, prefer [Server.SetValue] which
// automatically triggers change-detection and report generation.
func (s *Server) ValueStore() *servermodel.ValueStore {
	return s.store
}

// SetValue updates a data attribute value in the store and notifies
// the report and GOOSE engines (if enabled) of the change. The storeKey follows
// the format "ldName/itemID" (see [servermodel.StoreKey]).
//
// This is the primary way to inject process values into a running
// server and have them trigger reports automatically.
func (s *Server) SetValue(ctx context.Context, storeKey string, val *mms.Value) {
	s.store.Set(storeKey, val)
	s.notifyValueChanged(ctx, storeKey)
}

// notifyValueChanged notifies the report, journal, GOOSE and SV engines
// of a change of the value under storeKey in the store.
func (s *Server) notifyValueChanged(ctx context.Context, storeKey string) {
	if s.reportEngine != nil {
		s.reportEngine.NotifyValueChanged(ctx, storeKey)
	}
	if s.journalEngine != nil {
		s.journalEngine.LogValueWrite(ctx, storeKey, s.engineClock().Now())
	}
	if s.gooseEngine != nil {
		s.gooseEngine.notify(storeKey)
	}
	if s.svEngine != nil {
		s.svEngine.notify(storeKey)
	}
}

// ReportEngine returns the report engine, or nil if reports have not
// been enabled via [Server.EnableReports].
func (s *Server) ReportEngine() *ReportEngine {
	return s.reportEngine
}

// installWriteInterceptor sets up the ValueStore write interceptor used for
// two distinct purposes (see [servermodel.ValueStore.SetWriteInterceptor]):
//
//   - RCB / SGCB subfield writes: the interceptor is called as a dispatcher
//     that can reject or reroute the write before (SGCB) or after (RCB) the
//     value is committed.
//
//   - Regular DA writes: the interceptor is called as a post-write hook after
//     the DA Write handler has already stored the new value.  Returning
//     (true, nil) signals that report notification was dispatched; it does NOT
//     roll back the store update.
//
// No recursion hazard: the interceptor is only triggered by MMS client Write
// callbacks registered during model registration, not by [ValueStore.Set].
// Runtime engines that call store.Set internally (e.g. SqNum updates, SGCB
// sync) bypass the interceptor and write directly to the store.
func (s *Server) installWriteInterceptor() {
	s.store.SetWriteInterceptor(func(ctx context.Context, storeKey string, val *mms.Value) (bool, error) {
		parts := strings.SplitN(storeKey, "/", 2)
		if len(parts) != 2 {
			return false, nil
		}
		ldName := parts[0]
		itemID := parts[1]

		if s.reportEngine != nil {
			if rcbItemID, subfield, ok := parseRCBStoreKey(itemID); ok {
				sc := mms.ServerConnFromContext(ctx)
				err := s.reportEngine.HandleRCBWrite(ctx, ldName, rcbItemID, subfield, val, sc)
				return true, err
			}
		}

		if s.journalEngine != nil {
			if lcbItem, attr, ok := servermodel.ParseLCBItem(itemID); ok {
				return true, s.journalEngine.HandleLCBWrite(ctx, ldName, lcbItem, attr, val)
			}
		}

		if s.sgEngine != nil {
			if subfield, ok := parseSGCBStoreKey(itemID); ok {
				err := s.sgEngine.HandleSGCBWrite(ctx, ldName, subfield, val)
				return true, err
			}
		}

		if s.gooseEngine != nil && strings.Contains(itemID, "$GO$") {
			if handled, err := s.gooseEngine.handleWrite(storeKey, val); handled {
				return true, err
			}
		}

		if s.svEngine != nil && strings.Contains(itemID, "$MS$") {
			if handled, err := s.svEngine.handleWrite(storeKey, val); handled {
				return true, err
			}
		}

		// CO functional-constraint write — dispatch to the control handler.
		// Store key format: "lnName$CO$doPath...$subAttr"
		// e.g. "GGIO1$CO$SPCSO1$Oper" or "GGIO1$CO$SPCSO1$Oper$ctlVal"
		if lnName, path, subAttr, ok := parseCOStoreKey(itemID); ok {
			err := s.handleControlWrite(ctx, ldName, lnName, path, subAttr, val)
			return true, err
		}

		// Regular data-attribute write by a connected MMS client.
		// The DA Write handler has already stored the value via vs.Set
		// before calling the interceptor, so only the notification is
		// needed here. The engine compares prevValues with the new store
		// contents to suppress reports for unchanged values.
		if s.gooseEngine != nil {
			s.gooseEngine.notify(storeKey)
		}
		if s.svEngine != nil {
			s.svEngine.notify(storeKey)
		}
		// A client write is logged like a local one (IEC 61850-7-2
		// §17.3.4: the log is triggered as reporting is).
		if s.journalEngine != nil {
			s.journalEngine.LogValueWrite(ctx, storeKey, s.engineClock().Now())
		}
		if s.reportEngine != nil {
			s.reportEngine.NotifyValueChanged(ctx, storeKey)
			return true, nil
		}

		return false, nil
	})
}

// parseCOStoreKey checks if an MMS item ID is a CO functional-constraint write.
// CO item IDs follow the pattern "LNName$CO$path...$subAttr"
// e.g. "GGIO1$CO$SPCSO1$Oper" or "GGIO1$CO$SPCSO1$Cancel".
//
// Returns (lnName, fullPath, subAttr, true) where fullPath includes the DO
// name and all sub-path segments, and subAttr is the last segment (the control
// service identifier: Oper, SBO, SBOw, or Cancel).
func parseCOStoreKey(itemID string) (lnName string, path []string, subAttr string, ok bool) {
	before, after0, ok := strings.Cut(itemID, "$CO$")
	if !ok {
		return "", nil, "", false
	}
	lnName = before
	after := after0 // everything after "$CO$"
	if after == "" {
		return "", nil, "", false
	}
	segs := strings.Split(after, "$")
	if len(segs) < 2 {
		return "", nil, "", false
	}
	// Require the last segment to be a recognised control service identifier.
	last := segs[len(segs)-1]
	switch last {
	case "Oper", "SBO", "SBOw", "Cancel":
		// OK
	default:
		// Sub-BDA write (e.g. Oper$ctlVal) — dispatch via parent Oper level.
		return "", nil, "", false
	}
	return lnName, segs, last, true
}

// parseRCBStoreKey checks if an MMS item ID is an RCB subfield write.
//
// This is a heuristic string parser that relies on the $RP$ / $BR$
// convention used by [servermodel.RegisterModel]. It works for all
// standard IEC 61850 RCB naming but would need updating if a
// non-standard naming scheme were used. A structural approach using
// a set of registered RCB names would be more robust but is not
// necessary while the naming convention is controlled internally.
func parseRCBStoreKey(itemID string) (rcbItemID, subfield string, ok bool) {
	i := strings.Index(itemID, "$RP$")
	if i < 0 {
		i = strings.Index(itemID, "$BR$")
	}
	if i < 0 {
		return "", "", false
	}

	afterPrefix := itemID[i+4:]
	j := strings.Index(afterPrefix, "$")
	if j < 0 {
		return "", "", false
	}

	rcbItemID = itemID[:i+4+j]
	subfield = afterPrefix[j+1:]
	return rcbItemID, subfield, true
}

// parseSGCBStoreKey checks if an MMS item ID is an SGCB subfield
// write. SGCB item IDs follow the pattern "LNName$SP$SGCB$subfield".
func parseSGCBStoreKey(itemID string) (subfield string, ok bool) {
	const sgcbMarker = "$SP$SGCB$"
	_, after, ok := strings.Cut(itemID, sgcbMarker)
	if !ok {
		return "", false
	}
	return after, true
}

// Close performs an orderly shutdown of the server's runtime engines.
// It stops pending CommandTermination sends, the report engine
// (integrity timers, delivery goroutines), the GOOSE engine (publishers)
// and the journal and setting group engines; [Server.JournalEngine] and
// [Server.SettingGroupEngine] return nil afterwards. Close is idempotent,
// safe to call multiple times and safe concurrently with requests of open
// associations and with [Server.SetValue].
//
// Close cancels the background tasks of controls (OnExecute, a
// time-activated operate and its checks, the travel of a normal-security
// operate) and waits for them for at most 5 seconds. A task that ignores
// its context past that is abandoned: Close goes on, the task stays
// counted, the control's result is discarded and its CommandTermination is
// not sent. Close may be called from OnExecute and the other background
// callbacks: it does not wait for the task it is called on.
//
// Close then waits, within the same 5 seconds, for the observer calls
// queued before it (OnConnect, OnDisconnect, SecurityEvents) and for the
// log records queued before it to be delivered (since v1.32.0); a lane
// whose observer does not return is counted in
// [ServerStats].ObservationsAbandoned.
//
// Note: Close does not close the underlying MMS server or any active
// connections. Use context cancellation to stop [Server.Serve] or
// [Server.ListenAndServe].
func (s *Server) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), closeTaskBudget)
	defer cancel()
	_ = s.close(ctx)
}

// close is Close with the waits bounded by ctx; it returns ctx's error
// when it stopped waiting. Each wait that stops waiting for application
// code counts it in ServerStats and logs it once at Warn.
func (s *Server) close(ctx context.Context) error {
	n, err := s.bg.stopCounting(ctx)
	if n > 0 {
		s.logger.Warn("iec61850: close stopped waiting for background control tasks", "abandoned", n, "error", err)
	}
	s.stopControls()
	if s.reportEngine != nil {
		// It counts and logs the goroutines it stops waiting for.
		if rerr := s.reportEngine.stop(ctx); rerr != nil && err == nil {
			err = rerr
		}
	}
	// The publishers are closed within ctx: a Transport or SV Source
	// that does not return is abandoned, counted and logged by the engine
	// (before v1.32.0 Close waited for it without a bound; before v1.36.0
	// it was logged only).
	for _, e := range s.publishingEngines() {
		if perr := e.stop(ctx); perr != nil && err == nil {
			err = perr
		}
	}
	if s.journalEngine != nil {
		s.journalEngine.stop()
	}
	if s.sgEngine != nil {
		if n := s.sgEngine.stop(); n > 0 {
			s.logger.Warn("iec61850: close did not wait for running setting group callbacks", "abandoned", n)
		}
	}
	// A call of ServerOptions.Clock in progress is waited for within ctx
	// (since v1.36.0).
	if c, ok := s.sampled.loaded(); ok {
		if cerr := c.s.Wait(ctx); cerr != nil {
			s.logger.Warn("iec61850: close stopped waiting for the Clock", "error", cerr)
			if err == nil {
				err = cerr
			}
		}
	}
	// The accessors report the journal and setting group engines as gone.
	// The fields stay: requests of open associations still read them, and
	// clearing them raced with those reads.
	s.enginesClosed.Store(true)
	// The observers' lanes are delivered within ctx; Shutdown closes the
	// lanes of the associations that have ended (since v1.32.0).
	if oerr := s.closeObservers(ctx, s.stopping.Load()); oerr != nil {
		s.logger.Warn("iec61850: close stopped waiting for the observers", "error", oerr)
		if err == nil {
			err = oerr
		}
	}
	s.logger.Info("iec61850: server closed")
	// The log records queued so far are delivered within ctx; a handler
	// that does not return holds only this wait (since v1.32.0).
	_ = s.FlushLogs(ctx)
	return err
}

// publishingEngine is an engine whose publishers Close stops.
type publishingEngine struct {
	name string
	stop func(context.Context) error
}

// publishingEngines returns the GOOSE and SV engines that are enabled.
func (s *Server) publishingEngines() []publishingEngine {
	var out []publishingEngine
	if s.gooseEngine != nil {
		out = append(out, publishingEngine{"GOOSE", s.gooseEngine.stop})
	}
	if s.svEngine != nil {
		out = append(out, publishingEngine{"SV", s.svEngine.stop})
	}
	return out
}

// Shutdown stops the server gracefully: it closes the listeners of
// [Server.ListenAndServe], lets in-flight requests finish, concludes every
// association (see [mms.Server.Shutdown]), waits for the connection
// goroutines of ListenAndServe and then stops the report and GOOSE engines
// like [Server.Close]. When ctx ends first, the remaining connections are
// aborted and ctx's error is returned.
// ListenAndServe then returns [mms.ErrServerClosed].
//
// Shutdown waits at most until ctx ends and at most 5 s in all (since
// v1.32.0), also for a ctx without a deadline such as
// context.Background(): when the 5 s end first, it stops waiting as when
// ctx ends, and returns [context.DeadlineExceeded].
//
// When Shutdown returns nil, every connection goroutine that
// ListenAndServe started has returned: its [Server.Serve] has released
// what the association held, and its observer calls (OnDisconnect
// included) have been made. When ctx ends while such a goroutine still
// runs (held by application code that ignores its context, such as a
// variable's Read), or an observer has not returned,
// Shutdown stops waiting, stops the engines and returns ctx's error: the
// goroutine is counted in [ServerStats].ConnectionsAbandoned and
// ListenAndServe stops waiting for it too; the observer's lane is
// counted in [ServerStats].ObservationsAbandoned and what it still holds
// is dropped (since v1.32.0); a later Shutdown waits again. Connections the caller
// serves with [Server.Serve] on goroutines of its own are the caller's to
// wait for; their observer lanes are flushed within ctx and stay open
// for their OnDisconnect.
//
// The listeners are closed on goroutines of their own and waited for
// within the same bound (since v1.33.0): an iso.Listener's Close waits
// for its log handler and security events up to its handshake timeout
// (go-mms v1.23.0). When ctx ends first, Shutdown counts the Close in
// [ServerStats].ListenerClosesAbandoned (and, until it returns,
// ListenerClosesAbandonedRunning), returns ctx's error, and
// ListenAndServe stops waiting for that Close too.
//
// Shutdown may be called from OnConnect, OnDisconnect or SecurityEvents:
// it does not wait for the lane it is called on. It may be called from
// OnExecute and the other background callbacks of controls: it does not
// wait for the task it is called on. It waits for the other background
// tasks within ctx, as for Close; a task still running when ctx ends is
// abandoned and counted, and Shutdown returns ctx's error.
func (s *Server) Shutdown(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, shutdownBudget)
	defer cancel()
	s.stopping.Store(true)
	s.lnMu.Lock()
	if !s.shutdown {
		s.shutdown = true
		if s.downCh != nil {
			close(s.downCh)
		}
	}
	lns := make([]mms.TransportListener, 0, len(s.hookListeners))
	for ln := range s.hookListeners {
		lns = append(lns, ln)
	}
	s.lnMu.Unlock()
	// The listeners are closed on goroutines of their own, outside lnMu:
	// an iso.Listener's Close waits for its log handler and security
	// events up to its handshake timeout (go-mms v1.23.0).
	closes := make([]*listenerClose, 0, len(lns))
	for _, ln := range lns {
		closes = append(closes, s.closeListener(ln))
	}
	err := s.mms.Shutdown(ctx)
	if werr := s.waitServedConns(ctx); err == nil {
		err = werr
	}
	if cerr := s.close(ctx); err == nil {
		err = cerr
	}
	for _, c := range closes {
		select {
		case <-c.done:
		case <-ctx.Done():
			c.abandon()
			s.logger.Warn("iec61850: shutdown stopped waiting for a listener to close", "error", ctx.Err())
			if err == nil {
				err = ctx.Err()
			}
			// ListenAndServe stops waiting for it too.
			ch := s.gaveUp()
			s.gaveUpOnce.Do(func() { close(ch) })
		}
	}
	return err
}

// listenerClose is the Close of one listener, run on a goroutine of its
// own: go-mms bounds an iso.Listener's Close by its handshake timeout.
type listenerClose struct {
	s    *Server
	done chan struct{} // closed when Close has returned

	mu        sync.Mutex
	returned  bool
	abandoned bool
}

// closeListener starts the Close of ln, or returns the one started.
func (s *Server) closeListener(ln mms.TransportListener) *listenerClose {
	s.lnMu.Lock()
	defer s.lnMu.Unlock()
	if c := s.lnCloses[ln]; c != nil {
		return c
	}
	c := &listenerClose{s: s, done: make(chan struct{})}
	if s.lnCloses == nil {
		s.lnCloses = make(map[mms.TransportListener]*listenerClose)
	}
	s.lnCloses[ln] = c
	go func() {
		_ = ln.Close()
		s.lnMu.Lock()
		delete(s.lnCloses, ln)
		s.lnMu.Unlock()
		c.mu.Lock()
		c.returned = true
		if c.abandoned {
			s.lnClosesRunning.Add(-1)
		}
		c.mu.Unlock()
		close(c.done)
	}()
	return c
}

// abandon counts the Close as abandoned, once, unless it has returned.
func (c *listenerClose) abandon() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.returned || c.abandoned {
		return
	}
	c.abandoned = true
	c.s.lnClosesAbandoned.Add(1)
	c.s.lnClosesRunning.Add(1)
}

// shutdownBudget bounds [Server.Shutdown] in all, whatever its context:
// the waits for in-flight requests, the connection goroutines of
// ListenAndServe, the background tasks and the observers.
const shutdownBudget = 5 * time.Second

// waitServedConns waits until the connection goroutines of ListenAndServe
// have returned, except the one it is called on, or until ctx ends, when
// it returns ctx's error.
//
// Called on a connection goroutine of the server (Shutdown from a
// handler or the Authorizer), it waits until at most one still runs: its
// own. When it cannot tell that the goroutine is one of this server's
// (another server's connection goroutines run too), the one left is
// counted in ConnectionsAbandoned and ListenAndServe stops waiting for
// it.
func (s *Server) waitServedConns(ctx context.Context) error {
	where := oncall.Self(oncall.Conn, &s.connGoroutines)
	s.lnMu.Lock()
	pending := make([]*servedConn, 0, len(s.conns))
	for sc := range s.conns {
		pending = append(pending, sc)
	}
	s.lnMu.Unlock()
	keep := 0
	if where != oncall.Elsewhere {
		keep = 1
	}
	dones := make([]<-chan struct{}, len(pending))
	for i, sc := range pending {
		dones[i] = sc.done
	}
	open, err := oncall.WaitAllBut(ctx, dones, keep)
	if err == nil && (len(open) == 0 || where == oncall.Own) {
		return nil
	}
	// The goroutines still running are held by application code (a
	// handler, the Authorizer) that ignores its context, or may be
	// another server's caller: they are counted, and ListenAndServe stops
	// waiting for them.
	for _, i := range open {
		s.abandonConn(pending[i])
	}
	ch := s.gaveUp()
	s.gaveUpOnce.Do(func() { close(ch) })
	return err
}

// MMS returns the underlying MMS server for advanced configuration
// (e.g., registering Identify/Status handlers or a FileProvider).
func (s *Server) MMS() *mms.Server {
	return s.mms
}

// Serve handles a single MMS transport connection. This blocks until
// the connection is closed or the context is cancelled.
//
// If [ServerOptions.OnConnect] or [ServerOptions.OnDisconnect] are
// configured, OnConnect is queued when Serve starts (before the MMS
// association handshake completes), and OnDisconnect when the
// connection is fully closed; both are called on the association's
// observer lane (see [ServerOptions].SecurityEvents), and Serve waits
// for neither (since v1.32.0). This means OnConnect fires even if the
// association subsequently fails during authentication or handshake.
//
// When application code called on this goroutine (a handler, the
// Authorizer) ends it with runtime.Goexit, Serve does not return, but
// the connection is closed and the association's selections, report
// control blocks and OnDisconnect are handled as after a return (since
// v1.25.0).
func (s *Server) Serve(ctx context.Context, conn mms.Transport) (err error) {
	ev := ConnectionEvent{}
	if ra, ok := conn.(mms.RemoteAddrTransport); ok {
		if a := ra.RemoteAddr(); a != nil {
			ev.RemoteAddr = a.String()
		}
	}
	// The end of the association is handled by a deferred function, so
	// that it runs also when application code called on this goroutine
	// (a hook, a handler, the Authorizer) calls runtime.Goexit: go-mms
	// then ends the association and closes the transport, and the
	// selections, report control blocks and OnDisconnect are released
	// here as after a return.
	var lane *observerLane
	if s.observed() {
		lane = s.newObserverLane()
		ctx = context.WithValue(ctx, observerLaneKey{}, lane)
	}
	served := false
	returned := false
	defer func() {
		if !returned {
			s.logger.Error("iec61850: connection goroutine ended by runtime.Goexit", "remote", ev.RemoteAddr)
			// Before mms.Serve (OnConnect), nothing has closed it.
			_ = conn.Close()
		}
		if served {
			// IEC 61850-7-2 Table 47: the association is gone, so are its
			// selections (other paths release them on the next control
			// service).
			s.releaseLostSelections()
			// The association has ended: release the report control blocks
			// it owned (IEC 61850-7-2 §17.2.2.5 Figure 24, §17.2.4.4).
			if s.reportEngine != nil {
				s.reportEngine.reapClosedConns()
			}
			if s.onDisconnect != nil {
				lane.put(observation{kind: observeDisconnect, conn: ev})
			}
		}
		if lane != nil {
			lane.end()
		}
	}()
	if s.onConnect != nil {
		lane.put(observation{kind: observeConnect, conn: ev})
	}
	// The gate orders reports after the response to the request that
	// triggered them (see respGate).
	gate := newRespGate()
	ctx = context.WithValue(ctx, respGateKey{}, gate)
	served = true
	err = s.mms.Serve(ctx, &gatedTransport{Transport: conn, gate: gate})
	returned = true
	return err
}

// ListenAndServe accepts connections on the given listener and serves
// each in a new goroutine. This blocks until the context is cancelled
// or the listener is closed.
//
// Each accepted connection is handled by [Server.Serve] in its own
// goroutine, which ensures that connection lifecycle hooks are invoked.
// At most [ServerOptions.MaxConnections] are served at once; a connection
// beyond that is closed at once. A temporary accept error is retried
// after a pause that starts at 5 ms and doubles up to 1 s.
//
// ListenAndServe returns after the connection goroutines it started have
// returned (their OnDisconnect queued, see [ServerOptions].OnDisconnect):
// after ctx ends, which ends their associations; after [Server.Shutdown],
// which concludes them; and after an accept error that is not temporary,
// when it first ends the connections it serves. A goroutine held by
// application code that ignores its context does not hold it beyond a
// bound (since v1.32.0): after Shutdown it returns once Shutdown has
// stopped waiting; otherwise it waits at most 5 s. The goroutine is
// counted in [ServerStats].ConnectionsAbandoned and returns on its own.
func (s *Server) ListenAndServe(ctx context.Context, ln mms.TransportListener) error {
	return s.listenAndServeWithHooks(ctx, ln)
}

// Accept backoff of ListenAndServe after a temporary accept error, as
// net/http and go-mms transport/iso do.
const (
	acceptBackoffMin = 5 * time.Millisecond
	acceptBackoffMax = time.Second
)

// listenAndServeWithHooks implements the accept loop: every connection
// goes through [Server.Serve], so connection hooks are invoked and
// reports are ordered after responses.
func (s *Server) listenAndServeWithHooks(ctx context.Context, ln mms.TransportListener) error {
	s.lnMu.Lock()
	if s.shutdown {
		s.lnMu.Unlock()
		_ = ln.Close()
		return mms.ErrServerClosed
	}
	if s.hookListeners == nil {
		s.hookListeners = make(map[mms.TransportListener]struct{})
	}
	s.hookListeners[ln] = struct{}{}
	if s.downCh == nil {
		s.downCh = make(chan struct{})
	}
	down := s.downCh
	s.lnMu.Unlock()

	// The connections of this call: served with connCtx, cancelled when
	// the listener fails, and waited for before returning.
	connCtx, cancelConns := context.WithCancel(ctx)
	var served sync.WaitGroup
	mine := make(map[*servedConn]struct{})
	defer func() {
		s.lnMu.Lock()
		delete(s.hookListeners, ln)
		down := s.shutdown
		s.lnMu.Unlock()
		// The listener's Close is waited for within the bound of the
		// connections (see closeListener).
		s.waitConnsOf(mine, &served, down, s.closeListener(ln))
		cancelConns()
	}()

	var backoff time.Duration
	for {
		transport, err := ln.Accept(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.lnMu.Lock()
			isDown := s.shutdown
			s.lnMu.Unlock()
			if isDown {
				return mms.ErrServerClosed
			}
			if isTemporaryAcceptError(err) {
				backoff = min(max(2*backoff, acceptBackoffMin), acceptBackoffMax)
				s.logger.Warn("iec61850: temporary accept error, retrying", "error", err, "backoff", backoff)
				t := time.NewTimer(backoff)
				select {
				case <-t.C:
				case <-ctx.Done():
				case <-down:
				}
				t.Stop()
				continue
			}
			s.logger.Error("iec61850: accept error", "error", err)
			// The listener has failed: end the connections it served.
			cancelConns()
			return err
		}
		backoff = 0
		// The goroutine is registered before it starts, and none starts
		// once Shutdown has begun: Shutdown waits for all of them.
		sc := &servedConn{done: make(chan struct{})}
		s.lnMu.Lock()
		if s.shutdown {
			s.lnMu.Unlock()
			_ = transport.Close()
			return mms.ErrServerClosed
		}
		if len(s.conns) >= s.maxConns {
			s.lnMu.Unlock()
			_ = transport.Close()
			if s.connsRefused.Add(1) == 1 {
				s.logger.Warn("iec61850: connection refused: MaxConnections served", "max", s.maxConns)
			} else {
				s.logger.Debug("iec61850: connection refused: MaxConnections served", "max", s.maxConns)
			}
			continue
		}
		if s.conns == nil {
			s.conns = make(map[*servedConn]struct{})
		}
		s.conns[sc] = struct{}{}
		s.lnMu.Unlock()
		mine[sc] = struct{}{}
		for c := range mine {
			select {
			case <-c.done:
				delete(mine, c)
			default:
			}
		}
		served.Add(1)
		go oncall.Run(oncall.Conn, &s.connGoroutines, func() {
			defer served.Done()
			defer func() {
				s.lnMu.Lock()
				delete(s.conns, sc)
				s.lnMu.Unlock()
				close(sc.done)
			}()
			defer func() { _ = transport.Close() }()
			if serveErr := s.Serve(connCtx, transport); serveErr != nil {
				s.logger.Debug("iec61850: connection closed", "error", serveErr)
			}
		})
	}
}

// waitConnsOf waits for the connection goroutines of one ListenAndServe
// call (mine, counted by served): after Shutdown (down) until they have
// returned or Shutdown stopped waiting for them; otherwise (its context
// ended or its listener failed, which ended their associations) at most
// closeTaskBudget. A goroutine still running then is held by application
// code that ignores its context: it is counted in ConnectionsAbandoned
// and left to return on its own. The Close of the call's listener
// (lnClose) is waited for within the same bound; one still running then
// is counted in ListenerClosesAbandoned and left to return on its own
// (go-mms bounds it).
func (s *Server) waitConnsOf(mine map[*servedConn]struct{}, served *sync.WaitGroup, down bool, lnClose *listenerClose) {
	all := make(chan struct{})
	go func() {
		served.Wait()
		<-lnClose.done
		close(all)
	}()
	var bound <-chan time.Time
	if !down {
		t := time.NewTimer(closeTaskBudget)
		defer t.Stop()
		bound = t.C
	}
	select {
	case <-all:
		return
	case <-s.gaveUp():
	case <-bound:
	}
	for sc := range mine {
		s.abandonConn(sc)
	}
	select {
	case <-lnClose.done:
	default:
		lnClose.abandon()
		s.logger.Warn("iec61850: ListenAndServe stopped waiting for its listener to close")
	}
}

// NewServerModelFromSCL builds a server data model from an SCL
// configuration. The iedName selects the IED; apName selects the
// AccessPoint (empty uses the first AccessPoint with a Server).
//
// Each logical device is served as the MMS domain IEC 61850-8-1 names it,
// as the other IEC 61850 stacks do: LDevice@ldName when the SCL has one,
// otherwise the IED name followed by LDevice@inst ("InteropIEDInteropLD").
// Data set members, report, GOOSE and SV control block references, and
// the keys of [Server.SetValue] use that name. Before v1.7.0 the domain
// was LDevice@inst alone; [NewServerModelFromSCLWithOptions] with
// [ServerModelOptions.InstanceDomainNames] keeps that.
//
// The expansion of the type templates stops at
// [scl.DefaultMaxExpandedNodes] data objects and attributes with an error
// that wraps [ErrLimitExceeded] and [scl.ErrLimitExceeded];
// [ServerModelOptions.MaxExpandedNodes] sets another limit. Type
// references nested deeper than [scl.DefaultMaxTypeDepth] levels are
// refused with the same error.
//
// This is a convenience wrapper around [servermodel.FromSCL].
func NewServerModelFromSCL(s *scl.SCL, iedName, apName string) (*servermodel.Model, error) {
	return NewServerModelFromSCLWithOptions(s, iedName, apName, ServerModelOptions{})
}

// ServerModelOptions control [NewServerModelFromSCLWithOptions].
type ServerModelOptions struct {
	// InstanceDomainNames names each logical device (MMS domain) by its
	// LDevice@inst alone ("InteropLD"), as go-iec61850 did before v1.7.0,
	// instead of its IEC 61850-8-1 name.
	InstanceDomainNames bool

	// MaxExpandedNodes is the number of data objects and data
	// attributes (DO, SDO, DA and BDA, each counted once per place in
	// the model it is expanded to, and each report control block
	// instance) the expansion of the type templates may produce; zero or
	// less means [scl.DefaultMaxExpandedNodes].
	// Beyond it the model is not built and the error wraps
	// [ErrLimitExceeded] and [scl.ErrLimitExceeded].
	MaxExpandedNodes int
}

// NewServerModelFromSCLWithOptions is [NewServerModelFromSCL] with
// options.
func NewServerModelFromSCLWithOptions(s *scl.SCL, iedName, apName string, o ServerModelOptions) (*servermodel.Model, error) {
	m, err := servermodel.FromSCLWithOptions(s, iedName, apName, servermodel.Options{
		InstanceDomainNames: o.InstanceDomainNames,
		MaxExpandedNodes:    o.MaxExpandedNodes,
	})
	if err != nil && errors.Is(err, scl.ErrLimitExceeded) {
		return nil, modelLimitError{err}
	}
	return m, err
}

// modelLimitError is the error of a model whose expansion went beyond
// its limit: it reads as the servermodel error and matches both
// [ErrLimitExceeded] and [scl.ErrLimitExceeded].
type modelLimitError struct{ err error }

func (e modelLimitError) Error() string   { return e.err.Error() }
func (e modelLimitError) Unwrap() []error { return []error{ErrLimitExceeded, e.err} }

// isTemporaryAcceptError reports whether an Accept error is temporary, as
// mms.Server.ListenAndServe does.
func isTemporaryAcceptError(err error) bool {
	type temporary interface {
		error
		Temporary() bool
	}
	t, ok := errors.AsType[temporary](err)
	return ok && t.Temporary()
}

// maxConnsOrDefault resolves ServerOptions.MaxConnections.
func maxConnsOrDefault(n int) int {
	if n <= 0 {
		return DefaultMaxConnections
	}
	return n
}

// validateServerMMS checks opts.MMS as NewServer gives it to go-mms: with
// MMS.MaxAssociations, or MaxConnections when it is not set. An error that
// only the bound taken from MaxConnections causes names it.
func validateServerMMS(opts ServerOptions) error {
	resolved := opts.MMS
	derived := resolved.MaxAssociations == 0
	if derived {
		resolved.MaxAssociations = maxConnsOrDefault(opts.MaxConnections)
	}
	err := resolved.Validate()
	if err == nil {
		return nil
	}
	what := "ServerOptions.MMS"
	if derived {
		// A bound of 1 takes any share and is within the limit: when the
		// options pass with it, the bound from MaxConnections failed.
		probe := resolved
		probe.MaxAssociations = 1
		if probe.Validate() == nil {
			what = "ServerOptions.MMS (MaxAssociations from MaxConnections)"
		}
	}
	return optionsError{what: what, err: err}
}
