# Observability

This document describes logging and observability support in `go-iec61850`.

## Structured logging

All logging uses Go's standard `log/slog` package. No third-party logging
frameworks are required.

### Enabling logging

Pass a `*slog.Logger` via the options struct:

```go
logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
    Level: slog.LevelDebug,
}))

client, err := iec61850.Dial(ctx, addr, iec61850.DialOptions{
    Logger: logger,
})
```

For the server:

```go
srv, err := iec61850.NewServer(model, iec61850.ServerOptions{
    Logger: logger,
})
```

### Default behavior

When `Logger` is nil (the default), no log output is emitted. The library
uses an internal discard handler that is completely zero-cost — `Enabled()`
returns false for all levels, so log arguments are never evaluated.

### Log levels

| Level | Usage |
|-------|-------|
| `Debug` | Detailed protocol flow: MMS requests/responses, cache hits/misses, report decoding steps, browse tree construction, dataset reads, file operations |
| `Info` | Lifecycle events: connection established, subscription created, server started, control operations completed, setting group changes |
| `Warn` | Recoverable issues: report overflow (dropped), best-effort cleanup failures, unexpected server behavior, journal overflow |
| `Error` | Failures that affect correctness: decode errors, registration failures, control rejections, and every call of application code that did not return normally (with its stack) |

### Structured attributes

Log entries use structured key-value attributes for machine-parseable output:

```
level=DEBUG msg="iec61850: subscribe report" rptID=rpt01 queueSize=64 ...
level=WARN msg="iec61850: report dropped (queue full)" rptID=rpt01
level=DEBUG msg="iec61850: cache refreshed" devices=3
level=DEBUG msg="iec61850: operate" ref=LD1/CSWI1.Pos ctlNum=1
level=WARN msg="iec61850: operate denied: no active SBO select" ref=LD1/CSWI1.Pos
level=WARN msg="iec61850: dial failed, retrying" addr=10.0.0.1:102 attempt=1 backoff=500ms error=...
level=INFO msg="goose: subscription created" gocbRef=IED1LD0/LLN0$GO$gcb1 dst=01:0c:cd:01:00:01 appIDs=[1]
level=WARN msg="goose: timeAllowedToLive expired" gocbRef=IED1LD0/LLN0$GO$gcb1 src=00:11:22:33:44:55
level=WARN msg="sv: publisher behind schedule, samples skipped" skipped=3
level=ERROR msg="iec61850: callback did not return normally" callback=FileProvider.Open value=... stack="goroutine 42 [running]: ..."
level=WARN msg="iec61850: connection refused: MaxConnections served" max=1024
```

Messages are prefixed with the package (`iec61850:`, `goose:`, `sv:`,
`l2:`); match on the message and attributes, not on the full text, which
may gain detail in patch releases.

### Logger propagation

When `DialOptions.Logger` / `ServerOptions.Logger` is set and the nested
`MMS.Logger` is nil, the IEC logger is passed through to the underlying
`go-mms` client or server so MMS-level protocol events appear in the same
log stream. An explicit `MMS.Logger` is left unchanged.

ISO transport logging (`iso.WithLogger`) is independent: it is **not**
inherited from the IEC or MMS logger. Configure it separately when ISO-layer
logs are needed. See go-mms `OBSERVABILITY.md` for MMS vs ISO details.

### Covered subsystems

Logging is integrated across all runtime subsystems:

| Subsystem | Key log points |
|-----------|----------------|
| Client core | Connection lifecycle, request/response flow |
| Browse/cache | Tree construction, cache hits/misses, logical device/node enumeration |
| Read/write | Value reads, bulk reads, write operations |
| Reports | Subscription setup, report decoding, RCB operations, queue overflow |
| Control | Select, operate, cancel operations and outcomes |
| Setting groups | Group selection, edit sessions, confirmation |
| Datasets | Dataset listing, dataset reads |
| Files | File listing, file reads |
| Server | Server startup, connection handling, identify/status |
| Report engine | RCB enable/disable, report generation, buffer management |
| Journal engine | Entry creation, query results, overflow |
| GOOSE | Publisher start/stop and send failures, subscriber stream state changes and validation failures, GoCB enable/disable and writes |
| SV | Publisher pacing (samples skipped when behind) and send failures, decode failures, MSVCB enable/disable and sample update failures |

## SCL diagnostics

The SCL parser and validator use a structured diagnostic system rather than
slog logging. Parse and validation issues are returned as `[]scl.Diagnostic`
values with severity, code, path, and message fields. See the
[Errors section in API.md](API.md#errors) for details on diagnostic codes.

## Metrics

GOOSE publishers and subscribers report to a `goose.Metrics`
implementation (`PublisherConfig.Metrics`, `SubscriberConfig.Metrics`,
`GOOSEOptions.Metrics` for the server engine):

| Method | Called when |
|--------|-------------|
| `FrameSent(gocbRef, retransmission)` | a frame was put on the wire |
| `SendError(gocbRef, err)` | the transport rejected a frame |
| `FrameReceived(gocbRef)` | a GOOSE frame was decoded |
| `FrameDropped(reason)` | a frame was dropped: `decode`, `simulation`, `filtered`, `streams` (a subscription at `MaxStreams` dropped a frame of a new stream) |
| `Event(gocbRef, kind, dropped)` | a subscription event was produced (dropped when the queue was full) |

Sampled Values publishers and subscribers report to an `sv.Metrics`
(`PublisherConfig.Metrics`, `SubscriberConfig.Metrics`,
`SVOptions.Metrics` for the server engine):

| Method | Called when |
|--------|-------------|
| `FrameSent(svID, asdus)` | a frame with `asdus` samples was put on the wire |
| `SendError(svID, err)` | the transport rejected a frame |
| `ASDUReceived(svID)` | an ASDU was decoded and accepted |
| `FrameDropped(reason)` | a frame was dropped: `decode`, `simulation`, `filtered`, `streams` (a subscription at `MaxStreams` dropped an ASDU of a new stream) |
| `Event(svID, kind, dropped)` | a subscription event was produced (dropped when the queue was full) |

Embed `goose.NopMetrics` (or `sv.NopMetrics`) to implement a subset; a nil `Metrics` costs
nothing.

Since v1.32.0 the GOOSE and SV publishers, subscribers and server engines
never call `Metrics`, the `Logger`'s handler or a configured clock
(`Now`, `Clock`, `ServerOptions.Clock`) on the goroutines that send,
receive or supervise frames:

- Each `Metrics` call is queued, in order, for a goroutine of the
  publisher or subscriber that makes the calls one at a time
  (`ObservationQueue`, default `DefaultObservationQueue` = 1024 calls).
  A call that finds the queue full is dropped and counted in
  `ObservationStats().Dropped`. The library's own counters
  (`Subscriber.Counters()`, `PublisherState`) count every frame whether
  or not a `Metrics` is set or its calls were dropped.
- Each log record is queued the same way (256 records); the handler
  (`Enabled`, `Handle`, `WithAttrs`, `WithGroup`) runs only on the
  delivering goroutine. A level the handler declined is not built for a
  second, then the handler is asked again.
- A clock is read on a goroutine of its own, at most one call at a time,
  when its last reading is older than 100 ms; a stamp is that reading
  advanced by the host's monotonic clock. Without a reading (the first
  state waits at most 10 ms, the server's 100 ms; every stamp asked
  before the first reading waits, all together at most that long) or with
  one older than 10 s, the stamp is the host time with
  ClockNotSynchronized. A clock that panics is called again 100 ms later.
- `FlushObservations(ctx)` waits for what was queued before it; `Close`
  waits for it within its bound and drops the rest.

The server's and client's `Logger` (and go-mms's, when it uses it) is
queued the same way: `ServerStats.LogRecordsDropped` counts the drops,
`Server.FlushLogs` (with the queues of `GOOSEOptions.Logger` and
`SVOptions.Logger`) and `Client.FlushLogs` wait for the queue, and
`Server.Close`, `Client.Close` and `Client.Abort` wait for it within their
bound. A test or CLI that reads its log output right after an operation
flushes first.

Adapters to Prometheus or OpenTelemetry are left to the
application. Publisher and subscriber state is also available as
snapshots: `goose.Publisher.State`, `goose.Subscription.Supervision`,
`sv.Publisher.State` (frames, samples, rate, late, skipped, send errors)
and `sv.Subscription.Stats` (per stream: ASDUs, lost, duplicates, out of
order, rate, status).

The MMS client and server report to an `mms.Metrics` implementation
set with `DialOptions.Metrics` / `ServerOptions.Metrics`
(or `MMS.Metrics`, which takes precedence): `ObserveRequest` once per
confirmed request with service, duration and error, `ObserveConnection`
when an association is established, rejected or ends. Embed
`mms.NopMetrics` to implement a subset. Dial retries are logged at Warn
(`iec61850: dial failed, retrying` with `addr`, `attempt`, `backoff`, `error`).

### Counters

| Snapshot | Counts |
|----------|--------|
| `Server.Stats()` | `Connections` served by `ListenAndServe` now, `ConnectionsRefused` beyond `MaxConnections`, `CallbacksRecovered` (server hooks, providers, handlers and metrics that did not return normally), `ReportBufferStageOverflows` (report entries lost because the stage of an application `ReportBuffer` was full, `ServerOptions.ReportBufferStage`; each also sets BufOvfl and is logged at debug level, `iec61850: report buffer stage full, entry lost`; since v1.29.0); since v1.36.0 the calls of application code `Close` or `Shutdown` stopped waiting for, each once, with a running count until they return: `ControlTasksAbandoned`, `SettingGroupCallbacksAbandoned`, `ReportBufferCallsAbandoned`, `PublisherCallsAbandoned` (GOOSE and SV `Transport`, `Source`, `Clock`), `ClockCallsAbandoned` (`ServerOptions.Clock`), each with `*Running`; and the `Authorizer` calls stopped waiting for at `AuthorizeTimeout` (`AuthorizerAbandoned`, `AuthorizerAbandonedRunning`), returned after it (`AuthorizerLate`) and decisions refused without a call meanwhile (`AuthorizerNotCalled`) |
| `ReportSubscription.Stats()` | `ReportsDropped` (queue full; since v1.31.0 also announced on the next report, `ReportIndication.LostBefore`; the losses of go-mms's report queue are announced as `ClientLostBefore` and counted in `Client.MMS().ReportStats()`), `PartialReportsDropped` (segmented reports given up: `MaxSegmentBytes`, `SegmentTimeout`, 65536 segments, interrupted, more than 64 partial reports, segments that do not form one report), `CallbacksRecovered` (`OnOverflow`) |
| `goose.Subscription.Counters()`, `sv.Subscription.Counters()` | `StreamsRefused` (beyond `MaxStreams`), `CallbacksRecovered` (`Handler`, `OnASDU`), `CloseAbandoned` (closes that stopped waiting for a `Handler` or `OnASDU`; SV since v1.31.0) |
| `goose.Subscription.Supervision()`, `sv.Subscription.Stats()` | `DroppedEvents` (GOOSE event queue full), `QueueDrops` (SV: `OnASDU` queue or sample channel full; a dropped SV event is reported to `Metrics.Event`); since v1.31.0 each loss is also announced on the next item delivered (`goose.Event.LostBefore`, `sv.Sample.Dropped`, `sv.Event.LostBefore`) |
| `goose.Subscriber.CallbacksRecovered()`, `sv.Subscriber.CallbacksRecovered()` | `OnDecodeError` and `Metrics` calls that did not return normally |
| `goose.Subscriber.Counters()`, `sv.Subscriber.Counters()` | the frames and events `Metrics` is told about (received, dropped per reason, events, events dropped), kept without application code (since v1.32.0); `ClockAbandoned` and `ClockAbandonedRunning`: `SubscriberConfig.Now` calls `Close` stopped waiting for (since v1.36.0) |
| `ObservationStats()` of GOOSE and SV publishers and subscribers | `Delivered`, `Dropped` (queue full, after `Close`, or still queued when `Close` stopped waiting), `Recovered`, `Exited`, `Abandoned` of the `Metrics` calls and log records (since v1.32.0) |
| `goose.Publisher.State()`, `sv.Publisher.State()` | `SendErrors` (frames the transport rejected or panicked on), `SendDropped` (GOOSE frames not sent: `SendQueue` full, or `Close`; since v1.32.0); `SendAbandoned` (GOOSE `Send` calls, SV `Run`s held by `Send` or the `Source`) and `ClockAbandoned` (`Clock` or `Now` calls) that `Close` stopped waiting for, with `SendAbandonedRunning` and `ClockAbandonedRunning` until they return (since v1.36.0) |
| `goose.Subscriber.DecodeErrorsDropped()`, `sv.Subscriber.DecodeErrorsDropped()` | `OnDecodeError` calls dropped because their queue (`DecodeErrorQueue`) was full |
| `goose.Subscriber.DecodeErrorsAbandoned()`, `sv.Subscriber.DecodeErrorsAbandoned()` | closes that stopped waiting for the `OnDecodeError` calls at their bound (since v1.31.0) |
| `rsession.Transport.Stats()` | `NotAllowed` (sender outside `AllowedSenders`), `StreamsRefused` (SPDUs that started a new stream while `Config.MaxSenders` replay windows were kept under keys still held; the refusal wraps `ErrLimitExceeded`) and `CallbacksRecovered` (`OnReject`, `Logger`, `KeyProvider`), with the other refusals; `EventsDropped` (refusals and diagnostics not passed to `OnReject` and the `Logger`: the observer's queue was full), `KeyLookupsDropped` (unknown key IDs not looked up: the resolver's queue was full), `KeyLookupsOverShare` (unknown key IDs not looked up: their source held its share of the resolver's queue, `Config.KeyLookupsPerSource`; the refusal of their SPDU, reported to `OnReject` and the `Logger` on the observer goroutine, wraps `ErrUnknownKey` and says so), `CallbacksAbandoned` (calls `Close` did not wait for). A frame is in `Received` before `Recv` can return it, an SPDU in `Sent` before a peer can receive it, a refusal before it is queued for `OnReject` |

## Application code that does not return normally

The library calls application code under a recover on its own goroutines
and those of go-mms: server hooks, providers, handlers and `Metrics`,
`OnOverflow`, the GOOSE `Handler`, `OnASDU`, `OnDecodeError`, subscriber
and publisher `Metrics`, `rsession` `OnReject` and `KeyProvider`. A call
that does not return normally is logged at error level with the value
it ended with (`value`) and its `stack` (the server and client also name
the `callback`, the GOOSE and SV metrics guards the `hook`), and counted
in the snapshots above. The request is answered with the
service's error, or the frame is dropped; the connection, the
subscription and the process go on. A `slog.Handler` given as `Logger`
is called on the library's log goroutine since v1.32.0 (before, it was
called as it is, on the goroutine that logged), so a handler that blocks
holds up only its own queue. The `value` is rendered without calling methods of
the application's types: a string, a number, a boolean or an error of
the Go runtime or of the standard `errors` and `fmt` packages as itself,
any other value by its type (`panic value of type *app.T`).

The client's report subscription logs its drops and segment anomalies,
and the client's control model its LastApplError and CommandTermination
lines, after releasing their locks; `RegisterControl` logs after
releasing the server's control lock. A GOOSE or SV subscription calls
its `Metrics` and `Logger` after releasing its lock, so a `slog.Handler`
or `Metrics` may call the subscription's getters.

A call that ends its goroutine with `runtime.Goexit` is logged and
counted the same way (since v1.25.0; `OnOverflow` and `OnDecodeError`
since v1.29.0: `iec61850: OnOverflow callback called runtime.Goexit`,
`goose: OnDecodeError callback called runtime.Goexit`,
`sv: OnDecodeError callback called runtime.Goexit`). On an association's goroutine it
ends that association (go-mms closes it); the controls it held are
released and `OnDisconnect` is called. An `OnOverflow` runs on go-mms's
report delivery goroutine (since v1.31.0 whatever the options): it loses
the report in hand and go-mms delivers the next one. An `OnDecodeError`
ends its queue's goroutine and the next call runs on a new one (before
v1.31.0, without `DecodeErrorQueue`, it ended `Run`'s goroutine). An SV
`OnASDU` ends the subscription's delivery goroutine (`sv: OnASDU
callback called runtime.Goexit`, since v1.31.0): a new one delivers the
next ASDU. On the library's own goroutines
the work is started again where it can be: the report engine's sender,
integrity and buffer stage loops, the log integrity loop, the GOOSE and SV subscriber
event goroutines, the layer-2 demultiplexer's ports are closed (their
subscribers see the transport end), and the `rsession` reader. A
control's background execution ends with a negative CommandTermination;
a GOOSE or SV publisher stops and is closed.

## Security events

`ServerOptions.SecurityEvents` (since v1.25.0) receives a typed
`SecurityEvent` for each security-relevant fact of the IEC 61850 layer:

| Kind | Stage it names | Key |
|---|---|---|
| `SecurityDecision` | `ServerOptions.Authorize` decided an operation (`Err` nil allows; `ErrDecisionEnded` for an allow that came too late). Before the operation is carried out. | `AssociationID`, `InvokeID`, `Service`, `Reference`, `FC`, `Attribute` |
| `SecurityControl` | the server decided the answer of a control service: accepted, or refused by the control model, a test, a `ControlHandler` callback or `Authorize` (`AddCause`). Before the LastApplError and the response are written; not the answer the peer received. | the same |
| `SecurityCommandTermination` | a CommandTermination was written (`WriteErr` nil) or its write failed; `Err` and `AddCause` of a negative one | the same, with the Operate's `InvokeID` |

`AssociationID` is go-mms's `ServerConn.ID`: the MMS layer's facts
(associations, authentication, the MMS Authorizer, Rejects) are go-mms's
`mms.SecurityEvent`, set with `ServerOptions.MMS.SecurityEvents`, with the
same ID. Use it to join the two, not as a metric label.

The observer is called on the observer lane of the association the
event belongs to, with that association's `OnConnect` and `OnDisconnect`,
in order and one call at a time (since v1.32.0; before, it was called
synchronously on the goroutine that decided, and the association, and a
control it had reserved, waited for it). The goroutine that decided
queues the event and goes on, so the response may be written first. Up
to 256 events of an association wait; one more is dropped, counted in
`ServerStats.ObservationsDropped`, and the next one delivered carries
the number lost in `LostBefore`. One association's events never take
the place of another's. `Server.FlushObservations` waits for the lanes;
`Shutdown` waits within its context and counts a lane it stopped waiting
for in `ObservationsAbandoned`. The observer cannot change an outcome: a
panic or `runtime.Goexit` in it is recovered and counted in
`CallbacksRecovered`, and the operation goes on as decided. Unset, nothing is built: `TestAllocs_SecurityUnset` holds the
unset decision, observation and wrapped variable read to no added allocation.

The library's own refusals of report, log and setting group control
block writes (reservation, edit group, values) are answered on the wire
with a DataAccessError; they have no event of their own
([KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md#server-limitations)).

## Tracing

The library does not currently integrate with OpenTelemetry or similar tracing
frameworks. All networked operations accept `context.Context`, which provides
a natural integration point for future tracing support.
