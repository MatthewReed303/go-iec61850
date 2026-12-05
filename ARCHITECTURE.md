# Architecture

How the packages depend on each other, which goroutines run, who owns what,
and what each platform provides. The [README](README.md#architecture) has
the protocol overview; [API.md](API.md) has the types.

## Layers

Module imports, from `go list`. An arrow means "imports".

```
iec61850 (root) ──► goose ──┐
    │ │ │                   ├──► l2 ──► golang.org/x/sys/unix
    │ │ └───────────► sv ───┘
    │ │
    │ └──► internal/mapping   (no module imports)
    │
    ├──► internal/servermodel ──► scl, scl/index, go-mms
    ├──► scl ──► scl/internal/raw/{v17,v2007b,v2007b4,v2007c5} (generated)
    ├──► go-mms, go-mms/transport/iso ──► go-cotp ──► go-tpkt
    └──► golang.org/x/sync/singleflight

goose, sv ──► internal/servermodel, scl, go-mms
scl/validate ──► scl/index ──► scl
```

- The root package does not import `l2`: its GOOSE and SV engines use a
  transport from `goose` or `sv`.
- `goose` and `sv` do not import each other. Both reuse go-mms value types.
- `scl` has no dependency on MMS.
- `scl/cmd/sclparse` and `scl/cmd/sclgen` are nested modules: `./...` of this
  module does not reach them, and the Makefile and CI handle them separately.
- `scl/internal/raw` is generated from `scl/specs` by `sclgen`
  (`make scl-generate`); `make scl-check-generate` compares it in CI.

## Client

`Client` wraps an `mms.Client` and translates IEC 61850 references to MMS
domains and item IDs. `Dial` creates the MMS client and `Client.Close` closes
it. `NewClient` wraps a caller's MMS client; the caller keeps ownership.

go-mms runs the receive loop and correlates invoke IDs, so the client adds
few goroutines of its own:

| Goroutine | Started by | Stops when |
|---|---|---|
| Report subscription watcher | `Client.SubscribeReport` (`report.go`) | the subscription's context ends |
| Association watch, one per client | the first `SubscribeReport` | the association ends (it then closes every subscription), or `Close` / `Abort` |
| Segment timer, one per partial segmented report | its first segment | its last segment, `SegmentTimeout` (the partial report is dropped), or the subscription closes |

Model browsing is optionally cached in memory (`CacheStrategy`); concurrent
fetches share one request through `singleflight`.

## Server

`Server` owns one `mms.Server`, one `servermodel.ValueStore` and the engines
enabled on it. `SetValue` is the one write path: it updates the store and
notifies the report, journal, GOOSE and SV engines.

| Goroutine | Started by | Stops when |
|---|---|---|
| Accept loop | `ListenAndServe`, in the caller's goroutine | context ends, `Shutdown` closes the listener, or an accept error that is not temporary; it returns after its connection goroutines |
| Connection, at most `MaxConnections` from the accept loop | accept loop (`Server.Serve`) | the connection closes |
| Integrity timer, one per RCB with integrity | enabling the RCB (a BRCB: its valid DatSet) | RCB disabled or engine stopped |
| BufTm timer, one per pending report | first notification of a buffer time | expiry, purge, GI, integrity or engine stop |
| Report delivery, one per enabled RCB with a client | RptEna=TRUE | RCB disabled, association lost or engine stopped |
| Report buffer stage, one per BRCB with an application `ReportBuffer` | `EnableReports` | engine stopped and the stage applied |
| GOOSE publisher, one per enabled GoCB | `GoEna` | GoCB disabled or engine stopped |
| SV publisher, one per enabled MSVCB | `SvEna` | MSVCB disabled or engine stopped |
| CommandTermination send | operate under enhanced security | sent or failed; not joined by `Close` |

Report sends wait 100 ms so that the confirmed response to the write that
caused the report goes first (`report_engine.go` explains why: a client such
as libiec61850 can otherwise discard it). `commandTerminationDelay` does the
same for CommandTermination.

Lifecycle:

- `Close` cancels the background tasks of controls (`OnExecute`, a
  time-activated operate and its checks, the travel of a normal-security
  operate) and waits for them for at most 5 s, not for the task it is
  called on; a task still running then is abandoned and counted. It stops
  the report, GOOSE and SV engines and the setting group engine. It does
  not wait for a `SettingGroupHandler` callback that runs (callbacks run
  without the SGCB's lock, under its mutation reservation); such a
  callback is counted as abandoned and its write changes nothing. It
  waits for the report engine's goroutines within the same 5 s: one held
  by an application `ReportBuffer` or log handler that does not return
  ends once that call returns. The report engine runs no application
  code under its locks (a `ReportBuffer` is staged, log records are
  written after the locks, the `Clock` is read before them), so such a
  call holds up only its own RCB or request. It does not close listeners
  or connections.
- `Shutdown(ctx)` closes the listeners, lets in-flight requests finish,
  concludes every association, waits for the connection goroutines of
  `ListenAndServe` and their observer lanes (`OnDisconnect` included;
  a lane still running when `ctx` ends is counted in
  `ObservationsAbandoned`) and then closes as
  `Close` does, waiting for the background tasks of controls within `ctx`
  instead of 5 s. All its waits together are bounded by `ctx` and by 5 s
  (since v1.32.0; also with `context.Background()`). If `ctx` or the 5 s
  end first the remaining connections are aborted, the background tasks
  still running are abandoned and counted, and `Shutdown` returns the
  context's error, `context.DeadlineExceeded` for the 5 s. `ListenAndServe` then returns
  `mms.ErrServerClosed`.
- `ListenAndServe` returns after the connection goroutines it started have
  returned. When its context ends or an accept error is not temporary, it
  first ends the associations it serves; a temporary accept error is
  retried after a pause of 5 ms doubling up to 1 s.
- The GOOSE and SV publishers and engines and the setting group engine
  call the `Transport` with none of their locks held, and the `Metrics`,
  the `Logger` and the clocks off their goroutines (since v1.32.0). A
  GOOSE publisher builds a frame under its lock and queues it for its
  send goroutine, which calls the `Transport` in the frames' order; the
  GOOSE engine publishes a GoCB's states in order under a lock of that
  GoCB that only publishing takes and that is never held while
  application code runs. The setting group engine changes the FC=SG attributes of an
  activation or a confirmed edit, as `SetValue` does, after the SGCB's
  lock is released, while the SGCB's writes wait for it.
- Application code (hooks, providers, handlers, `Metrics`, and what a
  variable read or write reaches) runs under a recover on the connection
  goroutines: a call that does not return normally is logged with its
  stack, counted in `Stats().CallbacksRecovered` and answered with the
  service's error; the connection and the process go on.

The model is immutable after construction. `NewServerModelFromSCL` (and
the `goose` and `sv` `ControlBlocksFromSCL`) build it from one set of
lookups of the document (type templates by ID, IEDs, GSE and SMV
addresses), shared by all its access points. The type expansion is
bounded by node count (`MaxExpandedNodes`, report control block
instances included) and by type reference depth (`scl.DefaultMaxTypeDepth`,
64); beyond either the model is refused with an error that matches
`ErrLimitExceeded` and `scl.ErrLimitExceeded`.

## GOOSE and Sampled Values

Publishers and subscribers are driven by `Run(ctx)` in the caller's goroutine
(on the server, in the goroutines above).

| Goroutine | Started by | Stops when |
|---|---|---|
| Subscription handler (`goose`) | a subscription with a `Handler` | the subscription ends |
| Supervision (`sv`) | `sv.Subscriber.Run` | `Run` returns |
| Demultiplexer (`l2`) | `l2.NewDemux` | `Demux.Close`; the Demux owns its transport and closes it |

`l2.Demux` lets GOOSE and SV share one interface by EtherType. Its
per-port queues are bounded by frame count (`DefaultDemuxQueue`, 4096),
not by octets.

## Application callbacks

Every callback of the library, the goroutine it runs on, what it may call,
and what `Close` and `Shutdown` do about it (otfabric/engineering
`standards/concurrency.md`, requirement 9). Every one runs under a
recover: a call that does not return normally is logged and counted
(OBSERVABILITY.md). The tests are in TESTING.md, "Callback isolation".

| Callback | Goroutine | May call | When it does not return |
|---|---|---|---|
| `SubscribeReportOptions.OnOverflow`; the consumer wait of `OverflowBlock` | go-mms's report delivery goroutine, behind its bounded queue (`DialOptions.MMS.ReportQueue`) | the subscription (also `Close`) and the client | the reports behind it; once go-mms's queue is full it loses reports, announced on the next report of every subscription (`ClientLostBefore`). Requests complete. `Client.Close` is bounded by its context |
| Client `Logger` | the client's log goroutine, through a queue of 256 records (since v1.32.0; before, the goroutine that logged, go-mms's reader included) | anything; no lock of go-iec61850 is held | records beyond the queue are dropped; `Client.FlushLogs` waits for the queue within its context |
| Client `Metrics` | go-mms's observation goroutine | anything | see go-mms |
| `ControlHandler` `OnSelect`, `OnOperate`, `OnCancel`, checks of a direct operate | the request's goroutine | the server's methods; `Close` (does not wait for it); `Shutdown` (with the callback's context it does not wait for its own request, which gets no response) | holds its association only; `Shutdown` with another context waits for it within that context |
| `ControlHandler` `OnExecute`, time-activated operate and its checks | a background task of the server | the server's methods, `Close` and `Shutdown` (they do not wait for the task they are called on) | `Close` waits 5 s, `Shutdown` its context and at most 5 s; the task is then abandoned, counted, its result discarded |
| `SettingGroupHandler` | the request's goroutine or the caller of `ChangeActiveSettingGroup` | the engine and the server; writes of the same LD are refused while it runs | `Close` does not wait; the late write changes nothing |
| `Authorizer`, variable handlers, `FileProvider`, `JournalProvider` | the request's or connection's goroutine (go-mms); the `Authorizer` of a control service runs before the control leaves its state (since v1.32.0) | see their documentation (SECURITY.md, API.md) | holds its association only; `Shutdown` waits within its context and at most 5 s, `ListenAndServe` until then or at most 5 s after its context ended, then the goroutine is counted in `ConnectionsAbandoned` (since v1.32.0) |
| `SecurityEvents`, `OnConnect`, `OnDisconnect` | the observer lane of the association they belong to, in order, one call at a time (since v1.32.0; before, the request's or connection's goroutine) | anything; no lock of go-iec61850 is held, `Shutdown` does not wait for its own lane | holds that lane only: the association, the other associations and the accept loop go on. `SecurityEvent`s beyond 256 queued per association are dropped, counted (`ObservationsDropped`) and announced (`LostBefore`); `Close` waits 5 s, `Shutdown` its context and at most 5 s, then counts `ObservationsAbandoned` |
| `ReportBuffer`, `Metrics` | see their documentation | see their documentation | see their documentation |
| Server `Logger` (and go-mms's, when it uses it) | the server's log goroutine, through a queue of 256 records (since v1.32.0) | anything | records beyond the queue are dropped and counted (`ServerStats.LogRecordsDropped`); `Server.FlushLogs` waits within its context |
| `ServerOptions.Clock`; GOOSE and SV `Clock` and `Now` | a sampler goroutine, at most one call at a time, when the last reading is older than 100 ms (since v1.32.0) | anything | stamps use the last reading advanced by the host's monotonic clock; after 10 s, host time marked not synchronised. No request, report or frame waits for it beyond the first wait (10 ms; the server's 100 ms) |
| GOOSE `SubscriptionConfig.Handler` | one goroutine per subscription, through its bounded event queue | the subscription and subscriber, `Close` included | events beyond the queue are dropped, counted and announced (`Event.LostBefore`); `Close` waits for it at most 5 s, `CloseContext` within its context, then counts `CloseAbandoned` |
| GOOSE and SV `OnDecodeError` | one goroutine of the subscriber, through a queue of `DecodeErrorQueue` calls (default 64) | the subscriber | calls beyond the queue are dropped, counted (`DecodeErrorsDropped`). `Subscriber.Close` queues no further call and waits for those queued at most 5 s, then counts `DecodeErrorsAbandoned` |
| GOOSE and SV publisher and subscriber `Metrics`, `Logger` | a goroutine of the publisher or subscriber per kind, through queues of `ObservationQueue` calls (default 1024) and 256 records (since v1.32.0; before, the sending and receiving goroutines and the timers) | anything of the publisher or subscriber | observations beyond the queue are dropped and counted (`ObservationStats`); `Close` waits within its bound, `FlushObservations` within its context |
| GOOSE publisher `Transport` | the publisher's send goroutine, through a queue of `SendQueue` frames (default 32; since v1.32.0) | the publisher | frames beyond the queue are dropped and counted (`SendDropped`); `Publish`, `Run` and the server's writes go on; `Close` does not wait |
| SV publisher `Transport`, `Source` | the publisher's goroutine (`Run`); never under the publisher's lock | the publisher (`UpdateSample`, `State`) | sending stops; `Update` from the server's MSVCB still completes; `SVEngine.Stop` and `Server.Close` wait within their bound |
| SV `OnASDU` | one goroutine per subscription, through a queue of `ASDUQueue` frames (default 256); started for a frame, ends after one idle second | the subscription and subscriber, `Close` included | frames beyond the queue are dropped, counted (`Stats.QueueDrops`) and announced (`Sample.Dropped`); `Close` waits for it at most 5 s, then counts `CloseAbandoned` |
| `rsession` `OnReject`, `KeyProvider`, `Logger` | the transport's observer and resolver goroutines | the transport, `Close` included | `Close` does not wait; counted in `Stats.CallbacksAbandoned` |
| `l2.Transport` given to `NewDemux` | the demultiplexer's receive goroutine | — | `Close` waits at most 5 s, `CloseContext` within its context, then counts `CloseAbandoned` |

## Platform backends

| Platform | `l2` transport | File |
|---|---|---|
| Linux | `AF_PACKET` | `l2/transport_linux.go` |
| macOS and the BSDs | BPF | `l2/transport_bpf.go` |
| others | `ErrUnsupportedPlatform` | `l2/transport_other.go` |
| any | in-memory `Hub`, with fault injection | `l2/hub.go` |

Privileges and what CI runs per platform:
[COMPATIBILITY.md](COMPATIBILITY.md#supported-platforms). MMS is TCP through
go-mms on every platform.
