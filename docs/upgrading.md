# Upgrading

Behaviour changes between minor releases of go-iec61850 v1, and how to
migrate. The release notes are in [RELEASE.md](../RELEASE.md).

## v1.36.0: Authorize bounded at every decision; Close counts what it stops waiting for; publishers drain on Close

**What changed.**

- Every call of `ServerOptions.Authorize` runs on a goroutine of its own
  and is waited for at most `ServerOptions.AuthorizeTimeout` (5 s by
  default, at most `MaxAuthorizeTimeout`, 1 min): at each decision point,
  the variables of a Read or Write, the control services and the other
  MMS requests. A call that has not returned then refuses its operation
  with a reason matching `ErrDecisionTimedOut`, logged at Warn and counted
  in `ServerStats.AuthorizerAbandoned` (and `AuthorizerAbandonedRunning`
  until it returns). Until it returns, the next decisions of its
  association are refused without calling it
  (`AuthorizerNotCalled`); the decision it returns late is discarded
  (`AuthorizerLate`). Before, a decision was waited for as long as it
  took, and its association's requests waited with it. `NewServer`
  refuses a negative `AuthorizeTimeout` or one above 1 min (an error
  matching `ErrInvalidArgument`); zero is the default.
- `Server.Close` and `Shutdown` count each call of application code they
  stop waiting for in `ServerStats`, once, with a running count until it
  returns, and log it once at Warn: control tasks
  (`ControlTasksAbandoned`), `SettingGroupHandler` callbacks
  (`SettingGroupCallbacksAbandoned`), a `ReportBuffer`
  (`ReportBufferCallsAbandoned`), the GOOSE and SV publishers'
  `Transport`, `Source` and `Clock` (`PublisherCallsAbandoned`), and a
  call of `ServerOptions.Clock` in progress, which they now wait for
  within their bound (`ClockCallsAbandoned`). No goroutine of the library
  is left waiting for such a call.
- `goose.Publisher.Close` and `sv.Publisher.Close` wait, at most
  `DefaultCloseTimeout` (5 s), for the frames queued before them (GOOSE),
  for `Run` (SV), for a `Clock` call in progress and for the `Metrics`
  calls and log records queued; `CloseContext` takes a context. A call
  of the `Transport`, the `Source` or the `Clock` that has not returned
  is counted in `PublisherState.SendAbandoned` or `ClockAbandoned`. The
  subscribers' `Close` waits for a call of `SubscriberConfig.Now` in
  progress within the same bound (`SubscriberCounters.ClockAbandoned`).
  Before, `Close` did not wait for the publishers' goroutines.
- The GOOSE subscriber: a frame out of order no longer refreshes the
  stream's timeAllowedToLive supervision nor sets its status to `ok`.
  A stream of which only such frames arrive times out
  (`EventTimeout`); after that, a lower stNum, or a lower sqNum of the
  same stNum, is a restart whatever its `T`.

**Who notices.** Servers whose `Authorizer` takes longer than 5 s, or
waits for something that may not come: those operations are now refused
(set `AuthorizeTimeout`, up to 1 min). Programs that call
`Publisher.Close` with frames queued or a `Transport` that blocks: `Close`
now takes up to 5 s and can return `context.DeadlineExceeded`. GOOSE
subscribers of a publisher that restarts with a
`T` that is not after its last one: its frames, out of order until now
whatever the time, are now taken as a restart once the stream has timed
out, and the stream reports `timeout` meanwhile instead of `ok`.

**Why.** A decision hook and the waits of `Close` are bounded by the
library and fail closed, and what they stop waiting for is counted where
an operator sees it. A stream whose frames are all rejected is not
alive.

**Migration.** No option restores the old behaviour: no value of
`AuthorizeTimeout` removes the bound. An `Authorizer` that needs longer
sets `AuthorizeTimeout`; one that consults a remote service bounds that
call itself, within it. Read the new `ServerStats` fields with the others.
A publisher's application that needs `Close` to return at once passes a
context that ends at once to `CloseContext` and reads `SendDropped`.

```go
srv, err := iec61850.NewServer(model, iec61850.ServerOptions{
	Authorize:        authorize,
	AuthorizeTimeout: 20 * time.Second, // at most iec61850.MaxAuthorizeTimeout
})
// ...
st := srv.Stats()
if st.AuthorizerAbandonedRunning > 0 || st.PublisherCallsAbandonedRunning > 0 {
	slog.Warn("application calls still running", "authorizer", st.AuthorizerAbandonedRunning,
		"publishers", st.PublisherCallsAbandonedRunning)
}
```

## v1.35.0: the per-source share stays below the bound; the Authorizer is bounded

**What changed** (go-mms v1.25.0).

- The per-source share stays below the association bound (`MMS.MaxAssociations`, or `MaxConnections` when it is not set) when the bound is above 1. `NewServer` refuses `MMS.MaxAssociationsPerSource` of the bound or more with an error matching `ErrInvalidArgument` and `mms.ErrInvalidArgument`. The default share is 8, or the bound less one when that is smaller: with `MaxConnections` 5 one source holds 4.
- The association bound is at most `mms.MaxAssociationsLimit` (65535): `NewServer` refuses a larger `MaxConnections` when `MMS.MaxAssociations` is not set, and a larger `MMS.MaxAssociations`.
- Connections whose transport reports no remote address now count as one source together, capped at the share (GHSA-h5f3-phw8-869q). Servers that serve `ListenAndServe` from an `iso.Listener` are not affected; a `Serve` of a transport of the application's own is.
- The decisions made in go-mms's Authorizer (every request other than a Read or Write of variables and a control, and `MMS.Authorize`) wait at most `MMS.AuthorizeTimeout` (5 s by default, 1 minute at most): one that has not returned refuses its request and is counted in `mms.Server.AuthorizerStats`.
- go-mms no longer waits in `Serve` for a transport `Send` that ignores cancellation, and a client whose association ends on its own does not wait for a transport `Close` that blocks.

**Who notices.** Servers that set the share to the bound or more, or `MaxConnections` above 65535: `NewServer` fails. Servers with a bound from 2 to 8 and the default share: the default share is the bound less one. Programs that serve many associations at once over their own transports without a remote address. Authorizers that take longer than 5 s for the MMS-layer requests.

**Why.** The share must be below the bound, and the Authorizer has a library bound (go-mms v1.25.0).

**Migration.** `MMS.MaxAssociations` (or `MaxConnections`) is from 1 to `mms.MaxAssociationsLimit`; `MMS.MaxAssociationsPerSource` is from 1 to the bound less one when the bound is above 1, zero for the default. A device that serves one upstream with every association sets `MaxConnections` (or `MMS.MaxAssociations`) to 1; a transport of the application's own implements `mms.RemoteAddrTransport` so that each peer is counted apart; an Authorizer that needs longer sets `MMS.AuthorizeTimeout`, up to `mms.MaxAuthorizeTimeout`.

```go
srv, err := iec61850.NewServer(model, iec61850.ServerOptions{
	MaxConnections: 1, // a gateway's one upstream holds the one association
	MMS:            mms.ServerOptions{AuthorizeTimeout: 10 * time.Second},
})
```

## v1.34.0: requests given up end the association; negative timeouts refused

**What changed.**

- go-mms v1.24.0: a request whose context ended before the server
  answered keeps its place on the association until it is answered, as
  before, but when it is still unanswered
  `DialOptions.MMS.MMS.AbandonedRequestTimeout` after the give-up (30 s
  by default) the association ends. `Client.Done` is closed, the pending
  requests fail, `Client.Err` matches `ErrClosed` and
  `mms.ErrInvokeTimeout`, and `Client.MMS().AbandonedRequestStats()`
  counts the request. Before, such a request held its place for as long
  as the association lasted. This includes the requests go-iec61850 gives
  up itself: the remote cleanup of `ReportSubscription.Close` and
  `Client.Close` (RptEna=false, the release of a URCB) after 5 s. Against
  an IED that never answers, a `ReportSubscription.Close` now ends the
  association 35 s after it began, also the association of an
  `mms.Client` given to `NewClient`, which `Client.Close` does not end.
  `Client.Close` of a client made by `Dial` closes the connection itself,
  so nothing changes there.
- A negative timeout is refused: `NewServer` returns an error for a
  negative `ServerOptions.MMS.AssociationTimeout` or
  `MMS.WriteTimeout` (in v1.33.0 it meant the default), and `Dial` for a
  negative `DialOptions.MMS.MMS.AbandonedRequestTimeout` or a negative
  `iso.WithHandshakeTimeout` in `DialOptions.ISO`, before it dials. The
  errors match `ErrInvalidArgument` and `mms.ErrInvalidArgument`. Zero
  means the default for each.

**Who notices.** Clients whose requests time out (their context, or
`MMS.RequestTimeout`) against an IED that answers more than 30 s later or
never: their association now ends where it went on before. Programs that
set one of these timeouts negative: `NewServer` and `Dial` now fail.

**Why.** A server that never answers held the client's request window
for as long as the association lasted; with a small negotiated limit of
outstanding requests every later request waited for it.

**Migration.** `AbandonedRequestTimeout` is zero (30 s) or a positive
bound; no value disables the bound. Replace a negative timeout by zero
(the default) or a positive value.

```go
c, err := iec61850.Dial(ctx, addr, iec61850.DialOptions{
	MMS: mms.DialOptions{MMS: mms.MMSOptions{AbandonedRequestTimeout: time.Minute}},
})
```

## v1.33.0: associations per source, control results, waits for callback goroutines

**What changed.**

- go-mms v1.22.0 bounds the associations of one source: a server holds
  at most `ServerOptions.MMS.MaxAssociationsPerSource` associations of
  one source (an IPv4 address, an IPv6 /64), 8 when it is zero or less.
  Before, one source could hold every association (`MaxConnections`,
  1024 by default). The next association of that source is refused with
  AARE rejected-transient; other sources are still served. Associations
  over transports without a remote address were not counted (since
  v1.35.0 they count as one source together: GHSA-h5f3-phw8-869q).
- go-mms v1.23.0: a negative `MMS.AssociationTimeout` or
  `MMS.WriteTimeout` means the default (30 s, 10 s), no longer no bound;
  `Server.Shutdown` may take up to its bound (at most 5 s) when the
  application's `Metrics`, or an `MMS.Logger` or `MMS.SecurityEvents`
  it sets, is slow; an `iso.Listener`'s `Close` waits for its log
  handler and security events up to its handshake timeout, which
  `Shutdown` and `ListenAndServe` now wait for only within their bounds
  (a `Close` they stop waiting for is counted in
  `ServerStats.ListenerClosesAbandoned`).
- go-mms v1.24.0 will refuse a negative `AssociationTimeout`,
  `WriteTimeout` or handshake timeout with an error; go-iec61850 sets
  none, so this has no effect on it today.
- The client takes the LastApplError of a control write and the
  CommandTermination of `OperateWait` through go-mms report watches;
  unwatched control reports reach the report handler and update
  `ReadLastApplError`.
- A `Close`, `Flush` or `Shutdown` called from a callback of another
  instance of the same kind (for example the `Handler` of one GOOSE
  subscription closing another subscription whose `Handler` runs) does
  not wait for that instance's goroutine and counts the call as
  abandoned. `goose.Subscription.CloseContext` waits for the `Handler`
  at most `DefaultCloseTimeout` whatever its context.

**Who notices.** A server that serves more than 8 associations at a time
from one address over TCP: a gateway, a proxy or NAT in front of many
clients, or tests that connect many clients from one host.

**Why.** With the default options one source could take every
association place of the server, and other clients were refused.

**Migration.** The advice given here before v1.35.0 is withdrawn. The
per-source share can no longer be set to the association bound or more;
go-mms `Validate` (and `NewServer`) refuses it.
`MMS.MaxAssociationsPerSource` is from 1 to the association bound less
one when the bound is above 1, zero for the default. See v1.35.0.

## v1.32.0: application code off the protocol goroutines

**What changed.** The goroutines that send, receive and supervise GOOSE
and SV frames, and those that serve requests, reports, controls and
R-GOOSE/R-SV datagrams, no longer call the application's observers and
clocks (otfabric/engineering ADR-0021):

- GOOSE and SV `Metrics` calls are queued for a goroutine of the
  publisher or subscriber (`ObservationQueue`, default 1024 calls); a
  full queue drops and counts (`ObservationStats().Dropped`).
  `Subscriber.Counters()` and `PublisherState` count every frame without
  application code. `FlushObservations(ctx)` waits for the queue.
- The `Logger` of GOOSE and SV publishers and subscribers, of the server
  and of the client is queued (256 records); its handler runs only on
  the log goroutine. `ServerStats.LogRecordsDropped` counts the server's
  drops; `Server.FlushLogs` and `Client.FlushLogs` wait for the queue.
- `Now`, `Clock` and `ServerOptions.Clock` are read on a sampler
  goroutine when the last reading is older than 100 ms; a stamp is that
  reading advanced by the host's monotonic clock, or the host time with
  ClockNotSynchronized when there is no reading (the first stamp waits at
  most 10 ms, the server's 100 ms) or the last is older than 10 s.
  Pacing, timeouts and rates use the host's monotonic clock only.
- The GOOSE publisher queues its frames (`SendQueue`, default 32) for a
  send goroutine: `Publish` no longer returns `Transport.Send`'s error
  (see `PublisherState.SendErrors`), a full queue drops and counts
  (`SendDropped`), and `SetEnabled(false)` waits for the frames queued
  before it. The server's `SetValue`, writes, controls and setting group
  activations no longer wait for a GoCB's or MSVCB's transport or hooks.
- `GOOSEEngine.Stop`, `SVEngine.Stop` and `Server.Close` wait for the
  engines' goroutines at most 5 seconds.
- The server's `SecurityEvents`, `OnConnect` and `OnDisconnect` are
  queued on an observer lane of the association and called there, in
  order, one at a time; the association, the other associations and the
  accept loop do not wait for them. Up to 256 `SecurityEvent`s per
  association wait; one more is dropped, counted
  (`ServerStats.ObservationsDropped`) and announced by the next
  (`SecurityEvent.LostBefore`). `Serve` and `ListenAndServe` no longer
  wait for `OnDisconnect`, and the connection's `MaxConnections` place
  is free once it has ended. `Server.FlushObservations(ctx)` waits for
  the lanes; `Close` and `Shutdown` wait within their bounds and count
  `ObservationsAbandoned`. A `runtime.Goexit` in `OnConnect` no longer
  closes the transport.
- `ServerOptions.SynchronousReportBuffer` is ignored and deprecated;
  `rsession.Config.Now` is deprecated and not called.

The v1.31.0 section below says application code no longer ran on a
goroutine that other work waits for. That was not true in v1.31.0 for the
items above; it is since v1.32.0, except for the callbacks that run on
the goroutine of their own request (ARCHITECTURE.md, "Application
callbacks").

**Who notices.**

- Code that treats a GOOSE `Publish` error as a transport failure: read
  `State().SendErrors` and `SendDropped` instead.
- Tests and CLIs that read `Metrics` counts or log output right after an
  operation: call `FlushObservations` or `FlushLogs` first, or read
  `Counters()`.
- Tests that drive pacing, supervision or replay windows with a fake
  `Now`: use `testing/synctest`.
- Code that expects a GOOSE or SV frame on the wire when `Publish` or
  `SetValue` returns.
- An application that set `SynchronousReportBuffer`.
- Code that reads what `SecurityEvents`, `OnConnect` or `OnDisconnect`
  recorded right after a request or after `Serve` returns: call
  `Server.FlushObservations` first. Code that expects `OnConnect` to run
  before the association's handshake completes.

**Why.** Each of these calls let application code that the peer's
traffic paces, or that the application cannot bound, hold work that does
not belong to it: the reception of other subscriptions, the writes and
controls of other associations, `Server.Close`.

**To restore the previous behaviour.** There is no option: a selectable
synchronous call would keep the defect selectable.

## v1.31.0: callbacks off the shared goroutines, bounded Close, announced losses

**What changed.** Application code no longer runs on a goroutine that
other work waits for, and no loss of a bounded queue is silent
(otfabric/engineering ADR-0021):

- go-mms v1.18.0 delivers InformationReports on its report delivery
  goroutine, through its report queue (`DialOptions.MMS.ReportQueue`,
  1024 reports by default), whatever the options. `OnOverflow` and the
  wait of `OverflowBlock` no longer hold the responses to the client's
  requests; a `ReportSubscription.Close` called from `OnOverflow`
  completes its remote cleanup.
- `ReportIndication.LostBefore` says how many reports the subscription's
  channel lost right before this one, and `ClientLostBefore` how many
  go-mms's report queue lost since the previous one (every subscription
  of the client is told: go-mms does not know their control block). With
  `OverflowBlock` the channel loses nothing, but while it waits go-mms's
  queue fills and then loses reports.
- GOOSE and SV `OnDecodeError` always go through a queue
  (`DecodeErrorQueue`, default 64 calls); zero no longer means "on the
  receiving goroutine". `Subscriber.Close` stops the calls and waits for
  those queued (at most 5 seconds), so no call runs after it returns
  unless the wait was abandoned (`DecodeErrorsAbandoned`). An application
  that needs every diagnostic written before it goes on (a CLI printing
  warnings) closes the subscriber first.
- The SV `OnASDU` runs on a goroutine of the subscription behind a queue
  of `ASDUQueue` frames (default 256). A full queue drops, counts in
  `Stats.QueueDrops` and announces in `Sample.Dropped`. The `Sample` is
  valid during the call, as before, but the call is no longer on `Run`'s
  goroutine and `Subscriber.HandleFrame` returns before it.
- A full GOOSE event queue, SV sample channel or SV event channel
  announces what it dropped (`goose.Event.LostBefore`, `sv.Sample.Dropped`,
  `sv.Event.LostBefore`). With `OnlyStateChanges`, the first GOOSE message
  after a loss is delivered even when it is a retransmission.
- `Close` of GOOSE and SV subscriptions and subscribers, and
  `l2.Demux.Close`, wait at most `DefaultCloseTimeout` (5 seconds) for a
  callback or a transport that does not return, count `CloseAbandoned`
  and return `context.DeadlineExceeded`. Before, they waited without a
  bound (SV `Close` did not wait for `OnASDU`, which ran on `Run`'s
  goroutine).

**Who notices.**

- A consumer that relied on report loss being invisible, or that counts
  `Stats().ReportsDropped` to detect it: the loss is now on the report.
- An `OverflowBlock` consumer that relied on zero loss: it held every
  request before, and now go-mms's queue loses reports after 1024 of
  them (by default) while it waits. Read the channel promptly, or size
  `DialOptions.MMS.ReportQueue.Length`.
- Code that calls `sv.Subscriber.HandleFrame` and expects `OnASDU` to
  have run when it returns (tests feeding frames directly), or that
  relies on `OnASDU` running on `Run`'s goroutine.
- Code that sets `OnDecodeError` after `NewSubscriber` or relies on it
  having run when `HandleFrame` returns.
- Code that treats an error from `Close` as fatal: a callback that does
  not return within 5 seconds now makes `Close` return
  `context.DeadlineExceeded` instead of hanging.

**Why.** A callback that blocked, or a consumer that stopped reading,
held a goroutine other work needed: the go-mms reader held every
response of the association; the receiving goroutine of a GOOSE or SV
subscriber held every subscription of that subscriber and, through a
shared `l2.Demux`, filled the queues of the others; a `Close` waited for
it for ever. The frames and reports that drive these callbacks come from
the network, so the peer sets the pace.

**To restore the previous behaviour.** No option does: each previous
default let one callback stop work that does not belong to it, which
ADR-0021 does not allow to remain selectable. To keep the order and
pace of the previous behaviour for a single consumer, do the work in the
callback and keep it short; to see every loss, act on the announcements.

**Migration.**

```go
// Reports: act on a loss instead of assuming none.
for ri := range sub.Reports() {
    if ri.LostBefore > 0 || ri.ClientLostBefore > 0 || ri.BufOvfl {
        _ = c.TriggerGI(ctx, ld, rcb) // or resynchronise from the last EntryID
    }
    apply(ri)
}

// SV: a test that fed frames with HandleFrame and then checked what
// OnASDU recorded waits for the delivery (here with a channel).
got := make(chan uint16, 16)
sub, _ := s.Subscribe(sv.SubscriptionConfig{OnASDU: func(smp *sv.Sample) {
    got <- smp.ASDU.SmpCnt // the Sample is valid during the call only: copy what you keep
}})
s.HandleFrame(raw)
smpCnt := <-got

// Close: a callback that may not return in time.
if err := gooseSub.Close(); errors.Is(err, context.DeadlineExceeded) {
    slog.Warn("a GOOSE Handler did not return", "abandoned", gooseSub.Counters().CloseAbandoned)
}
```

## v1.29.0: application report buffers are staged

**What changed.** The report engine no longer calls a `ReportBuffer`
of the application (one that `ServerOptions.NewReportBuffer` returns and
that is not a `*MemoryReportBuffer`) with its locks held:

- `Append`, `Remove` and `Purge` are queued per BRCB and applied, in the
  order they were made, by a goroutine of the engine. `Append` no longer
  runs on the goroutine of `Server.SetValue`, of a client write or of an
  RCB write.
- The delivery goroutine reads an entry with `Get` once it has been
  applied; `Oldest`, `Newest` and `Len` are no longer called, and `After`
  only by `Server.EnableReports`.
- At most `ServerOptions.ReportBufferStage` changes (default
  `DefaultReportBufferStage`, 1000) wait per BRCB. An entry created
  beyond that is lost, sets BufOvfl and is counted in
  `ServerStats.ReportBufferStageOverflows`.
- `Server.Close` and `ReportEngine.Stop` wait for a buffer call that does
  not return at most their bound (5 seconds); the changes still waiting
  are applied when the call returns.

The report engine also writes its log records after it has released
its locks, and reads the `Clock` before taking them. This changes no
behaviour.

`*MemoryReportBuffer`, the default, is called as before.

**Who notices.** An application buffer that relies on being called
under the RCB's lock or on the goroutine that changed the value, or
that expects its `Append` to have returned when `SetValue` returns.

**Why.** A buffer call that did not return (a slow disk or remote store)
held the report engine's locks: it blocked `SetValue` of every key, the
value writes and controls of every association, report delivery, the end
of associations and `Server.Close`.

**To restore the previous behaviour.** From v1.29.0 to v1.31.0,
`ServerOptions.SynchronousReportBuffer` set to true brought it back, with
the issue above. Since v1.32.0 the option is ignored.
