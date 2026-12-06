# go-iec61850 Releases

## v1.36.0

**Date:** 2026-12-06
**Previous release:** v1.35.0

The `Authorizer` is bounded by the library at every decision point, and `Server.Close` and `Shutdown` count in `ServerStats` the application code they stop waiting for. GOOSE and SV publishers drain within a bound on `Close`, and a GOOSE stream of which only out-of-order frames arrive times out. A minor release under otfabric/engineering ADR-0021: three v1 behaviours change (see Breaking and [docs/upgrading.md](docs/upgrading.md#v1360-authorize-bounded-at-every-decision-close-counts-what-it-stops-waiting-for-publishers-drain-on-close)). Exported identifiers are only added (gorelease: compatible).

### Breaking

- **Every `Authorizer` decision is bounded by the library.** Before: a decision for a variable of a Read or Write, or for a control service, ran on the association's goroutine and was waited for as long as it took; the association's next requests waited with it. Now: every call of `ServerOptions.Authorize` runs on a goroutine of its own and is waited for at most `ServerOptions.AuthorizeTimeout` (5 s by default, at most `MaxAuthorizeTimeout`, 1 min). A call that has not returned then refuses its operation with a reason matching `ErrDecisionTimedOut` (in the `SecurityDecision` event, logged at Warn), and is counted in `ServerStats.AuthorizerAbandoned` and in `AuthorizerAbandonedRunning` until it returns. Until it returns, the next decisions of its association are refused without calling it (`AuthorizerNotCalled`), and the decision it returns late is discarded (`AuthorizerLate`). The other MMS requests stay decided in go-mms's Authorizer as in v1.35.0, now within both bounds, the earlier refusing; `ErrDecisionTimedOut` is `mms.ErrDecisionTimedOut`, so go-mms's refusals match it too. A panic refuses and a `runtime.Goexit` ends the association's goroutine, as before. `NewServer` refuses a negative `AuthorizeTimeout` or one above 1 min (`ErrInvalidArgument`); zero is the default. Who notices: servers whose `Authorizer` takes longer than 5 s for a Read, a Write or a control, such as one that asks a remote policy service: those operations are refused. No option restores the old behaviour: no value of `AuthorizeTimeout` removes the bound.
- **`goose.Publisher.Close` and `sv.Publisher.Close` drain within a bound.** Before: `Close` stopped the publisher and returned at once; the frames and observations queued were sent after it returned, and a `Transport.Send`, SV `Source` or `Clock` call that did not return was counted nowhere. Now: `Close` is `CloseContext` with a context of `DefaultCloseTimeout` (5 s). It waits for the frames queued before it (GOOSE), for `Run` (SV), for a `Clock` call in progress and for the `Metrics` calls and log records queued, within its context and at most 5 s, and returns `context.DeadlineExceeded` when it stops waiting. The frames still queued are then dropped (`SendDropped`), and a call that has not returned is counted in `PublisherState.SendAbandoned` or `ClockAbandoned` (and `*Running` until it returns). Called from the publisher's own `Transport`, it does not wait for that call. Who notices: programs that close a publisher with frames queued on a slow `Transport`, or whose `Transport`, `Source` or `Clock` blocks: `Close` takes up to 5 s and returns an error. No option restores the old behaviour; a `CloseContext` with a context that has ended returns at once and drops what is queued.
- **A GOOSE frame out of order no longer keeps its stream alive.** Before: a frame rejected as out of order (`EventOutOfOrder`) refreshed the stream's timeAllowedToLive supervision and set its status to `ok`, so a stream of which only such frames arrived, such as a publisher that restarted with a `T` that is not after its last one, stayed `ok` and its states were never delivered until stNum passed the last accepted one. Now: such a frame changes neither the supervision nor the status. The stream times out (`EventTimeout`, `StatusTimeout`) once the timeAllowedToLive of the last accepted frame has passed, and then a lower stNum, or a lower sqNum of the same stNum, is a restart (`EventRestart`) whatever its `T`. While that timeAllowedToLive runs, a lower stNum is a restart only with a later `T`, as in v1.34.1. Who notices: GOOSE subscribers of a publisher that restarts with a `T` that does not advance, which now see `timeout` and then `EventRestart` and its states, instead of `ok` and out-of-order frames; applications that count `EventOutOfOrder` frames as signs of life. A publisher's `T` must not go back across a restart (IEC 61850-7-2 18.2.3.5). No option restores the old behaviour.

**Migration.** An `Authorizer` that needs longer sets `AuthorizeTimeout`, up to 1 min, and bounds its own remote calls within it. Read the new `ServerStats` and `PublisherState` fields with the others. See [docs/upgrading.md](docs/upgrading.md#v1360-authorize-bounded-at-every-decision-close-counts-what-it-stops-waiting-for-publishers-drain-on-close).

### Fixed

- **`Server.Close` and `Shutdown` counted nowhere the application code they stopped waiting for.** A control task that ignored its context, a `SettingGroupHandler` callback, a `ReportBuffer`, a GOOSE or SV `Transport`, `Source` or `Clock` that had not returned when the bound of `Close` (5 s) or the context of `Shutdown` ended was abandoned and, at most, logged; the report and publishing engines left a goroutine of the library waiting for it. Each is now counted once in `ServerStats` (`ControlTasksAbandoned`, `SettingGroupCallbacksAbandoned`, `ReportBufferCallsAbandoned`, `PublisherCallsAbandoned`) and in the matching `*Running` field until it returns, and logged once at Warn; no goroutine of the library waits for it. A call of `ServerOptions.Clock` in progress is waited for within the same bound and counted in `ClockCallsAbandoned` when it has not returned.
- **The subscribers' `Close` did not wait for a call of `SubscriberConfig.Now`.** `goose.Subscriber.Close` and `sv.Subscriber.Close` now wait for it within their bound and count it in `SubscriberCounters.ClockAbandoned` (and `ClockAbandonedRunning`) when they stop waiting.

### Added

- `ServerOptions.AuthorizeTimeout`, `DefaultAuthorizeTimeout`, `MaxAuthorizeTimeout`, `ErrDecisionTimedOut`.
- `ServerStats`: `AuthorizerAbandoned`, `AuthorizerAbandonedRunning`, `AuthorizerLate`, `AuthorizerNotCalled`; `ControlTasksAbandoned`, `SettingGroupCallbacksAbandoned`, `ReportBufferCallsAbandoned`, `PublisherCallsAbandoned`, `ClockCallsAbandoned`, each with `*Running`.
- `goose.Publisher.CloseContext`, `sv.Publisher.CloseContext`; `PublisherState.SendAbandoned`, `SendAbandonedRunning`, `ClockAbandoned`, `ClockAbandonedRunning` (`goose`, `sv`); `SubscriberCounters.ClockAbandoned`, `ClockAbandonedRunning` (`goose`, `sv`).

### Changed

- internal/oncall recognises its trampolines by the entry address of the frame's function (`runtime.Frame.Entry`) instead of the function's name; two kinds are added for the clock readings and the SV publisher's `Run`.

### Corrections to the v1.34.1 notes

- v1.34.1 fixed [GHSA-m4g8-52pf-mmqp](https://github.com/otfabric/go-iec61850/security/advisories/GHSA-m4g8-52pf-mmqp) (published after the release); its notes did not name it. As a security fix it changed behaviour in a patch release, listed under Fixed only; this is its Breaking entry. **A lower stNum with an equal `T` is out of order.** Before (v1.34.0): a frame whose stNum went back to 0 or 1, with a `T` not older than that of the last accepted state, was a restart and was delivered as a new state. Now (v1.34.1): it is a restart only when its `T` is after that of the last accepted state, and otherwise out of order (`EventOutOfOrder`, not delivered); the `T` of a new state is at least the `T` before plus 2^-24 s. Who notices: subscribers of a publisher that restarts with an equal `T`, whose states are out of order (from v1.36.0 the stream times out first and its next frame is a restart, see Breaking), and readers of `T` who compare it with the clock to better than 2^-24 s.

### Corrections to the v1.33.0 notes

- The changes listed under Changed said before and now; who notices: (a) `goose.Subscription.CloseContext` waits for the `Handler` at most 5 s whatever its context: programs that passed a longer context to wait for a slow `Handler`; (b) a `Close`, `Flush` or `Shutdown` called from a callback of another instance of the same kind no longer waits: programs that close one subscription, lane or server from the callback of another and relied on the wait (they see `CloseAbandoned`, `ObservationsAbandoned` or `ConnectionsAbandoned` instead); (c) control results by report watches: programs whose report callback blocks while a control waits for its LastApplError or its CommandTermination, which now arrive (before, they waited behind the callback).

### Documentation

- `Authorizer`, `ServerOptions.AuthorizeTimeout`, `ServerStats`, `Server.Close`, `Server.Shutdown`, `goose.Publisher.Close`, `sv.Publisher.Close`, `EventOutOfOrder`, `EventRestart`; API.md, ERRORS.md (`ErrDecisionTimedOut`), OBSERVABILITY.md (counters), SECURITY.md (decision points, the Authorizer bound), GOOSE.md (supervision), KNOWN_LIMITATIONS.md (a publisher's `T` across a restart), TESTING.md (C1, C11; C12 no longer cites a test removed in v1.33.0), docs/upgrading.md: v1.36.0. docs/api regenerated.

### Testing

- `TestAuthorizer_BoundedAtEveryDecisionPoint` (synctest; an MMS service, a Read, an Operate): a decision that does not return refuses at 5 s; counted abandoned and running, the association's next Read refused without a call, then counted late and asked again once it returned. `TestAuthorizer_TimeoutOption`, `TestNewServer_AuthorizeTimeoutRange`, `TestAuthorizer_GoexitAndPanicOnItsGoroutine`, `TestAuthorizer_TimeoutReasons`.
- `TestServerClose_CountsAbandonedPublisherSend` (GOOSE, SV), `TestServerClose_CountsAbandonedReportBuffer`, `TestServerClose_CountsAbandonedControlTask`, `TestServerClose_CountsAbandonedSettingGroupCallback`, `TestServerClose_CountsAbandonedClockCall` (synctest): counted once with a running count until the call returns, one Warn record, no goroutine of the library waiting.
- `TestPublisherClose_CountsAbandonedCalls`, `TestPublisherClose_ObservationsBounded`, `TestSubscriberClose_CountsAbandonedNow` (`goose`, `sv`); `TestPublisherClose_SendsQueuedFrames`, `TestPublisherCloseContext_FromSend`, `TestPublisherCloseContext_Context` (`goose`); `TestPublisherCloseContext_FromOwnSend`, `TestPublisherCloseContext_FromAnotherSend` (`sv`).
- `TestSupervision_RejectedFramesLetTheStreamTimeOut` (synctest): a publisher that restarts with an equal or an earlier `T` and retransmits: its frames are out of order while timeAllowedToLive runs, the stream times out at it, and the next frame is a restart. `TestSupervision_LowerNumbersWithinTimeAllowedToLive`, `TestSupervision_SameStNumAfterTimeout`. The `TestStateOrder_*` tests of v1.34.1 pass unchanged.
- internal: `TestSamplerWait_*`, `TestLane_CloseCountsTheCallInProgress`, `TestLane_CloseFromAnotherLaneCountsTheCall`, `TestLane_AbandonedCallGoexit`, `TestGoroutineGroup_CountsOnce`, `TestBackgroundTasks_StopCountsOnce`.

---

## v1.35.0

**Date:** 2026-12-06
**Previous release:** v1.34.1

Bumps go-mms to v1.25.0, which fixes [GHSA-h5f3-phw8-869q](https://github.com/otfabric/go-mms/security/advisories/GHSA-h5f3-phw8-869q) (associations whose transport reported no remote address were not counted against any source). A minor release under otfabric/engineering ADR-0021: go-iec61850 passes `ServerOptions.MMS` through to go-mms and derives its association bound from `MaxConnections`, so go-mms's new bounds reach its users (see Breaking and [docs/upgrading.md](docs/upgrading.md#v1350-the-per-source-share-stays-below-the-bound-the-authorizer-is-bounded)). `NewServer` refuses the options go-mms refuses, checked with the association bound it gives go-mms. No exported identifier is added, removed or changed (gorelease).

### Breaking

- **The per-source share stays below the association bound.** Before: `ServerOptions.MMS.MaxAssociationsPerSource` could be set to `MaxConnections` (or `MMS.MaxAssociations`) or more, as the v1.33.0 notes recommended for gateways; the default share was 8 whatever the bound. Now: when the bound (`MMS.MaxAssociations`, or `MaxConnections` when it is not set) is above 1, `NewServer` refuses a share of the bound or more with an error matching `ErrInvalidArgument` and `mms.ErrInvalidArgument` that names `MaxAssociationsPerSource` (and "MaxAssociations from MaxConnections" when the bound is `MaxConnections`); zero or a negative share means 8, or the bound less one when that is smaller. Who notices: servers that set the share to the bound (they no longer start), and servers with a `MaxConnections` from 2 to 8 and the default share: the default share is `MaxConnections` less one, so with `MaxConnections` 5 the fifth association from one host is refused with AARE rejected-transient. Migration: a share below the bound; a device that serves one upstream with every association sets `MaxConnections` (or `MMS.MaxAssociations`) to 1.
- **Connections whose transport reports no remote address now count as one source together, capped at the share** (GHSA-h5f3-phw8-869q). Before: an association whose transport reported no remote address (no `mms.RemoteAddrTransport`, a nil `RemoteAddr`, or an empty address) was not counted against any source. Now: those connections count as one source together, capped at the share. Who notices: programs that `Serve` many associations at once over transports of their own without a remote address; `ListenAndServe` over an `iso.Listener` reports every peer's address and is not affected. Migration: implement `mms.RemoteAddrTransport` so that each peer is counted apart.
- **The association bound is at most `mms.MaxAssociationsLimit` (65535).** Before: any `MaxConnections` was taken as the bound, and `math.MaxInt` in `MMS.MaxAssociations` removed it. Now: `NewServer` refuses a `MaxConnections` above 65535 when `MMS.MaxAssociations` is not set, and an `MMS.MaxAssociations` above it. Who notices: servers that set either that high. Migration: the number of associations the device serves.
- **The Authorizer is bounded where go-mms runs it** (`MMS.AuthorizeTimeout`, 5 s by default, at most 1 minute). Before: a decision of the `Authorizer` (or `MMS.Authorize`) for a request other than a Read or Write of variables or a control service ran on the association's goroutine without a bound. Now: it runs in go-mms's Authorizer on a goroutine of its own; one that has not returned within `MMS.AuthorizeTimeout` refuses its request (`mms.ErrDecisionTimedOut`, reported as a `SecurityDecision` of go-mms), and is counted in `Server.MMS().AuthorizerStats()`; the association's next such requests are refused without asking it meanwhile. Reads, Writes and controls are decided on the association's goroutine as before. Who notices: servers whose `Authorizer` takes longer than 5 s, such as one that asks a remote policy service. Migration: decide within the bound and honour `ctx`, or set `MMS.AuthorizeTimeout`.
- **go-mms no longer waits for a transport that ignores cancellation** in `Serve` (a `Send` past `MMS.WriteTimeout` is abandoned and counted in `Server.MMS().Abandoned()`, and the association ends), and a client whose association ends on its own closes its transport without waiting for it (`Done` reports the end; a `Close` that blocks is counted in `Client.MMS().CloseStats()`). Who notices: programs with transports of their own whose `Send` or `Close` blocks.

### Changed

- **Dependency: go-mms v1.25.0** (from v1.24.0). See go-mms RELEASE.md v1.25.0 and its docs/upgrading.md (To v1.25.0). `NewServer` checks `ServerOptions.MMS` with the association bound it gives go-mms (`MMS.MaxAssociations`, or `MaxConnections`), so a share or a bound go-mms would refuse is refused by `NewServer` rather than by a server that serves nothing.

### Corrections

- Correction to earlier notes: the v1.33.0 advice under Breaking to set `ServerOptions.MMS.MaxAssociationsPerSource` to `MaxConnections` (or `MMS.MaxAssociations`) is withdrawn. The per-source share can no longer be set to the association bound or more; go-mms `Validate` (and `NewServer`) refuses it. `MMS.MaxAssociationsPerSource` is from 1 to the association bound less one when the bound is above 1, zero for the default.
- Correction to earlier notes: the v1.34.0 advice under Breaking to set `DialOptions.MMS.MMS.AbandonedRequestTimeout` to 24 h is withdrawn. `AbandonedRequestTimeout` is zero (30 s) or a positive bound; no value disables the bound.

### Documentation

- `ServerOptions.MaxConnections`, `NewServer`, `Authorizer`; API.md (ServerOptions, the Authorizer, `AbandonedRequestTimeout`), SECURITY.md (association limits), README.md (docs index), docs/upgrading.md: v1.35.0, v1.34.0, v1.33.0. docs/api regenerated.

### Testing

- `TestNewServer_AssociationBounds`: a share of `MaxConnections`, of the default bound or of `MMS.MaxAssociations`, and a `MaxConnections` above 65535, are refused, matching both errors and naming the option; a share below the bound, above go-mms's own default of 100, and any share with one connection are taken.
- `TestServer_AssociationsPerSource`: with `MaxConnections` 5 and 2 one source holds 4 and 1, and another source is served; a share of 19 of 20 is taken, its 20th association of one source is refused and another source is served; a share of 20 of 20 is refused by `NewServer`.
- The in-memory connections of `TestServer_MaxConnections`, `TestServer_MaxConnectionsBoundsAssociations` and the other tests of `ListenAndServe` (`dialScripted`) each have an address of their own, since associations without one now count as one source together.

---

## v1.34.1

**Date:** 2026-12-05
**Previous release:** v1.34.0

GOOSE state order and time stamps. The T of a GOOSE publisher's states increases strictly with stNum. The subscriber takes a lower stNum for a publisher restart only when its T is after that of the last accepted state. No exported identifier is added, removed or changed (gorelease).

### Fixed

- **The T of a new GOOSE state could be older than that of the state before.** `Publish`, `SetFlags`, `SetEnabled` and `Run`'s initial state sample the time before they take the publisher's lock (since v1.32.0), so two of them could make their states in the other order than they sampled the time. The state with the higher stNum then carried the older T, and a subscriber that received a delayed or repeated frame of the earlier state after the later one took it for a restart and delivered it as a new state. T is now decided under the lock in the order of the states: when the sampled time is not after the T before on the UtcTime grid (2^-24 s), the new T is that T plus 2^-24 s. The clock is still read without the lock.
- **The GOOSE subscriber took a lower stNum with an equal T for a restart.** A frame whose stNum went back to 0 or 1 after a stNum above 1 was a restart when its T was not older than that of the last accepted state. It is now a restart only when its T is after it (`EventRestart`, also for a lower stNum above 1 and for an equal stNum, as before), and otherwise out of order (`EventOutOfOrder`, counted in `OutOfOrder`, not delivered as a new state). A publisher that restarts stamps its first state with a later T.

### Documentation

- GOOSE.md: T increases with the states; `EventRestart` needs a later T. `Publisher.Publish`, `EventRestart`. docs/api regenerated.

### Testing

- `TestStateOrder_TimeSampledInOtherOrder`: the initial state and a `Publish` that sampled the time first: the second state has the later T, and a later copy of the first state's frame is counted out of order, not delivered.
- `TestStateOrder_LowerStNumSameT`: stNum 1, 2, then 1 again with the same T: the states 1 and 2 are delivered, the last frame is out of order.
- `TestStateOrder_RGOOSEDelayedSPDU`: over R-GOOSE, a frame of the first state that arrives after the second state is counted out of order, not delivered as a new state.
- `TestStateOrder_ConcurrentPublish`: `Publish` on 8 goroutines at once: T increases strictly with stNum on the wire.
- `TestStateTime`: the T of a new state on the UtcTime grid, across a second.
- `TestSubscriberSequenceSupervision`: stNum 1 with the T of the last state is out of order; with a later T it is a restart.
- `TestChaosLossReorderDuplicate` no longer fails intermittently ("state went backwards").

---

## v1.34.0

**Date:** 2026-12-05
**Previous release:** v1.33.0

Bumps go-mms to v1.24.0. A minor release under otfabric/engineering ADR-0021 (Decision 1): go-iec61850 passes `DialOptions.MMS`, `DialOptions.ISO` and `ServerOptions.MMS` through to go-mms, so go-mms's new default for requests a client gave up, and its refusal of negative timeouts, reach its users (see Breaking and [docs/upgrading.md](docs/upgrading.md#v1340-requests-given-up-end-the-association-negative-timeouts-refused)). `NewServer` and `Dial` refuse those options before anything is built or dialled. No exported identifier is added, removed or changed (gorelease).

### Breaking

- **A request the client gave up ends the association when it is still unanswered 30 s later** (go-mms v1.24.0 `MMSOptions.AbandonedRequestTimeout`, reached through `DialOptions.MMS.MMS`). A request whose context ended before the server answered (the caller's context, or `MMS.RequestTimeout`) keeps its place on the association until the server answers it, as before. Before, a server that never answered held that place for as long as the association lasted; with a small negotiated limit of outstanding requests every later request waited for it. Now, when it is still unanswered 30 s after the give-up, the association ends as when the connection is lost: `Client.Done` is closed, the pending requests fail, `Client.Err` matches `ErrClosed`, `mms.ErrClosed` and `mms.ErrInvokeTimeout`, the report subscriptions are closed, and `Client.MMS().AbandonedRequestStats()` counts the request. This includes the requests go-iec61850 gives up itself: the remote cleanup of `ReportSubscription.Close` and of `Client.Close` (RptEna=false, the release of a URCB), given up after 5 s. Against an IED that never answers, `ReportSubscription.Close` now ends the association 35 s after it began, also the association of an `mms.Client` given to `NewClient`, which `Client.Close` leaves up. `Client.Close` of a client made by `Dial` closes its connection after the cleanup, as before. The server side sends no confirmed requests and is not affected.
  - **Restoring the behaviour before:** set `DialOptions.MMS.MMS.AbandonedRequestTimeout` to the longest late answer you accept; 24 h comes closest. No value disables the bound.
- **A negative timeout is refused.** `NewServer` returns an error for a negative `ServerOptions.MMS.AssociationTimeout` or `MMS.WriteTimeout` (v1.33.0, with go-mms v1.23.0: the default; before: no bound). `Dial` returns an error for a negative `DialOptions.MMS.MMS.AbandonedRequestTimeout` (before: no bound) or a negative `iso.WithHandshakeTimeout` in `DialOptions.ISO` (v1.33.0: the default), before it dials or retries. The errors match `ErrInvalidArgument` and `mms.ErrInvalidArgument` and name the option. go-iec61850 sets none of these itself.
  - **Migration:** zero for the default, or a positive value.

### Changed

- **Dependency: go-mms v1.24.0** (from v1.23.0). See go-mms RELEASE.md v1.24.0 and its docs/upgrading.md (To v1.24.0); both of its Breaking changes that reach go-iec61850 are above. `NewServer` checks `ServerOptions.MMS` with `mms.ServerOptions.Validate` and `Dial` checks its options with `mms.DialOptions.Validate` and `iso.ValidateOptions`, so the refusal comes where the options are given rather than from a server that serves nothing.

### Documentation

- `Dial`, `NewServer`, `DialOptions.MMS`, `DialOptions.ISO`, `ServerOptions.MMS`, `Client.Close`, `ReportSubscription.Close`; API.md (Dial, Client lifecycle, Construction, ServerOptions), SECURITY.md (limits: the time a request the client gave up stays unanswered), TESTING.md (L7, L14), docs/upgrading.md: v1.34.0. docs/api regenerated.

### Testing

- `TestReportSubscriptionClose_SilentPeerEndsAssociation` (synctest): a `ReportSubscription.Close` whose cleanup the server never answers returns after 5 s with one request abandoned and outstanding; the association of the `mms.Client` given to `NewClient` ends exactly 30 s later, `Err` matches `ErrClosed`, `mms.ErrClosed` and `mms.ErrInvokeTimeout`, and the request is counted unanswered with the association timed out. With `AbandonedRequestTimeout` 24 h the association is still up.
- `TestNewServer_NegativeTimeoutRefused`, `TestDial_NegativeTimeoutRefused`: the refusal, matching both errors; `Dial` never calls its `Dialer`, also with a retry policy.

---

## v1.33.0

**Date:** 2026-12-05
**Previous release:** v1.32.0

Bumps go-mms to v1.23.0 (go-mms v1.20.0 fixed GHSA-933x-v2w2-8wqf) and go-cotp to v1.4.4, and adapts the client's control results to go-mms. The library's waits for its own callback goroutines no longer identify goroutines by reading their stacks. A minor release under otfabric/engineering ADR-0021 (Decision 1): go-mms v1.22.0 changes a v1 default that the server passes through, the associations one source may hold (see Breaking and [docs/upgrading.md](docs/upgrading.md#v1330-associations-per-source-control-results-waits-for-callback-goroutines)). Two fields are added to `ServerStats` (gorelease: compatible).

### Breaking

- **A server holds at most 8 associations of one source by default** (go-mms v1.22.0 `ServerOptions.MaxAssociationsPerSource`, reached through `ServerOptions.MMS`). One source is an IPv4 address or an IPv6 /64; an IPv4-mapped IPv6 address is its IPv4 address. The next association of that source is refused with AARE rejected-transient (Initiate-ErrorPDU resource capability-unavailable), and other sources are still served. Before, one source could hold every association the server holds (`MaxConnections`, 1024 by default). Associations over transports without a remote address are not counted. Servers that serve more than 8 associations at a time from one address, such as behind a gateway, or tests that connect many clients over TCP from one host, set it.
  - **Restoring the behaviour before:** set `ServerOptions.MMS.MaxAssociationsPerSource` to `MaxConnections` (or to `MMS.MaxAssociations` when that is set). No zero or negative value restores it.

### Fixed

- **`Server.Shutdown` and `ListenAndServe` stay within their bounds while a listener closes.** `Shutdown` closed the listeners of `ListenAndServe` with the server's listener lock held and waited for their `Close`, and `ListenAndServe` waited for its listener's `Close` before its bounded wait. With go-mms v1.23.0 an `iso.Listener` whose `WithLogger` handler or `WithSecurityEvents` observer is held waits for it in `Close` up to its handshake timeout (10 s by default), so `Shutdown` would have taken that long whatever its context. The listeners are now closed on goroutines of their own: `Shutdown` waits for them within its context (at most 5 s in all), then returns ctx's error and lets `ListenAndServe` stop waiting too; `ListenAndServe` waits for its listener's `Close` within the bound of its connections (5 s after its context ended). A `Close` either stopped waiting for is counted once in `ServerStats.ListenerClosesAbandoned`, and in `ListenerClosesAbandonedRunning` until it returns on its own, within go-mms's bound; it is logged. Tests: `TestShutdown_ListenerCloseHeld`, `TestListenAndServe_ListenerCloseHeld`.

### Added

- `ServerStats.ListenerClosesAbandoned` and `ListenerClosesAbandonedRunning`: the listener `Close`s that `Shutdown` or `ListenAndServe` stopped waiting for, and how many of them still run (see Fixed).

### Changed

- **Dependencies: go-mms v1.23.0** (from v1.18.0) **and go-cotp v1.4.4** (from v1.4.2). Inherited behaviour, see go-mms's notes for v1.19.0 to v1.23.0 (the per-source default is in Breaking):
  - The MMS server's records and `SecurityEvents` reach the application on a goroutine of the server.
  - An `iso.Listener` hands its log records and security events to the application on a goroutine of its own.
  - The MMS server's `Shutdown` waits for its handlers at most `ServerOptions.DrainTimeout` (5 s by default). go-iec61850's `Server.Shutdown` and `ListenAndServe` were already bounded and counted in v1.32.0 (`ConnectionsAbandoned`).
  - A client `Transport.Send` is bounded by `DialOptions.SendTimeout` (5 s by default).
  - The MMS server calls its `Metrics` on a goroutine of the server, after the event.
  - The MMS client's `Close` waits for a report callback that is running, within its context and `DialOptions.DrainTimeout` (5 s by default), and delivers what is queued behind it; called from a callback, it leaves no goroutine of go-mms behind (v1.23.0).
  - The MMS server's `Shutdown` ends the queues of its `Logger`, `SecurityEvents` and `Metrics` within its bound and counts what it stops waiting for (`Server.MMS().Abandoned`, `AbandonedRunning`, `DroppedLogRecords`, `DroppedSecurityEvents`, `DroppedMetricsEvents`; v1.23.0). go-iec61850's `Server.Shutdown` calls it within its own bound (its context, at most 5 s in all), so that bound is unchanged. The MMS logger go-iec61850 passes by default is its own queue and never holds it; the application's `Metrics` (`ServerOptions.Metrics` or `MMS.Metrics`), and an `MMS.Logger` or `MMS.SecurityEvents` the application sets itself, can now make `Shutdown` take up to its bound; records and events after it are dropped, counted by go-mms. go-mms also counts every `Serve` its `Shutdown` stops waiting for; go-iec61850 counts its connection goroutines in `ConnectionsAbandoned` as before.
  - A negative `MMS.AssociationTimeout` or `MMS.WriteTimeout` (passed through to go-mms) means the default (30 s, 10 s) instead of no bound; go-iec61850 sets neither (v1.23.0).
  - An `iso.Listener`'s `Close` hands its queued log records and security events to the application within its handshake timeout (10 s by default) and waits for them meanwhile (v1.23.0). See Fixed for `Server.Shutdown` and `ListenAndServe`.
- **Control results are watched.** go-mms now runs its report interceptor on its report delivery goroutine, so the client takes control results with go-mms report watches instead:
  - A control write (`Operate`, `Select`, `SelectWithValue`, `Cancel`) opens a report watch on the VMD `LastApplError` before the write. The LastApplError sent ahead of a negative response (IEC 61850-8-1 20.11) is in the watch when the response returns, and is matched by control object and ctlNum on the caller's goroutine.
  - `OperateWait` watches the control's `Oper` for its CommandTermination.
  - Both reach the caller while a report callback holds the delivery goroutine.
- **Unwatched control reports**, such as a CommandTermination without an `OperateWait` or a LastApplError of no pending write, reach the client's report handler on the delivery goroutine. They update `ReadLastApplError` and are not dispatched to a report control block.
- **Waits for the library's callback goroutines.** The observation lanes, callback queues, SV `OnASDU` and GOOSE `Handler` goroutines, the connection goroutines of `ListenAndServe` and the background tasks of controls now tell whether a `Close`, `Flush`, `Shutdown` or `Wait` is called on one of their own goroutines from the call stack (`runtime.Callers`), not from goroutine identifiers. Two behaviours follow:
  - A `Close`, `Flush` or `Shutdown` called from a callback of another instance of the same kind, while this instance's goroutine runs (for example, from the `Handler` of one GOOSE subscription, `CloseContext` of another subscription whose `Handler` runs), cannot tell the two goroutines apart. It does not wait for this instance's goroutine and counts the call as abandoned (`CloseAbandoned`, `ObservationsAbandoned`, `ConnectionsAbandoned`). Before, it waited, within its bound where it had one. Two such callbacks can no longer wait for each other.
  - `goose.Subscription.CloseContext` waits for the `Handler` at most `DefaultCloseTimeout` (5 s) whatever its context, as `Close` does. It then returns `context.DeadlineExceeded` and counts `CloseAbandoned`. Before, it waited until its context ended.

### Documentation

- `ServerOptions.MaxConnections`, API.md and SECURITY.md (limits): the associations of one source. `Server.Shutdown`, `ServerStats`, API.md, TESTING.md (C11): the listeners' `Close`. docs/upgrading.md: v1.33.0. docs/api regenerated.

### Testing

- `TestNoGoroutineIdentity`: no non-test code of the module reads goroutine stacks with `runtime.Stack`, and none imports a goroutine-identity package.
- internal/oncall: the trampolines are pinned as frames of their own under the default inlining and with `-gcflags=all=-l`; the frame walk reaches a trampoline 5000 frames down; `Wait` and `WaitAllBut` end at their context and at the 5 s bound.
- Calls from another instance's callback return at once and are counted: `TestLane_FlushAndCloseFromAnotherLane`, `TestQueue_WaitFromAnotherQueue`, `TestOnASDU_CloseFromAnotherSubscription`, `TestSubscription_CloseContext/from_another_subscription's_Handler`, `TestWaitServedConns_FromConnectionGoroutines`, `TestBackgroundTasks_StopFromAnotherServersTask`.
- Bounds without a deadline: `TestLane_FlushBoundWithoutDeadline`, `TestSubscription_CloseContext/held_Handler,_no_deadline`.
- `TestControl_ResultsWhileReportHandlerHeld`: with the report handler held by an unwatched CommandTermination, a refused `OperateWait` carries its LastApplError, and an `OperateWait` receives its CommandTermination.
- `TestTermination_ByCtlNum`, control_lastapplerror_test.go: the decoding and matching of watched reports.
- control_watch_test.go: a control write and an `OperateWait` after the association ended, an `Oper` name that is no MMS Identifier, the end of the wait for a CommandTermination at a closed watch and at `Close`, a watch that lost LastApplError reports, and a CommandTermination of another ctlNum skipped.
- `TestServer_AssociationsPerSource` (fails with go-mms v1.21.1): with the default options the ninth association of one source is refused and another source is served; `MMS.MaxAssociationsPerSource` sets the share, up to every association. `TestResourceExhaust_ConcurrentConnections` connects 20 clients from one host and sets the share to 20.
- `TestShutdown_ListenerCloseHeld` (fails with go-mms v1.23.0 before the fix: "Shutdown took 3.0s with its context's deadline at 200ms"): an `iso.Listener` whose log handler is held, closed by `Shutdown`; the `Close` is counted once while it runs (abandoned 1, running 1) and after it returned (1, 0). `TestListenAndServe_ListenerCloseHeld` (synctest): `ListenAndServe` whose context ended returns after 5 s with its listener's `Close` held, with the same counts.
- `TestDialCRAddressing` no longer waits without end when its Dial fails before it connects.
- `TestPublisher_ApplicationCodeNotUnderLock` (sv) lets a Metrics call queued before `Close` finish its lock probe before the synctest bubble ends (an intermittent "blocked goroutines remain" under `-race`).
- `TestReportBuffer_SynchronousOptionIgnored` no longer reports the RCB's lock as held by `Append`'s caller when another goroutine held it for a moment (the probe was a `TryLock`, an intermittent failure).

---

## v1.32.0

**Date:** 2026-12-05
**Previous release:** v1.31.0

Application code off the protocol goroutines (otfabric/engineering ADR-0021, a v1 minor that changes behaviour to remediate a concurrency defect). The GOOSE and SV publishers, subscribers and server engines no longer call the application's `Metrics`, `Logger`, `Now` or `Clock` on the goroutines that send, receive or supervise frames; the GOOSE publisher no longer calls its `Transport` on the goroutine that changes the state; the server's `Clock` and `Logger`, the client's `Logger` and the `rsession` clock no longer run on the goroutines that serve requests, reports, controls or datagrams; the server's `SecurityEvents`, `OnConnect` and `OnDisconnect` are called on an observer lane of each association. Observations go through bounded queues that drop and count; the library keeps its own counters of every frame. No option restores the previous behaviour. Same module path; the API additions are compatible (gorelease).

### Fixed

- The GOOSE and SV subscribers called the application's `Metrics`, `Logger` and `Now` on the goroutine that receives frames and on the supervision goroutine and timers, so a slow hook delayed the reception and supervision of every subscription of the subscriber. Those calls are now queued or sampled off these goroutines.
- The server's GOOSE engine held a lock of the control block, and the publisher its frame order, while the `Transport`, `Metrics` and `Logger` ran, and read the `Clock` under the publisher's lock, so a slow hook delayed the writes and controls that change a data-set member, also those of other associations, and `Server.Close`. The frames are now queued for a send goroutine of the publisher, the hooks are queued and the clock is sampled.
- A control service (Select, SelectWithValue, Operate, TimeActivatedOperate) moved the control to Selecting, Testing or WaitActivation before `ServerOptions.Authorize` decided it, and kept it there while the Authorizer and the `SecurityEvents` observer ran, also for a request that was then refused: meanwhile the commands of other associations for that control were refused (object-already-selected, command-already-in-execution). The access authority is now decided on receipt, before the control leaves its state (IEC 61850-7-2:2010 20.2.1, 20.2.2 a), 20.3.3 a), 20.4 a)), and the observer is called on its association's lane (see Breaking).
- `Server.Shutdown` waited without counting and, with a context without a deadline, without a bound, and `Server.ListenAndServe` without a bound, for a connection goroutine held by application code that does not return (an `Authorizer`, a variable's `Read` or `Write`). Both are now bounded and the goroutine is counted in `ServerStats.ConnectionsAbandoned` (see Breaking).
- `NewServerModelFromSCL` and the `goose` and `sv` `ControlBlocksFromSCL` accepted a server with two `LDevice`s of the same `inst`, or a logical device whose MMS domain name is empty (no IED name, no `inst`, no `ldName`), and built a model with two logical devices of one domain name or one without a name. They now return an error (IEC 61850-8-1 9.2.2: one MMS domain per logical device). Found by `FuzzFromSCL`; the input is in its corpus.

### Correction to v1.31.0

The v1.31.0 notes say "Application code no longer runs on a goroutine that other work waits for". That was not true in v1.31.0: the GOOSE and SV `Metrics`, `Logger` and `Now`/`Clock`, the GOOSE publisher's `Transport` on the server's engine, the `ServerOptions.Clock`, the server's and client's `Logger`, the server's `SecurityEvents`, `OnConnect` and `OnDisconnect`, and `rsession`'s `Config.Now` still ran on such goroutines, as did an application `ReportBuffer` with `ServerOptions.SynchronousReportBuffer`. v1.32.0 moves them off; the remaining callbacks that run on the goroutine of their own request are listed in ARCHITECTURE.md ("Application callbacks").

### Breaking

Behaviour changes; no exported identifier is removed or changed.

| Area | v1.31.0 | v1.32.0 | Who notices |
|---|---|---|---|
| GOOSE and SV `Metrics` (publishers, subscribers, server engines) | Called on the sending and receiving goroutines, the SV supervision goroutine and the GOOSE timers, per frame or ASDU. | Queued in order for a goroutine of the publisher or subscriber (`ObservationQueue`, default `DefaultObservationQueue` = 1024 calls). A full queue drops the call and counts it (`ObservationStats().Dropped`); `Subscriber.Counters()` and `PublisherState` count every frame. `FlushObservations(ctx)` waits for the queue; `Close` waits for it within its bound. | Code that expects a `Metrics` call to have happened when `HandleFrame`, `Publish` or `Run` returns (flush first), or that counts frames through `Metrics` under load (use `Counters()`). |
| GOOSE and SV `Logger` | The handler ran on the goroutine that logged. | Records queued (256) for a goroutine of the publisher or subscriber; the handler (`Enabled`, `Handle`, `WithAttrs`, `WithGroup`) runs only there. A level the handler declined is not built for a second. | Tests or tools that read log output right after an operation (flush first); handlers that rely on the caller's goroutine. |
| `Now`, `Clock` (GOOSE and SV) | Called on the sending or receiving goroutine for each stamp; GOOSE `Now` also paced the retransmissions and SV `Now` the samples, timeouts and rate. | Read on a sampler goroutine, at most one call at a time, when the last reading is older than 100 ms; a stamp is that reading advanced by the host's monotonic clock. Before the first reading (a publisher's first state waits at most 10 ms) or with a reading older than 10 s, the stamp is the host time with ClockNotSynchronized set; every stamp asked before the first reading waits for it, all together at most the first wait. A clock that panics is called again 100 ms later. Pacing, timeouts and the rate use the host's monotonic clock only. | Tests that drive pacing or supervision with a fake `Now` (use `testing/synctest`); a `Clock` whose every reading must be exact (the sampled stamp may be up to 100 ms after the reading, advanced on the monotonic clock). |
| `ServerOptions.Clock` | Called on the request, report and control goroutines, and under the GOOSE publisher's lock; a `Clock` that panicked refused the request. | Sampled as above (the first stamp waits at most 100 ms). A `Clock` that blocks or panics no longer holds or refuses a request; the stamp falls back to host time marked not synchronised. | Same as above; code that expected a panicking `Clock` to refuse the request. |
| GOOSE `Publisher.Publish`, `SetFlags`, `SetEnabled`, `Run` | Sent the frame on the caller's goroutine, waited for the frames of other goroutines; `Publish` returned `Transport.Send`'s error. A `Transport` that called `runtime.Goexit` stopped the publisher. | The frame is queued (`SendQueue`, default `DefaultSendQueue` = 32) for a send goroutine of the publisher. `Publish` does not return `Send`'s error: it is counted in `PublisherState.SendErrors` and reported to `Metrics` and `Logger`. A full queue drops the frame (`SendDropped`); no retransmission is built while a frame waits. `SetEnabled(false)` waits for the frames queued before it. A `Transport` panic or `Goexit` is counted and the next frame is sent. | Code that treats a `Publish` error as a transport failure (read `State().SendErrors`); code that expects a frame to be on the wire when `Publish` returns. |
| Server GOOSE and SV engines | `Server.SetValue`, writes, controls and setting group activations waited for the `Transport`, `Metrics`, `Logger` and `Clock` of the GoCB they changed; the engines read the transport's `HardwareAddr` at each enable; `GOOSEEngine.Stop`, `SVEngine.Stop` and `Server.Close` waited for the publishers without a bound. | They wait for none of these; `HardwareAddr` is read once by `EnableGOOSE`/`EnableSV`; `Stop` and `Server.Close` wait for the engines' goroutines at most 5 s and log what they abandon. | Code that expects a GOOSE or SV frame on the wire when `SetValue` returns; a transport whose address changes after `EnableGOOSE`/`EnableSV`. |
| Server and client `Logger` | The handler ran on the goroutine that logged, go-mms's reader and the accept loop among them. | Records queued (256) for a log goroutine of the server or client; a full queue drops and counts (`ServerStats.LogRecordsDropped`). `Server.FlushLogs` (which also covers the queues of a `GOOSEOptions.Logger` and `SVOptions.Logger`) and `Client.FlushLogs` wait for the queue; `Server.Close`, `Client.Close` and `Client.Abort` wait for it within their bound (5 s). The MMS server and client use the same queue when `MMS.Logger` is nil. | Tests and CLIs that read log output right after an operation (flush first). |
| `ServerOptions.SecurityEvents`, `OnConnect`, `OnDisconnect` | Called on the goroutine that decided or served: `SecurityEvents` on the association's request goroutine (go-mms's reader), before the answer was written and, for a control service, while the control was reserved, so another association's Select or Operate of that control was refused meanwhile; `OnConnect` before the association's handshake; `OnDisconnect` before `Serve` returned and the connection's `MaxConnections` place was freed. `ListenAndServe` and `Shutdown` waited for them (`ListenAndServe` without a bound). A `runtime.Goexit` in `OnConnect` closed the transport, in `SecurityEvents` it ended the association. | Queued on an observer lane of the association (one per association served by `Serve`), called there in order, one at a time: the association, the other associations and the accept loop go on. Up to 256 `SecurityEvent`s per association wait; one more is dropped, counted (`ServerStats.ObservationsDropped`) and announced by the next (`SecurityEvent.LostBefore`); `OnConnect` and `OnDisconnect` are never dropped for them. `Serve` and `ListenAndServe` do not wait for `OnDisconnect`. `Server.FlushObservations(ctx)` waits for the lanes; `Close` waits within 5 s and `Shutdown` within its context, then count `ServerStats.ObservationsAbandoned`. A panic or `Goexit` in an observer is counted and ends that call only. | Code that reads what an observer recorded right after a request or after `Serve` returns (flush first); code that expects `OnConnect` to run before the handshake completes, or the response to follow its `SecurityEvent`. |
| `ServerOptions.Authorize` for a control service | Asked after the control had moved to Selecting (Select, SelectWithValue) or Testing / WaitActivation (Operate, TimeActivatedOperate); other associations' commands for the control were refused while it ran. | The control model checks the state first, as before (the Authorizer is not asked for a command it refuses); a command it would accept is decided without changing the control's state, then the state is checked again: a command another association issued meanwhile wins, and the late one is refused as the control model says. An Operate the Authorizer refuses to the client that holds an SBO selection ends the selection, as before. | An `Authorizer` that relied on the control being reserved while it decided. |
| `Server.Shutdown`, `Server.ListenAndServe` with a connection held by application code | `Shutdown` stopped waiting at its context's end without counting; `ListenAndServe` waited for the connection goroutine without a bound. | `Shutdown` waits within its context and at most 5 s in all, also with `context.Background()` (it then returns `context.DeadlineExceeded`), and counts the goroutines it stopped waiting for in `ServerStats.ConnectionsAbandoned`; `ListenAndServe` returns once `Shutdown` stopped waiting, or at most 5 s after its own context ended or its listener failed, counting what is still running. The goroutine returns on its own when the application code does. `Close` does not close connections (unchanged) and stays bounded by 5 s. | Code that expects `ListenAndServe` to return only after every connection goroutine has returned, or `Shutdown` with a longer or no deadline to wait more than 5 s. |
| `ServerOptions.SynchronousReportBuffer` | Called an application `ReportBuffer` under the RCB's lock on the goroutine that changed the value. | Ignored and deprecated: an application `ReportBuffer` is always staged and called on the report engine's goroutines (as with the option off since v1.29.0). | Code that set it to true and relied on `Append` having run when `SetValue` returns. |
| `rsession.Config.Now` | Called on the receive goroutine by the replay guard and the key cache. | Deprecated and not called: the transport uses the host's monotonic clock. | Tests that drove the replay windows with a fake `Now` (use `testing/synctest`). |

Why: each call let application code that the peer's traffic paces, or that the application cannot bound, stop work that does not belong to it (KNOWN_LIMITATIONS.md#concurrency, otfabric/engineering standards/concurrency.md CONC-R01 and CONC-R02). No option restores the previous behaviour: a selectable synchronous call would keep the defect selectable.

Consumer assessment (otfabric repositories that pin v1.31.0, at their default branches):

- iec61850ctl: `pkg/gooseops/run.go` returns a `Publish` error as a transport failure (lines 362 and 399); with v1.32.0 that error no longer comes from the transport, so the run goes on and the result should report `State().SendErrors`. `pkg/stack/server/run.go` passes its `Logger` to the server and the engines: log lines become asynchronous; flush (`Server.FlushLogs`) before the CLI exits. No use of `SynchronousReportBuffer`, `Now`, `Clock` or `rsession.Config.Now`.
- iec61850-explorer: sets the server `Logger` and an explicit `MMS.Logger` in its demo IEDs; no GOOSE or SV publishing, `Clock`, `Now` or `SynchronousReportBuffer`. No change needed.
- go-mms-trace: no use of the changed behaviour.
- None of them sets the server's `SecurityEvents`, `OnConnect` or `OnDisconnect` (searched in every non-test Go file of the four repositories).
- iec61850-interop (`own/go-iec61850`, pins v1.25.2): its GOOSE publisher adapter reports a `Publish` error for a `set` command; after a bump, transport errors appear in `State().SendErrors` only.

Migration (docs/upgrading.md has the full section):

```go
// GOOSE: a transport failure is counted, not returned.
if err := pub.Publish(vals); err != nil { /* closed or invalid values */ }
if st := pub.State(); st.SendErrors > 0 || st.SendDropped > 0 { /* report */ }

// Observations and logs are asynchronous: flush before reading them.
_ = sub.FlushObservations(ctx)
_ = srv.FlushObservations(ctx) // SecurityEvents, OnConnect, OnDisconnect
_ = srv.FlushLogs(ctx)

// Frame counts without Metrics.
c := sub.Counters() // Received, Dropped*, Events, EventsDropped
```

### Added

- `Server.FlushLogs`, `Client.FlushLogs`, `ServerStats.LogRecordsDropped`.
- `Server.FlushObservations`, `ServerStats.ObservationsDropped`, `ServerStats.ObservationsAbandoned`, `SecurityEvent.LostBefore`, `ServerStats.ConnectionsAbandoned`.
- `goose`: `PublisherConfig.SendQueue`, `DefaultSendQueue`, `PublisherState.SendErrors`, `PublisherState.SendDropped`, `PublisherConfig.ObservationQueue`, `SubscriberConfig.ObservationQueue`, `DefaultObservationQueue`, `ObservationStats`, `SubscriberCounters`, `Subscriber.Counters`, `ObservationStats` and `FlushObservations` of `Publisher` and `Subscriber`.
- `sv`: `PublisherConfig.ObservationQueue`, `SubscriberConfig.ObservationQueue`, `DefaultObservationQueue`, `ObservationStats`, `SubscriberCounters`, `Subscriber.Counters`, `ObservationStats` and `FlushObservations` of `Publisher` and `Subscriber`.

### Deprecated

- `ServerOptions.SynchronousReportBuffer` (ignored).
- `rsession.Config.Now` (not called).

### Changed

- The defaults in Breaking. A negative `ObservationQueue` or `SendQueue` is refused (`ErrInvalidConfig`).
- Queuing an observation allocates nothing; the GOOSE publisher reuses its frame buffers. Allocations per frame with a `Metrics` and a `Logger` set are unchanged (`BenchmarkObserved*` in `goose` and `sv`: GOOSE subscriber 24, GOOSE publisher 15, SV subscriber and publisher 0).

### Documentation

- API.md (Clock, the GOOSE and SV publishers and subscribers, `ServerStats`, the server's observers, report buffer), ARCHITECTURE.md (callback table), GOOSE.md, SV.md, OBSERVABILITY.md, KNOWN_LIMITATIONS.md#concurrency, TESTING.md (C1–C12), docs/upgrading.md, docs/api.

### Testing

- Fail with v1.31.0, pass now: `TestWorkers_SubscriberObservationsOffWorkers` and `TestWorkers_PublisherObservationsOffWorkers` (`goose`, `sv`), `TestSubscriberRun_SupervisionRunsNoApplicationCode` (`sv`), `TestGOOSE_OperateOnDataSetMemberHoldsNoOtherAssociation` (an Operate of a data-set member while the GoCB's transport and metrics are held, with another association's Operate), `TestReceive_BlockingNowHoldsNothing` (`rsession`), `TestReportBuffer_SynchronousOptionIgnored`, `TestObserverHeld_SecurityEventsKeepServing` (a held `SecurityEvents` call: the association's own answer, another association's Operate of the same control, other associations and a new accept), `TestObserverHeld_ConnectionHooksKeepAccepting` (a held `OnConnect`, its own handshake and the accept loop; a held `OnDisconnect` with `MaxConnections` 1), `TestObserverHeld_ShutdownBounded` (each observer held: `Shutdown` and `ListenAndServe` bounded, `ObservationsAbandoned` counted), `TestObserver_PanicAndGoexitContained` (each observer), `TestControl_RefusedRequestHoldsNoControl` (another association's Operate, Select and SelectWithValue of a control while a refused association's Authorizer, or the observer of its refusal, is held), `TestConnectionHeld_CloseAndShutdownBounded` (an Authorizer and a variable `Read` held: `Shutdown` and `Close` bounded, `ListenAndServe` returns, `ConnectionsAbandoned` counted). New: `TestControl_DecisionThenStateCheckedAgain`.
- New units: `internal/obs` (bounded lane and log queue), `internal/stamp` (clock sampler), `internal/goid`; allocation tests `TestLane_PutAllocatesNothing`, `TestIntoAllocatesNothing`.
- `rsession` `TestChaos_ForgedReplayedSPDUsKeyRotation` paces its sender on the receiver: after each 64 datagrams, and before it removes a key from the key ring it shares with the receiver, it waits until the receiver has accounted for every datagram sent. Before, a receiver that lagged lost datagrams to a full socket buffer, or refused, correctly, SPDUs signed with the removed key that were still in the buffer, and the test failed. Test-only.

---

## v1.31.0

**Date:** 2026-12-04
**Previous release:** v1.30.0

Callback isolation by default (otfabric/engineering ADR-0021, a v1 minor that changes behaviour to remediate a concurrency defect). Application code no longer runs on a goroutine that other work waits for: the client's report callbacks run on go-mms's report delivery goroutine (go-mms v1.18.0), GOOSE and SV `OnDecodeError` and the SV `OnASDU` run behind bounded queues, and `Close` of GOOSE and SV subscriptions and subscribers and of `l2.Demux` is bounded. Every loss of a bounded queue is counted and announced on the next item delivered. No option restores the previous defaults. Same module path; the API additions are compatible (gorelease).

### Breaking

Behaviour changes; no exported identifier is removed or changed.

| Area | v1.30.0 | v1.31.0 | Who notices |
|---|---|---|---|
| Client report callbacks (`OnOverflow`, the consumer wait of `OverflowBlock`) | On go-mms's reader unless `DialOptions.MMS.ReportQueue` was set: one that blocked held every response of the client until each request's context ended. | Always on go-mms's report delivery goroutine behind its bounded queue (1024 reports by default). Requests complete while a callback is held; `Close` from `OnOverflow` completes its remote cleanup. | Code that relied on the reader's order of reports and responses (control reports keep it: go-mms's interceptor); code that relied on `OnOverflow` holding the association. |
| `OverflowBlock` | No loss: the reader waited for the consumer and held every request. | No loss in the subscription's channel, but while it waits go-mms's queue fills and then loses reports, announced as `ClientLostBefore`. Requests are not held. | A consumer that relied on zero loss with a stalled reader. Read the channel promptly or size `DialOptions.MMS.ReportQueue.Length`. |
| Report loss | Counted (`Stats().ReportsDropped`), not visible on the reports. | Announced on the next report: `ReportIndication.LostBefore` (the subscription's channel) and `ClientLostBefore` (go-mms's queue, told to every subscription of the client). | Code that compares reports or asserts on the fields of `ReportIndication` with `==`. |
| GOOSE and SV `OnDecodeError` | On the receiving goroutine unless `DecodeErrorQueue` > 0 (and then `Close` did not wait for the calls). | Always through a queue; zero means `DefaultDecodeErrorQueue` (64). A call beyond it is dropped and counted (`DecodeErrorsDropped`). `Subscriber.Close` queues no further call and waits for those queued, so none runs after it returns (unless its 5 s bound ends first, counted in `DecodeErrorsAbandoned`). | Code that expects the call to have run when `HandleFrame` or `Run` returns (close the subscriber first), or that sets `OnDecodeError` on a config after `NewSubscriber`. |
| SV `OnASDU` | On the receiving goroutine (`Run`'s, or the caller of `HandleFrame`), synchronously. | On a goroutine of the subscription, in order, behind a queue of `ASDUQueue` frames (default `DefaultASDUQueue`, 256). A full queue drops the frame's ASDUs, counts them in `Stats.QueueDrops` and announces them in `Sample.Dropped`. | Code that expects `OnASDU` to have run when `HandleFrame` returns (tests feeding frames), or that shares state between `OnASDU` and `Run`'s caller without a lock. |
| GOOSE event queue, SV sample and event channels | Drops counted only. | Drops announced: `goose.Event.LostBefore`, `sv.Sample.Dropped`, `sv.Event.LostBefore`. With `OnlyStateChanges`, the first GOOSE message after a loss is delivered even when it is a retransmission. | Code that compares events with `==`; an `OnlyStateChanges` consumer that now sees a retransmission after a loss. |
| `Close` of GOOSE and SV subscriptions and subscribers; `l2.Demux.Close` | Waited for a `Handler` or a transport without a bound; SV `Close` did not wait for `OnASDU`. | Waits at most `DefaultCloseTimeout` (5 s), then counts `CloseAbandoned` and returns `context.DeadlineExceeded`; the goroutine ends when the callback returns. SV `Close` waits for an `OnASDU` call in progress, except from that call. | Code that treats an error from `Close` as fatal. |

Why: each previous default let one callback, driven by traffic the peer paces, stop work that does not belong to it (KNOWN_LIMITATIONS.md#concurrency, policy 1.8 review IEC-4, IEC-7, IEC-9). No option restores them: a selectable unbounded wait or shared-goroutine callback would keep the defect selectable.

Migration (docs/upgrading.md has the full section):

```go
// Reports: act on an announced loss.
for ri := range sub.Reports() {
    if ri.LostBefore > 0 || ri.ClientLostBefore > 0 || ri.BufOvfl {
        _ = c.TriggerGI(ctx, ld, rcb) // or resynchronise a BRCB from the last EntryID
    }
    apply(ri)
}

// SV: OnASDU runs on the subscription's goroutine; share state with a lock
// or a channel, and copy what you keep.
cfg.OnASDU = func(smp *sv.Sample) {
    if smp.Lost > 0 || smp.Dropped > 0 {
        resetWindow()
    }
    mu.Lock(); acc.add(smp.ASDU.Sample); mu.Unlock()
}

// Close: bounded.
if err := sub.Close(); errors.Is(err, context.DeadlineExceeded) {
    slog.Warn("a callback did not return", "abandoned", sub.Counters().CloseAbandoned)
}
```

Consumers (otfabric; each pins v1.25.2 today, read at their `main`):

- iec61850ctl: its GOOSE and SV `Subscribe` commands write `OnDecodeError` warnings and promise that nothing is written after they return (`TestSubscribeWaitsForReceiver`). They close the subscriber before returning (deferred), and `Subscriber.Close` now waits for the queued calls, so the promise holds; the warnings go through its locked writer, as they did from `Run`'s goroutine. The SV command uses `SampleQueue`, not `OnASDU`. `ReportIndication` literals in its tests are keyed. Bump only.
- go-mms-trace: decodes GOOSE frames (`goose` package) and uses no subscriber callback. Bump only.
- iec61850-explorer: `OnOverflow` counts drops (it now runs on go-mms's delivery goroutine; the counter is atomic). Its wire recorder is a go-mms `RawHook`: with go-mms v1.18.0 that runs on the observation goroutine, so the recorder calls `FlushObservations` (via `Client.MMS()`) before it reads a capture (go-mms RELEASE v1.18.0).

The pin of this repository is not moved here: it moves in its own PR after the independent review (ADR-0021 Decision 6).

### Added

- `ReportIndication.LostBefore`, `ReportIndication.ClientLostBefore`.
- `goose.Event.LostBefore`, `goose.DefaultDecodeErrorQueue`, `goose.DefaultCloseTimeout`, `goose.Subscriber.DecodeErrorsAbandoned`.
- `sv.SubscriptionConfig.ASDUQueue`, `sv.DefaultASDUQueue`, `sv.Sample.Dropped`, `sv.Event.LostBefore`, `sv.SubscriptionCounters.CloseAbandoned`, `sv.DefaultDecodeErrorQueue`, `sv.DefaultCloseTimeout`, `sv.Subscriber.DecodeErrorsAbandoned`.
- `l2.DefaultCloseTimeout`.

### Changed

- The defaults in Breaking. A negative `ASDUQueue` is refused (`ErrInvalidConfig`), as a negative `DecodeErrorQueue` already was.
- The SV `OnASDU` path does not allocate once a subscription's queue buffers have grown to the frame size; its goroutine is started for the first frame and ends after one idle second.

### Dependencies

- go-mms v1.18.0 (was v1.17.0): InformationReports always through its report queue, losses announced (`InformationReport.LostBefore`, `Client.ReportStats`), `ReportWait` bounded, the observation queue on whenever a `RawHook`, `Metrics` or `Logger` is set, `ServeJoinTimeout` 5 s by default.

### Documentation

- API.md ("Report subscription", the GOOSE and SV subscribers, l2), ARCHITECTURE.md (callback table), KNOWN_LIMITATIONS.md#concurrency, OBSERVABILITY.md, TESTING.md (C1–C12 and L11/L12), GOOSE.md, SV.md, INTEROP.md (report backpressure), README.md, docs/upgrading.md; `OverflowPolicy`, `OnOverflow`, `ReportSubscription.Close` and `DialOptions.MMS`; docs/api.

### Testing

Regression tests with the default configuration. Each fails at v1.30.0 (run there with the new constants written as literals): a synctest bubble deadlocks or the request times out.

- C1: `TestReportQueue_BlockedOnOverflow/default` (the request waited for its context at v1.30.0); `TestDefault_BlockedOnDecodeErrorHoldsNoReception` (`goose`, `sv`); `TestDefault_BlockedOnASDUHoldsNoOtherSubscription` (`sv`); `TestSharedReceiver_BlockedSubscriberStallsNoOther` (`sv`: a GOOSE and an SV subscriber on one `l2.Demux`, a held `Handler` and a held `OnASDU`; the other subscriptions get every frame and the demux drops none).
- C11, C6: `TestDefault_CloseBounded`, `TestDefault_SubscriberCloseBounded` (`goose`), `TestDefault_SVCloseBounded` (`sv`), `TestDefault_DemuxCloseBounded` (`l2`).

New for the new behaviour (they use identifiers that v1.30.0 does not have): C5 `TestReport_LostBeforeAnnounced`, `TestReport_ClientLostBeforeAnnounced` (also: requests complete while the consumer is stalled), `TestEvent_LostBeforeAnnounced` (`goose`, `sv`), `TestEvent_OnlyStateChangesDeliversTheStateAfterALoss` (`goose`), `TestOnASDU_DroppedAnnounced`, `TestSampleQueue_DroppedAnnounced` (`sv`); C4, C11 `TestOnASDU_CloseFromTheCallback`, `TestDefault_CloseStopsOnDecodeError` (`goose`, `sv`; the `drains` subtest also fails at v1.30.0, where the held call held `HandleFrame`); `TestQueue_CloseAndWait`, `TestQueue_WaitAfterGoexit` (`internal/callq`); C10 `TestOnASDU_Goexit`; C12 `TestOnASDU_GoroutineEndsWhenIdle`; `TestASDUQueue_Config`, `TestASDUQueue_PutAfterClose`. Tests that fed SV frames with `HandleFrame` and then read what `OnASDU` recorded now wait for the delivery (`handleSync`).

---

## v1.30.0

**Date:** 2026-12-04
**Previous release:** v1.29.1

Callback isolation (otfabric/engineering policy 1.8, CONC-R01 and CONC-R02). This minor release adds opt-in bounds for application code that runs on shared goroutines: an `OnDecodeError` queue for the GOOSE and SV subscribers, and `CloseContext` for GOOSE subscriptions, the GOOSE subscriber and `l2.Demux`. The client and the GOOSE and SV subscriptions now log and call `Metrics` after releasing their locks. The `Metrics` guard of the client keeps go-mms's `ReportDropObserver`. Panic values are logged without calling their methods, and a `runtime.Goexit` in `OnOverflow` or `OnDecodeError` is counted. No default changes.

The defaults stay as they were, for compatibility on v1: the bounded configuration is opt-in (see [KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md#concurrency)). By default the client's report callbacks still run on go-mms's reader, `OnDecodeError` still runs on the receiving goroutine, and `Close` still waits for a GOOSE `Handler` or an `l2` transport without a bound. The repository therefore stays on policy 1.7 (TESTING.md lists what is open by default).

### Added

- `goose.SubscriberConfig.DecodeErrorQueue`, `sv.SubscriberConfig.DecodeErrorQueue`: when positive, `OnDecodeError` is called on one goroutine of the subscriber through a queue of that length, in order, with a copy of the frame that the call owns. The receiving goroutine goes on while a call runs, and a call beyond the queue is dropped and counted in the new `Subscriber.DecodeErrorsDropped`. The goroutine runs only while calls are queued. Zero, the default, keeps the call on the receiving goroutine. A negative value is refused (`ErrInvalidConfig`).
- `goose.Subscription.CloseContext`, `goose.Subscriber.CloseContext`: `Close` with the wait for the `Handler`'s goroutine bounded by a context. When the context ends, it returns the context's error and counts `SubscriptionCounters.CloseAbandoned`. The subscription is closed all the same, and the goroutine ends when the `Handler` returns.
- `l2.Demux.CloseContext` and `DemuxStats.CloseAbandoned`: `Close` with the waits for the transport's `Close` and its `Recv` bounded by a context.

### Fixed

- **Logging and `Metrics` under locks.**
  - The client's report subscription logged its dropped reports and segment anomalies with its lock held, and the client's control model logged its LastApplError and CommandTermination lines the same way. A `slog.Handler` that blocked, or that called the subscription, held or deadlocked report delivery. These lines are now logged after the lock is released.
  - `Server.RegisterControl` logs after releasing the server's control lock.
  - The GOOSE subscription called `Metrics.Event`, `Metrics.FrameDropped`, its `Logger` and its clock with its lock held, and the SV subscription called `Metrics.Event` the same way. A `Metrics` that called `Supervision`, `Stats` or `Counters` deadlocked the receive loop. These calls are now made after the lock is released, and the GOOSE path of a frame allocates nothing more for them.
- **go-mms report drops reach `Metrics`.** The client wrapped `DialOptions.Metrics` (and `DialOptions.MMS.Metrics`) in a recover guard that hid go-mms's optional `ReportDropObserver`, so the drops of a full `DialOptions.MMS.ReportQueue` were never reported. The guard now keeps the interface.
- **`runtime.Goexit` in `OnOverflow` and `OnDecodeError`.** These calls recovered panics only, so a `Goexit` was neither counted nor logged, and the `OnOverflow` documentation said that delivery goes on. A `Goexit` is now counted in `CallbacksRecovered` and logged. The documentation now says what it ends: go-mms's reader, which ends the association, or the delivery goroutine of the report queue; the receiving goroutine, or the queue's goroutine, for `OnDecodeError`.
- **Panic values.** The value of a callback that panicked was formatted with its `String`, `Error` or `LogValue` method, which is application code, in the log line and in the error that reports it. Strings, numbers, booleans and errors of the Go runtime and of the standard `errors` and `fmt` packages are rendered as before. Any other value is rendered by its type (`panic value of type *app.T`). This applies to the server's callbacks, `OnOverflow`, and the GOOSE, SV and `rsession` callbacks.
- **`examples/ied-server` shutdown.** Once its context was cancelled, the example could take the result of `ListenAndServe` (the cancellation) before `ctx.Done` and return it as an error instead of shutting down (`TestRun` failed about once in 300 runs with `context canceled`). Both now end as a shutdown.

### Dependencies

- go-mms v1.17.0 (was v1.16.0). With it, `Server.Shutdown` called from a request's callback (a `ControlHandler` callback on the request's goroutine, a `SettingGroupHandler` callback of a client's write) with the callback's context, or one derived from it, no longer waits for its own request until the context ends: it ends that request's association, which gets no response, and returns. With another context it waits as before. The `ControlHandler` and `SettingGroupHandler` documentation says so.

### Documentation

- ARCHITECTURE.md: a table of every application callback, its goroutine, what it may call, and what happens when it does not return.
- KNOWN_LIMITATIONS.md: the application code that runs on shared goroutines by default, the opt-in options, and what `Server.Close` waits for.
- TESTING.md: the C1–C12 rows and their tests.
- `DialOptions.MMS`, `OnOverflow` and API.md: report callbacks and go-mms's report queue.
- `ControlHandler` and `SettingGroupHandler`: what `Close` and `Shutdown` do when called from a callback.
- OBSERVABILITY.md, API.md; docs/api.

### Testing

Regression tests for the rows of otfabric/engineering `standards/concurrency.md`. Each fails without the change it covers (shown by reverting it):

- C1, C8: `TestReportQueue_BlockedOnOverflow` (with `ReportQueue` a request completes while `OnOverflow` is held; the `default` subtest pins the documented default). `TestGuardMetrics_KeepsReportDropObserver`.
- C1, C5: `TestDecodeErrorQueue_BlockedCallback` (`goose`, `sv`). C10: `TestDecodeErrorQueue_Goexit` (`goose`, `sv`), `TestReportQueue_OnOverflowGoexitCounted`, `TestCallbackPanicValue_NotFormatted`; `internal/callq`, `internal/panicval`.
- C2, C3: `TestReportLogging_NotUnderSubscriptionLock`, `TestControlReportLogging_NotUnderCtlMu`, `TestRegisterControl_LogsNotUnderControlMu`, `TestSubscription_ObservationsNotUnderLock` (`goose`), `TestSubscription_EventMetricsNotUnderLock` (`sv`).
- C4, C11: `TestSubscription_CloseContext` (`goose`), `TestDemux_CloseContext` (`l2`). C4: `TestShutdown_FromRequestCallback`, `TestShutdown_FromSettingGroupCallback` (`Shutdown` from a request's callback, see Dependencies).
- C1, C3: `TestPublisher_ApplicationCodeNotUnderLock` (`sv`): the SV publisher calls no application code with its lock held, the lock `Update` takes when the server's MSVCB updates the sample.
- `TestWait_ShutdownWhenServeReturnsFirst` (`examples/ied-server`): 1000 rounds with both the cancellation and the result of `ListenAndServe` ready; with the old order it fails in the first rounds.

---

## v1.29.1

**Date:** 2026-12-04
**Previous release:** v1.29.0

Security release. The GOOSE and SV publishers and server engines and the setting group engine no longer call application code, the `Transport` (with an `rsession.Transport` also its `KeyProvider`), `Metrics` and the `Logger`, while they hold a lock of a publisher, a control block or an engine. No exported identifier is added, removed or changed; the frames on the wire, their order and stNum/sqNum, the retransmission timing and the order of the setting group operations and their notifications are unchanged. It builds on go-mms v1.16.0 and the report engine changes of v1.29.0.

### Security

- **GHSA-9j44-64v2-cc4g, fixed.** `goose.Publisher` sent each frame, and called `Metrics` and the `Logger` for it, under its lock, and the GOOSE engine published a GoCB's new state under the GoCB's lock, which every data change takes to find the GoCBs of its data set. A peer's write, Operate or GoEna write that changed a published data set, with a slow `Transport`, `Metrics` or `slog.Handler`, held up `Server.SetValue` of every data attribute, the writes and controls of the other associations, and the GoCB's retransmissions. The GOOSE engine also logged a GoEna, GoID or DatSet write under the GoCB's lock, and the SV engine an SvEna or DatSet write and a failed sample update under the MSVCB's lock, with the same effect; a GoEna or SvEna write that started a publisher called the `Transport`'s `HardwareAddr` and, through `Logger.With`, the `slog.Handler`'s `WithAttrs` there, and the SV publisher's check of the first frame called the `ServerOptions.Clock` there. Affected: the GOOSE publisher and engine since v1.1.0, the SV engine since v1.2.0. Now a publisher builds the frame under its lock and sends it after; the frames take turns in the order they were built, so the wire order is unchanged, and each frame's `Metrics` and `Logger` calls come before the next frame is sent. The GOOSE engine reads and compares a GoCB's data set under the GoCB's lock and publishes under a lock of that GoCB that only publishing takes. All engine logs are written after the lock is released. An enabling write reads `HardwareAddr` before it takes the control block's lock; a publisher derives its logger (`WithAttrs`) when it first logs, with none of its locks held, and `sv.NewPublisher` checks the first frame without calling the `Clock`. A GOOSE publisher still calls `Now` and `Clock` under its own lock when it builds a state: a slow `Clock` delays that GoCB only, as a slow `Transport` does.
- **GHSA-654q-h47r-q3mx, fixed.** The setting group engine wrote its Debug logs (ActSG, EditSG, CnfEdit, the ResvTms expiry, the release of a lost owner's edit) under the SGCB's lock, and an activation or a confirmed edit of the active group changed the FC=SG attributes through `Server.SetValue` under that lock, so the reports, logs, GOOSE and SV it reached ran there. A slow `slog.Handler` or GOOSE `Transport` held up every SGCB write and FC=SE access of the logical device, by any association, and the engine's getters. Affected: every release before v1.29.1. Now the logs are written after the lock is released, and the changed FC=SG attributes are set and notified one after the other, as `SetValue` does, after it is released.

### Changed

- `goose.Publisher.SetEnabled(false)` returns after the frames built before it have been sent, as before, but no longer holds the publisher's lock while it waits: `State` and `Config` answer meanwhile.
- While an activation, a confirmed edit of the active group or `SettingGroupEngine.SetSettingGroupValue` changes the FC=SG attributes, the SGCB writes, FC=SE writes, `SettingGroupValue` and `SetSettingGroupValue` of the logical device wait for it, as they waited for the SGCB's lock before; FC=SE reads, `GetActiveSettingGroup` (which already answers with the new group) and `GetEditSettingGroup` no longer wait.

### Testing

- `TestPublisherHookOutsideLock` (a held `Transport`, `Metrics` or `slog.Handler` does not hold `State`, `Config` or the next state), `TestPublisherDisableWaitsForBuiltFrames`, `TestPublisherFrameOrderConcurrent` (eight goroutines publishing while `Run` retransmits: frames in (stNum, sqNum) order), `TestPublisherTransportGoexitPassesTurn`.
- `TestGOOSEEngineHookHoldsNoLock`, `TestGOOSEEngineGoEnaLogHoldsNoLock`, `TestSVEngineSvEnaLogHoldsNoLock`, `TestGOOSEEngineGoEnaSetupHoldsNoLock`, `TestSVEngineSvEnaSetupHoldsNoLock` (a held `HardwareAddr` or `WithAttrs` of an enabling write): a held hook does not hold `SetValue` of another data attribute or another association's write.
- `TestSettingGroupLogHoldsNoLock`, `TestSettingGroupActivationTransportHoldsNoLock`: a held `slog.Handler` of an SGCB write or a held GOOSE `Transport` of an activation does not hold `SetValue`, the engine's getters, another association's FC=SE read or SGCB write; `SettingGroupValue` waits for the activation and answers with its values.
- `goose.TestPublisherLoggerOnFirstUse`, `sv.TestPublisherLoggerOnFirstUse`: `NewPublisher` calls neither the logger's `WithAttrs` nor (SV) the `Clock`; the logger is derived once.
- The tests above that a held hook would block fail on v1.29.0, v1.28.0 and v1.27.0.

---

## v1.29.0

**Date:** 2026-12-04
**Previous release:** v1.28.0

Policy 1.8 fix (CONC-R01, CONC-R02) for one security advisory: the report engine runs no application code while it holds its locks (IEC-3). The release is minor because of the new `ServerOptions.ReportBufferStage`, `ServerOptions.SynchronousReportBuffer`, `DefaultReportBufferStage` and `ServerStats.ReportBufferStageOverflows` (gorelease: v1.29.0), and because an application `ReportBuffer` is now called differently (see Changed; the previous behaviour is restored by an option, docs/upgrading.md). It builds on go-mms v1.16.0, as v1.28.0.

This release closes IEC-3 (GHSA-vcjr-h4f7-2x9g).

### Security

- **GHSA-vcjr-h4f7-2x9g: application code no longer runs under the report engine's locks (IEC-3).**
  - **Before:** the methods of a `ReportBuffer` ran with the RCB's lock held, and with the engine's lock over all RCBs held when a value changed, when the engine stopped and when an association ended. The `Logger` wrote three records under the same locks (`RCB enabled`, `RCB released after association loss`, `report buffer full, oldest entry discarded`), and the `Clock` stamped GI and integrity entries under them. A buffer whose `Append` waited (a slow disk or remote store), or a log handler that blocked, blocked `Server.SetValue` of every key and the GOOSE and SV notification after it, the value writes and controls of every association, RptEna and GI writes, the end of associations, report delivery, `ReportEngine.Stop` and `Server.Close`.
  - **Now:**
    - An application `ReportBuffer` (any buffer that is not a `*MemoryReportBuffer`) is staged. Under the lock, the engine records the change in its own index of the buffer's entries (ID, TimeOfEntry, GI flag) and queues it, at most `ServerOptions.ReportBufferStage` changes per BRCB (default 1000). One goroutine per BRCB applies `Append`, `Remove` and `Purge` in the order they were made, with no lock of the engine held. The delivery goroutine sends an entry from the stage while it waits, and reads it with `Get` once applied.
    - An entry created while the stage is full is lost. As an entry the buffer cannot store, it gives BufOvfl=TRUE in the next report (IEC 61850-7-2 §17.2.3.2.2.8), and it is counted in `ServerStats.ReportBufferStageOverflows` and logged at debug level (`iec61850: report buffer stage full, entry lost`). An entry the buffer no longer has when it is to be sent is a loss in the same way.
    - The engine's log records are written after its locks are released, and the `Clock` is read before they are taken.
    - `ReportEngine.Stop` and `Server.Close` wait for the engine's goroutines at most 5 seconds; `Server.Shutdown` within its context, returning the context's error. A goroutine held by a buffer or log handler that does not return ends once the call returns, after applying what is still staged. `Close` logs `iec61850: close stopped waiting for the report engine` (Warn, field `error`) when it gives up.
  - A buffer, log handler or clock that blocks now holds up only its own call: the RCB whose buffer it is, or the request that logged.
  - `*MemoryReportBuffer`, the default, is library code and is called as before.

### Changed

- **An application `ReportBuffer` is called on the engine's goroutines, not under the RCB's lock.**
  - **Before:** each method ran on the goroutine that changed the value or wrote the RCB, with the RCB's lock held; `Oldest`, `Newest` and `Len` were called too.
  - **Now:** `Append`, `Remove` and `Purge` run on the BRCB's stage goroutine, `Get` on its delivery goroutine and `After` in `Server.EnableReports`; one call at a time, as before.
  - **Who notices:** a buffer that relies on the lock or on the caller's goroutine, or expects `Append` to have returned when `SetValue` returns; an application whose buffer cannot keep up with more than `ReportBufferStage` changes (entries are lost with BufOvfl instead of the server blocking).
  - **To keep the previous behaviour:** set `ServerOptions.SynchronousReportBuffer`. It brings back the issue above: a buffer call that blocks blocks the server. See docs/upgrading.md.

### Added

- `ServerOptions.ReportBufferStage` and `DefaultReportBufferStage` (1000).
- `ServerOptions.SynchronousReportBuffer`.
- `ServerStats.ReportBufferStageOverflows`.
- docs/upgrading.md: behaviour changes between minor releases and how to restore them.

### Tests

- `report_engine_isolation_test.go`: while a `ReportBuffer`'s `Append` (`TestReportBuffer_BlockingAppendLeavesServerResponsive`), a log handler on each of the three records (`TestReportEngine_BlockingLogHandlerLeavesServerResponsive`) or the `Clock` stamping a GI entry (`TestReportEngine_BlockingClockOnGILeavesServerResponsive`) does not return, `SetValue` of another key and a value write of another association return within 2 s and `Close` within its bound. Each fails at v1.28.0 (all five cases also at v1.27.0).
- `report_stage_test.go`: overflow of the stage sets BufOvfl and is counted (`TestReportBufferStage_OverflowSetsBufOvfl`); entries reach the buffer and the client in creation order (`TestReportBufferStage_KeepsOrder`); delivery while `Append` waits (`TestReportBufferStage_DeliversWhileAppendWaits`), resync to and replay of applied entries read with `Get` (`TestReportBufferStage_ReplaysAppliedEntries`), an entry gone from the buffer (`TestReportBufferStage_EntryGoneFromBufferSetsBufOvfl`), GI removal and PurgeBuf (`TestReportBufferStage_GIRemovalAndPurge`); `SynchronousReportBuffer` calls the buffer on the caller's goroutine under the RCB's lock, the default on neither (`TestReportBuffer_SynchronousRestoresCallsUnderLock`); `Stop` and `Close` take exactly their bound with a blocked buffer and leave no goroutine once it returns (`TestReportEngine_StopBoundedWithBlockedBuffer`, synctest); the stage and index (`TestBufferStage_RemoveAndPurge`, `TestBufferStage_FetchStaged`, `TestEntryIndex`).
- `TestReportBuffer_UnstorableEntrySetsBufOvfl` and `TestReportBuffer_AdoptsExistingEntries` run staged and synchronous; `TestReportBuffer_PanicAndGoexit` waits for the stage goroutine's panic and Goexit.

---

## v1.28.0

**Date:** 2026-12-04
**Previous release:** v1.27.0

Moves to go-mms v1.16.0 (was v1.14.0), which includes the security fix for GHSA-ch8g-43r6-prr8 (silent connections could stop an `iso.Listener` from accepting; affected go-mms v1.2.0 to v1.15.0). No exported identifier of go-iec61850 is added, removed or changed (gorelease: v1.28.0, for the new requirement). Behaviours of the go-mms listener, client and server that go-iec61850 builds on change (see Breaking). See go-mms RELEASE.md, v1.15.0 and v1.16.0, and go-mms docs/upgrading.md.

### Security

- **GHSA-ch8g-43r6-prr8, fixed through go-mms v1.16.0.** A `transport/iso` `Listener` (used with `Server.ListenAndServe`) took its 64 handshake places when TCP accepted a connection, and its accept loop waited for a free place. Peers that opened connections and sent nothing could keep every other peer from associating until their handshake deadline. go-mms v1.15.0 and v1.16.0 refuse a connection beyond the handshake places at once, limit the places of one peer (one IPv4 address or IPv6 /64) to 8, count handshaken connections waiting for `Accept` apart, and give a place back at the handshake deadline also while a connection authorizer, a `tls.Config` callback or `WithSecurityEvents` still runs (go-mms RELEASE.md, v1.15.0 "Security" and v1.16.0).

### Breaking

No exported identifier changes. These behaviours come from go-mms and reach go-iec61850's `Client`, `Server` and the listeners given to `ListenAndServe` (go-mms RELEASE.md, v1.15.0 "Fixed" and "Changed", v1.16.0 "Breaking"). The listener changes have no option that restores the old behaviour: each would let one peer, or one blocked callback, take the listener's handshake places again.

- **`iso.Listener` admission.** A connection beyond the 64 handshake places, or beyond the 8 places of one peer, is closed at once instead of waiting in the kernel backlog. IPv6 peers share the places of their /64. A connection holds its place for at most the handshake deadline (`iso.WithHandshakeTimeout`, 10 s by default), application code included; a late result of the callback is discarded. `iso.Listener.Close`, and so `Server.Shutdown` and the return of `ListenAndServe`, no longer wait for a connection authorizer or `tls.Config` callback that blocks.
  - **Who notices:** a client host that opens more than 8 connections to one server at the same moment. The connections beyond 8 that are still in their handshake are closed by the server (the client sees a reset), so such a client should open them at most 8 at a time. Associations already open do not count: a host may hold as many as `ServerOptions.MaxConnections` allows.
- **`Client.Close` and the bound of its context.** `Close` waits for go-mms's reader only within its context when application code that the reader runs (a `Metrics`, a receive-side `RawHook`, a `ReportDropObserver`, the `slog.Handler`) blocks. Before, it could wait without bound.
- **`Server.Shutdown` and late callbacks.** No go-mms server callback is called after `Shutdown` returned or the association was aborted: the request's context is cancelled with cause `mms.ErrServerClosed` or `mms.ErrServerConnClosed`, and a multi-variable Read or Write stops before its next variable.
- **The send-side `RawHook` of `DialOptions.MMS`** is called after the write instead of before it, with a copy of the payload it owns. A hook that calls `Abort` or `Close` no longer deadlocks. Concurrent requests may reach the hook in another order than the wire.

### Dependencies

- go-mms v1.16.0 (was v1.14.0).

### Testing

- `make check` passes on go-mms v1.16.0, covering the tests of the client, server, control, report, setting-group and lifecycle paths, with `-race`.
- `TestResourceExhaust_ConcurrentConnections` dialled 20 clients from one address at once and now fails on the per-peer handshake bound. It now handshakes at most 8 at a time and runs its requests once all 20 are associated together.

---

## v1.27.0

**Date:** 2026-12-04
**Previous release:** v1.26.0

The replay window of an `rsession.Transport` now follows the authenticated stream, not the source address, and the key IDs that it looks up from an application `KeyProvider` are now bounded per source as well as in total. The release is minor because of the new `rsession.Config.KeyLookupsPerSource`, `rsession.DefaultKeyLookupsPerSource`, `rsession.Stats.KeyLookupsOverShare` and `rsession.Stats.StreamsRefused` (gorelease: v1.27.0). It still builds on go-mms v1.14.0.

### Changed

- **`rsession`: the replay window follows the authenticated stream, not the source address.**
  - **Before:** a receiver kept one replay window per UDP source address, session identifier and key ID. The source address is not covered by the signature, so with the default configuration an SPDU that verified was accepted once more from each source address the receiver had no window for, also after the window of its address was forgotten at `Config.MaxSenders` (the sender heard from least recently was forgotten first). `Config.AllowedSenders` and `Config.SingleSenderPerKey` (v1.21.0) restricted this, both off by default.
  - **Now:** a stream is identified by what the signature covers: the session identifier, the key ID, and the type, APPID and control block reference (the gocbRef of a goosePdu, the svID of the first ASDU of a savPdu) of each payload. An SPDU accepted once is refused as `ErrReplay` from every source address, with the default configuration. Publishers that share a group key are accepted side by side, each with its own numbering, when their APPIDs or control blocks differ, also from one host.
  - **Replay state:** a window is no longer forgotten while its key is held, as forgetting it would accept its SPDUs once more. `Config.MaxSenders` (default 1024) now bounds streams rather than senders. When it is reached, the windows of keys that are no longer held (removed from a `KeyRing`, or answered as not held by an application `KeyProvider`, whose windows are forgotten at once) are forgotten; if there are none, an SPDU that starts a new stream is refused with an error that wraps `ErrLimitExceeded`, reported to `OnReject`, and counted in the new `Stats.StreamsRefused`. The streams kept go on.
  - **Who notices:**
    - a deployment that receives the same SPDU over two paths with different source addresses: the second copy is now refused as a replay (`Stats.Replayed`, `OnReject`) instead of delivered twice;
    - a receiver that hears more than `MaxSenders` streams under keys it holds, counting each key of a key change separately until the old key is removed: the new streams beyond it are refused. Raise `MaxSenders`, and remove old keys from the provider after a key change;
    - publishers that share a key and publish the same APPID with the same control block reference: they now share one window, as what is signed does not tell their SPDUs apart.
  - `Config.AllowedSenders` and `Config.SingleSenderPerKey` keep their behaviour, as further restrictions.
  - There is no option to key the window on the source address again.
- **`rsession`: the key IDs waiting for a lookup are bounded per source.**
  - **Before:** an SPDU under a key ID the transport did not hold queued that key ID for the resolver, up to 16 key IDs waiting in all, whatever their source; a key ID that did not fit was not looked up (`Stats.KeyLookupsDropped`).
  - **Now:** the SPDUs of one source, one IPv4 address whatever the port (an IPv4-mapped IPv6 address counts as the IPv4 address) or one IPv6 /64 prefix, hold at most `Config.KeyLookupsPerSource` of the key IDs waiting, queued or being looked up: by default `DefaultKeyLookupsPerSource`, 2 of the 16, so that it takes 8 sources to fill the queue. A further key ID of that source is not looked up, its SPDU is refused as `ErrUnknownKey` with an error that says so, through `OnReject` and the `Logger` on the observer goroutine as before, and it is counted in `Stats.KeyLookupsOverShare`; the key IDs of other sources are still queued. A key ID already waiting is not queued again and takes no further place, whichever source sends it, as before.
  - The source is the datagram's UDP source address, which the signature does not cover and a sender can forge: the bound per source applies to senders that do not, and the queue's bound of 16 to all (SECURITY.md, KNOWN_LIMITATIONS.md).
  - **Who notices:** a deployment in which more than 2 key IDs not yet held arrive from one address before the provider has answered, for example several publishers behind one address that start, or rotate keys, at the same time. Their SPDUs under the key IDs over the bound are refused until a lookup of that source has completed, and verify from then on.
  - **To keep the previous behaviour:** set `Config.KeyLookupsPerSource` to a negative value, which leaves only the queue's bound of 16.

### Added

- `rsession.Config.KeyLookupsPerSource` and `rsession.DefaultKeyLookupsPerSource` (2).
- `rsession.Stats.KeyLookupsOverShare`: key IDs not looked up because their source held its share of the key IDs waiting.
- `rsession.Stats.StreamsRefused`: SPDUs refused because they started a new stream while `Config.MaxSenders` replay windows were kept under keys still held.

### Tests

- `rsession/stream_replay_test.go`: a signed SPDU accepted once is refused from five other source addresses (two other addresses, another port, the address mapped into IPv6, an IPv6 address), for GOOSE and SV, with a `KeyRing` and with an application `KeyProvider` (`TestReplayWindow_RefusedFromNewSourceAddress`); it is still refused from its own and from new addresses after 256 source addresses sent other streams and fresh SPDUs of its stream to a receiver with `MaxSenders` 4 (`TestReplayWindow_RefusedAfterStreamPressure`); two publishers that share a key, with their own numbering, are both accepted in the order sent when their APPIDs, gocbRefs or svIDs differ, on one host or two (`TestReplayWindow_PublishersSharingKeyAccepted`). The first two fail at v1.26.0, the third on one host.
- `rsession/stream_limit_test.go`: at `MaxSenders`, a new stream is refused and counted and the streams kept go on (`TestReplayWindow_FullRefusesNewStream`); the windows of a key removed from a `KeyRing` (`TestReplayWindow_KeyRingRemovalFreesWindows`), or that an application provider no longer holds, learnt by the refresher or the resolver (`TestReplayWindow_ProviderDropFreesWindows`), are forgotten and those of other keys kept; no window starts under a key that is gone (`TestReplayWindow_KeyGoneBeforeWindowStarts`, `TestReplayGuard_ForgetsOnlyUnheldKeys`, `TestKeyCache_ConfirmReportsGone`); the stream identity (`TestStreamOf`, `TestControlBlockRef`).
- `TestHandle_SameSPDUFromSeveralSenders` and `FuzzTransportHandle` now expect a verified SPDU to be delivered once in all, whatever the source addresses; `TestSingleSenderPerKey_OneWindowPerKey` checks that `SingleSenderPerKey` still keeps one window per key. `TestReplayEviction` checks that a full guard refuses a new stream instead of forgetting one.
- `rsession/lookup_share_test.go`: with the resolver held, one source, from several ports, has 2 key IDs waiting and its others refused, counted and reported to `OnReject` as over its share, and a key ID already waiting takes no place of another source (`TestKeyLookupShare_OneSource`); a second source's key ID is still looked up and its SPDUs verify (`TestKeyLookupShare_OtherSourceServed`); 7 sources over their share leave the eighth's, and only then is the queue full (`TestKeyLookupShare_EightSourcesFillQueue`); IPv6 sources share by /64 and an IPv4-mapped address is the IPv4 address (`TestKeyLookupShare_SourcePrefix`). Each fails at v1.26.0.
- `rsession/lookup_share_api_test.go`: `Config.KeyLookupsPerSource` zero, positive and negative (`TestKeyLookupShare_Config`); a lookup without a source takes the queue's bound only (`TestKeyLookupShare_NoSource`).
- `TestReceive_BlockingKeyLookupHoldsNoStream` sets `KeyLookupsPerSource` negative: it checks the queue's bound with one source, the behaviour before this release.

---

## v1.26.0

**Date:** 2026-12-04
**Previous release:** v1.25.2

Policy 1.8 fixes (CONC-R01, CONC-R02; otfabric/engineering `audit/reviews/policy-1.8/go-iec61850.md`) for two security advisories and one lifecycle finding:
- GHSA-mxrf-8692-6crq (IEC-1): `SettingGroupHandler` callbacks no longer run under the setting group control block's lock.
- GHSA-j782-wcc7-8h59 (IEC-9): the `rsession` receive goroutine no longer runs `OnReject`, the `Logger` or a `KeyProvider` lookup.
- IEC-2: `Server.Close` and `Server.Shutdown` no longer wait without bound for the background tasks of controls.

The release is minor because of the new `rsession.Config.KeyRefresh` and `rsession.Stats` counters (gorelease: v1.26.0). It still builds on go-mms v1.14.0. v1.25.3 was not released; its changes (IEC-2) are part of this release.

This release closes:
- IEC-1 (GHSA-mxrf-8692-6crq);
- IEC-9 for `rsession` (GHSA-j782-wcc7-8h59);
- IEC-2, with its transitional fix: the goroutine-identity check that `Shutdown` already uses for connection goroutines is reused, scoped to the background tasks.

These stay open:
- the target design of IEC-2: a `Close` that accounts each `OnExecute` as an operation without goroutine identity, and a context-taking `Close`;
- the layer-2 GOOSE and SV `OnDecodeError` on `Run` (the rest of IEC-9);
- IEC-3 to IEC-8, IEC-10 and IEC-11. In particular, a `Shutdown` can still wait without bound for an application `ReportBuffer` under the report engine's locks (IEC-3).

The repository stays on policy 1.7.

### Security

- **GHSA-mxrf-8692-6crq: `SettingGroupHandler` callbacks run without the SGCB's lock (IEC-1).**
  - **Before:** `OnActiveSGChanged`, `OnEditSGSelected` and `OnConfirmEdit` were called with the lock of the logical device's SGCB held. The getters, the FC=SE edit guard, the ResvTms timer and `Server.Close` take the same lock. A callback that called `GetActiveSettingGroup`, `ChangeActiveSettingGroup` or `Server.Close`, or that blocked (for example a store that stopped responding in `OnConfirmEdit`), left them all waiting without bound.
  - **Now:** the write validates under the lock, takes the SGCB's mutation reservation, calls the callback without the lock, and applies its result under the lock again.
  - While a callback runs, the getters and the group values answer with the state before the change.
  - `Server.Close` and `Server.Shutdown` do not wait for a running callback. They count it as abandoned and log `iec61850: close did not wait for running setting group callbacks`; when the callback returns, its write changes nothing.
  - A callback that ends its goroutine leaves no lock or reservation held.
- **GHSA-j782-wcc7-8h59: `rsession` runs no application code on the receive goroutine (IEC-9).**
  - **Before:** `Config.OnReject`, the debug log of each refusal through `Config.Logger`, and `KeyProvider.LookupKey` ran on the goroutine that receives every datagram. A lookup that waited for a key server, or a log handler that blocked, held every R-GOOSE and R-SV stream of the transport.
  - **Keys:** the receive goroutine now verifies with keys the transport holds:
    - a `KeyRing` directly (library code);
    - another provider through a cache, which a resolver goroutine fills one key ID at a time from a bounded queue, and a refresher goroutine renews every `Config.KeyRefresh` (default 1 s).
  - An SPDU under a key ID the transport does not hold is refused as `ErrUnknownKey` while the ID is looked up; the next SPDUs under it verify once the provider holds it.
  - Authentication and the replay window are unchanged, and nothing is accepted without a key the provider holds. A key the provider no longer holds is refused from the next refresh on, and one it has not confirmed for three refresh periods is refused too.
  - Refusals and receive errors go to `OnReject` and the `Logger` on an observer goroutine, in order, through a bounded queue.
  - `Transport.Close` does not wait for a running `OnReject`, `Logger` or `KeyProvider` call.

### Fixed

- **`Server.Close` called from `OnExecute` never returned (IEC-2).** `Close` cancelled the background tasks of controls (`OnExecute`, a time-activated operate with its checks and `OnOperate`, the travel of a normal-security operate) and waited for all of them, including the one it was called on. It now skips the task it is called on, which returns after its caller. `Shutdown` from these callbacks returns the same way.
- **`Server.Shutdown` overran its context while an `OnExecute` ignored cancellation (IEC-2).** After its bounded waits, `Shutdown` called `Close`, whose wait for the background tasks had no bound.
  - `Shutdown` now waits for them within its context and returns the context's error, as its documentation says, with the task still tracked and counted as abandoned.
  - `Close` waits for them for at most 5 seconds. When it gives up, it logs `iec61850: close stopped waiting for background control tasks` (Warn, fields `error`, `abandoned`).
  - An abandoned task's late result is discarded: its CommandTermination send ends with the server's life, as before.

### Added

- `rsession.Config.KeyRefresh` and `rsession.DefaultKeyRefresh`.
- `rsession.Stats` counters:
  - `KeyLookupsDropped`: unknown key IDs not looked up because the resolver's queue of 16 was full.
  - `EventsDropped`: refusals and diagnostics not passed to `OnReject` and the `Logger` because the observer's queue of 256 was full. They are counted all the same.
  - `CallbacksAbandoned`: calls of `OnReject`, the `Logger` or the `KeyProvider` that `Close` did not wait for.

### Changed

- While a `SettingGroupHandler` callback runs, these writes of the same logical device are refused at once with temporarily-unavailable (`ErrWriteTemporarilyUnavailable`) instead of waiting:
  - another ActSG, EditSG or CnfEdit write, also through `Server.ChangeActiveSettingGroup` and also from the callback;
  - every FC=SE write.
- The edit reservation does not end while a callback runs. A ResvTms expiry during the callback takes effect when the callback has returned, unless the write ends or renews the reservation; a ConfirmEditSGValues that arrived within ResvTms commits.
- A value set during an `OnActiveSGChanged` call, by the callback or by another goroutine, is the new group's value, as a value the callback set was before.
- After `Server.Close`, an SGCB write that would call a callback is refused with temporarily-unavailable without calling it.
- `rsession`: `OnReject` and the `Logger` are called on an observer goroutine after the refusal was counted, not on the receive goroutine before the next datagram is read. Refusals still queued at `Close` are not reported.
- `rsession` with a `KeyProvider` other than `KeyRing` (a `KeyRing` behaves as before):
  - the first SPDU under a key ID the transport does not hold is refused (`Stats.UnknownKey`);
  - a key the provider removes is refused within `KeyRefresh` instead of at once;
  - `LookupKey` is called once per new key ID and every `KeyRefresh` per held key, instead of once per SPDU.
- `rsession.Transport.Close` does not wait for a running `OnReject`, `Logger` or `KeyProvider` call, also when called from another goroutine. The call is counted in `Stats.CallbacksAbandoned`, and its goroutine ends when it returns, without calling application code again. The goroutine-identity check of the receive goroutine is gone.

### Documentation

- `SettingGroupHandler`, `Server.ChangeActiveSettingGroup`, `Server.Close` and `Server.Shutdown`.
- `rsession.Config.Keys`, `OnReject`, `Logger`, `KeyProvider` and `Transport.Close`.
- ARCHITECTURE.md, GOOSE.md, OBSERVABILITY.md and SECURITY.md.
- TESTING.md rows L9, L10, L11 and L15.

### Testing

Policy 1.8 regression tests (otfabric/engineering `standards/concurrency.md` rows), deterministic with `testing/synctest` or gates, no sleeps:

- **Controls (IEC-2):**
  - C4: `TestClose_FromOnExecute`, `TestShutdown_FromOnExecute`, `TestClose_FromTimeActivatedCallbacks`.
  - C11, C6: `TestShutdown_OnExecuteIgnoresContext`, `TestClose_OnExecuteIgnoresContext`, `TestBackgroundTasks_StopBound`, `TestBackgroundTasks_StopCountsRunningTasks`.
- **Setting groups (IEC-1)**, each for the three callbacks where it applies:
  - C1: `TestSettingGroupReservation_HeldCallback`.
  - C2, C3: `TestSettingGroupReservation_CallbackCallsEngine`.
  - C4: `TestSettingGroupReservation_CloseFromCallback`.
  - C7, C11: `TestSettingGroupReservation_CloseWhileHeld`, `TestSettingGroupReservation_ShutdownWhileHeld`.
  - C9: `TestSettingGroupReservation_ExpiryWhileHeld`.
  - C10: `TestSettingGroupReservation_CallbackGoexit`.
  - `TestChaos_SettingGroupEditSelectRace` accepts the new refusal.
- **`rsession` (IEC-9):**
  - C1, C11: `TestReceive_BlockingKeyLookupHoldsNoStream` (a `KeyProvider` that blocks on an unknown key ID while the authenticated stream keeps flowing with its replay and MAC checks), `TestReceive_BlockingObserverHoldsNoStream` (a blocking debug `Logger` and a blocking `OnReject`), `TestReceive_BlockingRefreshAbandoned`.
  - `TestReceive_KeyRefresh`: a removed key is refused; a key the provider stops confirming expires.
  - C4: `TestReceive_CloseFromKeyProvider`, `TestClose_FromOnReject`.
  - C10: `TestReceive_KeyProviderGoexit`, `TestGoexit_OnRejectReceivesOn`.
  - C12: `TestReceive_KeyCacheAllocs`.
  - `TestKeyCache_Bounds`, `TestReceive_ErrorLoggedOnObserver`, `TestWorker_StoppedRunsNothing`.
  - Existing tests now wait for the observer and the resolver.

---

## v1.25.2

**Date:** 2026-11-30
**Previous release:** v1.25.1

`rsession.Transport.Stats` counts a frame before `Recv` can return it, as `Stats.Received` ("frames delivered to Recv") says, and builds on go-mms v1.14.0.

### Fixed

- **`rsession.Transport.Stats().Received` could lag behind `Recv`.** The receive goroutine queued a frame for `Recv` and counted it afterwards, so `Stats` taken right after a `Recv` that returned the frame could miss it when that goroutine was preempted in between (seen as `TestOnReject_CallbackRecovered` failing under load: 51 of 120 000 runs, 24 processes at `GOMAXPROCS` 2 to 4 with `-race`; none of 120 000 after the fix). A frame is now counted before it is queued, and uncounted again before it is counted in `Dropped` when the queue is full. `Stats.Sent` likewise counts an SPDU before it is written, as a peer can receive it before the write returns, and uncounts it when the write fails. A refusal was already counted before `OnReject` is called. The counters' final values do not change.

### Changed

- Requires go-mms v1.14.0 (was v1.13.0). It adds `mms.ServerOptions.LegacyServiceUnknown`, reachable as `ServerOptions.MMS.LegacyServiceUnknown`, which restores the `Unknown` metrics label of InitializeJournal and GetDomainAttributes; its default keeps the v1.13.0 behaviour.

### Documentation

- `rsession.Stats` and OBSERVABILITY.md: when each counter counts relative to `Recv`, a peer's receipt and `OnReject`.

### Testing

- `rsession` `TestStats_ReceivedCountedBeforeRecv`: at the moment a frame is in the queue, a `Recv` that returns it is followed by `Stats` that count it (fails with the old order); a frame that does not fit counts in `Dropped`, not `Received`. `TestStats_SentUncountedOnFailedWrite`: a send on a closed socket counts in neither `Sent` nor `SendErrors`.

---

## v1.25.1

**Date:** 2026-11-30
**Previous release:** v1.25.0

No library code changes. The `sclgen` and `sclparse` binaries of this release are built on the current library.

### Changed

- `sclgen` and `sclparse` (nested modules `scl/cmd/sclgen`, `scl/cmd/sclparse`) require go-iec61850 v1.25.0 (was v1.23.1), and with it go-mms v1.13.0 (was v1.11.1) in their module graph. The `scl` package they use did not change between those versions and does not link go-mms, so their parsing, validation, generation and output are the same.
- CI: the release workflow uses the shared `go-package-release.yml` and `go-binary-release.yml` at v3.9.0 (was v3.8.0), which refuse release notes marked as a draft.

---

## v1.25.0

**Date:** 2026-11-30
**Previous release:** v1.24.0

Closes what the policy 1.7 review of v1.24.0 found in the server's decision points and observations (SEC-R02, OBS-R02 of otfabric/engineering): an application can decide who may carry out each ACSI operation, receives typed facts of the decisions, control answers and CommandTerminations, and application code that ends its goroutine with `runtime.Goexit` no longer leaves a control, a report control block, a lock or a connection behind. Nothing changes on the wire without the new options, and without them the request path allocates what it did in v1.24.0.

### Breaking

No exported identifier changes or is removed. These behaviours change; each is a fix where the old behaviour left state held for ever or contradicted the documentation:

- **`runtime.Goexit` in a callback of an association** (a `ControlHandler` or `SettingGroupHandler` callback, the code a variable's read or write reaches, a hook) ends that association, as go-mms v1.13.0 ends it; a `ControlHandler` callback's, the `Authorizer`'s and a hook's are counted in `ServerStats.CallbacksRecovered`. A control the call held is released (it stayed Selecting, Testing or Executing, refusing every association), and `OnDisconnect` is called (Serve's end used to be skipped). An `OnConnect` that calls it closes the transport without serving it.
- **`runtime.Goexit` on the server's own goroutines:** a CommandTermination's `OnExecute` or a time activated operate ends with a negative CommandTermination and frees the control; the report engine's sender and integrity loops and the log integrity loop start again; a GOOSE or SV publisher stops and is closed. Before, these left the control executing, the report control block enabled without reports, or a lock held that blocked `SetValue` and `Close`.
- **A `ReportBuffer` or `Clock` that panics on an engine goroutine** is recovered, counted and answered as an empty buffer and the system clock, as the `ServerOptions` documentation said; a panic in `ReportBuffer.After` used to end the process, one in `Append` held the control block's lock. On a client request a panicking `Clock` still refuses the request.
- **GOOSE and SV subscribers, `l2.Demux`, `rsession.Transport`:** a `Handler`, callback or `Transport.Recv` that calls `runtime.Goexit` is counted; the subscriber's event goroutine and the `rsession` reader start again; a `Demux` closes its ports with an error, as after a failed `Recv` (they waited for ever).

### Added

- `ServerOptions.Authorize` (`Authorizer`, `AuthorizationRequest`, `ACSIService`): asked once per variable of a Read or Write, per control service (Select, SelectWithValue, Operate, TimeActivatedOperate, Cancel) and per other confirmed MMS request, after the server's own checks and before the effect. A refusal is answered as IEC 61850-8-1 says: object-access-denied for the variable; a LastApplError with AddCause no-access-authority for a control service; a ServiceError for another request. A panic refuses, `runtime.Goexit` refuses and ends the association, an allow after the association ended, `Server.Close` or `Server.Shutdown` refuses with `ErrDecisionEnded`. `ServerOptions.MMS.Authorize` is asked first.
- `ServerOptions.SecurityEvents` (`SecurityEvent`, `SecurityEventKind`): `SecurityDecision`, `SecurityControl` and `SecurityCommandTermination`, keyed by go-mms's association ID and the invokeID, naming their stage; a panic in the observer is recovered and changes no outcome.
- `ErrDecisionEnded` (go-mms's `ErrDecisionEnded`).
- `ConnectionEvent.RemoteAddr`: the peer's address, when the transport has one.
- `DialOptions.ISO`: go-mms transport options for the dial, for example `iso.WithTLSConfig` for MMS over TLS.

### Changed

- Built on go-mms v1.13.0 (was v1.12.0), which adds its own `Authorizer`, `SecurityEvents`, `ServerConn.ID` and `AuthContext`, and ends an association whose callback calls `runtime.Goexit` (go-mms RELEASE.md, v1.13.0).
- `.otfabric/policy.yaml` pins otfabric/engineering policy 1.7; the Docs workflow runs otfabric-policy v1.7.0.

### Documentation

- SECURITY.md: the decision points, what each decides and how it refuses, what an allow grants, the identity kinds (verified, validated, claimed, address), IEC 62351-4 and -6.
- OBSERVABILITY.md: security events, their stages and keys; `runtime.Goexit` handling. ERRORS.md: authorization refusals and `ErrDecisionEnded`. KNOWN_LIMITATIONS.md: what `Authorize` does not decide, LCB ownership, client report acceptance, no decision per GOOSE or SV frame. API.md and docs/api: the new identifiers.

### Testing

- A refuse-all sweep over every control service and control model, every variable FC and control block service, and every other MMS request (directories, data sets, journals, files, Identify); the refusal forms; an MMS Authorizer asked first; the classification of every variable and MMS request.
- A panicking, a `runtime.Goexit` and a late-allowing Authorizer (after `Close`) never grant; a panicking observer changes no outcome; `AllocsPerRun` budgets for the unset decision, observation and variable read.
- `runtime.Goexit` in every `ControlHandler` callback (OnSelect, OnOperate, CheckInterlock, CheckSynchro, OnCancel, OnExecute, time activated OnOperate), `OnConnect`, a callback before Serve's end, `ReportBuffer.Append` and `After` (panic and Goexit), the report and log integrity loops, the GOOSE handler and publisher, the SV supervision, the layer-2 demultiplexer and the `rsession` reader; guarded clocks and report buffers.
- The facts of control refusals the server decides itself (a write of SBO, a malformed Oper), of a time activated operate refused at operTm, and of a CommandTermination whose write failed; an allowed control block write is carried out; a report engine loop that ends after the engine stopped, or whose configuration was replaced, is not started again; an operate a Cancel ended during the operative tests is refused with abortion-by-cancel.
- End to end on loopback TCP: an allowed and a refused operate with keyed events; `ConnectionEvent.RemoteAddr`; `DialOptions.ISO`.

---

## v1.24.0

**Date:** 2026-11-29
**Previous release:** v1.23.1

Control reports keep their order against the write response with go-mms's report queue, and segmented reports of several report control blocks reassemble side by side.

### Breaking

No exported identifier changes; two behaviours do.

- **Segments that do not form one report are dropped.** When the segments of a report disagree on RptID, DatSet, ConfRev, OptFlds or the width of the inclusion bit string, or a member is in two segments, the report is dropped and counted in `Stats().PartialReportsDropped`. Before, the first segment was delivered on its own, as if it were the report.
- **`MaxSegmentBytes` is the budget of the subscription.** It bounds the buffered segments of all partial reports of a subscription together, not those of one report. A subscription with `RptMatchExact` buffers one report at a time and is not affected.

### Fixed

- **Control reports with `DialOptions.MMS.ReportQueue`.** The LastApplError and the CommandTermination are taken on go-mms's reader, before its report queue (go-mms `Client.SetInformationReportInterceptor`). With a queue they used to go through it: the negative write response of a refused control could reach the caller before the LastApplError sent ahead of it (IEC 61850-8-1 20.11), so the `ControlError` lost its `AddCause`, and a full queue could drop a LastApplError or a CommandTermination, so `OperateWait` waited until its context ended.
- **Interleaved segmented reports.** A subscription keeps one partial report per RptID (at most 64; a 65th drops the oldest). With `RptMatchGlob`, the segments of one report control block used to end the partial report of another, and both reports were dropped.

### Changed

- Built on go-mms v1.12.0 (was v1.11.1) (go-mms RELEASE.md, v1.12.0).

### Documentation

- API.md, SECURITY.md, OBSERVABILITY.md: reassembly per RptID and the shared budget.

### Testing

- A refused and a negatively terminated control with a full go-mms report queue; interleaved segments of two RptIDs; the cap on partial reports; the shared budget; a time limit per RptID; dropped mismatched segments.
- Segments whose values, data references or reason codes do not match their inclusion bit string are dropped; dropping an RptID without a partial report counts nothing.

---

## v1.23.1

**Date:** 2026-11-16
**Previous release:** v1.23.0

No library code changes.

### Changed

- Built on go-mms v1.11.1 (was v1.11.0), go-cotp v1.4.2 (was v1.4.1) and go-tpkt v1.2.2 (was v1.2.1) (go-mms RELEASE.md, v1.11.1; go-cotp RELEASE.md, v1.4.2; go-tpkt RELEASE.md, v1.2.2). With them fewer allocations per COTP data segment and TPKT packet (a segment of at most 8192 octets and a packet of at most 8196 octets reuse the buffer of the previous one, and a TSDU of one segment is returned without a copy); nothing changes on the wire or in the API.
- CI: the documentation check runs docsync v0.4.0 (was v0.3.x).

---

## v1.23.0

**Date:** 2026-11-14
**Previous release:** v1.22.0

Moves to go-mms v1.11.0 (was v1.10.0), which bounds the associations an MMS server holds, recovers the application code it calls on its own goroutines and bounds the TSDUs of `transport/iso`. A `Server` passes its `MaxConnections` to go-mms as that association bound, so every connection `ListenAndServe` serves can still associate. No exported identifier is added, removed or changed.

### Breaking

- **Associations a server holds.** go-mms v1.11.0 bounds the associations of an MMS server, at 100 by default. `NewServer` passes `ServerOptions.MaxConnections` (default 1024) as that bound when `ServerOptions.MMS.MaxAssociations` is zero, so the connections `ListenAndServe` serves associate as before. Connections given to `Server.Serve` count against it too, where they had no bound: with every slot held, the AARQ of one more is answered with AARE rejected-transient, and its `Serve` returns an error that matches go-mms `ErrLimitReached`. To keep v1.22.0's behaviour, set `ServerOptions.MMS.MaxAssociations` to `math.MaxInt`.
- **Application code go-mms calls.** go-mms recovers the application code it calls on its own goroutines, logs it at Error level with its stack (`mms: callback did not return normally`) and goes on. The handlers, providers, `Authenticate` and `Metrics` of a `Server` already ran under go-iec61850's own recovery; what changes is the code go-iec61850 does not wrap, such as a `RawHook` and the callbacks of the `tls.Config` of a `transport/iso` `Listener`, which now close that connection instead of ending the process. To get the old behaviour back, end the process in the callback itself (go-mms RELEASE.md, v1.11.0).
- **PDU and TSDU sizes over `transport/iso`.** A connection carries TSDUs of up to the larger of 65,539 octets and the MMS PDU size plus 64 octets; a longer received TSDU ends the connection. Before, go-cotp's 4 MiB applied. `Dial` sizes the transport from `DialOptions.MMS.MaxPDUSize` (65,000 when zero), so a client keeps any size it sets. A `Listener` carries 65,475 octets, so a server configured with `MMS.MaxPDUSize` above that negotiates 65,475 over it; its reports are still segmented by the configured size (KNOWN_LIMITATIONS.md), so keep `MaxPDUSize` at or below 65,475 there. A server that needs larger PDUs serves a `Transport` of its own over go-cotp (go-mms RELEASE.md, v1.11.0).

### Changed

- **go-mms v1.11.0** (was v1.10.0). Besides the above, a Confirmed-Request larger than the negotiated PDU size is answered from its invokeID alone, and `DialOptions.MMS` takes go-mms's new `ReportQueue` and the ceilings of the `*All` helpers (go-mms RELEASE.md, v1.11.0).
- **`scl/cmd/sclgen` and `scl/cmd/sclparse`** are built on go-iec61850 v1.22.0 (was v1.20.1).
- **Documentation.** SECURITY.md has a row for the association bound; API.md and the `ServerOptions.MaxConnections` doc comment say that it bounds associations too; KNOWN_LIMITATIONS.md names the PDU size of a `Listener`; `docs/api` is regenerated.

### Tests

- `TestServer_MaxConnectionsBoundsAssociations`: with the default options a server holds 101 associations at once, with `MaxConnections` 150 it holds 150, and an `MMS.MaxAssociations` of 2 refuses the third association. The first two cases fail with go-mms v1.11.0 when `MaxConnections` is not passed on.

---

## v1.22.0

**Date:** 2026-11-14
**Previous release:** v1.21.0

Exported identifiers are added; none is removed or changed. New limits bound what a peer, a client or a file can make the library hold or produce, each with a default above what a real substation uses and, where it is a policy, an option that changes it; SECURITY.md lists them with the reason for each default. go-mms moves to v1.10.0, go-cotp to v1.4.1, go-tpkt to v1.2.1.

### Breaking

The defaults below refuse input that this library accepted before. Each names the option that changes it, or says that there is none.

- **Journal reads.** `ReadJournalAll` and `ReadJournalAfterAll` stop at 1,000,000 entries or an estimated 256 MiB of entries (entry IDs, tags and decoded values) with an error that matches `ErrLimitExceeded`, and refuse a page whose last entry is a cursor already used (`JournalLimits.MaxEntries`, `JournalLimits.MaxBytes` in `DialOptions` or `ClientOptions`; a negative value removes a limit).
- **Integrity period.** A non-zero IntgPd below 100 ms written to a BRCB, URCB or LCB, by an MMS client or through `ReportEngine.HandleRCBWrite` or `JournalEngine.HandleLCBWrite`, is refused with object-value-invalid. IntgPd 0 is accepted and the periods of the model (SCL) are not checked (`ServerOptions.MinIntegrityPeriod`; a negative value removes the minimum).
- **SV sample rate.** Enabling an MSVCB (SvEna TRUE or `SVEngine.SetEnabled`) whose SmpRate and SmpMod select more than 96000 samples/s, or more than the rate configured in SCL when that is higher, is refused with object-value-invalid. SmpRate and SmpMod writes are not refused on their own (`SVOptions.MaxSamplesPerSecond`; a negative value removes the bound).
- **ConfRev of a GoCB or MSVCB.** A GoCB DatSet write or an MSVCB change that would take ConfRev past 4294967295 is refused with object-value-invalid and changes nothing, so the control block can still be enabled; before, the write was taken and enabling then failed. No option: ConfRev is INT32U.
- **SCL type depth.** `NewServerModelFromSCL`, the `goose` and `sv` `ControlBlocksFromSCL` and `scl.Flatten` follow at most 64 type references on one path (a DO's DOType, each SDO's DOType, each Struct DA's or BDA's DAType). Beyond it the model is refused with an error that matches `scl.ErrLimitExceeded` (and `ErrLimitExceeded` for the server model), and `scl.Flatten` ends with an `expansion-limit` row (`scl.FlattenOptions.MaxTypeDepth`; the server model and `ControlBlocksFromSCL` use `scl.DefaultMaxTypeDepth`). Report control block instances (one per instance of an indexed ReportControl) now count against `MaxExpandedNodes`, and `scl.Flatten` counts one more node per 256 bytes of a row's path.
- **SV identifiers.** An `svID` or `datSet` longer than 129 octets (VisibleString129, IEC 61850-9-2 Table 14; the new `sv.MaxIDLength`) is refused on decode with `ErrInvalidPDU`, on encode with `ErrInvalidValue` and by `NewPublisher` with `ErrInvalidConfig`. No option.
- **SV subscriber limits.** A zero field of `sv.SubscriberConfig.Limits` takes its `DefaultLimits` value; before, only an all-zero `Limits` took the defaults and a zero field of a partly set one meant no limit. Set a large value for a field that should not bound.
- **R-GOOSE and R-SV SPDU numbers.** A sender that has sent SPDU number 0xffffffff under a key refuses to send more under it: `Transport.Send` fails with an error that matches `ErrLimitExceeded` until a key with another ID is current, and numbering goes on at 0. Rotate keys well before 2^32 SPDUs (about 10 days of an R-SV stream at 4800 SPDUs/s). Unsecured SPDUs still wrap. A receiver compares SPDU numbers as plain 32-bit unsigned values and no longer wraps: a number more than 2^31 below the highest accepted one is old, not ahead, and a sender that wraps under one key is refused until the key changes (or after `Config.ReplayResetAfter` of silence, when set). No option.
- **SGCB components.** NumOfSG, LActTm and ResvTms are read-only (IEC 61850-7-2 Table 36): a write gets object-access-denied. A write of an SGCB component with a value of the wrong type gets type-inconsistent. Both hold also when `EnableSettingGroups` was not called. No option.
- **FC=SE group reads.** A read of an FC=SE FC-group or data object (`LN$SE`, `LN$SE$DO`) without a selected edit group gets a negative response, as attribute reads did (IEC 61850-7-2 16.2.2.5). A read of the bare LN name is answered as before (KNOWN_LIMITATIONS.md). No option.

### Added

- `JournalLimits`, `DefaultMaxJournalEntries`, `DefaultMaxJournalBytes`; `DialOptions.JournalLimits`, `ClientOptions.JournalLimits`.
- `ServerOptions.MinIntegrityPeriod`, `DefaultMinIntegrityPeriod`.
- `SVOptions.MaxSamplesPerSecond`, `DefaultSVMaxSamplesPerSecond`.
- `scl`: `FlattenOptions.MaxTypeDepth`, `DefaultMaxTypeDepth`.
- `sv`: `MaxIDLength`.

### Fixed

- **Select timeout.** A selection keeps the select timeout in force when it was made; a later CF sboTimeout write, by any association, applies to later selections only. Before, the deselect timer and the expiry check could use different values.
- **`OperateWait`** matches a CommandTermination to its operate by the ctlNum its Oper carries when several operates of one control are in flight; a termination without a ctlNum any waiter sent goes to the oldest waiter, as before. `OperateWait` fixes the ctlNum before it sends the operate.
- **Segmented reports.** The `MaxSegmentBytes` estimate counts object identifiers (8 bytes per arc), bit strings and boolean arrays at their decoded size, with 256 bytes per value.
- **Report decoding.** The client's report decoder refuses an inclusion bit string that announces more bits than its octets hold (`*ReportError`).
- **Cached item list.** Callers that share one fetch of a logical device's items each get their own copy.
- **`ReadJournal` and `ReadJournalAfter`** put the client's `IEDName` before the logical device name, as the other services do.
- **GOOSE simulated frames.** A simulated frame that a subscription with `AcceptSimulation` false drops no longer creates a stream, so it takes none of the `MaxStreams` slots.
- **`rsession.Verify`** refuses a key from the `KeyProvider` whose ID differs from the SPDU's, whose ID is 0 or whose material is shorter than `MinKeySize`; the error matches `ErrUnknownKey` and `ErrInvalidKey`.

### Changed

- **`Tree` and `TreeWithOptions`** build the model of each logical device in one pass over its name list, in time linear in the number of names, and return the context's error when it ends while they build.
- **SCL model building.** `NewServerModelFromSCL` finds LNodeTypes by map lookup, and the `goose` and `sv` `ControlBlocksFromSCL` build the lookups of the document once instead of once per access point.
- **SCL validation and index.** `scl/index` and `scl/validate` diagnostics quote document names cut to 256 bytes at a character boundary, as parse diagnostics do. `validate.Datasets` checks FCDA functional constraints in time linear in the type graph, whatever FCs the document names.
- **`l2.Demux`** documents that its per-port queues are bounded by frame count, not by octets.
- **`sclparse detect`** reads at most 1 GiB of the file, the library's default document limit. **`sclgen` check** fails on a checked-in file the generator does not produce.
- **go-mms v1.10.0** (was v1.9.4). For a `Server`, through `ServerOptions.MMS`: server writes are bounded by `WriteTimeout` (default 10 s), the named variable lists peers define are bounded, and one association holds at most 32 open files (`MaxOpenFiles`). The client completes a confirmed request only from its own response (go-mms RELEASE.md, v1.10.0).
- **go-cotp v1.4.1** (was v1.4.0) and **go-tpkt v1.2.1** (was v1.2.0, indirect). A TPKT packet longer than the negotiated TPDU size is refused from its header, before it is read (go-cotp and go-tpkt RELEASE.md).
- **Documentation.** SECURITY.md has rows for the new limits; API.md, ERRORS.md, KNOWN_LIMITATIONS.md, ARCHITECTURE.md, GOOSE.md, SV.md, `scl/README.md` and ADR 0001 (an addendum on the replay window) describe the above.

### Tests

- A test at and past every new limit; regression tests for each fix above, the select timeout and the termination matching among them; linear-cost tests for the tree build, `ControlBlocksFromSCL` per access point and the FCDA check.

---

## v1.21.0

**Date:** 2026-11-14
**Previous release:** v1.20.3

Exported identifiers are added; none is removed or changed. Every new limit has a default above what a real substation sends or holds, and an option that raises it; SECURITY.md lists them all in one table, with the reason for each default. go-mms moves to v1.9.4.

### Breaking

The defaults below refuse or drop input that this library accepted before. Each names the option that raises it.

- **File reads.** `Client.ReadFile` holds at most 256 MiB (`FileLimits.MaxSize`): a file announced larger is refused before it is read, and a server that sends more is stopped. `ReadFile` and `DownloadFile` stop when the server sends more than 64 MiB beyond the size it announced at FileOpen (`FileLimits.SizeTolerance`; a server that announces size 0 is read up to that much) or more than 64 answers in a row without data that announce more (`FileLimits.MaxEmptyChunks`). They close the file on the server and return an error that matches the new `ErrLimitExceeded`. Set the limits in `DialOptions.FileLimits` or `ClientOptions.FileLimits`.
- **Time activated operate.** An Operate whose operTm is more than 24 hours ahead is refused with AddCause time-limit-over and object-access-denied, and the control stays as it was (`ControlHandler.MaxOperDelay`).
- **Connections.** `Server.ListenAndServe` serves at most 1024 connections at once, over all its listeners; a connection accepted beyond that is closed at once, before `OnConnect`, and counted (`ServerOptions.MaxConnections`). Connections given to `Server.Serve` by the caller are not counted.
- **Segmented reports.** A segmented report whose buffered segments grow beyond 64 MiB (as the client estimates them from the decoded values), or whose last segment has not arrived 60 seconds after its first, is dropped and counted (`SubscribeReportOptions.MaxSegmentBytes`, `SubscribeReportOptions.SegmentTimeout`).
- **GOOSE and SV streams.** A `goose` or `sv` subscription supervises at most 4096 streams. While it supervises that many, a frame (an ASDU for SV) of a stream it has not seen is dropped, counted in `Subscription.Counters().StreamsRefused` and reported to `Metrics.FrameDropped` with the new reason `"streams"`; the streams it supervises go on and are never replaced (`SubscriptionConfig.MaxStreams`).
- **SCL documents.** A document larger than 1 GiB (`ParseOptions.MaxBytes`; `ParseFileOpts` checks the file size before it reads) or with elements nested deeper than 1024 levels, skipped content included (`ParseOptions.MaxDepth`), is refused with an error that matches the new `scl.ErrLimitExceeded`. The expansion of the type templates stops at 33,554,432 DO, SDO, DA and BDA instances: `scl.Flatten` then ends with a row of status `expansion-limit`, and `NewServerModelFromSCL` and the `goose` and `sv` `ControlBlocksFromSCL` refuse the document with an error that matches `scl.ErrLimitExceeded` (and `ErrLimitExceeded` for the server model). The options are `scl.FlattenOptions.MaxExpandedNodes`, `ServerModelOptions.MaxExpandedNodes`, `goose.SCLOptions` and `sv.SCLOptions`.
- **Application code that does not return normally.** The library calls application code under a recover where it did not before: on the server `OnConnect`, `OnDisconnect`, the `FileProvider`, `Authenticate`, `Metrics`, a `JournalProvider` set in `MMS`, and the code a variable read or write reaches (report buffers, the `Clock`); on the client `Metrics`; the GOOSE `Handler` and `OnDecodeError`; the SV `OnASDU` and `OnDecodeError`; the `goose` and `sv` subscriber and publisher `Metrics`; `rsession` `OnReject` and the `KeyProvider` on the receive goroutine. A call that does not return normally used to end the process. It is now logged with its stack at error level and counted (`Server.Stats().CallbacksRecovered`, `Subscription.Counters().CallbacksRecovered`, `Subscriber.CallbacksRecovered()`, `rsession` `Stats.CallbacksRecovered`). The request is answered with the service's error: object-access-denied for a variable read or write, a service error for a file or journal service, a rejected association for `Authenticate`; a frame or datagram is dropped, a connection hook or `Metrics` call loses that event. The connection, the subscription, the other associations and the process go on. `ControlHandler` and `SettingGroupHandler` callbacks, recovered before, are now logged with their stack and counted too. For a server built with `NewServer` the `SettingGroupHandler` record is now `iec61850: callback did not return normally` with `callback=SettingGroupHandler.<method>` (it was `iec61850: SettingGroupHandler callback recovered`); `iec61850: OnOverflow callback panicked` is unchanged. Code registered directly on `Server.MMS()` and a `slog.Handler` are called as before.

### Added

- `ErrLimitExceeded`; `FileLimits` with `DefaultMaxFileSize`, `DefaultFileSizeTolerance` and `DefaultMaxEmptyFileChunks`; `DialOptions.FileLimits`, `ClientOptions.FileLimits`.
- **Association end.** `Client.Done` is closed when the association has ended, and `Client.Err` says why: it matches `ErrClosed` and the go-mms error. When the association ends without `Close` (the server concludes or aborts it, or the connection is lost), every report subscription is closed: a consumer ranging over `Reports` stops, a new request or subscription is refused with `ErrClosed`, and `Close` returns without waiting for the server.
- `ReportSubscription.Stats` (`ReportSubscriptionStats`: `ReportsDropped` for a full channel, `PartialReportsDropped`, `CallbacksRecovered` for `OnOverflow`); `SubscribeReportOptions.MaxSegmentBytes` and `SegmentTimeout`, `DefaultMaxSegmentBytes`, `DefaultSegmentTimeout`.
- `ControlHandler.MaxOperDelay`, `DefaultMaxOperDelay`; `Server.CancelTimeActivatedOperate`, which ends a time activated operate that waits for its operTm as a Cancel of its client would (no operate, no termination, the control Unselected) and reports whether one was waiting.
- `ServerOptions.MaxConnections`, `DefaultMaxConnections`; `Server.Stats` (`ServerStats`: `Connections`, `ConnectionsRefused`, `CallbacksRecovered`); `ServerModelOptions.MaxExpandedNodes`.
- `goose` and `sv`: `SubscriptionConfig.MaxStreams`, `DefaultMaxStreams`, `SubscriptionCounters`, `Subscription.Counters`, `Subscriber.CallbacksRecovered`, `SCLOptions`, `ControlBlocksFromSCLWithOptions`.
- `rsession`: `Config.AllowedSenders` (source address prefixes; any other sender is refused before its SPDU is decoded or verified, with `ErrSenderNotAllowed`, and counted in `Stats.NotAllowed`), `Config.SingleSenderPerKey` (one replay window per key whatever the sender address), `Stats.CallbacksRecovered`. Both options are off by default.
- `scl`: `ParseOptions.MaxBytes`, `MaxDepth` and `MaxDiagnosticName`; `DefaultMaxBytes`, `DefaultMaxDepth`, `DefaultMaxDiagnosticName`, `DefaultMaxExpandedNodes`; `ErrLimitExceeded`; `FlattenOptions` and `FlattenWithOptions`, which also returns an `expansion-limit` diagnostic naming the logical node where the expansion stopped.

### Fixed

- **Report subscriptions after the association ended.** `Reports` is closed when the association ends, as its documentation said; before, it stayed open (see Added).
- **`Client.Close` of a client made by `Dial`** gives its Conclude 5 seconds at the most and then closes the connection, so it returns also when the server does not answer, as documented. Before, with a context without deadline, it waited for the server.
- **SCL Header with an encoding label.** A document declared `encoding="utf8"`, `"US-ASCII"` or another label the parser accepts has its Header found: `DocumentMetadata.HasHeader` is true and semantic validation no longer reports it missing.

### Changed

- **`ListenAndServe`** returns after the connection goroutines it started have returned (their `OnDisconnect` included): when its context ends, after `Shutdown`, and after an accept error that is not temporary, which first ends the connections it serves. After a temporary accept error it waits 5 ms, doubling up to 1 s and starting again at 5 ms after a connection, before it accepts again; before, it retried at once.
- **SCL diagnostics.** A name quoted in a diagnostic is cut at 256 bytes, at a character boundary, and ends with "…" (`ParseOptions.MaxDiagnosticName`). With `MaxDiagnostics`, parsing and semantic validation stop adding diagnostics once the list is full; the first ones are kept, as before. `scl.DetectFile` reads a file up to its root element only.
- **Dependencies.** go-cotp v1.4.0 (was v1.3.0) and go-tpkt v1.2.0 (was v1.1.0, indirect). For an MMS connection: a write that times out over TLS ends the connection; a DC, ER, AK, EA or RJ TPDU with octets after its header is refused; a TPKT stream that failed inside a packet stays failed; an operating-system connection timeout is reported as a disconnect (go-cotp and go-tpkt RELEASE.md). Nothing in this library depended on the behaviour that changed.
- **go-mms v1.9.4** (was v1.9.3). Among its changes: the write of a confirmed request keeps its deadline, and a write that fails or is cut by it ends the association; `Server.Shutdown` also ends connections that are still associating; the server's handlers run without the server's lock (go-mms RELEASE.md, v1.9.4).
- **Documentation.** SECURITY.md has one table of every limit (default and reason, option, where it is enforced, test) and deployment guidance for `AllowedSenders`, `SingleSenderPerKey` and SCL files from untrusted sources. API.md, ERRORS.md, OBSERVABILITY.md (counters, the `"streams"` reason, recovered calls), ARCHITECTURE.md (goroutines of the client, `ListenAndServe`), KNOWN_LIMITATIONS.md, GOOSE.md, SV.md, `rsession` and `scl/README.md` describe the above. `go doc . Client` shows the `Client` documentation. `docs/api/` is regenerated.

### Tests

- A test at and past every new limit, with allocation budgets for the file, segment, stream and SCL limits; a test per recovered callback where the callback does not return normally and the server or subscriber goes on serving other requests, associations and streams.
- `internal/leakcheck`: `TestMain` of the root package, `goose`, `sv`, `l2` and `rsession` fails the run when a goroutine started by the tests is left, compared by goroutine identifier. The two tests that compared goroutine counts with a tolerance are replaced by it; the test helpers that left goroutines close what they open.
- Waiting for another goroutine is done with events or `testing/synctest`, not sleeps.
- Fuzz targets assert invariants (round trips, errors only for invalid input, list lengths); new targets for the `l2` demultiplexer, BPF record reader and Linux VLAN tag restore, the GOOSE and SV subscribers, the `rsession` receive path, `scl/index`, `scl/validate` and the server model built from SCL.
- TESTING.md has the lifecycle matrix L1–L16 for the client, server, `goose`, `sv`, `l2` and `rsession` types, each cell a test or n/a with the reason.
- `goose` `BenchmarkDecode` and `BenchmarkSubscriber`; `sv` `BenchmarkAppendFrame` checks the errors of `Decode` and `AppendFrame`.
- The documents are checked with docsync v0.3.2 (was v0.3.1), which dates a release section from the commit that last added its heading.

---

## v1.20.3

**Date:** 2026-11-14
**Previous release:** v1.20.2

No exported identifier is added, removed or changed.

### Fixed

- **Client shutdown.** `Client.Close` closes every report subscription locally first (its `Reports` channel is closed), then disables the RCBs the subscriptions enabled and releases the URCBs they reserved; before, the closing client refused these requests of its own. The remote cleanup ends with `Close`'s context and after 5 seconds at the latest. `ReportSubscription.Close` shuts down locally first and gives its remote cleanup 5 seconds. `Client.Abort` closes the subscriptions locally and sends nothing.
- **`OnOverflow`** runs without the subscription's lock held and may call `Close` on its subscription.
- **Close from a callback.** `goose.Subscription.Close` and `goose.Subscriber.Close` called from a `Handler`, and `rsession.Transport.Close` called from `OnReject`, return without waiting for the goroutine they run on.
- **`sv.Subscriber`.** `Close` ends `Run`, also while `Run` waits for a frame on a transport that delivers none; `Run` returns after its supervision goroutine has ended.
- **`Server.Shutdown`** waits for the connection goroutines of `ListenAndServe` (their `OnDisconnect` included) and may be called from `OnConnect` or `OnDisconnect`; when its context ends first it returns the context's error.
- **Controls.** The ctlVal of an Operate or Cancel after SelectWithValue is compared with the selected one by type and content (every bit of a bit string, every octet, every structure member). A time activated operate that still waits for operTm when its association ends is ended like a Cancel and the object returns to unselected (KNOWN_LIMITATIONS.md). The client keeps LastApplError only for controls it sent a control service to; `ReadLastApplError` gives the same answers for those.
- **Setting groups.** `SettingGroupHandler` callbacks run under a recover, as `ControlHandler` callbacks do: a callback that ends abnormally is logged and refuses the write with object-access-denied.
- **Writes.** A Unicode255 (MMS string) value longer than 255 characters is refused with type-inconsistent, as a VisString255 longer than 255 is.
- **Reports.** Both report decoders (`DecodeReport` and the client's) check that the values that follow the inclusion bit string can hold the members it announces before they size the member lists; a report that does not is a `*ReportError`, as before.
- **Owned results.** `FindPaths` results, the `ListLogicalDevices` results of concurrent callers, the EntryID `MemoryJournalProvider.AddEntry` returns and the entries of its reads are copies the caller owns.
- **SCL.** A GSE `MinTime` or `MaxTime` that is not a number from 0 to 4294967295 ms is a model warning. An SCL value outside the range of its basic type (integers by their bit size, FLOAT32) is a model warning and the attribute keeps the default value of its type. Data set validation (`scl/validate`) checks the FC of an FCDA with a cost linear in the size of the type graph, with the same results.

### Changed

- Documentation: what `OverflowBlock` holds up (every confirmed service of the association while the queue is full), that the context of `SubscribeReport` is the lifetime of the subscription, the environment of the SV benchmark figures in SV.md (observed, not a guarantee), and `Private` elements of SCL (their content is not kept; KNOWN_LIMITATIONS.md said it was).
- The release workflow builds `sclparse` after `sclgen`.

### Tests

- Regression tests for each fix above; the lifecycle tests use `testing/synctest` or events, no sleeps.

---

## v1.20.2

**Date:** 2026-11-14
**Previous release:** v1.20.1

The go-iec61850 library code is unchanged.

### Changed

- go-mms v1.9.3 (was v1.9.2). It bounds counts, indexes and REAL exponents that come from a peer when they are decoded, and `TypeSpec.DefaultValue` returns nil for a type description of more than 1,048,576 values (go-mms RELEASE.md, v1.9.3).
- `sclparse` and `sclgen` are built on go-iec61850 v1.20.1 (were on v1.20.0).

---

## v1.20.1

**Date:** 2026-11-13
**Previous release:** v1.20.0

The go-iec61850 library is unchanged from v1.20.0.

### Changed

- `sclparse` and `sclgen` are built on go-iec61850 v1.20.0 (were v1.19.3).
- **Interop CI** runs the R-GOOSE and R-SV tests (`interop/rsession_test.go`) against go-iec61850's own adapter image `iec61850-interop-otfabric` v1.19.4, pinned by digest, in a step of its own with `IEC61850_PEER_STACK=otfabric`: 24 of 24 subtests pass (session versions 1 and 2, three HMACs, both directions, GOOSE and SV). This is OT Fabric's own stack and not independent evidence; INTEROP.md records it as an exception to ADR-0012.
- The DS-REL docsync exception for v1.20.0 is removed now that v1.20.0 is tagged.

---

## v1.20.0

**Date:** 2026-11-13
**Previous release:** v1.19.4

### Added

- **Sender address of R-GOOSE and R-SV.** `rsession.Transport.RecvFrom` returns each frame with the UDP `address:port` of the SPDU's sender, IPv4 or IPv6 (`Recv` returns the frame only, whose source address `SourceMAC` carries neither the port nor an IPv6 address). It implements the new optional interface `l2.SourceReceiver`. `goose.Frame.From` and `sv.Frame.From` carry that address: `goose.Subscriber.Run` and `sv.Subscriber.Run` use `RecvFrom` when their transport implements it, and `HandleFrameFrom` takes the address from callers that own the receive loop. `From` is zero for layer-2 frames and is not encoded.

### Testing

- `rsession` `TestRecvFromReportsSender`, `TestRecvFromClosedAndCancelled` and `TestSubscribersReportSender`: IPv4 and IPv6 loopback, the transport and the goose and sv subscribers.

---

## v1.19.4

**Date:** 2026-11-12
**Previous release:** v1.19.3

Interop evidence, tests and documentation; the library is unchanged from v1.19.3.

### Changed

- **Interop CI** pins the iec61850-interop v1.6.0 adapter images (were v1.5.0), whose libiec61850 image takes `--transport udp` (R-GOOSE, R-SV through libiec61850's `RSession`). `interop/rsession_test.go` runs six profiles (session versions 1 and 2, each with HMAC-SHA256-80, -128 and -256) against dscsystems and libiec61850 in both directions; what libiec61850 at its pinned revision does not do is a table of expected failures (`rExpectation`) that the subtests assert, not skip. The matrix is in INTEROP.md and COMPATIBILITY.md⁹.
- `sclparse` and `sclgen` are built on go-iec61850 v1.19.3 and go-mms v1.9.2 (were v1.19.1 and v1.9.1).

---

## v1.19.3

**Date:** 2026-11-12
**Previous release:** v1.19.2

### Fixed

- go-mms v1.9.2 (was v1.9.1): a `DialOptions.Dialer` that returns neither a connection nor an error fails `Dial` instead of panicking, and a connection it returns together with an error is closed.

### Documentation

- `DialOptions.Dialer`: the context carries the caller's deadline and cancellation that a custom dialer must honour, and the connection/error contract (policy 1.5, API-R03).

### Testing

- `TestDialDialerNilConnNilError`.
- `rsession` `TestUnsecuredRequiresOptIn` no longer fails when it reads the `OnReject` result between the `Unsecured` counter rising and the hook running.

---

## v1.19.2

**Date:** 2026-11-12
**Previous release:** v1.19.1

### Changed

- `sclparse` and `sclgen` are built on go-iec61850 v1.19.1 (were v1.19.0). The library is unchanged from v1.19.1.

---

## v1.19.1

**Date:** 2026-11-11
**Previous release:** v1.19.0

Fixes, tests, CI and documentation; no API change.

### Fixed

- **Checked integer conversions** in the R-GOOSE/R-SV session codec (`rsession`), the GOOSE fixed-length encoder and the SV publisher: each length and two's-complement field is range-checked where it is converted, so a value that does not fit panics as a bug instead of going out truncated. The wire output is unchanged (exhaustive 16-bit and 32-bit serial-number edge test). A multicast interface index or TTL outside its socket option's range is an error.
- **Server.Close raced requests of open associations**: Close cleared the journal and setting group engine fields that client writes (Close does not end associations) and `SetValue` read, a data race. Close now stops the engines and `JournalEngine` and `SettingGroupEngine` return nil afterwards, as before; `ChangeActiveSettingGroup` after Close still fails.
- **rsession: a Send racing Close** returned the socket's "use of closed network connection" error and counted it in `SendErrors`; it returns `ErrClosed`, as a Send after Close does.

### Tests

- `TestRawTransportCloseAndCancel` skips frames other tests send on the same interface before its receive deadline; it failed when the goose and sv packages ran at the same time as root on `lo`.
- Fuzz targets: `FuzzDecodeSGCB`, `FuzzTimestampRoundTrip`, `FuzzDecodeLastApplError`, `FuzzDecodeMSVCB`, `FuzzServerItemIDs` (the parsers that route a client write), `FuzzSettingGroupWrites` (SGCB writes, bank seeds and activation against a server: ActSG, EditSG and FC=SG stay consistent) and `FuzzMemoryReportBuffer` (the BRCB buffer against a model FIFO).
- Chaos: `TestChaos_BRCBOverflowAcrossReconnect`, `TestChaos_BufTmUnderLoad`, `TestChaos_ControlChecksHostileOper`, `rsession` `TestChaos_ForgedReplayedSPDUsKeyRotation`; lifecycle: `TestServerClose_ConcurrentWithRequests`, `rsession` `TestTransport_CloseContract`. See TESTING.md.

### Changed

- **Built on go-mms v1.9.1** (was v1.9.0): range-checked integer conversions in the PDU codec and the session Reject reason, and the go-mms CI and robustness fixes. See the go-mms v1.9.1 notes.
- **CI**: the shared go-ci and docs-check workflows at otfabric/.github v3.6.0 (were v3.3.1 and v3.5.0), the tag the Release workflow already uses; their inputs are unchanged. otfabric-policy v1.5.0 (was v1.4.2) and golangci-lint v2.15.0 in CI instead of the shared default v2.1.6, as in go-mms. `make fuzz` discovers every fuzz target, as the fuzz workflow does; it used to miss the `sv` targets.
- **Interop CI** pins the iec61850-interop v1.5.0 adapter images (were v1.4.0): adapter contract 1.4, with R-GOOSE and R-SV (`--transport udp`) in the dscsystems image. `interop/rsession_test.go` now runs against it in CI and passes, so R-GOOSE/R-SV interop with dscsystems is ✓ in COMPATIBILITY.md and FEATURE-STATUS.
- **sclparse and sclgen** build on go-iec61850 v1.19.0 and go-mms v1.9.0 (were v1.17.0 and v1.8.0).

---

## v1.19.0

**Date:** 2026-11-11
**Previous release:** v1.18.0

Built on go-mms v1.9.0 (was v1.8.0). The go-iec61850 code is the same as v1.18.0.

### Changed

- **Built on go-mms v1.9.0**: the client enforces the negotiated number of outstanding requests and the data structure nesting level (ISO 9506-2 clause 8.2). See the go-mms v1.9.0 notes.

---

## v1.18.0

**Date:** 2026-11-11
**Previous release:** v1.17.1

Six features in one release: R-GOOSE and R-SV over UDP/IP with authenticated SPDUs (IEC TR 61850-90-5); setting group value banks (IEC 61850-7-2 §16); BufTm and a pluggable BRCB buffer for the report engine (§17.2.2.9, §17.2.3.2.2.8); the control check conditions, interlocking and synchrocheck, with CILO and RSYN bindings and an opt-in process response (§20); compound writes of every writable FC; and an injectable clock that carries an honest TimeQuality. The API is additive. Behaviour changes that dependants should check are listed under Changed: the default TimeQuality is now "not synchronised", reports leave without the fixed 100 ms delay, and clients must register report handlers before they enable an RCB.

### Added

#### R-GOOSE and R-SV

- **Package `rsession`**: the session protocol of IEC TR 61850-90-5 for routable GOOSE and SV (R-GOOSE, R-SV), unicast and multicast, UDP port 102 by default. `rsession.Transport` implements the layer-2 `Transport` of `goose` and `sv`, so their publishers and subscribers run over UDP unchanged. Protocol versions 1 and 2 are received; 2 is sent by default.
- **Authentication**: HMAC-SHA256 truncated to 80, 128 or 256 bits over every SPDU, with keys from a `KeyProvider` interface (`KeyRing` is a static provider that supports key changes). Secured by default: `Open` needs a key provider unless `Insecure` is set, and a receiver refuses unsecured, unknown-key, tampered and replayed SPDUs (64-entry window per sender and key), counting them in `Stats` and reporting them to `OnReject`.
- `rsession.Encode`, `Decode` and `Verify` for single SPDUs; fuzz targets `FuzzDecode` and `FuzzVerify`.
- [ADR 0001](docs/adr/0001-routable-goose-sv.md): the wire layout, the references it follows (IEC TR 61850-90-5 and IEC 62351-6 were not available; the layout follows libiec61850, Wireshark and dscsystems where they agree) and the scope.

#### Setting group value banks (IEC 61850-7-2 §16, 8-1 §16)

- **One value bank per setting group.** This closes the "no per-group value banks" limitation of v1.17. The server keeps a value for every FC=SG and FC=SE leaf of the logical device in each group. FC=SG reads give the active group. SelectActiveSG loads the selected group into FC=SG (and sets ActSG and LActTm). SelectEditSG copies the group into the edit buffer, FC=SE, which SetEditSGValue writes. ConfirmEditSGValues copies FC=SE into the group, and into FC=SG when that group is active. SelectEditSG 0, ResvTms expiry and loss of the association discard the edit. The edit reservation per association is as in v1.17.
- **Banks from SCL.** `SettingControl numOfSGs` gives the number of groups. Each DAI `Val sGroup="n"` is that group's value (IEC 61850-6 9.5.4.4). A group without one takes the `Val` without `sGroup`, else the DA's value. An `sGroup` above `numOfSGs` is a model warning. The active group's value becomes the attribute's initial value.
- `SettingGroupEngine.SettingKeys`, `SettingGroupValue` and `SetSettingGroupValue` read and seed the banks, for example to restore persisted groups at startup. Seeding the active group changes FC=SG.
- When the active group's values change (SelectActiveSG, or ConfirmEditSGValues of the active group), the change goes through `Server.SetValue`: data change reports, logs and GOOSE follow.

#### BufTm and the BRCB buffer (IEC 61850-7-2 §17.2.2.9, §17.2.3.2.2.8)

- `ReportBuffer`, the interface of a BRCB buffer: append with discard of the oldest entries, the entries after an EntryID, get, oldest, newest, remove, purge. `ReportEntry` is one entry; `ReportEntry.EncodedSize` gives its size.
- `MemoryReportBuffer`, the default buffer (`NewMemoryReportBuffer(maxEntries, maxBytes)`, `SetLimits`, `Limits`, `Bytes`, `Entries`). It is bounded by entries (default 1000) and, optionally, by encoded size. When unsent entries are discarded, BufOvfl=TRUE is set in the next report (§17.2.3.2.2.8).
- `ServerOptions.NewReportBuffer` installs a buffer per BRCB. A buffer that already holds entries at `EnableReports` is continued: EntryIDs follow its newest entry, resync to its entries works, and its GI entries are not replayed. No persistent implementation ships (KNOWN_LIMITATIONS.md).

#### Control checks and process response (IEC 61850-7-2 §20, IEC 61850-7-4)

- **Interlocking check** (§20.2.1, §20.5.2.7): `ControlHandler.CheckInterlock` and the CILO binding `ControlHandler.Interlocking` ("CILO1" or "LD/CILO1"). It is an operative test: it runs at SelectWithValue and at Operate when the request's Check has interlock-check. With a CILO, a close (ctlVal TRUE) needs `EnaCls.stVal` TRUE and an open `EnaOpn.stVal` TRUE (7-4 CILO). A refusal carries AddCause blocked-by-interlocking (10) in the LastApplError and gets object-access-denied.
- **Synchrocheck** (§20.2.1 dynamic test, Table 54): `ControlHandler.CheckSynchro`, the RSYN binding `ControlHandler.Synchrocheck` and `ControlHandler.SynchroTimeout`. It runs at Operate only, after the operative tests, when Check has synchrocheck. The RSYN binding waits up to SynchroTimeout for `Rel.stVal` TRUE (7-4 RSYN); otherwise the Operate is refused with AddCause blocked-by-synchrocheck (11).
- A check refusal keeps another AddCause the callback gives in a `*ControlError`. A time activated operate runs its checks at operTm; a failed check ends it with a negative termination (LastApplError, then the Oper). The owner's Cancel while its synchrocheck waits is accepted, and the operate ends with abortion-by-cancel (15). During the tests, Oper and SBOw get command-already-in-execution and another client's Cancel locked-by-other-client (Table 47). A check whose Check bit is clear, or that the registration does not supply, is not run (§20.5.2.7).
- **`ProcessResponse`** (`ControlHandler.Process`, opt-in, default operate only):
  - `TravelTime`: a DPC's stVal shows intermediate-state (00) until the end position. With enhanced security the CommandTermination is positive when the end position is reached and negative (time-limit-over) when CF operTimeout comes first (§20.3.3 d); with normal security the Operate response does not wait.
  - `OpCnt`: an INS operation counter.
  - `PositionReached`: refuses an operate to the current position with AddCause position-reached (Table 54).
- `RegisterControl` refuses a CILO, RSYN or operation counter the model does not have, with `ErrInvalidArgument`.

#### Clock and TimeQuality

- `Clock` interface (`Now`, `Quality`), the default `SystemClock` and `ClockWithQuality(func() TimeQuality)`, the hook for a synchronisation-status source (chrony, ptp4l, the kernel NTP state); the library has no OS integration. See API.md "Clock".
- `ServerOptions.Clock` stamps the `t` the default operate writes (also at the end of a `ProcessResponse` travel), report TimeStamp and BRCB TimeOfEntry, journal entry times (value writes and integrity), SGCB LActTm, GOOSE T and SV refrTm.
- `ClientOptions.Clock` and `DialOptions.Clock` stamp the T of Operate, SelectWithValue and Cancel; `OperateParams.TQuality` / `CancelParams.TQuality` still override the quality per call.
- `goose.PublisherConfig.Clock` and `sv.PublisherConfig.Clock` stamp T / refrTm; `Now` keeps pacing the frames. `sv.PublisherConfig.TimeQuality` and `sv.DefaultTimeQuality` (0x2a).
- Timers (sboTimeout, operTm wait, operTimeout, IntgPd, BufTm, ResvTms, reservation release) stay on the monotonic clock and never call the `Clock`, so a wall-clock step does not fire or stretch them; `TestSpec_7_2_ClockStepKeepsTimers` checks it.

### Changed

- **Default TimeQuality is "not synchronised".** With no `Clock` set, `SystemClock` sends the TimeQuality octet 0x2a (ClockNotSynchronized, 10 bits of accuracy), as GOOSE already did: the client's control T (was 0x0a, synchronised), the default operate's `t` and LActTm (were 0x0a), the `t` at the end of a `ProcessResponse` travel, and SV refrTm (was 0x00). The times are the same host time as before. Set a `Clock` that reports synchronised when the host is.
- A non-zero `GOOSEOptions.TimeQuality` now overrides the quality of `ServerOptions.Clock`; zero takes the clock's quality (the default `SystemClock` gives the same 0x2a as before).
- **Reports leave without a fixed delay.** The server no longer waits about 100 ms before the first report after a quiet period. A report to an association that has a request in progress waits until that request's response is sent (at most 5 s), so the response to RptEna=TRUE or GI=TRUE still comes first. This holds for connections served by `Server.Serve` and `Server.ListenAndServe`. The standard does not require this order; libiec61850 and the other peers drop a report that arrives before the response.
- **Clients must register their report handler before they enable an RCB.** A BRCB now sends its buffered entries right after the RptEna response. `Client.SubscribeReport` with `AutoEnable` now registers the subscription before it writes RptEna. Before, a replayed report could be lost when it arrived before the subscription was registered; the 100 ms delay usually hid this.
- `Server.ListenAndServe` serves every connection through `Server.Serve`, also without `OnConnect`/`OnDisconnect` hooks, and retries temporary accept errors as go-mms does. RCBs and control selections of a lost association are therefore released at once.
- BufTm (IEC 61850-7-2 §17.2.2.9) runs as the standard describes. The first internal notification starts the buffer time, and changes of other members within it join one report. A second change of a member already in the pending report sends that report at once and starts the next. BufTm 0 sends one report per notification. Integrity and GI reports are not delayed; the pending report is queued before them. TimeOfEntry is the time of the first notification (§17.2.2.16). This replaces the v1.17 aggregation, which ran on the wall clock only.
- `SetRCBBufMax` keeps the byte limit of the buffer and returns false for an RCB whose buffer is not a `MemoryReportBuffer`.
- A control leaves execution before its CommandTermination is sent, so a client that acts on the termination finds the control free. Before, a select sent straight after `OperateWait` could get command-already-in-execution.
- A DA with `fc="SE"` and no `fc="SG"` twin gets one in the server model, since `fc="SE"` implies `fc="SG"` (IEC 61850-6 Table 47). Before, such a setting (common in ABB CID files) had no FC=SG attribute to read its active value.
- A DAI without an FC sets the attributes of that name under every FC, so both SG and SE twins get it. Before, only the first one did.
- A `SettingGroupHandler` callback runs before the bank operation. Values that `OnActiveSGChanged` sets on FC=SG, or `OnEditSGSelected` sets on FC=SE, win over the bank and are kept in it. Applications that kept their own group values (as the v1.17 demo IED did) keep working. They can drop that code and give the values in SCL or through `SetSettingGroupValue`.
- The demo IED (`examples/internal/demoied`) takes its two PTOC1.StrVal groups from `Val sGroup` in `demo.icd`, with no handler code.

### Fixed

- A client write of a constructed data attribute of a writable FC (SE, CF, DC, SP, SV, BL and the others clients may write; for example `LN$CF$DO$cmp`), and SetEditSGValue of a constructed attribute (an FCDA such as `StrVal.setMag`), sets its leaves. Before, the structure was stored under its own key, while reads of the structure and of its leaves come from the leaves, so the write was lost. CO control services (Oper, SBOw, Cancel) are unchanged.
- Such a write is checked leaf by leaf before anything is stored, as a leaf write is: an enumeration value outside its EnumType answers object-value-invalid, and the write guard (for example the `ctlModel` of a registered control) applies to every leaf. A refused leaf refuses the whole write.
- Each leaf is stored and then notified under its own key, so data change reports, GOOSE, SV and logs follow a constructed write. Before, the notification carried the compound key, which no data set member matches. A write that changes several leaves of one data set member gives one report per changed leaf, also within BufTm (see KNOWN_LIMITATIONS.md).

### Tests

- Setting groups: `TestSpec_*` per SGCB service on an authored fixture (`testdata/setting-groups.cid`, MIT), a chaos test of concurrent select, edit, confirm and cancel, and unit tests of the SCL value handling.
- BufTm: `TestSpec_7_2_17_2_2_9_*`, `TestSpec_7_2_17_2_2_12_IntegrityNotDelayedByBufTm`, `TestSpec_7_2_17_2_2_13_GIAfterPendingEvents`, `TestSpec_8_1_17_1_2_BufTmChangeDropsPendingReport` and `TestSpec_7_2_17_2_3_2_2_5_BufTmReportSegmented` run the BufTm rules on an injected clock.
- BRCB buffer: `TestSpec_7_2_17_2_3_2_2_8_ByteLimitSetsBufOvfl`, buffer unit tests, adoption of a pre-filled buffer, and a buffer that cannot store an entry.
- Chaos and race tests with goroutine-leak checks: concurrent changes, GI and enable/disable against a short BufTm and a bounded buffer; an association dropping while a report waits for a response; `TestChaos_ControlChecks`.
- Interop with the pinned iec61850-interop images passes (libiec61850, iec61850bean, dscsystems, iec61850-rust, cB-Sigma). The go-to-go BRCB replay tests in `interop/` failed intermittently without the client fix above.

### Known limitations and not included

- No pinned iec61850-interop adapter sends Check bits, so the control checks are verified in-process only (`TestSpec_*` in `control_checks_test.go`, `TestChaos_ControlChecks`).
- Layer-2 IEC 62351-6 authentication (Reserved 1/2 and the extension field) is deferred until IEC 62351-6 is available; see KNOWN_LIMITATIONS.md.
- AES-GMAC, AES-GCM encryption and IEC 62351-9 key distribution.
- Interop: no independent R-GOOSE/R-SV peer has been tested yet.

---

## v1.17.1

**Date:** 2026-11-11
**Previous release:** v1.17.0

### Changed

- The bundled command-line tools (`sclparse`, `sclgen`) are built on v1.17.0; they were on v1.15.1. They now apply the v1.17.0 SCL checks: XSD keys, required attributes, FCDA resolution, address formats and ranges, and the `Flatten` status rows. Library code is the same as v1.17.0.

---

## v1.17.0

**Date:** 2026-11-11
**Previous release:** v1.16.2

Spec review against IEC 61850-7-2:2010, 7-3:2010, 8-1:2011, 9-2:2011 and 6 Ed2 (and the 2003 Edition 1 texts where they differ). The API is additive; many server and client behaviours change to what the standard requires, and each is listed under **Changed** with its clause. Interop with the pinned iec61850-interop images (libiec61850, iec61850bean, dscsystems, iec61850-rust, cB-Sigma) passes; `TestTSAPGate_ConfiguredSelector` now retries its upstream dial instead of failing on a Docker port-forward race.

### Changed

- **Built on go-mms v1.8.0** (was v1.7.2): the MMS spec review. It covers association refusal, negotiation and orderly release; Reject for unsupported or malformed requests; full BER on receive; and single-precision `NewFloat`. See the go-mms v1.8.0 notes.

**Reporting (IEC 61850-7-2 §17.2, 8-1 §17.2)**

- Report control blocks are owned per association: an RCB enabled or reserved by one client is temporarily-unavailable to the others and released when that association ends. Reports go only to the owner, in order, through a per-association queue (§17.2.4.4/5).
- SqNum starts at 0 and wraps at INT8U (URCB) or INT16U (BRCB).
- ConfRev, SqNum and TimeOfEntry are read-only; a write to the whole RCB structure is denied; an unknown component gives object-non-existent; attributes that may not change while RptEna=TRUE are refused, not stored. Write refusals use the 8-1 §8.1.3.4.4.2 codes.
- A GI on a disabled RCB fails. URCB OptFlds bits without URCB meaning are masked.
- BRCBs buffer while disabled; GI reports are not buffered; BufOvfl is set only when unsent entries are discarded; EntryID is kept on disable, an EntryID not in the buffer gives object-value-invalid, and replay keeps each entry's TimeOfEntry.
- Indexed ReportControl instances are `<name>01..<name>NN` (IEC 61850-6 §9.3.8, default indexed=true): `urcb` becomes `urcb01`, libiec61850-style `urcb01` becomes `urcb0101`.
- The reason for inclusion follows the per-attribute trigger options of the model.
- Client `SetReportControlBlock` writes in the 8-1 §17.1.2 order (RptEna last when enabling, first when disabling).

**Logging (7-2 §17.3, 8-1 §17.3)**

- `LogValueWrite` journals only writes that match an enabled LCB's data set and TrgOps; ReadJournal on an unknown journal is object-non-existent; zero time bounds mean the whole BinaryTime range.

**Control (7-2 §20 Table 47, 8-1 §20)**

- Server state machine per Table 47: services during execution or before operTm get command-already-in-execution (12); a re-select while Ready gets object-already-selected (19); Cancel by another client gets locked-by-other-client (27); parameters differing from the SBOw (ctlVal, ctlNum, origin, Test, Check) get inconsistent-parameters (26) and release the selection.
- TimeActivatedOperate waits for operTm; CF sboTimeout, sboClass (operate-many) and operTimeout take effect; an SBO-normal Select calls `OnSelect`; a lost association releases its selections.
- A control write without `RegisterControl`, a write to SBO or to a single Oper/SBOw/Cancel member, and a client write of a registered control's CF ctlModel are object-access-denied. Refusals use the 8-1 Table 87 codes (as libiec61850: 12/19/27 temporarily-unavailable, other refusals object-access-denied, malformed type-inconsistent).
- The Oper/SBOw/Cancel decoder is strict (member count and types); a Cancel that carries a trailing Check (models reusing the Oper type) is accepted.
- The default operate writes ctlVal only when it fits stVal (BOOLEAN to Dbpos for a DPC) and updates t, ctlNum, origin and stSeld.
- LastApplError.Error is 1, 2 or 3 per 8-1 §20.11. A granted SBO read returns `LD/LN$CO$DO`, as libiec61850 servers do. `ControlRequest.Operation` is `"cancel"` for a Cancel.
- Client: SelectWithValue followed by Operate or Cancel reuses the ctlNum; operTm (all zero when immediate) is sent when the server's type has it; Cancel carries Test, and Check when the server's Cancel type has one; a LastApplError is matched by ctlNum.

**Server data, setting groups, data sets, types**

- Write refusals carry the DataAccessError of 8-1 Table 23 (type-inconsistent, object-value-invalid, object-access-denied) instead of temporarily-unavailable; structure writes are type-checked; enum values are range-checked.
- `Tcmd` maps to BIT STRING(2), not INT8 (8-1 §8.1.2.3).
- SGCB: the edit reservation belongs to one association (ResvTms, released on association loss); FC=SE access without an edit group is temporarily-unavailable; the member is `NumOfSG` (8-1 Table 60).
- Control blocks are no longer listed as data objects; the LN variable lists FCs in 8-1 Figure 4 order.
- `CreateDataSet` and `ParseRefStrict` check names and lengths (7-2 §22.2, Table 4); `DecodeQuality` accepts short bit strings (8-1 §8.2).

**GOOSE and SV (8-1 §18, Annex A; 9-2)**

- The GOOSE subscriber recognises a publisher restart by a newer `T` (`EventRestart`); `SetEnabled(true)` restarts stNum at 1.
- `NewPublisher` rejects a non-multicast destination, over-long GoCBRef/GoID, MaxTime ≥ 60 s and a TimeAllowedToLive not above MaxTime; `MaxPayload` is 1499; the default TimeQuality is 0x2a (not synchronised).
- A GoCB with an unconfigured or unicast MAC is left disabled with NdsCom TRUE instead of failing `EnableGOOSE`; GoEna is refused while ConfRev is 0; every DatSet write increments ConfRev (and MSVCB ConfRev on MsvID/SmpRate/SmpMod/OptFlds changes); DatSet is stored qualified.
- GSE/SMV addresses without APPID use 0x0000/0x4000; VLAN priority defaults to 4. A unicast SampledValueControl (USVCB) is skipped with a warning.
- The SV subscriber resyncs on an smpCnt reset (`EventResync`); reserved smpSynch values are rejected; SV has the per-stream simulation switch of GOOSE.

**SCL (IEC 61850-6 Ed2, SCL 2007B schemas)**

- New errors: missing required attributes in LN0/DataSet/FCDA/ReportControl/GSEControl/SampledValueControl, `lnclass-mismatch`, XSD uniqueness (`duplicate-name`; a duplicate DataSet is an error), `missing-type`, zero smpRate/nofASDU. New warnings: address formats and ranges (`validate.Addresses`), unresolved FCDA paths and FC mismatches. `Flatten` reports unresolved and cyclic types with a Status row.

### Added

- Log control blocks (FC LG) with the 8-1 Table 65 attributes and write rules, built from SCL LogControl; journal entries carry ReasonCode.
- `OperateParams.CtlNumSet`, `CancelParams.CtlNumSet`, `CancelParams.Test`, `TQuality`; `DPCCtlVal`, `DbposValue`; `Client.WriteDataSet` (SetDataSetValues); association-scoped `@name` data sets; `Client.CancelEditSG`; `SettingGroupInfo.LActTm`; write-refusal sentinels `ErrWriteAccessDenied`, `ErrWriteTemporarilyUnavailable`, `ErrWriteTypeInconsistent`, `ErrWriteValueInvalid`, `ErrWriteHardwareFault`; `TimeAccuracyUnspecified`, `TimeQuality.IsValid`, `Ref.ValidateStrict`.
- GOOSE fixed-length encoding (Annex A.3) for decode and for `FixedOffs=TRUE` GoCBs: `goose.EncodePDUFixedLength`, `EncodeFixedLength`; `PublisherConfig.TimeQuality/FixedOffs/MemberTypes`, `GOOSEOptions.TimeQuality`.
- `sv.EventResync`, `sv.ResyncAfter`, `Stats.Resyncs`, `sv.ReservedSmpSynch`; `validate.Addresses`, `validate.Options.SkipAddresses`.

### Deprecated

- `Client.ReadLastApplError` (LastApplError is a transient VMD variable; use `ControlError.LastApplError`) and `DpCtlVal` (a DPC ctlVal is BOOLEAN; use `DPCCtlVal`).

### Tests

- `TestSpec_*` tests named after their clause for reporting, logging, control, setting groups, data sets, types, GOOSE, SV and SCL, with byte vectors for wire formats.
- Chaos and race tests with goroutine-leak checks: URCB reservation races, disconnect during reporting, replay racing live reports, six clients racing a control, LCB chaos.
- New fuzz targets `FuzzAssembleSegments`, `FuzzDecodeRCB`, `FuzzDecodeControlRequest`, `FuzzEncodeFixedLength`.
- Assertions that contradicted the standard were rewritten, each citing the clause in its commit.

### Notes

- The SCL corpus manifest (recorded with sclparse v1.13.1) needs regenerating with this release: `multi_substation-S1IED1.icd` (GSEControl written `Name=`) and libiec61850's `demos-beagle_demo.icd`/`.iid` (LN FSCC with an FSCH LNodeType) now get one genuine error each.

---

## v1.16.2

**Date:** 2026-11-10
**Previous release:** v1.16.1

### Changed

- **Built on go-mms v1.7.2** (was v1.7.1). A TimeOfDay (BinaryTime) whose millisecond field is one day or more now decodes instead of failing the whole PDU: ISO 9506-2:2003 §7.5.1 only requires bits 28–31 to be zero, so a 4-octet value keeps the field as is (up to 2^28−1 ms, a deadline past midnight) and a 6-octet value carries it into the following days. A field with bits 28–31 set is rejected (otfabric/go-mms#30). This applies to BinaryTime data attributes and to report and log entry times (TimeOfEntry, EntryTime). `mms.NewBinaryTime` now also sends 0 to 2^28−1 in the 4-octet form and instants after 2163-06-05 on the last day the form carries.

---

## v1.16.1

**Date:** 2026-11-10
**Previous release:** v1.16.0

### Fixed

- **SCL: an address written `<P type="IP" xsi:type="tP_IP">` keeps its type.** encoding/xml binds an attribute named `type` whatever its namespace, so the `xsi:type` after `type`, the order ABB's tools write, replaced the address type with `tP_IP`: the IP addresses, subnets, gateways, OSI selectors and GOOSE and SV MAC addresses of such files were lost (every anonymized ABB CID in `scl/testdata/abb` was affected). Attributes of the XML Schema instance namespace are now left out before binding; no binding reads one.
- **SCL: an optional boolean attribute whose schema default is true reads true when absent.** The bindings had no way to tell an absent attribute from false, so a file that leaves out the default read `gi` of TrgOps, `bufOvfl` of OptFields, `multicast` of an SMV control block and `modify` of ConfDataSet as false. The generator now emits these attributes as `*bool` and the converters apply the default (`default="true"` in the schemas).
- **SCL: an Edition 1 (schema 1.7) report control block allows general interrogation.** The 2003 schema's TrgOps has no `gi` attribute, so GI was always false; the 2007 schemas added `gi` with default true, which an Edition 1 file cannot turn off.

### Changed

- `make scl-generate` and `make scl-check-generate` run the generator of the checkout (`scl/internal/genir`) instead of the one of the released library that the nested `sclgen` module pins, so the check compares the bindings with the generator in the same commit.

### Tests

- `TestXSITypeAfterType` and `TestABBAddresses` (every ABB fixture keeps a valid IP address), `TestDefaultTrueAttributes`, `TestEdition1GI`, `TestEmitAttrField_DefaultTrueBoolean`. Found by the demo set of otfabric/iec61850-explorer.

---

## v1.16.0

**Date:** 2026-11-10
**Previous release:** v1.15.2

### Added

- `DecodeReport(values []*mms.Value) (*ReportIndication, error)` decodes the access results of an InformationReport that carries an IEC 61850 report, for reports not received through a subscription: those of a capture decoded with go-mms `mms.DecodeTSDU`, as the trace analysis of otfabric/iec61850-explorer does. It is strict: a missing or nil value, a field of the wrong MMS type and values left over after the last member are a `*ReportError`. A `Client` decoding the reports it subscribed to is unchanged.

### Tests

- `TestDecodeReportRoundTrip` decodes what the server's report engine encodes, for every optional field, and checks it against the client's decoder; `TestDecodeReportErrors` covers every field missing, nil or of the wrong type, and values left over. `FuzzDecodeReport` (4.6 million inputs locally, no failure) is in `make fuzz`.

---

## v1.15.2

**Date:** 2026-11-09
**Previous release:** v1.15.1

### Changed

- The bundled command-line tools (`sclparse`, `sclgen`) are built on v1.15.1 (they were on v1.15.0). Neither links go-mms, so their behaviour is the same as in v1.15.1. Library code is the same as v1.15.1.

---

## v1.15.1

**Date:** 2026-11-09
**Previous release:** v1.15.0

### Fixed

- go-mms v1.7.1 (was v1.4.0): `Client.Close` is bounded by its context. Against a peer that stopped reading, such as after a corrupted or hostile byte stream, `Close` could block until the connection failed (otfabric/go-mms#34). The client also closes the connection as soon as the MMS reader stops.
- Through go-mms v1.7.0: a GetVariableAccessAttributes response that encodes the optional `address` as a primitive (`0x81`, as some servers send it) is now accepted; before, `Client.GetVariableType` failed with "expected typeSpecification".

### Added

- go-mms v1.5.0 to v1.7.0 add `mms.DialOptions.AllowedServices`, reachable through `DialOptions.MMS`, and passive decoding (`mms.DecodeTSDU`, `mms.DecodePDU`). The go-iec61850 API is unchanged.

### Tests

- `TestChaosDialerByteFaults` tears down with `Close`, which must return within its context; it used `Abort` to avoid the go-mms v1.4.0 behaviour.

### Changed

- The bundled command-line tools (`sclparse`, `sclgen`) are built on v1.15.0 (they were on v1.13.0). `sclparse` now carries the v1.14.0 SCL change: every `Val` of an attribute is kept with its setting group, so `sclparse dump-json` writes `Vals` (value and `SGroup`) besides `Val`. Apart from the go-mms version, library code is the same as v1.15.0.

---

## v1.15.0

**Date:** 2026-11-09
**Previous release:** v1.14.0

### Added

- `DialOptions.Dialer` sets the function that opens the TCP connection of `Dial` (passed to go-mms `iso.WithDialer`), for a destination allowlist checked against the resolved IP, a proxy, custom socket options or an in-memory transport. It is called once per attempt; its error is wrapped, so `errors.Is` matches it. Nil keeps the default `net.Dialer`.

---

## v1.14.0

**Date:** 2026-11-09
**Previous release:** v1.13.1

### Added

- `scl.DAI`, `scl.DA` and `scl.BDA` have `Vals []scl.Value`: every `Val` element in document order, with its setting group (`sGroup`, IEC 61850-6) for a setting. Before, only the first value was kept (`Val`, unchanged), so the values of the other setting groups were lost.

### Changed

- `scl.Generate` writes every value of `Vals` with its `sGroup`, or `Val` when a model built in code sets only that. An attribute without a value is now written without an empty `Val` element.

---

## v1.13.1

**Date:** 2026-11-09
**Previous release:** v1.13.0

### Changed

- The bundled command-line tools (`sclparse`, `sclgen`) are built on v1.13.0. Library code is the same as v1.13.0.
- `sclparse --assume-namespace` (global flag) reads an SCL file whose root element declares no namespace as the IEC 61850-6 namespace, with a `namespace-assumed` warning (`ParseOptions.AssumeSCLNamespace`). Without it such a file is still refused with exit code 3. It applies to every subcommand that parses the file; `detect` reports what the file declares.
- `sclparse inspect` takes the schema version from the parse result instead of detecting it separately.

---

## v1.13.0

**Date:** 2026-11-09
**Previous release:** v1.12.1

### Added

- `scl.ParseOptions.AssumeSCLNamespace` parses an `SCL` root element without a namespace as if it declared the IEC 61850-6 namespace, with a `namespace-assumed` warning; without version attributes the document is read as schema 1.7. Some tools write such files and other stacks accept them. By default they are still refused, as the schema requires the namespace; a root in another namespace is refused either way.

---

## v1.12.1

**Date:** 2026-11-09
**Previous release:** v1.12.0

### Changed

- The bundled command-line tools (`sclparse`, `sclgen`) are built on v1.12.0, so `sclparse validate` reports a missing `Header` element and reads SCL declared as `utf8`. Library code is the same as v1.12.0.
- Tests cover the decode errors of every schema version and the `MaxDiagnostics` truncation (the partially covered lines of `scl/parse.go`).

---

## v1.12.0

**Date:** 2026-11-09
**Previous release:** v1.11.1

### Added

- `ServerOptions.AllowEmptyReportDatSet` serves report control blocks that have no data set (SCL `datSet` absent or empty), which SCL and IEC 61850-7-2 allow: a client writes `DatSet` before it enables the RCB. By default such a model is still refused. Enabling an RCB whose `DatSet` is empty is refused either way.
- `DocumentMetadata.HasHeader` reports whether a parsed document has a `Header` element. `scl.ValidateRequired` reports a parsed document without one (`missing-element`, error). An empty Header `id` stays valid, and a model built in code is not checked for it.

### Fixed

- SCL files that declare UTF-8 under another name (`encoding='utf8'`, as some tools write), or US-ASCII, were refused with "no SCL root element found". They now parse. Any other encoding is refused with an error that names it.

---

## v1.11.1

**Date:** 2026-11-09
**Previous release:** v1.11.0

### Changed

- The bundled command-line tools (`sclparse`, `sclgen`) are built on v1.11.0. Before, they were built on v1.9.0, so the binaries of v1.10.0 to v1.11.0 lacked that release's library changes. `sclparse validate` now parses unknown schema tuples with a `schema-fallback` warning and reports missing required attributes and file-kind content. Library code is the same as v1.11.0.

---

## v1.11.0

**Date:** 2026-11-09
**Previous release:** v1.10.1

### Added

- `scl.ValidateRequired` reports required attributes that are missing or empty (`missing-attribute`, error). These are the attributes the IEC 61850-6 schemas declare `use="required"` with a type that cannot be empty, such as the `name` of a Substation, VoltageLevel, Bay, IED or AccessPoint, LDevice `inst`, LN `lnClass` and `lnType`, FCDA `fc`, and the `id`, `cdc`, `bType` and `fc` attributes of the type templates.
- `scl.ValidateKind` reports content a file kind needs (`kind-content`):
  - an ICD, IID or CID without an IED is an error;
  - an ICD or IID with more than one IED, and an SSD without a substation, are warnings.
- `ParseOptions.ValidateSemantic` applies both, the kind rule with the parse's kind. The `scl/validate` package runs `ValidateRequired` as a pass (`Options.SkipRequired`) and `ValidateKind` when `Options.Kind` is set.

### Changed

- A document in the IEC namespace whose version tuple is not one of the supported schemas is parsed instead of refused: 2007A uses the 2007B bindings, other releases of revision B use 2007B4, revision C or later and versions other than 2007 use 2007C5. Detection still reports the schema as unknown, and the parse adds a `schema-fallback` warning; elements the chosen bindings do not define are ignored. A foreign namespace or a malformed release is still refused.

Found with the OT Fabric SCL corpus: OpenSCD's 2007B5 and 2019B1 test files and libiec61850's 2007A examples now parse; a Substation without a name and an IID without an IED are now reported.

---

## v1.10.1

**Date:** 2026-11-09
**Previous release:** v1.10.0

### Fixed

- The Check attribute of a control (Oper, SBOw) had its two bits swapped on the wire. IEC 61850-8-1 defines Check as BIT STRING { synchrocheck (0), interlock-check (1) }, and libiec61850 reads bit 0 (the first, 0x80) as synchrocheck. go-iec61850 sent `CheckSynchroCheck` in bit 1 and `CheckInterlockCheck` in bit 0, and its server decoded them the same way, so a go-iec61850 client and server agreed with each other but not with other stacks: an IED asked for an interlock check got a synchrocheck request, and the other way round. Both directions now use the standard positions. A go-iec61850 client and server must be updated together to keep agreeing.

---

## v1.10.0

**Date:** 2026-11-09
**Previous release:** v1.9.4

### Added

- `Client.OperateWait` operates a control with enhanced security and waits for its CommandTermination (IEC 61850-8-1). It returns a `CommandTermination`; a negative termination also returns a `ControlError` wrapping the new `ErrCommandTerminationNegative`, with the AddCause and LastApplError the server reported.
- A refused `Operate`, `SelectWithValue` or `Cancel` returns a `ControlError` with the `LastApplError` the server sent before the negative write response (new field `ControlError.LastApplError`), and its `AddCause`.
- Server: a refused control write (Oper, SBOw, Cancel) is preceded by a LastApplError InformationReport, as libiec61850 does. `ControlHandler.OnExecute` runs after a successful enhanced-security operate: an error turns the CommandTermination negative (LastApplError and Oper).
- `LastApplError.CtlNum`, and the AddCause values 18 to 27 (`AddCauseObjectNotSelected` … `AddCauseLockedByOtherClient`).
- Interop: `OperateWait` receives the positive CommandTermination of libiec61850, dscsystems, iec61850-rust and cbsigma; the LastApplError of a refused operate is decoded from libiec61850, dscsystems and cbsigma (`interop/termination_test.go`).

### Fixed

- `AddCause` values 8 to 17 followed no standard. They now follow IEC 61850-7-2 and libiec61850: for example `AddCauseBlockedByInterlocking` is 10 (was 9), `AddCauseBlockedByMode` 8 (was 16). Code that compares against the named constants keeps working; code that stored raw numbers must be checked. `AddCauseBlockedBySwitch`, `AddCause1of1` and `AddCauseAbort` are deprecated aliases of `AddCauseBlocked`, `AddCause1ofN` and `AddCauseAbortionByCancel`; `String` returns the names of the standard.
- The LastApplError decoder read the fourth member as AddCause. Servers send five members (CntrlObj, Error, Origin, ctlNum, AddCause), so the control number was reported as the cause. The four-member layout is still accepted.
- Server: an operate is refused with AddCause object-not-selected when there is no valid select (was select-failed), locked-by-other-client when another client holds it, and inconsistent-parameters when ctlNum or ctlVal differ from the select (was select-failed and parameter-change-in-execution). A select held by another client is refused with object-already-selected. These match libiec61850.

### Changed

- The client installs its InformationReport handler on the MMS client when it first sends a control, as it already did for report subscriptions, replacing a handler set on an `mms.Client` passed to `NewClient`.

---

## v1.9.4

**Date:** 2026-11-09
**Previous release:** v1.9.3

### Fixed

- Server reports: a data set member that names a data object or a constructed attribute (an FCD, such as `MMXU1.Hz[MX]` or `Mod[ST]`) is reported as the structure of its attributes of that functional constraint, as GOOSE already did; it was sent as `false`. A change, quality change or update of any attribute below such a member now triggers the report, with every member that holds the attribute included.
- Server reports: a member attribute that has no value yet is reported with its type's default, the value a client reads, instead of a missing value. Writing that default is no longer reported as a data change.

---

## v1.9.3

**Date:** 2026-11-08
**Previous release:** v1.9.2

### Changed

- No changes. v1.9.3 was released by mistake from the same commit as v1.9.2, a few seconds later; the library and `sclgen` and `sclparse` are identical to v1.9.2.

---

## v1.9.2

**Date:** 2026-11-08
**Previous release:** v1.9.1

### Changed

- `sclgen` and `sclparse` are built with the latest Go 1.26 patch release; v1.9.1 was built with go1.26.0.

---

## v1.9.1

**Date:** 2026-11-07
**Previous release:** v1.9.0

### Changed

- The bundled command-line tools are built on v1.9.0. Library code is the same as v1.9.0.

---

## v1.9.0

**Date:** 2026-11-07
**Previous release:** v1.8.1

### Changed

- `sclparse version` and `sclgen version` print the organisation's one-line format: `sclparse 1.9.0 (tag v1.9.0, commit <full sha>, built <RFC 3339 UTC>, go1.26.3, linux/amd64)` (was `sclparse v1.9.0 (v1.9.0) commit 1802d0f9 built …`). The version has no leading `v`; the `tag …,` part appears only for a release build; the commit is the full SHA. A build without release ldflags reports `dev` (the module version for `go install …@vX.Y.Z`; a pseudo-version or `+dirty` version is `dev`), the commit from the Go build information (`-dirty` for a modified tree) and `built unknown`.
- `make build` injects the full commit SHA, and the version (without `v`) and tag only when HEAD is exactly on a tag; otherwise the binaries report `dev`.
- `sclgen --versions` help lists the editions (`v17`, `v2007b`, `v2007b4`, `v2007c5`).

### Added

- `sclparse version --json` and `sclgen version --json`: one line of JSON with the keys `name`, `version`, `tag`, `commit`, `built`, `libraries`, `go`, `platform`, always in that order. `libraries` lists the other OT Fabric `go-*` libraries the binary is built on (not go-iec61850 itself; `[]` today); in text they follow `built …`.
- Shell completion of flag values: `sclgen --versions` completes `all` and the editions (comma lists too), `sclparse dump-json --output` completes `.json` files, `sclparse validate --max-errors` completes no file names. A test fails when a flag that takes a value has no completion. The README has one Shell completion section for both tools (bash, zsh, fish, PowerShell).

The library API is unchanged.

---

## v1.8.1

**Date:** 2026-11-07
**Previous release:** v1.8.0

### Changed

- `sclparse` and `sclgen` are built on go-iec61850 v1.8.0; they were on v1.4.5, so their binaries now carry the `scl` changes of v1.5.0 to v1.8.0, including the SAST fixes in `scl`.

---

## v1.8.0

**Date:** 2026-11-07
**Previous release:** v1.7.0

### Breaking

- **`sclparse` and `sclgen` exit with the organisation exit codes** (0 success, 1 findings, 2 usage, 3 invalid input, 10 internal/output, 130 interrupted); see `scl/cmd/sclparse/docs/exitcodes.md` and `scl/cmd/sclgen/docs/exitcodes.md`. A script that tests the exit status changes as follows.
  - `sclparse`: usage error 1 → 2; the SCL file cannot be read or parsed 2 → 3; the output cannot be written (`dump-json --output`, JSON to stdout) 2 → 10; `validate` found validation errors 3 → 1; interrupted (SIGINT/SIGTERM) → 130.
  - `sclgen`: everything was 1. Now `check` found out-of-date files stays 1; usage error (unknown flag, missing `--spec-root` or `--out`, no edition matches `--versions`) 1 → 2; a schema bundle cannot be parsed or resolved 1 → 3; the output cannot be written 1 → 10; interrupted → 130.

### Fixed

- `sclgen` prints a usage error such as a missing `--spec-root` to stderr; it exited silently.
- The `sclgen` help examples use `--spec-root` and `--out`; the single-dash `-spec-root` / `-out` they showed is rejected by the flag parser.

### Tests

- `sclparse` and `sclgen`: the exit-code classification (error → code) and each code a command produces, driving the root command in-process; the `sclgen` help examples parse.

---

## v1.7.0

**Date:** 2026-11-07
**Previous release:** v1.6.0

### Breaking

- **A server built from SCL names its logical devices as IEC 61850-8-1 does**, as the other IEC 61850 stacks do: the MMS domain is LDevice@ldName when the SCL gives one, otherwise the IED name followed by LDevice@inst (`InteropIEDInteropLD`). It was the bare instance (`InteropLD`). Data set members, report control block `DatSet`, GoCB and MSVCB references, the published `gocbRef`/`datSet`/`svID` and the keys of `Server.SetValue` and `RegisterControl` follow. A client that takes the logical devices from `ListLogicalDevices` (GetServerDirectory) is not affected; one that addresses `InteropLD/...` directly uses `DialOptions.IEDName`, the new name, or builds the server with `NewServerModelFromSCLWithOptions(..., ServerModelOptions{InstanceDomainNames: true})`, which keeps the old names. Setting `ldName` in the SCL is the standard way to give a device a short name. Released as a minor version at the maintainer's choice.

### Fixed

- **Reports carry the data references their OptFlds announce.** With the data-reference bit of OptFlds set, a report left the references out, so a client that parses the IEC 61850-8-1 report format read the first value as a reference: cB-Sigma/iec61850's client refused it ("the report's data reference is not a visible-string"). The server now sends one reference (`<LD>/<LN>$<FC>$<DO>...`) per included member between the inclusion bitstring and the values, in live reports and in replayed BRCB entries. Found with cB-Sigma's client in iec61850-interop.

### Added

- `NewServerModelFromSCLWithOptions` and `ServerModelOptions.InstanceDomainNames`.
- `scl.LDevice.LdName`: LDevice@ldName is parsed (schema 2007B and later) and written by the SCL generator.

### Tests

- A control write (`Oper`, `SBOw`, `Cancel`) to an object without a control structure is answered object-non-existent and leaves the status alone, even with `AllowReadOnlyFCWrites` (dscsystems/go-iec61850 v0.6.6 fixed the opposite in its server; go-iec61850 was not affected).
- Data references in live and replayed reports, and their place in the report.
- Domain names: IED name plus instance by default, ldName honoured, data set members across logical devices, duplicate names refused, `InstanceDomainNames`.
- Interop: the suite runs against the iec61850-interop v1.4.0 images, whose reporters and controllers take the logical device from the server directory (contract 1.3); the go server is addressed as `InteropIEDInteropLD`, and the data set of each peer server is read by its list name with and without `specificationWithResult` (iec61850bean answers only the latter, a registered limitation).

---

## v1.6.0

**Date:** 2026-11-04
**Previous release:** v1.5.0

### Fixed

- **A client is accepted by IEDs that require transport selectors** (otfabric/go-iec61850#28, an ABB REB500 that answered `iec61850ctl` with "cotp: connection refused (reason 3)"). The COTP CR carried no calling or called T-selector and no TPDU size, and some IEDs refuse such a CR with a Disconnect Request, reason 3 (address unknown). With go-mms v1.4.0, `Dial` sends the addressing libiec61850 sends: T-selector `0001`/`0001` and TPDU size 1024 in the CR, S-selector `0001`, P-selector `00000001`, AP-titles `1.1.1.999` / `1.1.1.999.1` and AE-qualifier 12. A non-nil empty value in `DialOptions.MMS` omits a parameter again. A CC whose responding T-selector differs from the called one is accepted (X.224 §13.3.4), and a server returns the CR's T-selectors in the CC.

### Added

- `ParseSelector`, `ParseAPTitle` and `ApplySCLAddress`: dial an IED with the OSI-TSEL, OSI-SSEL, OSI-PSEL, OSI-AP-Title and OSI-AE-Qualifier of its SCL ConnectedAP (IEC 61850-8-1 Table 132). Constants `PTypeOSITSEL`, `PTypeOSISSEL`, `PTypeOSIPSEL`, `PTypeOSIAPTitle`, `PTypeOSIAEQualifier`.
- `DialOptions.MaxTPDULength`: the COTP TPDU size proposed in the CR (default 1024; 65531 omits it).

### Tests

- Interop (`interop/tsap_test.go`): a strict COTP gate in front of each peer IED server accepts the default client and refuses one without a called T-selector with reason 3, reproducing #28; a gate requiring `00000001` refuses the default and accepts a configured client. Independent clients (libiec61850, iec61850-rust, iec61850bean; iec61850-interop v1.2.0 `--local-tsel`/`--remote-tsel`) with their default, 1-octet and 4-octet T-selectors against a go server that requires its selector, and a mismatch refused.
- Unit tests for the selector and AP-title parsers and the SCL address mapping (the ConnectedAP example of IEC 61850-8-1).

### Dependencies

- go-mms v1.4.0, go-cotp v1.3.0.

---

## v1.5.0

**Date:** 2026-11-04
**Previous release:** v1.4.5

### Breaking

- Requires Go 1.26 (was 1.25). Built on go-mms v1.3.2 (server model registration no longer quadratic in the number of variables), go-cotp v1.2.0 and go-tpkt v1.1.0. CI tests Go 1.26 and 1.27.
- A server built from a model refuses client writes to read-only functional constraints: ST, MX, SG, SR, OR and EX answer object-access-denied (IEC 61850-7-2). Before, any MMS client could overwrite status and measurements, for example a breaker's `Pos.stVal`. The application changes them with `Server.SetValue`; a simulator or test fixture whose peers drive status over MMS sets `ServerOptions.AllowReadOnlyFCWrites` (the interop suite does).

### Fixed

- Models from vendor SCL could not be served: ObjRef attributes (VISIBLE STRING129) were refused, Dbpos values given as literals (`off`, `on`, `intermediate-state`, `bad-state`) were refused, and a numeric enum literal such as ABB's baud rate `9600` (ordinal 6) was read as ordinal 9600. Every model of the SCL test corpus in a supported schema version is now served.
- GOOSE and SV: a UtcTime before 1970 or after 2106-02-07 was wrapped on the wire (one second before the epoch went out as 2106); encoding now fails with `ErrInvalidValue`. The zero `time.Time` is written as the epoch.
- `GetGoCB` and `GetMSVCB` truncated attributes outside their IEC 61850-7-2 types (ConfRev 2^32 read as 0, SmpRate 70000 as 4464, PRIORITY 256 as 0); they now return `ErrProtocol`.
- Server: a GoCB whose ConfRev passed 2^32-1 published confRev 0; enabling it is now refused. An MSVCB `SmpRate` write above 65535 was stored and published truncated; it is refused with object-value-invalid.
- Controls: a ctlNum above 255 in Oper, SBOw or Cancel was truncated and could match an unrelated Select; it is rejected.
- Setting groups: ActSG or EditSG writes above 255 wrapped (ActSG=257 activated group 1); the client truncated NumOfSGs and ResvTms; SCL `numOfSGs`/`actSG` above 255 were wrapped silently and now give the error diagnostic `invalid-setting-control`.
- Reports: a peer that kept sending segments with MoreSegmentsFollow grew the reassembly buffer without bound; it is capped at 65536 segments.
- `Quality.WithValidity` with a value outside 0..3 overwrote detail-quality bits; only the two validity bits are used.
- `Server.Close` cancels and waits for pending CommandTerminations, which ran untracked; CommandTermination and report sends are bounded by 10 s and stop with `ReportEngine.Stop`.
- The files example created downloads with mode 0644 under a server-chosen name; it now creates them 0600 inside the output directory (`os.OpenRoot`). The XSD bundle parser confines `xs:include` to the bundle directory.

### Changed

- Raw socket transports decode `tpacket_auxdata` and `bpf_hdr` without unsafe pointer casts; static analysis findings resolved in code (gosec low/low 116 -> 2, the two left are the seeded RNG of the in-memory fault hub).
- Interop CI pins the iec61850-interop v1.1.1 images; shared workflows at v3.3.1. `go fix` (Go 1.26) applied.
- Tests: end-to-end tests that serve every SCL model of the corpus and read every LN$FC, and that refuse hostile client writes; codec boundary tests for GOOSE, SV, BER, UtcTime and control blocks; fuzz targets `FuzzDecodePDU` (GOOSE) and `FuzzLayoutDecode` (SV).

---

## v1.4.5

**Date:** 2026-10-31
**Previous release:** v1.4.4

### Changed

- The bundled command-line tools are built on v1.4.4. Library code is the same as v1.4.4.

---

## v1.4.4

**Date:** 2026-10-31
**Previous release:** v1.4.3

### Changed

- Tests, CI and documents only. `make coverage-gate` is now `make coverage-pkg-check`, and `make build-all` writes to `release/`.
- Built on go-mms v1.2.4, go-cotp v1.1.1, go-tpkt v1.0.2.

---

## v1.4.3

**Date:** 2026-10-31
**Previous release:** v1.4.2

### Changed

- The bundled command-line tools are built on v1.4.2. Library code is the same as v1.4.2.

---

## v1.4.2

**Date:** 2026-10-31
**Previous release:** v1.4.1

### Changed

- Tests, CI and documents only. `make coverage-gate` is now `make coverage-pkg-check`, and `make build-all` writes to `release/`.
- Built on go-mms v1.2.3, go-cotp v1.1.1, go-tpkt v1.0.2.

---

## v1.4.1

**Date:** 2026-10-30
**Previous release:** v1.4.0

### Fixed

- `sclgen` and `sclparse` binaries are published again. Their nested modules still declared Go 1.24, so the builds for v1.4.0 failed and that release has no binaries. The library is unchanged.

---

## v1.4.0

**Date:** 2026-10-30
**Previous release:** v1.3.0

### Dependencies

- `golang.org/x/sys` → v0.44.0 (govulncheck). **The minimum Go version rises from 1.24 to 1.25**, which that version requires.

---

## v1.3.0

**Date:** 2026-10-30
**Previous release:** v1.2.2

### Changed

- **`scl/cmd/sclgen` and `scl/cmd/sclparse` are now nested modules.** The
  library's `go.mod` no longer requires cobra, so consumers stop inheriting it.
  Library import paths and the exported API are unchanged.
  - Release binaries are published as before.
  - Build from a checkout with `make build`, or `cd scl/cmd/<tool> && go build .`.
  - `go install github.com/otfabric/go-iec61850/scl/cmd/<tool>@<version>` works
    up to v1.2.2 and not after it, while the nested modules' `replace` is in place.

---

## v1.2.2

**Date:** 2026-10-28
**Previous release:** v1.2.1

### Summary

Interop suite moved to the renamed
[iec61850-interop](https://github.com/otfabric/iec61850-interop) adapter
images (v1.0.1); go-mms v1.2.2.

### Changed

- Dependency: `github.com/otfabric/go-mms` v1.2.2.
- Interop: the adapter repository is renamed to
  `otfabric/iec61850-interop`. CI pins the
  `ghcr.io/otfabric/iec61850-interop-<stack>` v1.0.1 images; the local
  default tags are `iec61850-interop-<stack>:local` and the GOOSE network
  is `iec61850-interop-goose`. Environment variables and adapter command
  names are unchanged.
- Interop: the DPS (`GGIO1.DPS1.stVal`) and BCR (`MMTR1.TotVAh.actVal`)
  reads assert the fixture values in every direction on all four stacks
  (libiec61850, iec61850bean, dscsystems, iec61850-rust).

---

## v1.2.1

**Date:** 2026-10-28
**Previous release:** v1.2.0

### Summary

Two client and server fixes found while writing the v1.2.0 examples.

### Fixed

- Client: `GetDataSet` on a data set that does not exist now wraps
  `ErrNotFound`, so `errors.Is(err, iec61850.ErrNotFound)` works. Both
  server answers for an unknown named variable list are recognised
  (MMS access/object-non-existent and definition/object-undefined); the
  `*mms.ServiceError` stays in the error chain. `examples/datasets` uses
  the sentinel.
- Server reports: a member that had no value when the RCB was enabled
  (e.g. an MX float) carried a spurious `quality-change` reason next to
  `data-change` on its first update. A missing previous value now counts
  as a quality change only when the new value carries a quality.

---

## v1.2.0

**Date:** 2026-10-28
**Previous release:** v1.1.0

### Summary

IEC 61850 Sampled Values (new `sv` package and server/client
integration) and a shared raw Ethernet layer (new `l2` package) carrying
GOOSE and SV.

### Added

- **`sv` package** ([SV.md](SV.md)) — pure Go, no cgo, clean-room from
  IEC 61850-9-2, IEC 61869-9 and the UCA 9-2LE guideline:
  - frame codec (EtherType `0x88BA`, APDU header incl. simulation bit,
    `savPdu` with `noASDU`, opaque `security`, ASDUs with svID, datSet,
    smpCnt, confRev, refrTm, smpSynch, smpRate, sample, smpMod,
    gmIdentity) with strict, bounded decoding; zero-allocation
    `DecodeInto` and `AppendFrame`;
  - datasets: `Layout` of fixed-size basic types ↔ go-mms values,
    `Quality`, and 9-2LE helpers (`LESample`, 1 mA / 10 mV scaling);
  - `Publisher`: absolute-schedule pacing at `smpRate` with burst
    catch-up and skip accounting, `noASDU` batching, `smpCnt` wrap,
    `AlignSecond`, per-sample `Source` or thread-safe `Update`, run-time
    `SetEnabled`/`SetSmpSynch`/`SetSimulation`, context shutdown;
  - `Subscriber`: filters (dst, src, APPID, svID), validation (datSet,
    confRev, smpRate/smpMod, sample size), per-stream loss/duplicate/
    out-of-order accounting with learned or derived `smpCnt` wrap, rate
    estimation, synch and confRev tracking, timeout supervision, callback
    or channel delivery, no allocation per frame;
  - SCL binding: `ControlBlocksFromSCL` / `ControlBlockFromSCL`
    (SampledValueControl + SMV address + dataset layout);
  - `Metrics` hooks, sentinel and typed errors; benchmarks for 32
    interleaved 4 kHz streams.
- **`l2` package** — the AF_PACKET/BPF/in-memory transport moved out of
  `goose`: one socket can receive several EtherTypes (kernel filter),
  `Demux` splits them, `MAC.IsSVMulticast`, `VLAN.TCI`.
- **Server SV** — `Server.EnableSV` publishes the model's MSVCBs at
  `smpRate` from the dataset values; MSVCB attributes
  (`LLN0$MS$<name>`: SvEna, MsvID, DatSet, ConfRev, SmpRate, OptFlds,
  SmpMod, DstAddress, noASDU) are readable over MMS, SvEna/MsvID/DatSet/
  SmpRate/OptFlds/SmpMod writable; `Capabilities().SV`.
- **Client MSVCB API** — `Client.GetMSVCB`, `Client.SetMSVCB`.
- **SCL** — `SMVControl` gains `SmpMod`, `SecurityEnable` and `SmvOpts`;
  `SMVControlRow` gains `SmpMod`.
- **Examples** ([examples/README.md](examples/README.md)) — new
  `goose-publisher`, `goose-subscriber`, `goose-server`, `goose-client`,
  `sv-publisher`, `sv-subscriber`, `svcb-client`, `datasets`,
  `setting-groups`, `journal` and `resilient-client`; the existing ones
  reworked (flags, contexts, `errors.Is`, graceful shutdown) and
  `ied-server` now serves a demo IED with every service. Each has a
  README and an in-process smoke test; CI builds them.
- **README** quick start for MMS client and server, GOOSE and SV; the
  snippets are compiled and run by `readme_test.go`.

### Fixed

- Server setting groups: `SelectActiveSG`, `SelectEditSG` and
  `ConfirmEditSG` from the go-iec61850 client (component writes to the
  SGCB) bypassed the setting-group engine, so the handlers never ran and
  no edit session started. The SGCB now routes component writes through
  the engine; its read-only attributes ignore stale values.
- Server journals: a `ReadJournalAfter` cursor never matched its entry
  (stored with sub-millisecond time, sent back as a millisecond
  TimeOfDay), so polling clients received the last entries again.
- Server model: a DA name repeated under another FC (ASG `setMag` in SG
  and SE) was rejected as a duplicate.
- SV decoder accepts a one-octet `smpMod` (sent by iec61850-rust).

### Changed

- `goose.MAC`, `Transport`, `TransportOptions`, `TransportError`, `Hub`,
  `HubPort`, `Faults` and `HubStats` are now aliases of the `l2` types,
  and the transport sentinels are shared with `l2`. Code using them by
  name compiles unchanged (verified with iec61850ctl v0.3.0).

---

## v1.1.0

**Date:** 2026-10-28
**Previous release:** v1.0.9

### Summary

GOOSE support (new `goose` package and server/client integration), a
quality pass (per-package coverage gate, fuzz targets, chaos tests,
dial retry) and two more interop stacks (dscsystems, iec61850-rust).

### Added

- **`goose` package** ([GOOSE.md](GOOSE.md)) — pure Go, no cgo:
  - frame codec (Ethernet, 802.1Q, APDU header incl. simulation bit, BER
    `goosePdu`, `allData` as go-mms values) with strict, bounded decoding;
  - `Publisher`: stNum/sqNum, MinTime→MaxTime retransmission,
    timeAllowedToLive, test/simulation/ndsCom, GoEna, context shutdown;
  - `Subscriber`: filters (dst, APPID, gocbRef, src), validation (datSet,
    goID, confRev, member types), per-stream supervision (timeout, gaps,
    duplicates, out-of-order, restarts) as typed events, LGOS-style
    `Supervision` snapshots, channel or callback delivery;
  - transports: Linux `AF_PACKET`, macOS/BSD BPF, in-memory `Hub` with
    fault injection; `ErrUnsupportedPlatform` elsewhere;
  - SCL binding: `ControlBlocksFromSCL` / `ControlBlockFromSCL`
    (GSEControl + GSE address + dataset layout);
  - `Metrics` hooks, `slog` logging, sentinel and typed errors.
- **Server GOOSE** — `Server.EnableGOOSE` publishes the model's GoCBs on
  data change; GoCB attributes (`LLN0$GO$<name>`) are readable over MMS,
  GoEna/GoID/DatSet writable per IEC 61850-7-2/8-1.
- **Client GoCB API** — `Client.GetGoCB`, `Client.SetGoCB`.
- **CommandTermination** — the server sends a positive CommandTermination
  after an enhanced-security operate (found by the dscsystems
  controller, which waits for it).
- **`DialOptions.Retry`** (`mms.RetryPolicy`, via `iso.WithRetry`) —
  connection retries with exponential back-off and jitter; each retry is
  logged at Warn.
- **Metrics** — `DialOptions.Metrics` and `ServerOptions.Metrics` pass an
  `mms.Metrics` to the MMS client and server.
- **`Server.Shutdown`** — graceful stop: closes listeners (also on the
  hook-routing accept loop), concludes associations, stops the engines.
- `ServiceCapabilities.GOOSE`, `ErrGOOSE`.

### Dependencies

- **go-mms** — `v1.1.0` → **[v1.2.1](https://github.com/otfabric/go-mms/releases/tag/v1.2.1)**
  (go-cotp v1.1.0 with per-direction deadlines: a context that expires
  before any octet moved returns `ctx.Err()` and leaves the connection
  usable; v1.2.0 added sentinels incl. `ErrServerClosed`/`ErrInvalidArgument`, `RejectError`,
  `ServiceError.CodeName()`, metrics, retry, `Client.Done`/`Err`,
  `RequestTimeout`, `Server.Shutdown`, `AssociationTimeout`).
  `ServiceError.Error()` now ends with the code name; match errors with
  `errors.Is` / `errors.As`, not their text.

### Fixed

- Server report engine: equal array values compared as different, so an
  unchanged array member triggered a data-change report.

### Quality

- CI coverage gate: every package ≥ 90 % statement coverage
  (`scripts/covergate.go`, raw-socket tests run as root on `lo`).
- Fuzz targets for the GOOSE decoder, GoCB mapping and GSE address
  parsing (nightly matrix now per package).
- Chaos tests: fault-injecting MMS transport (corrupt, truncate, drop,
  reset) on client and server; GOOSE loss/duplication/reorder/corruption.

### Interop

- dscsystems and iec61850-rust adapters as further stacks:
  `IEC61850_PEER_STACK` runs the client/server suites against libiec61850,
  dscsystems or iec61850-rust; unsupported steps skip with a reason
  (per-stack matrix in COMPATIBILITY.md).
- GOOSE interop against libiec61850, dscsystems and iec61850-rust, both
  directions, plus Go IED server → each subscriber (fixture `goose-v1`).

---

## v1.0.9

**Date:** 2026-10-28
**Previous release:** v1.0.8

### Summary

Bump go-mms to [v1.1.0](https://github.com/otfabric/go-mms/releases/tag/v1.1.0)
(FileDirectory / FileDelete wire fixes, optional `lastModified`, BinaryTime
range). No IEC 61850 API is added or removed.

### Dependencies

- **go-mms** — `v1.0.7` → **v1.1.0**

### Changed

- **Empty BRCB `TimeOfEntry` / SCL `EntryTime`** — initialise to the MMS
  TimeOfDay epoch (1984-01-01) instead of Unix 0. go-mms v1.1.0 rejects
  BinaryTime values outside 1984-01-01…2163-06-05, so a read of an unused
  BRCB would fail with a service error.
- **Unknown object DataAccessError** — go-mms now reports
  `object-non-existent` (10) for an unknown domain or variable;
  `object-undefined` (4) remains for alternate-access mismatches. The
  IEC 61850 wrappers still pass the MMS code through
  [`DataAccessError.ErrorCode`](ERRORS.md).
- **FileEntry.LastModified** — zero means the server omitted the optional
  field (already true on the wire; the godoc now says so).

---

## v1.0.8

**Date:** 2026-07-30
**Previous release:** v1.0.7

### Summary

Patch release: bump go-mms to v1.0.7 (pulls go-cotp v1.0.4 / go-tpkt v1.0.1).
No public API surface or behavioural changes. Go floor remains **1.24**.

### Dependencies

- **go-mms** — `v1.0.6` → **v1.0.7**
- **go-cotp** (indirect) — `v1.0.3` → **v1.0.4**
- **go-tpkt** (indirect) — `v1.0.0` → **v1.0.1**

### Unchanged

- No API, wire, or behavioural changes. Import path remains `github.com/otfabric/go-iec61850`.

---

## v1.0.7

**Date:** 2026-07-30
**Previous release:** v1.0.6

### Summary

Dial now propagates `DialOptions.Logger` into the underlying MMS client when
`MMS.Logger` is unset (matching existing Server behaviour). Dependency bump to
go-mms v1.0.6 / go-cotp v1.0.3. Docs and Makefile tooling aligned with sibling
OT Fabric libraries, including a real `make fuzz` target. Broad unit-test
coverage lift (non-example packages ~**90–100%**). Go floor remains **1.24**.

### Fixed

- **Dial logger → MMS** — when `DialOptions.Logger` is set and
  `DialOptions.MMS.Logger` is nil, the IEC logger is passed through to
  `iso.Dial` / `mms.Client` (Server already did this).

### Dependencies

- **go-mms** — `v1.0.5` → **v1.0.6**
- **go-cotp** (indirect) — `v1.0.2` → **v1.0.3**

### Changed

- **OBSERVABILITY.md / options godoc / doc.go** — clarify IEC→MMS logger
  inheritance and that `iso.WithLogger` is independent.
- **API.md** — document `IEDName` on DialOptions/ClientOptions; note logger
  propagation.

### Build / tooling

- **Makefile** — exports `GOWORK=off`; `make fuzz` runs the eight root fuzz
  targets plus `FuzzParse` in `./scl` (replaces the stale “planned for M6”
  stub).

### Tests

Coverage pass across client, server, SCL, and `internal/servermodel`
(approximate statement coverage: root ~**90%**, `scl` ~**92%**,
`scl/validate` **100%**, `scl/index` ~**93%**, `scl/internal/genir` ~**93%**,
`internal/servermodel` ~**87%**). Notable additions:

- **Values / Write / client helpers** — type-mismatch and nil guards on
  accessors; `Write` validation edges; `ldDomain` / `refToMMS` /
  `stripIEDPrefix`.
- **Server** — `installWriteInterceptor` (RCB / SGCB / CO / DA notify),
  `parseCOStoreKey` / `parseRCBStoreKey`.
- **Control / reports** — Operate / Select / SelectWithValue / Cancel /
  ReadCtlModel / ReadLastApplError edges; `buildCancel`; `OrCat` /
  `AddCause` `String`; `ListReportsVerified` / `verifyReportCandidates`.
- **Setting groups (client)** — `GetSettingGroupInfo`, `SelectActiveSG` /
  `SelectEditSG` / `ConfirmEditSG`, `GetEditSGValue` / `SetEditSGValue` /
  `GetActiveSGValue`, `decodeSGCB` member-type edges; server
  `GetEditSettingGroup`.
- **Data sets** — List / Get / Read / Create / Delete validation and
  loopback paths; `memberIdentity`; lazy-cache `ReadDataSet`.
- **SCL** — `Parse` / `ParseFile` / `ParseFileOpts` / `ParseWithOptions` /
  `ParseBytes` (strict, MaxDiagnostics, read failures); `DetectKind` /
  `KindFromPath`; flatten GSE/SMV/ConnectedAP exports; index
  `FindGSEControl` / `FindSMVControl`; validate package edge matrix;
  v1.7 convert Private / SMV / SettingControl / LogControl; genir
  `Emit` / enums / types / SCL root / type-resolve helpers; sclparse
  `list-smv` / completion / version string.
- **servermodel** — `registerSGCB`, compound `registerDA` /
  `registerDAWithFC`, RCB register Read/Write via MMS loopback,
  `makeStructRead` / `buildAttrElemAndRead`.

No public API surface changes. No breaking changes.

Import path remains `github.com/otfabric/go-iec61850`.

---

## v1.0.6

### Fixed

- **Report subscription overflow tests** — `TestSubscribeReport_QueueOverflow` and
  `TestSubscribeReport_OverflowDropOldest` no longer use a fixed sleep plus non-blocking
  drain. They wait for the first delivered report (timeout) before draining the channel,
  which removes a flake under `-race` on busy CI (observed on Go 1.26).
- **Report engine logging** — removed accidental `stderr` debug prints from the URCB
  delayed-send path (`[DBG] send OK` / `send failed`). Failures remain on the structured
  logger.

No API changes. No breaking changes.

Import path remains `github.com/otfabric/go-iec61850`.

---

## v1.0.5

### Dependencies

- Bumped `github.com/otfabric/go-mms` from **v1.0.4 → v1.0.5** (fix 32-bit / linux armv7 compile overflow in file PDU error formatting).

No API changes. No breaking changes.

Import path remains `github.com/otfabric/go-iec61850`.

---

## v1.0.4

Documentation, lint hardening, and code-quality improvements. No API changes, no behavior changes.

### Dependencies

- Bumped `github.com/otfabric/go-mms` from **v1.0.3 → v1.0.4** (documentation and lint hardening; no API or behavior changes).
- Bumped `github.com/otfabric/go-cotp` (indirect) from **v1.0.1 → v1.0.2**.

### Documentation — error taxonomy covering all 20 sentinel values, 7 typed error structs
  (`ReferenceError`, `DecodeError`, `ModelError`, `ReportError`, `SCLParseError`,
  `DataAccessError`, `ControlError`), underlying MMS error passthrough, and `errors.Is` /
  `errors.As` usage patterns.
- Added link to `ERRORS.md` in `README.md` documentation table and repository file-tree section.

### Linting and code quality

- **`golangci-lint` exclusion-free** (except two documented gocritic disables):
  - Removed blanket `errcheck` suppression for test files; all issues fixed in code.
  - Removed dead `staticcheck SA2002` test-file exclusion (SA2002 does not occur in this repo).
  - `ifElseChain` disabled: three-branch `if/else if/else` patterns are preferred over `switch`
    for exclusive error-then-nil-then-value decisions.
  - `exitAfterDefer` disabled: `Example_*` documentation functions intentionally show
    `defer client.Close` followed by `log.Fatal` to model correct cleanup for users.
- Fixed unchecked error returns across 10 test files:
  - `c.Abort`, `sub.Close`, `defer sub.Close` → `_ = ...` or `defer func() { _ = ... }()`
  - `srv.MMS().SetVariableRead(...)` → wrapped in `if err := ...; err != nil { t.Fatalf(...) }`
  - `srv.RegisterControl(...)` in `example_test.go` → `_ = srv.RegisterControl(...)`
- Converted `if/else if/else` chains in `bulk.go` and `dataset.go` to `switch` statements.
- Fixed `exitAfterDefer` in all example programs (`basic-client`, `control`, `files`, `reports`,
  `ied-client`, `ied-server`) and `scl/cmd/sclgen`: moved `defer cancel()` / `defer stop()` to
  after the last potential fatal exit; explicit cleanup called before each `log.Fatal`.
- Removed unused test helper return values:
  - `setupRCBLoopback` dropped `*mms.Server` return (never used by any caller).
  - `setupWritableLoopback` dropped `*writableVars` return (never used by any caller).
  - `executeCmd` in `scl/cmd/sclparse` dropped `string` return (never used by any caller).
- Added `unparam` and `gocritic` linters to `.golangci.yml`.
- Added `vuln` target (`govulncheck`) to `Makefile` and wired it into `make check`.

No API changes. No breaking changes.

Import path remains `github.com/otfabric/go-iec61850`.

---

## v1.0.3

**Added**: Recovery, concurrency, resource-pressure, and decoder-robustness hardening.

### Recovery & lifecycle (`reconnect_test.go`)
- `TestClientReconnect_AfterServerRestart` — reconnect after server shutdown; new-port server model.
- `TestClientReconnect_MultipleSequential` — 5 sequential connect/close cycles without resource leak.
- `TestClientReconnect_URCBResubscription` — URCB re-established after reconnect on same server.
- `TestClient_NoGoroutineLeakOnConnectDisconnect` — 10 cycles; goroutine delta ≤ 3.
- `TestServer_Close_StopsReportEngine` — post-close connections refused immediately.
- `TestClientReconnect_ReadAfterServerClose` — reads return errors (not hang) after server gone.

### BRCB EntryID resume (`interop/brcb_resume_test.go`, `report_engine.go`)
- Implemented `decodeEntryID` and `filterEntriesAfter` helpers.
- `enableRCB` reads the client's pre-written EntryID and filters buffer replay to entries strictly after that point.
- Policy: exclusive boundary — ID N means replay entries > N; zero means full replay; future ID means no replay.
- EntryIDs are 8-byte big-endian, monotonically increasing from 1, non-persistent across server restarts.
- `PurgeBuf=true` invalidates all previously issued EntryIDs.
- Three interop tests: `Resume`, `ZeroResume` (full buffer), `ResumeFromFuture` (no replay).

### Bug fix: BRCB replay skipped after unconditional re-enable (`report_engine.go`)
- **Root cause**: when a BRCB generated a buffered entry it wrote `EntryID` to the value store. On re-enable, `enableRCB` read that server-written value as the resume filter, excluding the only buffered entry — so no replay was delivered.
- **Fix**: `EntryID` in the store is reset to all-zero bytes when `RptEna=false` is written. A subsequent re-enable with no client-written EntryID decodes to `resumeID=0`, which means full replay. Tests that explicitly write an EntryID before re-enabling are unaffected — they overwrite the cleared value before `RptEna=true`.
- Covered by `TestGoServer_BRCB_Replay` (was timing out, now passes).

### Concurrent request hardening (`concurrent_test.go`)
- Context cancellation releases all in-flight confirmed requests.
- Asynchronous report delivery does not stall or corrupt concurrent read responses.
- Aborting the client while 20 writes are in flight — all goroutines exit cleanly.
- Timed-out requests do not accumulate goroutines (delta ≤ 3 after 10 timeouts).

### Resource pressure tests (`resource_exhaust_test.go`)
- 50 sequential connections and 20 concurrent connections without descriptor leak.
- Report flood (30 GIs, queue-size=2) — reads succeed throughout; `OverflowDropNewest` drops silently.
- 10×200 concurrent `SetValue` with 100 simultaneous client reads — zero read errors.

### SCL corpus expansion (`scl_corpus_test.go`)
- Multi-LN model (LLN0 + 3×GGIO + MMXU with AnalogueValue DAType/BDA).
- Multi-LD model (4 logical devices).
- SDO chain (DPC with Oper sub-object).
- Enum DAs (ENS with custom enum type).
- Multi-LN URCB report with cross-LN dataset members.

### Report decoder robustness (additional fuzz targets in `fuzz_test.go`)
- `FuzzDecodeReportIndication` — arbitrary value arrays (4 seeds: minimal, empty, all-zeros, all-ones).
- `FuzzDecodeOptFlds` — arbitrary bit-string bytes for the OptFlds decoder.
- `FuzzDecodeTrgOps` — arbitrary bit-string bytes for the TrgOps decoder.
- `FuzzDecodeReportIndication_NilValues` — selective nil entries via fuzz-driven bit masks.

### API documentation (`example_test.go`)
- Added `Example*` functions for `Dial`, `SubscribeReport`, `Write`, `GetReportControlBlock`, `NewServer`, `SetValue`, `RegisterControl`, and `ParseRef`.

### Service profile (`INTEROP.md`)
- IEC 61850-7-2 service table (client + server columns).
- CDC conformance table with interop-tested column.
- Full report features table (URCB/BRCB, all OptFlds).
- New `BRCB EntryID resume` section with explicit exclusive-boundary contract, byte format, stability guarantees, overflow interaction, and purge invalidation.
- New `Report backpressure and loss policy` section documenting URCB vs. BRCB queue loss semantics.
- Known limitations and deferred features table.

### Scheduled fuzz workflow (`.github/workflows/fuzz.yml`)
- Nightly 5-minute fuzz run per target, with `workflow_dispatch` override.
- Failing corpus entries uploaded as artifacts (30-day retention).

**Race detector**: `go test -race ./...` passes cleanly in both `go-iec61850` and `go-mms`.

---

## v1.0.2

**Fixed**: SBO/SBOw control server — connection-scoped ownership and ctlVal matching.

- `controlRegistration` now tracks `selectConn *mms.ServerConn` (SBO normal and SBOw contention) and `selectCtlVal *mms.Value` (SBOw value matching).
- `executeSelect` denies a second client's select when an active selection by a different connection exists; stale selections (owner disconnected or timed out) are cleared automatically.
- `executeOperate` (SBOw) rejects operates where the operating connection does not match the selecting connection (`AddCauseSelectFailed`) or where the `ctlVal` differs from the one provided at select time (`AddCauseParameterChange`).
- `executeCancel` enforces ownership for both SBO normal (connection identity) and SBOw (connection + origin identity).
- `handleSBOSelectRead` lazily clears a stale selection when the previous owner's connection is no longer active, allowing immediate re-selection by a new client.
- `isConnActive` helper queries the live `mms.Server.Connections()` list to determine whether a stored `*ServerConn` is still open.
- `mmsValuesEqual` helper compares two `*mms.Value` instances by type and byte content.

**Added**: `ControlHandler.SelectTimeout` — configurable per-control select reservation timeout.

When `SelectTimeout > 0` in a `ControlHandler`, that duration overrides `DefaultSelectTimeout` (30 s) for that specific control object. Allows tests and applications to use short timeouts without changing the global default.

**Fixed**: Panic containment for `ControlHandler` callbacks.

`callControlHandler` wraps every invocation of `OnSelect` and `OnOperate` in a `defer recover()`. A panic in application callback code is caught and returned as a `*ControlError` instead of crashing the server goroutine.

**Fixed**: Panic containment for `OnOverflow` report callback.

`deliver` in `report.go` wraps the `OverflowCallback` invocation in a `defer recover()`, preventing an application panic from terminating the report delivery goroutine.

**Fixed**: RCB write interceptor value-restore on rejection.

`internal/servermodel.registerRCB` now saves the previous store value before calling `vs.Set`, and restores it if the write interceptor (e.g. `ReportEngine.HandleRCBWrite`) returns an error. This prevents a rejected URCB `Resv` or `RptEna` write from leaving the value store in an inconsistent state.

**Fixed**: URCB reservation and enable ownership enforcement.

`ReportEngine.HandleRCBWrite` now enforces connection-scoped ownership for `Resv` and `RptEna` writes:
- `Resv=true` is rejected with `DataAccessErrorObjectAccessDenied` if another active connection already holds the reservation.
- `Resv=false` is rejected if the clearing client does not own the reservation.
- `RptEna=true` is rejected for URCBs if the enabling client is not the reservation owner.
- Stale reservations (owner disconnected) are released automatically so a new client can reserve immediately.

**Added**: BRCB replay on re-enable.

`ReportEngine.enableRCB` now replays all buffered entries to the enabling connection when a BRCB is re-enabled with a non-empty buffer. Replay is delivered asynchronously via `replayBRCBEntries` after a 150 ms delay (to ensure the `RptEna` write response reaches the client before the first replayed report). `ReportEngine.SetRCBBufMax` allows test code to shrink the buffer for overflow testing without changing the default.

**Added**: DPS and BCR CDCs to the interop fixture.

`interop/testdata/interop.icd` (and the matching `mms-interop` fixture) now includes:
- `GGIO1.DPS1` — double-point status (`Dbpos` 2-bit BitString, cdc=DPS).
- `MMTR1.TotVAh` — binary counter reading (`INT32U`, cdc=BCR).
- `brcb01` buffered report control block with `entryID=true` and `bufOvfl=true` in `OptFields`.

**Added**: Interop test coverage for new phases.

New test files gated behind `-tags=interop`:

- `interop/brcb_test.go` — `TestGoServer_BRCB_EntryID`, `_Replay`, `_Purge`, `_Overflow`.
- `interop/cdc_test.go` — DPS and BCR read tests in all four directions (adapter directions skip pending `mms-interop` image rebuild).
- `interop/quality_timestamp_test.go` — Quality validity states (good/invalid/questionable/detail-bits), UTC timestamp round-trip, quality flags (`LeapSecondsKnown`, `ClockNotSynchronized`), and fractional-second accuracy sub-tests.
- `interop/sbo_state_test.go` — Full SBO/SBOw state-machine suite: cancel by non-owner, configurable select timeout, repeated select, second-client contention, disconnect releases selection, SBOw `ctlVal` mismatch, SBOw second-client contention.
- `interop/urcb_reservation_test.go` — Double-reserve same/different connection, enable without ownership, disconnect releases reservation.
- `interop/urcb_integrity_test.go` — Integrity-period delivery, coexistence with dchg, disable stops timer.
- `interop/urcb_trigger_test.go` — Data-change, quality-change, data-update, no-dchg-on-same-value, multiple-trigger coalescing.
- `interop/multi_client_test.go` — Concurrent reads (5 clients), concurrent writes to independent variables, invoke-ID isolation (3 clients × 10 reads), disconnect-one-keeps-others.
- `interop/dataset_depth_test.go` additions — `TestGoServer_DS_WritePartialFail` (type-mismatch partial failure in `WriteMultiple`), `TestGoServer_DS_NestedDORead` (structured MX read of `TotW.mag`).

---

## v1.0.1

**Added**: MIT `LICENSE` with copyright `Copyright (c) 2026 OT Fabric`.

**Added**: `// SPDX-License-Identifier: MIT` headers on first-party Go sources (generated `scl/internal/raw` code left unchanged).

**Changed**: README license section and badge block for public release — added pkg.go.dev, removed Go Report Card, and switched Codecov to a tokenless public badge URL.

---

## v1.0.0

**Changed**: Bump dependencies to stable releases (`go-mms v1.0.0`, `go-cotp v1.0.1`).

**Added**: `DialOptions.IEDName` — when set, the client prepends the IED identifier to every MMS domain name it sends and strips it from domain names returned by the server. Callers can always use bare LD instance names regardless of whether the target is a stand-alone Go server (no prefix) or a full IEC 61850 server with a vendor IED name.

**Added**: SBO normal (select-before-operate, `ctlModel=2`) — `Client.Select` reads `SBO[CO]` and grants/denies ownership per connection; `Server.RegisterControl` with `CtlModelSBONormal` installs a read-interceptor that enforces single-owner semantics. `executeOperate` checks the owning connection identity for SBO normal and the originator identity for SBO enhanced, so both paths share a single control-execution function.

**Added**: SBO enhanced (select-before-operate with enhanced security, `ctlModel=4`) — `Client.SelectWithValue` sends an `SBOw[CO]` write containing a full Oper structure; `Server.RegisterControl` with `CtlModelSBOEnhanced` validates that the `ctlNum` in the subsequent `Operate` matches the one used at select time. Cancel clears the select reservation for both SBO models.

**Added**: `Client.Cancel` sends an MMS write to `Cancel[CO]`, releasing any SBO reservation held by the caller.

**Fixed**: `OperateParams` / `CancelParams` Oper structure encoding — `operTm` is now omitted from the encoded structure when not set, instead of sending a zero-time seventh element. Several IEC 61850 servers (including `libiec61850` and `iec61850bean`) define `OperSPC_Type` without `operTm` and reject a seven-element structure with `TypeInconsistent`.

**Fixed**: `Server.RegisterControl` now correctly handles the `CtlModelSBOEnhanced` (`ctlModel=4`) path: `executeOperate` validates ctlNum consistency between `SelectWithValue` and `Operate`, and `executeCancel` clears both `selectOwner` and `selectCtlNum`.

**Added**: General interrogation — `Client.TriggerGI` sends an `RptEna`+`GI` write sequence; the report engine emits a GI report carrying all dataset members with `ReasonGeneralInterrogation` set in the inclusion bits.

**Fixed**: Report engine multi-member dchg — writes to multiple dataset members in a single MMS Write now correctly produce one report containing all changed members rather than emitting separate per-member reports or silently dropping later changes.

**Added**: Server `SetVariableRead(domain, itemID, fn)` — overrides the MMS read function for an already-registered variable at runtime. Used internally by `RegisterControl` for SBO normal; also available to applications that need custom read-time behaviour.

**Changed**: `internal/servermodel.Register` now includes RP/BR functional-constraint groups in the LN `TypeSpec` so that external tools (e.g. `iec61850bean`) can discover URCBs via `GetVariableAccessAttributes`.

**Fixed**: `buildRCBFields` stores `DatSet` as a fully-qualified `domain/LNName$dsName` reference so that `iec61850bean`'s `processReport` can resolve the dataset from its `ServerModel`.

**Fixed**: SCL `ctlModel` DAI values are now emitted as enum name strings (`direct-with-normal-security`, `sbo-with-normal-security`, etc.) rather than ordinals, for compatibility with `iec61850bean`'s SCL parser.

**Changed**: Examples directory renamed from `_examples/` to `examples/`.

**Added**: `interop/` test suite — consumed via `-tags=interop`; exercises `go-iec61850` against live `libiec61850` and `iec61850bean` adapters from `mms-interop`. Covers: basic operations, URCB reporting (dchg, GI, multi-member), dataset depth, negative/error cases, direct control, SBO normal, and SBO enhanced (SBOw). See `INTEROP.md` for the full compatibility matrix.

**Added**: `.github/workflows/interop.yml` — CI workflow that runs the full interop suite against pinned `mms-interop` adapter images.

---

## v0.1.3

**Changed**: CI/release pipeline, SCL tooling, and documentation overhaul.

- Add GitHub Actions CI (`ci.yml`) and release (`release.yml`) workflows for package and binary releases.
- `sclgen` and `sclparse` binaries now embed full build metadata via ldflags (`version`, `tag`, `commit`, `buildDate`) and expose it through a dedicated `version` subcommand.
- Makefile build targets derive version from git tags instead of `version.txt` files.
- SCL model: add topology `LNode` references on `Substation`, `VoltageLevel`, and `Bay`; lossless `Private.InnerXML` capture.
- SCL validation: add topology LNode resolution, GOOSE/SMV `cbName` linkage checks; deprecate `scl.Validate()` in favour of `scl/validate.All()`.
- SCL CLI: add `list-goose`, `list-smv`, `list-connected-ap`, `list-types`, and `inspect` commands; deprecate `ParseWithOptions`/`ParseFileWithOptions`.
- Add content-based `DetectKind` for document classification.
- New `API.md` (merged from `ERRORS.md`); updated `KNOWN_LIMITATIONS.md`, `OBSERVABILITY.md`, `interop/README.md`.

---

## v0.1.2

**Changed**: Increase go-mms dependency to v0.1.4 and upstep ci and release flows (both package and binary)

---

## v0.1.1

**Fixed**: Pump go-mms v0.1.3 (Race condition in Client.Close / conclude handshake)

- When the reader loop received a ConcludeResponse, it signaled concludeCh and then returned (closing readerDone). Because Go's select picks randomly among ready cases, conclude() could non-deterministically hit the readerDone case and return a spurious "connection closed before conclude response" error. The fix drains concludeCh when readerDone fires before reporting failure.

---

## v0.1.0

**Changed**: N/A

- Initial release.

---
