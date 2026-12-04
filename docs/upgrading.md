# Upgrading

Behaviour changes between minor releases of go-iec61850 v1, and the
option that restores the previous behaviour where there is one. The
release notes are in [RELEASE.md](../RELEASE.md).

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

**To restore the previous behaviour.** Set
`ServerOptions.SynchronousReportBuffer` to true. This reintroduces the
issue above: a buffer call that blocks then blocks the whole server. Use
it only for a buffer that returns at once.
