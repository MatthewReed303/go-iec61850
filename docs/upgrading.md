# Upgrading

Behaviour changes between minor releases of go-iec61850 v1, and the
option that restores the previous behaviour where there is one. The
release notes are in [RELEASE.md](../RELEASE.md).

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
