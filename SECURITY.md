# Security Policy

## Supported releases

Security issues are addressed in the latest v1 patch release.

| Version | Supported |
|---------|-----------|
| Latest release | Yes |
| Older releases | No |

## Reporting a vulnerability

Please report security vulnerabilities **privately** rather than opening a
public GitHub issue.

Send a report to: **security@otfabric.io**

Include:

- A description of the vulnerability and its potential impact.
- Steps to reproduce or a minimal proof-of-concept.
- The affected version(s).

**Expected acknowledgement:** within 5 business days.

We will coordinate a fix and disclosure timeline with you. We aim to release a
patch within 90 days of confirmation.

## Scope

go-iec61850 is a protocol library that parses untrusted network data. The
following are in scope for this policy:

- Panics triggered by malformed MMS PDUs, IEC 61850 report payloads, GOOSE
  or Sampled Values frames, or SCL files.
- Memory exhaustion caused by peer-controlled allocations (e.g. unbounded
  datasets, oversized report queues, deeply nested SCL models).
- Incorrect control authorisation — a client operating a control object it
  should not have access to.
- Incorrect URCB/BRCB reservation enforcement allowing unauthorised report
  enabling.
- A client changing data it may only read: status (ST), measurands (MX),
  setting-group values (SG), service responses (SR), operate-received (OR)
  and extended definitions (EX) answer client writes with
  object-access-denied; the application changes them with
  `Server.SetValue`. `ServerOptions.AllowReadOnlyFCWrites` turns this off
  for simulators and test fixtures; never set it on a device.
- Data races exposed by the race detector.
- Any defect that allows a remote peer to crash or deadlock the server.

The following are **out of scope**:

- Vulnerabilities in dependencies not maintained by this project.
- Issues requiring physical access to the machine running the library.
- Theoretical attacks with no practical exploitation path.
- IEC 62351 role-based access control and layer-2 IEC 62351-6 GOOSE/SV
  authentication (not implemented; see below).
- Spoofed or replayed layer-2 GOOSE/SV frames: without IEC 62351-6, any
  host on the Ethernet segment can publish frames a subscriber accepts.
  Subscriber validation (APPID, gocbRef/svID, datSet, confRev, member
  types) protects against misconfiguration, not against an attacker.

In scope, on the other hand: a forged, tampered or replayed R-GOOSE/R-SV
SPDU that a `rsession.Transport` with a key provider accepts.

## Certification statement

go-iec61850 has not received a formal security audit or certification. The
implementation includes decoder strictness hardening, race-detector coverage,
fuzz testing, and panic containment in server callbacks, but no independent
security evaluation has been performed.

Optional TLS transport is provided through Go's standard `crypto/tls`
implementation. This is **not** equivalent to IEC 62351 conformance or
certification. Do not claim IEC 62351 compliance based solely on TLS transport
support.

## Deployment guidance

- **MMS** — expose port 102 only to trusted clients. Use
  `ServerOptions.Authenticate` to check the association (ACSE)
  authentication value, and `iso.WithTLSConfig` (go-mms) on the listener
  for confidentiality; a client sets it with `DialOptions.ISO`. Configure
  control models (SBO, enhanced security) for every operable object and
  decide who may do what with `ServerOptions.Authorize`
  ([Decision points](#decision-points)): without it, the library does not
  decide who may operate, write or enable what.
- **Restricting destinations** — an application that lets users choose
  which IED to reach should enforce its allowlist in `DialOptions.Dialer`,
  for example a `net.Dialer` with a `Control` hook, which sees the resolved
  IP right before connecting; checking the host name before `Dial` leaves a
  DNS-rebinding gap. `Dial` is the only path that opens a connection: reports
  arrive on the same association, and GOOSE/SV are layer 2.
- **GOOSE and SV** — these are layer-2 multicast without authentication.
  Run them on a dedicated, physically or VLAN-separated process bus;
  restrict which ports may source the multicast addresses (switch port
  security, IEEE 802.1X); do not bridge the process bus to IT networks.
- **R-GOOSE and R-SV** (`rsession`) — keep the default: a key provider and
  no `Insecure`. HMAC authenticates but does not encrypt, so the values
  are readable on the network. Generate keys of at least 32 random octets,
  distribute them out of band, change them with the old and the new key
  both held at the receivers, and log `OnReject`. Change the key well
  before 2^32 SPDUs (about 10 days of an R-SV stream at 4800 SPDUs/s):
  a sender refuses to reuse an SPDU number under one key. Give each new
  key a new ID. Set `MulticastTTL` no
  higher than the routed path needs. The replay window follows the
  authenticated stream (key ID, APPID and control block reference, all
  signed), not the source address: an SPDU accepted once is refused from
  every address with the default configuration. Give each publisher's
  control blocks their own APPID or reference (they have them in a
  consistent SCL), size `Config.MaxSenders` above the streams a receiver
  hears under its held keys and watch `Stats.StreamsRefused`, and remove
  old keys from the provider after a key change, which frees their
  windows. `Config.AllowedSenders` (the publishers' addresses) and
  `Config.SingleSenderPerKey` (when each key is used by one publisher)
  restrict further; filter each subscription on its publisher with
  `Src: rsession.SourceMAC(publisherIP)`.
- **Raw socket privileges** — publishers and subscribers need
  `CAP_NET_RAW` on Linux or `/dev/bpf*` access on macOS/BSD. Grant the
  capability to the binary (`setcap cap_net_raw+ep`) instead of running
  as root.
- **Resource limits** — every input from a peer or a file is bounded; the
  limits, their defaults and the options that raise them are in
  [Limits](#limits). Keep the defaults unless a peer or a file requires
  larger values. An SCL file from an untrusted source may expand to
  `scl.DefaultMaxExpandedNodes` nodes, several gigabytes of memory: set a
  lower `ServerModelOptions.MaxExpandedNodes` (and `FlattenOptions`,
  `goose.SCLOptions`, `sv.SCLOptions`) for such files.
- **Application code** — the library calls hooks, providers, handlers
  and `Metrics` under a recover and answers the request with an error when
  a call does not return normally; it logs the call with its stack at
  error level and counts it (`Server.Stats`, the subscription counters).
  Alert on these counters: the state the application code held at that
  moment is as the code left it. A call that ends its goroutine with
  `runtime.Goexit` is counted too; on an association's goroutine it ends
  that association, and a control it held is released. The GOOSE and SV
  publishers and server engines and the setting group engine call the
  `Transport` (and through an `rsession.Transport` its `KeyProvider`), the
  `Metrics` and the `Logger` (its `slog.Handler`, `WithAttrs` included) with none of their locks held, and the transport's `HardwareAddr` is read once by `EnableGOOSE`/`EnableSV`. Since v1.32.0 the GOOSE
  `Transport`, the `Metrics`, the `Logger` and the clocks run on goroutines
  of the publisher, subscriber or server, behind bounded queues: a slow
  call does not hold up `Server.SetValue`, the writes and controls of any
  association, the reception of other subscriptions or `Server.Close`. The
  reports, logs, GOOSE and SV that a setting group activation or a
  confirmed edit reaches run without the SGCB's lock: the SGCB writes and
  FC=SE writes of that logical device wait for them, its FC=SE reads and
  the engine's getters do not.
- **Application code that is slow** — the report engine calls no
  application code while it holds its locks (since v1.29.0): an
  application `ReportBuffer` is staged and called on the engine's
  goroutines, log records are written after the locks are released and
  the `Clock` is read before them. A buffer, log handler or clock that
  blocks holds up only its own call: the RCB whose buffer it is, or the
  request that logged. `ServerOptions.SynchronousReportBuffer` is ignored
  since v1.32.0 (before, it brought back the calls of the buffer under the
  lock). Since v1.32.0 the server's `Logger` and `Clock` run on goroutines
  of their own as well (OBSERVABILITY.md). Alert on
  `ServerStats.ReportBufferStageOverflows`: report entries lost because
  the buffer did not keep up.

## Decision points

Who may do what is the application's decision; the library knows the
operation and asks. Each point below is nil by default (nothing is
asked, as before v1.25.0) and supplemental: it can only refuse what
IEC 61850 and the server allow.

| Decision point | Asked | What it decides on | Refusal on the wire |
|---|---|---|---|
| `ServerOptions.Authenticate` (go-mms `Authenticator`) | once per association, at the AARQ | the ACSE authentication value, the TLS peer certificate, the AP-titles | the association is rejected |
| `iso.WithConnectionAuthorizer` (go-mms) on the listener | once per connection, before the AARQ | the transport (address, TLS state) | the connection is closed |
| `ServerOptions.Authorize` (`Authorizer`, since v1.25.0) | once per ACSI operation, before its effect: each variable of a Read or Write (GetDataValues, SetDataValues, the control block and setting group services), each control service (Select, SelectWithValue, Operate, TimeActivatedOperate, Cancel), and every other confirmed MMS request (directories, data set definition, journals, files) | the `AuthorizationRequest`: association, ACSI service, reference, FC, control block attribute, the decoded command | DataAccessError object-access-denied for that variable; for a control service a LastApplError with AddCause no-access-authority, then the DataAccessError; for another service a ServiceError access/object-access-denied |
| `ServerOptions.MMS.Authorize` (go-mms `Authorizer`) | every confirmed MMS request, before `Authorize` | the MMS request | as go-mms refuses |
| `ControlHandler` callbacks | per control service, after `Authorize` | the command and the device | the LastApplError the callback's `*ControlError` names |
| `SettingGroupHandler` callbacks | per SelectActiveSG, SelectEditSG, ConfirmEditSGValues, after `Authorize` | the logical device and the group | a DataAccessError for the write (object-access-denied for a callback that does not return normally) |
| `rsession` `KeyProvider` | per R-GOOSE/R-SV key ID the transport does not hold, on a resolver goroutine, and again every `KeyRefresh` for the keys it holds (a `KeyRing` per SPDU) | the key ID | SPDUs under that key are refused and reported to `OnReject` |

A decision that panics refuses; one that calls `runtime.Goexit` refuses
and ends the association. A decision that allows after the association
ended, after `Server.Close` or after `Server.Shutdown` started refuses
with `ErrDecisionEnded`. A decision of `Authorize` that has not returned
within `ServerOptions.AuthorizeTimeout` (5 s by default, at most 1 min;
since v1.36.0) refuses with a reason matching `ErrDecisionTimedOut`; it
is counted until it returns, and the next decisions of its association
are refused without calling it meanwhile. No option removes the bound. A refusal leaves the association open, and its
error text stays local (logged, and in `SecurityEvent.Err`).

Three allowed operations grant more than themselves and are not asked
again: an enabled report control block delivers reports until it is
disabled, its association ends (a URCB) or the server closes; a
TimeActivatedOperate operates at operTm; a data set a peer created
stays until deleted or its association ends, and every access to it is
asked again. An application ends such a grant with
`ReportEngine.HandleRCBWrite` (RptEna false), `Server.CancelTimeActivatedOperate`
or by aborting the association (`mms.ServerConn.Abort`).

The library decides these itself, before `Authorize`, as IEC 61850-7-2
says: the control model (ctlModel, selection ownership by the
association, the parameters of the selection, MaxOperDelay), report
control block reservation by the association, the edit setting group of
the association, writes to read-only FCs. Those refusals are answered on
the wire; the control refusals are also reported as `SecurityControl` events
([OBSERVABILITY.md](OBSERVABILITY.md#security-events)).

A control service the control model would accept is decided by
`Authorize` before the control leaves its state (IEC 61850-7-2:2010
20.2.1, 20.2.2 a), 20.3.3 a), 20.4 a): the access authority is determined
on receipt), and the state is checked again after the decision. While
the decision runs, and while its `SecurityEvents` observer runs, the
control is not reserved: a refused request never holds it, and the other
associations' commands for it are served (since v1.32.0; before, the
control was Selecting, Testing or WaitActivation meanwhile).

### Identity

| Identity | Kind | Where |
|---|---|---|
| TLS peer certificate | verified when `AuthContext.PeerCertificateVerified` | `AuthorizationRequest.Conn.AuthContext()` |
| ACSE password | validated by `Authenticate` | `Conn.AuthToken()`, what `Authenticate` returned |
| calling and called AP-title, AE-qualifier | claimed | `Conn.AuthContext()` |
| orCat, orIdent of a control (IEC 61850-7-2 Origin) | claimed by the peer | `AuthorizationRequest.Control.Origin` |
| remote address | address | `ConnectionEvent.RemoteAddr`, `Conn.AuthContext().RemoteAddr` |

An authorization that should hold for a person or a device uses what
`Authenticate` validated or a verified certificate, never orIdent alone:
any client can send any orIdent.

### IEC 62351

TLS for MMS (the transport profile of IEC 62351-4; see [Certification statement](#certification-statement)) is go-mms's: `iso.WithTLSConfig`
on the listener and in `DialOptions.ISO`; the certificate checks are
crypto/tls's and the application's `Authenticate`. IEC 62351-6
authentication of GOOSE and SV on layer 2 is not implemented
([KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md#goose-and-sampled-values)):
any station on the process bus can publish any GOOSE or SV stream, and a
subscriber's checks (stNum, sqNum, confRev, timeAllowedToLive,
simulation) detect inconsistency, not a forged sender. R-GOOSE and R-SV
(`rsession`) authenticate each SPDU with HMAC-SHA256 (IEC TR
61850-90-5); they do not encrypt.

## Limits

Each limit applies when its option is zero (or negative); the option
raises or lowers it. The defaults are chosen above what a real substation
sends or holds, so that only an input far outside it meets them. An
input beyond a limit is refused with an error that matches the package's
`ErrLimitExceeded`, or dropped and counted, as the table says; the
association, subscription or parse in progress is not otherwise
affected. Limits of the MMS layer (PDU size, outstanding requests,
nesting, value counts) are go-mms's:
[go-mms LIMITS.md](https://github.com/otfabric/go-mms/blob/main/LIMITS.md).

| Limit | Default, and why | Option | Enforced in | Test |
|---|---|---|---|---|
| Size of a file `ReadFile` holds in memory | 256 MiB: the files an IED serves (COMTRADE records, logs, SCL) are a few tens of MB at most. Beyond it: refused before the read when announced, else stopped; `ErrLimitExceeded`, file closed | `FileLimits.MaxSize` in `DialOptions` / `ClientOptions` | `Client.ReadFile` (`file.go`) | `TestReadFile_MaxFileSize`, `TestReadFile_EndlessFileAllocation` |
| Bytes beyond the size FileOpen announced | 64 MiB: a file that grows while it is read (a log being appended) grows by far less. `ErrLimitExceeded`, file closed | `FileLimits.SizeTolerance` | `ReadFile`, `DownloadFile` | `TestDownloadFile_StopsBeyondAnnouncedSize` |
| Consecutive FileRead answers without data that announce more | 64: a server sends one only while data is not ready yet. `ErrLimitExceeded`, file closed | `FileLimits.MaxEmptyChunks` | `ReadFile`, `DownloadFile` | `TestDownloadFile_StopsAfterEmptyChunks` |
| Buffered segments of the segmented reports of a subscription | 64 MiB over all its partial reports (at most 64, one per RptID; a 65th drops the oldest), estimated from the decoded values (256 bytes per value plus its content: octets of strings, bit strings and boolean arrays, 8 bytes per object identifier arc): a report of the largest data sets is a few MB. Dropped, `PartialReportsDropped` | `SubscribeReportOptions.MaxSegmentBytes` | client report reassembly (`report.go`) | `TestReportSegments_ByteBudget`, `TestReportSegments_DefaultsAndEstimate`, `TestReportSegments_VariableLengthValuesCounted`, `TestValueFootprint_UpperBound` |
| Entries `ReadJournalAll` and `ReadJournalAfterAll` collect | 1,000,000 entries and 256 MiB estimated (entry IDs, tags, decoded values), so a server that keeps sending pages cannot grow the result without bound. `ErrLimitExceeded`; a page cursor already used is refused | `JournalLimits.MaxEntries`, `JournalLimits.MaxBytes` in `DialOptions` / `ClientOptions` (negative: no limit) | `Client.ReadJournalAll`, `ReadJournalAfterAll` (`journal.go`) | `TestReadJournalAll_MaxEntries`, `TestReadJournalAll_MaxBytes`, `TestReadJournalAll_CursorNotAdvancing` |
| Cost of building the model tree | one pass over the name list of each logical device, linear in the number of names; the context is checked every 4096 names or nodes, its error returned | the context of `Tree` / `TreeWithOptions` | `Client.Tree`, `TreeWithOptions` (`browse.go`) | `TestBuildLDTree_LinearInItems`, `TestBuildLDTree_ContextEnds`, `TestTree_ContextEndsDuringBuild` |
| Time from the first to the last segment of a report | 60 s: a server sends the segments of a report back to back. Dropped, segments released, `PartialReportsDropped` | `SubscribeReportOptions.SegmentTimeout` | client report reassembly | `TestReportSegments_ReassemblyTimeLimit` |
| Segments of one report | 65536 (SubSeqNum is 16 bits). Dropped, `PartialReportsDropped` | none | client report reassembly | `TestReportSegments_OtherDropsAndClose` |
| Report channel of a subscription | 64 reports. Overflow policy (`OverflowDropNewest` by default), `ReportsDropped` | `SubscribeReportOptions.QueueSize`, `OverflowPolicy` | `ReportSubscription` | `TestSubscribeReport_QueueOverflow`, `TestReportSubscription_StatsCountDrops` |
| Time a request the client gave up stays unanswered | 30 s (go-mms v1.24.0, since v1.34.0): a request whose context ended keeps its place on the association until the server answers it, so a server that never answers would hold it for as long as the association lasts. Then the association ends; `Client.Err` matches `ErrClosed` and `mms.ErrInvokeTimeout`. This includes the cleanup requests `ReportSubscription.Close` and `Client.Close` give up after 5 s. A negative value is an error of `Dial` | `DialOptions.MMS.MMS.AbandonedRequestTimeout` (no value disables it) | go-mms `Client` | `TestReportSubscriptionClose_SilentPeerEndsAssociation` |
| How far ahead an operTm may be | 24 hours: a time activated operate is scheduled seconds to hours ahead. Refused, AddCause time-limit-over, the control as it was | `ControlHandler.MaxOperDelay` | server Operate (`control_server.go`) | `TestControl_MaxOperDelay` |
| Integrity period a client writes | 100 ms at the least, IntgPd 0 allowed, so a client cannot make the server produce integrity reports or journal entries at an unbounded rate. A non-zero IntgPd below it is refused with object-value-invalid; the periods of the model (SCL) are not checked | `ServerOptions.MinIntegrityPeriod` (negative: no minimum) | BRCB, URCB and LCB writes (`report_engine_write.go`, `journal_lcb.go`) | `TestRCBIntgPdMinimum`, `TestRCBIntgPdMinimumOptions`, `TestRCBIntgPdModelNotChecked`, `TestLCBIntgPdMinimum` |
| Sample rate a client selects for an MSVCB | 96000 samples/s, the highest IEC 61869-9 preferred rate, or the SCL rate of the MSVCB when that is higher. Checked when the MSVCB is enabled, not per SmpRate or SmpMod write; refused with object-value-invalid | `SVOptions.MaxSamplesPerSecond` (negative: no bound) | `SVEngine` (`sv_server.go`) | `TestSVServerMaxSamplesPerSecond`, `TestSVServerMaxSamplesPerSecondOptions` |
| ConfRev of a GoCB or MSVCB | 4294967295 (INT32U). A change that would take it further is refused with object-value-invalid, so the control block stays enablable | none | `GOOSEEngine`, `SVEngine` | `TestGOOSEServerConfRevOverflow`, `TestSVServerConfRevBound` |
| Connections `ListenAndServe` serves at once | 1024: an IED serves a few SCADA, gateway and engineering clients. Closed at once, before `OnConnect`, `ConnectionsRefused` | `ServerOptions.MaxConnections` | `Server.ListenAndServe` (`server.go`) | `TestServer_MaxConnections` |
| Associations the server holds at once | `MaxConnections` (1024 by default), passed to go-mms as `MaxAssociations` when that is not set. The AARQ of one more is answered with AARE rejected-transient (go-mms) | `ServerOptions.MMS.MaxAssociations`, 1 to `mms.MaxAssociationsLimit` (65535); `NewServer` refuses a larger bound | `NewServer` (`server.go`), go-mms `Server` | `TestServer_MaxConnectionsBoundsAssociations` |
| Associations of one source at once | 8, or the association bound less one when that is smaller (go-mms v1.25.0, since v1.35.0). One source is an IPv4 address or an IPv6 /64; connections without a remote address count as one source together. The AARQ of one more from that source is answered with AARE rejected-transient (go-mms) | `ServerOptions.MMS.MaxAssociationsPerSource`, from 1 to the bound less one when the bound is above 1; `NewServer` refuses a share of the bound or more | go-mms `Server` | `TestServer_AssociationsPerSource` |
| Pause after a temporary accept error | 5 ms doubling to 1 s, as `net/http`; reset by an accepted connection | none | `Server.ListenAndServe` | `TestServer_AcceptBackoff` |
| BRCB buffer | 1000 entries, no byte limit; the oldest entry goes, `BufOvfl` | `ServerOptions.NewReportBuffer` (`NewMemoryReportBuffer(entries, bytes)`) | report engine | `TestMemoryReportBuffer_EntryLimit`, `TestMemoryReportBuffer_ByteLimit` |
| Changes of an application BRCB buffer waiting to be applied | 1000 per BRCB; an entry created beyond it is lost, `BufOvfl`, `ServerStats.ReportBufferStageOverflows` | `ServerOptions.ReportBufferStage` | report engine | `TestReportBufferStage_OverflowSetsBufOvfl`, `TestBufferStage_RemoveAndPurge` |
| Time an `Authorizer` decision takes | 5 s (since v1.36.0): a decision answers within a request's time. One that has not returned refuses its operation (`ErrDecisionTimedOut`), is counted in `ServerStats.AuthorizerAbandoned` while it runs, and the next decisions of its association are refused without calling it until it returns (`AuthorizerNotCalled`) | `ServerOptions.AuthorizeTimeout`, at most `MaxAuthorizeTimeout` (1 min); a negative or larger value is an error of `NewServer`; no value removes the bound | `serverSecurity.call` (`server_security.go`) | `TestAuthorizer_BoundedAtEveryDecisionPoint`, `TestAuthorizer_TimeoutOption`, `TestNewServer_AuthorizeTimeoutRange` |
| Streams a GOOSE subscription supervises | 4096: the largest substations publish a few thousand GOOSE streams in all, which a subscription without filters sees. A frame of a new stream is dropped, `StreamsRefused`, `FrameDropped("streams")`; known streams go on | `goose.SubscriptionConfig.MaxStreams` | `goose.Subscriber` | `goose` `TestMaxStreams_Boundaries`, `TestMaxStreams_NewStreamAtLimitAllocatesNothing` |
| Streams an SV subscription supervises | 4096: a process bus carries some hundreds of SV streams; the limit also bounds the supervision scan. As GOOSE | `sv.SubscriptionConfig.MaxStreams` | `sv.Subscriber` | `sv` `TestMaxStreams_Boundaries`, `TestMaxStreams_NewStreamAtLimitAllocatesNothing` |
| GOOSE decoding | nesting depth 16, 4096 data elements (`goose.DefaultLimits`); `ErrLimitExceeded` | `goose.SubscriberConfig.Limits` | `goose.Decode`, subscriber | `TestDecodeLimits` |
| SV decoding | 64 ASDUs per frame, samples up to the frame payload (`sv.DefaultLimits`); `ErrLimitExceeded`. A zero field of `SubscriberConfig.Limits` takes its default | `sv.SubscriberConfig.Limits` | `sv.Decode`, subscriber | `sv` `TestDecodeErrors`, `TestSubscriberLimitsPerField` |
| SV svID and datSet | 129 octets (VisibleString129, IEC 61850-9-2 Table 14). `ErrInvalidPDU` on decode, `ErrInvalidValue` on encode, `ErrInvalidConfig` in `NewPublisher` | none (`sv.MaxIDLength`) | `sv` decoder, encoder, publisher | `sv` `TestIDLength` |
| `l2.Demux` port queue | 4096 frames per port (`l2.DefaultDemuxQueue`), by frame count, not octets: about 6 MiB of 1500-octet frames, more with jumbo frames. Dropped and counted (`DemuxStats.Overflow`) | the queue length of `l2.NewDemux` | `l2.Demux` | `l2` `TestDemux` |
| Subscriber event queues | 256 events; dropped and counted (`DroppedEvents`, `QueueDrops`) | `QueueSize`, `EventQueue` | `goose`, `sv` subscriptions | `TestSubscriberOnlyStateChangesAndOverflow`, `TestSubscriberSimulationAndChannels` |
| R-GOOSE/R-SV senders | any address (off): the source address is not covered by the signature, so the deployment sets it (see Deployment guidance). Refused before verification, `NotAllowed` | `rsession.Config.AllowedSenders` | `rsession.Transport` | `TestHandle_NotAllowedBeforeVerification`, `TestAllowedSenders_IPv4Mapped` |
| R-GOOSE/R-SV replay window per stream | per stream: SI, key ID, and the type, APPID and control block reference (gocbRef, svID of the first ASDU) of each payload, all covered by the signature; never the source address. An SPDU accepted once is refused from every address, `ErrReplay`; publishers that share a key are accepted side by side when their APPIDs or control blocks differ | none | `rsession.Transport` | `TestReplayWindow_RefusedFromNewSourceAddress`, `TestReplayWindow_PublishersSharingKeyAccepted`, `TestHandle_SameSPDUFromSeveralSenders`, `TestStreamOf`, `TestControlBlockRef`, `FuzzTransportHandle` |
| R-GOOSE/R-SV replay window per key | per stream (off). With it, one window per SI and key ID whatever the payloads, for a key used by one publisher | `rsession.Config.SingleSenderPerKey` | `rsession.Transport` | `TestHandle_SameSPDUFromSeveralSenders`, `TestSingleSenderPerKey_OneWindowPerKey` |
| R-GOOSE/R-SV replay window | 64 SPDU numbers below the highest accepted, compared as plain 32-bit unsigned values: a number below the window is old, never ahead. `ErrReplay` | none; `rsession.Config.ReplayResetAfter` accepts a lower number after that much silence | `rsession.Transport` | `TestReplayWindow`, `TestReplayWrap`, `TestReplayOldNumberFarBehind`, `TestReplayRestartAfterSilenceBelowTop` |
| SPDU numbers sent under one key | 2^32: numbers do not repeat under a key. After 0xffffffff, `Send` fails with `ErrLimitExceeded` until a key with another ID is current; numbering goes on at 0. An R-SV stream of 4800 SPDUs/s uses them up in about 10 days: rotate keys before | none | `rsession.Transport.Send` | `TestTakeNumberNoRepeatUnderKey`, `TestSendNoNumberRepeatUnderKey` |
| R-GOOSE/R-SV replay state | 1024 streams. A window is not forgotten while its key is held; the windows of a key that is no longer held (removed from a `KeyRing`, answered as not held by the provider) are forgotten. With no room, an SPDU that starts a new stream is refused, `ErrLimitExceeded`, `StreamsRefused`; the streams kept go on | `rsession.Config.MaxSenders` | `rsession.Transport` | `TestReplayEviction`, `TestReplayWindow_RefusedAfterStreamPressure`, `TestReplayWindow_FullRefusesNewStream`, `TestReplayWindow_KeyRingRemovalFreesWindows`, `TestReplayWindow_ProviderDropFreesWindows`, `TestReplayGuard_ForgetsOnlyUnheldKeys` |
| R-GOOSE/R-SV receive queue | 1024 frames; dropped and counted | `rsession.Config.Queue` | `rsession.Transport` | `TestQueueFull` |
| R-GOOSE/R-SV key IDs waiting for a lookup | 16, with an application `KeyProvider` (a `KeyRing` needs no lookup); a key ID already waiting is not queued again. The SPDUs of one source, an IPv4 address whatever the port or an IPv6 /64, hold at most 2 of them, queued or being looked up, so that it takes 8 sources to fill the queue. A key ID over either bound is not looked up and its SPDU is refused as `ErrUnknownKey`: `KeyLookupsDropped`, `KeyLookupsOverShare`. The source is the datagram's UDP source address, which a sender that forges addresses chooses: the bound per source applies to senders that do not, and the queue's bound to all | `rsession.Config.KeyLookupsPerSource` (negative: the queue's bound only) | `rsession.Transport` | `TestKeyLookupShare_OneSource`, `TestKeyLookupShare_OtherSourceServed`, `TestKeyLookupShare_EightSourcesFillQueue`, `TestKeyLookupShare_SourcePrefix`, `TestReceive_BlockingKeyLookupHoldsNoStream` |
| SCL document size | 1 GiB: substation documents are a few hundred MB at the most. Refused, `scl.ErrLimitExceeded`; a file's size is checked before it is read | `scl.ParseOptions.MaxBytes` | `scl.ParseBytes`, `ParseFileOpts`, `Parse`, `ParseWithOptions` | `TestParse_MaxBytesBoundary`, `TestParseWithOptions_ReaderStopsAtMaxBytes`, `TestParseFileOpts_LargeFileRefusedBeforeRead` |
| SCL element nesting, also of skipped content | 1024: the SCL schema nests about a dozen levels. Refused, `scl.ErrLimitExceeded` | `scl.ParseOptions.MaxDepth` | `scl` parse | `TestParse_MaxDepthBoundary`, `TestParse_DeepSkippedContentAllocation` |
| SCL diagnostics returned | all; with the option, parsing and validation stop adding them once the list is full | `scl.ParseOptions.MaxDiagnostics` | `scl` parse and semantic validation | `TestParse_MaxDiagnosticsBoundary`, `TestParse_MaxDiagnosticsEveryPass` |
| Name quoted in an SCL diagnostic | 256 bytes: schema names are at most 64 characters. Cut at a character boundary, ends with "…" | `scl.ParseOptions.MaxDiagnosticName` (parse); `scl/index` and `scl/validate` use the default | `scl` parse, `scl/index.Build`, `scl/validate` | `TestParse_DiagnosticNameBoundary`, `TestCapName`, `TestBuild_DiagnosticNamesCapped`, `TestAll_DiagnosticNamesCapped` |
| Nodes of an SCL type expansion | 33,554,432 DO, SDO, DA and BDA instances (for a server model also report control block instances; `scl.Flatten` counts one more node per 256 bytes of a row's path): the vendor files of the test data expand to about 32,000 nodes for their largest IED, so this is above a thousand such IEDs. Stopped: `expansion-limit` row and diagnostic, or the model is refused with `ErrLimitExceeded` | `scl.FlattenOptions.MaxExpandedNodes`, `ServerModelOptions.MaxExpandedNodes`, `goose.SCLOptions`, `sv.SCLOptions` | `scl.Flatten`, `NewServerModelFromSCL`, `ControlBlocksFromSCL` | `TestFlatten_MaxExpandedNodesBoundary`, `TestFromSCL_MaxExpandedNodesBoundary`, `TestNewServerModelFromSCL_MaxExpandedNodes`, `goose`/`sv` `TestControlBlocksFromSCL_ExpansionBudget`, `TestFlatten_PathBytesCount`, `TestFromSCL_ReportInstancesCount` |
| Type references one path of an SCL type expansion follows | 64 (a DO's DOType, each SDO's DOType, each Struct DA's or BDA's DAType): the common data classes of IEC 61850-7-3 nest them less than ten deep. Stopped: `expansion-limit` row and diagnostic, or the model is refused with `ErrLimitExceeded` | `scl.FlattenOptions.MaxTypeDepth`; the server model and `ControlBlocksFromSCL` use `scl.DefaultMaxTypeDepth` | `scl.Flatten`, `NewServerModelFromSCL`, `goose`/`sv` `ControlBlocksFromSCL` | `TestFlatten_TypeChainDepth`, `TestFromSCL_TypeChainDepth` |


## Disclosure policy

We follow coordinated disclosure. We request that you allow a reasonable fix
window before public disclosure. We will credit reporters in release notes
unless they prefer to remain anonymous.
