# Known Limitations

What `go-iec61850` does not do, or does only partly, as of v1.19. Each item
is a deliberate scope decision or a documented gap; behaviour that deviates
from a peer stack is listed in [INTEROP.md](INTEROP.md) and
[COMPATIBILITY.md](COMPATIBILITY.md).

## Protocol scope

- **MMS, GOOSE and Sampled Values** — this library implements IEC 61850
  over MMS (ISO 9506), GOOSE (IEC 61850-8-1, see [GOOSE.md](GOOSE.md)) and
  Sampled Values (IEC 61850-9-2, see [SV.md](SV.md)), and both over
  UDP/IP as R-GOOSE/R-SV (IEC TR 61850-90-5 session protocol, package
  `rsession`, see [GOOSE.md](GOOSE.md#r-goose-and-r-sv-over-udp)).
- **No ACSI mapping completeness guarantee** — not every ACSI service defined
  in IEC 61850-7-2 is mapped. The library focuses on the services needed for
  practical client/server use cases.

## Client limitations

- **Control: per-client sequence state** — the control models (direct,
  SBO, SBOw, normal and enhanced security) are typed APIs (`Operate`,
  `Select`, `SelectWithValue`, `Cancel`, and `OperateWait`, which waits for
  the CommandTermination). An Operate or Cancel without a ctlNum reuses
  the ctlNum of the last `SelectWithValue` of that control on the same
  `Client` only. Whether operTm is sent is learned once per control with
  GetVariableAccessAttributes; when the server does not answer it, operTm
  is sent only for a time-activated operate (non-zero `OperTm`).
  `ReadLastApplError` is deprecated: LastApplError is a transient
  VMD-specific variable (IEC 61850-8-1 20.11), so it returns the last one
  this client received. Once the client sends a control or subscribes to
  reports, it owns the MMS client's InformationReport handler.
- **Data sets: SetDataSetValues is one MMS Write** —
  `WriteDataSet` sends one Write of the named variable list; the server
  decides per member. `@name` data sets are scoped to the association and
  never cached.
- **No automatic model discovery caching persistence** — the client cache is
  in-memory only and does not survive process restarts.
- **`DialOptions.Dialer` covers only the TCP connect** — the COTP, ACSE
  and MMS handshakes run on the returned connection; TLS
  (`iso.WithTLSConfig`) is not reachable from `DialOptions`: dial with
  go-mms `iso.Dial` (`iso.WithDialer`, `iso.WithTLSConfig`) and wrap the
  result with `NewClient`, or return a `tls.Conn` from the dialer. `Client` built with
  `NewClient` dials nothing, and the server ignores the dialer.
- **One subscription per RptID** — the client routes InformationReports
  to subscriptions by RptID. The server, not the client, arbitrates RCB
  ownership between associations (see the report limitations below).
- **Reports: accepted by RptID** — a received report is matched to a
  subscription by its RptID; one with an RptID
  no subscription has is dropped and logged at Debug, with no counter.
  Nothing on the association authenticates a report beyond the
  association itself (Authenticate, TLS). The client reports no
  security events.

## Server limitations

- **Authorization: what `ServerOptions.Authorize` does not decide**
  (since v1.25.0) — it decides each operation an association requests
  (see SECURITY.md, Decision points), with these limits:
  - It is not asked per report, per log entry or per CommandTermination:
    an enabled report control block delivers until it is disabled, its
    association ends (a URCB) or the server closes; an application ends
    it with `ReportEngine.HandleRCBWrite` or by aborting the association.
  - A variable of a Write is decided before its value is checked against
    its type, so a refused write of a wrong type is answered
    object-access-denied, not type-inconsistent.
  - The library's own refusals of report, log and setting group control
    block writes (reservation, the edit group, values) have no
    `SecurityEvent`; they are answered on the wire. The control services'
    refusals have one (`SecurityControl`).
- **LCB and QueryLog: no association ownership** — a log control block
  has no reservation in IEC 61850-7-2 §17.3, and any association may
  write it or query its log; decide per association with
  `ServerOptions.Authorize` (`SetLCBValues`, `QueryLog`).
- **Reports: no persistent BRCB buffer, no ResvTms/Owner** — the report
  engine implements the IEC 61850-7-2 §17.2 URCB and BRCB state machines
  per association, including BufTm (see API.md "Report engine"), with
  these limits:
  - The default BRCB buffer is in memory (`NewMemoryReportBuffer`: 1000
    entries, optionally a byte limit) and does not survive a server
    restart; EntryIDs restart at 1. No persistent `ReportBuffer` ships;
    one supplied through `ServerOptions.NewReportBuffer` is continued
    after a restart.
  - An application `ReportBuffer` is staged (since v1.29.0): changes not
    yet applied when the process ends are lost, entries created while
    `ServerOptions.ReportBufferStage` changes wait are lost (BufOvfl),
    and the engine keeps the ID, time and GI flag of every entry the
    buffer holds in memory.
  - BufTm treats FC=MX members like FC=ST: a second change of a member
    within BufTm sends the pending report. The alternative the standard
    allows for MX, replacing the value in the pending report, is not
    offered.
  - The optional BRCB attributes ResvTms and Owner (IEC 61850-7-2
    Table 37 c3/c4) are not modelled: a BRCB is reserved only by the
    association that enables it, and released when it disables it or the
    association ends.
  - Segmentation uses the server's configured MMS `MaxPDUSize` (default
    65000), not the size negotiated with each client, which go-mms does
    not expose per connection. A data set member whose value does not fit
    one PDU is not reported. Over a `transport/iso` `Listener` go-mms
    negotiates at most 65,475 octets (go-mms v1.11.0), so keep `MaxPDUSize`
    at or below that there: a report segment above it is larger than the
    connection carries.
  - Association loss is detected when `Server.Serve` returns, when a
    report cannot be sent, and by a one-second check of the go-mms
    connection list; a connection served by `mms.Server` directly can keep
    its RCBs up to one second.
  - An indexed ReportControl with ClientLN entries creates the instances
    `<name>01..<name>NN` but does not pre-assign them to those clients.
  - Without attribute trigger options in the model (SCL DA
    dchg/qchg/dupd), the reason for inclusion is derived by comparing the
    member value.
  - A client write of a constructed attribute (for example
    `LN$CF$DO$cmp`) stores and notifies its leaves one by one, as
    `SetValue` would: each changed leaf of a data set member is a GOOSE
    state change and a report of its own, also with BufTm above 0 (a
    second change of a member sends the pending report), and a
    concurrent reader can see the structure partly written.
- **Controls: process response is a model, not supervision** — control
  handlers (`RegisterControl`) follow the states of IEC 61850-7-2 Table 47
  (select, tests, time-activated wait, execution until the
  CommandTermination), with CF sboTimeout, sboClass and operTimeout. The
  Check conditions run when the request asks for them and the
  registration supplies them (`CheckInterlock`, a CILO via
  `Interlocking`, `CheckSynchro`, an RSYN via `Synchrocheck`): the
  interlocking algorithm itself (which positions a CILO depends on) is
  the application's, and the CILO and RSYN values are read from the
  value store, which the application or a GOOSE subscription keeps
  current; a waiting synchrocheck reads the RSYN release every 10 ms.
  The Select of SBO with normal security (a Read of SBO) carries no
  Check, so no check runs at it. Other operative tests of 7-2 20.2.1
  (Beh, blocking, local/remote) are not evaluated; use `OnSelect` and
  `OnOperate`. Without `OnOperate` the server mirrors ctlVal into
  `stVal` (BOOLEAN to Dbpos for a DPC) when it fits stVal's type, with
  `t`, `ctlNum` and `origin`; the opt-in `ProcessResponse` adds a DPC's
  travel through intermediate-state, an operation counter and
  position-reached, nothing else (no Beh mirror, pulse output or
  OpOpn/OpCls). APC, BSC and other CDCs need an `OnOperate`. A Cancel of
  a time activated operate before operTm sends no
  TimeActivatedOperate termination. A selection held by an association
  that ended is released when its `Server.Serve` returns (also for
  `ListenAndServe`, which serves every connection through it); for a
  connection given to `mms.Server` directly, it is released at the next
  control service on that object, and `stSeld` stays TRUE until then. A
  time activated operate that still waits for its operTm when its
  association ends is ended at the same points, as a Cancel would end it:
  the object returns to unselected, the operate is not executed and no
  termination is sent (the standard leaves this case to the device; the
  operate cannot be confirmed to a client that is gone). The application
  ends a waiting time activated operate with
  `Server.CancelTimeActivatedOperate`; an operTm further ahead than
  `ControlHandler.MaxOperDelay` (24 hours by default) is refused with
  time-limit-over. Choices where the standard is
  ambiguous follow libiec61850; see [INTEROP.md](INTEROP.md#control-model-choices).
- **Application code runs under a recover, with its own state as it
  left it** — hooks, providers, handlers and `Metrics` (API.md "Server
  methods") are called under a recover; a call that does not return
  normally is answered with the service's error. State the application
  code itself held at that moment (a lock of its own, a value half
  written) stays as it left it. Code registered directly on `Server.MMS()`
  is called as it is. The `slog.Handler` of `Logger` is called on the
  library's log goroutine (since v1.32.0), under a recover.
- **Setting groups: value banks in memory** — the server keeps one value
  bank per setting group (IEC 61850-7-2 §16, built from SCL `Val sGroup`)
  with the SGCB services and the edit reservation per association. Limits:
  - The banks are in memory. IEC 61850-8-1 §16.1 wants the groups
    non-volatile; an application persists them in `OnConfirmEdit` and
    restores them with `SettingGroupEngine.SetSettingGroupValue`.
  - A group switch changes each setting with its own `SetValue`: with
    BufTm 0 every changed setting is a report and a GOOSE state change
    of its own, not one per switch.
  - SetEditSGValue of a whole data object (an FCD, `LN$SE$DO`) is refused
    (object-access-denied); FCDA writes, leaf or constructed, work.
  - `Val sGroup` is read on DAI elements, not on DA/BDA template values.
  - A read of the bare LN name returns its FC=SE component also when the
    association has no edit group selected, as libiec61850 serves it;
    reads of the FC-group (`LN$SE`), a data object (`LN$SE$DO`) or an
    attribute get a negative response then (IEC 61850-7-2 16.2.2.5).
  - No independent stack in the pinned iec61850-interop images exercises
    the SGCB services, so the banks have own tests only.
- **Journals: in memory, no EVENT-DATA entries** — log control blocks
  (FC LG, IEC 61850-8-1 §17.3) select what is journaled; the journal
  itself has these limits:
  - `MemoryJournalProvider` keeps entries in memory; "LogEntries shall be
    non-volatile" (8-1 §17.3.3.4.1) is up to a persistent provider.
  - LogEna transitions and power-up are not journaled as EVENT-DATA
    Event Transition Records (8-1 §17.3.3.4.3): go-mms journal entries
    carry DATA only.
  - The SCL LogControl `reasonCode` attribute is kept in the model but
    does not change the journal: IEC 61850-8-1 Table 65 does not map
    OptFlds and "forces the reasonCodes to always appear in the Log".
  - The LCB status attributes (OldEntrTm, NewEntrTm, OldEnt, NewEnt) are
    updated when the journal engine adds an entry; entries added with
    `MemoryJournalProvider.AddEntry` directly show up there with the next
    one.
  - Control operations are not journaled automatically.
- **File serving requires external provider** — file MMS services are
  enabled by setting `ServerOptions.FileProvider` (or `MMS.FileProvider`).
  No built-in filesystem-backed provider is included; applications must
  implement the `mms.FileProvider` interface.
- **No dynamic server model updates** — the server model is immutable after
  construction. Named variable lists that clients define (domain or
  association scope) are kept by go-mms in memory and are not persisted.

## GOOSE and Sampled Values

- **No decision per frame** — a GOOSE or SV subscriber has no decision
  point: without IEC 62351-6 nothing in a layer-2 frame identifies its
  sender, and a decision on the source MAC would decide on an address
  any station can send. The subscriber's checks (stNum, sqNum, confRev,
  timeAllowedToLive, simulation, the stream filters) are reported as
  events and counters (OBSERVABILITY.md); they detect inconsistency, not
  a forged sender. A publisher's `T` must not go back across a restart
  (IEC 61850-7-2 18.2.3.5: T changes with each new state): while the
  timeAllowedToLive of the last accepted frame runs, a lower stNum is a
  restart only with a later `T`, so the states of a publisher whose clock
  restarted at the same or an earlier time are out of order, not
  delivered, until the stream times out (`EventTimeout`); its next frame
  is then a restart (since v1.36.0; before, they stayed out of order
  until stNum passed the last accepted one). A publisher whose `Clock` or transport calls
  `runtime.Goexit` stops and is closed; its control block's GoEna or
  SvEna stays as it was.
- **No layer-2 IEC 62351-6 security (open, to do)** — layer-2 GOOSE and SV frames are
  neither signed nor encrypted: the 62351-6 extension (the security bits
  of Reserved 1, Reserved 2 and the extension after the APDU) is not
  implemented, because IEC 62351-6 was not available to implement it from
  ([ADR 0001](docs/adr/0001-routable-goose-sv.md#layer-2-iec-62351-6-extension-in-reserved-12));
  the reserved fields and the SV `security` field are carried opaquely.
  Protect the process bus at the network layer (VLANs, port security,
  separate switches), or use R-GOOSE/R-SV. Status: open, to do. Blocked
  on the IEC 62351-6 specification (preferably the 2020 edition): no
  reference implementation of the layer-2 extension exists to follow
  instead (libiec61850 and Wireshark do not parse it; dscsystems does not
  implement it).
- **R-GOOSE / R-SV: authentication only** — package
  `rsession` signs and verifies SPDUs with HMAC-SHA256 (80, 128, 256 bits).
  Not implemented: AES-GMAC, AES-GCM encryption, tunnelled and management
  SPDUs, several APDUs per SPDU on send, IEC 62351-9 (GDOI) key
  distribution (keys come from a `KeyProvider`), and SCL `IP` addresses of
  R-GOOSE/R-SV control blocks. The wire layout follows the IEC TR
  61850-90-5 structure as libiec61850, Wireshark and dscsystems implement
  it, since 90-5 itself was not available. `interop/rsession_test.go`
  exchanges it with dscsystems/go-iec61850 (both directions, GOOSE and
  SV, versions 1 and 2, the three HMACs) and libiec61850 against the
  pinned iec61850-interop v1.6.1 images in CI. libiec61850 at the pinned
  revision interoperates only with HMAC-SHA256-128 and -256 towards it and
  version 2 HMAC-SHA256-128 from it: it sends version 2 only, no
  HMAC-SHA256-80 signature, an HMAC-SHA256-256 signature length of 16
  (refused here as malformed), and an APDU length two octets too long
  (accepted here on the last element only); see COMPATIBILITY.md⁹. A restarted publisher's SPDUs are
  refused as replays until the key changes, unless `ReplayResetAfter` or
  `InitialSPDUNumber` is used. The replay windows are kept in memory: a
  receiver that restarts starts each stream's window at the first SPDU of
  that stream it receives, which may be an earlier SPDU under a key still
  held, and accepts the ones after it until the live stream's next SPDU
  moves the window past them. A window is
  forgotten only when its key is no longer held, so a receiver that hears
  more streams under its held keys than `Config.MaxSenders` (1024)
  refuses the new ones (`Stats.StreamsRefused`); a key ID that is used
  again after it was removed starts with no windows. Publishers that
  share a key and publish the same APPID with the same control block
  reference share one window. Multicast needs Linux, macOS or a BSD.
  The bound per source of the key IDs waiting for a lookup
  (`Config.KeyLookupsPerSource`) counts by UDP source address, which the
  signature does not cover and a sender can forge; the queue's own bound
  holds whatever the address.
- **Raw Ethernet only on Linux, macOS and the BSDs** — Linux uses
  `AF_PACKET` and needs `CAP_NET_RAW` (or root); macOS/BSD use BPF and need
  read/write access to `/dev/bpf*`. Other platforms (Windows) return
  `ErrUnsupportedPlatform`; the in-memory `Hub` works everywhere.
- **GOOSE** — no GSSE and no GOOSE management APDUs
  (GetGoReference/GetGOOSEElementNumber). The fixed-length encoding
  (IEC 61850-8-1:2011 Annex A.3, `fixedOffs`) is implemented but sends
  FLOAT32 in 5 octets (not the 4 of Table A.2), limits OCTET/VISIBLE
  STRING members to 20/35 octets and is not verified against an
  independent fixed-length implementation. Without VLAN parameters in
  the GSE address frames are sent untagged.
  Received GOOSE values are not mapped into a server model (no `ExtRef` /
  `InRef` binding); applications map them from subscriber events.
- **Sampled Values** — multicast control blocks (MSVCB) only: no unicast
  SV (USVCB, `SendUSVMessage`); an SCL `SampledValueControl` with
  `multicast="false"` is skipped with a model warning. The server's SV engine publishes the
  dataset values from its value store at `smpRate`; waveform sources feed
  the engine's publishers (`SVEngine.Publisher`) directly. Software timing
  is subject to OS scheduling: the publisher paces on an absolute schedule
  and counts late and skipped samples, but it is not a substitute for a
  hardware merging unit with PTP or 1PPS synchronisation.

## SCL limitations

- **Supported schema versions** — the SCL parser has bindings for IEC 61850-6
  schema versions 1.7, 2007B, 2007B4 and 2007C5. A document in the IEC
  namespace with another version tuple (2007A, 2007B5, a non-2007 version) is
  detected as unknown and parsed with the closest bindings, with a
  `schema-fallback` warning; elements those bindings do not define are
  ignored. A foreign namespace or a malformed release is refused.
- **Encodings** — SCL files are read as UTF-8 (declared as UTF-8, utf8 or
  US-ASCII); other encodings such as ISO-8859-1 are refused with an error
  naming the encoding. An `SCL` root without the IEC namespace is refused
  unless `ParseOptions.AssumeSCLNamespace` is set (then parsed with a
  `namespace-assumed` warning).
- **Validation is semantic, not XSD** — `ValidateRequired` checks the
  required attributes of the normalized model whose schema type cannot be
  empty (and, for a parsed document, a missing `Header` element), and
  `ValidateKind` the content a file kind needs; there is no full XML Schema
  validation (patterns, enumerations, element order).
- **Normalized model coverage** — the normalized model covers IEDs, access
  points, servers, logical devices, logical nodes (LN0 and regular LN),
  data objects (DOI/DAI/SDI), datasets, report control blocks, GSE control
  blocks, SMV control blocks, log control blocks, setting control,
  substations (with voltage levels, bays, conducting equipment),
  topology LNode references, communication (sub-networks, connected APs,
  GSE/SMV addresses), and full data type templates (LNodeType, DOType,
  DAType, EnumType). Private elements keep their `type` and `source`
  attributes; their content is not kept (`Private.InnerXML` is empty).
  Vendor namespaces of the root element are kept in `DocumentMetadata`.
- **Elements not in the normalized model** — some SCL elements are parsed
  from XML by the raw types but are not mapped into the normalized model:
  `Inputs`, `ClientLN`, `ExtRef`, `History`, `Text`, `Function`,
  `SubFunction`, `PowerTransformer`, `GeneralEquipment`, `ConnectivityNode`.
  These are accessible only via raw XML unmarshalling.
- **No XSD schema validation** — the parser performs structural XML parsing
  and the semantic checks listed under Validation in scl/README.md
  (selected XSD keys and keyrefs, required attributes, type references,
  FCDA resolution, control block and address checks); it does not validate
  against the official IEC XSD schema files. Not checked: DOI/DAI
  uniqueness (the model does not keep `ix`), LogControl `datSet`
  references, ExtRef/Inputs (not in the model), most XSD patterns and
  enumerations (only the address P patterns), the IEC 61850-7-4/7-3
  mandatory-content rules for LN classes and CDCs, and array `count`
  (flattened as one element).
- **Round-trip fidelity** — `scl.Generate` preserves the model structure but
  may not reproduce the exact formatting, namespace prefixes, or ordering of
  the original XML file. GSE and SMV control blocks are not serialized by
  `Generate`.
- **Extension preservation** — vendor `Private` elements keep `Type` and
  `Source`; their content is not kept (`InnerXML` is empty after
  parsing), and `Generate` does not write `Private` elements. Vendor
  namespaces from the root element are captured in `DocumentMetadata`.
  However, vendor-specific child elements outside of `Private` (using
  custom XML namespaces) may be captured by `ExtraElements` in raw types
  but are not individually surfaced in the normalized model.
- **Content-based kind detection** — `DetectKind` classifies documents by
  content (IED count, substation presence, communication bindings) but
  cannot distinguish ICD from IID without application-level context.

## Value handling

- **No automatic type coercion** — reading a `FLOAT32` as `Int64()` returns
  an error, not a coerced value. Use the correct accessor for each type.
- **Quality bit strings** — a quality of fewer than 13 bits decodes with
  the missing bits 0 (IEC 61850-8-1 8.2); bits beyond 13 are ignored.
- **Timestamp precision** — timestamps are decoded to Go `time.Time` which
  has nanosecond precision. Sub-nanosecond IEC 61850 time accuracy bits are
  preserved in `TimeQuality.TimeAccuracy` but not reflected in the `Time` field.
- **No time-synchronisation integration** — protocol timestamps come from
  the `Clock` in `ServerOptions` / `ClientOptions` / `DialOptions`. The
  default `SystemClock` is the host time flagged "clock not synchronised"
  (TimeQuality 0x2a), since the library does not read chrony, ptp4l or
  the kernel NTP state; an application that knows its sync state supplies
  a `Clock` (`ClockWithQuality`). Timers use the monotonic clock, not the
  `Clock`.

## Concurrency

- **Client is goroutine-safe** — all Client methods are safe for concurrent use.
- **ValueStore is goroutine-safe** — server-side ValueStore uses read-write
  mutexes for safe concurrent access. Values are aliased (not copied) on
  Get/Set; callers must copy if mutation is needed.
- **Server runtime engines are goroutine-safe** — report, control, setting
  group, and journal engines are safe for concurrent use. Lock ordering is
  documented and verified with race-detector stress tests.
- **Server.Model() returns shared state** — the returned model pointer must
  not be mutated after server creation.
- **Callbacks off the shared goroutines** — since v1.31.0 no option runs
  the client's report callbacks on go-mms's reader, nor `OnDecodeError`,
  a GOOSE `Handler` or an SV `OnASDU` on the goroutine that receives the
  frames; `Close` of GOOSE and SV subscriptions and subscribers and of an
  `l2.Demux` is bounded (5 seconds). The queues between them are bounded,
  so a consumer that does not keep up loses reports, events and samples;
  every loss is counted and announced on the next item delivered
  (`ReportIndication.LostBefore` and `ClientLostBefore`,
  `goose.Event.LostBefore`, `sv.Sample.Dropped`, `sv.Event.LostBefore`).
  How many items a queue absorbs is set by its length and by how long the
  consumer stalls, not guaranteed. API.md, "Report subscription" and
  "Subscriber", and docs/upgrading.md.
- **Observations are bounded, not guaranteed** — since v1.32.0 the
  `Metrics` and `Logger` of GOOSE and SV publishers and subscribers, and
  the server's and client's `Logger`, are delivered through bounded
  queues off the goroutines that send, receive or serve. A hook that
  does not keep up loses observations: counted in `ObservationStats`
  and `ServerStats.LogRecordsDropped`, not announced. The library's own
  counters (`Subscriber.Counters()`, `PublisherState`) count every frame.
  A stamp from a configured clock is at most 100 ms old, advanced by the
  host's monotonic clock; a clock that does not answer for 10 s gives
  host time marked not synchronised.
- **GOOSE frames beyond the send queue** — a GOOSE publisher whose
  transport does not keep up drops frames beyond `SendQueue` (default
  32), counted in `PublisherState.SendDropped`; the retransmissions
  restore the state once the transport accepts frames again.
- **Close of the server and its control tasks** — `Server.Close` waits up
  to 5 seconds for the background tasks of controls (`OnExecute`, a
  time-activated operate and its checks), and `Shutdown` within its
  context; neither waits for the task it is called on, which it
  recognises by the goroutine. A `Close` called from a goroutine that
  such a task waits for is not recognised: it waits for that task until
  its bound. Not waiting for a task that is already in application code
  when `Close` is called, whatever goroutine calls it, would change what
  `Close` waits for, and is not done on v1. `Shutdown` called from a
  callback on a request's goroutine with a context that is not the
  callback's, nor derived from it, waits for that request until the
  context ends (see `ControlHandler` and `SettingGroupHandler`).

## Interoperability

- **Tested against software stacks only** — MMS client and server
  behaviour is tested against pinned libiec61850, iec61850bean, dscsystems,
  iec61850-rust and cbsigma adapters, GOOSE against the libiec61850,
  dscsystems, iec61850-rust and cbsigma publishers and subscribers, and SV
  against the libiec61850, dscsystems and iec61850-rust ones (see
  [INTEROP.md](INTEROP.md) and [COMPATIBILITY.md](COMPATIBILITY.md)).
  Interoperability with physical IEDs and vendor stacks has not been
  formally validated, and the library has no UCA conformance
  certification.
