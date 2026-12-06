# API Reference

Complete public API reference for `go-iec61850`.

---

## Table of Contents

- [Connection](#connection)
- [Browse and Model Discovery](#browse-and-model-discovery)
- [Read and Write](#read-and-write)
- [Datasets](#datasets)
- [Reports](#reports)
- [Control](#control)
- [Setting Groups](#setting-groups)
- [Journals](#journals)
- [Files](#files)
- [Caching](#caching)
- [Values and Types](#values-and-types)
- [Object References](#object-references)
- [Functional Constraints](#functional-constraints)
- [GOOSE control blocks (client)](#goose-control-blocks-client)
- [SV control blocks (client)](#sv-control-blocks-client)
- [Server](#server)
- [GOOSE package](#goose-package)
- [SV package](#sv-package)
- [L2 package](#l2-package)
- [SCL Package](#scl-package)
- [SCL Index Package](#scl-index-package)
- [SCL Validate Package](#scl-validate-package)
- [Errors](#errors)

---

## Connection

### Dial

```go
func Dial(ctx context.Context, addr string, opts DialOptions) (*Client, error)
```

Connects to an IEC 61850 MMS server at the given address. Options go-mms
refuses (a negative `MMS.MMS.AbandonedRequestTimeout`, or a negative
`iso.WithHandshakeTimeout` in `ISO`) are an error matching
`ErrInvalidArgument` and `mms.ErrInvalidArgument`, before anything is
dialled (since v1.34.0).

### NewClient

```go
func NewClient(mmsClient *mms.Client, opts ClientOptions) (*Client, error)
```

Wraps an existing `go-mms` client with IEC 61850 semantics.

### Client lifecycle

```go
func (c *Client) Close(ctx context.Context) error
func (c *Client) Abort(ctx context.Context) error
func (c *Client) MMS() *mms.Client
func (c *Client) Done() <-chan struct{} // closed when the association has ended
func (c *Client) Err() error            // why it ended; nil while it is up
func (c *Client) FlushLogs(ctx context.Context) error // waits for the queued log records (since v1.32.0)
```

`Close` refuses new requests and closes every report subscription
locally first (its `Reports` channel is closed); then it disables the
RCBs the subscriptions enabled and releases the URCBs they reserved,
until `ctx` ends and for 5 seconds at the latest, and closes the MMS
connection of a client made with `Dial`. `Abort` closes the
subscriptions locally and sends nothing.

When the association ends without `Close` (the server concludes or
aborts it, or the connection is lost), `Done` is closed and every report
subscription is closed: a consumer ranging over `Reports` stops. `Err`
then matches `ErrClosed` and the go-mms error (for example
`mms.ErrClosed`); a new request or subscription is refused with
`ErrClosed`, and `Close` returns without waiting for the server.

A request whose context ends before the server answers is given up; it
keeps its place on the association until the server answers it. When it
is still unanswered `MMS.MMS.AbandonedRequestTimeout` after the give-up
(30 s by default; go-mms v1.24.0, since v1.34.0), the association ends:
`Done` is closed and `Err` matches `ErrClosed` and `mms.ErrInvokeTimeout`.
This includes the requests the client gives up itself: the remote cleanup
of `ReportSubscription.Close` and `Close` (5 s). Against a server that
never answers, a `ReportSubscription.Close` ends the association 35 s
after it began, that of an `mms.Client` given to `NewClient` too.
`Client.MMS().AbandonedRequestStats()` counts these requests.
`DialOptions.MMS.MMS.AbandonedRequestTimeout` sets the bound: zero means
30 s, a positive value is the bound, a negative value is refused; no
value disables the bound.

### DialOptions

```go
type DialOptions struct {
    MMS        mms.DialOptions
    Logger     *slog.Logger // also passed to MMS when MMS.Logger is nil
    Strictness StrictnessOptions
    Cache      CacheStrategy
    IEDName    string
    Retry      mms.RetryPolicy // passed to iso.WithRetry; zero value: one attempt
    Metrics    mms.Metrics     // used when MMS.Metrics is nil
    MaxTPDULength int          // COTP TPDU size proposed; 0 → 1024, 65531 → omitted
    Dialer func(ctx context.Context, network, addr string) (net.Conn, error) // passed to iso.WithDialer; nil: net.Dialer
    Clock  Clock // stamps control T; nil: SystemClock (see Clock)
    FileLimits FileLimits // ReadFile and DownloadFile; zero fields: defaults (see Files)
    JournalLimits JournalLimits // ReadJournalAll and ReadJournalAfterAll; zero fields: defaults (see Journals)
    ISO []iso.Option // appended after the options above, e.g. iso.WithTLSConfig (since v1.25.0)
}
```

`ISO` passes go-mms transport options to the dial, after those the
fields above set: `iso.WithTLSConfig` for MMS over TLS (IEC 62351-4
transport profile), selectors, a handshake timeout. An option that does
not apply to a dial (a listener option such as
`iso.WithConnectionAuthorizer`) fails the dial.

`Metrics` (or `MMS.Metrics`) is called under a recover: a call that does
not return normally is logged with its stack at error level and loses
that event.

`Dialer` opens the TCP connection (once per attempt, network `"tcp"`, the
address given to `Dial`) in place of a zero `net.Dialer`: use it for a
destination allowlist, a proxy, socket options or an in-memory transport. Its
error is wrapped by `Dial`, so `errors.Is` matches it. An allowlist refusal is
retried like any other error unless `Retry.Retryable` says otherwise.

`Retry` covers TCP connect, COTP handshake and MMS association per attempt;
errors another attempt cannot fix (`mms.IsRetryable`) return at once. Each
retry is logged at Warn, then `Retry.OnRetry` is called.
`mms.DefaultRetryPolicy()` is a reasonable reconnect policy. Per-request
timeouts are set with `MMS.RequestTimeout`; `Client.MMS().Done()` and
`Err()` report the end of the association.

### ISO addressing

`Dial` sends the addressing IEC 61850 IEDs expect (go-mms defaults since v1.4.0, the
values libiec61850 sends): T-selector `0001`/`0001` and TPDU size 1024 in the
COTP CR, S-selector `0001`, P-selector `00000001`, AP-titles `1.1.1.999` /
`1.1.1.999.1`, AE-qualifier 12. An IED configured otherwise is reached by
setting `MMS.Transport.RemoteTSelector` and `MMS.ISO.Remote*`, or from its SCL:

```go
const (
    PTypeOSITSEL, PTypeOSISSEL, PTypeOSIPSEL = "OSI-TSEL", "OSI-SSEL", "OSI-PSEL"
    PTypeOSIAPTitle, PTypeOSIAEQualifier     = "OSI-AP-Title", "OSI-AE-Qualifier"
)

func ParseSelector(s string) ([]byte, error)         // "0001" → 00 01; "" → omit
func ParseAPTitle(s string) (mms.APTitle, error)     // "1,3,9999,23" or "1.3.9999.23"
func ApplySCLAddress(opts *mms.DialOptions, ap scl.ConnectedAP) error
```

`ApplySCLAddress` copies the ConnectedAP's OSI-TSEL, OSI-SSEL, OSI-PSEL,
OSI-AP-Title and OSI-AE-Qualifier (IEC 61850-8-1 Table 132) into the remote
(called) options; absent P-types keep the defaults. A non-nil empty selector or
AP-title omits the parameter. Errors match `ErrInvalidArgument`.

### ClientOptions

```go
type ClientOptions struct {
    Logger     *slog.Logger
    Strictness StrictnessOptions
    Cache      CacheStrategy
    IEDName    string
    Clock      Clock      // stamps control T; nil: SystemClock
    FileLimits FileLimits // ReadFile and DownloadFile; zero fields: defaults (see Files)
    JournalLimits JournalLimits // ReadJournalAll and ReadJournalAfterAll; zero fields: defaults (see Journals)
}
```

### CacheStrategy

```go
type CacheStrategy int

const (
    CacheNone     CacheStrategy = iota // no caching
    CacheExplicit                       // cache on explicit RefreshCache call
    CacheLazy                           // cache on first access per LD
)
```

### StrictnessOptions

```go
type StrictnessOptions struct {
    RejectUnknownFC        bool
    VerifyReportCandidates bool
}
```

---

## Browse and Model Discovery

```go
func (c *Client) ListLogicalDevices(ctx context.Context) ([]LogicalDevice, error)
func (c *Client) ListLogicalNodes(ctx context.Context, ld string) ([]LogicalNode, error)
func (c *Client) ListDataObjects(ctx context.Context, ld, ln string) ([]DataObject, error)
func (c *Client) ListChildren(ctx context.Context, ref Ref) ([]BrowseNode, error)
func (c *Client) Tree(ctx context.Context) (*ModelNode, error)
func (c *Client) TreeWithOptions(ctx context.Context, opts TreeOptions) (*ModelNode, error)
func (c *Client) FindPaths(ctx context.Context, query FindQuery) ([]Ref, error)
func (c *Client) GetVariableType(ctx context.Context, ref Ref) (*mms.TypeSpec, error)
```

`Tree` and `TreeWithOptions` build the model of each logical device in
one pass over its name list, in time linear in the number of names, and
check `ctx` while they build it: when `ctx` ends they return its error.
The item list a cached client keeps is copied for each caller.

### LogicalDevice

```go
type LogicalDevice struct {
    Name string
}
```

### LogicalNode

```go
type LogicalNode struct {
    Name string
    LD   string
}

func (ln LogicalNode) Ref() Ref
```

### DataObject

```go
type DataObject struct {
    Name      string
    Reference Ref
    FC        FunctionalConstraint
    Children  []DataObject
}
```

### ModelNode

Recursive tree representation of the full server model.

```go
type ModelNode struct {
    Name      string
    Reference Ref
    FC        FunctionalConstraint
    FCs       []FunctionalConstraint
    Type      *mms.TypeSpec
    Children  []*ModelNode
}
```

### BrowseNode

```go
type BrowseNode struct {
    Name      string
    Reference Ref
}
```

### TreeOptions

```go
type TreeOptions struct {
    LDFilter   string
    MaxDepth   int
    IncludeFCs bool
}
```

### FindQuery

```go
type MatchMode int

const (
    MatchGlob  MatchMode = iota
    MatchRegex
)

type FindQuery struct {
    Pattern   string
    MatchMode MatchMode
    FC        FunctionalConstraint
    LDFilter  string
    MaxDepth  int
}
```

---

## Read and Write

### Single operations

```go
func (c *Client) Read(ctx context.Context, ref Ref) (*Value, error)
func (c *Client) ReadRaw(ctx context.Context, ref Ref) (*mms.Value, error)
func (c *Client) ReadComponent(ctx context.Context, ref Ref, component string) (*Value, error)
func (c *Client) Write(ctx context.Context, ref Ref, value *mms.Value) error
```

### Bulk operations

```go
func (c *Client) ReadMultiple(ctx context.Context, refs []Ref) ([]ReadResult, error)
func (c *Client) WriteMultiple(ctx context.Context, requests []WriteRequest) ([]WriteResult, error)
func HasDuplicateRefs(refs []Ref) bool
```

### ReadResult

```go
type ReadResult struct {
    Ref   Ref
    Value *Value
    Err   error
}
```

### WriteRequest / WriteResult

```go
type WriteRequest struct {
    Ref   Ref
    Value *mms.Value
}

type WriteResult struct {
    Ref     Ref
    Success bool
    Err     error
}
```

---

## Datasets

```go
func (c *Client) ListDataSets(ctx context.Context, ld string) ([]string, error)
func (c *Client) GetDataSet(ctx context.Context, ld, dsName string) (*DataSet, error)
func (c *Client) ReadDataSet(ctx context.Context, ld, dsName string) ([]DataSetValue, error)
func (c *Client) CreateDataSet(ctx context.Context, ld, dsName string, members []DataSetMember) error
func (c *Client) DeleteDataSet(ctx context.Context, ld, dsName string) error
func (c *Client) WriteDataSet(ctx context.Context, ld, dsName string, values []*mms.Value) ([]error, error)
```

A `dsName` beginning with `@` (`"@ds1"`) is a non-persistent data set of
the association (IEC 61850-7-2 13.2.2.2): `ld` is not needed, it is visible
to this client only and the server deletes it when the association ends.
`CreateDataSet` checks the name (1-32 characters after `LN$` or `@`, a
letter first, `A-Za-z0-9_`), the 64-character MMS item limit and the member
FCs before any request (`ErrInvalidArgument`). `WriteDataSet` is
SetDataSetValues: one Write of the list, one error per member (nil or a
`*DataAccessError`).

`GetDataSet` wraps `ErrNotFound` when the server answers that the data set
does not exist (MMS access/object-non-existent or definition/object-undefined);
the `*mms.ServiceError` stays in the chain.

### DataSet

```go
type DataSet struct {
    Reference string
    Deletable bool
    Members   []DataSetMember
}
```

### DataSetMember

```go
type DataSetMember struct {
    Ref      Ref
    DomainID string
    ItemID   string
}
```

### DataSetValue

```go
type DataSetValue struct {
    Member DataSetMember
    Value  *Value
    Err    error
}
```

---

## Reports

### RCB operations

```go
func (c *Client) ListReports(ctx context.Context, ld string) ([]string, error)
func (c *Client) ListReportsVerified(ctx context.Context, ld string) ([]string, error)
func (c *Client) GetReportControlBlock(ctx context.Context, ld, rcbItemID string) (*ReportControlBlock, error)
func (c *Client) SetReportControlBlock(ctx context.Context, ld, rcbItemID string, update RCBUpdate) error
func (c *Client) TriggerGI(ctx context.Context, ld, rcbItemID string) error
func (c *Client) ReserveURCB(ctx context.Context, ld, rcbItemID string) error
func (c *Client) ReleaseURCB(ctx context.Context, ld, rcbItemID string) error
```

### Subscriptions

```go
func (c *Client) SubscribeReport(ctx context.Context, rptID string, opts SubscribeReportOptions) (*ReportSubscription, error)
```

### ReportControlBlock

```go
type ReportControlBlock struct {
    Reference string
    Type      RCBType
    RptID     string
    RptEna    bool
    DatSet    string
    ConfRev   uint32
    OptFlds   OptFlds
    BufTm     uint32
    SqNum     uint32
    TrgOps    TrgOps
    IntgPd    uint32
    GI        bool
    Resv      bool
    ResvTms   int32
    EntryID   []byte
    PurgeBuf  bool
    Owner     []byte
}
```

### RCBType

```go
type RCBType int

const (
    RCBBuffered   RCBType = iota
    RCBUnbuffered
)

func (t RCBType) String() string
func (t RCBType) FC() FunctionalConstraint
```

### RCBUpdate

```go
type RCBFieldMask uint32

const (
    RCBFieldRptID    RCBFieldMask = 1 << iota
    RCBFieldRptEna
    RCBFieldDatSet
    RCBFieldOptFlds
    RCBFieldBufTm
    RCBFieldTrgOps
    RCBFieldIntgPd
    RCBFieldGI
    RCBFieldResv
    RCBFieldPurgeBuf
    RCBFieldEntryID
    RCBFieldResvTms
)

type RCBUpdate struct {
    Fields   RCBFieldMask
    RptID    string
    RptEna   bool
    DatSet   string
    OptFlds  OptFlds
    BufTm    uint32
    TrgOps   TrgOps
    IntgPd   uint32
    GI       bool
    Resv     bool
    PurgeBuf bool
    EntryID  []byte
    ResvTms  int32
}
```

`SetReportControlBlock` writes the selected attributes one by one in this order: RptEna=FALSE (when `RptEna` is selected and false), Resv, ResvTms, RptID, DatSet, OptFlds, BufTm, TrgOps, IntgPd, PurgeBuf, EntryID, RptEna=TRUE, GI. The configuration attributes, Resv, PurgeBuf and EntryID "may not be written when RptEna=TRUE" (IEC 61850-8-1 Tables 61 and 63), so changing them on an enabled RCB needs an update with `RCBFieldRptEna` and `RptEna: false` first. A GI is only accepted on an enabled RCB (IEC 61850-7-2 §17.2.2.13). The first error stops the sequence; a refused write is a `*mms.DataAccessError` with the server's code.

`ResvTms` is in seconds (IEC 61850-7-2 §17.2.2.17) and exists on BRCBs only; `GetReportControlBlock` reads it as signed or unsigned and reads Owner whether or not ResvTms precedes it.

`ReportIndication` of a segmented report is the reassembled report: the inclusion bit strings of the segments are OR-ed (each segment carries the full-width bit string with the bits of its own members, IEC 61850-8-1 §17.2.1) and the values, data references and reasons are put back in member order. Segments with different inclusion widths or overlapping members are rejected.

### OptFlds

```go
type OptFlds uint16

const (
    OptFldSeqNum       OptFlds = 1 << iota
    OptFldTimeStamp
    OptFldReasonCode
    OptFldDataSet
    OptFldDataRef
    OptFldBufOvfl
    OptFldEntryID
    OptFldConfRev
    OptFldSegmentation
)

func (o OptFlds) Has(flag OptFlds) bool
func (o OptFlds) String() string
```

### TrgOps

```go
type TrgOps uint8

const (
    TrgOpDataChanged    TrgOps = 1 << iota
    TrgOpQualityChanged
    TrgOpDataUpdate
    TrgOpIntegrity
    TrgOpGI
)

func (t TrgOps) Has(flag TrgOps) bool
func (t TrgOps) String() string
```

### SubscribeReportOptions

```go
type OverflowPolicy int

const (
    OverflowDropNewest OverflowPolicy = iota
    OverflowDropOldest
    OverflowBlock
    OverflowCallback
)

type RptMatchMode int

const (
    RptMatchExact RptMatchMode = iota
    RptMatchGlob
)

type SubscribeReportOptions struct {
    QueueSize      int
    OverflowPolicy OverflowPolicy
    OnOverflow     func(*ReportIndication)
    MatchMode      RptMatchMode
    CloneReports   bool
    AutoEnable     bool
    GIOnSubscribe  bool
    ReserveURCB    bool
    LD             string
    RCBItemID      string
    MaxSegmentBytes int           // buffered segments of all partial reports; 0: DefaultMaxSegmentBytes (64 MiB)
    SegmentTimeout  time.Duration // first to last segment; 0: DefaultSegmentTimeout (60 s)
}
```

A segmented report (SubSeqNum, MoreSegmentsFollow) is buffered until its
last segment, one partial report per RptID: a subscription whose pattern
matches several report control blocks reassembles their interleaved
segments separately. A partial report that would take the buffered
segments of the subscription beyond `MaxSegmentBytes` (as estimated from
the decoded values), whose last segment has not arrived `SegmentTimeout`
after its first, that has more than 65536 segments, that a later report
of the same RptID interrupts, or that is the oldest when a 65th starts is
dropped, its segments released, and counted in
`Stats().PartialReportsDropped`. So is a report whose segments do not
form one report (RptID, DatSet, ConfRev, OptFlds or inclusion width
differ, or a member is in two segments): it is not delivered.

`OnOverflow` is called under a recover: a call that does not return
normally is logged with its stack at error level and counted in
`Stats().CallbacksRecovered`. After a panic the subscription goes on; a
`runtime.Goexit` ends the goroutine the callback runs on (see below).

`OnOverflow`, and the wait of `OverflowBlock` for a consumer, run on the
goroutine that go-mms delivers InformationReports on: go-mms's report
delivery goroutine, fed by a bounded queue (`DialOptions.MMS.ReportQueue`,
go-mms `ReportQueueOptions`, 1024 reports by default). A callback that
blocks, or a consumer that stops reading under `OverflowBlock`, holds
that goroutine and the reports behind it, never the responses to the
client's requests; a `Goexit` loses the report in hand and delivery goes
on. The reports of the control model (LastApplError, CommandTermination)
are still taken on the reader in order with the responses. Before
v1.31.0 (go-mms before v1.18.0) the default ran them on go-mms's reader,
which read no response while they ran.

No report loss is silent. A `ReportIndication` carries:

- `LostBefore`: the reports of this subscription its channel lost right
  before this one (`OverflowDropNewest`, `OverflowDropOldest`,
  `OverflowCallback`; also counted in `Stats().ReportsDropped`).
- `ClientLostBefore`: the reports go-mms's report queue lost since the
  subscription's previous report. go-mms does not know their control
  block, so every subscription of the client is told; go-mms counts them
  in `Client.MMS().ReportStats()`. `OverflowBlock` loses none in its
  channel, but while it waits go-mms's queue fills and then loses.
- `BufOvfl`, set by the server when its buffer lost entries.

On any of them, resynchronise: a BRCB from the last EntryID processed
(disable, write `EntryID`, enable; IEC 61850-7-2 §17.2.2.5), or with a
general interrogation (`TriggerGI`) when the server refuses the EntryID
or for a URCB.

```go
for ri := range sub.Reports() {
    if ri.LostBefore > 0 || ri.ClientLostBefore > 0 || ri.BufOvfl {
        resync(ctx, c, ri) // EntryID resync or TriggerGI
    }
    apply(ri)
}
```

### ReportSubscription

```go
type ReportSubscription struct { /* unexported */ }

func (s *ReportSubscription) Reports() <-chan *ReportIndication
func (s *ReportSubscription) Close() error
func (s *ReportSubscription) Stats() ReportSubscriptionStats

type ReportSubscriptionStats struct {
    ReportsDropped        uint64 // the Reports channel was full (not with OverflowBlock)
    PartialReportsDropped uint64 // segmented reports given up before their last segment
    CallbacksRecovered    uint64 // OnOverflow calls that did not return normally
}
```

`Reports` is closed by `Close`, by `Client.Close` and `Client.Abort`,
and when the association ends.

### ReportIndication

```go
type ReportIndication struct {
    RptID          string
    OptFlds        OptFlds
    SeqNum         uint32
    SubSeqNum      uint32
    MoreSegments   bool
    DatSet         string
    BufOvfl        bool
    EntryID        []byte
    ConfRev        uint32
    Timestamp      time.Time
    Inclusion      []bool
    DataReferences []string
    Values         []*Value
    ReasonCodes    []ReasonCode
    LostBefore       uint64 // reports of this subscription lost in its channel right before this one
    ClientLostBefore uint64 // reports go-mms's report queue lost since the previous one
}
```

`DecodeReport` leaves `LostBefore` and `ClientLostBefore` zero; the
subscription sets them.

### DecodeReport

```go
func DecodeReport(values []*mms.Value) (*ReportIndication, error)
```

Decodes the access results of an MMS InformationReport that carries an IEC 61850 report, for reports not received through a subscription, such as those of a capture decoded with go-mms `mms.DecodeTSDU`. It reads the fields in the order of the IEC 61850-8-1 report format: RptID, OptFlds, the optional fields OptFlds announces, the inclusion bit string, then per included member its data reference, value and reason for inclusion. It is strict: a missing or nil value, a field of the wrong MMS type, an inclusion bit string that announces more members than the values that follow can hold (checked before any member is decoded), and values left over after the last member are a `*ReportError`. A `Client` decoding the reports it subscribed to stays lenient about field types.

### ReasonCode

```go
type ReasonCode uint8

const (
    ReasonDataChanged    ReasonCode = 1 << iota
    ReasonQualityChanged
    ReasonDataUpdate
    ReasonIntegrity
    ReasonGI
    ReasonApplicationTrigger
)

func (r ReasonCode) String() string
```

The bits follow IEC 61850-8-1 §8.1.3.10 (ExtendedTriggerConditions); `ReasonApplicationTrigger` is bit 6, application-trigger.

---

## Control

### Client methods

```go
func (c *Client) Operate(ctx context.Context, ref Ref, params OperateParams) error
func (c *Client) Select(ctx context.Context, ref Ref) (string, error)
func (c *Client) SelectWithValue(ctx context.Context, ref Ref, params OperateParams) error
func (c *Client) Cancel(ctx context.Context, ref Ref, params CancelParams) error
func (c *Client) ReadCtlModel(ctx context.Context, ref Ref) (CtlModel, error)
func (c *Client) ReadLastApplError(ctx context.Context, ref Ref) (*LastApplError, error) // Deprecated
func (c *Client) OperateWait(ctx context.Context, ref Ref, params OperateParams) (*CommandTermination, error)
```

One control sequence carries one ctlNum (IEC 61850-7-2 20.5.2.4): an
`Operate` or `Cancel` whose `CtlNum` is 0 and `CtlNumSet` false uses the
ctlNum of the last `SelectWithValue` of that control on the client, else
the next value of a counter; `CtlNumSet: true` sends `CtlNum` as given,
0 included. The client reads the control's Oper/SBOw/Cancel type once and
sends operTm when the type has it, all zero for an immediate command; a
non-zero `OperTm` is a TimeActivatedOperate. `ReadLastApplError` is
deprecated (LastApplError is a transient VMD variable): use
`ControlError.LastApplError`; it returns the last LastApplError the client
received for the control, for a control the client sent a control service
to (other LastApplError reports are not kept).

A refused `Operate`, `SelectWithValue` or `Cancel` returns a `*ControlError`
carrying the `LastApplError` the server reported before the negative write
response (and its `AddCause`). `OperateWait` operates a control with enhanced
security and waits for its CommandTermination; a negative termination returns
the termination and a `*ControlError` wrapping `ErrCommandTerminationNegative`.
`OperateWait` fixes the ctlNum of its operate before it sends it. With
several `OperateWait` of one control in flight, a termination goes to the
waiter whose ctlNum its Oper carries (IEC 61850-8-1 20.9.2), else (no
decodable ctlNum, or one no waiter sent) to the oldest waiter.

### CommandTermination

```go
type CommandTermination struct {
    Ref           string
    Oper          *mms.Value
    LastApplError *LastApplError // set when negative
}

func (t *CommandTermination) Positive() bool
```

### CtlModel

```go
type CtlModel int

const (
    CtlModelStatusOnly     CtlModel = 0
    CtlModelDirectNormal   CtlModel = 1
    CtlModelSBONormal      CtlModel = 2
    CtlModelDirectEnhanced CtlModel = 3
    CtlModelSBOEnhanced    CtlModel = 4
)

func (m CtlModel) String() string
func (m CtlModel) IsControllable() bool
func (m CtlModel) IsSBO() bool
func (m CtlModel) IsEnhanced() bool
```

### OperateParams

```go
type OperateParams struct {
    CtlVal *mms.Value
    Origin *Origin
    CtlNum    uint8
    CtlNumSet bool // send CtlNum as given, 0 included
    OperTm    time.Time
    Test      bool
    Check     CheckConditions
    TQuality  *TimeQuality // T time quality; nil: the client Clock's (SystemClock: 0x2a)
}
```

### CancelParams

```go
type CancelParams struct {
    CtlVal *mms.Value
    Origin *Origin
    CtlNum    uint8
    CtlNumSet bool
    OperTm    time.Time
    Test      bool // test status of the sequence being cancelled
    TQuality  *TimeQuality
}
```

### Origin

```go
type OrCat int

const (
    OrCatNotSupported OrCat = iota
    OrCatBayControl
    OrCatStationControl
    OrCatRemoteControl
    OrCatAutomaticBay
    OrCatAutomaticStation
    OrCatAutomaticRemote
    OrCatMaintenance
    OrCatProcess
)

func (c OrCat) String() string

type Origin struct {
    OrCat   OrCat
    OrIdent []byte
}
```

### CheckConditions

```go
type CheckConditions uint8

const (
    CheckSynchroCheck   CheckConditions = 1 << 0
    CheckInterlockCheck CheckConditions = 1 << 1
)

func (c CheckConditions) Has(flag CheckConditions) bool
```

### AddCause

```go
type AddCause int

// Values 0–27 of IEC 61850-7-2: AddCauseUnknown through AddCauseLockedByOtherClient
// (AddCauseObjectNotSelected = 18, AddCauseInconsistentParameters = 26, ...).
// Deprecated aliases: AddCauseBlockedBySwitch, AddCause1of1, AddCauseAbort.

func (c AddCause) String() string
```

### LastApplError

```go
type LastApplError struct {
    CntrlObj string // e.g. "LD/GGIO1$CO$SPCSO1$Oper"
    Error    int
    Origin   Origin
    CtlNum   uint8
    AddCause AddCause
}
```

### Control value constructors

```go
func BoolCtlVal(v bool) *mms.Value
func IntCtlVal(v int32) *mms.Value
func FloatCtlVal(v float32) *mms.Value
func EnumCtlVal(v int32) *mms.Value
func StringCtlVal(v string) *mms.Value
func BspCtlVal(bits []byte, bitLen int) *mms.Value
func DPCCtlVal(on bool) *mms.Value  // DPC ctlVal: BOOLEAN
func DbposValue(on bool) *mms.Value // Dbpos (DPC stVal): 10 on, 01 off
func DpCtlVal(on bool) *mms.Value   // Deprecated: a Dbpos, not a DPC ctlVal; use DPCCtlVal
```

---

## Setting Groups

### Client methods

```go
func (c *Client) GetSettingGroupInfo(ctx context.Context, ld string) (*SettingGroupInfo, error)
func (c *Client) SelectActiveSG(ctx context.Context, ld string, sg uint8) error
func (c *Client) SelectEditSG(ctx context.Context, ld string, sg uint8) error
func (c *Client) CancelEditSG(ctx context.Context, ld string) error // SelectEditSG 0: release the edit reservation
func (c *Client) ConfirmEditSG(ctx context.Context, ld string) error
func (c *Client) GetEditSGValue(ctx context.Context, ref Ref) (*Value, error)
func (c *Client) SetEditSGValue(ctx context.Context, ref Ref, value *mms.Value) error
func (c *Client) GetActiveSGValue(ctx context.Context, ref Ref) (*Value, error)
```

### SettingGroupInfo

```go
type SettingGroupInfo struct {
    NumOfSGs uint8
    ActSG    uint8
    EditSG   uint8
    CnfEdit  bool
    LActTm   Timestamp
    ResvTms  uint16
}
```

---

## Journals

```go
func (c *Client) ListJournals(ctx context.Context, ld string) ([]string, error)
func (c *Client) ReadJournal(ctx context.Context, ld, journal string, start, stop time.Time) (*JournalReadResult, error)
func (c *Client) ReadJournalAfter(ctx context.Context, ld, journal string, afterTime time.Time, afterID []byte) (*JournalReadResult, error)
func (c *Client) ReadJournalAll(ctx context.Context, ld, journal string, start, stop time.Time) ([]JournalEntry, error)
func (c *Client) ReadJournalAfterAll(ctx context.Context, ld, journal string, afterTime time.Time, afterID []byte) ([]JournalEntry, error)
```

The range bounds of QueryLogByTime are optional (IEC 61850-7-2 §17.3.5.2): a zero `start` reads from the first entry and a zero `stop` up to the last. MMS ReadJournal always carries both, so they are sent as 1984-01-01 and 2163-06-05 23:59:59.999 UTC, the range of BinaryTime. A journal the server does not have is an error (object-non-existent).

`ReadJournal` and `ReadJournalAfter` put the client's `IEDName` before
`ld` as the other services do. `ReadJournalAll` and `ReadJournalAfterAll`
follow `MoreFollows` page by page and refuse a page whose last entry is a
cursor (time and EntryID) already used. The entries they collect are
bounded by `JournalLimits`; a journal beyond a limit is given up with an
error that matches `ErrLimitExceeded`. The single-page reads are bounded
by the MMS PDU size; use them for very large journals.

```go
const (
    DefaultMaxJournalEntries       = 1_000_000
    DefaultMaxJournalBytes   int64 = 256 << 20 // 256 MiB
)

type JournalLimits struct {
    MaxEntries int   // entries; 0: DefaultMaxJournalEntries, negative: no limit
    MaxBytes   int64 // estimated memory of entry IDs, tags and decoded values; 0: DefaultMaxJournalBytes, negative: no limit
}
```

A journal entry written by an IEC 61850 log control block holds, per logged member, a variable tagged with the member's ObjectReference (`LD/LN$FC$DO$DA`) followed by a variable tagged `ReasonCode` with a 7-bit reason bit string (IEC 61850-8-1 §17.3.3.4.4). Read the LCB itself (`LLN0$LG$<name>`, components LogEna, LogRef, DatSet, OldEntrTm, NewEntrTm, OldEnt, NewEnt, TrgOps, IntgPd) with the ordinary read and write calls.

### JournalEntry

```go
type JournalEntry struct {
    EntryID        []byte
    OccurrenceTime time.Time
    Variables      []JournalVariable
}
```

### JournalVariable

```go
type JournalVariable struct {
    Tag   string
    Value *Value
}
```

### JournalReadResult

```go
type JournalReadResult struct {
    Entries     []JournalEntry
    MoreFollows bool
}
```

---

## Files

```go
func (c *Client) ListFiles(ctx context.Context, pattern string) ([]FileEntry, error)
func (c *Client) ReadFile(ctx context.Context, fileName string) ([]byte, *FileEntry, error)
func (c *Client) DownloadFile(ctx context.Context, fileName string, w io.Writer) (*FileEntry, error)
func (c *Client) DeleteFile(ctx context.Context, fileName string) error
func (c *Client) RenameFile(ctx context.Context, currentName, newName string) error
func (c *Client) ObtainFile(ctx context.Context, sourceFile, destinationFile string) error
func (c *Client) GetFileAttributes(ctx context.Context, fileName string) (*FileEntry, error)

type FileLimits struct {
    MaxSize        int64 // ReadFile; 0: DefaultMaxFileSize (256 MiB)
    SizeTolerance  int64 // beyond the size FileOpen announced; 0: DefaultFileSizeTolerance (64 MiB)
    MaxEmptyChunks int   // consecutive FileRead answers without data; 0: DefaultMaxEmptyFileChunks (64)
}
```

`ReadFile` holds at most `FileLimits.MaxSize` bytes: a file announced
larger is refused before it is read, and a server that sends more is
stopped. `ReadFile` and `DownloadFile` stop when the server sends more
than `SizeTolerance` bytes beyond the size it announced at FileOpen, or
more than `MaxEmptyChunks` answers in a row without data that announce
more. They close the file on the server whenever they stop. A limit
error matches `ErrLimitExceeded`. The limits are set in
`DialOptions.FileLimits` or `ClientOptions.FileLimits`; zero or less is
the default.

### FileEntry

```go
type FileEntry struct {
    Name         string
    Size         int64
    LastModified time.Time // zero if the server omitted it
}
```

---

## Caching

```go
func (c *Client) RefreshCache(ctx context.Context) error
func (c *Client) RefreshLDCache(ctx context.Context, ld string) error
func (c *Client) InvalidateCache()
func (c *Client) InvalidateLDCache(ld string)
```

Cache behavior is controlled by `CacheStrategy` in `DialOptions` / `ClientOptions`.

---

## Values and Types

### Value

Wraps an MMS value with IEC 61850 typed accessors.

```go
type Value struct { /* unexported */ }

// Constructors
func NewValue(v *mms.Value) *Value
func BoolValue(b bool) *Value
func IntValue(i int64) *Value
func UintValue(u uint64) *Value
func FloatValue(f float64) *Value
func StringValue(s string) *Value
func OctetStringValue(data []byte) *Value
func QualityValue(q Quality) *Value
func TimestampValue(ts Timestamp) *Value
func StructureValue(elements []*Value) (*Value, error)
func UnsafeStructureValue(elements []*Value) *Value
func ArrayValue(elements []*Value) (*Value, error)
func UnsafeArrayValue(elements []*Value) *Value

// Accessors
func (v *Value) MMS() *mms.Value
func (v *Value) Type() mms.ValueType
func (v *Value) Bool() (bool, error)
func (v *Value) Int32() (int32, error)
func (v *Value) Int64() (int64, error)
func (v *Value) Uint32() (uint32, error)
func (v *Value) Uint64() (uint64, error)
func (v *Value) Float32() (float32, error)
func (v *Value) Float64() (float64, error)
func (v *Value) VisibleString() (string, error)
func (v *Value) MmsString() (string, error)
func (v *Value) OctetString() ([]byte, error)
func (v *Value) BitString() ([]byte, error)
func (v *Value) Quality() (Quality, error)
func (v *Value) Timestamp() (Timestamp, error)
func (v *Value) IsStructure() bool
func (v *Value) IsArray() bool
func (v *Value) Elements() ([]*Value, error)
func (v *Value) String() string
```

### Quality

```go
type Quality uint16

type Validity int

const (
    ValidityGood         Validity = 0
    ValidityReserved     Validity = 1
    ValidityInvalid      Validity = 2
    ValidityQuestionable Validity = 3
)

const (
    QualityOverflow          Quality = 1 << 2
    QualityOutOfRange        Quality = 1 << 3
    QualityBadReference      Quality = 1 << 4
    QualityOscillatory       Quality = 1 << 5
    QualityFailure           Quality = 1 << 6
    QualityOldData           Quality = 1 << 7
    QualityInconsistent      Quality = 1 << 8
    QualityInaccurate        Quality = 1 << 9
    QualitySourceSubstituted Quality = 1 << 10
    QualityTest              Quality = 1 << 11
    QualityOperatorBlocked   Quality = 1 << 12
)

func DecodeQuality(v *mms.Value) (Quality, error)
func EncodeQuality(q Quality) *mms.Value

func (q Quality) Validity() Validity
func (q Quality) IsGood() bool
func (q Quality) Has(flag Quality) bool
func (q Quality) WithValidity(v Validity) Quality
func (q Quality) String() string
```

### Timestamp

```go
type Timestamp struct {
    Time    time.Time
    Quality TimeQuality
}

type TimeQuality struct {
    LeapSecondKnown      bool
    ClockFailure         bool
    ClockNotSynchronized bool
    TimeAccuracy         int // 0-24 bits, 25-30 invalid, 31 unspecified (8-1 Table 32)
}

const TimeAccuracyUnspecified = 31

func (tq TimeQuality) IsValid() bool

func DecodeTimestamp(v *mms.Value) (Timestamp, error)
func EncodeTimestamp(ts Timestamp) *mms.Value

func (ts Timestamp) IsZero() bool
func (ts Timestamp) String() string
```

### Clock

```go
type Clock interface {
    Now() time.Time
    Quality() TimeQuality
}

type SystemClock struct{} // time.Now, ClockNotSynchronized, 10 bits (0x2a)

func (SystemClock) Now() time.Time
func (SystemClock) Quality() TimeQuality

func ClockWithQuality(quality func() TimeQuality) Clock // time.Now + quality(); nil: SystemClock
```

A `Clock` stamps the protocol times the library sends, with the TimeQuality
of IEC 61850-7-2 TimeStamp (IEC 61850-8-1 encodes it as the last UtcTime
octet). `ClientOptions.Clock` / `DialOptions.Clock` stamp the T of Oper,
SBOw and Cancel (a per-call `TQuality` overrides the quality only).
`ServerOptions.Clock` stamps:

| Value | Encoding | Quality |
|---|---|---|
| `t` written by the default operate and at the end of a `ProcessResponse` travel | UtcTime | clock |
| report TimeStamp, BRCB TimeOfEntry | EntryTime (BinaryTime) | none on the wire |
| journal entry time (value writes, integrity) | TimeOfDay | none on the wire |
| SGCB LActTm | UtcTime | clock |
| GOOSE T | UtcTime | clock, or `GOOSEOptions.TimeQuality` when set |
| SV refrTm | UtcTime | clock |

The default `SystemClock` cannot know whether the host clock is synchronised,
so it says "not synchronised" (0x2a). An application that knows its sync state
supplies its own `Clock`, typically `ClockWithQuality` over a status it
refreshes in the background from chrony (`chronyc -c tracking`), ptp4l (pmc
`TIME_STATUS_NP`, `PARENT_DATA_SET`) or the kernel NTP state (`adjtimex`);
the library has no OS integration.

Since v1.32.0 the server reads `ServerOptions.Clock` on a goroutine of its
own, at most one call at a time, whenever its last reading is older than
100 ms when a stamp is needed; a stamp is that reading advanced by the
host's monotonic clock since it was taken. Without a reading (the first
stamp waits at most 100 ms) or with one older than 10 s (a `Clock` that
blocks), the stamp is the host time with ClockNotSynchronized. A `Clock`
that blocks or panics therefore no longer holds or refuses a request, a
report or a GOOSE or SV frame. The GOOSE and SV publishers and
subscribers read their `Clock` and `Now` the same way (the publishers'
first state waits at most 10 ms).

Timers are not stamps: sboTimeout, the operTm wait, operTimeout, IntgPd,
BufTm, ResvTms and the reservation and association-loss releases run on the
Go runtime's monotonic clock and never call the `Clock`, so stepping the wall
clock (an NTP or PTP correction, a fake clock in tests) does not fire, shorten
or stretch them. The same split holds in the `goose` and `sv` publishers:
the host's monotonic clock paces, `PublisherConfig.Clock` (or `Now`)
stamps. Before v1.32.0 `PublisherConfig.Now` paced.

---

## Object References

IEC 61850 object references use the format `LD/LN.DO.DA[FC]`.

```go
type Ref struct {
    LD   string
    LN   string
    Path []string
    FC   FunctionalConstraint
}

func ParseRef(s string) (Ref, error)
func ParseRefStrict(s string) (Ref, error) // + ValidateStrict
func RefFromMMS(domain mms.DomainID, itemID mms.ItemID) (Ref, error)

func (r Ref) Validate() error
func (r Ref) ValidateStrict() error // A-Za-z0-9_, 64 characters per part and MMS item
func (r Ref) String() string
func (r Ref) ObjectReference() string
func (r Ref) WithFC(fc FunctionalConstraint) Ref
func (r Ref) Parent() (Ref, bool)
func (r Ref) Child(name string) (Ref, error)
func (r Ref) IsLD() bool
func (r Ref) IsLN() bool
func (r Ref) IsObject() bool
func (r Ref) HasPath() bool
func (r Ref) Depth() int
func (r Ref) ToMMS() (domain mms.DomainID, itemID mms.ItemID, err error)
```

The MMS wire format uses `domain = LD`, `itemID = LN$FC$DO$DA`. Conversion
is handled by `Ref.ToMMS()` and `RefFromMMS()`.

---

## Functional Constraints

```go
type FunctionalConstraint string

const (
    FCST FunctionalConstraint = "ST" // Status
    FCMX FunctionalConstraint = "MX" // Measured values
    FCSP FunctionalConstraint = "SP" // Setpoint
    FCSV FunctionalConstraint = "SV" // Substitution
    FCCF FunctionalConstraint = "CF" // Configuration
    FCDC FunctionalConstraint = "DC" // Description
    FCSG FunctionalConstraint = "SG" // Setting group
    FCSE FunctionalConstraint = "SE" // Setting group editable
    FCSR FunctionalConstraint = "SR" // Service response
    FCOR FunctionalConstraint = "OR" // Operate received
    FCBL FunctionalConstraint = "BL" // Blocking
    FCEX FunctionalConstraint = "EX" // Extended definition
    FCCO FunctionalConstraint = "CO" // Control
    FCUS FunctionalConstraint = "US" // Unicast SV
    FCMS FunctionalConstraint = "MS" // Multicast SV
    FCRP FunctionalConstraint = "RP" // Unbuffered reporting
    FCBR FunctionalConstraint = "BR" // Buffered reporting
    FCLG FunctionalConstraint = "LG" // Log
    FCGO FunctionalConstraint = "GO" // GOOSE
)

func ParseFC(s string) (FunctionalConstraint, error)
func AllFunctionalConstraints() []FunctionalConstraint

func (fc FunctionalConstraint) IsValid() bool
func (fc FunctionalConstraint) Description() string
func (fc FunctionalConstraint) String() string
```

---

## GOOSE control blocks (client)

```go
func (c *Client) GetGoCB(ctx context.Context, ld, gocbItemID string) (*GoCB, error)
func (c *Client) SetGoCB(ctx context.Context, ld, gocbItemID string, upd GoCBUpdate) error

type GoCB struct {
    Reference        string // "LD/LLN0$GO$name"
    GoEna            bool
    GoID, DatSet     string
    ConfRev          uint32
    NdsCom           bool
    DstAddress       GoCBDstAddress
    MinTime, MaxTime uint32 // ms, valid when HasTimes
    HasTimes         bool
    FixedOffs        bool
}

type GoCBDstAddress struct {
    Addr     goose.MAC
    Priority uint8
    VID      uint16
    AppID    uint16
}

// Nil fields are not written; GoEna is written last.
type GoCBUpdate struct {
    GoID, DatSet *string
    GoEna        *bool
}
```

`gocbItemID` is the MMS item (`"LLN0$GO$gcb01"`). See [GOOSE.md](GOOSE.md#client-gocb-access).

---

## SV control blocks (client)

```go
func (c *Client) GetMSVCB(ctx context.Context, ld, msvcbItemID string) (*MSVCB, error)
func (c *Client) SetMSVCB(ctx context.Context, ld, msvcbItemID string, upd MSVCBUpdate) error

type MSVCB struct {
    Reference     string // "LD/LLN0$MS$name"
    SvEna         bool
    MsvID, DatSet string
    ConfRev       uint32
    SmpRate       uint16
    OptFlds       sv.OptFlds
    SmpMod        sv.SmpMod // SmpPerPeriod when !HasSmpMod (Edition 1)
    HasSmpMod     bool
    DstAddress    SvCBDstAddress
    NoASDU        uint16 // 0 when absent
}

type SvCBDstAddress struct {
    Addr     sv.MAC
    Priority uint8
    VID      uint16
    AppID    uint16
}

// Nil fields are not written; SvEna is written last.
type MSVCBUpdate struct {
    MsvID, DatSet *string
    SmpRate       *uint16
    OptFlds       *sv.OptFlds
    SmpMod        *sv.SmpMod
    SvEna         *bool
}
```

`msvcbItemID` is the MMS item (`"LLN0$MS$MSVCB01"`). See [SV.md](SV.md#client-msvcb-access).

---

## Server

### Construction

```go
func NewServer(model *servermodel.Model, opts ServerOptions) (*Server, error)
func NewServerModelFromSCL(s *scl.SCL, iedName, apName string) (*servermodel.Model, error)
func NewServerModelFromSCLWithOptions(s *scl.SCL, iedName, apName string, o ServerModelOptions) (*servermodel.Model, error)

type ServerModelOptions struct {
    InstanceDomainNames bool
    MaxExpandedNodes    int // DO, SDO, DA, BDA and RCB instances; 0: scl.DefaultMaxExpandedNodes (33,554,432)
}
```

`NewServer` refuses the options go-mms refuses
(`mms.ServerOptions.Validate`: a negative `MMS.AssociationTimeout` or
`MMS.WriteTimeout`) with an error matching `ErrInvalidArgument` and
`mms.ErrInvalidArgument` (since v1.34.0); zero means the default (30 s,
10 s).

The expansion of the type templates into the model stops at
`MaxExpandedNodes` instances (report control block instances included),
or at a type reference `scl.DefaultMaxTypeDepth` (64) levels deep; the
model is then not built, and the error matches `ErrLimitExceeded` and
`scl.ErrLimitExceeded`.

An SCL value outside the range of its basic type (an INT8 of 300, a
FLOAT32 of 1e300, also one per setting group) is a warning in
`Model.Warnings` of the model `NewServerModelFromSCL` builds, and the
attribute keeps the default value of its type. A GSE `MinTime` or
`MaxTime` that is not a number from 0 to 4294967295 ms is a warning too.

### ServerOptions

```go
type ServerOptions struct {
    Logger       *slog.Logger
    Identity     *ServerIdentity
    FileProvider mms.FileProvider
    Authenticate mms.Authenticator
    OnConnect    func(ConnectionEvent)
    OnDisconnect func(ConnectionEvent)
    Metrics      mms.Metrics // used when MMS.Metrics is nil
    // AllowReadOnlyFCWrites lets clients write ST, MX, SG, SR, OR and
    // EX (simulators, test fixtures only); default: object-access-denied.
    AllowReadOnlyFCWrites bool
    // AllowEmptyReportDatSet serves report control blocks without a data
    // set (SCL datSet absent or empty); enabling one is refused until a
    // client writes DatSet. Default: the model is refused.
    AllowEmptyReportDatSet bool
    // NewReportBuffer returns the buffer of each BRCB ("LLN0$BR$brcb01");
    // nil (or a nil result): NewMemoryReportBuffer(1000, 0).
    NewReportBuffer func(ldName, rcbItemID string) ReportBuffer
    // ReportBufferStage bounds the changes of an application ReportBuffer
    // waiting to be applied, per BRCB; ≤ 0: DefaultReportBufferStage (1000).
    ReportBufferStage int
    // Deprecated: ignored since v1.32.0; an application ReportBuffer is
    // always staged (before, it was called under the RCB's lock).
    SynchronousReportBuffer bool
    MMS          mms.ServerOptions // incl. AssociationTimeout; a negative timeout is an error of NewServer (since v1.34.0)
    Clock        Clock // stamps t, TimeOfEntry, journal, LActTm, GOOSE T, SV refrTm; nil: SystemClock
    MaxConnections int // served at once by ListenAndServe; 0: DefaultMaxConnections (1024)
    // MinIntegrityPeriod: smallest non-zero IntgPd a client may write to a
    // BRCB, URCB or LCB; 0: DefaultMinIntegrityPeriod (100 ms), negative: none.
    MinIntegrityPeriod time.Duration
    Authorize      Authorizer            // since v1.25.0; nil: nothing is asked
    AuthorizeTimeout time.Duration       // bound of each Authorize call; 0: DefaultAuthorizeTimeout (5 s), at most MaxAuthorizeTimeout (1 min), negative refused (since v1.36.0)
    SecurityEvents func(SecurityEvent)   // since v1.25.0; nil: nothing is built
}

type ConnectionEvent struct {
    RemoteAddr string // the transport's peer address, "" when unknown (since v1.25.0)
}

const DefaultMinIntegrityPeriod = 100 * time.Millisecond

type ServerIdentity struct {
    Vendor   string
    Model    string
    Revision string
}
```

### Authorization and security events

Since v1.25.0. See SECURITY.md (Decision points) for what is asked, the
identity kinds and what an allow grants, ERRORS.md (Server authorization
refusals) for the answers, OBSERVABILITY.md (Security events) for the
facts.

```go
type Authorizer func(ctx context.Context, req AuthorizationRequest) error

type AuthorizationRequest struct {
    Conn       *mms.ServerConn // ID, AuthToken, AuthContext
    InvokeID   mms.InvokeID
    Service    ACSIService     // ACSINone: an MMS service without an ACSI one
    MMSService mms.Service
    Reference  string          // "LD/LN.DO.DA", "LD/LN.brcb01", "LD/LN.DS1", "@DS1", "LD", a file name
    FC         FunctionalConstraint
    Attribute  string          // control block attribute ("RptEna", "ActSG")
    Control    *ControlRequest // a copy, for a control service
    MMS        *mms.AuthorizationRequest // a copy, for a request decided as an MMS request
}

type ACSIService int // ACSIGetDataValues, ACSISetDataValues, ACSIOperate, ... ; String() is the 7-2 name

var ErrDecisionEnded = mms.ErrDecisionEnded

type SecurityEventKind int // SecurityDecision, SecurityControl, SecurityCommandTermination

type SecurityEvent struct {
    Kind          SecurityEventKind
    AssociationID uint64 // mms.ServerConn.ID
    InvokeID      mms.InvokeID
    HasInvokeID   bool
    Service       ACSIService
    Reference     string
    FC            FunctionalConstraint
    Attribute     string
    AddCause      AddCause
    Err           error
    WriteErr      error // SecurityCommandTermination: the write to the association
    LostBefore    uint64 // events of this association dropped right before this one (since v1.32.0)
}
```

`OnConnect`, `OnDisconnect` and `SecurityEvents` are called on an
observer lane of the association (since v1.32.0; before, on the
association's or connection's goroutine, which waited for them): the
association's goroutine, a control's background task or the accept loop
queues the call and goes on, so a response may be written before its
`SecurityEvent` is delivered. Each association has its own lane, which
calls its observers in order, one at a time; an observer that does not
return holds only that lane. Up to 256 `SecurityEvent`s of an
association wait; one more is dropped, counted in
`ServerStats.ObservationsDropped` and announced by the next one
(`LostBefore`); `OnConnect` and `OnDisconnect` are never dropped for
them. `Serve` and `ListenAndServe` do not wait for `OnDisconnect`, and a
connection's `MaxConnections` place is free once it has ended.
`FlushObservations` waits for the lanes; `Close` waits for them within
its 5 s, `Shutdown` within its context and at most 5 s, and a lane they stop waiting for
is counted in `ObservationsAbandoned`. A panic or `runtime.Goexit` in an
observer is counted in `CallbacksRecovered` and ends that call only.

The Authorizer is asked once per variable of a Read or Write, once per
control service and once per other confirmed MMS request, after the
server's own checks and before the effect; it can only refuse. A control
service is decided before the control leaves its state (since v1.32.0):
while the Authorizer runs, other associations' commands for that control
are served as if the request had not arrived, and the state is checked
again once it allows. A panic
refuses, `runtime.Goexit` refuses and ends the association, and an allow
after the association ended, `Close` or `Shutdown` refuses with
`ErrDecisionEnded`. Every decision is bounded by `AuthorizeTimeout`
(since v1.36.0, see below). The decisions of the other confirmed MMS
requests also run in go-mms's Authorizer: since v1.35.0 (go-mms v1.25.0)
they wait at most `MMS.AuthorizeTimeout` (5 s by default) as well, the
earlier bound refuses, and go-mms counts what it stops waiting for in
`Server.MMS().AuthorizerStats()`. `ErrDecisionTimedOut` is
`mms.ErrDecisionTimedOut`. Unset, the request path allocates as before.

### Server methods

```go
func (s *Server) Model() *servermodel.Model
func (s *Server) ValueStore() *servermodel.ValueStore
func (s *Server) SetValue(ctx context.Context, storeKey string, val *mms.Value)
func (s *Server) MMS() *mms.Server
func (s *Server) Serve(ctx context.Context, conn mms.Transport) error
func (s *Server) ListenAndServe(ctx context.Context, ln mms.TransportListener) error
func (s *Server) Shutdown(ctx context.Context) error // graceful; ListenAndServe returns mms.ErrServerClosed
func (s *Server) Close()
func (s *Server) Capabilities() ServiceCapabilities
func (s *Server) HandleIdentify(id ServerIdentity)
func (s *Server) HandleStatus()
func (s *Server) EnableGOOSE(opts GOOSEOptions) (*GOOSEEngine, error)
func (s *Server) GOOSEEngine() *GOOSEEngine
func (s *Server) EnableSV(opts SVOptions) (*SVEngine, error)
func (s *Server) SVEngine() *SVEngine
func (s *Server) Stats() ServerStats
func (s *Server) FlushLogs(ctx context.Context) error // waits for the queued log records (since v1.32.0)
func (s *Server) FlushObservations(ctx context.Context) error // waits for the queued observer calls (since v1.32.0)

type ServerStats struct {
    Connections        int    // served by ListenAndServe now
    ConnectionsRefused uint64 // closed at once because MaxConnections were served
    CallbacksRecovered uint64 // calls of application code that did not return normally
    ReportBufferStageOverflows uint64 // report entries lost to a full ReportBufferStage (since v1.29.0)
    LogRecordsDropped  uint64 // log records the full log queue dropped (since v1.32.0)
    ConnectionsAbandoned  uint64 // connection goroutines Shutdown or ListenAndServe stopped waiting for (since v1.32.0)
    ObservationsDropped   uint64 // observer calls not made: full or closed lane (since v1.32.0)
    ObservationsAbandoned uint64 // observer lanes Close or Shutdown stopped waiting for (since v1.32.0)
    ListenerClosesAbandoned        uint64 // listener Closes Shutdown or ListenAndServe stopped waiting for (since v1.33.0)
    ListenerClosesAbandonedRunning int    // of those, the ones not returned yet (since v1.33.0)
    // Since v1.36.0: the calls of application code Close or Shutdown
    // stopped waiting for, each counted once (it only grows), and of
    // those, the ones not returned yet (Running).
    ControlTasksAbandoned, SettingGroupCallbacksAbandoned        uint64 // OnExecute and other control tasks; SettingGroupHandler
    ControlTasksAbandonedRunning, SettingGroupCallbacksAbandonedRunning int
    ReportBufferCallsAbandoned, PublisherCallsAbandoned, ClockCallsAbandoned        uint64 // ReportBuffer; GOOSE/SV Transport, Source and Clock; ServerOptions.Clock
    ReportBufferCallsAbandonedRunning, PublisherCallsAbandonedRunning, ClockCallsAbandonedRunning int
    // Since v1.36.0: Authorize calls the library stopped waiting for at
    // AuthorizeTimeout (and Running), those that returned after it (Late,
    // their decision discarded), and the decisions refused without a call
    // while an abandoned call of their association ran (NotCalled).
    AuthorizerAbandoned, AuthorizerLate, AuthorizerNotCalled uint64
    AuthorizerAbandonedRunning int
}
```

`Close` and `Shutdown` wait for the application code the server runs
within their bound (`Close` 5 s; `Shutdown` its context, at most 5 s):
control tasks, `SettingGroupHandler` callbacks, a `ReportBuffer`, the
GOOSE and SV publishers' `Transport`, `Source` and `Clock`, and a call of
`ServerOptions.Clock` in progress. A call still running then is counted
once in its `*Abandoned` field of `ServerStats`, and in its `*Running`
field until it returns; each is logged once at Warn. No goroutine of the
library waits for it (since v1.36.0; before, the publishers' and the
report engine's were logged only, the control tasks' and setting group
callbacks' were not counted in `ServerStats`, and the `Clock` call was
not waited for).

Every `Authorize` call runs on a goroutine of its own and is waited for
at most `AuthorizeTimeout` (5 s by default, at most 1 min; since
v1.36.0). A call that has not returned then refuses its operation with a
reason matching `ErrDecisionTimedOut`, is logged at Warn and counted in
`AuthorizerAbandoned` (and `AuthorizerAbandonedRunning`); until it
returns, the next decisions of its association are refused without
calling it (`AuthorizerNotCalled`), and the decision it returns late is
discarded (`AuthorizerLate`). A panic refuses; a `runtime.Goexit` ends
the association's goroutine, as before. No option or value removes the
bound.

A non-zero IntgPd below `MinIntegrityPeriod` written by an MMS client, or
through `ReportEngine.HandleRCBWrite` or `JournalEngine.HandleLCBWrite`,
is refused with object-value-invalid. IntgPd 0 is always accepted, and
the periods of the model (SCL) are not checked. The option is rounded up
to whole milliseconds, the unit of IntgPd.

`ListenAndServe` serves at most `MaxConnections` connections at once; a
connection accepted beyond it is closed at once, before `OnConnect` and
the association, and counted in `ConnectionsRefused`. After a temporary
accept error it waits 5 ms, doubling up to 1 s, before it accepts again.
It returns after the connection goroutines it started have returned
(their `OnDisconnect` queued, not necessarily called; since v1.32.0):
when `ctx` ends, after `Shutdown`, and
after an accept error that is not temporary, which first ends the
connections it serves. A connection goroutine held by application code
that ignores its context (an `Authorizer`, a variable's `Read`) does not
hold it beyond a bound (since v1.32.0): after `Shutdown`, once `Shutdown`
stopped waiting; otherwise at most 5 s. It is counted in
`ConnectionsAbandoned` and returns on its own. The `Close` of the
listener is waited for within the same bounds, and by `Shutdown` within
its context (since v1.33.0): an `iso.Listener`'s `Close` waits for its
log handler and security events up to its handshake timeout (go-mms
v1.23.0). One still running then is counted in `ListenerClosesAbandoned`
(and `ListenerClosesAbandonedRunning` until it returns).

`MaxConnections` is also the bound on the associations the server holds
at a time, those of connections given to `Serve` included: `NewServer`
passes it to go-mms as `MMS.MaxAssociations` when that is zero. Set
`MMS.MaxAssociations` for another bound. The bound is at most
`mms.MaxAssociationsLimit` (65535); `NewServer` refuses a larger one
(since v1.35.0). One source (an IPv4 address, an IPv6 /64; connections
without a remote address count as one source together) holds at most
`MMS.MaxAssociationsPerSource` of them: 8, or the bound less one when that
is smaller, when it is zero or less (go-mms v1.25.0, since v1.35.0; 8
since v1.33.0). The next association of that source is refused with AARE
rejected-transient. When the bound is above 1, `NewServer` refuses a share
of the bound or more; a gateway with one upstream sets `MaxConnections` to 1 or lets it take its share.

The server calls application code under a recover: `OnConnect`,
`OnDisconnect`, the `FileProvider`, `Authenticate`, `Metrics` and a
`JournalProvider` set in `MMS`, the `ControlHandler` and
`SettingGroupHandler` callbacks, the `SecurityEvents` observer, and the
code a variable read or write reaches (report buffers, `Clock`). A call
that does not return normally
is logged with its stack at error level and counted in
`CallbacksRecovered`; the request is answered with an error
(object-access-denied for a read or write, a service error for a file or
journal service, a rejected association for `Authenticate`, a refused
control service), a connection hook or `Metrics` call loses that event,
and the connection, the other associations and the process go on. Code
registered directly on `Server.MMS()` is called by go-mms as it is.

### ServiceCapabilities

```go
type ServiceCapabilities struct {
    Variables, DataSets, Reports, Controls     bool
    SettingGroups, Journals, Files, Identify   bool
    GOOSE, SV                                  bool
}

func (c ServiceCapabilities) String() string
```

### Report engine

```go
func (s *Server) EnableReports() *ReportEngine

type ReportEngine struct { /* unexported */ }

func (re *ReportEngine) Stop()
func (re *ReportEngine) HandleRCBWrite(ctx context.Context, ldName, rcbItemID, subfield string, val *mms.Value, conn ...*mms.ServerConn) error
func (re *ReportEngine) NotifyValueChanged(ctx context.Context, storeKey string)
func (re *ReportEngine) SetRCBBufMax(ldName, rcbItemID string, max int) bool // entry capacity of a MemoryReportBuffer; false if not found or another buffer
```

#### Report buffer

```go
type ReportEntry struct {
    ID          uint64    // EntryID; the wire EntryID is its 8-octet big-endian form
    TimeOfEntry time.Time // first internal notification of the entry
    Values      []*mms.Value
    Reasons     []ReasonCode
    Inclusion   []bool
    GI          bool // general interrogation: sent once, not replayed
}

func (e ReportEntry) EncodedSize() int // octets counted against a byte limit

type ReportBuffer interface {
    Append(e ReportEntry) (discarded []ReportEntry) // discards the oldest entries to make room
    After(id uint64) (ReportEntry, bool)            // oldest entry with an ID above id
    Get(id uint64) (ReportEntry, bool)
    Oldest() (ReportEntry, bool)
    Newest() (ReportEntry, bool)
    Remove(id uint64)
    Purge()
    Len() int
}

type MemoryReportBuffer struct { /* unexported */ }

func NewMemoryReportBuffer(maxEntries, maxBytes int) *MemoryReportBuffer // maxEntries ≤ 0: 1000; maxBytes ≤ 0: no byte limit
func (b *MemoryReportBuffer) SetLimits(maxEntries, maxBytes int)
func (b *MemoryReportBuffer) Limits() (maxEntries, maxBytes int)
func (b *MemoryReportBuffer) Bytes() int
func (b *MemoryReportBuffer) Entries() []ReportEntry // copy, oldest first
// plus the ReportBuffer methods
```

Each BRCB has one `ReportBuffer`. A `MemoryReportBuffer` is called with the RCB's lock held. Since v1.29.0 an application buffer is called with no lock of the engine held, on the engine's goroutines: `Append`, `Remove` and `Purge` are staged per RCB (at most `ServerOptions.ReportBufferStage`) and applied in order by one goroutine per RCB, entries are read back with `Get` for delivery, and `EnableReports` reads the entries already held with `After`. A slow buffer then delays only its own RCB; an entry created while the stage is full is lost, counted in `ServerStats.ReportBufferStageOverflows` and signalled by BufOvfl. `ServerOptions.SynchronousReportBuffer` is ignored since v1.32.0 (before, it restored the calls under the lock). The engine assigns entry IDs, tracks what was sent and sets BufOvfl from the entries `Append` returns as discarded: an entry that was never sent and is discarded gives BufOvfl=TRUE in the next report (IEC 61850-7-2 §17.2.3.2.2.8). A buffer that cannot keep an entry returns that entry as discarded. A buffer that already holds entries when `EnableReports` runs is continued: EntryID reads its newest entry, new IDs follow it, and its GI entries are not sent again. URCBs keep their queue in memory.

The report engine follows IEC 61850-7-2 §17.2 per association:

- An RCB is owned by the association that enabled it (and for a URCB, the one that reserved it, explicitly with Resv or implicitly with RptEna). Reports go to the owner only. Writes from other associations fail with temporarily-unavailable. When the owner's association ends, the RCB is disabled and released: at once when the connection is served by `Server.Serve` or `ListenAndServe`, otherwise within one second.
- Attributes that may not be written while RptEna=TRUE fail with temporarily-unavailable; ConfRev, SqNum, TimeOfEntry and a write of the whole RCB structure with object-access-denied; a wrong type with type-inconsistent; a DatSet or EntryID naming nothing with object-value-invalid; an unknown attribute with object-non-existent.
- SqNum starts at 0 on every enable and wraps at 2^8 (URCB) or 2^16 (BRCB). Reports leave in the order their entries were created.
- A BRCB buffers in every state from `EnableReports` on. While disabled its EntryID reads the newest entry. An enable without a resync point sends all buffered entries; after a write of a buffered EntryID, the entries after it. BufOvfl is TRUE in the first report after entries that were not sent were discarded.
- BufTm (IEC 61850-7-2 §17.2.2.9): the first notification starts the buffer time and notifications of other members within it join the same report, which is queued when it expires. A second notification of a member already in the pending report queues that report at once, restarts the buffer time and starts the next report (for every FC; the standard requires it for ST and allows it for MX). BufTm 0: one report per notification, at once. Integrity and GI reports are not delayed by BufTm; the pending report is queued before them. A change of BufTm, DatSet, TrgOps, IntgPd or RptID drops it with the buffer.
- GI on a disabled RCB fails; with TrgOps.GI off it succeeds without a report.
- Reports go out as soon as their entry is queued, except that a report to an association with a request in progress waits until that request's response is sent (at most 5 s), so the response to RptEna=TRUE or GI=TRUE comes first. That holds for connections served by `Server.Serve` and `Server.ListenAndServe`; a connection given to `mms.Server` directly has no such ordering. Clients must register their report handler before they enable an RCB: a BRCB sends its buffered entries right after the RptEna response. `Client.SubscribeReport` does.
- A report larger than the MMS `MaxPDUSize` of the server is sent in segments (SubSeqNum, MoreSegmentsFollow); a member that does not fit in one PDU is not sent.
- With attribute trigger options in the model (SCL DA `dchg`, `qchg`, `dupd`), the reason for inclusion is that of the written attribute; without them the member value is compared.

### Control registration

```go
const DefaultSelectTimeout = 30 * time.Second
const DefaultMaxOperDelay = 24 * time.Hour

func (s *Server) RegisterControl(ldName, doRef string, ctlModel CtlModel, handler ControlHandler) error
func (s *Server) CancelTimeActivatedOperate(ldName, doRef string) (bool, error)

type ControlHandler struct {
    SelectTimeout time.Duration // zero: CF sboTimeout, else DefaultSelectTimeout
    OnSelect  func(ctx context.Context, req ControlRequest) error
    OnOperate func(ctx context.Context, req ControlRequest) error
    OnCancel  func(ctx context.Context, req ControlRequest) error
    OnExecute func(ctx context.Context, req ControlRequest) error // enhanced security: after operate, before the CommandTermination; error = negative

    // Check conditions (IEC 61850-7-2 20.2.1, 20.5.2.7): run only when the request's Check asks.
    CheckInterlock func(ctx context.Context, req ControlRequest) error // operative test at SBOw and Operate; error = blocked-by-interlocking
    CheckSynchro   func(ctx context.Context, req ControlRequest) error // dynamic test at Operate; error = blocked-by-synchrocheck
    SynchroTimeout time.Duration    // synchrocheck time limit; zero checks the RSYN release once
    Interlocking   string           // CILO LN ("CILO1" or "LD/CILO1"): EnaCls gates close, EnaOpn open
    Synchrocheck   string           // RSYN LN: the Operate waits for Rel.stVal TRUE
    Process        *ProcessResponse // opt-in process response of the default operate
    MaxOperDelay   time.Duration    // furthest operTm ahead; zero: DefaultMaxOperDelay
}

type ProcessResponse struct {
    TravelTime      time.Duration // DPC: stVal intermediate-state (00) until the end position
    OpCnt           string        // "LN.DO" or "LD/LN.DO" of an INS operation counter
    PositionReached bool          // refuse an operate to the current position (AddCause position-reached)
}

type ControlRequest struct {
    Ref       string
    Operation string
    CtlVal    *mms.Value
    Origin    Origin
    CtlNum    uint8
    OperTm    time.Time
    Test      bool
    Check     CheckConditions
}
```

After a successful operate of an enhanced-security control
(`CtlModelDirectEnhanced`, `CtlModelSBOEnhanced`) the server sends a
positive CommandTermination: an InformationReport of `LN$CO$DO$Oper`
with the operated value, to the operating connection.

The control follows IEC 61850-7-2 Table 47: one selection per object,
owned by the association; a future `OperTm` waits for activation (a
Cancel by the owner aborts it) and its termination carries the original
operTm; Oper, SBOw and Cancel during execution get
command-already-in-execution. CF `sboTimeout`, `sboClass` (operate-many)
and `operTimeout` (CmdTerm- time-limit-over) apply: a selection keeps
the select timeout in force when it was made, so a later CF `sboTimeout`
write applies to later selections only, and `operTimeout` is read once
when an execution starts. The registered
ctlModel replaces CF `ctlModel` (clients cannot write it), and `stSeld`
follows the selection. A callback refuses with an error: its
`AddCause` goes into the LastApplError, a wrapped write sentinel such as `ErrWriteAccessDenied` (or
`*mms.DataAccessError`) chooses the DataAccessError, else AddCause 12, 19
and 27 give temporarily-unavailable and the others object-access-denied.
Control writes to objects without a registration get object-access-denied.
`ControlRequest.Operation` is `"select"`, `"operate"` or `"cancel"`.

An Operate whose `OperTm` is more than `MaxOperDelay` ahead (24 hours by
default) is refused with AddCause time-limit-over (16) and
object-access-denied, and the control stays as it was.
`CancelTimeActivatedOperate` ends a time activated operate that waits for
its operTm as a Cancel of its client would: the operate is not carried
out, no termination is sent, and the control returns to Unselected. It
reports whether such an operate was waiting; a control that is not
registered is `ErrNotFound`.

Check conditions (IEC 61850-7-2 20.2.1, 20.5.2.7; 7-4 CILO, RSYN). The
interlocking check is an operative test: it runs at SelectWithValue and at
Operate when the request's Check has interlock-check, first the CILO
binding (`Interlocking`: a close needs `EnaCls.stVal` TRUE, an open
`EnaOpn.stVal` TRUE; a ctlVal that is not BOOLEAN is not gated), then
`CheckInterlock`. The synchrocheck is a dynamic test: it runs at Operate
only, after the operative tests, when Check has synchrocheck: the RSYN
binding (`Synchrocheck`) waits up to `SynchroTimeout` for `Rel.stVal`
TRUE, then `CheckSynchro` runs with that deadline. A check whose Check bit
is clear, or that the registration does not supply, is not run. A failed
check refuses with AddCause blocked-by-interlocking (10) or
blocked-by-synchrocheck (11), unless the callback returns a
`*ControlError` with another AddCause: the LastApplError comes first and
the write gets object-access-denied; a time activated operate runs its
checks at operTm and ends with a negative termination. The owner's
Cancel while a time activated operate's synchrocheck waits is accepted
and the operate ends with a negative termination, abortion-by-cancel (15).
RegisterControl refuses a binding the model has not.

`ProcessResponse` (opt-in, default operate only) models what the standard
gives: a DPC with `TravelTime` shows intermediate-state until the end
position, with enhanced security the CommandTermination follows the end
position (CF operTimeout first: negative, time-limit-over, stVal stays
intermediate-state); with normal security the Operate response does not
wait and the control stays in execution until the end position. `OpCnt`
counts operations that reach their end position; `PositionReached`
refuses an operate to the current position (AddCause 5).

### GOOSE engine

```go
type GOOSEOptions struct {
    Transport     goose.Transport // required
    StartDisabled bool            // GoEna false initially
    Logger        *slog.Logger
    Metrics       goose.Metrics
    TimeQuality   uint8 // non-zero overrides the ServerOptions.Clock quality of T
}

type GOOSEEngine struct { /* unexported */ }

func (e *GOOSEEngine) ControlBlocks() []string // "LD/LLN0$GO$name", sorted
func (e *GOOSEEngine) Publisher(ref string) (*goose.Publisher, error)
func (e *GOOSEEngine) SetEnabled(ref string, enabled bool) error
func (e *GOOSEEngine) Stop()
```

Errors wrap `ErrGOOSE` (or `ErrNotFound` for an unknown reference). See
[GOOSE.md](GOOSE.md#server-gocbs).

### SV engine

```go
type SVOptions struct {
    Transport        sv.Transport // required
    StartDisabled    bool         // SvEna false initially
    SmpSynch         uint8        // smpSynch sent
    NominalFrequency float64      // for SmpPerPeriod, default 50
    // MaxSamplesPerSecond bounds the rate SmpRate and SmpMod select, checked
    // when an MSVCB is enabled; 0: DefaultSVMaxSamplesPerSecond (96000),
    // raised to the SCL rate when that is higher; negative: no bound.
    MaxSamplesPerSecond float64
    Logger           *slog.Logger
    Metrics          sv.Metrics
}

type SVEngine struct { /* unexported */ }

func (e *SVEngine) ControlBlocks() []string // "LD/LLN0$MS$name", sorted
func (e *SVEngine) Publisher(ref string) (*sv.Publisher, error) // nil while disabled
func (e *SVEngine) SetEnabled(ref string, enabled bool) error
func (e *SVEngine) Stop()

const DefaultSVMaxSamplesPerSecond = 96000
```

Errors wrap `ErrSV` (or `ErrNotFound` for an unknown reference). See
[SV.md](SV.md#server-msvcbs).

### Setting group engine

```go
func (s *Server) EnableSettingGroups(handler SettingGroupHandler)
func (s *Server) ChangeActiveSettingGroup(ctx context.Context, ld string, sg uint8) error

type SettingGroupHandler struct {
    OnActiveSGChanged func(ctx context.Context, ld string, newSG uint8) error
    OnEditSGSelected  func(ctx context.Context, ld string, editSG uint8) error
    OnConfirmEdit     func(ctx context.Context, ld string, editSG uint8) error
}

// Value banks (IEC 61850-7-2 §16): key is the store key of a setting's
// FC=SG or FC=SE attribute, group is 1..NumOfSG.
func (e *SettingGroupEngine) SettingKeys(ld string) []string
func (e *SettingGroupEngine) SettingGroupValue(key string, group uint8) (*mms.Value, error)
func (e *SettingGroupEngine) SetSettingGroupValue(ctx context.Context, key string, group uint8, val *mms.Value) error

type SettingGroupEngine struct { /* unexported */ }

// Write refusals (IEC 61850-8-1 Table 23) a server callback can return or wrap:
var ErrWriteAccessDenied, ErrWriteTemporarilyUnavailable, ErrWriteTypeInconsistent,
    ErrWriteValueInvalid, ErrWriteHardwareFault error

func (e *SettingGroupEngine) HandleSGCBWrite(ctx context.Context, ldName, subfield string, val *mms.Value) error
func (e *SettingGroupEngine) GetActiveSettingGroup(ldName string) uint8
func (e *SettingGroupEngine) GetEditSettingGroup(ldName string) uint8
```

The engine keeps one value bank per setting group for every FC=SG and
FC=SE leaf of the logical device. FC=SG holds the active group's values;
SelectActiveSG (ActSG) loads the selected bank into it, SelectEditSG
(EditSG) copies a group into FC=SE, SetEditSGValue writes FC=SE, and
ConfirmEditSGValues (CnfEdit) copies FC=SE into the group's bank, and
into FC=SG when that group is active; SelectEditSG 0 discards the edit.
The banks start from the SCL `Val sGroup="n"` values (IEC 61850-6
9.5.4.4); a group without a value of its own takes the `Val` without
`sGroup`, else the DA's value. A DA with `fc="SE"` implies the `fc="SG"`
one (IEC 61850-6 Table 47), which the model adds. Active settings change
through `Server.SetValue`, so reports, logs and GOOSE follow them. A
value a handler callback sets on FC=SG (OnActiveSGChanged) or FC=SE
(OnEditSGSelected) wins over the bank and is kept in it. The callbacks run
under a recover, as `ControlHandler` callbacks do: a callback that ends
abnormally is logged and refuses the write with object-access-denied, as
a returned error does.

SGCB `NumOfSG`, `LActTm` and `ResvTms` are read-only (IEC 61850-7-2
Table 36): a write gets object-access-denied. A write of an SGCB
component with a value of the wrong type gets type-inconsistent
(IEC 61850-8-1 8.1.3.4.4.2). Both hold also when `EnableSettingGroups`
was not called. A read of an FC=SE FC-group or data object (`LN$SE`,
`LN$SE$DO`) without a selected edit group gets a negative response, as
attribute reads do (IEC 61850-7-2 16.2.2.5); a read of the bare LN name
is answered (KNOWN_LIMITATIONS.md).

### Journal engine

```go
func (s *Server) EnableJournals(opts ...JournalEngineOption) *JournalEngine

type JournalEngineOption func(*JournalEngine)

func WithJournalMaxEntries(n int) JournalEngineOption
func WithJournalProvider(p *MemoryJournalProvider) JournalEngineOption

type JournalEngine struct { /* unexported */ }

func (e *JournalEngine) Provider() *MemoryJournalProvider
func (e *JournalEngine) LogEvent(domain, journal string, occTime time.Time, vars []mms.JournalVariable) []byte
func (e *JournalEngine) LogValueWrite(ctx context.Context, storeKey string, occTime time.Time)
func (e *JournalEngine) HandleLCBWrite(ctx context.Context, ldName, lcbItem, attr string, val *mms.Value) error
```

Every `servermodel.LogDef` is a log control block `<LN>$LG$<Name>` (IEC 61850-8-1 §17.3.3.2) writing to the journal `<LN>$<LogName>` (`LogName` empty: `Name`; SCL LogControl `logName`, default `GeneralLog`). `LogValueWrite`, called by `Server.SetValue` and for every client write of a data attribute, journals the members of the enabled LCBs whose data set contains the attribute and whose trigger options the write meets, followed by their reason code; writes outside an LCB data set are not journaled. With TrgOps integrity and IntgPd > 0 all members are journaled every IntgPd. LogRef, DatSet, TrgOps and IntgPd cannot be written while LogEna is TRUE (temporarily-unavailable). OldEntrTm, NewEntrTm, OldEnt and NewEnt follow the journal; entries a program adds with `MemoryJournalProvider.AddEntry` directly are not reflected until the next entry the engine adds (`LogEvent` updates them).

### MemoryJournalProvider

```go
type MemoryJournalOption func(*MemoryJournalProvider)

func WithMaxEntries(n int) MemoryJournalOption
func NewMemoryJournalProvider(opts ...MemoryJournalOption) *MemoryJournalProvider

func (p *MemoryJournalProvider) RegisterJournal(domain, journal string)
func (p *MemoryJournalProvider) AddEntry(domain, journal string, occTime time.Time, vars []mms.JournalVariable) []byte
func (p *MemoryJournalProvider) EntryCount(domain, journal string) int
func (p *MemoryJournalProvider) ListJournals(ctx context.Context, domain string) ([]string, error)
func (p *MemoryJournalProvider) ReadTimeRange(ctx context.Context, domain, journal string, start, stop time.Time, maxEntries int) (*mms.JournalResult, error)
func (p *MemoryJournalProvider) ReadStartAfter(ctx context.Context, domain, journal string, afterID []byte, afterTime time.Time, maxEntries int) (*mms.JournalResult, error)
```

`ReadTimeRange` and `ReadStartAfter` of a journal that was neither registered nor written return an error wrapping `fs.ErrNotExist`, which go-mms answers with object-non-existent (IEC 61850-7-2 §17.3.5.2.4).

---

## GOOSE package

`import "github.com/otfabric/go-iec61850/goose"` — full guide in
[GOOSE.md](GOOSE.md).

### Frames

```go
const EtherType uint16 = 0x88B8
const EtherTypeVLAN uint16 = 0x8100
const SimulationBit uint16 = 0x8000
const MaxPayload = 1500

type MAC = l2.MAC // see the L2 package
var Broadcast MAC
func ParseMAC(s string) (MAC, error) // fails with *goose.ConfigError

type VLAN struct { Priority uint8; DEI bool; ID uint16 }

type Frame struct {
    Dst, Src             MAC
    VLAN                 *VLAN
    AppID                uint16
    Simulation           bool
    Reserved1, Reserved2 uint16
    PDU                  PDU
}

type PDU struct {
    GocbRef           string
    TimeAllowedToLive uint32 // ms
    DatSet, GoID      string
    T                 time.Time
    TimeQuality       uint8
    StNum, SqNum      uint32
    Test              bool
    ConfRev           uint32
    NdsCom            bool
    NumDatSetEntries  uint32
    AllData           []*mms.Value
    Security          []byte
}

type Limits struct { MaxDepth, MaxElements int }
var DefaultLimits = Limits{MaxDepth: 16, MaxElements: 4096}

func Encode(f *Frame) ([]byte, error)
func AppendFrame(dst []byte, f *Frame) ([]byte, error)
func EncodePDU(p *PDU) ([]byte, error)
func Decode(b []byte) (*Frame, error)
func DecodeWithLimits(b []byte, lim Limits) (*Frame, error)
func DecodePDU(b []byte) (*PDU, error)
func EncodeData(v *mms.Value) ([]byte, error)
func DecodeData(b []byte) (*mms.Value, error)
func SameShape(a, b *mms.Value) bool
func MatchesType(v *mms.Value, ts mms.TypeSpec) bool
func ZeroValue(ts mms.TypeSpec) *mms.Value
```

### Publisher

```go
const DefaultMinTime = 10 * time.Millisecond
const DefaultMaxTime = time.Second

type PublisherConfig struct {
    Dst, Src             MAC   // Src defaults to the transport address
    VLAN                 *VLAN
    AppID                uint16
    GocbRef, DatSet, GoID string
    ConfRev              uint32
    MinTime, MaxTime     time.Duration
    TimeAllowedToLive    time.Duration // default 2*MaxTime
    Test, Simulation, NdsCom bool
    InitialStNum         uint32
    Values               []*mms.Value
    Logger               *slog.Logger // records queued off the sending goroutines
    Metrics              Metrics      // calls queued off the sending goroutines
    ObservationQueue     int // Metrics calls queued; 0: DefaultObservationQueue (1024)
    SendQueue            int // frames waiting for the Transport; 0: DefaultSendQueue (32)
    TimeQuality          uint8 // T quality without Clock; 0: DefaultTimeQuality (0x2a)
    Now                  func() time.Time // stamps T without Clock (read off the sending goroutines)
    Clock                func() (t time.Time, quality uint8) // stamps T and its quality
}

type PublisherState struct {
    StNum, SqNum uint32
    T            time.Time
    Enabled      bool
    Interval     time.Duration
    Sent         uint64
    SendErrors   uint64 // frames the transport rejected (or panicked on)
    SendDropped  uint64 // frames not sent: SendQueue full, or Close (since v1.32.0)
    // Since v1.36.0: the Transport.Send and Clock calls Close stopped
    // waiting for (it only grows), and of those, the ones not returned yet.
    SendAbandoned, ClockAbandoned               uint64
    SendAbandonedRunning, ClockAbandonedRunning int
}

func NewPublisher(t Transport, cfg PublisherConfig) (*Publisher, error)
func (p *Publisher) Run(ctx context.Context) error
func (p *Publisher) Publish(values []*mms.Value) error // queues the frame; does not wait for Send
func (p *Publisher) SetFlags(test, simulation, ndsCom bool) error
func (p *Publisher) SetEnabled(enabled bool) error // false: waits for the frames queued before it
func (p *Publisher) State() PublisherState
func (p *Publisher) Config() PublisherConfig
func (p *Publisher) ObservationStats() ObservationStats
func (p *Publisher) FlushObservations(ctx context.Context) error
func (p *Publisher) Close() error // CloseContext with a context of DefaultCloseTimeout
func (p *Publisher) CloseContext(ctx context.Context) error // since v1.36.0
```

`Close` and `CloseContext` drain the publisher within a bound (since
v1.36.0; before, `Close` did not wait): they wait for the frames queued
before them to be sent, for a `Clock` call in progress and for the
`Metrics` calls and log records queued, until ctx is done and at most
`DefaultCloseTimeout` (5 s) in all. They then return nil, or ctx's error
or `context.DeadlineExceeded`: the frames and observations still queued
are dropped and counted (`SendDropped`, `ObservationStats().Dropped`),
and a `Send` or `Clock` call that has not returned is counted in
`SendAbandoned` or `ClockAbandoned`, and in its `Running` count until it
returns. Called from the Transport's `Send`, it does not wait for that
call.

Since v1.32.0 the Transport is called by a goroutine of the publisher
only, never by `Publish`, `SetFlags`, `SetEnabled` or `Run`, and with no
lock held: a frame is built under the publisher's lock and queued (at
most `SendQueue` frames), and the goroutine sends the queued frames one at
a time in the order of their states and sequence numbers. A Transport
that blocks holds that goroutine only; a frame that finds the queue full
is dropped and counted in `SendDropped`, and no retransmission is built
while a frame waits. `Publish` no longer returns the Transport's error:
it is counted in `SendErrors` and reported to the `Metrics` and the
`Logger`.

### Subscriber

```go
type SubscriberConfig struct {
    Limits           Limits
    Logger           *slog.Logger
    Metrics          Metrics
    OnDecodeError    func(raw []byte, err error)
    DecodeErrorQueue int // OnDecodeError calls queued; 0: DefaultDecodeErrorQueue (64)
    ObservationQueue int // Metrics calls queued; 0: DefaultObservationQueue (1024)
    Now              func() time.Time // read off the receiving goroutine
}

const DefaultDecodeErrorQueue = 64
const DefaultCloseTimeout = 5 * time.Second // the bound of Close

type SubscriptionConfig struct {
    Dst              MAC      // zero: any
    AppIDs           []uint16 // empty: any
    GocbRef          string
    Src              MAC
    DatSet, GoID     string   // validated when set
    ConfRev          uint32   // validated when non-zero
    Members          []mms.TypeSpec
    AcceptSimulation bool
    OnlyStateChanges bool
    Handler          func(Event) // instead of the channel, on a goroutine of the subscription
    QueueSize        int         // default 256; full: dropped, counted, announced in Event.LostBefore
    MaxStreams       int         // streams supervised; 0: DefaultMaxStreams (4096)
}

const DefaultMaxStreams = 4096

type SubscriptionCounters struct {
    StreamsRefused     uint64 // frames of a new stream beyond MaxStreams
    CallbacksRecovered uint64 // Handler calls that did not return normally
    CloseAbandoned     uint64 // CloseContext calls that stopped waiting for the Handler
}

func NewSubscriber(t Transport, cfg SubscriberConfig) (*Subscriber, error)
func (s *Subscriber) Subscribe(cfg SubscriptionConfig) (*Subscription, error)
func (s *Subscriber) Run(ctx context.Context) error
func (s *Subscriber) HandleFrame(raw []byte)
func (s *Subscriber) Close() error // waits for the Handlers at most DefaultCloseTimeout
func (s *Subscriber) CloseContext(ctx context.Context) error // waits for the Handlers within ctx
func (s *Subscriber) CallbacksRecovered() uint64 // OnDecodeError and Metrics calls
func (s *Subscriber) DecodeErrorsDropped() uint64 // OnDecodeError calls the full queue dropped
func (s *Subscriber) DecodeErrorsAbandoned() uint64 // closes that stopped waiting for OnDecodeError
func (s *Subscriber) Counters() SubscriberCounters // frames and events, without application code; ClockAbandoned(Running): Now calls Close stopped waiting for (since v1.36.0)
func (s *Subscriber) ObservationStats() ObservationStats // Metrics calls and log records
func (s *Subscriber) FlushObservations(ctx context.Context) error
func (sub *Subscription) Events() <-chan Event
func (sub *Subscription) Supervision() []Supervision
func (sub *Subscription) Counters() SubscriptionCounters
func (sub *Subscription) Close() error // waits for the Handler at most DefaultCloseTimeout
func (sub *Subscription) CloseContext(ctx context.Context) error // waits for the Handler within ctx

type EventKind int // EventMessage, EventTimeout, EventStNumGap, EventSqNumGap,
                   // EventDuplicate, EventOutOfOrder, EventRestart,
                   // EventInvalid, EventSupervision
type Status int    // StatusWaiting, StatusOK, StatusTimeout, StatusInvalid,
                   // StatusNeedsCommissioning

type Event struct {
    Kind                 EventKind
    Received             time.Time
    Frame                *Frame
    NewState             bool
    PrevStNum, PrevSqNum uint32
    State                Supervision
    Err                  error
    LostBefore           uint64 // events of the stream the full queue dropped right before this one
}

type StreamKey struct { Src MAC; AppID uint16; GocbRef string }

type Supervision struct {
    Stream                    StreamKey
    Status                    Status
    St, SimSt, NdsCom         bool
    LastStNum, LastSqNum      uint32
    ConfRevNum, RxConfRevNum  uint32
    LastRx                    time.Time
    TimeAllowedToLive         time.Duration
    LastErr                   error
    Messages, StateChanges, Duplicates, OutOfOrder,
    StNumGaps, SqNumGaps, Restarts, Timeouts,
    Invalid, DroppedEvents    uint64
}
```

### Transports

```go
type Transport interface {
    Send(frame []byte) error
    Recv(ctx context.Context) ([]byte, error)
    HardwareAddr() MAC
    Close() error
}

// Aliases of the l2 types (see the L2 package): a transport opened
// with goose.Open can be passed to sv and the other way round.
type TransportOptions = l2.TransportOptions // EtherTypes, Promiscuous, Multicast, ReceiveLocal, Logger
type Hub = l2.Hub
type HubPort = l2.HubPort
type Faults = l2.Faults
type HubStats = l2.HubStats

// AF_PACKET on Linux, BPF on macOS/BSD, ErrUnsupportedPlatform elsewhere.
func Open(iface string, opts TransportOptions) (Transport, error)

func NewHub() *Hub
func (h *Hub) NewPort(mac MAC) *HubPort // implements Transport
func (h *Hub) SetFaults(f Faults)
func (h *Hub) Stats() HubStats
func (h *Hub) Flush()

type Faults struct {
    Loss, Duplicate, Reorder float64 // probabilities
    Delay                    time.Duration
    Seed                     int64
    Mutate                   func(frame []byte) []byte
}
type HubStats struct { Sent, Delivered, Lost, Duplicated, Reordered, Overflow uint64 }
```

### SCL binding

```go
type ControlBlock struct {
    IEDName, APName, LDInst, LNName, Name string
    GocbRef, DatSet, GoID string // on-wire references
    ConfRev    uint32
    FixedOffs  bool
    HasAddress bool
    Dst        MAC
    AppID      uint16
    VLAN       *VLAN
    MinTime, MaxTime time.Duration
    Members    []Member
}

type Member struct { Ref, FC string; Type mms.TypeSpec }

func ControlBlocksFromSCL(doc *scl.SCL) ([]ControlBlock, error)
func ControlBlocksFromSCLWithOptions(doc *scl.SCL, opts SCLOptions) ([]ControlBlock, error)

type SCLOptions struct {
    MaxExpandedNodes int // all IEDs together; 0: scl.DefaultMaxExpandedNodes
}
func ControlBlockFromSCL(doc *scl.SCL, iedName, ldInst, cbName string) (*ControlBlock, error)
func (cb *ControlBlock) MemberTypes() []mms.TypeSpec
func (cb *ControlBlock) DefaultValues() []*mms.Value
func (cb *ControlBlock) PublisherConfig() (PublisherConfig, error)
func (cb *ControlBlock) SubscriptionConfig() SubscriptionConfig
```

### Observability and errors

```go
type Metrics interface {
    FrameSent(gocbRef string, retransmission bool)
    SendError(gocbRef string, err error)
    FrameReceived(gocbRef string)
    FrameDropped(reason string) // "decode", "simulation", "filtered", "streams"
    Event(gocbRef string, kind EventKind, dropped bool)
}
type NopMetrics struct{}

type DecodeError struct { Field string; Offset int; Message string; Err error }
type EncodeError struct { Field string; Index int; Err error }
type ValidationError struct { GocbRef, Field, Want, Got string; Err error }
type ConfigError struct { Field, Message string }
type TransportError struct { Op, Interface string; Err error; Kind error }
```

Sentinels are listed in [GOOSE.md](GOOSE.md#errors).

---

## SV package

`import "github.com/otfabric/go-iec61850/sv"` — full guide in [SV.md](SV.md).

### Frames

```go
const EtherType uint16 = 0x88BA
const EtherTypeVLAN uint16 = 0x8100
const SimulationBit uint16 = 0x8000
const MaxPayload = 1500
const MaxIDLength = 129 // svID and datSet, VisibleString129
const SmpSynchNone, SmpSynchLocal, SmpSynchGlobal uint8 = 0, 1, 2

type SmpMod uint16 // SmpPerPeriod, SmpPerSec, SecPerSmp
func (m SmpMod) String() string

type Frame struct {
    Dst, Src             MAC
    VLAN                 *VLAN
    AppID                uint16
    Simulation           bool
    Reserved1, Reserved2 uint16
    PDU                  PDU
}
func (f *Frame) String() string

type PDU struct {
    NoASDU   int    // 0 on encode: len(ASDUs)
    Security []byte // opaque
    ASDUs    []ASDU
}

type ASDU struct {
    SvID, DatSet  string // DatSet optional
    SmpCnt        uint16
    ConfRev       uint32
    RefrTm        time.Time; RefrTmQuality uint8; HasRefrTm bool
    SmpSynch      uint8
    SmpRate       uint16; HasSmpRate bool
    Sample        []byte
    SmpMod        SmpMod; HasSmpMod bool
    GmIdentity    [8]byte; HasGmIdentity bool
}

type Limits struct { MaxASDUs, MaxSample int }
var DefaultLimits = Limits{MaxASDUs: 64, MaxSample: 1500}

func Encode(f *Frame) ([]byte, error)
func AppendFrame(dst []byte, f *Frame) ([]byte, error)
func EncodePDU(p *PDU) ([]byte, error)
func Decode(b []byte) (*Frame, error)                // copies
func DecodeInto(f *Frame, b []byte, lim Limits) error // reuses f, aliases b
func DecodePDU(b []byte) (*PDU, error)
```

### Datasets

```go
type Kind uint8 // KindInvalid (zero), KindBoolean, KindInt8, KindInt16, KindInt32, KindInt64,
                // KindUint8, KindUint16, KindUint24, KindUint32, KindFloat32, KindFloat64,
                // KindEnum, KindDbpos, KindQuality, KindTimestamp
func (k Kind) Size() int
func (k Kind) String() string
func KindOf(bType string) (Kind, bool)

type Layout []Kind
func (l Layout) Size() int
func (l Layout) Offsets() []int
func (l Layout) Validate() error
func (l Layout) Encode(dst []byte, values []*mms.Value) ([]byte, error)
func (l Layout) Decode(sample []byte) ([]*mms.Value, error)
func (l Layout) String() string

type Quality uint32 // QualityGood, QualityInvalid, QualityReserved, QualityQuestionable,
                    // QualityValidityMask, QualityOverflow … QualitySubstituted,
                    // QualityTest, QualityOperatorBlocked, QualityDerived
func (q Quality) Validity() Quality
func (q Quality) IsGood() bool
func (q Quality) Value() *mms.Value
func QualityFromValue(v *mms.Value) (Quality, error)

func Int32At(sample []byte, off int) int32
func Float32At(sample []byte, off int) float32
func QualityAt(sample []byte, off int) Quality
func TimestampAt(sample []byte, off int) (time.Time, uint8)

// UCA 9-2LE
const LESampleSize = 64
const LECurrentScale = 0.001 // A per count
const LEVoltageScale = 0.01  // V per count
const LESmpRateProtection, LESmpRateMetering = 80, 256 // samples per period
var LELayout Layout
type Point struct { Value int32; Q Quality }
type LESample struct { Current, Voltage [4]Point }
func (s *LESample) Append(dst []byte) []byte
func DecodeLE(sample []byte, s *LESample) error
func Amps(count int32) float64; func AmpsCount(a float64) int32   // 1 mA/count
func Volts(count int32) float64; func VoltsCount(v float64) int32 // 10 mV/count
```

### Publisher

```go
const DefaultNominalFrequency = 50.0 // Hz, for SmpPerPeriod rates
const DefaultMaxBurst = 16           // frames sent at once to catch up
const DefaultTimeQuality uint8 = 0x2a // refrTm quality: not synchronised

type PublisherConfig struct {
    Dst, Src         MAC
    VLAN             *VLAN
    AppID            uint16
    Simulation       bool
    SvID, DatSet     string
    ConfRev          uint32
    SmpRate          uint16
    SmpMod           SmpMod
    NominalFrequency float64 // default 50
    NoASDU           int     // default 1
    SmpSynch         uint8
    RefrTm, SendSmpRate, SendSmpMod bool
    GmIdentity       *[8]byte
    SmpCntWrap       int  // default: samples per second when integral, else 65536
    AlignSecond      bool // start at a whole second with smpCnt 0
    Layout           Layout
    Sample           []byte
    Source           func(info SampleInfo, dst []byte) []byte
    Disabled         bool
    MaxBurst         int // default 16
    ObservationQueue int // Metrics calls queued; 0: DefaultObservationQueue (1024)
    Now              func() time.Time // stamps refrTm without Clock (read off the sending goroutine)
    TimeQuality      uint8            // refrTm quality without Clock; 0: DefaultTimeQuality
    Clock            func() (t time.Time, quality uint8) // refrTm of the frame's last sample
    Logger           *slog.Logger
    Metrics          Metrics
}
type SampleInfo struct { Index uint64; SmpCnt uint16; Time time.Time }
type PublisherState struct {
    Enabled bool; SmpSynch uint8; NextSmpCnt uint16
    Samples, Frames, Skipped, Late, SendErrors uint64
    Rate float64
    // Since v1.36.0: the Runs Close stopped waiting for, held by the
    // Transport's Send or the Source, and the Clock calls; it only grows.
    // Running: of those, the ones not returned yet.
    SendAbandoned, ClockAbandoned               uint64
    SendAbandonedRunning, ClockAbandonedRunning int
}

func NewPublisher(t Transport, cfg PublisherConfig) (*Publisher, error)
func (p *Publisher) Run(ctx context.Context) error
func (p *Publisher) Update(values []*mms.Value) error
func (p *Publisher) UpdateSample(sample []byte) error
func (p *Publisher) SetEnabled(enabled bool)
func (p *Publisher) SetSmpSynch(s uint8)
func (p *Publisher) SetSimulation(sim bool)
func (p *Publisher) State() PublisherState
func (p *Publisher) Config() PublisherConfig
func (p *Publisher) ObservationStats() ObservationStats
func (p *Publisher) FlushObservations(ctx context.Context) error
func (p *Publisher) Close() error // CloseContext with a context of DefaultCloseTimeout
func (p *Publisher) CloseContext(ctx context.Context) error // since v1.36.0: waits for Run, the Clock and the observations, bounded
func SamplesPerSecond(smpRate uint16, mod SmpMod, nominalFrequency float64) float64
func DefaultSmpCntWrap(rate float64) int
```

### Subscriber

```go
const DefaultTimeout = 100 * time.Millisecond // stream timeout when SubscriptionConfig.Timeout is zero
const DefaultEventQueue = 256                // Events() capacity

type SubscriberConfig struct {
    Limits              Limits
    AcceptSimulation    bool
    SupervisionInterval time.Duration // default 10 ms
    OnDecodeError       func(frame []byte, err error)
    DecodeErrorQueue    int // OnDecodeError calls queued; 0: DefaultDecodeErrorQueue (64)
    ObservationQueue    int // Metrics calls queued; 0: DefaultObservationQueue (1024)
    Now                 func() time.Time // read off the receiving and supervision goroutines
    Logger              *slog.Logger     // records queued off those goroutines
    Metrics             Metrics          // calls queued off those goroutines
}
type SubscriptionConfig struct {
    Dst, Src         MAC
    AppIDs           []uint16
    SvID, DatSet     string
    ConfRev          uint32
    SmpRate          uint16
    SmpMod           SmpMod
    SampleSize       int
    Layout           Layout
    NominalFrequency float64
    SmpCntWrap       int
    Timeout          time.Duration // default 100 ms
    OnASDU           func(*Sample) // on a goroutine of the subscription, or:
    ASDUQueue        int           // frames queued for OnASDU; 0: DefaultASDUQueue (256)
    SampleQueue      int           // Samples() channel
    EventQueue       int           // default 256
    MaxStreams       int           // streams supervised; 0: DefaultMaxStreams (4096)
}
const DefaultMaxStreams = 4096
const DefaultDecodeErrorQueue = 64
const DefaultASDUQueue = 256
const DefaultCloseTimeout = 5 * time.Second // the bound of Close
type SubscriptionCounters struct {
    StreamsRefused     uint64 // ASDUs of a new stream beyond MaxStreams
    CallbacksRecovered uint64 // OnASDU calls that did not return normally
    CloseAbandoned     uint64 // closes that stopped waiting for OnASDU
}
type StreamKey struct { Src MAC; AppID uint16; SvID string }
type Sample struct {
    Stream   StreamKey
    Received time.Time
    Frame    *Frame
    Index    int
    ASDU     *ASDU
    Lost     int // samples the publisher sent that were not received (SmpCnt gap)
    Dropped  int // samples received but dropped by the full queue right before this one
}
type EventKind int // EventStart, EventGap, EventDuplicate, EventOutOfOrder, EventTimeout,
                   // EventRestored, EventSynch, EventConfRev, EventInvalid
type Event struct {
    Kind     EventKind
    Stream   StreamKey
    Time     time.Time
    SmpCnt   uint16
    Lost     int
    SmpSynch uint8
    ConfRev  uint32
    Err      error
    LostBefore uint64 // events the full event channel dropped right before this one
}
type Status int // StatusOK, StatusTimeout, StatusInvalid
type Stats struct {
    Stream     StreamKey
    Status     Status
    Frames, ASDUs, Lost, Duplicates, OutOfOrder, Invalid, Timeouts, QueueDrops uint64
    LastSmpCnt uint16
    SmpSynch   uint8
    ConfRev    uint32
    Simulation bool
    SmpCntWrap int
    Rate       float64
    First, Last time.Time
}

func NewSubscriber(t Transport, cfg SubscriberConfig) (*Subscriber, error) // t may be nil
func (s *Subscriber) Subscribe(cfg SubscriptionConfig) (*Subscription, error)
func (s *Subscriber) Run(ctx context.Context) error
func (s *Subscriber) HandleFrame(raw []byte)
func (s *Subscriber) CheckTimeouts()
func (s *Subscriber) Close() error // waits for OnASDU at most DefaultCloseTimeout
func (s *Subscriber) CallbacksRecovered() uint64 // OnDecodeError and Metrics calls
func (s *Subscriber) DecodeErrorsDropped() uint64 // OnDecodeError calls the full queue dropped
func (s *Subscriber) DecodeErrorsAbandoned() uint64 // closes that stopped waiting for OnDecodeError
func (s *Subscriber) Counters() SubscriberCounters // frames and events, without application code; ClockAbandoned(Running): Now calls Close stopped waiting for (since v1.36.0)
func (s *Subscriber) ObservationStats() ObservationStats // Metrics calls and log records
func (s *Subscriber) FlushObservations(ctx context.Context) error
func (sub *Subscription) Events() <-chan Event
func (sub *Subscription) Samples() <-chan Sample
func (sub *Subscription) Stats() []Stats
func (sub *Subscription) Counters() SubscriptionCounters
func (sub *Subscription) Close() error // waits for OnASDU at most DefaultCloseTimeout
```

A subscription supervises at most `MaxStreams` streams; an ASDU of a new
stream beyond them is dropped, counted in `StreamsRefused` and reported
to `Metrics.FrameDropped("streams")`. `OnASDU`, `OnDecodeError` and the
`Metrics` methods are called under a recover: a call that does not
return normally is logged with its stack at error level and counted, and
the subscriber goes on. The GOOSE subscriber does the same for frames
and its `Handler`.

No application callback runs on the goroutine that receives the frames
(`Run`'s), so one that blocks holds neither the reception nor the other
subscriptions, also of other subscribers sharing a transport through an
`l2.Demux`:

- `OnDecodeError` (GOOSE and SV) goes through a queue of
  `DecodeErrorQueue` calls (default 64) to one goroutine of the
  subscriber, in order, each with its own copy of the frame; a call
  beyond the queue is dropped and counted in `DecodeErrorsDropped`.
  `Subscriber.Close` stops the calls: none is queued after it, and it
  waits for those queued before it (within its bound; counted in
  `DecodeErrorsAbandoned` when the bound ends first).
- The GOOSE `Handler` runs on the subscription's goroutine behind its
  event queue (`QueueSize`). A full queue drops the event, counts it in
  `Supervision.DroppedEvents`, and the next event of the stream that is
  queued says how many in `Event.LostBefore`. A GOOSE message carries the
  whole data set, so the next `EventMessage` restores the publisher's
  state; with `OnlyStateChanges` the first message after a loss is
  delivered even when it is a retransmission.
- The SV `OnASDU` runs on a goroutine of the subscription behind a queue
  of `ASDUQueue` frames (default 256, 64 ms of a 4000 frames/s stream).
  A full queue drops the frame's ASDUs, counts them in `Stats.QueueDrops`,
  and the next sample of the stream that is delivered says how many in
  `Sample.Dropped` (`Sample.Lost` stays the publisher-side SmpCnt gap).
  Sampled values are not repeated, so a dropped sample is gone; the
  application decides whether a gap invalidates what it computes. The
  goroutine is started for the first frame and ends after one idle
  second. The `Samples` and `Events` channels drop and announce the same
  way (`Sample.Dropped`, `Event.LostBefore`).

Before v1.31.0 `OnDecodeError` and `OnASDU` ran on the receiving
goroutine by default, and a full GOOSE queue only counted its drops.

The `Metrics` and `Logger` of a subscription are called after its lock
is released, so they may call `Supervision`, `Stats` or `Counters`.
`Close` of a subscription and of a subscriber (GOOSE and SV) waits for
the callbacks in progress at most `DefaultCloseTimeout` (5 s), then
counts `CloseAbandoned` and returns `context.DeadlineExceeded`; called
from the callback, it does not wait for that call. The GOOSE
`CloseContext` waits only until its context ends. `l2.Demux.Close` is
bounded the same way, and `l2.Demux.CloseContext` takes a context, for a
transport whose `Close` or `Recv` does not return. Before v1.31.0 these
`Close` methods waited without a bound.

```go
sub, err := s.Subscribe(sv.SubscriptionConfig{
    SvID: "MU01",
    OnASDU: func(smp *sv.Sample) {
        if smp.Lost > 0 || smp.Dropped > 0 {
            resetWindow() // samples are missing before this one
        }
        add(smp)
    },
})
```

### SCL binding

```go
type ControlBlock struct {
    IEDName, APName, LDInst, LNName, Name string
    SvCBRef, SvID, DatSet string
    ConfRev    uint32
    SmpRate    uint16
    SmpMod     SmpMod
    NoASDU     int
    Opts       OptFlds
    HasAddress bool
    Dst        MAC
    AppID      uint16
    VLAN       *VLAN
    Members    []Member
    Layout     Layout
}
type OptFlds struct { RefreshTime, SampleSynchronized, SampleRate, DataSet, Security bool }
type Member struct { Ref, FC string; Kinds []Kind }

func ControlBlocksFromSCL(doc *scl.SCL) ([]ControlBlock, error)
func ControlBlocksFromSCLWithOptions(doc *scl.SCL, opts SCLOptions) ([]ControlBlock, error)

type SCLOptions struct {
    MaxExpandedNodes int // all IEDs together; 0: scl.DefaultMaxExpandedNodes
}
func ControlBlockFromSCL(doc *scl.SCL, iedName, ldInst, cbName string) (*ControlBlock, error)
func (cb *ControlBlock) PublisherConfig() (PublisherConfig, error)
func (cb *ControlBlock) SubscriptionConfig() SubscriptionConfig
```

### Transports, metrics and errors

```go
type MAC = l2.MAC; type VLAN = l2.VLAN
type Transport = l2.Transport; type TransportOptions = l2.TransportOptions
type TransportError = l2.TransportError
type Hub = l2.Hub; type HubPort = l2.HubPort; type HubStats = l2.HubStats; type Faults = l2.Faults
func Open(iface string, opts TransportOptions) (Transport, error) // EtherTypes default: SV
func NewHub() *Hub
func ParseMAC(s string) (MAC, error) // fails with *sv.ConfigError

type Metrics interface {
    FrameSent(svID string, asdus int)
    SendError(svID string, err error)
    ASDUReceived(svID string)
    FrameDropped(reason string) // "decode", "simulation", "filtered", "streams"
    Event(svID string, kind EventKind, dropped bool)
}
type NopMetrics struct{}

type DecodeError struct { Field string; Offset int; Message string; Err error }
type ValidationError struct { SvID, Field, Want, Got string; Err error }
type ConfigError struct { Field, Message string }
```

Sentinels are listed in [SV.md](SV.md#errors).

---

## L2 package

`import "github.com/otfabric/go-iec61850/l2"` — the raw Ethernet layer
shared by `goose` and `sv` (their `MAC`, `Transport`, `Hub` … are
aliases of these types).

```go
const EtherTypeGOOSE, EtherTypeGSE, EtherTypeSV, EtherTypeVLAN uint16 = 0x88B8, 0x88B9, 0x88BA, 0x8100
const DefaultDemuxQueue = 4096 // per-EtherType queue of a Demux
const DefaultCloseTimeout = 5 * time.Second // the bound of Demux.Close

type MAC [6]byte
var Broadcast MAC
func ParseMAC(s string) (MAC, error)
func (m MAC) String() string
func (m MAC) IsZero() bool
func (m MAC) IsMulticast() bool
func (m MAC) IsGOOSEMulticast() bool // 01-0C-CD-01-xx-xx
func (m MAC) IsSVMulticast() bool    // 01-0C-CD-04-xx-xx
func (m MAC) MarshalText() ([]byte, error)
func (m *MAC) UnmarshalText(b []byte) error

type VLAN struct { Priority uint8; DEI bool; ID uint16 }
func (v VLAN) TCI() (uint16, bool)
func VLANFromTCI(tci uint16) VLAN

type Transport interface {
    Send(frame []byte) error
    Recv(ctx context.Context) ([]byte, error)
    HardwareAddr() MAC
    Close() error
}
type TransportOptions struct {
    EtherTypes   []uint16 // frames received (max 32); empty: GOOSE only
    Multicast    []MAC
    Promiscuous  bool
    ReceiveLocal bool
    Logger       *slog.Logger
}
func Open(iface string, opts TransportOptions) (Transport, error)

// Demux splits one transport by EtherType.
func NewDemux(t Transport, queue int) *Demux // queue < 1: DefaultDemuxQueue
func EtherTypeOf(frame []byte) (uint16, bool)
func (d *Demux) Port(etherTypes ...uint16) (*DemuxPort, error) // a Transport
func (d *Demux) Stats() DemuxStats // Received, Unmatched, Overflow, CloseAbandoned
func (d *Demux) Err() error
func (d *Demux) Close() error // waits for the transport at most DefaultCloseTimeout (5 s)
func (d *Demux) CloseContext(ctx context.Context) error // waits for the transport within ctx

type Hub struct { /* in-memory segment */ }
func NewHub() *Hub
func (h *Hub) NewPort(mac MAC) *HubPort
func (h *Hub) SetFaults(f Faults) // Loss, Duplicate, Reorder, Delay, Seed, Mutate
func (h *Hub) Stats() HubStats    // Sent, Delivered, Lost, Duplicated, Reordered, Overflow
func (h *Hub) Flush()
```

Sentinels: `ErrClosed`, `ErrUnsupportedPlatform`, `ErrPermission`,
`ErrInterfaceNotFound`, `ErrInvalidConfig` (shared by `goose` and `sv`).

---

## SCL Package

Package `scl` parses, validates, and exports IEC 61850 SCL (Substation
Configuration Language) files. Supports schema versions 1.7, 2007B, 2007B4,
and 2007C5; other version tuples in the IEC namespace are parsed with the
closest of these, with a `schema-fallback` warning.

### Parsing

```go
// Primary API
func ParseBytes(data []byte, opts ParseOptions) (*Result, error)
func ParseFileOpts(path string, opts ParseOptions) (*Result, error)

// Convenience wrappers (return *SCL directly)
func Parse(r io.Reader) (*SCL, error)
func ParseFile(path string) (*SCL, error)
```

`ParseWithOptions` and `ParseFileWithOptions` are deprecated; use `ParseBytes`
and `ParseFileOpts` directly.

### ParseOptions

```go
type ParseOptions struct {
    ValidateSemantic bool         // run semantic validation after parsing
    Strict           bool         // return error if any diagnostic has error severity
    Kind             DocumentKind // override document kind detection
    MaxDiagnostics   int          // most diagnostics kept; 0: all
    AssumeSCLNamespace bool       // read an SCL root without namespace as the IEC namespace
    MaxBytes          int64       // largest document; 0: DefaultMaxBytes (1 GiB)
    MaxDepth          int         // deepest element nesting; 0: DefaultMaxDepth (1024)
    MaxDiagnosticName int         // longest name quoted in a diagnostic; 0: DefaultMaxDiagnosticName (256 bytes)
}

var ErrLimitExceeded = errors.New("scl: limit exceeded")
```

A document beyond `MaxBytes` or `MaxDepth` is refused with an error that
wraps `scl.ErrLimitExceeded`; `ParseFileOpts` checks the size of the
file before it reads it. Once `MaxDiagnostics` diagnostics are held,
parsing and semantic validation add no further one. The limits are
listed in [scl/README.md](scl/README.md#limits) and
[SECURITY.md](SECURITY.md#limits).

The SCL schema requires the IEC namespace (`http://www.iec.ch/61850/2003/SCL`)
on the root element, so a bare `<SCL>` is refused by default. With
`AssumeSCLNamespace` it is parsed as if it declared the namespace, with a
`namespace-assumed` warning; without version attributes it is read as schema
1.7. A root in another namespace is still refused.

### Result

```go
type Result struct {
    Version     VersionInfo
    Kind        DocumentKind
    Document    *SCL
    Diagnostics []Diagnostic
}

func (r *Result) HasErrors() bool
```

### Version detection

```go
type SchemaVersion string

const (
    VersionUnknown SchemaVersion = ""
    Version17      SchemaVersion = "1.7"
    Version2007B   SchemaVersion = "2007B"
    Version2007B4  SchemaVersion = "2007B4"
    Version2007C5  SchemaVersion = "2007C5"
)

type Confidence string

const (
    ConfidenceHigh Confidence = "high"
    ConfidenceLow  Confidence = "low"
)

type VersionInfo struct {
    Schema           SchemaVersion
    Namespace        string
    Version          string   // raw "version" attribute
    Revision         string   // raw "revision" attribute
    Release          string   // raw "release" attribute
    ReleaseNum       int      // parsed numeric release; -1 = absent, 0 = malformed
    Confidence       Confidence
    Reasons          []string
    VendorNamespaces []string
}

func DetectVersion(data []byte) (VersionInfo, error)
func DetectFile(path string) (VersionInfo, error)
```

### Document kind

```go
type DocumentKind string

const (
    KindUnknown DocumentKind = "unknown"
    KindSCD     DocumentKind = "scd"
    KindCID     DocumentKind = "cid"
    KindICD     DocumentKind = "icd"
    KindIID     DocumentKind = "iid"
    KindSSD     DocumentKind = "ssd"
)

func KindFromPath(path string) DocumentKind  // infer from file extension
func DetectKind(s *SCL) DocumentKind          // infer from model content
```

### Normalized model

The root model type:

```go
type SCL struct {
    Metadata          *DocumentMetadata
    Header            Header
    Substations       []Substation
    Communication     *Communication
    IEDs              []IED
    DataTypeTemplates DataTypeTemplates
}

type DocumentMetadata struct {
    Version           VersionInfo
    Kind              DocumentKind
    OriginalNamespace string
    VendorNamespaces  []string
}

type Header struct {
    ID       string
    Version  string
    Revision string
}
```

#### IED hierarchy

```go
type IED struct {
    Name, Desc, Manufacturer, Type string
    Services                       *Services
    AccessPoints                   []AccessPoint
    Private                        []Private
}

type AccessPoint struct {
    Name    string
    Server  *Server
    Private []Private
}

type Server struct {
    LDevices []LDevice
}

type LDevice struct {
    Inst, Desc string
    LN0        *LN
    LNs        []LN
    Private    []Private
}

type LN struct {
    Prefix, LNClass, Inst, LNType, Desc string
    DOIs                                 []DOI
    DataSets                             []DataSet
    Reports                              []ReportControl
    GSEControls                          []GSEControl
    SMVControls                          []SMVControl
    Logs                                 []Log
    SettingControl                       *SettingControl
    Private                              []Private
}
```

#### Data structures within LN

```go
type DOI struct {
    Name, Desc string
    DAIs       []DAI
    SDIs       []SDI
}

type SDI struct {
    Name string
    DAIs []DAI
    SDIs []SDI
}

type DAI struct {
    Name, SAddr, Val string
    Vals             []Value // every Val element, with its setting group
}

// Value is one SCL Val element; SGroup numbers the setting group of a
// setting (FC SG or SE), 0 otherwise. Val is the first of Vals.
type Value struct {
    Value  string
    SGroup uint32
}

type DataSet struct {
    Name, Desc string
    FCDAs      []FCDA
}

type FCDA struct {
    LDInst, Prefix, LNClass, LNInst, DOName, DAName, FC string
}

type ReportControl struct {
    Name, Desc, RptID, DatSet string
    ConfRev                   uint32
    Buffered                  bool
    BufTime, IntgPd           uint32
    TrgOps                    TrgOps
    OptFields                 OptFields
}

type GSEControl struct {
    Name, Desc, AppID, Type, DatSet string
    ConfRev                         uint32
    FixedOffs                       bool
}

type SMVControl struct {
    Name, Desc, SmvID, DatSet string
    ConfRev, SmpRate, NofASDU uint32
    Multicast                 bool
    SmpMod                    string // "SmpPerPeriod" (also when empty), "SmpPerSec", "SecPerSmp"
    SecurityEnable            string // "None", "Signature", "SignatureAndEncryption"; empty in Edition 1
    SmvOpts                   SmvOpts
}

// Optional ASDU fields; flags an SCL edition does not define stay false.
type SmvOpts struct {
    RefreshTime, SampleSynchronized, SampleRate, Security bool
    DataSet, Timestamp                                    bool // Edition 2 and later
    SynchSourceID                                         bool // 2007B4 and later
    SampleMode                                            bool // 2007C5
    DataRef                                               bool // Edition 1 only
}

type Log struct {
    Name, Desc string
}

type SettingControl struct {
    NumOfSGs uint8
    ActSG    uint8
    ResvTms  uint16
}

type Private struct {
    Type, Source, InnerXML string
}
```

#### Data type templates

```go
type DataTypeTemplates struct {
    LNodeTypes []LNodeType
    DOTypes    []DOType
    DATypes    []DAType
    EnumTypes  []EnumType
}

type LNodeType struct {
    ID, LNClass, Desc string
    DOs               []DO
}

type DO struct {
    Name, Type, Desc string
}

type DOType struct {
    ID, CDC, Desc string
    DAs           []DA
    SDOs          []SDO
}

type SDO struct {
    Name, Type, Desc string
}

type DA struct {
    Name, FC, BType, Type, Desc string
    Count                       int
    Val                         string
    Vals                        []Value
}

type DAType struct {
    ID, Desc string
    BDAs     []BDA
}

type BDA struct {
    Name, BType, Type, Desc string
    Count                   int
    Val                     string
    Vals                    []Value
}

type EnumType struct {
    ID, Desc string
    Vals     []EnumVal
}

type EnumVal struct {
    Ord   int
    Value string
}
```

#### Substation topology

```go
type Substation struct {
    Name, Desc    string
    LNodes        []LNode
    VoltageLevels []VoltageLevel
}

type VoltageLevel struct {
    Name, Desc, Voltage string
    LNodes              []LNode
    Bays                []Bay
}

type Bay struct {
    Name, Desc           string
    LNodes               []LNode
    ConductingEquipments []ConductingEquipment
}

type ConductingEquipment struct {
    Name, Type, Desc string
}

type LNode struct {
    IEDName, LDInst, Prefix, LNClass, LNInst, LNType, Desc string
}
```

#### Communication

```go
type Communication struct {
    SubNetworks []SubNetwork
}

type SubNetwork struct {
    Name, Desc, Type string
    ConnectedAPs     []ConnectedAP
}

type ConnectedAP struct {
    IEDName, APName string
    Address         []P
    GSEs            []GSEAddress
    SMVs            []SMVAddress
}

type P struct {
    Type, Value string
}

type GSEAddress struct {
    LDInst, CBName    string
    Address           []P
    MinTime, MaxTime  string
}

type SMVAddress struct {
    LDInst, CBName string
    Address        []P
}
```

### Summary

```go
type Summary struct {
    Substations    int  `json:"substations"`
    VoltageLevels  int  `json:"voltageLevels"`
    Bays           int  `json:"bays"`
    IEDs           int  `json:"ieds"`
    AccessPoints   int  `json:"accessPoints"`
    LogicalDevices int  `json:"logicalDevices"`
    LogicalNodes   int  `json:"logicalNodes"`
    LN0Count       int  `json:"ln0Count"`
    DataSets       int  `json:"dataSets"`
    ReportControls int  `json:"reportControls"`
    LogControls    int  `json:"logControls"`
    GSEControls    int  `json:"gseControls"`
    SMVControls    int  `json:"smvControls"`
    ConnectedAPs   int  `json:"connectedAPs"`
    LNodeTypes     int  `json:"lnodeTypes"`
    DOTypes        int  `json:"doTypes"`
    DATypes        int  `json:"daTypes"`
    EnumTypes      int  `json:"enumTypes"`
    HasServices    bool `json:"hasServices"`
    PrivateCount   int  `json:"privateCount"`
}

func Summarize(s *SCL) Summary
```

### Flatten and export

```go
type FlatRow struct {
    IED, AccessPoint, LD, LN, Path, FC, BType, CDC, Desc, Status string
}

func Flatten(s *SCL) []FlatRow
func FlattenWithOptions(s *SCL, opts FlattenOptions) ([]FlatRow, []Diagnostic)
func WriteCSV(w io.Writer, rows []FlatRow) error

type FlattenOptions struct {
    MaxExpandedNodes int // rows of the type expansion (one more per 256 bytes of a row's path); 0: DefaultMaxExpandedNodes (33,554,432)
    MaxTypeDepth     int // type references one path follows; 0: DefaultMaxTypeDepth (64)
}
func PrintTree(w io.Writer, s *SCL) error

type DataSetRow struct {
    IED, AccessPoint, LD, LN, DataSet, Desc string
    MemberCount                             int
}

func ExportDataSets(s *SCL) []DataSetRow

type ReportRow struct {
    IED, AccessPoint, LD, LN, Name, RptID, DatSet string
    Buffered                                       bool
    ConfRev                                        uint32
}

func ExportReports(s *SCL) []ReportRow

type GSEControlRow struct {
    IED, AccessPoint, LD, Name, AppID, Type, DatSet, Desc string
    ConfRev                                                uint32
}

func ExportGSEControls(s *SCL) []GSEControlRow

type SMVControlRow struct {
    IED, AccessPoint, LD, Name, SmvID, DatSet, SmpMod, Desc string
    SmpRate, NofASDU, ConfRev                               uint32
    Multicast                                               bool
}

func ExportSMVControls(s *SCL) []SMVControlRow

type ConnectedAPRow struct {
    SubNetwork, IEDName, APName, Desc string
    GSECount, SMVCount                int
}

func ExportConnectedAPs(s *SCL) []ConnectedAPRow
```

The type expansion of `Flatten` stops after `DefaultMaxExpandedNodes`
rows, or at a type reference `DefaultMaxTypeDepth` levels deep (a DO's
DOType, each SDO's DOType, each Struct DA's or BDA's DAType), the last
row with the status `expansion-limit`; `FlattenWithOptions` sets other
limits and also returns an error diagnostic
`expansion-limit` naming the logical node where it stopped.

### Lookup helpers

Methods on the model types for direct element lookup:

```go
func (s *SCL) FindIED(name string) *IED
func (s *SCL) FindLDevice(inst string) *LDevice
func (ied *IED) FindLDevice(inst string) *LDevice
func (ld *LDevice) FindLN(prefix, lnClass, inst string) *LN
func (s *SCL) FindLNodeType(id string) *LNodeType
func (s *SCL) FindDOType(id string) *DOType
func (s *SCL) FindDAType(id string) *DAType
func (s *SCL) FindEnumType(id string) *EnumType
```

### Generate

```go
func Generate(w io.Writer, s *SCL) error
```

Writes the SCL model as XML. Does not serialize GSE/SMV control blocks.

### Validate (deprecated)

```go
func Validate(s *SCL) []Diagnostic
```

Deprecated: use `scl/validate.All()` for pass-based validation with a shared
index.

---

## SCL Index Package

Package `scl/index` provides O(1) lookup of SCL elements via a pre-built
index.

### Building the index

```go
func Build(s *scl.SCL) (*Index, []scl.Diagnostic)
```

Returns the index and any duplicate-detection diagnostics.

### Index

```go
type Index struct {
    IEDs         map[string]*scl.IED
    AccessPoints map[AccessPointKey]*scl.AccessPoint
    LDevices     map[LDeviceKey]*scl.LDevice
    LNs          map[LNKey]*scl.LN
    LNodeTypes   map[string]*scl.LNodeType
    DOTypes      map[string]*scl.DOType
    DATypes      map[string]*scl.DAType
    EnumTypes    map[string]*scl.EnumType
    DataSets     map[DataSetKey]*scl.DataSet
    Reports      map[ControlKey]*scl.ReportControl
    GSEControls  map[ControlKey]*scl.GSEControl
    SMVControls  map[ControlKey]*scl.SMVControl
    ConnectedAPs map[AccessPointKey]*scl.ConnectedAP
}
```

### Key types

```go
type AccessPointKey struct { IED, AP string }
type LDeviceKey     struct { IED, LDInst string }
type LNKey          struct { IED, LDInst, Prefix, LNClass, Inst string }
type DataSetKey     struct { IED, LDInst, Prefix, LNClass, LNInst, Name string }
type ControlKey     struct { IED, LDInst, Prefix, LNClass, LNInst, Name string }
```

### Resolver methods

```go
func (idx *Index) FindIED(name string) *scl.IED
func (idx *Index) FindAccessPoint(ied, ap string) *scl.AccessPoint
func (idx *Index) FindLDevice(ied, ldInst string) *scl.LDevice
func (idx *Index) FindLN(ied, ldInst, prefix, lnClass, inst string) *scl.LN
func (idx *Index) FindLNodeType(id string) *scl.LNodeType
func (idx *Index) FindDOType(id string) *scl.DOType
func (idx *Index) FindDAType(id string) *scl.DAType
func (idx *Index) FindEnumType(id string) *scl.EnumType
func (idx *Index) FindDataSet(ied, ldInst, prefix, lnClass, lnInst, name string) *scl.DataSet
func (idx *Index) FindReport(ied, ldInst, prefix, lnClass, lnInst, name string) *scl.ReportControl
func (idx *Index) FindGSEControl(ied, ldInst, prefix, lnClass, lnInst, name string) *scl.GSEControl
func (idx *Index) FindSMVControl(ied, ldInst, prefix, lnClass, lnInst, name string) *scl.SMVControl
func (idx *Index) FindConnectedAP(ied, ap string) *scl.ConnectedAP
func (idx *Index) ResolveLNType(ln *scl.LN) *scl.LNodeType
```

---

## SCL Validate Package

Package `scl/validate` provides pass-based semantic validation.

### Running validation

```go
func All(s *scl.SCL, idx *index.Index, indexDiags []scl.Diagnostic) []scl.Diagnostic
func WithOptions(s *scl.SCL, idx *index.Index, indexDiags []scl.Diagnostic, opts Options) []scl.Diagnostic
```

### Options

```go
type Options struct {
    SkipTemplates     bool
    SkipIEDs          bool
    SkipCommunication bool
    SkipDatasets      bool
    SkipControls      bool
    SkipTopology      bool
    SkipRequired      bool             // required attributes (scl.ValidateRequired)
    Kind              scl.DocumentKind // when set: content the kind needs (scl.ValidateKind)
}
```

The required-attribute and document-kind rules are also exported from `scl`
and applied by `ParseOptions.ValidateSemantic` (with the parse's kind):

```go
func ValidateRequired(s *SCL) []Diagnostic                    // code missing-attribute
func ValidateKind(s *SCL, kind DocumentKind) []Diagnostic     // code kind-content
```

### Individual passes

Each pass can be called independently:

```go
func Templates(s *scl.SCL, idx *index.Index) []scl.Diagnostic
func IEDs(s *scl.SCL, idx *index.Index) []scl.Diagnostic
func Communication(s *scl.SCL, idx *index.Index) []scl.Diagnostic
func Datasets(s *scl.SCL, idx *index.Index) []scl.Diagnostic
func Controls(s *scl.SCL, idx *index.Index) []scl.Diagnostic
func Topology(s *scl.SCL, idx *index.Index) []scl.Diagnostic
```

### Usage

```go
doc, err := scl.ParseFile("station.scd")
if err != nil {
    log.Fatal(err)
}

idx, idxDiags := index.Build(doc)
diags := validate.All(doc, idx, idxDiags)

for _, d := range diags {
    fmt.Printf("[%s] %s: %s: %s\n", d.Severity, d.Code, d.Path, d.Message)
}
```

---

## Errors

### Sentinel errors

Sentinel errors are package-level variables tested with `errors.Is()`:

| Sentinel | Meaning |
|----------|---------|
| `ErrInvalidReference` | Syntactically invalid IEC 61850 object reference |
| `ErrInvalidFunctionalConstraint` | Unrecognized functional constraint value |
| `ErrNotFound` | Requested IEC 61850 object does not exist on the server |
| `ErrTypeMismatch` | Value type does not match the expected IEC 61850 type |
| `ErrUnsupportedService` | Service not supported by the server or library |
| `ErrSubscriptionClosed` | Report subscription has been closed |
| `ErrSCLParse` | Failure to parse an SCL file |
| `ErrModelMismatch` | Mismatch between expected and actual data model |
| `ErrUnsupportedCDC` | Unsupported Common Data Class |
| `ErrReportDecode` | Failure to decode a report payload |
| `ErrDatasetDecode` | Failure to decode dataset contents |
| `ErrClosed` | Client connection has been closed |
| `ErrDataAccess` | Per-variable data access failure from server |
| `ErrInvalidArgument` | Invalid caller-supplied argument |
| `ErrProtocol` | Protocol-level mismatch between client and server |
| `ErrControlFailed` | Control operation (operate, select, cancel) rejected or failed |
| `ErrSelectFailed` | Select or select-with-value request denied |
| `ErrOperateFailed` | Operate request denied or could not be executed |
| `ErrCancelFailed` | Cancel request denied or could not be executed |
| `ErrNotControllable` | Target data object's ctlModel is status-only |
| `ErrGOOSE` | Server GOOSE engine failure (see [GOOSE.md](GOOSE.md)) |
| `ErrSV` | Server SV engine failure (see [SV.md](SV.md)) |
| `ErrLimitExceeded` | An input or a peer's answer went beyond a limit of the package (`FileLimits`, `ServerModelOptions.MaxExpandedNodes`); see [SECURITY.md](SECURITY.md#limits) |

### Typed errors

Typed error structs provide additional context via `errors.As()`:

| Type | Fields | Usage |
|------|--------|-------|
| `ReferenceError` | `Input`, `Reason`, `Wrapped` | Malformed object reference |
| `DecodeError` | `Ref`, `Type`, `Message`, `Wrapped` | MMS value decode failure |
| `ModelError` | `Ref`, `Message`, `Wrapped` | Model inconsistency |
| `ReportError` | `RCBRef`, `Message`, `Wrapped` | Report/RCB failure |
| `SCLParseError` | `File`, `Line`, `Message`, `Wrapped` | SCL parse failure |
| `DataAccessError` | `Ref`, `ErrorCode`, `Operation` | Per-variable access failure |
| `ControlError` | `Ref`, `Operation`, `AddCause`, `Wrapped` | Control operation rejection |

### Error wrapping

All errors wrap lower-level `go-mms` errors using `fmt.Errorf` with `%w`,
preserving the full error chain. `errors.Is()` and `errors.As()` work
transitively.

### SCL diagnostics

The `scl` package uses structured `Diagnostic` values for non-fatal parse
and validation issues, returned via `Result.Diagnostics`:

```go
type Diagnostic struct {
    Severity DiagSeverity // "error", "warning", or "info"
    Code     string       // machine-readable category
    Path     string       // SCL path (e.g. "IED[IED1]/LD[LD0]/LN[LLN0]")
    Message  string       // human-readable description
}
```

| Code | Severity | Meaning |
|------|----------|---------|
| `duplicate-id` | error | Duplicate type template ID |
| `duplicate-ied` | error | Duplicate IED name |
| `duplicate-access-point` | error | Duplicate AccessPoint within IED |
| `duplicate-ld` | error | Duplicate LDevice inst within IED |
| `duplicate-ln` | error | Duplicate LN within LDevice |
| `duplicate-dataset` | warning | Duplicate DataSet name within LN |
| `duplicate-report` | warning | Duplicate ReportControl name within LN |
| `duplicate-connected-ap` | warning | Duplicate ConnectedAP in SubNetwork |
| `missing-dotype` | error | LNodeType or SDO references nonexistent DOType |
| `missing-datype` | error | DA or BDA references nonexistent DAType |
| `missing-enumtype` | error | DA or BDA references nonexistent EnumType |
| `missing-lnodetype` | error | LN references nonexistent LNodeType |
| `missing-dataset` | error | Control block references nonexistent DataSet |
| `missing-connected-ap` | error | ConnectedAP references nonexistent IED or AP |
| `missing-ld` | warning | GSE/SMV references nonexistent LDevice |
| `unresolved-gse-control` | warning | GSE cbName does not match any GSEControl |
| `unresolved-smv-control` | warning | SMV cbName does not match any SMVControl |
| `unresolved-fcda` | warning | FCDA references nonexistent LDevice |
| `unresolved-topology-lnode` | error/warning | Topology LNode references nonexistent IED/LD/LN |
| `invalid-count` | warning | Numeric attribute could not be parsed |
| `invalid-setting-control` | error | SettingControl `numOfSGs` or `actSG` exceeds 255 (INT8U); the field is left 0 |

### Usage patterns

```go
// Test for a specific sentinel
if errors.Is(err, iec61850.ErrNotFound) {
    // object does not exist
}

// Extract typed context
var reportErr *iec61850.ReportError
if errors.As(err, &reportErr) {
    log.Printf("report %s failed: %s", reportErr.RCBRef, reportErr.Message)
}

// Control error with AddCause
var ctlErr *iec61850.ControlError
if errors.As(err, &ctlErr) {
    log.Printf("control %s %s failed: addCause=%d", ctlErr.Ref, ctlErr.Operation, ctlErr.AddCause)
}

// Data access error
var daErr *iec61850.DataAccessError
if errors.As(err, &daErr) {
    log.Printf("access %s failed: code=%d op=%s", daErr.Ref, daErr.ErrorCode, daErr.Operation)
}

// Check for underlying MMS errors
var mmsErr *mms.ServiceError
if errors.As(err, &mmsErr) {
    log.Printf("MMS error class=%d code=%d", mmsErr.Class, mmsErr.Code)
}
```
