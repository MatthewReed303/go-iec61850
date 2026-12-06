// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-mms"
)

// ErrDecisionEnded is the reason of a decision of the [Authorizer] that
// allowed after the event that ended it: the end of the request's
// association (its context), [Server.Close] or [Server.Shutdown]. The
// operation does not start. It is [mms.ErrDecisionEnded], so errors.Is
// matches either. Since v1.25.0.
var ErrDecisionEnded = mms.ErrDecisionEnded

// DefaultAuthorizeTimeout is the bound of a call of the [Authorizer] when
// [ServerOptions].AuthorizeTimeout is zero. Since v1.36.0.
const DefaultAuthorizeTimeout = 5 * time.Second

// MaxAuthorizeTimeout is the largest [ServerOptions].AuthorizeTimeout:
// [NewServer] refuses a larger one. Since v1.36.0.
const MaxAuthorizeTimeout = time.Minute

// ErrDecisionTimedOut is matched by the reason of an operation the server
// refused without the [Authorizer]'s decision: the Authorizer had not
// returned within [ServerOptions].AuthorizeTimeout, or it was not called
// because a call of it for the same association that had not returned
// within its bound still ran. Such an operation is refused like any other
// refusal of the Authorizer. It is [mms.ErrDecisionTimedOut]: the
// refusals of go-mms's own bound match it too. Since v1.36.0.
var ErrDecisionTimedOut = mms.ErrDecisionTimedOut

// ACSIService is the IEC 61850-7-2 service of an [AuthorizationRequest]
// and a [SecurityEvent], as IEC 61850-8-1 maps it to MMS. Since v1.25.0.
type ACSIService int

// The ACSI services the server decides. ACSINone is a confirmed MMS
// request with no ACSI service of its own (Identify, Status, FileRename,
// InitializeJournal, GetDomainAttributes, a GetNameList of another
// object class): [AuthorizationRequest].MMSService names it.
const (
	ACSINone ACSIService = iota
	// Directories (GetNameList; IEC 61850-8-1 Table 3).
	ACSIGetServerDirectory
	ACSIGetLogicalDeviceDirectory
	ACSIGetLogicalNodeDirectory
	// ACSIGetDataDefinition is GetVariableAccessAttributes, which also
	// serves GetDataDirectory.
	ACSIGetDataDefinition
	// Data (a Read or Write of a variable).
	ACSIGetDataValues
	ACSISetDataValues
	// Data sets (named variable lists).
	ACSIGetDataSetValues
	ACSISetDataSetValues
	ACSICreateDataSet
	ACSIDeleteDataSet
	ACSIGetDataSetDirectory
	// Setting groups (the SGCB and FC SG/SE; IEC 61850-7-2 clause 16).
	ACSISelectActiveSG
	ACSISelectEditSG
	ACSISetEditSGValue
	ACSIConfirmEditSGValues
	ACSIGetEditSGValue
	ACSIGetSGCBValues
	// Report and log control blocks (FC RP, BR, LG).
	ACSIGetBRCBValues
	ACSISetBRCBValues
	ACSIGetURCBValues
	ACSISetURCBValues
	ACSIGetLCBValues
	ACSISetLCBValues
	// ACSIQueryLog is ReadJournal: QueryLogByTime or QueryLogAfter.
	ACSIQueryLog
	// GOOSE and sampled value control blocks (FC GO, MS and US).
	ACSIGetGoCBValues
	ACSISetGoCBValues
	ACSIGetMSVCBValues
	ACSISetMSVCBValues
	// Control (IEC 61850-7-2 clause 20).
	ACSISelect
	ACSISelectWithValue
	ACSICancel
	ACSIOperate
	ACSITimeActivatedOperate
	// Files (IEC 61850-8-1 clause 23): GetFile is FileOpen, FileRead and
	// FileClose; SetFile is ObtainFile; GetFileAttributeValues is
	// FileDirectory.
	ACSIGetFile
	ACSISetFile
	ACSIDeleteFile
	ACSIGetFileAttributeValues
)

var acsiServiceNames = [...]string{
	ACSINone:                      "None",
	ACSIGetServerDirectory:        "GetServerDirectory",
	ACSIGetLogicalDeviceDirectory: "GetLogicalDeviceDirectory",
	ACSIGetLogicalNodeDirectory:   "GetLogicalNodeDirectory",
	ACSIGetDataDefinition:         "GetDataDefinition",
	ACSIGetDataValues:             "GetDataValues",
	ACSISetDataValues:             "SetDataValues",
	ACSIGetDataSetValues:          "GetDataSetValues",
	ACSISetDataSetValues:          "SetDataSetValues",
	ACSICreateDataSet:             "CreateDataSet",
	ACSIDeleteDataSet:             "DeleteDataSet",
	ACSIGetDataSetDirectory:       "GetDataSetDirectory",
	ACSISelectActiveSG:            "SelectActiveSG",
	ACSISelectEditSG:              "SelectEditSG",
	ACSISetEditSGValue:            "SetEditSGValue",
	ACSIConfirmEditSGValues:       "ConfirmEditSGValues",
	ACSIGetEditSGValue:            "GetEditSGValue",
	ACSIGetSGCBValues:             "GetSGCBValues",
	ACSIGetBRCBValues:             "GetBRCBValues",
	ACSISetBRCBValues:             "SetBRCBValues",
	ACSIGetURCBValues:             "GetURCBValues",
	ACSISetURCBValues:             "SetURCBValues",
	ACSIGetLCBValues:              "GetLCBValues",
	ACSISetLCBValues:              "SetLCBValues",
	ACSIQueryLog:                  "QueryLog",
	ACSIGetGoCBValues:             "GetGoCBValues",
	ACSISetGoCBValues:             "SetGoCBValues",
	ACSIGetMSVCBValues:            "GetMSVCBValues",
	ACSISetMSVCBValues:            "SetMSVCBValues",
	ACSISelect:                    "Select",
	ACSISelectWithValue:           "SelectWithValue",
	ACSICancel:                    "Cancel",
	ACSIOperate:                   "Operate",
	ACSITimeActivatedOperate:      "TimeActivatedOperate",
	ACSIGetFile:                   "GetFile",
	ACSISetFile:                   "SetFile",
	ACSIDeleteFile:                "DeleteFile",
	ACSIGetFileAttributeValues:    "GetFileAttributeValues",
}

// String returns the service's IEC 61850-7-2 name, for example
// "Operate".
func (s ACSIService) String() string {
	if s < 0 || int(s) >= len(acsiServiceNames) {
		return fmt.Sprintf("ACSIService(%d)", int(s))
	}
	return acsiServiceNames[s]
}

// Authorizer decides whether the server carries out an ACSI operation of
// an association. A nil error allows; any other error refuses, and
// nothing of the operation is carried out. Set it with
// [ServerOptions.Authorize]; nil asks nothing and the server behaves as
// before v1.25.0. Since v1.25.0.
//
// It is asked once per operation, after the checks IEC 61850-7-2 and the
// server make and before the effect:
//   - for a Read or Write of a variable, once per variable, after go-mms
//     found it served and writable (a write of a read-only FC is refused
//     with object-access-denied before), and before its value is checked
//     against its type, the edit group is checked and anything is read or
//     stored, a control block changed or a handler called; a variable of
//     a data set is asked as GetDataValues or SetDataValues of that
//     variable, after the data set itself was asked as GetDataSetValues
//     or SetDataSetValues;
//   - for a control service (Select, SelectWithValue, Operate,
//     TimeActivatedOperate, Cancel), after the control model's checks
//     (ctlModel, selection, ownership by the association, the parameters
//     of the selection, MaxOperDelay) and before the operative tests
//     (interlocking, synchrocheck), the [ControlHandler] callbacks and the
//     default operate;
//   - for every other confirmed MMS request (directories, data set
//     definition, deletion and directory, journals, files, Identify,
//     Status), as go-mms's [mms.Authorizer], after a
//     [mms.ServerOptions].Authorize set in [ServerOptions].MMS allowed it.
//
// It is a supplemental decision point: it runs beside IEC 61850's own
// rules and can only refuse what they allow. orIdent and orCat in
// [ControlRequest].Origin are claimed by the peer; [mms.ServerConn]'s
// AuthToken and AuthContext say what the association's [mms.Authenticator]
// established (see SECURITY.md, identity).
//
// What it grants: one operation. A Read, a Write, a control service, a
// data set definition. Three operations grant more, and are not asked
// again: an enabled report control block (SetBRCBValues or SetURCBValues
// of RptEna) delivers reports until it is disabled, its association ends
// (a URCB) or the server closes; a TimeActivatedOperate allowed at the
// request operates at operTm, until a Cancel or
// [Server.CancelTimeActivatedOperate]; a data set a peer created stays
// until it is deleted or, for an association-specific one, its
// association ends, and every access to it is asked again. An
// application ends a grant with [ReportEngine.HandleRCBWrite] (RptEna
// false, without a connection), [Server.CancelTimeActivatedOperate] or
// by aborting the association ([mms.ServerConn.Abort]).
//
// The refusal (IEC 61850-8-1):
//   - a variable of a Read or Write: the DataAccessError
//     object-access-denied for that variable, or the code of an
//     [*mms.DataAccessError] the error wraps; the other variables of the
//     request are served;
//   - a control service: a LastApplError (IEC 61850-8-1 20.11) with
//     AddCause no-access-authority, or the AddCause of a [*ControlError]
//     the error is, then the Write's DataAccessError (object-access-denied
//     unless the error wraps another code); a refused Select (a Read of
//     SBO) reads back an empty string (20.5.5);
//   - another MMS request: as [mms.Authorizer] refuses: a ServiceError of
//     class access, code object-access-denied, or the [*mms.ServiceError]
//     the error wraps; a data set Read or Write with the DataAccessError
//     the error wraps, for every variable.
//
// The association goes on after a refusal. The error text stays local:
// it is logged and reported in [SecurityEvent].
//
// A decision that panics refuses (counted in
// [ServerStats.CallbacksRecovered]). One that calls runtime.Goexit ends
// the association, as go-mms ends it for any callback of its Serve
// goroutine ([mms.ErrCallbackExited]), and nothing of the operation is
// carried out; a control's state is released. A nil returned after ctx
// ended, after [Server.Close] or after [Server.Shutdown] started refuses
// with [ErrDecisionEnded].
//
// Every decision (a variable's Read or Write, a control service, every
// other MMS request) runs on a goroutine of its own, and the request
// waits for it at most [ServerOptions].AuthorizeTimeout (5 s by default;
// no value waits without a bound). ctx is the request's context
// ([mms.ServerConnFromContext], [mms.InvokeIDFromContext]); its deadline
// is the AuthorizeTimeout, and it ends when the association ends. A
// decision that has not returned at the bound, or when ctx ends first,
// grants nothing: the operation is refused (the reason matches
// [ErrDecisionTimedOut] at the bound, [ErrDecisionEnded] when ctx ended)
// and answered at once, the call is abandoned, counted in
// [ServerStats].AuthorizerAbandoned and, until it returns,
// AuthorizerAbandonedRunning, and logged at Warn; the association's
// further operations are refused without calling the Authorizer while it
// runs (AuthorizerNotCalled), and what it returns is discarded
// (AuthorizerLate). Before v1.36.0 the
// request waited for it until it returned or [Server.Shutdown] stopped
// waiting.
//
// The requests other than a Read or Write of variables and a control
// service are decided in go-mms's Authorizer (since go-iec61850 v1.35.0),
// which runs the decision, after [mms.ServerOptions].Authorize set in MMS,
// on a goroutine of its own as well and waits at most MMS.AuthorizeTimeout
// (5 s by default); the earlier of the two bounds refuses. go-mms counts
// what it stops waiting for in [mms.Server.AuthorizerStats], and
// [ErrDecisionTimedOut] is [mms.ErrDecisionTimedOut], so its refusals
// match it too.
//
// While a decision runs, that association's next request waits and the
// other associations go on. A control service is decided on receipt,
// before the control leaves its state (IEC 61850-7-2:2010 20.2.1, 20.2.2
// a), 20.3.3 a), 20.4 a)): while the decision runs, the control stays as
// it was and the other associations' commands for it are carried out or
// refused as if the request had not arrived (since v1.32.0; before, the
// control was Selecting, Testing or WaitActivation meanwhile, and the
// other associations' commands were refused). An Operate the Authorizer
// refuses to the client that holds an SBO selection ends that selection.
// It must not call Shutdown except in a new goroutine: Shutdown waits for
// the request.
//
// It must be safe for concurrent use.
type Authorizer func(ctx context.Context, req AuthorizationRequest) error

// AuthorizationRequest describes an operation for an [Authorizer]. It is
// a description: changing it changes nothing the server does. Since
// v1.25.0.
type AuthorizationRequest struct {
	// Conn is the association: [mms.ServerConn.ID] identifies it,
	// AuthToken is what the [mms.Authenticator] returned and AuthContext
	// what it saw, with each field's kind of identity. Nil only for a
	// request without an association.
	Conn *mms.ServerConn
	// InvokeID is the invokeID of the MMS request, chosen by the peer.
	InvokeID mms.InvokeID

	// Service is the ACSI service; ACSINone for an MMS service without
	// one. MMSService is the MMS service the request arrived as.
	Service    ACSIService
	MMSService mms.Service

	// Reference is the object the operation concerns, in ACSI form: a
	// data object or attribute ("LD/LN.DO.DA", without the FC), a
	// logical node ("LD/LN"), a control block ("LD/LN.brcb01"), a data
	// set ("LD/LN.DS1"; "@DS1" for one of the association, "DS1" of the
	// VMD), a logical device for a directory ("LD"), a journal, or a
	// file name. "" for GetServerDirectory and a service without object.
	Reference string
	// FC is the functional constraint of a variable access or of a
	// control service (CO); "" otherwise and for a whole logical node.
	FC FunctionalConstraint
	// Attribute is the control block attribute a SetBRCBValues,
	// SetURCBValues, SetLCBValues, SetGoCBValues, SetMSVCBValues or
	// setting group service writes ("RptEna", "Resv", "ActSG"), or the
	// one a Get…CBValues reads ("" for the whole block).
	Attribute string

	// Control is a copy of the decoded command of a control service; nil
	// otherwise. For a Select (normal security) only Ref and Operation
	// are set. Its Origin is claimed by the peer.
	Control *ControlRequest

	// MMS is a copy of what go-mms's [mms.Authorizer] was given, for a
	// request decided as another MMS request (directories, data sets,
	// journals, files); nil for a variable access and a control service.
	MMS *mms.AuthorizationRequest
}

// SecurityEventKind is the kind of a [SecurityEvent]. Since v1.25.0.
type SecurityEventKind int

// The kinds of security events.
const (
	// SecurityDecision: the [Authorizer] decided an operation. Err nil
	// allows; otherwise it refuses ([ErrDecisionEnded] for a decision
	// returned too late). Reported after the decision and before the
	// operation is carried out or answered.
	SecurityDecision SecurityEventKind = iota + 1
	// SecurityControl: the server decided the answer of a control
	// service (Select, SelectWithValue, Operate, TimeActivatedOperate,
	// Cancel). Err nil accepts it; otherwise it was refused, by the
	// control model, a test, a [ControlHandler] callback or the
	// Authorizer, and AddCause is the AddCause of the LastApplError.
	// Reported before the LastApplError and the response are written: it
	// is not the answer the peer received, which go-mms's
	// [mms.Metrics] reports when it is written, and an accepted Operate
	// is not a device that operated.
	SecurityControl
	// SecurityCommandTermination: the server wrote, or failed to write,
	// a CommandTermination to the association that operated (IEC
	// 61850-8-1 20.9). Err is the reason of a negative termination (nil
	// for a positive one) and AddCause its AddCause; WriteErr is the
	// error of the write to the association, nil when it was handed to
	// the transport.
	SecurityCommandTermination
)

// String returns the kind's name, for example "decision".
func (k SecurityEventKind) String() string {
	switch k {
	case SecurityDecision:
		return "decision"
	case SecurityControl:
		return "control"
	case SecurityCommandTermination:
		return "command-termination"
	default:
		return fmt.Sprintf("SecurityEventKind(%d)", int(k))
	}
}

// SecurityEvent is a security-relevant fact the server detected at the
// IEC 61850 layer. It names the stage its kind documents and no later
// one. Set the observer with [ServerOptions.SecurityEvents]; the MMS
// layer's facts (associations, authentication, the MMS Authorizer,
// Rejects) are go-mms's [mms.SecurityEvent], set with
// [ServerOptions].MMS.SecurityEvents, with the same AssociationID. Since
// v1.25.0.
type SecurityEvent struct {
	Kind SecurityEventKind
	// AssociationID is [mms.ServerConn.ID] of the association: a key to
	// join events of both layers, not a metric label. 0 without an
	// association.
	AssociationID uint64
	// InvokeID is the invokeID of the MMS request; HasInvokeID says
	// whether there is one. A CommandTermination carries the Operate's.
	InvokeID    mms.InvokeID
	HasInvokeID bool

	// Service, Reference, FC and Attribute are those of the
	// [AuthorizationRequest] (Reference is the control's for the control
	// kinds).
	Service   ACSIService
	Reference string
	FC        FunctionalConstraint
	Attribute string

	// AddCause is the AddCause of a refused control service or of a
	// negative CommandTermination.
	AddCause AddCause
	// Err is the reason of a refusal or a negative termination; nil for
	// an allowed operation, an accepted control service and a positive
	// termination.
	Err error
	// WriteErr is, for SecurityCommandTermination, the error of the
	// write to the association.
	WriteErr error

	// LostBefore is the number of SecurityEvents of the same association
	// dropped since the one delivered before this, because the
	// association's observer queue was full (see
	// [ServerOptions].SecurityEvents). Since v1.32.0.
	LostBefore uint64
}

// serverSecurity holds the decision point and the observer of a Server.
// It exists before the Server, since the model's variables are
// registered with it.
type serverSecurity struct {
	authorize Authorizer
	events    func(SecurityEvent)
	// fallback is the server's lane for the events of a context without
	// an association lane (set by NewServer when events is set).
	fallback *observerLane
	cb       *callbackGuard
	logger   *slog.Logger
	// ended reports whether the server is closed or shutting down; set by
	// NewServer once the Server exists.
	ended func() bool

	// timeout is ServerOptions.AuthorizeTimeout resolved.
	timeout time.Duration
	// pending are the abandoned calls still running, by association:
	// that association's operations are refused without a call while one
	// runs.
	pendingMu sync.Mutex
	pending   map[*mms.ServerConn]*decisionCall
	// The counts of ServerStats.Authorizer*.
	abandoned        atomic.Uint64
	abandonedRunning atomic.Int64
	late             atomic.Uint64
	notCalled        atomic.Uint64
}

// authorizeTimeout resolves ServerOptions.AuthorizeTimeout: zero is the
// default; NewServer refuses a negative one or one above the maximum.
func authorizeTimeout(d time.Duration) (time.Duration, error) {
	switch {
	case d == 0:
		return DefaultAuthorizeTimeout, nil
	case d < 0 || d > MaxAuthorizeTimeout:
		return 0, optionsError{what: "ServerOptions.AuthorizeTimeout", err: fmt.Errorf("%v out of range (0 for %v, at most %v)", d, DefaultAuthorizeTimeout, MaxAuthorizeTimeout)}
	}
	return d, nil
}

// decisionTimeoutError is the reason of an operation refused without the
// Authorizer's decision.
type decisionTimeoutError struct {
	bound     time.Duration
	notCalled bool
}

func (e *decisionTimeoutError) Error() string {
	if e.notCalled {
		return fmt.Sprintf("iec61850: the authorizer was not called: a call of it for this association that did not return within %v still runs", e.bound)
	}
	return fmt.Sprintf("iec61850: the authorizer did not return within %v", e.bound)
}

func (e *decisionTimeoutError) Is(target error) bool { return target == ErrDecisionTimedOut }

// errAuthorizeBound is the cause of the context of a decision that
// AuthorizeTimeout ended. It matches context.DeadlineExceeded.
var errAuthorizeBound = fmt.Errorf("authorizer not returned within ServerOptions.AuthorizeTimeout: %w", context.DeadlineExceeded)

// decisionCall is one call of the Authorizer on a goroutine of its own.
type decisionCall struct {
	done   chan struct{} // closed when the call's goroutine ended
	reason error
	exited bool // the Authorizer called runtime.Goexit

	mu        sync.Mutex
	returned  bool
	abandoned bool
}

// decide asks the Authorizer about req, filling Conn and InvokeID from
// ctx, and returns nil when it allows. It reports the decision.
func (sec *serverSecurity) decide(ctx context.Context, req AuthorizationRequest) error {
	if sec == nil || sec.authorize == nil {
		return nil
	}
	if req.Conn == nil {
		req.Conn = mms.ServerConnFromContext(ctx)
	}
	invokeID, hasInvokeID := mms.InvokeIDFromContext(ctx)
	req.InvokeID = invokeID
	reason := sec.call(ctx, req)
	if reason == nil && (ctx.Err() != nil || (sec.ended != nil && sec.ended())) {
		reason = ErrDecisionEnded
	}
	sec.observe(ctx, SecurityEvent{Kind: SecurityDecision, Service: req.Service, Reference: req.Reference,
		FC: req.FC, Attribute: req.Attribute, Err: reason, InvokeID: invokeID, HasInvokeID: hasInvokeID})
	if reason != nil {
		sec.logger.Info("iec61850: refused by the authorizer", "service", req.Service.String(),
			"ref", req.Reference, "error", reason)
	}
	return reason
}

// call asks the Authorizer about req on a goroutine of its own and waits
// for it until ctx ends or the timeout has passed. A call that has not
// returned then is abandoned: counted until it returns, recorded for its
// association so that the
// association's next operations are refused without calling it again,
// and its decision discarded when it comes. The reason is then an error
// matching ErrDecisionTimedOut at the bound, ErrDecisionEnded when ctx
// ended first. A panic refuses; an Authorizer that calls runtime.Goexit
// ends the calling goroutine, as when it ran there.
func (sec *serverSecurity) call(ctx context.Context, req AuthorizationRequest) error {
	if sec.pendingFor(req.Conn) {
		sec.notCalled.Add(1)
		return &decisionTimeoutError{bound: sec.timeout, notCalled: true}
	}
	dctx, cancel := context.WithTimeoutCause(ctx, sec.timeout, errAuthorizeBound)
	defer cancel()
	c := &decisionCall{done: make(chan struct{})}
	go func() {
		returned := false
		defer func() {
			c.mu.Lock()
			c.returned, c.exited = true, !returned
			abandoned := c.abandoned
			c.mu.Unlock()
			if abandoned {
				// Its decision is discarded.
				if !returned {
					sec.cb.exited("Authorizer", "service", req.Service.String(), "ref", req.Reference)
				}
				sec.late.Add(1)
				sec.abandonedRunning.Add(-1)
				sec.clearPending(req.Conn, c)
			}
			close(c.done)
		}()
		c.reason = sec.guarded(dctx, req)
		returned = true
	}()
	select {
	case <-c.done:
	case <-dctx.Done():
		if err := sec.abandon(dctx, req, c); err != nil {
			return err
		}
		// It returned as the bound came: abandon saw c.returned under
		// c.mu, after the goroutine had set c.reason and c.exited.
	}
	if c.exited {
		sec.cb.exited("Authorizer", "service", req.Service.String(), "ref", req.Reference)
		runtime.Goexit()
	}
	return c.reason
}

// abandon records c as abandoned and returns the reason of the refusal,
// or returns nil when c has returned meanwhile.
func (sec *serverSecurity) abandon(dctx context.Context, req AuthorizationRequest, c *decisionCall) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.returned {
		return nil
	}
	c.abandoned = true
	sec.abandoned.Add(1)
	sec.abandonedRunning.Add(1)
	sec.setPending(req.Conn, c)
	var reason error
	// A deadline is this bound or go-mms's (MMS.AuthorizeTimeout), whichever
	// came first; otherwise ctx ended with its association or the server.
	if errors.Is(context.Cause(dctx), context.DeadlineExceeded) {
		reason = &decisionTimeoutError{bound: sec.timeout}
	} else {
		reason = fmt.Errorf("%w: %w", ErrDecisionEnded, context.Cause(dctx))
	}
	sec.logger.Warn("iec61850: stopped waiting for the authorizer; operation refused", "service", req.Service.String(),
		"ref", req.Reference, "authorize_timeout", sec.timeout, "error", reason)
	return reason
}

// guarded runs the Authorizer under the guard: a panic refuses.
func (sec *serverSecurity) guarded(ctx context.Context, req AuthorizationRequest) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = sec.cb.recovered("Authorizer", r, "service", req.Service.String(), "ref", req.Reference)
		}
	}()
	return sec.authorize(ctx, req)
}

// pendingFor reports whether an abandoned call for the association sc
// still runs.
func (sec *serverSecurity) pendingFor(sc *mms.ServerConn) bool {
	if sc == nil {
		return false
	}
	sec.pendingMu.Lock()
	defer sec.pendingMu.Unlock()
	return sec.pending[sc] != nil
}

func (sec *serverSecurity) setPending(sc *mms.ServerConn, c *decisionCall) {
	if sc == nil {
		return
	}
	sec.pendingMu.Lock()
	defer sec.pendingMu.Unlock()
	if sec.pending == nil {
		sec.pending = make(map[*mms.ServerConn]*decisionCall)
	}
	sec.pending[sc] = c
}

func (sec *serverSecurity) clearPending(sc *mms.ServerConn, c *decisionCall) {
	if sc == nil {
		return
	}
	sec.pendingMu.Lock()
	defer sec.pendingMu.Unlock()
	if sec.pending[sc] == c {
		delete(sec.pending, sc)
	}
}

// observe reports e, keyed by the association of ctx, to the observer:
// it queues e on the association's lane and returns at once (since
// v1.32.0; see observerLane). It cannot change an outcome.
func (sec *serverSecurity) observe(ctx context.Context, e SecurityEvent) {
	if sec == nil || sec.events == nil {
		return
	}
	if sc := mms.ServerConnFromContext(ctx); sc != nil {
		e.AssociationID = sc.ID()
	}
	if e.Kind != SecurityDecision {
		e.InvokeID, e.HasInvokeID = mms.InvokeIDFromContext(ctx)
		if !e.HasInvokeID {
			e.InvokeID, e.HasInvokeID = ctx.Value(requestKey{}).(mms.InvokeID)
		}
	}
	if l := observerLaneOf(ctx); l != nil {
		l.put(observation{kind: observeSecurity, sec: e})
		return
	}
	if sec.fallback != nil {
		sec.fallback.put(observation{kind: observeSecurity, sec: e})
		return
	}
	sec.deliver(e)
}

// deliver calls the observer with e. A call that panics or calls
// runtime.Goexit is logged and counted; it cannot change an outcome.
func (sec *serverSecurity) deliver(e SecurityEvent) {
	normal := false
	defer func() {
		if r := recover(); r != nil {
			_ = sec.cb.recovered("SecurityEvents", r, "kind", e.Kind.String())
		} else if !normal {
			sec.cb.exited("SecurityEvents", "kind", e.Kind.String())
		}
	}()
	sec.events(e)
	normal = true
}

// requestKey is the context key of the invokeID of a control request,
// kept for the facts reported after the request (a CommandTermination):
// go-mms's InvokeIDFromContext answers only while the request runs.
type requestKey struct{}

// withRequest returns ctx with the invokeID of its request, when an
// observer is set (nothing is added otherwise).
func (sec *serverSecurity) withRequest(ctx context.Context) context.Context {
	if sec == nil || sec.events == nil {
		return ctx
	}
	if id, ok := mms.InvokeIDFromContext(ctx); ok {
		return context.WithValue(ctx, requestKey{}, id)
	}
	return ctx
}

// active reports whether an Authorizer is set.
func (sec *serverSecurity) active() bool { return sec != nil && sec.authorize != nil }

// variableAccess classifies the Read (write false) or Write of the
// variable item of domain: the ACSI service, its reference, FC and
// control block attribute. control is true for a write of a control
// service (Oper, SBOw, Cancel), which the control model decides.
func variableAccess(domain, item string, write bool) (req AuthorizationRequest, control bool) {
	segs := strings.Split(item, "$")
	ln := segs[0]
	prefix := ln
	if domain != "" {
		prefix = domain + "/" + ln
	}
	get, set := ACSIGetDataValues, ACSISetDataValues
	pick := func(g, s ACSIService) ACSIService {
		if write {
			return s
		}
		return g
	}
	if len(segs) == 1 {
		return AuthorizationRequest{Service: pick(get, set), Reference: prefix}, false
	}
	fc, rest := FunctionalConstraint(segs[1]), segs[2:]
	ref := prefix
	if len(rest) > 0 {
		ref += "." + strings.Join(rest, ".")
	}
	req = AuthorizationRequest{Service: pick(get, set), Reference: ref, FC: fc}
	cb := func(g, s ACSIService) {
		req.Service = pick(g, s)
		if len(rest) > 0 {
			req.Reference = prefix + "." + rest[0]
			req.Attribute = strings.Join(rest[1:], "$")
		}
	}
	switch fc {
	case FCCO:
		if write && len(rest) >= 2 {
			switch rest[len(rest)-1] {
			case "Oper", "SBOw", "Cancel":
				return req, true
			}
		}
	case FCRP:
		cb(ACSIGetURCBValues, ACSISetURCBValues)
	case FCBR:
		cb(ACSIGetBRCBValues, ACSISetBRCBValues)
	case FCLG:
		cb(ACSIGetLCBValues, ACSISetLCBValues)
	case FCGO:
		cb(ACSIGetGoCBValues, ACSISetGoCBValues)
	case FCMS, FCUS:
		cb(ACSIGetMSVCBValues, ACSISetMSVCBValues)
	case FCSP:
		if len(rest) > 0 && rest[0] == "SGCB" {
			cb(ACSIGetSGCBValues, ACSISetDataValues)
			if write {
				switch req.Attribute {
				case "ActSG":
					req.Service = ACSISelectActiveSG
				case "EditSG":
					req.Service = ACSISelectEditSG
				case "CnfEdit":
					req.Service = ACSIConfirmEditSGValues
				}
			}
		}
	case FCSE:
		req.Service = pick(ACSIGetEditSGValue, ACSISetEditSGValue)
	case FCSG:
		if !write {
			req.Service = ACSIGetEditSGValue
		}
	default:
		// A data attribute: GetDataValues or SetDataValues, as set above.
	}
	return req, false
}

// read wraps the Read of variable item with the decision.
func (sec *serverSecurity) read(domain, item string, fn func(context.Context) (*mms.Value, error)) func(context.Context) (*mms.Value, error) {
	if fn == nil || !sec.active() {
		return fn
	}
	req, _ := variableAccess(domain, item, false)
	req.MMSService = mms.ServiceRead
	return func(ctx context.Context) (*mms.Value, error) {
		if err := sec.decide(ctx, req); err != nil {
			return nil, asWriteError(err, mms.DataAccessErrorObjectAccessDenied)
		}
		return fn(ctx)
	}
}

// write wraps the Write of variable item with the decision; a control
// service is decided by the control model.
func (sec *serverSecurity) write(domain, item string, fn func(context.Context, *mms.Value) error) func(context.Context, *mms.Value) error {
	if fn == nil || !sec.active() {
		return fn
	}
	req, control := variableAccess(domain, item, true)
	if control {
		return fn
	}
	req.MMSService = mms.ServiceWrite
	return func(ctx context.Context, v *mms.Value) error {
		if err := sec.decide(ctx, req); err != nil {
			return asWriteError(err, mms.DataAccessErrorObjectAccessDenied)
		}
		return fn(ctx, v)
	}
}

// objectRef is the ACSI form of a named variable list, journal or
// variable name: "LD/LN.name", "@name" for one of the association and the
// item alone for one of the VMD.
func objectRef(n mms.ObjectName) string {
	item := strings.ReplaceAll(string(n.ItemID), "$", ".")
	switch n.Scope {
	case mms.ObjectScopeAssociation:
		return "@" + item
	case mms.ObjectScopeDomain:
		return string(n.Domain) + "/" + item
	default:
		return item
	}
}

// mmsAuthorizer is the go-mms Authorizer of a server with an Authorizer:
// user (ServerOptions.MMS.Authorize) first, then the requests that are
// not a Read or Write of named variables, in ACSI terms.
func (sec *serverSecurity) mmsAuthorizer(user mms.Authorizer) mms.Authorizer {
	return func(ctx context.Context, req mms.AuthorizationRequest) error {
		if user != nil {
			if err := user(ctx, req); err != nil {
				return err
			}
		}
		for _, r := range acsiRequests(req) {
			if err := sec.decide(ctx, r); err != nil {
				return err
			}
		}
		return nil
	}
}

// acsiRequests maps an MMS request to the ACSI operations the Authorizer
// is asked about at the MMS layer; none for a Read or Write of named
// variables, which are asked per variable.
func acsiRequests(m mms.AuthorizationRequest) []AuthorizationRequest {
	mc := m
	base := AuthorizationRequest{Conn: m.Conn, MMSService: m.Service, MMS: &mc}
	one := func(svc ACSIService, ref string) []AuthorizationRequest {
		r := base
		r.Service, r.Reference = svc, ref
		return []AuthorizationRequest{r}
	}
	listRef := ""
	if m.ListName != nil {
		listRef = objectRef(*m.ListName)
	}
	file := ""
	if len(m.Files) > 0 {
		file = m.Files[0]
	}
	switch m.Service {
	case mms.ServiceRead:
		if m.ListName == nil {
			return nil
		}
		return one(ACSIGetDataSetValues, listRef)
	case mms.ServiceWrite:
		if m.ListName == nil {
			return nil
		}
		return one(ACSISetDataSetValues, listRef)
	case mms.ServiceGetNameList:
		switch m.ObjectClass {
		case mms.ObjectClassDomain:
			return one(ACSIGetServerDirectory, "")
		case mms.ObjectClassNamedVariable:
			return one(ACSIGetLogicalDeviceDirectory, string(m.Domain))
		case mms.ObjectClassNamedVariableList, mms.ObjectClassJournal:
			return one(ACSIGetLogicalNodeDirectory, string(m.Domain))
		default:
			// An object class IEC 61850-8-1 maps to no ACSI service.
			return one(ACSINone, string(m.Domain))
		}
	case mms.ServiceGetVariableAccessAttributes:
		out := make([]AuthorizationRequest, 0, len(m.Variables))
		for _, v := range m.Variables {
			r := base
			r.Service, r.Reference = ACSIGetDataDefinition, objectRef(v)
			if v.Scope == mms.ObjectScopeDomain {
				va, _ := variableAccess(string(v.Domain), string(v.ItemID), false)
				r.Reference, r.FC = va.Reference, va.FC
			}
			out = append(out, r)
		}
		if len(out) == 0 {
			return one(ACSIGetDataDefinition, "")
		}
		return out
	case mms.ServiceDefineNamedVariableList:
		return one(ACSICreateDataSet, listRef)
	case mms.ServiceGetNamedVariableListAttributes:
		return one(ACSIGetDataSetDirectory, listRef)
	case mms.ServiceDeleteNamedVariableList:
		if m.Lists == nil {
			return one(ACSIDeleteDataSet, string(m.Domain))
		}
		out := make([]AuthorizationRequest, 0, len(m.Lists))
		for _, l := range m.Lists {
			r := base
			r.Service, r.Reference = ACSIDeleteDataSet, objectRef(l)
			out = append(out, r)
		}
		if len(out) == 0 {
			return one(ACSIDeleteDataSet, "")
		}
		return out
	case mms.ServiceReadJournal:
		ref := ""
		if m.Journal != nil {
			ref = objectRef(*m.Journal)
		}
		return one(ACSIQueryLog, ref)
	case mms.ServiceFileOpen, mms.ServiceFileRead, mms.ServiceFileClose:
		return one(ACSIGetFile, file)
	case mms.ServiceObtainFile:
		return one(ACSISetFile, file)
	case mms.ServiceFileDelete:
		return one(ACSIDeleteFile, file)
	case mms.ServiceFileDirectory:
		return one(ACSIGetFileAttributeValues, file)
	default:
		// Identify, Status, FileRename, InitializeJournal,
		// GetDomainAttributes: no ACSI service of their own.
		return one(ACSINone, file)
	}
}

// controlService is the ACSI service of a control write.
func controlService(subAttr string, req ControlRequest) ACSIService {
	switch subAttr {
	case "SBOw":
		return ACSISelectWithValue
	case "Cancel":
		return ACSICancel
	}
	if !req.OperTm.IsZero() && req.OperTm.After(time.Now()) {
		return ACSITimeActivatedOperate
	}
	return ACSIOperate
}

// authorizeControl asks the Authorizer about a control service of reg and
// returns the refusal as a [*ControlError] (AddCause no-access-authority
// unless the decision gave one).
func (s *Server) authorizeControl(ctx context.Context, svc ACSIService, req ControlRequest) error {
	if !s.sec.active() {
		return nil
	}
	c := req
	if c.CtlVal != nil {
		c.CtlVal = c.CtlVal.Clone()
	}
	c.Origin.OrIdent = append([]byte(nil), req.Origin.OrIdent...)
	msvc := mms.ServiceWrite
	if svc == ACSISelect {
		msvc = mms.ServiceRead // a Read of SBO (IEC 61850-8-1 20.5)
	}
	err := s.sec.decide(ctx, AuthorizationRequest{Service: svc, MMSService: msvc, Reference: req.Ref, FC: FCCO, Control: &c})
	if err == nil {
		return nil
	}
	op := req.Operation
	var ce *ControlError
	if errors.As(err, &ce) && ce.AddCause != AddCauseUnknown {
		if ce.Ref == "" || ce.Operation == "" {
			cp := *ce
			cp.Ref, cp.Operation = req.Ref, op
			return &cp
		}
		return ce
	}
	return newControlRefusal(req, op, AddCauseNoAccessAuthority, fmt.Errorf("%w: refused by the authorizer: %w", sentinelOf(op), err))
}

// sentinelOf is the Err*Failed sentinel of a control operation.
func sentinelOf(op string) error {
	switch op {
	case "select":
		return ErrSelectFailed
	case "cancel":
		return ErrCancelFailed
	}
	return ErrOperateFailed
}

// observeControl reports the answer the server decided for a control
// service.
func (s *Server) observeControl(ctx context.Context, svc ACSIService, ref string, err error) {
	if s.sec == nil || s.sec.events == nil {
		return
	}
	e := SecurityEvent{Kind: SecurityControl, Service: svc, Reference: ref, FC: FCCO, Err: err}
	if err != nil {
		e.AddCause = addCauseOf(err)
	}
	s.sec.observe(ctx, e)
}
