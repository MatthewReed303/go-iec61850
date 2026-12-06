// SPDX-License-Identifier: MIT

package iec61850

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-mms"

	"github.com/otfabric/go-iec61850/internal/oncall"
	"github.com/otfabric/go-iec61850/internal/panicval"
	"github.com/otfabric/go-iec61850/internal/servermodel"
)

// exitedControlError is the reason of a negative termination after a
// callback called runtime.Goexit: an internal error, LastApplError Error
// 1 (Unknown), as for a panic.
func exitedControlError(req ControlRequest) error {
	return &ControlError{Ref: req.Ref, Operation: "operate", Wrapped: fmt.Errorf("%w: %w", errHandlerPanic, errCallbackExited)}
}

// errHandlerPanic marks the error of a ControlHandler callback that
// panicked: an internal error, LastApplError Error 1 (Unknown).
var errHandlerPanic = errors.New("panic in ControlHandler callback")

// callControlHandler invokes fn under a recover: a call that does not
// return normally is logged with its stack and counted by g (see
// [callbackGuard]) and gives an error, so that the control service is
// refused and the server keeps serving.
//
// recover does not stop runtime.Goexit: a callback that calls it is
// logged and counted here, and the callers release the control's state
// in their deferred functions.
func callControlHandler(g *callbackGuard, fn func(context.Context, ControlRequest) error, ctx context.Context, req ControlRequest) (err error) {
	normal := false
	defer func() {
		if r := recover(); r != nil {
			_ = g.recovered("ControlHandler", r, "ref", req.Ref, "operation", req.Operation)
			err = &ControlError{
				Ref:       req.Ref,
				Operation: req.Operation,
				Wrapped:   fmt.Errorf("%w: %s", errHandlerPanic, panicval.String(r)),
			}
			return
		}
		if !normal {
			g.exited("ControlHandler", "ref", req.Ref, "operation", req.Operation)
		}
	}()
	err = fn(ctx, req)
	normal = true
	return err
}

// ControlHandler defines the server-side callbacks for a controllable
// data object. Implement the methods relevant to the control model;
// unset (nil) handlers use default accept/reject behavior.
//
// All handler methods receive a context from the MMS layer and a
// [ControlRequest] describing the command. A callback refuses with an
// error, preferably a [*ControlError] with an [AddCause]; it is reported
// in the LastApplError (IEC 61850-8-1 20.11; a ControlError whose
// LastApplError has a non-zero Error sets that Error code) and the write
// gets the DataAccessError the error carries ([ErrWriteAccessDenied] and
// the other Err* write sentinels, or an [*mms.DataAccessError]), else the
// one of IEC 61850-8-1 Table 87 for its AddCause: temporarily-unavailable
// for object-already-selected, command-already-in-execution and
// locked-by-other-client, object-access-denied otherwise (as
// libiec61850 answers).
//
// Callbacks are not called with the control's lock held; a control is in
// one state at a time (IEC 61850-7-2 Table 47), so OnOperate and
// OnExecute of one control never overlap.
//
// Close and Shutdown from a callback. OnSelect, OnOperate, OnCancel and
// the checks of a direct operate run on the goroutine that serves the
// client's request: [Server.Close] called there does not wait for it.
// [Server.Shutdown] called there with the callback's context, or one
// derived from it, does not wait for that request: it ends the request's
// association (the request gets no response) and returns once the other
// requests have ended or its context has. Called with another context, it
// waits for the requests in flight, this one included, until that context
// ends, and returns the context's error. OnExecute, a time-activated
// operate and its checks run on a background task of the server:
// [Server.Close] and [Server.Shutdown] called there do not wait for the
// task they are called on. A goroutine that such a task waits for is not
// that task: a Close it calls waits for the task for at most 5 seconds,
// and a Shutdown within its context, as for any other task.
type ControlHandler struct {
	// SelectTimeout overrides the select timeout for this control
	// object: the selection is released this long after a successful
	// Select or SelectWithValue. Zero uses the model's CF sboTimeout
	// (milliseconds, IEC 61850-7-3) when it is set and not zero, and
	// [DefaultSelectTimeout] otherwise.
	SelectTimeout time.Duration

	// OnSelect is called when a client issues a Select (SBO, a Read of
	// SBO) or SelectWithValue (SBOw) request. Return nil to accept the
	// select, or an error (preferably wrapping [ErrSelectFailed]
	// with an [AddCause]) to deny it. A denied Select reads back an empty
	// string (IEC 61850-8-1 20.5.5).
	//
	// If nil, selects are accepted unconditionally.
	OnSelect func(ctx context.Context, req ControlRequest) error

	// OnOperate is called when a client issues an Operate request: at
	// once, or for a time activated operate (non-zero OperTm in the
	// future) when OperTm is reached. Return nil to accept the operate,
	// or an error (preferably wrapping [ErrOperateFailed] with an
	// [AddCause]) to deny it.
	//
	// If nil, operates are accepted and the server applies a default
	// for simple status controls: ctlVal is written to $ST$..$stVal when
	// it fits stVal's type (BOOLEAN to Dbpos for a DPC: on 10, off 01),
	// with t, and origin and ctlNum when the DO has them; Process adds
	// the process response (travel through intermediate-state, operation
	// counter, position-reached).
	OnOperate func(ctx context.Context, req ControlRequest) error

	// OnCancel is called when a client issues a Cancel request that
	// is accepted (no other client holds the selection, the parameters
	// match the selection). Return nil to accept the cancellation, or an
	// error to deny.
	//
	// If nil, cancels are accepted unconditionally.
	OnCancel func(ctx context.Context, req ControlRequest) error

	// OnExecute, for controls with enhanced security, runs after a
	// successful operate and before the CommandTermination: nil sends a
	// positive termination, an error a negative one with a LastApplError
	// whose AddCause is the error's [ControlError.AddCause] (unknown
	// otherwise). It runs in the background with the request's values,
	// ending when the server closes, and, when the model's CF
	// operTimeout (milliseconds) is set, at that timeout: an error once
	// the timeout passed gives AddCause time-limit-over. Nil means the
	// operate completes with OnOperate. The control stays in execution
	// until OnExecute returns, and leaves it before the termination is
	// sent: meanwhile another Oper, SBOw or Cancel gets
	// command-already-in-execution (IEC 61850-7-2 20.3.3, Table 47).
	OnExecute func(ctx context.Context, req ControlRequest) error

	// CheckInterlock is the interlocking check, an operative test (IEC
	// 61850-7-2 20.2.1, 20.5.2.7): called at SelectWithValue and at
	// Operate (for a time activated operate when operTm is reached) when
	// the request's Check has interlock-check, after the CILO binding of
	// Interlocking passed. Return nil to allow the command; an error
	// refuses it with AddCause blocked-by-interlocking (Table 54) unless
	// it is a [*ControlError] with another AddCause. An Operate refused
	// by a test gets a negative response and, for a time activated
	// operate, a negative termination; nil ignores the Check bit (20.5.2.7).
	CheckInterlock func(ctx context.Context, req ControlRequest) error

	// CheckSynchro is the synchrocheck, a dynamic test (IEC 61850-7-2
	// 20.2.1): called at Operate, after the operative tests, when the
	// request's Check has synchrocheck and the RSYN binding of
	// Synchrocheck released. It may block until synchronism; its context
	// ends at SynchroTimeout and at a Cancel. An error refuses with
	// AddCause blocked-by-synchrocheck (Table 54) unless it is a
	// [*ControlError] with another AddCause; a Cancel gives
	// abortion-by-cancel. Nil ignores the Check bit (20.5.2.7).
	CheckSynchro func(ctx context.Context, req ControlRequest) error

	// SynchroTimeout is the time limit of the synchrocheck: how long the
	// RSYN binding waits for Rel.stVal TRUE, and the deadline of
	// CheckSynchro's context. Zero checks the RSYN release once.
	SynchroTimeout time.Duration

	// Interlocking names the CILO logical node of this control: "CILO1"
	// in the control's logical device, or "LD/CILO1". When the request's
	// Check has interlock-check, a close (ctlVal TRUE) needs
	// EnaCls.stVal TRUE and an open (FALSE) EnaOpn.stVal TRUE (IEC
	// 61850-7-4 CILO), else blocked-by-interlocking. A ctlVal that is not
	// BOOLEAN is not gated. RegisterControl refuses a CILO the model has
	// not.
	Interlocking string

	// Synchrocheck names the RSYN logical node of this control ("RSYN1"
	// or "LD/RSYN1"). When the request's Check has synchrocheck, the
	// Operate waits up to SynchroTimeout for Rel.stVal TRUE (IEC
	// 61850-7-4 RSYN), else blocked-by-synchrocheck. RegisterControl
	// refuses an RSYN the model has not.
	Synchrocheck string

	// Process, when set, models the process response of the default
	// operate (no OnOperate): see [ProcessResponse]. Nil mirrors ctlVal
	// into stVal.
	Process *ProcessResponse

	// MaxOperDelay bounds a time activated operate: an Operate whose
	// operTm is further than this in the future is refused with AddCause
	// time-limit-over, and the control stays as it was. Zero or less
	// means [DefaultMaxOperDelay].
	MaxOperDelay time.Duration
}

// DefaultMaxOperDelay is the default [ControlHandler.MaxOperDelay]: an
// operTm at most 24 hours ahead is accepted.
const DefaultMaxOperDelay = 24 * time.Hour

// ControlRequest contains the decoded parameters from a client
// control command (Operate, Select, or Cancel).
type ControlRequest struct {
	// Ref is the IEC 61850 object reference of the controlled object.
	Ref string

	// Operation is "operate", "select", or "cancel".
	Operation string

	// CtlVal is the control value; nil for a Select (SBO).
	CtlVal *mms.Value

	// Origin is the command originator.
	Origin Origin

	// CtlNum is the control sequence number.
	CtlNum uint8

	// OperTm is the activation time of a time activated operate; zero
	// for an immediate command (operTm absent or all zero, IEC 61850-8-1
	// 20.10.2.2).
	OperTm time.Time

	// Test indicates whether this is a test command.
	Test bool

	// Check contains synchrocheck/interlockCheck bits.
	Check CheckConditions
}

// controlState is the state of a control object (IEC 61850-7-2 Table 47).
type controlState uint8

const (
	ctlUnselected     controlState = iota
	ctlSelecting                   // a select is being checked by OnSelect
	ctlReady                       // selected (SBO models)
	ctlWaitActivation              // a time activated operate waits for operTm
	ctlTesting                     // an operate's tests run (PerformTest, WaitForExecution)
	ctlExecuting                   // an operate runs, until its termination
)

// controlSelection is the selection of an SBO control and the parameters
// of the command in execution.
type controlSelection struct {
	conn      *mms.ServerConn // the client (association) holding it
	withValue bool            // SBOw: the parameters below were given
	origin    Origin
	ctlNum    uint8
	ctlVal    *mms.Value
	test      bool
	check     CheckConditions
}

// controlRegistration holds a registered control handler and the state
// of a single controllable data object. Ownership is the client: the MMS
// association that selected (IEC 61850-7-2 20.2, Table 47; libiec61850
// compares the connection too).
type controlRegistration struct {
	handler       ControlHandler
	ctlModel      CtlModel
	selectTimeout time.Duration // handler override; 0 = model or default

	ld, ln, doPath string // MMS names: domain, LN, DO path joined with $
	checks         controlChecks

	mu      sync.Mutex
	state   controlState
	sel     controlSelection
	selTime time.Time
	// selTimeout is the select timeout fixed when the selection was made
	// (readyLocked): a later write of CF sboTimeout applies to later
	// selections only.
	selTimeout time.Duration
	gen        uint64      // selection generation, for the deselect timer
	timer      *time.Timer // deselect timer (sboTimeout)
	abort      chan struct{}

	stMu sync.Mutex // serializes stSeld updates
}

// DefaultSelectTimeout is the default SBO select timeout applied when
// neither [ControlHandler.SelectTimeout] nor the model's sboTimeout is
// set.
const DefaultSelectTimeout = 30 * time.Second

// RegisterControl registers a [ControlHandler] for the controllable
// data object identified by ldName and doRef (e.g. "GGIO1.SPCSO1").
// The ctlModel determines the expected control flow.
//
// The registered ctlModel is the model the server enforces: when the
// data object has a CF ctlModel whose value differs, it is set to
// ctlModel (a warning is logged), so clients read the model in use (IEC
// 61850-7-2 20.1), and client writes of that ctlModel are refused with
// object-access-denied.
//
// The handler callbacks are invoked when a client reads SBO or writes
// the Oper, SBOw or Cancel subattributes. A control write to a data
// object without a registration is refused with object-access-denied.
func (s *Server) RegisterControl(ldName, doRef string, ctlModel CtlModel, handler ControlHandler) error {
	if ldName == "" || doRef == "" {
		return fmt.Errorf("iec61850: register control: %w: empty ldName or doRef", ErrInvalidArgument)
	}
	if !ctlModel.IsControllable() {
		return fmt.Errorf("iec61850: register control %s/%s: %w: status-only model", ldName, doRef, ErrNotControllable)
	}

	// The log lines are written once controlMu is released: the
	// application's slog.Handler never runs under it.
	var logs []func()
	defer func() {
		for _, l := range logs {
			l()
		}
	}()
	s.controlMu.Lock()
	defer s.controlMu.Unlock()

	key := ldName + "/" + doRef
	if _, exists := s.controls[key]; exists {
		return fmt.Errorf("iec61850: register control: %w: already registered: %s", ErrInvalidArgument, key)
	}

	checks, err := s.resolveChecks(ldName, handler)
	if err != nil {
		return fmt.Errorf("iec61850: register control %s/%s: %w", ldName, doRef, err)
	}
	ln, do, _ := strings.Cut(doRef, ".")
	reg := &controlRegistration{
		checks:        checks,
		handler:       handler,
		ctlModel:      ctlModel,
		selectTimeout: handler.SelectTimeout,
		ld:            ldName,
		ln:            ln,
		doPath:        strings.ReplaceAll(do, ".", "$"),
	}
	if s.controls == nil {
		s.controls = make(map[string]*controlRegistration)
	}
	s.controls[key] = reg

	if v := s.cfValue(reg, "ctlModel"); v != nil {
		if m, ok := v.Int64(); ok && CtlModel(m) != ctlModel {
			logs = append(logs, func() {
				s.logger.Warn("iec61850: registered ctlModel differs from the model's CF ctlModel; serving the registered one",
					"ld", ldName, "do", doRef, "model", CtlModel(m), "registered", ctlModel)
			})
			s.store.Set(s.cfKey(reg, "ctlModel"), mms.NewInteger(int64(ctlModel)))
		}
	}

	// For SBO normal models, override the SBO[CO] variable's Read handler
	// so that a client Read to SBO[CO] processes the select and returns
	// the control reference string.
	if ctlModel == CtlModelSBONormal {
		if l := s.installSBONormalReadHandler(ldName, doRef, reg); l != nil {
			logs = append(logs, l)
		}
	}

	logs = append(logs, func() {
		s.logger.Debug("iec61850: control registered",
			"ld", ldName, "do", doRef, "ctlModel", ctlModel)
	})

	return nil
}

// cfKey is the store key of the CF attribute name of a control.
func (s *Server) cfKey(reg *controlRegistration, name string) string {
	return servermodel.StoreKey(reg.ld, reg.ln+"$CF$"+reg.doPath+"$"+name)
}

// cfValue reads a CF attribute of a control from the store; nil when
// absent.
func (s *Server) cfValue(reg *controlRegistration, name string) *mms.Value {
	if s.store == nil || reg.ln == "" {
		return nil
	}
	return s.store.Get(s.cfKey(reg, name))
}

// cfMillis reads a CF INT32U attribute in milliseconds (sboTimeout,
// operTimeout, IEC 61850-7-3); 0 when absent.
func (s *Server) cfMillis(reg *controlRegistration, name string) time.Duration {
	if v := s.cfValue(reg, name); v != nil {
		if u, ok := v.Uint64(); ok && u <= math.MaxInt32 {
			return time.Duration(u) * time.Millisecond
		}
	}
	return 0
}

// effectiveSelectTimeout is the deselect timeout (IEC 61850-7-2 20.2.2
// a): the handler's, else the model's sboTimeout, else the default.
func (s *Server) effectiveSelectTimeout(reg *controlRegistration) time.Duration {
	if reg.selectTimeout > 0 {
		return reg.selectTimeout
	}
	if d := s.cfMillis(reg, "sboTimeout"); d > 0 {
		return d
	}
	return DefaultSelectTimeout
}

// operateMany reports whether the model's sboClass is operate-many (1):
// the selection survives the operation (IEC 61850-7-2 20.3.3 e).
func (s *Server) operateMany(reg *controlRegistration) bool {
	if v := s.cfValue(reg, "sboClass"); v != nil {
		if i, ok := v.Int64(); ok {
			return i == 1
		}
	}
	return false
}

// guardControlWrite is the store's write guard: the CF ctlModel of a
// registered control is not writable (the registration is the model the
// server enforces).
func (s *Server) guardControlWrite(_ context.Context, storeKey string) error {
	if !strings.HasSuffix(storeKey, "$ctlModel") || !strings.Contains(storeKey, "$CF$") {
		return nil
	}
	s.controlMu.RLock()
	defer s.controlMu.RUnlock()
	for _, reg := range s.controls {
		if s.cfKey(reg, "ctlModel") == storeKey {
			return asWriteError(fmt.Errorf("iec61850: %s: ctlModel of a registered control: %w", storeKey, ErrWriteAccessDenied), mms.DataAccessErrorObjectAccessDenied)
		}
	}
	return nil
}

// newControlRefusal is the error of a refused control service.
func newControlRefusal(req ControlRequest, op string, cause AddCause, wrapped error) *ControlError {
	return &ControlError{Ref: req.Ref, Operation: op, AddCause: cause, Wrapped: wrapped}
}

// controlRefusalCode is the DataAccessError of a refused control write
// (IEC 61850-8-1 Table 87): temporarily-unavailable when the control is
// selected or being operated by someone (object-already-selected,
// command-already-in-execution, locked-by-other-client), object-access-
// denied otherwise, as libiec61850 answers. A code the error carries
// wins.
func controlRefusalCode(err error) mms.DataAccessErrorCode {
	if code, ok := dataAccessCodeOf(err); ok {
		return code
	}
	switch addCauseOf(err) {
	case AddCauseObjectAlreadySelected, AddCauseCommandAlreadyExec, AddCauseLockedByOtherClient:
		return mms.DataAccessErrorTemporarilyUnavailable
	default:
		return mms.DataAccessErrorObjectAccessDenied
	}
}

// handleControlWrite is the server-side dispatch for control writes.
// It parses the MMS structure, looks up the handler, and executes
// the appropriate control flow.
func (s *Server) handleControlWrite(ctx context.Context, ldName, lnName string, path []string, subAttr string, val *mms.Value) error {
	ctx = s.sec.withRequest(ctx)
	doPath := pathWithoutSuffix(path, subAttr)
	doRef := lnName + "." + joinDotPath(doPath)
	ref := ldName + "/" + doRef

	s.controlMu.RLock()
	reg, ok := s.controls[ref]
	s.controlMu.RUnlock()

	svc := controlService(subAttr, ControlRequest{})
	if !ok {
		s.observeControl(ctx, svc, ref, ErrNotControllable)
		// A control write the application has not registered would be
		// answered positively with no action, and an enhanced client
		// would wait for a CommandTermination that never comes (CTL-10);
		// libiec61850 answers object-access-denied.
		return asWriteError(fmt.Errorf("iec61850: control %s: not registered", ref), mms.DataAccessErrorObjectAccessDenied)
	}
	if subAttr == "SBO" {
		// Select is a Read of SBO (IEC 61850-8-1 20.5); SBO is not written.
		s.observeControl(ctx, ACSISelect, ref, ErrWriteAccessDenied)
		return asWriteError(fmt.Errorf("iec61850: control %s: SBO is read-only", ref), mms.DataAccessErrorObjectAccessDenied)
	}

	req, err := decodeControlRequest(ref, subAttr, val)
	if err != nil {
		// IEC 61850-8-1 8.1.3.4.4.2: data not matching the type.
		s.observeControl(ctx, svc, ref, err)
		return asWriteError(fmt.Errorf("iec61850: control %s: decode: %w", ref, err), mms.DataAccessErrorTypeInconsistent)
	}

	item := lnName + "$CO$" + strings.Join(doPath, "$") + "$" + subAttr
	switch subAttr {
	case "Oper":
		err = s.operate(ctx, reg, req, val, item)
	case "SBOw":
		err = s.selectWithValue(ctx, reg, req)
	default: // "Cancel"
		err = s.cancel(ctx, reg, req)
	}
	s.observeControl(ctx, controlService(subAttr, req), ref, err)
	if err != nil {
		s.sendLastApplError(ctx, ldName, item, req, err, false)
		return asWriteError(err, controlRefusalCode(err))
	}
	return nil
}

// lastApplErrorValue encodes a LastApplError (IEC 61850-8-1 20.11, Table
// 96): { CntrlObj, Error, Origin, ctlNum, AddCause }, the layout
// libiec61850 sends.
func lastApplErrorValue(cntrlObj string, req ControlRequest, cause AddCause, code int) *mms.Value {
	return mms.NewStructure([]*mms.Value{
		mms.NewVisibleString(cntrlObj),
		mms.NewInteger(int64(code)),
		req.Origin.toMMS(),
		mms.NewUnsigned(uint64(req.CtlNum)),
		mms.NewInteger(int64(cause)),
	})
}

// lastApplErrorCode is the Error of a LastApplError (IEC 61850-8-1
// 20.11): the one a [*ControlError]'s LastApplError gives, else 1
// (Unknown) for an internal error (a panicking callback), 2 (Timeout Test
// Not OK) for a failed time activated operate with Test, 3 (Operator Test
// Not OK) for another failed operate with Test, and 0 (No Error)
// otherwise.
func lastApplErrorCode(req ControlRequest, err error, timeActivated bool) int {
	var ce *ControlError
	if errors.As(err, &ce) && ce.LastApplError != nil && ce.LastApplError.Error != 0 {
		return ce.LastApplError.Error
	}
	switch {
	case errors.Is(err, errHandlerPanic):
		return 1
	case req.Test && req.Operation == "operate" && timeActivated:
		return 2
	case req.Test && req.Operation == "operate":
		return 3
	}
	return 0
}

// addCauseOf returns the AddCause of a control error, unknown when it
// has none.
func addCauseOf(err error) AddCause {
	var ce *ControlError
	if errors.As(err, &ce) {
		return ce.AddCause
	}
	return AddCauseUnknown
}

// sendLastApplError reports why a control write is refused: an
// InformationReport of the VMD-specific variable LastApplError, sent
// before the write's negative response (IEC 61850-8-1 20.11, as
// libiec61850 does).
func (s *Server) sendLastApplError(ctx context.Context, domain, item string, req ControlRequest, err error, timeActivated bool) {
	sc := mms.ServerConnFromContext(ctx)
	if sc == nil {
		return
	}
	report := &mms.InformationReportRequest{
		Variables: []mms.ObjectName{{Scope: mms.ObjectScopeVMD, ItemID: "LastApplError"}},
		Values:    []*mms.Value{lastApplErrorValue(domain+"/"+item, req, addCauseOf(err), lastApplErrorCode(req, err, timeActivated))},
	}
	sendCtx, cancel := context.WithTimeout(ctx, unsolicitedSendTimeout)
	defer cancel()
	s.logSendFailure("LastApplError", domain+"/"+item, sc.SendInformationReport(sendCtx, report))
}

// logSendFailure logs a control-model InformationReport that could not
// be sent; the client then only sees the write response.
func (s *Server) logSendFailure(what, ref string, err error) {
	if err != nil {
		s.logger.Debug("iec61850: "+what+" send failed", "ref", ref, "error", err)
	}
}

// commandTerminationDelay lets the Write response of the Operate reach
// the client before the CommandTermination report (as for URCB reports
// triggered by a write).
const commandTerminationDelay = 100 * time.Millisecond

// unsolicitedSendTimeout bounds one InformationReport send started in
// the background (CommandTermination, reports), so a peer that stops
// reading cannot hold the goroutine forever.
const unsolicitedSendTimeout = 10 * time.Second

// closeTaskBudget bounds how long [Server.Close] waits for the background
// tasks (OnExecute, a time-activated operate and its checks, the travel of
// a normal-security operate) after cancelling them. A task still running
// then is abandoned: it stays counted, and its late result is discarded
// (its CommandTermination send ends with the server's life).
const closeTaskBudget = 5 * time.Second

// backgroundTasks tracks goroutines a [Server] starts that outlive the
// request that triggered them, so [Server.Close] can cancel and wait for
// them. The zero value is ready to use.
type backgroundTasks struct {
	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	closed  bool
	running map[*backgroundTask]struct{}
	// abandoned counts the tasks that a stop stopped waiting for while
	// they still ran, each once; abandonedRunning is how many of them
	// have not returned yet.
	abandoned        atomic.Uint64
	abandonedRunning atomic.Int64
	// goroutines are the tasks' goroutines, so that a stop called on one
	// of them does not wait for itself.
	goroutines oncall.Group
}

// backgroundTask is one tracked goroutine.
type backgroundTask struct {
	done      chan struct{} // closed when the goroutine returns
	abandoned bool          // counted as abandoned; under backgroundTasks.mu
}

// start runs f in a tracked goroutine with a context that ends on stop.
// It reports false, without running f, once stop has been called.
func (b *backgroundTasks) start(f func(life context.Context)) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false
	}
	if b.ctx == nil {
		b.ctx, b.cancel = context.WithCancel(context.Background())
	}
	if b.running == nil {
		b.running = make(map[*backgroundTask]struct{})
	}
	life := b.ctx
	t := &backgroundTask{done: make(chan struct{})}
	b.running[t] = struct{}{}
	go oncall.Run(oncall.Task, &b.goroutines, func() {
		defer func() {
			b.mu.Lock()
			delete(b.running, t)
			if t.abandoned {
				b.abandonedRunning.Add(-1)
			}
			b.mu.Unlock()
			close(t.done)
		}()
		f(life)
	})
	return true
}

// stop cancels every tracked goroutine and waits for them to return,
// within ctx and at most 5 s, except the goroutine it is called on, which
// returns after its caller. When ctx or the 5 s end first it returns
// ctx's error or context.DeadlineExceeded; the tasks still running stay
// tracked and are counted as abandoned, each once, and in abandonedRunning
// until they return. Called on a task's goroutine while tasks of other
// servers run too, it cannot tell its own task from the others: it waits
// until one task is left and counts that one as abandoned. It is
// idempotent; a later stop waits again.
func (b *backgroundTasks) stop(ctx context.Context) error {
	_, err := b.stopCounting(ctx)
	return err
}

// stopCounting is stop that also returns how many tasks it counted as
// abandoned that no earlier stop had.
func (b *backgroundTasks) stopCounting(ctx context.Context) (int, error) {
	b.mu.Lock()
	b.closed = true
	if b.cancel != nil {
		b.cancel()
	}
	tasks := make([]*backgroundTask, 0, len(b.running))
	for t := range b.running {
		tasks = append(tasks, t)
	}
	b.mu.Unlock()
	where := oncall.Self(oncall.Task, &b.goroutines)
	keep := 0
	if where != oncall.Elsewhere {
		keep = 1
	}
	dones := make([]<-chan struct{}, len(tasks))
	for i, t := range tasks {
		dones[i] = t.done
	}
	_, err := oncall.WaitAllBut(ctx, dones, keep)
	// The tasks still running are those still tracked: a task leaves
	// b.running under b.mu when it returns.
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(b.running)
	if where == oncall.Own && n > 0 {
		n-- // one left is the caller's
	}
	// The caller's own task (Own) is not counted: which of the running
	// ones it is cannot be told, so n of them are, those not counted
	// before.
	counted, newly := 0, 0
	for t := range b.running {
		if counted == n {
			break
		}
		if t.abandoned {
			counted++ // counted by an earlier stop
			continue
		}
		t.abandoned = true
		b.abandoned.Add(1)
		b.abandonedRunning.Add(1)
		counted++
		newly++
	}
	return newly, err
}

// --- state machine -------------------------------------------------------

// expireLocked releases a selection whose select timeout passed or whose
// client's association is gone (IEC 61850-7-2 20.2.2 a, Table 47), and
// aborts a time activated operate that waits for operTm when the
// association that sent it is gone (see releaseLostLocked). It reports
// whether it released one. Must be called with reg.mu held.
//
// now is time.Now, never the server's Clock: sboTimeout is a timer on
// the monotonic clock, so a wall-clock step neither expires nor extends
// a selection.
func (s *Server) expireLocked(reg *controlRegistration, now time.Time) bool {
	if s.releaseLostLocked(reg) {
		return true
	}
	if reg.state == ctlReady && now.Sub(reg.selTime) > s.selectionTimeoutLocked(reg) {
		s.unselectLocked(reg)
		return true
	}
	return false
}

// releaseLostLocked returns a control to Unselected when the association
// that holds it has ended: a selection (Ready), and a time activated
// operate that still waits for operTm (WaitForActivationTime), which is
// aborted like a Cancel would and never operates. IEC 61850-7-2 Table 47
// names the selection; for the pending activation the standard leaves the
// behaviour to the device (KNOWN_LIMITATIONS.md). It reports whether it
// released the control. Must be called with reg.mu held.
func (s *Server) releaseLostLocked(reg *controlRegistration) bool {
	if reg.state != ctlReady && reg.state != ctlWaitActivation {
		return false
	}
	if !s.connLost(reg.sel.conn) {
		return false
	}
	if reg.abort != nil {
		// Ends the goroutine that waits for operTm.
		close(reg.abort)
		reg.abort = nil
	}
	s.unselectLocked(reg)
	return true
}

// connLost reports whether conn is an association that has ended.
func (s *Server) connLost(conn *mms.ServerConn) bool {
	return conn != nil && s.mms != nil && !s.isConnActive(conn)
}

// unselectLocked returns the control to Unselected. Must be called with
// reg.mu held; the caller updates stSeld after unlocking.
func (s *Server) unselectLocked(reg *controlRegistration) {
	reg.state = ctlUnselected
	reg.sel = controlSelection{}
	reg.selTimeout = 0
	reg.gen++
	if reg.timer != nil {
		reg.timer.Stop()
		reg.timer = nil
	}
}

// selectionTimeoutLocked is the select timeout of the current selection:
// the value fixed by readyLocked, so that the deselect timer and
// expireLocked agree and a CF sboTimeout write by any association does
// not shorten a selection that was already made. Must be called with
// reg.mu held.
func (s *Server) selectionTimeoutLocked(reg *controlRegistration) time.Duration {
	if reg.selTimeout > 0 {
		return reg.selTimeout
	}
	return s.effectiveSelectTimeout(reg)
}

// readyLocked enters Ready with the selection and arms the deselect
// timer. Must be called with reg.mu held.
func (s *Server) readyLocked(reg *controlRegistration, now time.Time) {
	reg.state = ctlReady
	reg.selTime = now
	reg.selTimeout = s.effectiveSelectTimeout(reg)
	reg.gen++
	if reg.timer != nil {
		reg.timer.Stop()
	}
	gen := reg.gen
	reg.timer = time.AfterFunc(reg.selTimeout, func() {
		reg.mu.Lock()
		if reg.gen != gen || reg.state != ctlReady {
			reg.mu.Unlock()
			return
		}
		s.unselectLocked(reg)
		reg.mu.Unlock()
		s.logger.Debug("iec61850: selection timed out", "ld", reg.ld, "do", reg.ln+"$"+reg.doPath)
		s.syncStSeld(context.Background(), reg)
	})
}

// syncStSeld writes the stSeld status of the control (IEC 61850-7-3:
// TRUE while selected) when the data object has one.
func (s *Server) syncStSeld(ctx context.Context, reg *controlRegistration) {
	if s.store == nil || !s.hasST(reg, "stSeld") {
		return
	}
	reg.stMu.Lock()
	defer reg.stMu.Unlock()
	reg.mu.Lock()
	selected := reg.state == ctlReady || (reg.state == ctlExecuting || reg.state == ctlWaitActivation || reg.state == ctlTesting) && reg.sel.conn != nil
	if !reg.ctlModel.IsSBO() {
		selected = false
	}
	reg.mu.Unlock()
	key := servermodel.StoreKey(reg.ld, reg.ln+"$ST$"+reg.doPath+"$stSeld")
	if cur := s.store.Get(key); cur != nil {
		if b, ok := cur.Bool(); ok && b == selected {
			return
		}
	}
	s.controlSetValue(ctx, key, mms.NewBoolean(selected))
}

// validOrigin checks an Origin against IEC 61850-7-3 (orCat 0..8);
// orIdent's length is checked with the type.
func validOrigin(o Origin) bool { return o.OrCat >= OrCatNotSupported && o.OrCat <= OrCatProcess }

// sameOrigin compares two Origins.
func sameOrigin(a, b Origin) bool { return a.OrCat == b.OrCat && bytes.Equal(a.OrIdent, b.OrIdent) }

// selectWithValue is SelectWithValue (SBOw, IEC 61850-7-2 20.3.3,
// Table 47).
func (s *Server) selectWithValue(ctx context.Context, reg *controlRegistration, req ControlRequest) error {
	if reg.ctlModel != CtlModelSBOEnhanced {
		// IEC 61850-7-2 Table 47: SelectWithValue on a control that has no
		// SBO with enhanced security; AddCause not-supported.
		return newControlRefusal(req, "select", AddCauseNotSupported,
			fmt.Errorf("%w: ctlModel %s does not support SBOw", ErrSelectFailed, reg.ctlModel))
	}
	if !validOrigin(req.Origin) {
		return newControlRefusal(req, "select", AddCauseSelectFailed, fmt.Errorf("%w: invalid origin", ErrSelectFailed))
	}
	return s.doSelect(ctx, reg, req, true)
}

// doSelect runs a Select or SelectWithValue: refused while selected or
// in execution, then the Authorizer, OnSelect without the lock held, then
// Ready.
//
// The access authority is decided on receipt, before the control leaves
// Unselected (IEC 61850-7-2:2010 20.2.2 a) and 20.3.3 a): on receipt the
// control object determines the client's access authority and that the
// object is not selected by a different client, and changes to Ready
// only if the select is valid). A request the Authorizer refuses never
// holds the control, however long the decision takes (since v1.32.0;
// before, the control was Selecting while the Authorizer ran).
func (s *Server) doSelect(ctx context.Context, reg *controlRegistration, req ControlRequest, withValue bool) error {
	sc := mms.ServerConnFromContext(ctx)
	svc := ACSISelect
	if withValue {
		svc = ACSISelectWithValue
	}
	// The control model refuses first, as before the Authorizer existed;
	// a select it would accept is then decided without holding the
	// control, and checked again.
	if err := s.selectRefusal(ctx, reg, req); err != nil {
		return err
	}
	reg.mu.Unlock()
	if err := s.authorizeControl(ctx, svc, req); err != nil {
		return err
	}
	if err := s.selectRefusal(ctx, reg, req); err != nil {
		return err
	}
	now := time.Now()
	reg.state = ctlSelecting
	reg.sel = controlSelection{conn: sc}
	gen := reg.gen
	reg.mu.Unlock()

	release := func(err error) error {
		reg.mu.Lock()
		if reg.state == ctlSelecting && reg.gen == gen {
			s.unselectLocked(reg)
		}
		reg.mu.Unlock()
		return err
	}
	// A callback below that calls runtime.Goexit leaves the control in
	// Selecting; the deferred release (a no-op once Ready or released)
	// returns it to Unselected.
	defer func() { _ = release(nil) }()
	if withValue {
		// PerformTest of SelectWithValue (IEC 61850-7-2 Figure 42).
		if err := s.performTests(ctx, reg, req, nil); err != nil {
			return release(err)
		}
	}
	if reg.handler.OnSelect != nil {
		if err := callControlHandler(s.cb, reg.handler.OnSelect, ctx, req); err != nil {
			return release(err)
		}
	}

	reg.mu.Lock()
	if reg.state != ctlSelecting || reg.gen != gen {
		reg.mu.Unlock()
		return newControlRefusal(req, "select", AddCauseObjectAlreadySelected, ErrSelectFailed)
	}
	reg.sel = controlSelection{conn: sc, withValue: withValue, origin: req.Origin, ctlNum: req.CtlNum,
		ctlVal: req.CtlVal, test: req.Test, check: req.Check}
	s.readyLocked(reg, now)
	reg.mu.Unlock()
	s.syncStSeld(ctx, reg)
	return nil
}

// selectRefusal checks a Select or SelectWithValue against the state of
// reg: it returns nil with reg.mu held when the control may be selected,
// otherwise the refusal with reg.mu released.
func (s *Server) selectRefusal(ctx context.Context, reg *controlRegistration, req ControlRequest) error {
	reg.mu.Lock()
	released := s.expireLocked(reg, time.Now())
	switch reg.state {
	case ctlWaitActivation, ctlExecuting, ctlTesting:
		reg.mu.Unlock()
		s.afterRelease(ctx, reg, released)
		return newControlRefusal(req, "select", AddCauseCommandAlreadyExec, ErrSelectFailed)
	case ctlReady, ctlSelecting:
		// IEC 61850-7-2 Table 47 (Ready, Sel/SelVal): object-already-
		// selected, also for the client that holds the selection.
		reg.mu.Unlock()
		s.afterRelease(ctx, reg, released)
		s.logger.Warn("iec61850: select denied: already selected", "ref", req.Ref)
		return newControlRefusal(req, "select", AddCauseObjectAlreadySelected, ErrSelectFailed)
	case ctlUnselected:
	}
	return nil
}

// operateRefusal checks an Operate of the association sc against the
// state of reg: it returns nil with reg.mu held when the operate may go
// on, otherwise the refusal with reg.mu released.
func (s *Server) operateRefusal(ctx context.Context, reg *controlRegistration, sc *mms.ServerConn, req ControlRequest) error {
	reg.mu.Lock()
	released := s.expireLocked(reg, time.Now())
	switch {
	case reg.state == ctlWaitActivation || reg.state == ctlExecuting || reg.state == ctlTesting:
		reg.mu.Unlock()
		return newControlRefusal(req, "operate", AddCauseCommandAlreadyExec, ErrOperateFailed)
	case reg.ctlModel.IsSBO() && reg.state == ctlSelecting && reg.sel.conn != sc,
		reg.ctlModel.IsSBO() && reg.state == ctlReady && reg.sel.conn != sc:
		reg.mu.Unlock()
		s.logger.Warn("iec61850: operate denied: selected by another client", "ref", req.Ref)
		return newControlRefusal(req, "operate", AddCauseLockedByOtherClient, ErrOperateFailed)
	case reg.ctlModel.IsSBO() && reg.state != ctlReady:
		reg.mu.Unlock()
		s.afterRelease(ctx, reg, released)
		s.logger.Warn("iec61850: operate denied: not selected", "ref", req.Ref)
		return newControlRefusal(req, "operate", AddCauseObjectNotSelected, ErrOperateFailed)
	case reg.ctlModel.IsSBO() && !reg.sel.paramsMatch(req, true):
		// libiec61850 releases the selection on inconsistent parameters.
		s.unselectLocked(reg)
		reg.mu.Unlock()
		s.syncStSeld(ctx, reg)
		s.logger.Warn("iec61850: operate denied: parameters differ from SelectWithValue", "ref", req.Ref)
		return newControlRefusal(req, "operate", AddCauseInconsistentParameters, ErrOperateFailed)
	}
	return nil
}

// releaseRefusedSelection ends the SBO selection that the association of
// sc holds on reg, after the Authorizer refused its Operate: as a failed
// check of the Operate does (finishOperation), the client selects again.
func (s *Server) releaseRefusedSelection(ctx context.Context, reg *controlRegistration, sc *mms.ServerConn) {
	reg.mu.Lock()
	held := reg.ctlModel.IsSBO() && reg.state == ctlReady && reg.sel.conn == sc
	if held {
		s.unselectLocked(reg)
	}
	reg.mu.Unlock()
	if held {
		s.syncStSeld(ctx, reg)
	}
}

// afterRelease updates stSeld when expireLocked released a selection.
func (s *Server) afterRelease(ctx context.Context, reg *controlRegistration, released bool) {
	if released {
		s.syncStSeld(ctx, reg)
	}
}

// selectNormal is the Select of SBO with normal security: a Read of SBO
// (IEC 61850-8-1 20.5.4). It returns whether the select was granted.
func (s *Server) selectNormal(ctx context.Context, reg *controlRegistration) bool {
	req := ControlRequest{Ref: reg.ld + "/" + reg.ln + "." + strings.ReplaceAll(reg.doPath, "$", "."), Operation: "select"}
	err := s.doSelect(ctx, reg, req, false)
	s.observeControl(ctx, ACSISelect, req.Ref, err)
	if err != nil {
		s.logger.Debug("iec61850: SBO select denied", "ref", req.Ref, "error", err)
		return false
	}
	s.logger.Debug("iec61850: SBO normal select granted", "ref", req.Ref)
	return true
}

// paramsMatch reports whether an Operate carries the parameters of the
// SelectWithValue: ctlVal, ctlNum, origin, Test and Check (IEC 61850-7-2
// 20.5.2, Table 47 inconsistent-parameters; as libiec61850 compares).
func (sel *controlSelection) paramsMatch(req ControlRequest, withCheck bool) bool {
	if !sel.withValue {
		return true
	}
	return mmsValuesEqual(sel.ctlVal, req.CtlVal) && sel.ctlNum == req.CtlNum && sameOrigin(sel.origin, req.Origin) &&
		sel.test == req.Test && (!withCheck || sel.check == req.Check)
}

// operate is Operate and TimeActivatedOperate (IEC 61850-7-2 20.4,
// 20.5; IEC 61850-8-1 20.7, 20.10).
func (s *Server) operate(ctx context.Context, reg *controlRegistration, req ControlRequest, oper *mms.Value, item string) error {
	sc := mms.ServerConnFromContext(ctx)
	if !validOrigin(req.Origin) {
		return newControlRefusal(req, "operate", AddCauseInconsistentParameters, fmt.Errorf("%w: invalid origin", ErrOperateFailed))
	}
	now := time.Now()
	if maxDelay := reg.maxOperDelay(); !req.OperTm.IsZero() && req.OperTm.Sub(now) > maxDelay {
		s.logger.Warn("iec61850: operate denied: operTm beyond MaxOperDelay", "ref", req.Ref, "operTm", req.OperTm, "max", maxDelay)
		return newControlRefusal(req, "operate", AddCauseTimeLimit,
			fmt.Errorf("%w: operTm more than %v ahead", ErrOperateFailed, maxDelay))
	}
	timeActivated := !req.OperTm.IsZero() && req.OperTm.After(now)
	// The access authority is decided on receipt, before the control
	// leaves its state (IEC 61850-7-2:2010 20.2.1, 20.4 a)): a refused
	// Operate never holds the control while the Authorizer runs (since
	// v1.32.0; before, the control was Testing or WaitActivation
	// meanwhile). The control model refuses first, as before; an operate
	// it would accept is decided without holding the control and checked
	// again. A refusal of the client that holds an SBO selection ends
	// it, as a failed check does.
	if err := s.operateRefusal(ctx, reg, sc, req); err != nil {
		return err
	}
	reg.mu.Unlock()
	svc := ACSIOperate
	if timeActivated {
		svc = ACSITimeActivatedOperate
	}
	if err := s.authorizeControl(ctx, svc, req); err != nil {
		s.releaseRefusedSelection(ctx, reg, sc)
		return err
	}
	if err := s.operateRefusal(ctx, reg, sc, req); err != nil {
		return err
	}
	if reg.timer != nil {
		reg.timer.Stop()
		reg.timer = nil
	}
	if !reg.ctlModel.IsSBO() {
		reg.sel = controlSelection{conn: sc}
	}
	if timeActivated {
		reg.state = ctlWaitActivation
	} else {
		reg.state = ctlTesting
	}
	reg.abort = make(chan struct{})
	abort := reg.abort
	reg.mu.Unlock()

	// The operation is this goroutine's until it ends it or hands it to
	// the background. A callback below that calls runtime.Goexit would
	// leave the control in Testing or Executing, refusing every later
	// command: the deferred function ends the operation instead.
	owned := true
	defer func() {
		if owned {
			s.finishOperation(context.WithoutCancel(ctx), reg, false)
		}
	}()
	end := func(ok bool) {
		owned = false
		s.finishOperation(ctx, reg, ok)
	}

	if timeActivated {
		owned = false
		s.startTimeActivated(ctx, reg, req, oper, item, abort)
		return nil
	}

	// PerformTest and WaitForExecution (IEC 61850-7-2 Figures 38 to 42):
	// a failed test is a negative Operate response.
	if err := s.performTests(ctx, reg, req, abort); err != nil {
		end(false)
		return err
	}
	// A Cancel that ended the operation meanwhile owns its end.
	if owned = s.enterExecuting(reg, abort); !owned {
		return newControlRefusal(req, "operate", AddCauseAbortionByCancel, fmt.Errorf("%w: %w", ErrOperateFailed, errCancelledInTest))
	}
	if err := s.runOperate(ctx, reg, req); err != nil {
		end(false)
		return err
	}
	owned = false
	if reg.ctlModel.IsEnhanced() {
		s.sendCommandTermination(ctx, reg, item, zeroOperTm(oper), req, false)
		return nil
	}
	if s.travels(reg, req) {
		s.startTravel(ctx, reg, req)
		return nil
	}
	s.finishOperation(ctx, reg, true)
	return nil
}

// enterExecuting moves an operate whose tests passed to execution; false
// when a Cancel ended it meanwhile.
func (s *Server) enterExecuting(reg *controlRegistration, abort chan struct{}) bool {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if reg.state != ctlTesting || reg.abort != abort {
		return false
	}
	reg.state = ctlExecuting
	return true
}

// startTravel completes the travel of an operate with normal security in
// the background (the Operate response does not wait for it, IEC
// 61850-7-2 20.2); the control stays in execution until the end
// position.
func (s *Server) startTravel(ctx context.Context, reg *controlRegistration, req ControlRequest) {
	reqCtx := context.WithoutCancel(ctx)
	if !s.bg.start(func(life context.Context) {
		tctx, stop := context.WithCancel(reqCtx)
		defer context.AfterFunc(life, stop)()
		err := s.completeTravel(tctx, reg, req)
		stop()
		s.finishOperation(reqCtx, reg, err == nil)
	}) {
		s.finishOperation(ctx, reg, false)
	}
}

// runOperate calls OnOperate, or applies the default operate.
func (s *Server) runOperate(ctx context.Context, reg *controlRegistration, req ControlRequest) error {
	if reg.handler.OnOperate != nil {
		return callControlHandler(s.cb, reg.handler.OnOperate, ctx, req)
	}
	s.defaultOperate(ctx, reg, req)
	return nil
}

// finishOperation ends an execution (IEC 61850-7-2 20.3.3 e): an SBO
// control whose sboClass is operate-many returns to Ready after a
// successful operation; otherwise the control is unselected.
func (s *Server) finishOperation(ctx context.Context, reg *controlRegistration, ok bool) {
	reg.mu.Lock()
	if reg.state != ctlExecuting && reg.state != ctlWaitActivation && reg.state != ctlTesting {
		reg.mu.Unlock()
		return
	}
	reg.abort = nil
	if ok && reg.ctlModel.IsSBO() && s.operateMany(reg) && !s.connLost(reg.sel.conn) {
		s.readyLocked(reg, time.Now())
	} else {
		s.unselectLocked(reg)
	}
	reg.mu.Unlock()
	s.syncStSeld(ctx, reg)
}

// startTimeActivated waits for operTm (IEC 61850-7-2 20.4: on expiration
// of the timer the action is activated and a TimeActivatedOperate
// termination sent), then operates and sends the termination, which
// carries the original operTm (IEC 61850-8-1 20.10.3). A Cancel before
// operTm aborts it.
func (s *Server) startTimeActivated(ctx context.Context, reg *controlRegistration, req ControlRequest, oper *mms.Value, item string, abort chan struct{}) {
	reqCtx := context.WithoutCancel(ctx)
	operVal := oper.Clone()
	started := s.bg.start(func(life context.Context) {
		t := time.NewTimer(time.Until(req.OperTm))
		defer t.Stop()
		select {
		case <-t.C:
		case <-abort:
			s.logger.Debug("iec61850: time activated operate ended before operTm", "ref", req.Ref)
			return
		case <-life.Done():
			return
		}
		reg.mu.Lock()
		if reg.state != ctlWaitActivation || reg.abort != abort {
			reg.mu.Unlock()
			return
		}
		reg.state = ctlTesting
		reg.mu.Unlock()
		// A callback below that calls runtime.Goexit: end the operation
		// and send a negative termination, as for a panic.
		owned := true
		defer func() {
			if owned {
				s.finishOperation(reqCtx, reg, false)
				s.sendTermination(reqCtx, life, reg, item, operVal, req, exitedControlError(req), true)
			}
		}()
		// PerformTest and WaitForExecution after operTm (IEC 61850-7-2
		// Figures 38 to 42): a failed test is a negative
		// TimeActivatedOperate termination.
		tctx, stop := context.WithCancel(reqCtx)
		stopAfter := context.AfterFunc(life, stop)
		err := s.performTests(tctx, reg, req, abort)
		stopAfter()
		stop()
		if err == nil && !s.enterExecuting(reg, abort) {
			err = newControlRefusal(req, "operate", AddCauseAbortionByCancel, errCancelledInTest)
		}
		if err != nil {
			owned = false
			s.finishOperation(reqCtx, reg, false)
			s.sendTermination(reqCtx, life, reg, item, operVal, req, err, true)
			return
		}
		if err := s.runOperate(reqCtx, reg, req); err != nil {
			owned = false
			s.finishOperation(reqCtx, reg, false)
			s.sendTermination(reqCtx, life, reg, item, operVal, req, err, true)
			return
		}
		owned = false
		s.runExecuteAndTerminate(reqCtx, life, reg, item, operVal, req, true)
	})
	if !started {
		s.finishOperation(ctx, reg, false)
	}
}

// zeroOperTm returns the Oper value for the CommandTermination of an
// immediate command: operTm, when present, all zero (IEC 61850-8-1 Table
// 82 note a, 20.10.2.2).
func zeroOperTm(oper *mms.Value) *mms.Value {
	if oper == nil {
		return nil
	}
	v := oper.Clone()
	members, ok := v.Structure()
	if ok && len(members) == 7 {
		if _, isTime := members[1].UTCTime(); isTime {
			m := slices.Clone(members)
			m[1] = mms.NewUTCTimeWithQuality(time.Unix(0, 0).UTC(), 0)
			return mms.NewStructure(m)
		}
	}
	return v
}

// sendCommandTermination runs OnExecute in the background and then sends
// the CommandTermination (IEC 61850-8-1 20.9) to the connection that
// operated an enhanced-security control: an InformationReport of the
// Oper attribute with the operated value, preceded by a LastApplError
// when execute fails (negative). The control stays in execution until
// execute returns.
//
// The send runs after the Write response, so it must not inherit the
// request's cancellation; it keeps the request's values, ends when the
// server is closed and is bounded by unsolicitedSendTimeout.
func (s *Server) sendCommandTermination(ctx context.Context, reg *controlRegistration, operItem string, oper *mms.Value, creq ControlRequest, timeActivated bool) {
	reqCtx := context.WithoutCancel(ctx)
	started := s.bg.start(func(life context.Context) {
		delay := time.NewTimer(commandTerminationDelay)
		defer delay.Stop()
		select {
		case <-delay.C:
		case <-life.Done():
			s.logger.Debug("iec61850: CommandTermination abandoned", "oper", reg.ld+"/"+operItem, "error", life.Err())
			s.finishOperation(reqCtx, reg, false)
			return
		}
		s.runExecuteAndTerminate(reqCtx, life, reg, operItem, oper, creq, timeActivated)
	})
	if !started {
		s.finishOperation(ctx, reg, false)
	}
}

// runExecuteAndTerminate runs OnExecute (bounded by operTimeout) and sends
// the termination, then ends the execution.
func (s *Server) runExecuteAndTerminate(reqCtx, life context.Context, reg *controlRegistration, operItem string, oper *mms.Value, creq ControlRequest, timeActivated bool) {
	var err error
	// OnExecute that calls runtime.Goexit: end the execution and send a
	// negative termination, as for a panic.
	finished := false
	defer func() {
		if !finished {
			s.finishOperation(reqCtx, reg, false)
			if reg.ctlModel.IsEnhanced() || timeActivated {
				s.sendTermination(reqCtx, life, reg, operItem, oper, creq, exitedControlError(creq), timeActivated)
			}
		}
	}()
	if execute := s.executeFn(reg, creq); execute != nil {
		execCtx, stop := context.WithCancel(reqCtx)
		if d := s.cfMillis(reg, "operTimeout"); d > 0 {
			execCtx, stop = context.WithTimeout(reqCtx, d)
		}
		stopAfter := context.AfterFunc(life, stop)
		err = callControlHandler(s.cb, execute, execCtx, creq)
		if err != nil && errors.Is(execCtx.Err(), context.DeadlineExceeded) && addCauseOf(err) == AddCauseUnknown {
			// IEC 61850-7-2 20.3.3: operTimeout passed, CmdTerm- with
			// AddCause time-limit-over.
			err = &ControlError{Ref: creq.Ref, Operation: "operate", AddCause: AddCauseTimeLimit, Wrapped: err}
		}
		stopAfter()
		stop()
	}
	// Leave execution first, so a client acting on the termination finds
	// the control free.
	finished = true
	s.finishOperation(reqCtx, reg, err == nil)
	if reg.ctlModel.IsEnhanced() || timeActivated {
		s.sendTermination(reqCtx, life, reg, operItem, oper, creq, err, timeActivated)
	}
}

// sendTermination sends a CommandTermination: positive (the Oper alone)
// when err is nil, else negative with the LastApplError first (IEC
// 61850-8-1 20.9.2.2, 20.9.2.3).
func (s *Server) sendTermination(reqCtx, life context.Context, reg *controlRegistration, operItem string, oper *mms.Value, creq ControlRequest, err error, timeActivated bool) {
	sc := mms.ServerConnFromContext(reqCtx)
	if sc == nil || oper == nil {
		return
	}
	domain := reg.ld
	operName := mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: mms.DomainID(domain), ItemID: mms.ItemID(operItem)}
	req := &mms.InformationReportRequest{Variables: []mms.ObjectName{operName}, Values: []*mms.Value{oper}}
	if err != nil {
		req = &mms.InformationReportRequest{
			Variables: []mms.ObjectName{{Scope: mms.ObjectScopeVMD, ItemID: "LastApplError"}, operName},
			Values:    []*mms.Value{lastApplErrorValue(domain+"/"+operItem, creq, addCauseOf(err), lastApplErrorCode(creq, err, timeActivated)), oper},
		}
		s.logger.Debug("iec61850: execute failed", "oper", domain+"/"+operItem, "error", err)
	}
	sendCtx, cancel := context.WithTimeout(reqCtx, unsolicitedSendTimeout)
	defer cancel()
	defer context.AfterFunc(life, cancel)()
	werr := sc.SendInformationReport(sendCtx, req)
	if s.sec != nil && s.sec.events != nil {
		e := SecurityEvent{Kind: SecurityCommandTermination, Service: ACSIOperate, Reference: creq.Ref, FC: FCCO, Err: err, WriteErr: werr}
		if timeActivated {
			e.Service = ACSITimeActivatedOperate
		}
		if err != nil {
			e.AddCause = addCauseOf(err)
		}
		s.sec.observe(reqCtx, e)
	}
	if werr != nil {
		s.logger.Debug("iec61850: CommandTermination send failed", "oper", domain+"/"+operItem, "error", werr)
		return
	}
	s.logger.Debug("iec61850: CommandTermination sent", "oper", domain+"/"+operItem)
}

// cancel is Cancel (IEC 61850-7-2 20.6, Table 47).
func (s *Server) cancel(ctx context.Context, reg *controlRegistration, req ControlRequest) error {
	sc := mms.ServerConnFromContext(ctx)
	now := time.Now()
	reg.mu.Lock()
	released := s.expireLocked(reg, now)
	switch reg.state {
	case ctlExecuting:
		// IEC 61850-7-2 Table 47 (WaitForChange, Cancel).
		reg.mu.Unlock()
		return newControlRefusal(req, "cancel", AddCauseCommandAlreadyExec, ErrCancelFailed)
	case ctlWaitActivation, ctlTesting, ctlReady, ctlSelecting:
		if reg.sel.conn != sc {
			reg.mu.Unlock()
			s.logger.Warn("iec61850: cancel denied: held by another client", "ref", req.Ref)
			return newControlRefusal(req, "cancel", AddCauseLockedByOtherClient, ErrCancelFailed)
		}
		if reg.state == ctlReady && !reg.sel.paramsMatch(req, false) {
			reg.mu.Unlock()
			s.logger.Warn("iec61850: cancel denied: parameters differ from SelectWithValue", "ref", req.Ref)
			return newControlRefusal(req, "cancel", AddCauseInconsistentParameters, ErrCancelFailed)
		}
	case ctlUnselected:
		// IEC 61850-7-2 Table 47: a Cancel without a selection is
		// answered positively (OnCancel decides).
	}
	state, gen := reg.state, reg.gen
	reg.mu.Unlock()
	s.afterRelease(ctx, reg, released)

	if err := s.authorizeControl(ctx, ACSICancel, req); err != nil {
		return err
	}
	if reg.handler.OnCancel != nil {
		if err := callControlHandler(s.cb, reg.handler.OnCancel, ctx, req); err != nil {
			return err
		}
	}

	reg.mu.Lock()
	if state != ctlUnselected && reg.state == ctlExecuting && reg.gen == gen {
		// The operation left its tests or its wait for operTm while
		// OnCancel ran: too late to cancel (Table 47, Operate).
		reg.mu.Unlock()
		return newControlRefusal(req, "cancel", AddCauseCommandAlreadyExec, ErrCancelFailed)
	}
	if state != ctlUnselected && reg.state == state && reg.gen == gen {
		if reg.abort != nil {
			close(reg.abort)
			reg.abort = nil
		}
		s.unselectLocked(reg)
	}
	reg.mu.Unlock()
	s.syncStSeld(ctx, reg)
	return nil
}

// maxOperDelay is the handler's MaxOperDelay, or the default.
func (reg *controlRegistration) maxOperDelay() time.Duration {
	if reg.handler.MaxOperDelay > 0 {
		return reg.handler.MaxOperDelay
	}
	return DefaultMaxOperDelay
}

// CancelTimeActivatedOperate ends the time activated operate of the
// control ldName/doRef that waits for its operTm, as a Cancel of the
// client that sent it would: the operate is not carried out, OnOperate
// is not called, no termination is sent, and the control returns to
// Unselected. It reports whether such an operate was waiting. A control
// that is not registered is an error wrapping [ErrNotFound].
//
// It lets the application end an activation the client that sent it
// does not cancel, for example before a planned outage.
func (s *Server) CancelTimeActivatedOperate(ldName, doRef string) (bool, error) {
	s.controlMu.RLock()
	reg := s.controls[ldName+"/"+doRef]
	s.controlMu.RUnlock()
	if reg == nil {
		return false, fmt.Errorf("iec61850: cancel time activated operate %s/%s: %w: no registered control", ldName, doRef, ErrNotFound)
	}
	reg.mu.Lock()
	if reg.state != ctlWaitActivation {
		reg.mu.Unlock()
		return false, nil
	}
	if reg.abort != nil {
		// Ends the goroutine that waits for operTm.
		close(reg.abort)
		reg.abort = nil
	}
	s.unselectLocked(reg)
	reg.mu.Unlock()
	s.logger.Info("iec61850: time activated operate cancelled by the application", "ld", ldName, "do", doRef)
	s.syncStSeld(context.Background(), reg)
	return true, nil
}

// --- defaults ------------------------------------------------------------

// findDO returns the data object of a control in the model.
func (s *Server) findDO(reg *controlRegistration) *servermodel.DataObject {
	return s.modelDO(reg.ld, reg.ln, reg.doPath)
}

// modelDO returns the data object doPath ($-separated) of LN lnName in
// LD ldName; nil when the model has none.
func (s *Server) modelDO(ldName, lnName, doPath string) *servermodel.DataObject {
	if s.model == nil {
		return nil
	}
	for i := range s.model.LogicalDevices {
		ld := &s.model.LogicalDevices[i]
		if ld.Name != ldName {
			continue
		}
		for j := range ld.LogicalNodes {
			ln := &ld.LogicalNodes[j]
			if ln.Name != lnName {
				continue
			}
			dos := ln.DataObjects
			var found *servermodel.DataObject
			for _, name := range strings.Split(doPath, "$") {
				found = nil
				for k := range dos {
					if dos[k].Name == name {
						found = &dos[k]
						break
					}
				}
				if found == nil {
					return nil
				}
				dos = found.Children
			}
			return found
		}
	}
	return nil
}

// findAttr returns the attribute name with FC fc of a control's DO.
func (s *Server) findAttr(reg *controlRegistration, fc, name string) *servermodel.DataAttribute {
	do := s.findDO(reg)
	if do == nil {
		return nil
	}
	for i := range do.Attributes {
		if do.Attributes[i].FC == fc && do.Attributes[i].Name == name {
			return &do.Attributes[i]
		}
	}
	return nil
}

// hasST reports whether a control's DO has the ST attribute name.
func (s *Server) hasST(reg *controlRegistration, name string) bool {
	return s.findAttr(reg, "ST", name) != nil
}

// defaultOperate is the operate without OnOperate: ctlVal into
// $ST$..$stVal when it fits stVal's type (IEC 61850-7-3: for a DPC,
// ctlVal BOOLEAN maps to stVal Dbpos on 10 / off 01), with t, and origin
// and ctlNum when the DO has them (7-3 status mirrors of the control).
// With a ProcessResponse TravelTime a DPC's stVal is intermediate-state
// (00) until completeTravel writes the end position; the operation
// counter counts the operation when the end position is written. A
// ctlVal of another type (APC, BSC, INC with a different stVal) is not
// written; such controls need an OnOperate.
func (s *Server) defaultOperate(ctx context.Context, reg *controlRegistration, req ControlRequest) {
	if req.CtlVal == nil || s.store == nil {
		return
	}
	stKey := func(name string) string { return servermodel.StoreKey(reg.ld, reg.ln+"$ST$"+reg.doPath+"$"+name) }
	val := req.CtlVal
	travel := s.travels(reg, req)
	st := s.findAttr(reg, "ST", "stVal")
	if st != nil {
		ts, ok := servermodel.BTypeSpec(st.BType)
		if b, isBool := val.Bool(); isBool && st.BType == "Dbpos" {
			bits := dbposBits(b)
			if travel {
				bits = 0x00 // intermediate-state while the device moves
			}
			val = mms.NewBitStringWithLength([]byte{bits}, 2)
		} else if !ok || servermodel.CheckWriteValue(val, ts) != nil {
			s.logger.Debug("iec61850: default operate: ctlVal does not fit stVal; use OnOperate", "ref", req.Ref)
			return
		}
	} else if s.model != nil && s.findDO(reg) != nil {
		// The DO has no stVal (APC, BAC): nothing to mirror.
		return
	}
	s.controlSetValue(ctx, stKey("stVal"), val)
	if s.hasST(reg, "t") {
		s.controlSetValue(ctx, stKey("t"), stampUTC(s.engineClock()))
	}
	if s.hasST(reg, "ctlNum") {
		s.controlSetValue(ctx, stKey("ctlNum"), mms.NewUnsigned(uint64(req.CtlNum)))
	}
	if s.hasST(reg, "origin") {
		s.controlSetValue(ctx, stKey("origin$orCat"), mms.NewInteger(int64(req.Origin.OrCat)))
		s.controlSetValue(ctx, stKey("origin$orIdent"), mms.NewOctetString(req.Origin.OrIdent))
	}
	if !travel {
		s.countOperation(ctx, reg)
	}
}

// --- decoding --------------------------------------------------------------

// decodeCtlNum decodes the ctlNum member of an Oper/SBOw/Cancel
// structure: INT8U (IEC 61850-7-2 clause 20, IEC 61850-8-1 Table 85). A
// value of another type or above 255 is malformed and refused, instead
// of being truncated, which could otherwise correlate with an unrelated
// Select.
func decodeCtlNum(v *mms.Value) (uint8, error) {
	if v.Type() != mms.ValueTypeUnsigned {
		return 0, fmt.Errorf("ctlNum: expected unsigned, got %s", v.Type())
	}
	n, _ := v.Uint64()
	if n > math.MaxUint8 {
		return 0, fmt.Errorf("ctlNum %d exceeds INT8U", n)
	}
	return uint8(n), nil
}

// decodeOrigin decodes Origin { orCat ENUMERATED, orIdent OCTET STRING
// (SIZE(0..64)) } (IEC 61850-7-3, IEC 61850-8-1).
func decodeOrigin(v *mms.Value) (Origin, error) {
	m, ok := v.Structure()
	if !ok || len(m) != 2 {
		return Origin{}, fmt.Errorf("origin: expected structure {orCat, orIdent}, got %s", v.Type())
	}
	cat, ok := m[0].Int64()
	if !ok || m[0].Type() != mms.ValueTypeInteger || cat < math.MinInt32 || cat > math.MaxInt32 {
		return Origin{}, fmt.Errorf("origin: orCat: expected integer, got %s", m[0].Type())
	}
	ident, ok := m[1].OctetString()
	if !ok || len(ident) > 64 {
		return Origin{}, fmt.Errorf("origin: orIdent: expected octet string of at most 64 octets")
	}
	return Origin{OrCat: OrCat(cat), OrIdent: ident}, nil
}

// decodeControlRequest decodes an Oper/SBOw (IEC 61850-8-1 Tables 85, 90:
// ctlVal, [operTm], origin, ctlNum, T, Test, Check) or Cancel (Table 88:
// ctlVal, [operTm], origin, ctlNum, T, Test) structure. The layout is
// checked strictly (SRV-02): a member count other than these, or a member
// of another type, is an error (type-inconsistent).
func decodeControlRequest(ref, operation string, val *mms.Value) (ControlRequest, error) {
	req := ControlRequest{Ref: ref, Operation: operation}
	members, ok := val.Structure()
	if !ok {
		return ControlRequest{}, fmt.Errorf("expected structure, got %s", val.Type())
	}

	base := 6 // Oper, SBOw
	switch operation {
	case "Oper":
		req.Operation = "operate"
	case "SBOw":
		req.Operation = "select"
	case "Cancel":
		req.Operation = "cancel"
		base = 5
	default:
		return ControlRequest{}, fmt.Errorf("unknown control service %q", operation)
	}
	// operTm is the second member when present; it is told apart from
	// origin (a structure) by its type, so a Cancel that also carries a
	// Check (a model reusing the Oper type for Cancel, common in SCL
	// files) decodes too. The Check of a Cancel is ignored: Table 88 has
	// none.
	withOperTm := false
	if len(members) > 1 {
		_, withOperTm = members[1].UTCTime()
	}
	want := base
	if withOperTm {
		want++
	}
	cancelCheck := false
	if operation == "Cancel" && len(members) == want+1 {
		if _, ok := members[want].BitString(); ok {
			cancelCheck = true
		}
	}
	if len(members) != want && !cancelCheck {
		return req, fmt.Errorf("%s structure: need %d members, got %d", operation, want, len(members))
	}
	req.CtlVal = members[0]
	i := 1
	if withOperTm {
		t, _ := members[1].UTCTime()
		// operTm all zero is an immediate command (IEC 61850-8-1
		// 20.10.2.2).
		if t.Unix() != 0 || t.Nanosecond() != 0 {
			req.OperTm = t
		}
		i = 2
	}
	origin, err := decodeOrigin(members[i])
	if err != nil {
		return req, err
	}
	req.Origin = origin
	if req.CtlNum, err = decodeCtlNum(members[i+1]); err != nil {
		return req, err
	}
	if _, ok := members[i+2].UTCTime(); !ok {
		return req, fmt.Errorf("%s: T: expected UtcTime, got %s", operation, members[i+2].Type())
	}
	test, ok := members[i+3].Bool()
	if !ok {
		return req, fmt.Errorf("%s: Test: expected boolean, got %s", operation, members[i+3].Type())
	}
	req.Test = test
	if operation != "Cancel" {
		bits, ok := members[i+4].BitString()
		if !ok {
			return req, fmt.Errorf("%s: Check: expected bit-string, got %s", operation, members[i+4].Type())
		}
		if len(bits) > 0 {
			req.Check = checkFromMMS(bits[0])
		}
	}
	return req, nil
}

// installSBONormalReadHandler overrides the Read function of the SBO[CO]
// variable for a SBO-normal controllable data object. When a client reads
// SBO[CO], this handler processes the select (IEC 61850-8-1 20.5.4): the
// selection is granted when the control is unselected and OnSelect
// accepts, and the read returns the control object reference; otherwise
// an empty string (20.5.5).
//
// The returned reference is <LD>/<LN>$CO$<DO>, as libiec61850 servers
// return it (IEC 61850-8-1 Table 84 writes <CO_CtrlObjectRef>$SBO; the
// peers, which clients compare with, win). Before v1.17.0 it was the
// ACSI form LD/LN.DO.
//
// It is called with controlMu held: it returns the line to log once
// controlMu is released, or nil.
func (s *Server) installSBONormalReadHandler(ldName, doRef string, reg *controlRegistration) (logLine func()) {
	if s.mms == nil {
		return nil // unit-test stub servers have no underlying MMS server
	}
	before, after, ok := strings.Cut(doRef, ".")
	if !ok {
		return func() { s.logger.Warn("iec61850: installSBOReadHandler: invalid doRef", "doRef", doRef) }
	}
	lnName := before
	doPath := strings.ReplaceAll(after, ".", "$")
	sboItemID := lnName + "$CO$" + doPath + "$SBO"
	ctlRef := ldName + "/" + lnName + "$CO$" + doPath

	readFn := func(ctx context.Context) (*mms.Value, error) {
		if s.selectNormal(ctx, reg) {
			return mms.NewVisibleString(ctlRef), nil
		}
		return mms.NewVisibleString(""), nil
	}

	if err := s.mms.SetVariableRead(ldName, sboItemID, s.cb.read(ldName, sboItemID, readFn)); err != nil {
		return func() {
			s.logger.Warn("iec61850: installSBOReadHandler: variable not found",
				"domain", ldName, "itemID", sboItemID, "err", err)
		}
	}
	return nil
}

// controlSetValue is SetValue for the control model's own writes; it
// does nothing once Close stopped the controls, so no write of a timer or
// a returning Serve races with Close.
func (s *Server) controlSetValue(ctx context.Context, key string, val *mms.Value) {
	s.controlLife.RLock()
	defer s.controlLife.RUnlock()
	if !s.controlClosed {
		s.SetValue(ctx, key, val)
	}
}

// stopControls stops the deselect timers (Server.Close).
func (s *Server) stopControls() {
	s.controlLife.Lock()
	s.controlClosed = true
	s.controlLife.Unlock()
	s.controlMu.RLock()
	defer s.controlMu.RUnlock()
	for _, reg := range s.controls {
		reg.mu.Lock()
		reg.gen++
		if reg.timer != nil {
			reg.timer.Stop()
			reg.timer = nil
		}
		reg.mu.Unlock()
	}
}

// releaseLostSelections releases the selections of associations that
// ended (IEC 61850-7-2 Table 47: association loss returns a selected
// control to Unselected) and aborts their time activated operates that
// still wait for operTm.
func (s *Server) releaseLostSelections() {
	s.controlMu.RLock()
	regs := make([]*controlRegistration, 0, len(s.controls))
	for _, reg := range s.controls {
		regs = append(regs, reg)
	}
	s.controlMu.RUnlock()
	for _, reg := range regs {
		reg.mu.Lock()
		lost := s.releaseLostLocked(reg)
		reg.mu.Unlock()
		if lost {
			s.syncStSeld(context.Background(), reg)
		}
	}
}

// pathWithoutSuffix returns a new slice with the last element removed
// if it equals suffix. The returned slice never aliases the input.
func pathWithoutSuffix(path []string, suffix string) []string {
	n := len(path)
	if n > 0 && path[n-1] == suffix {
		n--
	}
	out := make([]string, n)
	copy(out, path[:n])
	return out
}

// joinDotPath joins path components with ".".
func joinDotPath(parts []string) string {
	return strings.Join(parts, ".")
}

// controlStoreKey derives a ValueStore key for a controllable DO's
// stVal from its control reference (e.g. "LD1/LLN0.SPCSO1" →
// "LD1/LLN0$ST$SPCSO1$stVal"). Returns empty if the format is
// unrecognized.
func (s *Server) controlStoreKey(ref string) string {
	ldName, doRef, ok := strings.Cut(ref, "/")
	if !ok {
		return ""
	}
	lnName, do, ok := strings.Cut(doRef, ".")
	if !ok {
		return ""
	}
	return servermodel.StoreKey(ldName, lnName+"$ST$"+strings.ReplaceAll(do, ".", "$")+"$stVal")
}

// isConnActive reports whether conn is still in the set of active MMS connections.
func (s *Server) isConnActive(conn *mms.ServerConn) bool {
	if conn == nil || s.mms == nil {
		return false
	}
	return slices.Contains(s.mms.Connections(), conn)
}

// mmsValuesEqual reports whether a and b are both nil, or have the same
// type and the same content ([mms.Value.Equal]: the bits of a bit string,
// the octets of an octet string, every member of a structure). Used for
// ctlVal matching in SBOw.
func mmsValuesEqual(a, b *mms.Value) bool {
	return a.Equal(b)
}
