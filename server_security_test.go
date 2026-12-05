// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-mms"
	"github.com/otfabric/go-mms/transport/iso"

	"github.com/otfabric/go-iec61850/scl"
)

// secRecorder records the Authorizer's requests and the SecurityEvents.
type secRecorder struct {
	mu     sync.Mutex
	reqs   []AuthorizationRequest
	events []SecurityEvent
}

func (r *secRecorder) request(req AuthorizationRequest) {
	r.mu.Lock()
	r.reqs = append(r.reqs, req)
	r.mu.Unlock()
}

func (r *secRecorder) event(e SecurityEvent) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *secRecorder) snapshot() ([]AuthorizationRequest, []SecurityEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.reqs), slices.Clone(r.events)
}

func (r *secRecorder) eventsOf(kind SecurityEventKind) []SecurityEvent {
	_, evs := r.snapshot()
	var out []SecurityEvent
	for _, e := range evs {
		if e.Kind == kind {
			out = append(out, e)
		}
	}
	return out
}

var errPolicy = errors.New("test policy: refused")

// flushObs waits until the observer calls of srv queued so far have been
// made: SecurityEvents are delivered on the associations' lanes.
func flushObs(t *testing.T, srv *Server) {
	t.Helper()
	if err := srv.FlushObservations(waitCtx(t)); err != nil {
		t.Fatal(err)
	}
}

// secPair serves srv on a new loopback association and returns the
// IEC 61850 client and its MMS client.
func secPair(t *testing.T, srv *Server) (*Client, *mms.Client) {
	t.Helper()
	sctx, cancel := context.WithCancel(context.Background())
	clientT, serverT := loopbackPair(t)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve(sctx, serverT)
	}()
	mc, err := mms.NewClient(context.Background(), clientT, mms.DialOptions{})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	c, err := NewClient(mc, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = mc.Abort(context.Background())
		cancel()
		<-served
	})
	return c, mc
}

// secControlServer serves the spec control model with a control of
// every control model: SPCSO1 direct with enhanced security, SPCSO2 SBO
// with normal security, SPCSO3 SBO with enhanced security, DPCSO1 direct
// with normal security and SPCTm (an Oper with operTm) direct with
// normal security, each with handler.
func secControlServer(t *testing.T, opts ServerOptions, handler ControlHandler) *Server {
	t.Helper()
	model, err := NewServerModelFromSCL(specControlSCL(t, specCF{}), "InteropIED", "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(model, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	for _, c := range []struct {
		do string
		m  CtlModel
	}{{"GGIO1.SPCSO1", CtlModelDirectEnhanced}, {"GGIO1.SPCSO2", CtlModelSBONormal}, {"GGIO1.SPCSO3", CtlModelSBOEnhanced}, {"GGIO1.DPCSO1", CtlModelDirectNormal}, {"GGIO1.SPCTm", CtlModelDirectNormal}} {
		if err := srv.RegisterControl(ctlLD, c.do, c.m, handler); err != nil {
			t.Fatal(err)
		}
	}
	return srv
}

// countingHandler is a ControlHandler whose callbacks count their calls.
func countingHandler(n *atomic.Int64) ControlHandler {
	f := func(context.Context, ControlRequest) error { n.Add(1); return nil }
	return ControlHandler{OnSelect: f, OnOperate: f, OnCancel: f, OnExecute: f, CheckInterlock: f, CheckSynchro: f}
}

func ctlState(srv *Server, ref string) controlState {
	srv.controlMu.RLock()
	reg := srv.controls[ref]
	srv.controlMu.RUnlock()
	reg.mu.Lock()
	defer reg.mu.Unlock()
	return reg.state
}

// The refuse-all sweep over every control service and control model: no
// handler is called, no state changes, every refusal carries AddCause
// no-access-authority and object-access-denied (IEC 61850-8-1 20.11,
// Table 87); a refused Select reads back no selection.
func TestAuthorizer_ControlRefuseAll(t *testing.T) {
	rec := &secRecorder{}
	var calls atomic.Int64
	srv := secControlServer(t, ServerOptions{
		Authorize: func(_ context.Context, req AuthorizationRequest) error {
			if req.Service == ACSIGetDataDefinition {
				return nil // the client learns the control's structure
			}
			rec.request(req)
			return errPolicy
		},
		SecurityEvents: rec.event,
	}, countingHandler(&calls))
	c, _ := secPair(t, srv)
	ctx := waitCtx(t)
	direct, sbo, sbow := mustParseRef(t, ctlDirect), mustParseRef(t, ctlSBO), mustParseRef(t, ctlSBOw)
	dpc, tm := mustParseRef(t, ctlDPC), mustParseRef(t, ctlTm)
	before := srv.store.Get(ctlLD + "/GGIO1$ST$SPCSO1$stVal")

	refusal(t, "Operate direct-enhanced", c.Operate(ctx, direct, boolParams(1)), AddCauseNoAccessAuthority, mms.DataAccessErrorObjectAccessDenied)
	refusal(t, "Operate direct-normal", c.Operate(ctx, dpc, boolParams(1)), AddCauseNoAccessAuthority, mms.DataAccessErrorObjectAccessDenied)
	tao := boolParams(2)
	tao.OperTm = time.Now().Add(time.Hour)
	refusal(t, "TimeActivatedOperate", c.Operate(ctx, tm, tao), AddCauseNoAccessAuthority, mms.DataAccessErrorObjectAccessDenied)
	refusal(t, "SelectWithValue", c.SelectWithValue(ctx, sbow, boolParams(3)), AddCauseNoAccessAuthority, mms.DataAccessErrorObjectAccessDenied)
	refusal(t, "Cancel", c.Cancel(ctx, sbow, cancelParams(3)), AddCauseNoAccessAuthority, mms.DataAccessErrorObjectAccessDenied)
	if sel, err := c.Select(ctx, sbo); err == nil || sel != "" {
		t.Errorf("Select = %q, %v; want a refusal", sel, err)
	}
	// Operate of SBO controls without a selection is refused by the
	// control model before the Authorizer is asked.
	refusal(t, "Operate SBO", c.Operate(ctx, sbow, boolParams(4)), AddCauseObjectNotSelected, mms.DataAccessErrorObjectAccessDenied)

	if n := calls.Load(); n != 0 {
		t.Errorf("handler calls = %d, want 0", n)
	}
	for _, ref := range []string{ctlDirect, ctlSBO, ctlSBOw, ctlDPC, ctlTm} {
		if st := ctlState(srv, ref); st != ctlUnselected {
			t.Errorf("%s state = %v, want unselected", ref, st)
		}
	}
	if after := srv.store.Get(ctlLD + "/GGIO1$ST$SPCSO1$stVal"); !mmsValuesEqual(before, after) {
		t.Errorf("stVal changed: %v -> %v", before, after)
	}

	flushObs(t, srv)
	reqs, _ := rec.snapshot()
	var svcs []ACSIService
	for _, r := range reqs {
		svcs = append(svcs, r.Service)
		if r.FC != FCCO || r.Control == nil || r.Conn == nil || r.MMS != nil {
			t.Errorf("control request %+v: want FC CO, Control, Conn, no MMS", r)
		}
	}
	want := []ACSIService{ACSIOperate, ACSIOperate, ACSITimeActivatedOperate, ACSISelectWithValue, ACSICancel, ACSISelect}
	if !slices.Equal(svcs, want) {
		t.Errorf("services asked = %v, want %v", svcs, want)
	}
	ctl := rec.eventsOf(SecurityControl)
	if len(ctl) != 7 {
		t.Fatalf("control events = %d, want 7", len(ctl))
	}
	for _, e := range ctl[:6] {
		if e.AddCause != AddCauseNoAccessAuthority || !errors.Is(e.Err, errPolicy) || e.AssociationID == 0 || !e.HasInvokeID {
			t.Errorf("control event %+v: want no-access-authority, the policy error and keys", e)
		}
	}
	if ctl[6].AddCause != AddCauseObjectNotSelected {
		t.Errorf("last control event AddCause = %v", ctl[6].AddCause)
	}
	n := 0
	for _, e := range rec.eventsOf(SecurityDecision) {
		if e.FC == FCCO && errors.Is(e.Err, errPolicy) {
			n++
		}
	}
	if n != len(want) {
		t.Errorf("control decision events = %d, want %d", n, len(want))
	}
	if n := len(rec.eventsOf(SecurityCommandTermination)); n != 0 {
		t.Errorf("terminations = %d, want 0", n)
	}
}

// An allowed control service is carried out; the request describes it
// with the claimed origin, the association and the invokeID, and the
// events join on AssociationID and InvokeID. A positive termination is
// reported after it was written.
func TestAuthorizer_ControlAllowed(t *testing.T) {
	rec := &secRecorder{}
	var calls atomic.Int64
	srv := secControlServer(t, ServerOptions{
		Authorize: func(_ context.Context, req AuthorizationRequest) error {
			if req.Control != nil {
				rec.request(req)
			}
			return nil
		},
		SecurityEvents: rec.event,
	}, countingHandler(&calls))
	c, _ := secPair(t, srv)
	ctx := waitCtx(t)
	ref := mustParseRef(t, ctlSBOw)
	p := boolParams(7)
	p.Origin = &Origin{OrCat: OrCatStationControl, OrIdent: []byte("op1")}
	if err := c.SelectWithValue(ctx, ref, p); err != nil {
		t.Fatal(err)
	}
	term, err := c.OperateWait(ctx, ref, p)
	if err != nil || !term.Positive() {
		t.Fatalf("OperateWait = %+v, %v", term, err)
	}
	flushObs(t, srv)
	reqs, _ := rec.snapshot()
	if len(reqs) != 2 || reqs[1].Service != ACSIOperate || reqs[1].Reference != ctlSBOw {
		t.Fatalf("requests = %+v", reqs)
	}
	r := reqs[1]
	if r.Control.Origin.OrCat != OrCatStationControl || string(r.Control.Origin.OrIdent) != "op1" || r.Control.CtlNum != 7 || r.InvokeID == 0 {
		t.Errorf("request = %+v, control %+v", r, r.Control)
	}
	var term1 []SecurityEvent
	waitFor(t, func() bool { term1 = rec.eventsOf(SecurityCommandTermination); return len(term1) == 1 })
	te := term1[0]
	if te.Err != nil || te.WriteErr != nil || te.AssociationID != r.Conn.ID() || te.InvokeID != r.InvokeID || te.Service != ACSIOperate {
		t.Errorf("termination event = %+v, want positive, written, keyed to %d/%d", te, r.Conn.ID(), r.InvokeID)
	}
	for _, e := range rec.eventsOf(SecurityControl) {
		if e.Err != nil || e.AssociationID != r.Conn.ID() {
			t.Errorf("control event %+v", e)
		}
	}
}

// A decision that names its own AddCause and DataAccessError is answered
// with them.
func TestAuthorizer_ControlRefusalForms(t *testing.T) {
	srv := secControlServer(t, ServerOptions{
		Authorize: func(_ context.Context, req AuthorizationRequest) error {
			if req.Service == ACSIOperate {
				return &ControlError{AddCause: AddCauseBlockedByMode, Wrapped: asWriteError(errPolicy, mms.DataAccessErrorTemporarilyUnavailable)}
			}
			return &ControlError{Ref: "x", Operation: "y", AddCause: AddCauseBlocked}
		},
	}, ControlHandler{})
	c, _ := secPair(t, srv)
	ctx := waitCtx(t)
	refusal(t, "Operate", c.Operate(ctx, mustParseRef(t, ctlDirect), boolParams(1)), AddCauseBlockedByMode, mms.DataAccessErrorTemporarilyUnavailable)
	refusal(t, "SBOw", c.SelectWithValue(ctx, mustParseRef(t, ctlSBOw), boolParams(1)), AddCauseBlocked, mms.DataAccessErrorObjectAccessDenied)
}

// A decision that panics refuses and is counted; one that calls
// runtime.Goexit ends the association, and the control is free for the
// next one; one that allows after the association ended or the server
// closed refuses with ErrDecisionEnded.
func TestAuthorizer_FailureNeverGrants(t *testing.T) {
	var mode atomic.Int32 // 0 allow, 1 panic, 2 Goexit, 3 block
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	rec := &secRecorder{}
	var calls atomic.Int64
	srv := secControlServer(t, ServerOptions{
		Authorize: func(_ context.Context, req AuthorizationRequest) error {
			if req.Control == nil {
				return nil
			}
			switch mode.Load() {
			case 1:
				panic("authorizer")
			case 2:
				runtime.Goexit()
			case 3:
				entered <- struct{}{}
				<-release
			}
			return nil
		},
		SecurityEvents: rec.event,
	}, countingHandler(&calls))
	ref := mustParseRef(t, ctlDirect)

	mode.Store(1)
	c, _ := secPair(t, srv)
	ctx := waitCtx(t)
	refusal(t, "panicking decision", c.Operate(ctx, ref, boolParams(1)), AddCauseNoAccessAuthority, mms.DataAccessErrorObjectAccessDenied)
	if got := srv.Stats().CallbacksRecovered; got != 1 {
		t.Errorf("CallbacksRecovered = %d, want 1", got)
	}

	mode.Store(2)
	g, _ := secPair(t, srv)
	if err := g.Operate(ctx, ref, boolParams(2)); err == nil {
		t.Fatal("Operate with a Goexit decision succeeded")
	}
	if st := ctlState(srv, ctlDirect); st != ctlUnselected {
		t.Errorf("state after Goexit = %v, want unselected", st)
	}

	mode.Store(3)
	b, _ := secPair(t, srv)
	done := make(chan error, 1)
	go func() { done <- b.Operate(ctx, ref, boolParams(3)) }()
	<-entered
	srv.Close() // ends the decision's grant: the late allow refuses
	close(release)
	err := <-done
	var ce *ControlError
	if !errors.As(err, &ce) || ce.AddCause != AddCauseNoAccessAuthority {
		t.Errorf("late allow = %v, want a refusal", err)
	}
	if n := calls.Load(); n != 0 {
		t.Errorf("handler calls = %d, want 0", n)
	}
	flushObs(t, srv)
	var late bool
	for _, e := range rec.eventsOf(SecurityDecision) {
		late = late || errors.Is(e.Err, ErrDecisionEnded)
	}
	if !late {
		t.Error("no decision event with ErrDecisionEnded")
	}
}

// A decision allowed after the request's context ended refuses.
func TestServerSecurity_DecideAfterContext(t *testing.T) {
	sec := &serverSecurity{authorize: func(context.Context, AuthorizationRequest) error { return nil }, logger: discardLogger()}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := sec.decide(ctx, AuthorizationRequest{}); !errors.Is(err, ErrDecisionEnded) {
		t.Errorf("decide after the context = %v, want ErrDecisionEnded", err)
	}
	if err := (*serverSecurity)(nil).decide(ctx, AuthorizationRequest{}); err != nil {
		t.Errorf("nil decide = %v", err)
	}
}

// demoServer serves the demo IED: every FC, a URCB, an LCB, a GoCB, an
// MSVCB and setting groups.
func demoServer(t *testing.T, opts ServerOptions) *Server {
	t.Helper()
	doc, err := scl.ParseFile("examples/internal/demoied/demo.icd")
	if err != nil {
		t.Fatal(err)
	}
	model, err := NewServerModelFromSCL(doc, "DemoIED", "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(model, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	srv.EnableReports()
	srv.EnableJournals()
	srv.EnableSettingGroups(SettingGroupHandler{})
	return srv
}

// mutated returns a value that differs from v where it is a scalar the
// sweep can change, and v otherwise.
func mutated(v *mms.Value) *mms.Value {
	if b, ok := v.Bool(); ok {
		return mms.NewBoolean(!b)
	}
	if i, ok := v.Int64(); ok && v.Type() == mms.ValueTypeInteger {
		return mms.NewInteger(i + 1)
	}
	if u, ok := v.Uint64(); ok && v.Type() == mms.ValueTypeUnsigned {
		return mms.NewUnsigned(u + 1)
	}
	return v
}

// The refuse-all sweep over every variable the server serves, read and
// written: each is refused with object-access-denied, asked once with
// the ACSI service of its FC, and nothing changes.
func TestAuthorizer_VariableRefuseAll(t *testing.T) {
	var refuse atomic.Bool
	rec := &secRecorder{}
	srv := demoServer(t, ServerOptions{
		Authorize: func(_ context.Context, req AuthorizationRequest) error {
			if !refuse.Load() || req.MMSService == mms.ServiceGetNameList {
				return nil
			}
			rec.request(req)
			return errPolicy
		},
	})
	_, mc := secPair(t, srv)
	ctx := waitCtx(t)
	domains, err := mc.GetNameListAll(ctx, mms.NameListRequest{ObjectClass: mms.ObjectClassDomain})
	if err != nil || len(domains) == 0 {
		t.Fatalf("domains = %v, %v", domains, err)
	}
	type variable struct {
		name mms.ObjectName
		val  *mms.Value
	}
	var vars []variable
	for _, d := range domains {
		items, err := mc.GetNameListAll(ctx, mms.NameListRequest{ObjectClass: mms.ObjectClassNamedVariable, Scope: mms.ObjectScopeDomain, DomainID: mms.DomainID(d)})
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range items {
			res, err := mc.Read(ctx, mms.ReadRequest{DomainID: mms.DomainID(d), ItemID: mms.ItemID(it)})
			if err != nil {
				continue // refused by the model itself (FC SE without an edit group)
			}
			vars = append(vars, variable{mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: mms.DomainID(d), ItemID: mms.ItemID(it)}, res.Value})
		}
	}
	if len(vars) < 100 {
		t.Fatalf("only %d variables", len(vars))
	}

	refuse.Store(true)
	for _, v := range vars {
		if _, err := mc.Read(ctx, mms.ReadRequest{DomainID: v.name.Domain, ItemID: v.name.ItemID}); dataAccessCode(err) != mms.DataAccessErrorObjectAccessDenied {
			t.Errorf("read %s = %v, want object-access-denied", v.name.ItemID, err)
		}
		if _, err := mc.Write(ctx, mms.WriteRequest{DomainID: v.name.Domain, ItemID: v.name.ItemID, Value: mutated(v.val)}); dataAccessCode(err) != mms.DataAccessErrorObjectAccessDenied {
			t.Errorf("write %s = %v, want object-access-denied", v.name.ItemID, err)
		}
	}
	flushObs(t, srv)
	reqs, _ := rec.snapshot()
	seen := map[ACSIService]bool{}
	fcs := map[FunctionalConstraint]bool{}
	reads := 0
	for _, r := range reqs {
		seen[r.Service] = true
		fcs[r.FC] = true
		if r.MMSService == mms.ServiceRead {
			reads++
		}
		if r.Conn == nil || r.MMS != nil || r.Reference == "" {
			t.Errorf("request %+v: want Conn, a reference and no MMS", r)
		}
	}
	if reads != len(vars) {
		t.Errorf("reads asked = %d, want one per variable (%d)", reads, len(vars))
	}
	for _, svc := range []ACSIService{ACSIGetDataValues, ACSISetDataValues, ACSIGetURCBValues, ACSISetURCBValues,
		ACSIGetLCBValues, ACSISetLCBValues, ACSIGetGoCBValues, ACSIGetMSVCBValues, ACSIGetSGCBValues,
		ACSISelectActiveSG, ACSISelectEditSG, ACSIConfirmEditSGValues, ACSIGetEditSGValue} {
		if !seen[svc] {
			t.Errorf("service %v not asked", svc)
		}
	}
	for _, fc := range []FunctionalConstraint{FCST, FCMX, FCCF, FCSP, FCSG, FCCO, FCRP, FCLG, FCGO, FCMS, ""} {
		if !fcs[fc] {
			t.Errorf("FC %q not asked", fc)
		}
	}

	refuse.Store(false)
	for _, v := range vars {
		res, err := mc.Read(ctx, mms.ReadRequest{DomainID: v.name.Domain, ItemID: v.name.ItemID})
		if err != nil || !mmsValuesEqual(res.Value, v.val) {
			t.Errorf("%s after the sweep = %v, %v; want %v", v.name.ItemID, res, err, v.val)
		}
	}
}

// Every other confirmed MMS request is asked in ACSI terms after the
// MMS Authorizer of ServerOptions.MMS, and refused with a ServiceError
// object-access-denied (or a DataAccessError for a data set Read or
// Write), with no effect.
func TestAuthorizer_MMSRequestsRefuseAll(t *testing.T) {
	var refuse atomic.Bool
	rec := &secRecorder{}
	var mmsAsked atomic.Int64
	fp := newMemFileProvider()
	fp.addFile("a.cfg", []byte("x"), time.Now())
	srv := demoServer(t, ServerOptions{
		FileProvider: fp,
		Identity:     &ServerIdentity{Vendor: "v"},
		MMS: mms.ServerOptions{Authorize: func(context.Context, mms.AuthorizationRequest) error {
			mmsAsked.Add(1)
			return nil
		}},
		Authorize: func(_ context.Context, req AuthorizationRequest) error {
			if !refuse.Load() {
				return nil
			}
			rec.request(req)
			return errPolicy
		},
	})
	_, mc := secPair(t, srv)
	ctx := waitCtx(t)
	const ld = "DemoIEDLD1"
	nvl := mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: ld, ItemID: "LLN0$dsAll"}
	refuse.Store(true)

	serviceRefused := func(what string, err error) {
		t.Helper()
		var se *mms.ServiceError
		if !errors.As(err, &se) || se.Class != mms.ErrorClassAccess || se.Code != 3 {
			t.Errorf("%s = %v, want ServiceError access/object-access-denied", what, err)
		}
	}
	_, err := mc.GetNameList(ctx, mms.NameListRequest{ObjectClass: mms.ObjectClassDomain})
	serviceRefused("GetServerDirectory", err)
	_, err = mc.GetNameList(ctx, mms.NameListRequest{ObjectClass: mms.ObjectClassNamedVariable, Scope: mms.ObjectScopeDomain, DomainID: ld})
	serviceRefused("GetLogicalDeviceDirectory", err)
	_, err = mc.GetNameList(ctx, mms.NameListRequest{ObjectClass: mms.ObjectClassNamedVariableList, Scope: mms.ObjectScopeDomain, DomainID: ld})
	serviceRefused("GetLogicalNodeDirectory", err)
	_, err = mc.GetVariableAccessAttributes(ctx, mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: ld, ItemID: "LLN0"})
	serviceRefused("GetDataDefinition", err)
	err = mc.DefineNamedVariableList(ctx, mms.DefineNamedVariableListRequest{
		ListName:  mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: ld, ItemID: "LLN0$dsNew"},
		Variables: []mms.VariableSpec{{Name: mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: ld, ItemID: "LLN0$ST$Mod$stVal"}}},
	})
	serviceRefused("CreateDataSet", err)
	_, err = mc.GetNamedVariableListAttributes(ctx, nvl)
	serviceRefused("GetDataSetDirectory", err)
	_, err = mc.ReadNamedVariableList(ctx, nvl)
	if err == nil {
		t.Error("GetDataSetValues allowed")
	}
	_, err = mc.DeleteNamedVariableList(ctx, []mms.ObjectName{nvl})
	serviceRefused("DeleteDataSet", err)
	_, err = mc.ReadJournalTimeRange(ctx, ld, "LLN0$EventLog", time.Unix(0, 0), time.Now())
	serviceRefused("QueryLog", err)
	_, err = mc.FileDirectory(ctx, mms.FileDirectoryRequest{})
	serviceRefused("GetFileAttributeValues", err)
	_, err = mc.FileOpen(ctx, "a.cfg")
	serviceRefused("GetFile", err)
	err = mc.FileDelete(ctx, "a.cfg")
	serviceRefused("DeleteFile", err)
	_, err = mc.Identify(ctx)
	serviceRefused("Identify", err)

	flushObs(t, srv)
	reqs, _ := rec.snapshot()
	var got []ACSIService
	for _, r := range reqs {
		got = append(got, r.Service)
		if r.MMS == nil || r.Conn == nil {
			t.Errorf("request %+v: want the MMS request and Conn", r)
		}
	}
	want := []ACSIService{ACSIGetServerDirectory, ACSIGetLogicalDeviceDirectory, ACSIGetLogicalNodeDirectory,
		ACSIGetDataDefinition, ACSICreateDataSet, ACSIGetDataSetDirectory, ACSIGetDataSetValues, ACSIDeleteDataSet,
		ACSIQueryLog, ACSIGetFileAttributeValues, ACSIGetFile, ACSIDeleteFile, ACSINone}
	if !slices.Equal(got, want) {
		t.Errorf("services = %v\nwant       %v", got, want)
	}
	if n := mmsAsked.Load(); n < int64(len(want)) {
		t.Errorf("MMS Authorizer asked %d times, want at least %d", n, len(want))
	}
	refuse.Store(false)
	lists, err := mc.GetNameListAll(ctx, mms.NameListRequest{ObjectClass: mms.ObjectClassNamedVariableList, Scope: mms.ObjectScopeDomain, DomainID: ld})
	if err != nil || slices.Contains(lists, "LLN0$dsNew") || !slices.Contains(lists, "LLN0$dsAll") {
		t.Errorf("data sets after the sweep = %v, %v", lists, err)
	}
	if _, ok := fp.files["a.cfg"]; !ok {
		t.Error("file deleted")
	}
}

// The MMS Authorizer of ServerOptions.MMS refuses first: the
// IEC 61850 Authorizer is not asked.
func TestAuthorizer_MMSAuthorizerFirst(t *testing.T) {
	var asked atomic.Int64
	srv := demoServer(t, ServerOptions{
		MMS:       mms.ServerOptions{Authorize: func(context.Context, mms.AuthorizationRequest) error { return errPolicy }},
		Authorize: func(context.Context, AuthorizationRequest) error { asked.Add(1); return nil },
	})
	_, mc := secPair(t, srv)
	if _, err := mc.GetNameList(waitCtx(t), mms.NameListRequest{ObjectClass: mms.ObjectClassDomain}); err == nil {
		t.Error("GetServerDirectory allowed")
	}
	if n := asked.Load(); n != 0 {
		t.Errorf("IEC 61850 Authorizer asked %d times", n)
	}
}

// An allowed write is carried out.
func TestAuthorizer_AllowedWrite(t *testing.T) {
	var asked atomic.Int64
	srv, err := NewServer(specModel(), ServerOptions{
		Authorize: func(_ context.Context, req AuthorizationRequest) error {
			if req.Service == ACSISetBRCBValues && req.Attribute == "IntgPd" {
				asked.Add(1)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	srv.EnableReports()
	_, mc := secPair(t, srv)
	if _, err := mc.Write(waitCtx(t), mms.WriteRequest{DomainID: "LD1", ItemID: "LLN0$BR$brcb01$IntgPd", Value: mms.NewUnsigned(5000)}); err != nil {
		t.Fatal(err)
	}
	if asked.Load() != 1 {
		t.Errorf("asked %d times", asked.Load())
	}
	if v := srv.store.Get("LD1/LLN0$BR$brcb01$IntgPd"); v == nil || !mmsValuesEqual(v, mms.NewUnsigned(5000)) {
		t.Errorf("IntgPd = %v", v)
	}
}

func TestVariableAccess(t *testing.T) {
	for _, c := range []struct {
		item    string
		write   bool
		svc     ACSIService
		ref     string
		fc      FunctionalConstraint
		attr    string
		control bool
	}{
		{"LLN0", false, ACSIGetDataValues, "LD/LLN0", "", "", false},
		{"LLN0", true, ACSISetDataValues, "LD/LLN0", "", "", false},
		{"GGIO1$ST", false, ACSIGetDataValues, "LD/GGIO1", FCST, "", false},
		{"GGIO1$ST$Ind1$stVal", false, ACSIGetDataValues, "LD/GGIO1.Ind1.stVal", FCST, "", false},
		{"GGIO1$CF$Ind1$ctlModel", true, ACSISetDataValues, "LD/GGIO1.Ind1.ctlModel", FCCF, "", false},
		{"GGIO1$CO$SPCSO1$Oper", true, ACSISetDataValues, "LD/GGIO1.SPCSO1.Oper", FCCO, "", true},
		{"GGIO1$CO$SPCSO1$SBOw", true, ACSISetDataValues, "LD/GGIO1.SPCSO1.SBOw", FCCO, "", true},
		{"GGIO1$CO$SPCSO1$Cancel", true, ACSISetDataValues, "LD/GGIO1.SPCSO1.Cancel", FCCO, "", true},
		{"GGIO1$CO$SPCSO1$Oper$ctlVal", true, ACSISetDataValues, "LD/GGIO1.SPCSO1.Oper.ctlVal", FCCO, "", false},
		{"GGIO1$CO$SPCSO1$SBO", false, ACSIGetDataValues, "LD/GGIO1.SPCSO1.SBO", FCCO, "", false},
		{"LLN0$RP$urcb01", false, ACSIGetURCBValues, "LD/LLN0.urcb01", FCRP, "", false},
		{"LLN0$RP$urcb01$RptEna", true, ACSISetURCBValues, "LD/LLN0.urcb01", FCRP, "RptEna", false},
		{"LLN0$BR$brcb01$EntryID", true, ACSISetBRCBValues, "LD/LLN0.brcb01", FCBR, "EntryID", false},
		{"LLN0$BR$brcb01", false, ACSIGetBRCBValues, "LD/LLN0.brcb01", FCBR, "", false},
		{"LLN0$LG$log1$LogEna", true, ACSISetLCBValues, "LD/LLN0.log1", FCLG, "LogEna", false},
		{"LLN0$LG", false, ACSIGetLCBValues, "LD/LLN0", FCLG, "", false},
		{"LLN0$GO$gcb01$GoEna", true, ACSISetGoCBValues, "LD/LLN0.gcb01", FCGO, "GoEna", false},
		{"LLN0$MS$sv1$SvEna", true, ACSISetMSVCBValues, "LD/LLN0.sv1", FCMS, "SvEna", false},
		{"LLN0$US$sv1", false, ACSIGetMSVCBValues, "LD/LLN0.sv1", FCUS, "", false},
		{"LLN0$SP$SGCB", false, ACSIGetSGCBValues, "LD/LLN0.SGCB", FCSP, "", false},
		{"LLN0$SP$SGCB$ActSG", true, ACSISelectActiveSG, "LD/LLN0.SGCB", FCSP, "ActSG", false},
		{"LLN0$SP$SGCB$EditSG", true, ACSISelectEditSG, "LD/LLN0.SGCB", FCSP, "EditSG", false},
		{"LLN0$SP$SGCB$CnfEdit", true, ACSIConfirmEditSGValues, "LD/LLN0.SGCB", FCSP, "CnfEdit", false},
		{"LLN0$SP$SGCB$NumOfSG", true, ACSISetDataValues, "LD/LLN0.SGCB", FCSP, "NumOfSG", false},
		{"PTOC1$SP$StrVal$setMag", true, ACSISetDataValues, "LD/PTOC1.StrVal.setMag", FCSP, "", false},
		{"PTOC1$SE$StrVal$setMag$f", true, ACSISetEditSGValue, "LD/PTOC1.StrVal.setMag.f", FCSE, "", false},
		{"PTOC1$SE$StrVal", false, ACSIGetEditSGValue, "LD/PTOC1.StrVal", FCSE, "", false},
		{"PTOC1$SG$StrVal", false, ACSIGetEditSGValue, "LD/PTOC1.StrVal", FCSG, "", false},
		{"PTOC1$SG$StrVal", true, ACSISetDataValues, "LD/PTOC1.StrVal", FCSG, "", false},
	} {
		req, control := variableAccess("LD", c.item, c.write)
		if req.Service != c.svc || req.Reference != c.ref || req.FC != c.fc || req.Attribute != c.attr || control != c.control {
			t.Errorf("%s write=%v = %v %q %q %q %v; want %v %q %q %q %v", c.item, c.write, req.Service, req.Reference, req.FC, req.Attribute, control,
				c.svc, c.ref, c.fc, c.attr, c.control)
		}
	}
	if req, _ := variableAccess("", "LastApplError", false); req.Reference != "LastApplError" {
		t.Errorf("VMD variable reference = %q", req.Reference)
	}
}

func TestACSIRequests(t *testing.T) {
	dom := mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: "LD", ItemID: "LLN0$ds"}
	aa := mms.ObjectName{Scope: mms.ObjectScopeAssociation, ItemID: "ds"}
	vmd := mms.ObjectName{Scope: mms.ObjectScopeVMD, ItemID: "ds"}
	for _, c := range []struct {
		req  mms.AuthorizationRequest
		svcs []ACSIService
		refs []string
	}{
		{mms.AuthorizationRequest{Service: mms.ServiceRead}, nil, nil},
		{mms.AuthorizationRequest{Service: mms.ServiceWrite}, nil, nil},
		{mms.AuthorizationRequest{Service: mms.ServiceRead, ListName: &dom}, []ACSIService{ACSIGetDataSetValues}, []string{"LD/LLN0.ds"}},
		{mms.AuthorizationRequest{Service: mms.ServiceWrite, ListName: &aa}, []ACSIService{ACSISetDataSetValues}, []string{"@ds"}},
		{mms.AuthorizationRequest{Service: mms.ServiceGetNameList, ObjectClass: mms.ObjectClassDomain}, []ACSIService{ACSIGetServerDirectory}, []string{""}},
		{mms.AuthorizationRequest{Service: mms.ServiceGetNameList, ObjectClass: mms.ObjectClassNamedVariable, Domain: "LD"}, []ACSIService{ACSIGetLogicalDeviceDirectory}, []string{"LD"}},
		{mms.AuthorizationRequest{Service: mms.ServiceGetNameList, ObjectClass: mms.ObjectClassJournal, Domain: "LD"}, []ACSIService{ACSIGetLogicalNodeDirectory}, []string{"LD"}},
		{mms.AuthorizationRequest{Service: mms.ServiceGetNameList, ObjectClass: mms.ObjectClassSemaphore, Domain: "LD"}, []ACSIService{ACSINone}, []string{"LD"}},
		{mms.AuthorizationRequest{Service: mms.ServiceGetVariableAccessAttributes, Variables: []mms.ObjectName{{Scope: mms.ObjectScopeDomain, Domain: "LD", ItemID: "LLN0$ST$Mod"}, vmd}}, []ACSIService{ACSIGetDataDefinition, ACSIGetDataDefinition}, []string{"LD/LLN0.Mod", "ds"}},
		{mms.AuthorizationRequest{Service: mms.ServiceGetVariableAccessAttributes}, []ACSIService{ACSIGetDataDefinition}, []string{""}},
		{mms.AuthorizationRequest{Service: mms.ServiceDefineNamedVariableList, ListName: &dom}, []ACSIService{ACSICreateDataSet}, []string{"LD/LLN0.ds"}},
		{mms.AuthorizationRequest{Service: mms.ServiceGetNamedVariableListAttributes, ListName: &vmd}, []ACSIService{ACSIGetDataSetDirectory}, []string{"ds"}},
		{mms.AuthorizationRequest{Service: mms.ServiceDeleteNamedVariableList, Domain: "LD"}, []ACSIService{ACSIDeleteDataSet}, []string{"LD"}},
		{mms.AuthorizationRequest{Service: mms.ServiceDeleteNamedVariableList, Lists: []mms.ObjectName{}}, []ACSIService{ACSIDeleteDataSet}, []string{""}},
		{mms.AuthorizationRequest{Service: mms.ServiceDeleteNamedVariableList, Lists: []mms.ObjectName{dom, aa}}, []ACSIService{ACSIDeleteDataSet, ACSIDeleteDataSet}, []string{"LD/LLN0.ds", "@ds"}},
		{mms.AuthorizationRequest{Service: mms.ServiceReadJournal, Journal: &dom}, []ACSIService{ACSIQueryLog}, []string{"LD/LLN0.ds"}},
		{mms.AuthorizationRequest{Service: mms.ServiceReadJournal}, []ACSIService{ACSIQueryLog}, []string{""}},
		{mms.AuthorizationRequest{Service: mms.ServiceFileRead, Files: []string{"f"}}, []ACSIService{ACSIGetFile}, []string{"f"}},
		{mms.AuthorizationRequest{Service: mms.ServiceObtainFile, Files: []string{"s", "d"}}, []ACSIService{ACSISetFile}, []string{"s"}},
		{mms.AuthorizationRequest{Service: mms.ServiceFileDelete, Files: []string{"f"}}, []ACSIService{ACSIDeleteFile}, []string{"f"}},
		{mms.AuthorizationRequest{Service: mms.ServiceFileDirectory, Files: []string{""}}, []ACSIService{ACSIGetFileAttributeValues}, []string{""}},
		{mms.AuthorizationRequest{Service: mms.ServiceFileRename, Files: []string{"a", "b"}}, []ACSIService{ACSINone}, []string{"a"}},
		{mms.AuthorizationRequest{Service: mms.ServiceStatus}, []ACSIService{ACSINone}, []string{""}},
	} {
		got := acsiRequests(c.req)
		var svcs []ACSIService
		var refs []string
		for _, r := range got {
			svcs, refs = append(svcs, r.Service), append(refs, r.Reference)
			if r.MMS == nil || r.MMS.Service != c.req.Service || r.MMSService != c.req.Service {
				t.Errorf("%v: MMS = %+v", c.req.Service, r.MMS)
			}
		}
		if !slices.Equal(svcs, c.svcs) || !slices.Equal(refs, c.refs) {
			t.Errorf("%v = %v %q, want %v %q", c.req.Service, svcs, refs, c.svcs, c.refs)
		}
	}
}

func TestACSIService_String(t *testing.T) {
	for s := ACSINone; s <= ACSIGetFileAttributeValues; s++ {
		if n := s.String(); n == "" || strings.HasPrefix(n, "ACSIService(") {
			t.Errorf("%d has no name", int(s))
		}
	}
	if got := ACSIService(-1).String(); got != "ACSIService(-1)" {
		t.Errorf("String(-1) = %q", got)
	}
	if got := (ACSIGetFileAttributeValues + 1).String(); !strings.HasPrefix(got, "ACSIService(") {
		t.Errorf("String(out of range) = %q", got)
	}
	for k, want := range map[SecurityEventKind]string{SecurityDecision: "decision", SecurityControl: "control",
		SecurityCommandTermination: "command-termination", 0: "SecurityEventKind(0)"} {
		if got := k.String(); got != want {
			t.Errorf("%d.String() = %q, want %q", int(k), got, want)
		}
	}
}

func TestControlServiceAndSentinel(t *testing.T) {
	if controlService("SBOw", ControlRequest{}) != ACSISelectWithValue || controlService("Cancel", ControlRequest{}) != ACSICancel ||
		controlService("Oper", ControlRequest{}) != ACSIOperate ||
		controlService("Oper", ControlRequest{OperTm: time.Now().Add(time.Hour)}) != ACSITimeActivatedOperate ||
		controlService("Oper", ControlRequest{OperTm: time.Unix(1, 0)}) != ACSIOperate {
		t.Error("controlService")
	}
	if sentinelOf("select") != ErrSelectFailed || sentinelOf("cancel") != ErrCancelFailed || sentinelOf("operate") != ErrOperateFailed {
		t.Error("sentinelOf")
	}
	if err := exitedControlError(ControlRequest{Ref: "r"}); !errors.Is(err, errCallbackExited) || lastApplErrorCode(ControlRequest{}, err, false) != 1 {
		t.Errorf("exitedControlError = %v", err)
	}
}

// A SecurityEvents observer that panics cannot change an outcome.
func TestSecurityEvents_PanicKeepsOutcome(t *testing.T) {
	srv := secControlServer(t, ServerOptions{
		Authorize:      func(context.Context, AuthorizationRequest) error { return nil },
		SecurityEvents: func(SecurityEvent) { panic("observer") },
	}, ControlHandler{})
	c, _ := secPair(t, srv)
	if err := c.Operate(waitCtx(t), mustParseRef(t, ctlDPC), boolParams(1)); err != nil {
		t.Fatalf("Operate with a panicking observer = %v", err)
	}
	flushObs(t, srv)
	if srv.Stats().CallbacksRecovered == 0 {
		t.Error("observer panic not counted")
	}
	// Refusals of the control model before a registration is found are
	// reported too.
	if _, err := c.mmsClient.Write(waitCtx(t), mms.WriteRequest{DomainID: ctlLD, ItemID: "GGIO1$CO$SPCSO2$SBO", Value: mms.NewVisibleString("x")}); err == nil {
		t.Error("write of SBO allowed")
	}
}

// With nothing configured the decision and the observation allocate
// nothing (measured with Go 1.26 and 1.27), and the variables are
// registered without a wrapper.
func TestAllocs_SecurityUnset(t *testing.T) {
	ctx := context.Background()
	var sec *serverSecurity
	unset := &serverSecurity{}
	req := AuthorizationRequest{Service: ACSIGetDataValues}
	if n := testing.AllocsPerRun(200, func() {
		_ = sec.decide(ctx, req)
		_ = unset.decide(ctx, req)
		sec.observe(ctx, SecurityEvent{Kind: SecurityDecision})
		unset.observe(ctx, SecurityEvent{Kind: SecurityDecision})
	}); n != 0 {
		t.Errorf("unset decision and observation: %v allocations, want 0", n)
	}
	srv := &Server{}
	creq := ControlRequest{Ref: "LD/GGIO1.SPCSO1", Operation: "operate"}
	if n := testing.AllocsPerRun(200, func() {
		_ = srv.authorizeControl(ctx, ACSIOperate, creq)
		srv.observeControl(ctx, ACSIOperate, creq.Ref, nil)
	}); n != 0 {
		t.Errorf("unset control decision: %v allocations, want 0", n)
	}
	read := func(context.Context) (*mms.Value, error) { return nil, nil }
	write := func(context.Context, *mms.Value) error { return nil }
	if unset.read("LD", "LLN0$ST", read) == nil || unset.write("LD", "LLN0$ST", write) == nil ||
		sec.read("LD", "x", nil) != nil || sec.write("LD", "x", nil) != nil {
		t.Error("wrap without an Authorizer")
	}
	base := testing.AllocsPerRun(200, func() { _, _ = read(ctx) })
	if n := testing.AllocsPerRun(200, func() { _, _ = unset.read("LD", "LLN0$ST", read)(ctx) }); n != base {
		t.Errorf("unset read: %v allocations, want %v", n, base)
	}
}

// ConnectionEvent carries the peer's address when the transport has one.
func TestConnectionEvent_RemoteAddr(t *testing.T) {
	got := make(chan ConnectionEvent, 2)
	srv := demoServer(t, ServerOptions{
		OnConnect:    func(e ConnectionEvent) { got <- e },
		OnDisconnect: func(e ConnectionEvent) { got <- e },
	})
	ln, err := iso.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr, stop := ln.Addr().String(), serveISO(t, srv, ln)
	c, err := Dial(waitCtx(t), addr, DialOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close(context.Background())
	stop()
	for range 2 {
		e := <-got
		if !strings.HasPrefix(e.RemoteAddr, "127.0.0.1:") {
			t.Errorf("RemoteAddr = %q", e.RemoteAddr)
		}
	}
}

// End to end on loopback TCP: a policy that lets one association operate
// one control and nothing else; the refusals reach the client as IEC
// 61850-8-1 says and the facts are keyed by the association.
func TestE2E_AuthorizeOverTCP(t *testing.T) {
	rec := &secRecorder{}
	var calls atomic.Int64
	srv := secControlServer(t, ServerOptions{
		Authorize: func(_ context.Context, req AuthorizationRequest) error {
			if req.Control != nil && req.Reference != ctlDirect {
				return errPolicy
			}
			return nil
		},
		SecurityEvents: rec.event,
	}, countingHandler(&calls))
	ln, err := iso.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop := serveISO(t, srv, ln)
	defer stop()
	ctx := waitCtx(t)
	c, err := Dial(ctx, ln.Addr().String(), DialOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(context.Background()) }()
	if term, err := c.OperateWait(ctx, mustParseRef(t, ctlDirect), boolParams(1)); err != nil || !term.Positive() {
		t.Fatalf("allowed operate = %+v, %v", term, err)
	}
	refusal(t, "refused operate", c.Operate(ctx, mustParseRef(t, ctlDPC), boolParams(2)), AddCauseNoAccessAuthority, mms.DataAccessErrorObjectAccessDenied)
	var id uint64
	flushObs(t, srv)
	for _, e := range rec.eventsOf(SecurityDecision) {
		if e.AssociationID == 0 || !e.HasInvokeID || (id != 0 && e.AssociationID != id) {
			t.Errorf("decision not keyed by one association: %+v", e)
		}
		id = e.AssociationID
	}
	waitFor(t, func() bool { return len(rec.eventsOf(SecurityCommandTermination)) == 1 })
	if e := rec.eventsOf(SecurityCommandTermination)[0]; e.AssociationID != id || e.Err != nil || e.WriteErr != nil {
		t.Errorf("termination event = %+v", e)
	}
}
