// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/otfabric/go-mms"
)

// A control write and an OperateWait after the association ended fail
// with ErrClosed: the report watch they open first cannot be opened.
func TestControl_WatchAfterAssociationEnded(t *testing.T) {
	c := controlPair(t, ControlHandler{})
	ctx := waitCtx(t)
	ref := mustParseRef(t, ctlSBOw)
	if err := c.mmsClient.Abort(ctx); err != nil {
		t.Fatal(err)
	}
	<-c.mmsClient.Done()
	p := OperateParams{CtlVal: BoolCtlVal(true), CtlNum: 1}
	if err := c.SelectWithValue(ctx, ref, p); !errors.Is(err, ErrClosed) {
		t.Errorf("SelectWithValue after the association ended = %v, want ErrClosed", err)
	}
	if _, err := c.OperateWait(ctx, ref, p); !errors.Is(err, ErrClosed) {
		t.Errorf("OperateWait after the association ended = %v, want ErrClosed", err)
	}
}

// An OperateWait whose Oper is no MMS Identifier (more than 64
// characters) fails when it opens its watch, before any request.
func TestOperateWait_OperNameTooLong(t *testing.T) {
	c := controlPair(t, ControlHandler{})
	ref := mustParseRef(t, ctlLD+"/GGIO1."+strings.Repeat("D", 60))
	_, err := c.OperateWait(waitCtx(t), ref, OperateParams{CtlVal: BoolCtlVal(true)})
	if !errors.Is(err, mms.ErrInvalidArgument) {
		t.Errorf("OperateWait with a 60-character DO name = %v, want ErrInvalidArgument", err)
	}
}

// The wait for a CommandTermination ends with ErrClosed when the watch is
// closed (the association ended) and when the client closes.
func TestAwaitTermination_ClosedWatchOrClient(t *testing.T) {
	c := controlPair(t, ControlHandler{})
	ctx := waitCtx(t)
	watch := func() *mms.ReportWatch {
		w, err := c.mmsClient.WatchReports(mms.ReportWatchOptions{Variables: []mms.ObjectName{lastApplErrorName}})
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	w := watch()
	w.Close()
	if _, err := c.awaitTermination(ctx, w, nil, "k", "LD/LN.DO", 1); !errors.Is(err, ErrClosed) {
		t.Errorf("closed watch: %v, want ErrClosed", err)
	}
	w = watch()
	defer w.Close()
	done := make(chan struct{})
	close(done)
	if _, err := c.awaitTermination(ctx, w, done, "k", "LD/LN.DO", 1); !errors.Is(err, ErrClosed) {
		t.Errorf("client closed: %v, want ErrClosed", err)
	}
}

// Taking the LastApplError from a closed watch gives nothing.
func TestTakeLastApplError_ClosedWatch(t *testing.T) {
	c := controlPair(t, ControlHandler{})
	w, err := c.mmsClient.WatchReports(mms.ReportWatchOptions{Variables: []mms.ObjectName{lastApplErrorName}})
	if err != nil {
		t.Fatal(err)
	}
	w.Close()
	if lae := c.takeLastApplError(w, "k", 1); lae != nil {
		t.Errorf("LastApplError from a closed watch = %+v", lae)
	}
}

// A report's other variables, and a LastApplError without its value, are
// skipped.
func TestLastApplErrorOf_SkipsOtherVariables(t *testing.T) {
	c := &Client{logger: slog.New(slog.DiscardHandler)}
	other := mms.ObjectName{Scope: mms.ObjectScopeVMD, ItemID: "Other"}
	report := &mms.InformationReportIndication{
		Variables: []mms.ObjectName{other, lastApplErrorName},
		Values:    []*mms.Value{mms.NewInteger(1)},
	}
	if lae := c.lastApplErrorOf(report, "k", 1); lae != nil {
		t.Errorf("lastApplErrorOf = %+v, want nil", lae)
	}
}

// controlDone asked for after the client closed is closed.
func TestControlDone_AfterClose(t *testing.T) {
	var c Client
	c.closeControlWaiters()
	select {
	case <-c.controlDone():
	default:
		t.Error("controlDone after Close is open")
	}
}

// A watch that lost LastApplError reports gives the one it holds; the
// loss is logged.
func TestTakeLastApplError_FullWatch(t *testing.T) {
	c := controlPair(t, ControlHandler{})
	ctx := waitCtx(t)
	ref := mustParseRef(t, ctlSBOw)
	w, err := c.mmsClient.WatchReports(mms.ReportWatchOptions{Variables: []mms.ObjectName{lastApplErrorName}, Length: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	// Two operates of a control that is not selected: each is refused
	// with a LastApplError, the second one is lost by the watch of one.
	for _, n := range []uint8{1, 2} {
		if err := c.Operate(ctx, ref, OperateParams{CtlVal: BoolCtlVal(true), CtlNum: n, CtlNumSet: true}); err == nil {
			t.Fatalf("operate %d of a control not selected was carried out", n)
		}
	}
	if w.Dropped() == 0 {
		t.Fatal("the watch of one lost nothing")
	}
	domainID, itemID, err := c.refToMMS(controlSubRef(ref, "Oper"))
	if err != nil {
		t.Fatal(err)
	}
	lae := c.takeLastApplError(w, controlKey(string(domainID), string(itemID)), 1)
	if lae == nil || lae.CtlNum != 1 {
		t.Errorf("LastApplError from a full watch = %+v, want the one of ctlNum 1", lae)
	}
}

// The wait for a CommandTermination skips the termination of another
// ctlNum of the same control.
func TestAwaitTermination_SkipsOtherCtlNum(t *testing.T) {
	c := controlPair(t, ControlHandler{})
	ctx := waitCtx(t)
	ref := mustParseRef(t, ctlSBOw)
	domainID, itemID, err := c.refToMMS(controlSubRef(ref, "Oper"))
	if err != nil {
		t.Fatal(err)
	}
	w, err := c.mmsClient.WatchReports(mms.ReportWatchOptions{Variables: []mms.ObjectName{
		{Scope: mms.ObjectScopeDomain, Domain: domainID, ItemID: itemID},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	p := OperateParams{CtlVal: BoolCtlVal(true), CtlNum: 1, CtlNumSet: true}
	if err := c.SelectWithValue(ctx, ref, p); err != nil {
		t.Fatal(err)
	}
	if term, err := c.OperateWait(ctx, ref, p); err != nil || term == nil || !term.Positive() {
		t.Fatalf("OperateWait = %+v, %v", term, err)
	}
	// w holds the termination of ctlNum 1; a wait for ctlNum 2 skips it
	// and ends with its context.
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	key := controlKey(string(domainID), string(itemID))
	if term, err := c.awaitTermination(short, w, nil, key, ref.String(), 2); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("awaitTermination of ctlNum 2 = %+v, %v, want context.DeadlineExceeded", term, err)
	}
	if len(w.Reports()) != 0 {
		t.Error("the termination of ctlNum 1 was not taken from the watch")
	}
}
