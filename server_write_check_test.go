// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/otfabric/go-mms"
)

// writeCheckServer is the spec control fixture served with check as its
// WriteCheck, and a client of it.
func writeCheckServer(t *testing.T, check func(context.Context, DataWrite) error) (*Server, *Client) {
	t.Helper()
	model, err := NewServerModelFromSCL(specControlSCL(t, specCF{}), "InteropIED", "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(model, ServerOptions{WriteCheck: check})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	mustRegister(t, srv, "GGIO1.DPCSO1", CtlModelDirectNormal, ControlHandler{})
	return srv, controlClient(t, srv)
}

// TestWriteCheck_CarriesAndRefusesAWrite: WriteCheck is asked with the
// attribute, its FC and the value before the store changes; its refusal
// is the client's DataAccessError (a write sentinel chooses it, another
// error is object-access-denied) and the store keeps its value.
func TestWriteCheck_CarriesAndRefusesAWrite(t *testing.T) {
	var mu sync.Mutex
	var seen []DataWrite
	refuse := map[int64]error{9: ErrWriteValueInvalid, 10: errors.New("the device refused it")}
	srv, c := writeCheckServer(t, func(_ context.Context, w DataWrite) error {
		mu.Lock()
		seen = append(seen, w)
		mu.Unlock()
		i, _ := w.Value.Int64()
		return refuse[i]
	})
	ctx := waitCtx(t)
	ref := Ref{LD: ctlLD, LN: "GGIO1", Path: []string{"SetInt1", "setVal"}, FC: FCSP}
	key := ctlLD + "/GGIO1$SP$SetInt1$setVal"

	if err := c.Write(ctx, ref, mms.NewInteger(7)); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if len(seen) != 1 || seen[0].Reference != ctlLD+"/GGIO1.SetInt1.setVal" || seen[0].FC != FCSP || seen[0].StoreKey != key || seen[0].Conn == nil {
		t.Fatalf("WriteCheck saw %+v", seen)
	}
	mu.Unlock()
	if i, _ := srv.ValueStore().Get(key).Int64(); i != 7 {
		t.Fatalf("stored %d, want 7", i)
	}

	if code := dataAccessCode(c.Write(ctx, ref, mms.NewInteger(9))); code != mms.DataAccessErrorObjectValueInvalid {
		t.Errorf("a sentinel refusal = %v, want object-value-invalid", code)
	}
	if code := dataAccessCode(c.Write(ctx, ref, mms.NewInteger(10))); code != mms.DataAccessErrorObjectAccessDenied {
		t.Errorf("another refusal = %v, want object-access-denied", code)
	}
	if i, _ := srv.ValueStore().Get(key).Int64(); i != 7 {
		t.Errorf("stored %d after refused writes, want 7", i)
	}
}

// TestWriteCheck_NotAskedForTheServersOwnWrites: a control service and a
// refused write (a read-only FC, a wrong type) never reach WriteCheck.
func TestWriteCheck_NotAskedForTheServersOwnWrites(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	_, c := writeCheckServer(t, func(_ context.Context, w DataWrite) error {
		mu.Lock()
		seen = append(seen, w.Reference)
		mu.Unlock()
		return nil
	})
	ctx := waitCtx(t)
	if err := c.Operate(ctx, mustParseRef(t, ctlDPC), OperateParams{CtlVal: DPCCtlVal(true), CtlNum: 1}); err != nil {
		t.Fatal(err)
	}
	if err := c.Write(ctx, Ref{LD: ctlLD, LN: "GGIO1", Path: []string{"SPS1", "stVal"}, FC: FCST}, mms.NewBoolean(true)); err == nil {
		t.Error("a write of ST was taken")
	}
	if err := c.Write(ctx, Ref{LD: ctlLD, LN: "GGIO1", Path: []string{"SetInt1", "setVal"}, FC: FCSP}, mms.NewBoolean(true)); err == nil {
		t.Error("a write of the wrong type was taken")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 0 {
		t.Errorf("WriteCheck asked for %v", seen)
	}
}

// TestDataWrite_LeavesOutControlBlocks: the store keys the server handles
// itself are not data writes; another is, with its ACSI reference.
func TestDataWrite_LeavesOutControlBlocks(t *testing.T) {
	for _, key := range []string{
		"LD/GGIO1$CO$SPCSO1$Oper", "LD/LLN0$RP$urcb01$RptEna", "LD/LLN0$BR$brcb01$EntryID",
		"LD/LLN0$LG$log1$LogEna", "LD/LLN0$GO$gcb1$GoEna", "LD/LLN0$MS$MSVCB01$SvEna",
		"LD/LLN0$SP$SGCB$ActSG", "LD/LLN0$US$usv$SvEna", "LD/LLN0", "LD/LLN0$CF", "nokey",
	} {
		if w, ok := dataWrite(key, nil); ok {
			t.Errorf("%s is a data write: %+v", key, w)
		}
	}
	w, ok := dataWrite("LD/GGIO1$CF$SPCSO1$sboTimeout", mms.NewUnsigned(5))
	if !ok || w.Reference != "LD/GGIO1.SPCSO1.sboTimeout" || w.FC != FCCF || w.StoreKey != "LD/GGIO1$CF$SPCSO1$sboTimeout" {
		t.Errorf("dataWrite = %+v, %v", w, ok)
	}
}
