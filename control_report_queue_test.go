// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"testing"

	"github.com/otfabric/go-mms"
)

// With go-mms's report queue (DialOptions.MMS.ReportQueue) full, the
// reports of the control model still arrive, in order with the write
// response: they are taken on the reader before the queue. Before, the
// full queue dropped the LastApplError and the CommandTermination, so a
// refused operate lost its AddCause and OperateWait waited for a
// termination that never came.
func TestControl_ReportQueueFull(t *testing.T) {
	srv := controlServer(t, ControlHandler{
		OnExecute: func(context.Context, ControlRequest) error {
			return &ControlError{AddCause: AddCauseBlockedByInterlocking}
		},
	})
	sctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	clientT, serverT := loopbackPair(t)
	go func() { _ = srv.Serve(sctx, serverT) }()
	mc, err := mms.NewClient(context.Background(), clientT, mms.DialOptions{
		ReportQueue: mms.ReportQueueOptions{Length: 1, Full: mms.ReportDropNewest},
	})
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(mc, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()); _ = mc.Close(context.Background()) })
	ctx := waitCtx(t)

	// A subscription nobody reads, with OverflowBlock, holds the
	// delivery goroutine; the next report fills the queue.
	sub, err := c.SubscribeReport(ctx, "stuck", SubscribeReportOptions{QueueSize: 1, OverflowPolicy: OverflowBlock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Close() })
	waitFor(t, func() bool { return len(srv.MMS().Connections()) == 1 })
	list := mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: ctlLD, ItemID: "LLN0$BR$stuck"}
	for range 3 {
		if err := srv.MMS().Connections()[0].SendInformationReport(ctx, &mms.InformationReportRequest{
			ListName: &list,
			Values: []*mms.Value{
				mms.NewVisibleString("stuck"),
				encodeOptFlds(0),
				mms.NewBitStringWithLength([]byte{0x80}, 1),
				mms.NewInteger(1),
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { return len(sub.Reports()) == 1 })

	ref := mustParseRef(t, ctlSBOw)

	// Refused (no select): the LastApplError before the write response.
	_, err = c.OperateWait(ctx, ref, OperateParams{CtlVal: BoolCtlVal(true), CtlNum: 9})
	var ce *ControlError
	if !errors.As(err, &ce) || ce.LastApplError == nil || ce.AddCause != AddCauseObjectNotSelected {
		t.Fatalf("refused OperateWait = %v (ControlError %+v)", err, ce)
	}

	// Accepted, then a negative CommandTermination.
	params := OperateParams{CtlVal: BoolCtlVal(true), CtlNum: 7}
	if err := c.SelectWithValue(ctx, ref, params); err != nil {
		t.Fatal(err)
	}
	term, err := c.OperateWait(ctx, ref, params)
	if !errors.Is(err, ErrCommandTerminationNegative) || term == nil || term.LastApplError == nil {
		t.Fatalf("OperateWait = %+v, %v; want a negative termination", term, err)
	}
	if term.LastApplError.AddCause != AddCauseBlockedByInterlocking {
		t.Fatalf("termination AddCause = %v", term.LastApplError.AddCause)
	}
}
