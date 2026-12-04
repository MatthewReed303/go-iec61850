// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/otfabric/go-mms"
	"github.com/otfabric/go-mms/transport/iso"
)

// Report loss is never silent (otfabric/engineering ADR-0021): a report
// the client loses is announced on the next report the consumer gets,
// both when the subscription's queue was full (LostBefore) and when
// go-mms's report queue was (ClientLostBefore).

// dialStuck starts a control server and dials it with mmsOpts.
func dialStuck(t *testing.T, mmsOpts mms.DialOptions) (*Server, *Client, context.Context) {
	t.Helper()
	srv := controlServer(t, ControlHandler{})
	ln, err := iso.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop := serveISO(t, srv, ln)
	ctx := waitCtx(t)
	c, err := Dial(ctx, ln.Addr().String(), DialOptions{MMS: mmsOpts})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()); stop() })
	return srv, c, ctx
}

// C5: the subscription's queue full, for each policy that drops.
func TestReport_LostBeforeAnnounced(t *testing.T) {
	for _, tc := range []struct {
		name      string
		policy    OverflowPolicy
		first     int64  // the value of the first report read
		lost      uint64 // its LostBefore
		next      int64
		nextLost  uint64
		dropCount uint64
	}{
		// 0 queued, 1 and 2 dropped; 3 announces them.
		{"drop-newest", OverflowDropNewest, 0, 0, 3, 2, 2},
		{"callback", OverflowCallback, 0, 0, 3, 2, 2},
		// 0 and 1 evicted by 1 and 2: 2 announces them; 3 announces none.
		{"drop-oldest", OverflowDropOldest, 2, 2, 3, 0, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, c, ctx := dialStuck(t, mms.DialOptions{})
			sub, err := c.SubscribeReport(ctx, "stuck", SubscribeReportOptions{QueueSize: 1, OverflowPolicy: tc.policy})
			if err != nil {
				t.Fatal(err)
			}
			sendStuckReports(t, ctx, srv, 3)
			waitFor(t, func() bool { return sub.Stats().ReportsDropped == tc.dropCount })
			ri := <-sub.Reports()
			if v, _ := ri.Values[0].Int64(); v != tc.first || ri.LostBefore != tc.lost || ri.ClientLostBefore != 0 {
				t.Fatalf("first report %d LostBefore %d ClientLostBefore %d, want %d, %d, 0", v, ri.LostBefore, ri.ClientLostBefore, tc.first, tc.lost)
			}
			sendStuckReportFrom(t, ctx, srv, 3)
			ri = <-sub.Reports()
			if v, _ := ri.Values[0].Int64(); v != tc.next || ri.LostBefore != tc.nextLost {
				t.Errorf("next report %d LostBefore %d, want %d and %d", v, ri.LostBefore, tc.next, tc.nextLost)
			}
		})
	}
}

// C5, C1: a consumer that does not read an OverflowBlock subscription
// holds go-mms's report delivery goroutine, not the client's requests;
// the reports go-mms's queue then loses are announced to every
// subscription (ClientLostBefore), and requests complete meanwhile. The
// association runs over an in-memory pipe in a synctest bubble, so each
// step is observed once everything has settled.
func TestReport_ClientLostBeforeAnnounced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := controlServer(t, ControlHandler{})
		pl := newPipeListener()
		stop := serveISO(t, srv, iso.NewListener(pl))
		defer stop()
		defer func() { _ = pl.Close() }()
		ctx := context.Background()
		c, err := Dial(ctx, "ied.invalid:102", DialOptions{Dialer: pl.dial,
			MMS: mms.DialOptions{ReportQueue: mms.ReportQueueOptions{Length: 2}}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close(ctx) }()
		blocked, err := c.SubscribeReport(ctx, "stuck", SubscribeReportOptions{QueueSize: 1, OverflowPolicy: OverflowBlock})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// 0 fills blocked's channel, 1 holds the delivery goroutine, 2 and
		// 3 fill go-mms's queue, 4 and 5 are lost there.
		for v := range int64(6) {
			sendStuckReportFrom(t, ctx, srv, v)
			synctest.Wait()
		}
		if st := c.MMS().ReportStats(); st.Lost != 2 || st.Queued != 2 {
			t.Fatalf("go-mms report queue: %+v, want 2 lost and 2 queued", st)
		}
		if _, err := c.ListLogicalDevices(ctx); err != nil {
			t.Fatalf("request while the report consumer is stalled: %v", err)
		}
		var got []int64
		var clientLost []uint64
		for range 4 {
			ri := <-blocked.Reports()
			v, _ := ri.Values[0].Int64()
			got = append(got, v)
			clientLost = append(clientLost, ri.ClientLostBefore)
		}
		sendStuckReportFrom(t, ctx, srv, 6)
		ri := <-blocked.Reports()
		v, _ := ri.Values[0].Int64()
		got = append(got, v)
		clientLost = append(clientLost, ri.ClientLostBefore)
		if !slices.Equal(got, []int64{0, 1, 2, 3, 6}) || !slices.Equal(clientLost, []uint64{0, 0, 0, 0, 2}) {
			t.Errorf("reports %v with ClientLostBefore %v, want [0 1 2 3 6] and [0 0 0 0 2]", got, clientLost)
		}
	})
}

// sendStuckReportFrom sends one "stuck" report whose value is v.
func sendStuckReportFrom(t *testing.T, ctx context.Context, srv *Server, v int64) {
	t.Helper()
	list := mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: ctlLD, ItemID: "LLN0$BR$stuck"}
	if err := srv.MMS().Connections()[0].SendInformationReport(ctx, &mms.InformationReportRequest{
		ListName: &list,
		Values: []*mms.Value{
			mms.NewVisibleString("stuck"),
			encodeOptFlds(0),
			mms.NewBitStringWithLength([]byte{0x80}, 1),
			mms.NewInteger(v),
		},
	}); err != nil {
		t.Fatal(err)
	}
}
