// SPDX-License-Identifier: MIT

package rsession

import (
	"context"
	"errors"
	"net/netip"
	"testing"
)

// A frame is counted in Received before Recv can return it: Stats taken
// as soon as the frame is in the queue, after a Recv that returned it,
// counts it. Received used to be counted after the frame was queued, so
// Stats taken right after Recv lagged when the receive goroutine was
// preempted in between (TestOnReject_CallbackRecovered under load).
func TestStats_ReceivedCountedBeforeRecv(t *testing.T) {
	tr := openHandleOnly(t, Config{Queue: 1})
	var got []uint64
	tr.queued = func() {
		// The frame is in the queue; the receive goroutine has not
		// gone on.
		if _, err := tr.Recv(context.Background()); err != nil {
			t.Errorf("Recv: %v", err)
			return
		}
		got = append(got, tr.Stats().Received)
	}
	tr.handle(signedSPDU(t, 1), senderA)
	tr.handle(signedSPDU(t, 2), senderA)
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("Received after each Recv: %v, want [1 2]", got)
	}

	// A frame that does not fit is counted in Dropped, not in Received.
	tr.queued = nil
	tr.handle(signedSPDU(t, 3), senderA) // fills the queue
	tr.handle(signedSPDU(t, 4), senderA) // does not fit
	if st := tr.Stats(); st.Received != 3 || st.Dropped != 1 {
		t.Errorf("Received %d, Dropped %d; want 3, 1", st.Received, st.Dropped)
	}
	if n := len(tr.queue); n != 1 {
		t.Errorf("%d frames queued, want 1", n)
	}
}

// An SPDU is counted in Sent before it is written, and uncounted when
// the write fails: a send on a closed socket counts in neither Sent nor
// SendErrors.
func TestStats_SentUncountedOnFailedWrite(t *testing.T) {
	tr := openHandleOnly(t, Config{RemoteAddr: netip.MustParseAddrPort("127.0.0.1:9")})
	frame, ok := tr.buildFrame(Payload{Type: PayloadGOOSE, AppID: 1, APDU: tinyGOOSE}, SourceMAC(senderA.Addr()))
	if !ok {
		t.Fatal("buildFrame failed")
	}
	if err := tr.Send(frame); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if st := tr.Stats(); st.Sent != 1 || st.SendErrors != 0 {
		t.Fatalf("Sent %d, SendErrors %d; want 1, 0", st.Sent, st.SendErrors)
	}
	_ = tr.conn.Close() // the socket closes under a Send, as when Close runs during it
	if err := tr.Send(frame); !errors.Is(err, ErrClosed) {
		t.Fatalf("Send on a closed socket: %v, want ErrClosed", err)
	}
	if st := tr.Stats(); st.Sent != 1 || st.SendErrors != 0 {
		t.Errorf("Sent %d, SendErrors %d; want 1, 0", st.Sent, st.SendErrors)
	}
}
