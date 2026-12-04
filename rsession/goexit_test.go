// SPDX-License-Identifier: MIT

package rsession_test

import (
	"context"
	"net"
	"net/netip"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-iec61850/rsession"
)

// An OnReject that calls runtime.Goexit ends the observer goroutine: it
// is counted, a new observer goes on, and the transport keeps receiving.
func TestGoexit_OnRejectReceivesOn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var exits atomic.Int32
	recv := open(t, rsession.Config{SI: rsession.SIGOOSE, LocalAddr: loopback, Insecure: true,
		OnReject: func(netip.AddrPort, error) {
			if exits.Add(1) == 1 {
				runtime.Goexit()
			}
		}})
	raw, err := net.DialUDP("udp4", nil, net.UDPAddrFromAddrPort(recv.LocalAddr()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = raw.Close() }()
	if _, err := raw.Write([]byte{0x01, 0x40}); err != nil { // malformed
		t.Fatal(err)
	}
	for recv.Stats().CallbacksRecovered == 0 {
		if ctx.Err() != nil {
			t.Fatal("the Goexit was not counted")
		}
		time.Sleep(time.Millisecond)
	}
	send := open(t, rsession.Config{SI: rsession.SIGOOSE, Insecure: true, RemoteAddr: recv.LocalAddr()})
	if err := send.Send(gooseFrame(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := recv.Recv(ctx); err != nil {
		t.Fatalf("Recv after the Goexit: %v", err)
	}
}
