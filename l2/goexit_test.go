// SPDX-License-Identifier: MIT

package l2

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"
)

// goexitTransport is a Transport whose Recv calls runtime.Goexit.
type goexitTransport struct{ Transport }

func (goexitTransport) Recv(context.Context) ([]byte, error) {
	runtime.Goexit()
	return nil, nil
}

// A Transport whose Recv calls runtime.Goexit ends the Demux: its ports
// are closed with an error, as after a failed Recv, and none waits for
// ever.
func TestDemux_RecvGoexit(t *testing.T) {
	h := NewHub()
	d := NewDemux(goexitTransport{h.NewPort(MAC{})}, 2)
	defer func() { _ = d.Close() }()
	p, err := d.Port(EtherTypeGOOSE)
	if err != nil {
		// The Demux may already have ended: a port is then refused.
		<-d.done
		if !errors.Is(d.Err(), errRecvExited) {
			t.Fatalf("Err = %v", d.Err())
		}
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := p.Recv(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("Recv = %v (ctx %v), want the Demux's error", err, ctx.Err())
	}
	<-d.done
	if !errors.Is(d.Err(), errRecvExited) {
		t.Errorf("Err = %v, want errRecvExited", d.Err())
	}
}
