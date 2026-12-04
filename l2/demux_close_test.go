// SPDX-License-Identifier: MIT

package l2

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// stuckTransport is a Transport whose Recv does not return when it is
// closed, and whose Close may block, until released.
type stuckTransport struct {
	release    chan struct{}
	blockClose bool
}

func (s *stuckTransport) Send([]byte) error { return nil }
func (s *stuckTransport) Recv(context.Context) ([]byte, error) {
	<-s.release
	return nil, ErrClosed
}
func (s *stuckTransport) HardwareAddr() MAC { return MAC{} }
func (s *stuckTransport) Close() error {
	if s.blockClose {
		<-s.release
	}
	return nil
}

// C11 (IEC-7): CloseContext waits for a transport whose Recv, or whose
// Close, does not return only until its context ends, and counts it; the
// receive goroutine closes the ports when Recv returns. Close keeps its
// documented wait.
func TestDemux_CloseContext(t *testing.T) {
	for _, blockClose := range []bool{false, true} {
		name := "Recv"
		if blockClose {
			name = "Close"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := &stuckTransport{release: make(chan struct{}), blockClose: blockClose}
				d := NewDemux(tr, 1)
				p, err := d.Port(0x88b8)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				defer cancel()
				if err := d.CloseContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("CloseContext = %v, want DeadlineExceeded", err)
				}
				if n := d.Stats().CloseAbandoned; n != 1 {
					t.Errorf("CloseAbandoned = %d, want 1", n)
				}
				close(tr.release)
				synctest.Wait()
				if _, err := p.Recv(context.Background()); !errors.Is(err, ErrClosed) {
					t.Errorf("port Recv after the transport returned = %v, want ErrClosed", err)
				}
				if err := d.CloseContext(context.Background()); err != nil {
					t.Errorf("second CloseContext = %v", err)
				}
			})
		})
	}
}

// C11, C6 (default since v1.31.0): Close waits for a transport whose
// Recv, or whose Close, does not return at most DefaultCloseTimeout,
// counts it and returns; closing again waits only for what is left.
func TestDefault_DemuxCloseBounded(t *testing.T) {
	for _, blockClose := range []bool{false, true} {
		name := "Recv"
		if blockClose {
			name = "Close"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := &stuckTransport{release: make(chan struct{}), blockClose: blockClose}
				d := NewDemux(tr, 1)
				start := time.Now()
				if err := d.Close(); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Close = %v, want DeadlineExceeded", err)
				}
				if el := time.Since(start); el != DefaultCloseTimeout {
					t.Errorf("Close took %v, want %v", el, DefaultCloseTimeout)
				}
				if n := d.Stats().CloseAbandoned; n != 1 {
					t.Errorf("CloseAbandoned = %d, want 1", n)
				}
				close(tr.release)
				synctest.Wait()
				if err := d.Close(); err != nil {
					t.Errorf("Close after the transport returned = %v", err)
				}
			})
		})
	}
}
