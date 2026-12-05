// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"

	"github.com/otfabric/go-mms"
)

// sourceTransport is a server transport whose peer is at addr.
type sourceTransport struct {
	mms.Transport
	addr net.Addr
}

func (t sourceTransport) RemoteAddr() net.Addr { return t.addr }

// dialFrom connects a client whose association the server sees as coming
// from ip.
func dialFrom(t *testing.T, ln *scriptedListener, ip string) error {
	t.Helper()
	clientT, serverT := loopbackPair(t)
	ln.results <- acceptResult{t: sourceTransport{Transport: serverT, addr: &net.TCPAddr{IP: net.ParseIP(ip), Port: 50000}}}
	mc, err := mms.NewClient(context.Background(), clientT, mms.DialOptions{})
	if err == nil {
		t.Cleanup(func() { _ = mc.Abort(context.Background()) })
	}
	return err
}

// With the default options a server holds at most 8 associations of one
// source (go-mms ServerOptions.MaxAssociationsPerSource, 8 by default
// since go-mms v1.22.0); the next one from that source is refused and
// another source is still served. MMS.MaxAssociationsPerSource set to the
// bound on all associations lets one source take every place, as before.
func TestServer_AssociationsPerSource(t *testing.T) {
	cases := []struct {
		name   string
		opts   ServerOptions
		served int  // associations of one source held at once
		refuse bool // the next one of that source is refused
	}{
		{"default", ServerOptions{}, 8, true},
		{"MMS.MaxAssociationsPerSource 3", ServerOptions{MMS: mms.ServerOptions{MaxAssociationsPerSource: 3}}, 3, true},
		{"every place", ServerOptions{MaxConnections: 20, MMS: mms.ServerOptions{MaxAssociationsPerSource: 20}}, 20, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := acceptServer(t, tc.opts)
				ln := newScriptedListener()
				ctx, cancel := context.WithCancel(context.Background())
				served := make(chan error, 1)
				go func() { served <- srv.ListenAndServe(ctx, ln) }()
				defer func() {
					cancel()
					if err := <-served; !errors.Is(err, context.Canceled) {
						t.Errorf("ListenAndServe = %v, want context.Canceled", err)
					}
				}()
				for i := range tc.served {
					if err := dialFrom(t, ln, "192.0.2.1"); err != nil {
						t.Fatalf("association %d of %d: %v", i+1, tc.served, err)
					}
				}
				if err := dialFrom(t, ln, "192.0.2.1"); tc.refuse && err == nil {
					t.Errorf("association %d of one source was served, want it refused", tc.served+1)
				}
				if tc.served < 20 {
					if err := dialFrom(t, ln, "192.0.2.2"); err != nil {
						t.Errorf("another source refused: %v", err)
					}
				}
			})
		})
	}
}
