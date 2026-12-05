// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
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
// since go-mms v1.22.0), or the association bound less one when that is
// smaller (go-mms v1.25.0); the next one from that source is refused and
// another source is still served. A share of one less than the bound
// leaves one place for another source.
func TestServer_AssociationsPerSource(t *testing.T) {
	cases := []struct {
		name   string
		opts   ServerOptions
		served int  // associations of one source held at once
		refuse bool // the next one of that source is refused
	}{
		{"default", ServerOptions{}, 8, true},
		{"MMS.MaxAssociationsPerSource 3", ServerOptions{MMS: mms.ServerOptions{MaxAssociationsPerSource: 3}}, 3, true},
		{"MaxConnections 5", ServerOptions{MaxConnections: 5}, 4, true},
		{"MaxConnections 2", ServerOptions{MaxConnections: 2}, 1, true},
		{"all places but one", ServerOptions{MaxConnections: 20, MMS: mms.ServerOptions{MaxAssociationsPerSource: 19}}, 19, true},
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
				// The refused association's connection gives its
				// MaxConnections place back when its Serve returns.
				synctest.Wait()
				if err := dialFrom(t, ln, "192.0.2.2"); err != nil {
					t.Errorf("another source refused: %v", err)
				}
			})
		})
	}
}

// NewServer refuses a per-source share of the association bound or more
// when the bound is above 1, whether the bound is MMS.MaxAssociations or
// MaxConnections, and a bound above mms.MaxAssociationsLimit: no option
// lets one source, or an unbounded number of associations, take every
// place (go-mms v1.25.0). A bound of 1 takes any share.
func TestNewServer_AssociationBounds(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts ServerOptions
		what string // the start of the error, "" when accepted
	}{
		{"share of MaxConnections", ServerOptions{MaxConnections: 20, MMS: mms.ServerOptions{MaxAssociationsPerSource: 20}}, "iec61850: ServerOptions.MMS (MaxAssociations from MaxConnections): mms: ServerOptions.MaxAssociationsPerSource"},
		{"share above the default bound", ServerOptions{MMS: mms.ServerOptions{MaxAssociationsPerSource: DefaultMaxConnections}}, "iec61850: ServerOptions.MMS (MaxAssociations from MaxConnections): mms: ServerOptions.MaxAssociationsPerSource"},
		{"share of MMS.MaxAssociations", ServerOptions{MMS: mms.ServerOptions{MaxAssociations: 4, MaxAssociationsPerSource: 4}}, "iec61850: ServerOptions.MMS: mms: ServerOptions.MaxAssociationsPerSource"},
		{"MaxConnections above the limit", ServerOptions{MaxConnections: mms.MaxAssociationsLimit + 1}, "iec61850: ServerOptions.MMS (MaxAssociations from MaxConnections): mms: ServerOptions.MaxAssociations"},
		{"MaxConnections above the limit, MMS.MaxAssociations set", ServerOptions{MaxConnections: mms.MaxAssociationsLimit + 1, MMS: mms.ServerOptions{MaxAssociations: 10}}, ""},
		{"share below the bound", ServerOptions{MaxConnections: 20, MMS: mms.ServerOptions{MaxAssociationsPerSource: 19}}, ""},
		{"share above go-mms's default bound, below MaxConnections", ServerOptions{MMS: mms.ServerOptions{MaxAssociationsPerSource: 500}}, ""},
		{"negative timeout with the bound from MaxConnections", ServerOptions{MMS: mms.ServerOptions{WriteTimeout: -1}}, "iec61850: ServerOptions.MMS: mms: ServerOptions.WriteTimeout"},
		{"one connection, any share", ServerOptions{MaxConnections: 1, MMS: mms.ServerOptions{MaxAssociationsPerSource: 8}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := NewServer(specModel(), tc.opts)
			if tc.what == "" {
				if err != nil {
					t.Fatalf("NewServer = %v", err)
				}
				srv.Close()
				return
			}
			if srv != nil || !errors.Is(err, ErrInvalidArgument) || !errors.Is(err, mms.ErrInvalidArgument) || !strings.HasPrefix(fmt.Sprint(err), tc.what) {
				t.Errorf("NewServer = %v, %v; want nil and an error matching ErrInvalidArgument and mms.ErrInvalidArgument beginning %q", srv, err, tc.what)
			}
		})
	}
}
