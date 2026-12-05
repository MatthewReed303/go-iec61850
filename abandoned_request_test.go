// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
	"github.com/otfabric/go-mms/transport/iso"
)

// A request the client gave up itself stays outstanding until the
// server answers it; against a server that never answers, the association
// ends MMSOptions.AbandonedRequestTimeout after the give-up (go-mms
// v1.24.0, 30 s by default). The cleanup of ReportSubscription.Close is
// given up after subscriptionCleanupTimeout, so the association of the
// mms.Client given to NewClient ends 35 s after Close began; with a
// bound of 24 h it stays up. The times are the fake time of the synctest
// bubble.
func TestReportSubscriptionClose_SilentPeerEndsAssociation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bound time.Duration // MMSOptions.AbandonedRequestTimeout; 0: the default
		ends  bool
	}{
		{"default", 0, true},
		{"24h", 24 * time.Hour, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, err := NewServer(specModel(), ServerOptions{})
				if err != nil {
					t.Fatal(err)
				}
				srv.EnableReports()
				defer srv.Close()
				mc, qt, end := sharedAssociationWith(t, srv, mms.DialOptions{MMS: mms.MMSOptions{AbandonedRequestTimeout: tc.bound}})
				defer end()
				c, _ := NewClient(mc, ClientOptions{})
				sub, err := c.SubscribeReport(context.Background(), "rpt_urcb01", urcbLifecycle)
				if err != nil {
					t.Fatalf("SubscribeReport: %v", err)
				}

				close(qt.quiet) // the server answers nothing from here on
				start := time.Now()
				_ = sub.Close()
				if d := time.Since(start); d != subscriptionCleanupTimeout {
					t.Fatalf("Close returned after %v, want %v", d, subscriptionCleanupTimeout)
				}
				if st := mc.AbandonedRequestStats(); st.Abandoned != 1 || st.Outstanding != 1 {
					t.Errorf("after Close: %+v, want 1 abandoned and outstanding", st)
				}

				const wait = 30 * time.Second
				select {
				case <-c.Done():
					if !tc.ends {
						t.Fatalf("the association ended %v after Close began with a bound of %v", time.Since(start), tc.bound)
					}
				case <-time.After(wait + time.Second):
					if tc.ends {
						t.Fatalf("the association is up %v after Close began", time.Since(start))
					}
					if err := c.Err(); err != nil {
						t.Errorf("Err while the association is up = %v", err)
					}
					return
				}
				if d := time.Since(start); d != subscriptionCleanupTimeout+wait {
					t.Errorf("the association ended %v after Close began, want %v", d, subscriptionCleanupTimeout+wait)
				}
				err = c.Err()
				for _, target := range []error{ErrClosed, mms.ErrClosed, mms.ErrInvokeTimeout} {
					if !errors.Is(err, target) {
						t.Errorf("Err = %v, want it to match %v", err, target)
					}
				}
				if st := mc.AbandonedRequestStats(); !st.TimedOut || st.Unanswered != 1 || st.Outstanding != 0 {
					t.Errorf("after the association ended: %+v, want timed out, 1 unanswered, 0 outstanding", st)
				}
			})
		})
	}
}

// A negative timeout go-mms refuses is an error of NewServer, matching
// ErrInvalidArgument and mms.ErrInvalidArgument; zero is the default.
func TestNewServer_NegativeTimeoutRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		mms  mms.ServerOptions
		ok   bool
	}{
		{"zero", mms.ServerOptions{}, true},
		{"AssociationTimeout", mms.ServerOptions{AssociationTimeout: -time.Second}, false},
		{"WriteTimeout", mms.ServerOptions{WriteTimeout: -1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := NewServer(specModel(), ServerOptions{MMS: tc.mms})
			if tc.ok {
				if err != nil {
					t.Fatalf("NewServer = %v", err)
				}
				srv.Close()
				return
			}
			if srv != nil || !errors.Is(err, ErrInvalidArgument) || !errors.Is(err, mms.ErrInvalidArgument) {
				t.Errorf("NewServer = %v, %v; want nil and an error matching ErrInvalidArgument and mms.ErrInvalidArgument", srv, err)
			}
			if want := "iec61850: ServerOptions.MMS: mms: ServerOptions." + tc.name; err != nil && !strings.HasPrefix(err.Error(), want) {
				t.Errorf("NewServer error %q, want it to begin with %q", err, want)
			}
		})
	}
}

// A negative timeout go-mms refuses is an error of Dial before anything
// is dialled, also with a retry policy: the Dialer is never called.
func TestDial_NegativeTimeoutRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		opts   DialOptions
		prefix string // of the error
	}{
		{"MMS.MMS.AbandonedRequestTimeout", DialOptions{MMS: mms.DialOptions{MMS: mms.MMSOptions{AbandonedRequestTimeout: -time.Second}}}, "iec61850: DialOptions.MMS: mms: MMSOptions.AbandonedRequestTimeout"},
		{"ISO WithHandshakeTimeout", DialOptions{ISO: []iso.Option{iso.WithHandshakeTimeout(-time.Second)}}, "iec61850: DialOptions.ISO: iso: WithHandshakeTimeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dials := 0
			tc.opts.Dialer = func(context.Context, string, string) (net.Conn, error) {
				dials++
				return nil, errors.New("dialled")
			}
			tc.opts.Retry = mms.RetryPolicy{MaxAttempts: 3}
			c, err := Dial(context.Background(), "192.0.2.1:102", tc.opts)
			if c != nil || !errors.Is(err, ErrInvalidArgument) || !errors.Is(err, mms.ErrInvalidArgument) {
				t.Errorf("Dial = %v, %v; want nil and an error matching ErrInvalidArgument and mms.ErrInvalidArgument", c, err)
			}
			if err != nil && !strings.HasPrefix(err.Error(), tc.prefix) {
				t.Errorf("Dial error %q, want it to begin with %q", err, tc.prefix)
			}
			if dials != 0 {
				t.Errorf("the Dialer was called %d times", dials)
			}
		})
	}
}
