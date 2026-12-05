// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
)

// A control request the Authorizer refuses never holds the control: while
// the refused client's decision, or the observer of its refusal, is held,
// another client's Operate of a direct control, Select of an SBO control
// and SelectWithValue of an SBO control with enhanced security are carried
// out. The access authority is decided on receipt, before the control
// leaves its state (IEC 61850-7-2:2010 20.2.1, 20.2.2 a), 20.3.3 a)).
// The times are the fake time of the synctest bubble.
func TestControl_RefusedRequestHoldsNoControl(t *testing.T) {
	for _, held := range []string{"Authorizer", "SecurityEvents"} {
		for _, svc := range []string{"Operate", "Select", "SelectWithValue"} {
			t.Run(held+"/"+svc, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHoldCalls()
					defer h.open()
					// The first association that asks for a control is A;
					// its requests are refused.
					var aConn atomic.Pointer[mms.ServerConn]
					refusedByA := func(req AuthorizationRequest) bool {
						if req.Control == nil {
							return false
						}
						aConn.CompareAndSwap(nil, req.Conn)
						return aConn.Load() == req.Conn
					}
					opts := ServerOptions{
						Authorize: func(_ context.Context, req AuthorizationRequest) error {
							if refusedByA(req) {
								if held == "Authorizer" {
									h.hold()
								}
								return errPolicy
							}
							return nil
						},
						SecurityEvents: func(e SecurityEvent) {
							if held == "SecurityEvents" && e.Kind == SecurityDecision && e.Err != nil {
								h.hold()
							}
						},
					}
					srv := refusedControlServer(t, opts)
					ln := newClosingListener()
					served := make(chan error, 1)
					go func() { served <- srv.ListenAndServe(context.Background(), ln) }()
					defer func() {
						h.open()
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						_ = srv.Shutdown(ctx)
						if err := <-served; !errors.Is(err, mms.ErrServerClosed) {
							t.Errorf("ListenAndServe = %v, want %v", err, mms.ErrServerClosed)
						}
					}()
					a, _, err := associate(t, ln)
					if err != nil {
						t.Fatal(err)
					}
					b, _, err := associate(t, ln)
					if err != nil {
						t.Fatal(err)
					}

					ref, p := refusedControlCase(svc)
					pa := p
					pa.Origin = &Origin{OrCat: OrCatStationControl, OrIdent: []byte("A")}
					aDone := make(chan error, 1)
					go func() { aDone <- runControl(a, svc, ref, pa) }()
					<-h.entered

					pb := p
					pb.Origin = &Origin{OrCat: OrCatStationControl, OrIdent: []byte("B")}
					if err := runControl(b, svc, ref, pb); err != nil {
						t.Errorf("%s of B while A's refused %s is held = %v, want carried out", svc, held, err)
					}
					h.open()
					if err := <-aDone; err == nil || errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("%s of A = %v, want refused", svc, err)
					}
				})
			})
		}
	}
}

// refusedControlServer serves the spec control model with a direct
// control with normal security (DPCSO1), an SBO control with normal
// security (SPCSO2), an SBO control with enhanced security (SPCSO3) and a
// direct control whose Oper has operTm (SPCTm).
func refusedControlServer(t *testing.T, opts ServerOptions) *Server {
	t.Helper()
	model, err := NewServerModelFromSCL(specControlSCL(t, specCF{}), "InteropIED", "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(model, opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		do string
		m  CtlModel
	}{{"GGIO1.DPCSO1", CtlModelDirectNormal}, {"GGIO1.SPCSO2", CtlModelSBONormal}, {"GGIO1.SPCSO3", CtlModelSBOEnhanced}, {"GGIO1.SPCTm", CtlModelDirectNormal}} {
		if err := srv.RegisterControl(ctlLD, c.do, c.m, ControlHandler{}); err != nil {
			t.Fatal(err)
		}
	}
	return srv
}

// refusedControlCase returns the control and parameters of a case.
func refusedControlCase(svc string) (Ref, OperateParams) {
	ref := ctlDPC
	switch svc {
	case "Select":
		ref = ctlSBO
	case "SelectWithValue":
		ref = ctlSBOw
	}
	r, err := ParseRef(ref)
	if err != nil {
		panic(err)
	}
	return r, boolParams(1)
}

// runControl runs the control service svc on c within 5 s of fake time.
// A Select (a Read of SBO) whose answer names no control is a refusal.
func runControl(c *Client, svc string, ref Ref, p OperateParams) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	switch svc {
	case "Select":
		got, err := c.Select(ctx, ref)
		if err == nil && got == "" {
			err = errors.New("select refused")
		}
		return err
	case "SelectWithValue":
		return c.SelectWithValue(ctx, ref, p)
	default:
		return c.Operate(ctx, ref, p)
	}
}

// A request the Authorizer allows after a slow decision is checked again
// against the control's state: another client that selected or operated
// meanwhile wins, and the late request is refused as the control model
// says. An Operate the Authorizer refuses to the client holding an SBO
// selection ends that selection.
func TestControl_DecisionThenStateCheckedAgain(t *testing.T) {
	for _, svc := range []string{"Operate", "SelectWithValue"} {
		t.Run(svc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHoldCalls()
				defer h.open()
				var aConn atomic.Pointer[mms.ServerConn]
				srv := refusedControlServer(t, ServerOptions{
					Authorize: func(_ context.Context, req AuthorizationRequest) error {
						if req.Control != nil && aConn.CompareAndSwap(nil, req.Conn) {
							h.hold() // A's first decision is slow, then allows
						}
						return nil
					},
				})
				ln := newClosingListener()
				served := make(chan error, 1)
				go func() { served <- srv.ListenAndServe(context.Background(), ln) }()
				defer func() {
					h.open()
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = srv.Shutdown(ctx)
					if err := <-served; !errors.Is(err, mms.ErrServerClosed) {
						t.Errorf("ListenAndServe = %v, want %v", err, mms.ErrServerClosed)
					}
				}()
				a, _, err := associate(t, ln)
				if err != nil {
					t.Fatal(err)
				}
				b, _, err := associate(t, ln)
				if err != nil {
					t.Fatal(err)
				}
				ref, p := refusedControlCase(svc)
				if svc == "Operate" {
					// A time activated operate keeps the control in
					// WaitActivation.
					ref = mustParseRefNoT(ctlTm)
					p.OperTm = time.Now().Add(time.Hour)
				}
				aDone := make(chan error, 1)
				go func() { aDone <- runControl(a, svc, ref, p) }()
				<-h.entered
				if err := runControl(b, svc, ref, p); err != nil {
					t.Fatalf("%s of B during A's decision = %v", svc, err)
				}
				h.open()
				want := AddCauseCommandAlreadyExec
				if svc == "SelectWithValue" {
					want = AddCauseObjectAlreadySelected
				}
				var ce *ControlError
				if err := <-aDone; !errors.As(err, &ce) || ce.AddCause != want {
					t.Errorf("%s of A after its decision = %v, want AddCause %v", svc, err, want)
				}
			})
		})
	}
	t.Run("refused operate of the selecting client", func(t *testing.T) {
		srv := refusedControlServer(t, ServerOptions{
			Authorize: func(_ context.Context, req AuthorizationRequest) error {
				if req.Service == ACSIOperate {
					return errPolicy
				}
				return nil
			},
		})
		c, _ := secPair(t, srv)
		ctx := waitCtx(t)
		ref, p := refusedControlCase("SelectWithValue")
		if err := c.SelectWithValue(ctx, ref, p); err != nil {
			t.Fatal(err)
		}
		if st := ctlState(srv, ctlSBOw); st != ctlReady {
			t.Fatalf("state after SelectWithValue = %v", st)
		}
		if err := c.Operate(ctx, ref, p); err == nil {
			t.Fatal("refused Operate carried out")
		}
		if st := ctlState(srv, ctlSBOw); st != ctlUnselected {
			t.Errorf("state after the refused Operate of the selecting client = %v, want unselected", st)
		}
	})
}
