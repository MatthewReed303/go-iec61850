// SPDX-License-Identifier: MIT

package iec61850

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"github.com/otfabric/go-iec61850/goose"
	"github.com/otfabric/go-iec61850/scl"
)

// The status values a peer's Operate writes may be members of a GOOSE
// data set. While the GoCB's Transport.Send or Metrics blocks, an
// Operate of another association on another member of that data set
// completes, and so does the Operate whose state is being sent: neither
// waits for the application's transport or hook (CONC-R02).
func TestGOOSE_OperateOnDataSetMemberHoldsNoOtherAssociation(t *testing.T) {
	for _, hook := range []string{"transport", "metrics"} {
		t.Run(hook, func(t *testing.T) {
			g := newHookGate()
			defer g.open() // before the cleanups, also when the test fails
			srv := operateGOOSEServer(t)
			opts := GOOSEOptions{Transport: goose.NewHub().NewPort(goose.MAC{})}
			if hook == "transport" {
				opts.Transport = gatedGOOSETransport{Transport: opts.Transport, g: g}
			} else {
				opts.Metrics = gatedGOOSEMetrics{g: g}
			}
			if _, err := srv.EnableGOOSE(opts); err != nil {
				t.Fatal(err)
			}
			a, b := controlClient(t, srv), controlClient(t, srv)
			ctx := waitCtx(t)
			g.armed.Store(true)
			first := make(chan error, 1)
			go func() {
				first <- a.Operate(ctx, Ref{LD: ctlLD, LN: "GGIO1", Path: []string{"SPCSO1"}}, OperateParams{CtlVal: BoolCtlVal(true)})
			}()
			g.waitEntered(t)
			var errB error
			if !finishes(func() {
				errB = b.Operate(ctx, Ref{LD: ctlLD, LN: "GGIO1", Path: []string{"SPCSO2"}}, OperateParams{CtlVal: BoolCtlVal(true)})
			}) {
				t.Errorf("%s held: the Operate of another association on a member of the same data set did not complete within 2s", hook)
			} else if errB != nil {
				t.Errorf("second Operate: %v", errB)
			}
			var errA error
			if !finishes(func() { errA = <-first }) {
				t.Errorf("%s held: the Operate whose state is being sent did not complete within 2s", hook)
			} else if errA != nil {
				t.Errorf("first Operate: %v", errA)
			}
			g.open()
			if v, _ := srv.ValueStore().Get(ctlLD + "/GGIO1$ST$SPCSO2$stVal").Bool(); !v {
				t.Error("SPCSO2 stVal not written")
			}
		})
	}
}

// operateGOOSEServer serves the interop GOOSE model with gcbBool's data
// set holding the stVal of SPCSO1 and SPCSO2, both direct-operate.
func operateGOOSEServer(t *testing.T) *Server {
	t.Helper()
	data, err := os.ReadFile("goose/testdata/interop-goose.cid")
	if err != nil {
		t.Fatal(err)
	}
	const from = `<DataSet name="dsGooseBool" desc="GOOSE dataset: one status point and its quality">
              <FCDA ldInst="InteropLD" prefix="" lnClass="GGIO" lnInst="1"
                    doName="SPS1" daName="stVal" fc="ST"/>
              <FCDA ldInst="InteropLD" prefix="" lnClass="GGIO" lnInst="1"
                    doName="SPS1" daName="q" fc="ST"/>`
	const to = `<DataSet name="dsGooseBool" desc="GOOSE dataset: two controlled status points">
              <FCDA ldInst="InteropLD" prefix="" lnClass="GGIO" lnInst="1"
                    doName="SPCSO1" daName="stVal" fc="ST"/>
              <FCDA ldInst="InteropLD" prefix="" lnClass="GGIO" lnInst="1"
                    doName="SPCSO2" daName="stVal" fc="ST"/>`
	if !bytes.Contains(data, []byte(from)) {
		t.Fatal("dsGooseBool not found in the CID")
	}
	doc, err := scl.Parse(strings.NewReader(strings.Replace(string(data), from, to, 1)))
	if err != nil {
		t.Fatal(err)
	}
	model, err := NewServerModelFromSCL(doc, "InteropIED", "")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(model, ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	for _, do := range []string{"GGIO1.SPCSO1", "GGIO1.SPCSO2"} {
		if err := srv.RegisterControl(ctlLD, do, CtlModelDirectNormal, ControlHandler{}); err != nil {
			t.Fatal(err)
		}
	}
	return srv
}
