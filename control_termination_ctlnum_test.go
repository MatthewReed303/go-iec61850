// SPDX-License-Identifier: MIT

package iec61850

import (
	"testing"
	"time"

	"github.com/otfabric/go-mms"
)

func testOper(withOperTm bool, ctlNum *mms.Value) *mms.Value {
	m := []*mms.Value{mms.NewBoolean(true)}
	if withOperTm {
		m = append(m, mms.NewUTCTime(time.Unix(0, 0).UTC()))
	}
	m = append(m, mms.NewStructure([]*mms.Value{mms.NewInteger(3), mms.NewOctetString([]byte{1})}), ctlNum,
		mms.NewUTCTime(time.Unix(0, 0).UTC()), mms.NewBoolean(false), mms.NewBitStringWithLength([]byte{0}, 2))
	return mms.NewStructure(m)
}

func TestOperCtlNum(t *testing.T) {
	for name, tc := range map[string]struct {
		oper *mms.Value
		want uint8
		ok   bool
	}{
		"without operTm":   {testOper(false, mms.NewUnsigned(7)), 7, true},
		"with operTm":      {testOper(true, mms.NewUnsigned(9)), 9, true},
		"nil":              {nil, 0, false},
		"not a structure":  {mms.NewBoolean(true), 0, false},
		"too short":        {mms.NewStructure([]*mms.Value{mms.NewBoolean(true), mms.NewBoolean(true)}), 0, false},
		"nil member":       {mms.NewStructure([]*mms.Value{mms.NewBoolean(true), nil, mms.NewUnsigned(1)}), 0, false},
		"no origin":        {mms.NewStructure([]*mms.Value{mms.NewBoolean(true), mms.NewBoolean(true), mms.NewUnsigned(1)}), 0, false},
		"ctlNum signed":    {testOper(false, mms.NewInteger(1)), 0, false},
		"ctlNum too large": {testOper(false, mms.NewUnsigned(256)), 0, false},
		"origin last": {mms.NewStructure([]*mms.Value{mms.NewBoolean(true), mms.NewUTCTime(time.Unix(0, 0)),
			mms.NewStructure(nil)}), 0, false},
	} {
		got, ok := operCtlNum(tc.oper)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s: operCtlNum = %d, %v; want %d, %v", name, got, ok, tc.want, tc.ok)
		}
	}
}

// IEC 61850-8-1 20.9.2: each OperateWait has a watch of its own on the
// Oper and takes the CommandTermination whose Oper carries its ctlNum;
// one with another ctlNum ends another operate of the control. An Oper
// without a decodable ctlNum is taken.
func TestTermination_ByCtlNum(t *testing.T) {
	c := &Client{logger: discardLogger()}
	oper := mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: "LD", ItemID: "GGIO1$CO$SPCSO1$Oper"}
	key := controlKey("LD", "GGIO1$CO$SPCSO1$Oper")
	report := func(v *mms.Value) *mms.InformationReportIndication {
		return &mms.InformationReportIndication{Variables: []mms.ObjectName{oper}, Values: []*mms.Value{v}}
	}
	if term, ok := c.termination(report(testOper(false, mms.NewUnsigned(2))), key, "LD/GGIO1.SPCSO1", 2); !ok || !term.Positive() {
		t.Errorf("termination of ctlNum 2 = %+v, %v", term, ok)
	}
	if _, ok := c.termination(report(testOper(false, mms.NewUnsigned(42))), key, "LD/GGIO1.SPCSO1", 2); ok {
		t.Error("termination of ctlNum 42 taken by the operate of ctlNum 2")
	}
	if _, ok := c.termination(report(mms.NewBoolean(true)), key, "LD/GGIO1.SPCSO1", 3); !ok {
		t.Error("Oper without ctlNum not taken")
	}
	other := mms.ObjectName{Scope: mms.ObjectScopeDomain, Domain: "LD", ItemID: "GGIO1$CO$SPCSO2$Oper"}
	if _, ok := c.termination(&mms.InformationReportIndication{Variables: []mms.ObjectName{other}, Values: []*mms.Value{mms.NewBoolean(true)}}, key, "r", 0); ok {
		t.Error("termination of another control taken")
	}
	if _, ok := c.termination(&mms.InformationReportIndication{Variables: []mms.ObjectName{oper}, Values: nil}, key, "r", 0); ok {
		t.Error("report with mismatched variables and values taken")
	}
}
