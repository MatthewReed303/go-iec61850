// SPDX-License-Identifier: MIT

package iec61850

import "testing"

// Segments whose values, data references or reason codes do not match
// their inclusion bitstring do not form a report: assembleSegments
// returns nil and the caller counts it as dropped.
func TestAssembleSegmentsCardinalityMismatch(t *testing.T) {
	seg := func(opt OptFlds, values, refs, reasons int) *ReportIndication {
		return &ReportIndication{
			RptID: "r", OptFlds: opt, Inclusion: []bool{true, false},
			Values:         make([]*Value, values),
			DataReferences: make([]string, refs),
			ReasonCodes:    make([]ReasonCode, reasons),
		}
	}
	cases := map[string]*ReportIndication{
		"values":       seg(0, 2, 0, 0),
		"data refs":    seg(OptFldDataRef, 1, 2, 0),
		"reason codes": seg(OptFldReasonCode, 1, 0, 2),
	}
	for name, bad := range cases {
		t.Run(name, func(t *testing.T) {
			s := &ReportSubscription{client: &Client{logger: discardLogger()}}
			if got := s.assembleSegments([]*ReportIndication{bad}); got != nil {
				t.Errorf("assembleSegments = %+v, want nil", got)
			}
		})
	}
}

// Releasing or dropping the partial report of an RptID that has none is
// a no-op and counts nothing.
func TestDropPartialWithoutPartial(t *testing.T) {
	s := &ReportSubscription{client: &Client{logger: discardLogger()}}
	s.mu.Lock()
	s.dropPartialLocked("absent")
	s.mu.Unlock()
	if n := s.partialDropped.Load(); n != 0 {
		t.Errorf("partialDropped = %d, want 0", n)
	}
}

// The interceptor lets a nil report through without consuming it.
func TestInterceptControlReportNil(t *testing.T) {
	c := &Client{logger: discardLogger()}
	if c.interceptControlReport(nil) {
		t.Error("interceptControlReport(nil) consumed the report")
	}
}
