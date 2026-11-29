// SPDX-License-Identifier: MIT

package iec61850

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"
)

// segmentFor is one segment of report seq of rptID: member sub of a data
// set of width members.
func segmentFor(rptID string, seq, sub uint32, more bool, width int) *ReportIndication {
	inc := make([]bool, width)
	inc[sub] = true
	return &ReportIndication{
		RptID: rptID, OptFlds: OptFldSeqNum | OptFldSegmentation, SeqNum: seq, SubSeqNum: sub, MoreSegments: more,
		Inclusion: inc, Values: []*Value{nil},
	}
}

// A subscription whose pattern matches several report control blocks
// receives their segments interleaved: each RptID is reassembled on its
// own (IEC 61850-7-2 clause 17.2.3.2.2.5, SqNum and SubSeqNum per RCB),
// and neither report is dropped.
func TestReportSegments_InterleavedRptIDs(t *testing.T) {
	s := segmentSubscription(0, time.Minute)
	steps := []*ReportIndication{
		segmentFor("A", 7, 0, true, 3),
		segmentFor("B", 7, 0, true, 3), // same SqNum, other RCB
		segmentFor("A", 7, 1, true, 3),
		segmentFor("B", 7, 1, true, 3),
		segmentFor("B", 7, 2, false, 3),
		segmentFor("A", 7, 2, false, 3),
	}
	var got []string
	for _, seg := range steps {
		if ri := s.handleSegment(seg); ri != nil {
			if len(ri.Values) != 3 {
				t.Fatalf("%s assembled with %d members, want 3", ri.RptID, len(ri.Values))
			}
			got = append(got, ri.RptID)
		}
	}
	if fmt.Sprint(got) != "[B A]" {
		t.Fatalf("assembled %v, want [B A]", got)
	}
	if n := s.Stats().PartialReportsDropped; n != 0 {
		t.Fatalf("PartialReportsDropped = %d, want 0", n)
	}
	if s.partials != nil || s.segBytes != 0 {
		t.Fatalf("after both reports: %d partial reports, %d bytes; want none", len(s.partials), s.segBytes)
	}
}

// At most maxPartialReports partial reports are buffered: one more drops
// the oldest, and the others still reassemble.
func TestReportSegments_PartialReportCap(t *testing.T) {
	s := segmentSubscription(0, time.Minute)
	for i := range maxPartialReports + 1 {
		s.handleSegment(segmentFor(fmt.Sprintf("r%d", i), 1, 0, true, 2))
	}
	if n := len(s.partials); n != maxPartialReports {
		t.Fatalf("%d partial reports, want %d", n, maxPartialReports)
	}
	if _, ok := s.partials["r0"]; ok {
		t.Fatal("the oldest partial report was kept")
	}
	if n := s.Stats().PartialReportsDropped; n != 1 {
		t.Fatalf("PartialReportsDropped = %d, want 1", n)
	}
	if ri := s.handleSegment(segmentFor("r1", 1, 1, false, 2)); ri == nil || len(ri.Values) != 2 {
		t.Fatalf("r1 assembled %+v, want 2 members", ri)
	}
	// r0's last segment finds no partial report: it starts none and is
	// not delivered as a whole report.
	if ri := s.handleSegment(segmentFor("r0", 1, 1, false, 2)); ri != nil && len(ri.Values) == 2 {
		t.Fatal("the dropped report was assembled")
	}
}

// MaxSegmentBytes is the budget of all partial reports of the
// subscription together: a partial report of another RptID that one
// report alone would fit in is dropped when the others fill it.
func TestReportSegments_BudgetShared(t *testing.T) {
	one := segmentSize(segmentFor("A", 1, 0, true, 2))
	s := segmentSubscription(2*one+one/2, time.Minute)
	s.handleSegment(segmentFor("A", 1, 0, true, 2))
	s.handleSegment(segmentFor("B", 1, 0, true, 2))
	s.handleSegment(segmentFor("C", 1, 0, true, 2)) // beyond the budget
	if n := s.Stats().PartialReportsDropped; n != 1 {
		t.Fatalf("PartialReportsDropped = %d, want 1", n)
	}
	if _, ok := s.partials["C"]; ok {
		t.Fatal("a partial report beyond the budget was started")
	}
	if s.segBytes != 2*one {
		t.Fatalf("segBytes = %d, want %d", s.segBytes, 2*one)
	}
	s.handleSegment(segmentFor("B", 2, 0, false, 2)) // ends B's partial report
	if s.segBytes != one {
		t.Fatalf("segBytes = %d after B ended, want %d", s.segBytes, one)
	}
	if ri := s.handleSegment(segmentFor("A", 1, 1, false, 2)); ri == nil || len(ri.Values) != 2 {
		t.Fatalf("A assembled %+v, want 2 members", ri)
	}
}

// The time limit of one partial report does not end another's.
func TestReportSegments_TimeLimitPerRptID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := segmentSubscription(0, time.Second)
		s.handleSegment(segmentFor("A", 1, 0, true, 2))
		time.Sleep(600 * time.Millisecond)
		s.handleSegment(segmentFor("B", 1, 0, true, 2))
		time.Sleep(600 * time.Millisecond) // A's limit has passed, B's not
		synctest.Wait()
		if n := s.Stats().PartialReportsDropped; n != 1 {
			t.Fatalf("PartialReportsDropped = %d, want 1 (A)", n)
		}
		if ri := s.handleSegment(segmentFor("B", 1, 1, false, 2)); ri == nil || len(ri.Values) != 2 {
			t.Fatalf("B assembled %+v, want 2 members", ri)
		}
		s.mu.Lock()
		s.resetAllSegmentsLocked()
		s.mu.Unlock()
	})
}
