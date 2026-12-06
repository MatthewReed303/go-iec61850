// SPDX-License-Identifier: MIT

package goose

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-mms"
)

// A frame the order rules reject (out of order) neither refreshes the
// stream's TimeAllowedToLive supervision nor sets its status. A
// publisher that restarts with a T that is not after the last accepted
// one has its frames rejected while that TimeAllowedToLive runs (a lower
// stNum needs a later T then); the stream times out, and its next lower
// stNum is taken as a restart. The times are the fake time of the
// synctest bubble.

// streamLog records the events of a subscription with the bubble's time.
type streamLog struct {
	mu     sync.Mutex
	events []loggedEvent
}

type loggedEvent struct {
	at    time.Duration // since start
	kind  EventKind
	st    uint32
	isNew bool
}

func (l *streamLog) handler(start time.Time) func(Event) {
	return func(e Event) {
		l.mu.Lock()
		defer l.mu.Unlock()
		var st uint32
		if e.Frame != nil {
			st = e.Frame.PDU.StNum
		}
		l.events = append(l.events, loggedEvent{at: time.Since(start), kind: e.Kind, st: st, isNew: e.NewState})
	}
}

func (l *streamLog) snapshot() []loggedEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]loggedEvent(nil), l.events...)
}

// supervisedFrame is a frame of gcb1 with a TimeAllowedToLive of tal.
func supervisedFrame(t *testing.T, st, sq uint32, ts time.Time, tal time.Duration) []byte {
	t.Helper()
	return mustEncode(t, &Frame{Dst: testDst, AppID: 0x1000, PDU: PDU{
		GocbRef: "LD/LLN0$GO$gcb1", TimeAllowedToLive: uint32(tal / time.Millisecond), DatSet: "LD/LLN0$ds1", GoID: "gcb1",
		T: ts, StNum: st, SqNum: sq, ConfRev: 1, AllData: []*mms.Value{mms.NewInteger(int64(st))},
	}})
}

// supervisedSubscription subscribes to gcb1 on a subscriber of no
// transport and logs its events.
func supervisedSubscription(t *testing.T, start time.Time) (*Subscriber, *Subscription, *streamLog) {
	t.Helper()
	s, err := NewSubscriber(NewHub().NewPort(MAC{}), SubscriberConfig{})
	if err != nil {
		t.Fatal(err)
	}
	l := &streamLog{}
	sub, err := s.Subscribe(SubscriptionConfig{
		GocbRef: "LD/LLN0$GO$gcb1", ConfRev: 1,
		Members: []mms.TypeSpec{{Type: mms.ValueTypeInteger}},
		Handler: l.handler(start),
	})
	if err != nil {
		t.Fatal(err)
	}
	return s, sub, l
}

func streamStatus(t *testing.T, sub *Subscription) Status {
	t.Helper()
	sv := sub.Supervision()
	if len(sv) != 1 {
		t.Fatalf("%d streams supervised, want 1", len(sv))
	}
	return sv[0].Status
}

// A publisher that restarts at stNum 1 with a T equal to or earlier than
// that of its last state (stNum 5) and retransmits every 300 ms: while the
// TimeAllowedToLive (2 s) of state 5 runs its frames are out of order and
// nothing is delivered; at 2 s the stream times out, although frames keep
// arriving; the next frame is a restart and is delivered.
func TestSupervision_RejectedFramesLetTheStreamTimeOut(t *testing.T) {
	last := time.Unix(1_800_000_000, 0)
	const tal = 2 * time.Second
	for _, tc := range []struct {
		name string
		t    time.Time
	}{{"equal T", last}, {"earlier T", last.Add(-time.Hour)}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				s, sub, l := supervisedSubscription(t, start)
				defer func() { _ = s.Close() }()
				s.HandleFrame(supervisedFrame(t, 5, 0, last, tal))
				synctest.Wait()
				for sq := uint32(0); sq < 20; sq++ {
					time.Sleep(300 * time.Millisecond) // never at a multiple of 2 s
					s.HandleFrame(supervisedFrame(t, 1, sq, tc.t, tal))
					synctest.Wait()
					if time.Since(start) < tal {
						if st := streamStatus(t, sub); st != StatusOK {
							t.Errorf("at %v: status %v while state 5's TimeAllowedToLive runs, want ok", time.Since(start), st)
						}
					}
				}

				var timeoutAt, restartAt time.Duration = -1, -1
				var outOfOrder int
				var newStates []uint32
				for _, e := range l.snapshot() {
					switch {
					case e.kind == EventTimeout && timeoutAt < 0:
						timeoutAt = e.at
					case e.kind == EventRestart && restartAt < 0:
						restartAt = e.at
					case e.kind == EventOutOfOrder:
						outOfOrder++
						if e.at >= tal {
							t.Errorf("a frame at %v out of order, after state 5's TimeAllowedToLive passed", e.at)
						}
					case e.kind == EventMessage && e.isNew:
						newStates = append(newStates, e.st)
						if e.st != 5 && e.at < tal {
							t.Errorf("state %d delivered at %v, while state 5's TimeAllowedToLive ran", e.st, e.at)
						}
					}
				}
				if timeoutAt != tal {
					t.Errorf("the stream timed out at %v (-1: never), want %v: rejected frames must not keep it alive", timeoutAt, tal)
				}
				if want := 6; outOfOrder != want { // the frames at 0.3 .. 1.8 s
					t.Errorf("%d frames out of order, want %d", outOfOrder, want)
				}
				if want := 2100 * time.Millisecond; restartAt != want {
					t.Errorf("restart reported at %v (-1: never), want %v (the first frame after the timeout)", restartAt, want)
				}
				if len(newStates) != 2 || newStates[0] != 5 || newStates[1] != 1 {
					t.Errorf("new states delivered %v, want [5 1]", newStates)
				}
				if st := streamStatus(t, sub); st != StatusOK {
					t.Errorf("status %v after the restart, want ok", st)
				}
			})
		})
	}
}

// While the TimeAllowedToLive of the last accepted state runs, a frame of
// a lower stNum, or of the same stNum and a lower sqNum, whose T is not
// after the last accepted T is out of order: it is not delivered, does
// not restart the stream and leaves the status as it was.
func TestSupervision_LowerNumbersWithinTimeAllowedToLive(t *testing.T) {
	last := time.Unix(1_800_000_000, 0)
	const tal = time.Minute
	for _, tc := range []struct {
		name   string
		st, sq uint32
		t      time.Time
	}{
		{"lower stNum, equal T", 1, 0, last},
		{"lower stNum, earlier T", 4, 0, last.Add(-time.Second)},
		{"lower sqNum, equal T", 5, 1, last},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				s, sub, l := supervisedSubscription(t, start)
				defer func() { _ = s.Close() }()
				s.HandleFrame(supervisedFrame(t, 5, 3, last, tal))
				for range 10 {
					time.Sleep(time.Second)
					s.HandleFrame(supervisedFrame(t, tc.st, tc.sq, tc.t, tal))
				}
				synctest.Wait()
				var outOfOrder int
				for _, e := range l.snapshot() {
					switch {
					case e.kind == EventOutOfOrder:
						outOfOrder++
					case e.kind == EventRestart, e.kind == EventMessage && e.isNew && e.st != 5:
						t.Errorf("at %v: %v of stNum %d", e.at, e.kind, e.st)
					}
				}
				if outOfOrder != 10 {
					t.Errorf("%d frames out of order, want 10", outOfOrder)
				}
				if st := streamStatus(t, sub); st != StatusOK {
					t.Errorf("status %v, want ok", st)
				}
				sv := sub.Supervision()[0]
				if sv.LastStNum != 5 || sv.LastSqNum != 3 {
					t.Errorf("last accepted stNum %d sqNum %d, want 5 and 3", sv.LastStNum, sv.LastSqNum)
				}
			})
		})
	}
}

// After the stream timed out, a frame of the last accepted stNum and a
// lower sqNum, with a T that is not later, is a restart of a publisher
// that persisted stNum; one of the same sqNum is a duplicate.
func TestSupervision_SameStNumAfterTimeout(t *testing.T) {
	last := time.Unix(1_800_000_000, 0)
	const tal = 2 * time.Second
	for _, tc := range []struct {
		name string
		sq   uint32
		want EventKind
	}{{"lower sqNum", 0, EventRestart}, {"same sqNum", 3, EventDuplicate}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				s, sub, l := supervisedSubscription(t, start)
				defer func() { _ = s.Close() }()
				s.HandleFrame(supervisedFrame(t, 5, 3, last, tal))
				time.Sleep(tal + time.Second)
				synctest.Wait()
				if st := streamStatus(t, sub); st != StatusTimeout {
					t.Fatalf("status %v after the TimeAllowedToLive, want timeout", st)
				}
				s.HandleFrame(supervisedFrame(t, 5, tc.sq, last, tal))
				synctest.Wait()
				kinds := map[EventKind]int{}
				for _, e := range l.snapshot() {
					if e.at > tal {
						kinds[e.kind]++
					}
				}
				if kinds[tc.want] != 1 || kinds[EventRestart]+kinds[EventDuplicate] != 1 {
					t.Errorf("events after the timeout %v, want one %v", kinds, tc.want)
				}
				if st := streamStatus(t, sub); st != StatusOK {
					t.Errorf("status %v, want ok", st)
				}
			})
		})
	}
}
