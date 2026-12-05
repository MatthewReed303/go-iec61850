// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"sync"

	"github.com/otfabric/go-iec61850/internal/obs"
)

// The observers of a Server, [ServerOptions].OnConnect, OnDisconnect and
// SecurityEvents, are called on a lane of the association they observe
// (since v1.32.0): the association's goroutine, a control's background
// task or the accept loop queues the observation and goes on at once; the
// lane's goroutine calls the observer, in order, one call at a time. An
// observer that does not return holds only that lane: the association it
// observes is served on, and the other associations and the accept loop
// are not delayed. Each association has its own lane, so one peer's
// observations never take the place of another's.

// observerQueue is the number of SecurityEvents of one association that
// can wait for the observer; a SecurityEvent beyond it is dropped,
// counted, and announced by the next one queued (LostBefore). OnConnect
// and OnDisconnect have places of their own and are never dropped for
// SecurityEvents.
const observerQueue = 256

// observationKind is the observer an observation is for.
type observationKind uint8

const (
	observeConnect observationKind = iota + 1
	observeSecurity
	observeDisconnect
)

// observation is one call of an observer.
type observation struct {
	kind observationKind
	conn ConnectionEvent
	sec  SecurityEvent
}

// observerLane is the lane of one association (or of the server, for
// SecurityEvents without an association).
type observerLane struct {
	s *Server
	q *obs.Lane[observation]

	mu sync.Mutex
	// lost counts the SecurityEvents dropped since the last one queued.
	lost uint64
	// ended is set when the association's Serve has returned: the lane
	// may then leave the server's set once idle, and a later observation
	// (a CommandTermination of a background task) puts it back.
	ended bool
	// folded is the part of q's counts already added to the server's
	// totals when the lane left the set.
	folded obs.Stats
}

// observers is the set of lanes of a Server.
type observers struct {
	mu     sync.Mutex
	lanes  map[*observerLane]struct{}
	closed bool      // after Shutdown: new lanes drop what is queued
	gone   obs.Stats // counts of the lanes that left the set
	// flushAbandoned counts the lanes a Close stopped waiting for.
	flushAbandoned uint64
}

// observed reports whether any observer is set.
func (s *Server) observed() bool {
	return s.onConnect != nil || s.onDisconnect != nil || (s.sec != nil && s.sec.events != nil)
}

// newObserverLane returns a new lane in the server's set.
func (s *Server) newObserverLane() *observerLane {
	l := &observerLane{s: s}
	l.q = obs.New(observerQueue+2, l.deliver, nil, nil)
	o := &s.observers
	o.mu.Lock()
	defer o.mu.Unlock()
	o.sweepLocked()
	if o.closed {
		l.q.Shut()
	}
	if o.lanes == nil {
		o.lanes = make(map[*observerLane]struct{})
	}
	o.lanes[l] = struct{}{}
	return l
}

// sweepLocked removes the lanes of ended associations that are idle and
// adds their counts to gone; o.mu is held.
func (o *observers) sweepLocked() {
	for l := range o.lanes {
		l.mu.Lock()
		idle := l.ended && l.q.Idle()
		if idle {
			o.foldLocked(l)
			delete(o.lanes, l)
		}
		l.mu.Unlock()
	}
}

// foldLocked adds the counts of l not yet added to gone; o.mu and l.mu are
// held.
func (o *observers) foldLocked(l *observerLane) {
	st := l.q.Stats()
	o.gone = o.gone.Add(obs.Stats{
		Delivered: st.Delivered - l.folded.Delivered,
		Dropped:   st.Dropped - l.folded.Dropped,
		Recovered: st.Recovered - l.folded.Recovered,
		Exited:    st.Exited - l.folded.Exited,
		Abandoned: st.Abandoned - l.folded.Abandoned,
	})
	l.folded = st
}

// stats returns the counts of every lane of the server.
func (o *observers) stats() (st obs.Stats, flushAbandoned uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	st = o.gone
	for l := range o.lanes {
		l.mu.Lock()
		cur := l.q.Stats()
		st = st.Add(obs.Stats{
			Delivered: cur.Delivered - l.folded.Delivered,
			Dropped:   cur.Dropped - l.folded.Dropped,
			Recovered: cur.Recovered - l.folded.Recovered,
			Exited:    cur.Exited - l.folded.Exited,
			Abandoned: cur.Abandoned - l.folded.Abandoned,
		})
		l.mu.Unlock()
	}
	return st, o.flushAbandoned
}

// snapshot returns the lanes of the set and, when final, closes the set:
// lanes created afterwards drop what is queued.
func (o *observers) snapshot(final bool) []*observerLane {
	o.mu.Lock()
	defer o.mu.Unlock()
	if final {
		o.closed = true
	}
	out := make([]*observerLane, 0, len(o.lanes))
	for l := range o.lanes {
		out = append(out, l)
	}
	return out
}

// put queues v. A SecurityEvent is dropped, counted, when observerQueue
// of them wait; OnConnect and OnDisconnect are dropped only by a closed
// lane.
func (l *observerLane) put(v observation) {
	l.mu.Lock()
	if l.ended {
		// The lane may have left the set: put it back first, so that
		// Shutdown waits for what is queued now. The set's lock comes
		// first.
		l.mu.Unlock()
		o := &l.s.observers
		o.mu.Lock()
		l.mu.Lock()
		o.lanes[l] = struct{}{} // the set exists: l was created in it
		l.putLocked(v)
		l.mu.Unlock()
		o.mu.Unlock()
		return
	}
	l.putLocked(v)
	l.mu.Unlock()
}

// putLocked queues v; l.mu is held.
func (l *observerLane) putLocked(v observation) {
	if v.kind != observeSecurity {
		l.q.Put(v)
		return
	}
	if l.q.Len() >= observerQueue {
		l.q.Drop()
		l.lost++
		return
	}
	v.sec.LostBefore = l.lost
	if l.q.Put(v) {
		l.lost = 0
	} else {
		l.lost++
	}
}

// end records that the association's Serve has returned.
func (l *observerLane) end() {
	l.mu.Lock()
	l.ended = true
	l.mu.Unlock()
}

// deliver calls the observer of v on the lane's goroutine. A call that
// panics or calls runtime.Goexit is logged and counted; the lane goes on
// with the next observation.
func (l *observerLane) deliver(v observation) {
	s := l.s
	switch v.kind {
	case observeConnect:
		if s.onConnect != nil {
			s.cb.hook("OnConnect", s.onConnect, v.conn)
		}
	case observeDisconnect:
		if s.onDisconnect != nil {
			s.cb.hook("OnDisconnect", s.onDisconnect, v.conn)
		}
	case observeSecurity:
		s.sec.deliver(v.sec)
	}
}

// observerLaneKey is the context key of the lane of an association.
type observerLaneKey struct{}

// observerLaneOf returns the lane of the association of ctx, or nil.
func observerLaneOf(ctx context.Context) *observerLane {
	l, _ := ctx.Value(observerLaneKey{}).(*observerLane)
	return l
}

// FlushObservations waits until the observations queued before the call
// (the calls of [ServerOptions].OnConnect, OnDisconnect and
// SecurityEvents) have been delivered or dropped, or until ctx ends, and
// then returns ctx's error. Called from an observer, it does not wait for
// the lane it is called on. Since v1.32.0.
func (s *Server) FlushObservations(ctx context.Context) error {
	for _, l := range s.observers.snapshot(false) {
		if err := l.q.Flush(ctx); err != nil {
			return err
		}
	}
	return nil
}

// closeObservers delivers what the lanes hold within ctx. When final
// (Shutdown), the lanes of ended associations are closed: what they
// still hold when ctx ends is dropped, counted, and the lane is counted
// as abandoned; lanes created afterwards drop what is queued. The lanes
// of associations still served (Serve called by the application) are
// flushed and stay open for their OnDisconnect. It returns ctx's error
// when it stopped waiting.
func (s *Server) closeObservers(ctx context.Context, final bool) error {
	var first error
	for _, l := range s.observers.snapshot(final) {
		l.mu.Lock()
		ended := l.ended
		l.mu.Unlock()
		var err error
		if final && ended {
			err = l.q.Close(ctx) // counts itself in Abandoned
		} else if err = l.q.Flush(ctx); err != nil {
			s.observers.mu.Lock()
			s.observers.flushAbandoned++
			s.observers.mu.Unlock()
		}
		if err != nil && first == nil {
			first = err
		}
	}
	return first
}
