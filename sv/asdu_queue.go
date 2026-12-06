// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-iec61850/internal/oncall"
)

// DefaultASDUQueue is the default of SubscriptionConfig.ASDUQueue: the
// number of received frames whose accepted ASDUs wait for OnASDU. At the
// 4000 frames per second of a 9-2LE stream of 80 samples per period
// (50 Hz) it holds 64 ms; at the 2400 frames per second of IEC 61869-9's
// 4800 samples per second with two ASDUs per frame, about 107 ms. Each
// queued frame holds a copy of its ASDUs (at most one Ethernet frame of
// octets), made into buffers that are reused.
const DefaultASDUQueue = 256

// DefaultCloseTimeout bounds how long [Subscription.Close] and
// [Subscriber.Close] wait for an OnASDU call in progress to return, and
// how long [Publisher.Close] and [Publisher.CloseContext] drain the
// publisher (since v1.36.0).
const DefaultCloseTimeout = 5 * time.Second

// asduQueue hands the accepted ASDUs of a subscription to OnASDU on a
// goroutine of the subscription, so that the goroutine that receives the
// frames (Run's) never runs application code. The goroutine is started
// when a frame is queued and none runs, and ends once the queue has been
// empty for asduIdleExit, or at Close: a subscription whose stream
// stopped has none, and one that receives a stream starts it once. The receiving goroutine
// copies a frame into a free slot and queues it; when no slot is free
// the frame's ASDUs are dropped, counted in Stats.QueueDrops, and the
// next ASDU of the stream that is queued announces them in
// Sample.Dropped. The slots and their buffers are reused, so a
// subscription whose OnASDU keeps up allocates nothing per frame once
// its buffers have grown to the frame size.
type asduQueue struct {
	sub *Subscription

	mu      sync.Mutex
	slots   []asduSlot
	free    []int // indexes of the free slots, the last freed on top
	fifo    []int // ring of the queued slots
	head    int
	n       int
	closed  bool
	running bool          // a delivery goroutine runs
	idleCh  chan struct{} // made by wait, closed when the goroutine ends
	wake    chan struct{} // a frame was queued, or the queue was closed
	timer   *time.Timer   // the idle exit; only the goroutine uses it

	stopped atomic.Bool  // set by close: no further OnASDU call starts
	self    oncall.Group // the delivery goroutine, for a Close from OnASDU

	// Delivery-goroutine state; a goroutine restarted after a Goexit
	// takes it over (the go statement orders the accesses).
	smp Sample
	pos int // the next delivery of the slot at the head
}

// asduSlot is a received frame, copied, and the ASDUs of it to deliver.
type asduSlot struct {
	frame Frame
	asdus []ASDU
	buf   []byte
	vlan  VLAN
	now   time.Time
	dl    []asduDelivery
}

type asduDelivery struct {
	idx           int
	key           StreamKey
	lost, dropped int
}

// pendingASDU is an ASDU accepted for OnASDU while its frame is
// processed; the receiving goroutine queues the frame afterwards.
type pendingASDU struct {
	idx  int
	key  StreamKey
	lost int
	st   *stream
}

func newASDUQueue(sub *Subscription, n int) *asduQueue {
	q := &asduQueue{
		sub:   sub,
		slots: make([]asduSlot, n),
		free:  make([]int, n),
		fifo:  make([]int, n),
		wake:  make(chan struct{}, 1),
		timer: time.NewTimer(asduIdleExit),
	}
	q.timer.Stop()
	for i := range q.free {
		q.free[i] = n - 1 - i // slot 0 on top
	}
	return q
}

// put queues the ASDUs of pend, which belong to f, or drops them when
// no slot is free. Only the receiving goroutine calls it. The frame is
// copied with q.mu held: the delivery goroutine takes q.mu only between
// frames, never while it calls OnASDU.
func (q *asduQueue) put(f *Frame, now time.Time, pend []pendingASDU) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	if len(q.free) == 0 {
		q.mu.Unlock()
		q.drop(pend)
		return
	}
	i := q.free[len(q.free)-1]
	q.free = q.free[:len(q.free)-1]
	sl := &q.slots[i]
	sl.fill(f)
	sl.now = now
	sl.dl = sl.dl[:0]
	for _, p := range pend {
		sl.dl = append(sl.dl, asduDelivery{idx: p.idx, key: p.key, lost: p.lost, dropped: p.st.dropped})
		p.st.dropped = 0
	}
	q.fifo[(q.head+q.n)%len(q.fifo)] = i
	q.n++
	start := !q.running
	q.running = true
	q.mu.Unlock()
	if start {
		go q.run()
		return
	}
	signal(q.wake)
}

// asduIdleExit is how long the delivery goroutine waits for a frame
// before it ends.
const asduIdleExit = time.Second

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// drop counts the ASDUs of pend as dropped by the queue.
func (q *asduQueue) drop(pend []pendingASDU) {
	sub := q.sub
	sub.mu.Lock()
	for _, p := range pend {
		p.st.st.QueueDrops++
	}
	sub.mu.Unlock()
	for _, p := range pend {
		p.st.dropped++
	}
}

// fill copies f into the slot's own buffers.
func (sl *asduSlot) fill(f *Frame) {
	sl.frame = *f
	sl.frame.strs = nil
	if f.VLAN != nil {
		sl.vlan = *f.VLAN
		sl.frame.VLAN = &sl.vlan
	}
	sl.buf = append(sl.buf[:0], f.PDU.Security...)
	for i := range f.PDU.ASDUs {
		sl.buf = append(sl.buf, f.PDU.ASDUs[i].Sample...)
	}
	sl.asdus = append(sl.asdus[:0], f.PDU.ASDUs...)
	off := len(f.PDU.Security)
	if f.PDU.Security != nil {
		sl.frame.PDU.Security = sl.buf[:off:off]
	}
	for i := range sl.asdus {
		s := f.PDU.ASDUs[i].Sample
		if s != nil {
			sl.asdus[i].Sample = sl.buf[off : off+len(s) : off+len(s)]
		}
		off += len(s)
	}
	sl.frame.PDU.ASDUs = sl.asdus
}

// run is the delivery goroutine. It delivers the queued frames in order
// and ends when the queue has been empty for asduIdleExit or is closed;
// after close it starts no
// further OnASDU call and drops what is queued. A call of
// runtime.Goexit ends it: the call is counted in CallbacksRecovered and
// a new goroutine goes on with the next ASDU.
func (q *asduQueue) run() { oncall.Run(oncall.ASDU, &q.self, q.deliver) }

// deliver is the body of run.
func (q *asduQueue) deliver() {
	returned := false
	defer func() {
		if !returned {
			q.sub.recovered.Add(1)
			q.sub.s.logger.Error("sv: OnASDU callback called runtime.Goexit")
			go q.run()
		}
	}()
	for {
		q.mu.Lock()
		if q.n == 0 && !q.closed {
			q.mu.Unlock()
			q.timer.Reset(asduIdleExit)
			select {
			case <-q.wake:
				q.timer.Stop()
				continue
			case <-q.timer.C:
			}
			q.mu.Lock() // a frame queued meanwhile is delivered below
		}
		if q.n == 0 || q.closed {
			for ; q.n > 0; q.n-- {
				q.free = append(q.free, q.fifo[q.head])
				q.head = (q.head + 1) % len(q.fifo)
			}
			q.running = false
			if q.idleCh != nil {
				close(q.idleCh)
				q.idleCh = nil
			}
			q.mu.Unlock()
			returned = true
			return
		}
		i := q.fifo[q.head]
		q.mu.Unlock()

		sl := &q.slots[i]
		for q.pos < len(sl.dl) && !q.stopped.Load() {
			d := sl.dl[q.pos]
			q.pos++
			q.smp = Sample{Stream: d.key, Received: sl.now, Frame: &sl.frame, Index: d.idx,
				ASDU: &sl.frame.PDU.ASDUs[d.idx], Lost: d.lost, Dropped: d.dropped}
			q.sub.callOnASDU(&q.smp)
		}
		q.pos = 0

		q.mu.Lock()
		q.head = (q.head + 1) % len(q.fifo)
		q.n--
		q.free = append(q.free, i)
		q.mu.Unlock()
	}
}

// close stops the queue: no further OnASDU call starts, and the queued
// frames are not delivered.
func (q *asduQueue) close() {
	q.stopped.Store(true)
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	signal(q.wake)
}

// wait waits for the delivery goroutine to end, until ctx is done and at
// most 5 s; a wait that ends first is counted in CloseAbandoned. It does
// not wait when called from OnASDU; called from the OnASDU of another
// subscription while this one delivers, it cannot tell the two apart and
// does not wait either, counted in CloseAbandoned. Once the queue is
// closed the goroutine ends when the OnASDU call in progress, if any,
// returns.
func (q *asduQueue) wait(ctx context.Context) error {
	q.mu.Lock()
	if !q.running {
		q.mu.Unlock()
		return nil
	}
	if q.idleCh == nil {
		q.idleCh = make(chan struct{})
	}
	idle := q.idleCh
	q.mu.Unlock()
	switch oncall.Self(oncall.ASDU, &q.self) {
	case oncall.Own:
		return nil
	case oncall.Maybe:
		q.sub.closeAbandoned.Add(1)
		return nil
	case oncall.Elsewhere:
		// Not recognised as one of the caller's own: wait, bounded, below.
	}
	if err := oncall.Wait(ctx, idle); err != nil {
		q.sub.closeAbandoned.Add(1)
		return err
	}
	return nil
}

// idle reports whether no frame is queued or being delivered.
func (q *asduQueue) idle() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.n == 0
}

// isRunning reports whether a delivery goroutine runs.
func (q *asduQueue) isRunning() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.running
}
