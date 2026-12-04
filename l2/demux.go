// SPDX-License-Identifier: MIT

package l2

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// EtherTypeOf returns the EtherType of an Ethernet frame, looking
// through one 802.1Q tag. ok is false when the frame is too short.
func EtherTypeOf(frame []byte) (etherType uint16, ok bool) {
	if len(frame) < 14 {
		return 0, false
	}
	et := binary.BigEndian.Uint16(frame[12:14])
	if et == EtherTypeVLAN {
		if len(frame) < 18 {
			return 0, false
		}
		et = binary.BigEndian.Uint16(frame[16:18])
	}
	return et, true
}

// DefaultDemuxQueue is the per-port receive queue length of a [Demux].
const DefaultDemuxQueue = 4096

// Demux shares one [Transport] between several receivers, for example a
// GOOSE and a Sampled Values subscriber on the same raw socket. A
// background goroutine receives from the transport and hands each frame
// to every port registered for its EtherType (one 802.1Q tag is looked
// through); frames of other EtherTypes are discarded. Sends go straight
// to the shared transport.
//
// Each port has a bounded queue; when a slow receiver lets it fill up,
// further frames for that port are dropped and counted in
// [DemuxStats].Overflow, so one receiver never blocks another.
//
// The queues are bounded by frame count only, not by octets: a port
// holds up to its queue length of frames of whatever size the transport
// returns (on a raw socket up to the interface MTU plus headers, so a
// full default queue of 1500-octet frames is about 6 MiB, and more with
// jumbo frames). Choose the queue length of [NewDemux] for the memory a
// receiver that stops reading may hold.
type Demux struct {
	t     Transport
	queue int

	mu     sync.RWMutex
	ports  []*DemuxPort
	err    error // terminal receive error
	done   chan struct{}
	closed bool

	received, unmatched, overflow, closeAbandoned atomic.Uint64
}

// DemuxStats counts demultiplexer activity.
type DemuxStats struct {
	// Received counts frames received from the shared transport.
	Received uint64

	// Unmatched counts frames no port was registered for.
	Unmatched uint64

	// Overflow counts frames dropped because a port queue was full.
	Overflow uint64

	// CloseAbandoned counts the [Demux.CloseContext] calls that returned
	// at their context before the transport's Close or the receive
	// goroutine had ended.
	CloseAbandoned uint64
}

// NewDemux starts demultiplexing t. The Demux owns t: [Demux.Close]
// closes it. queue is the per-port queue length; values below 1 mean
// [DefaultDemuxQueue].
func NewDemux(t Transport, queue int) *Demux {
	if queue < 1 {
		queue = DefaultDemuxQueue
	}
	d := &Demux{t: t, queue: queue, done: make(chan struct{})}
	go d.run()
	return d
}

// errRecvExited is the error of the ports of a Demux whose Transport's
// Recv ended the receiving goroutine (runtime.Goexit).
var errRecvExited = errors.New("l2: transport Recv called runtime.Goexit")

func (d *Demux) run() {
	defer close(d.done)
	// A Transport whose Recv calls runtime.Goexit ends the goroutine: the
	// ports are closed with an error as after a failed Recv, so that no
	// port waits for ever.
	returned := false
	defer func() {
		if !returned {
			d.fail(errRecvExited)
		}
	}()
	for {
		frame, err := d.t.Recv(context.Background())
		if err != nil {
			returned = true
			d.fail(err)
			return
		}
		d.received.Add(1)
		et, ok := EtherTypeOf(frame)
		if !ok {
			d.unmatched.Add(1)
			continue
		}
		matched := false
		d.mu.RLock()
		for _, p := range d.ports {
			if !slices.Contains(p.types, et) {
				continue
			}
			matched = true
			if !p.deliver(frame) {
				d.overflow.Add(1)
			}
		}
		d.mu.RUnlock()
		if !matched {
			d.unmatched.Add(1)
		}
	}
}

// Port returns a new [Transport] that receives the frames of the given
// EtherTypes. Several ports may share an EtherType; each gets every
// matching frame (frames are shared read-only between ports, so a
// receiver must not modify a frame it got from Recv). Sending on a port
// sends on the shared transport. Closing a port detaches it without
// affecting the others.
func (d *Demux) Port(etherTypes ...uint16) (*DemuxPort, error) {
	if len(etherTypes) == 0 {
		return nil, &ConfigError{Field: "EtherTypes", Message: "no EtherType"}
	}
	p := &DemuxPort{d: d, types: slices.Clone(etherTypes), ch: make(chan []byte, d.queue), closed: make(chan struct{})}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.err != nil {
		return nil, d.errLocked()
	}
	select {
	case <-d.done:
		return nil, d.errLocked()
	default:
	}
	d.ports = append(d.ports, p)
	return p, nil
}

func (d *Demux) errLocked() error {
	if d.err != nil {
		return d.err
	}
	return ErrClosed
}

// fail ends the Demux after a receive error: the ports are closed with
// the Demux's error.
func (d *Demux) fail(err error) {
	d.mu.Lock()
	if !d.closed && !errors.Is(err, ErrClosed) {
		d.err = err
	}
	ports := d.ports
	d.ports = nil
	d.mu.Unlock()
	for _, p := range ports {
		p.closeWith(d.Err())
	}
}

// Err returns the receive error that stopped the Demux, [ErrClosed]
// after Close, or nil while it is running.
func (d *Demux) Err() error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.err != nil {
		return d.err
	}
	if d.closed {
		return ErrClosed
	}
	select {
	case <-d.done:
		return ErrClosed
	default:
		return nil
	}
}

// Stats returns a snapshot of the counters.
func (d *Demux) Stats() DemuxStats {
	return DemuxStats{Received: d.received.Load(), Unmatched: d.unmatched.Load(), Overflow: d.overflow.Load(),
		CloseAbandoned: d.closeAbandoned.Load()}
}

// Close closes the shared transport and every port, and waits for the
// receive goroutine to stop. It is idempotent.
//
// Close waits at most [DefaultCloseTimeout], as [Demux.CloseContext]
// does with a context of that timeout: for the transport's Close, and
// for its Recv to return after it. A Transport whose Close or Recv has
// not returned by then is abandoned, counted in DemuxStats.CloseAbandoned,
// and Close returns [context.DeadlineExceeded]; the ports are closed when
// the transport's Recv returns. Before go-iec61850 v1.31.0 Close waited
// without a bound.
func (d *Demux) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultCloseTimeout)
	defer cancel()
	return d.CloseContext(ctx)
}

// DefaultCloseTimeout bounds how long [Demux.Close] waits for the shared
// transport's Close and Recv.
const DefaultCloseTimeout = 5 * time.Second

// CloseContext is [Demux.Close] with a bound: it waits for the
// transport's Close and for the receive goroutine only until ctx is done.
// It then returns ctx's error and counts the call in
// DemuxStats.CloseAbandoned; the transport's Close goes on on a goroutine
// of its own, and the receive goroutine closes the ports when the
// transport's Recv returns.
func (d *Demux) CloseContext(ctx context.Context) error {
	d.mu.Lock()
	first := !d.closed
	d.closed = true
	d.mu.Unlock()
	closed := make(chan error, 1)
	if first {
		go func() { closed <- d.t.Close() }()
	} else {
		closed <- nil
	}
	var err error
	select {
	case err = <-closed:
	case <-ctx.Done():
		d.closeAbandoned.Add(1)
		return ctx.Err()
	}
	select {
	case <-d.done:
		return err
	case <-ctx.Done():
		d.closeAbandoned.Add(1)
		return ctx.Err()
	}
}

func (d *Demux) remove(p *DemuxPort) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if i := slices.Index(d.ports, p); i >= 0 {
		d.ports = slices.Delete(d.ports, i, i+1)
	}
}

// DemuxPort is one receiver of a [Demux]. It implements [Transport].
type DemuxPort struct {
	d     *Demux
	types []uint16
	ch    chan []byte

	mu        sync.RWMutex // guards ch sends against close
	closeOnce sync.Once
	closed    chan struct{}
	err       error
}

var _ Transport = (*DemuxPort)(nil)

func (p *DemuxPort) deliver(frame []byte) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	select {
	case <-p.closed:
		return true
	default:
	}
	select {
	case p.ch <- frame:
		return true
	default:
		return false
	}
}

func (p *DemuxPort) closeWith(err error) {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.err = err
		close(p.closed)
		p.mu.Unlock()
	})
}

// EtherTypes returns the EtherTypes this port receives.
func (p *DemuxPort) EtherTypes() []uint16 { return slices.Clone(p.types) }

// Send sends frame on the shared transport.
func (p *DemuxPort) Send(frame []byte) error {
	select {
	case <-p.closed:
		return p.closeErr()
	default:
	}
	return p.d.t.Send(frame)
}

// Recv returns the next frame for this port. Frames already queued are
// still returned after the Demux stopped; then Recv returns
// [ErrClosed] or the Demux's receive error.
func (p *DemuxPort) Recv(ctx context.Context) ([]byte, error) {
	select {
	case f := <-p.ch:
		return f, nil
	default:
	}
	select {
	case f := <-p.ch:
		return f, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.closed:
		select {
		case f := <-p.ch:
			return f, nil
		default:
		}
		return nil, p.closeErr()
	}
}

func (p *DemuxPort) closeErr() error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.err != nil {
		return p.err
	}
	return ErrClosed
}

// HardwareAddr returns the shared transport's address.
func (p *DemuxPort) HardwareAddr() MAC { return p.d.t.HardwareAddr() }

// Close detaches the port. The shared transport stays open.
func (p *DemuxPort) Close() error {
	p.d.remove(p)
	p.closeWith(nil)
	return nil
}
