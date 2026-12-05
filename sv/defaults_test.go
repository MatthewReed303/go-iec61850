// SPDX-License-Identifier: MIT

package sv

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// The defaults of v1.31.0 (otfabric/engineering ADR-0021): OnASDU and
// OnDecodeError never run on the goroutine that receives the frames, a
// full queue announces what it dropped, and Close is bounded. Each test
// uses the default configuration and fails with that of v1.30.0.

// heldOnASDU returns an OnASDU that blocks at its first call until
// release is closed, and records the counters it was called with.
func heldOnASDU(entered chan<- struct{}, release <-chan struct{}, mu *sync.Mutex, got *[]Sample) func(*Sample) {
	first := true
	return func(s *Sample) {
		mu.Lock()
		*got = append(*got, Sample{ASDU: &ASDU{SmpCnt: s.ASDU.SmpCnt}, Lost: s.Lost, Dropped: s.Dropped})
		f := first
		first = false
		mu.Unlock()
		if f {
			close(entered)
			<-release
		}
	}
}

// C1: an OnASDU that blocks holds neither the goroutine that receives
// the frames nor another subscription of the same subscriber.
func TestDefault_BlockedOnASDUHoldsNoOtherSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := NewSubscriber(nil, SubscriberConfig{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		entered, release := make(chan struct{}), make(chan struct{})
		var mu sync.Mutex
		var held []Sample
		if _, err := s.Subscribe(SubscriptionConfig{OnASDU: heldOnASDU(entered, release, &mu, &held)}); err != nil {
			t.Fatal(err)
		}
		var other atomic.Int32
		if _, err := s.Subscribe(SubscriptionConfig{OnASDU: func(*Sample) { other.Add(1) }}); err != nil {
			t.Fatal(err)
		}
		s.HandleFrame(frameWith(t, nil, 0))
		<-entered
		for c := uint16(1); c <= 10; c++ {
			s.HandleFrame(frameWith(t, nil, c)) // returns while OnASDU is held
		}
		synctest.Wait()
		if n := other.Load(); n != 11 {
			t.Errorf("the other subscription got %d ASDUs while OnASDU was held, want 11", n)
		}
		close(release)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if len(held) != 11 {
			t.Errorf("the held subscription got %d ASDUs after it returned, want 11", len(held))
		}
	})
}

// C5: a full ASDU queue drops the frames that arrive, counts them, and
// the next ASDU of the stream that is delivered announces them.
func TestOnASDU_DroppedAnnounced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := NewSubscriber(nil, SubscriberConfig{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		entered, release := make(chan struct{}), make(chan struct{})
		var mu sync.Mutex
		var got []Sample
		sub, err := s.Subscribe(SubscriptionConfig{ASDUQueue: 2, OnASDU: heldOnASDU(entered, release, &mu, &got)})
		if err != nil {
			t.Fatal(err)
		}
		s.HandleFrame(frameWith(t, nil, 0))
		<-entered
		for c := uint16(1); c <= 5; c++ {
			s.HandleFrame(frameWith(t, nil, c)) // 1 queued, 2..5 dropped (0 holds a slot)
		}
		if st := sub.Stats()[0]; st.QueueDrops != 4 {
			t.Errorf("QueueDrops = %d while OnASDU is held, want 4", st.QueueDrops)
		}
		close(release)
		synctest.Wait()
		s.HandleFrame(frameWith(t, nil, 6))
		s.HandleFrame(frameWith(t, nil, 7))
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		var cnts, dropped, lost []int
		for _, g := range got {
			cnts = append(cnts, int(g.ASDU.SmpCnt))
			dropped = append(dropped, g.Dropped)
			lost = append(lost, g.Lost)
		}
		if !slices.Equal(cnts, []int{0, 1, 6, 7}) || !slices.Equal(dropped, []int{0, 0, 4, 0}) || !slices.Equal(lost, []int{0, 0, 0, 0}) {
			t.Errorf("delivered %v, Dropped %v, Lost %v; want [0 1 6 7], [0 0 4 0], [0 0 0 0]", cnts, dropped, lost)
		}
	})
}

// C5: the sample channel announces its drops the same way.
func TestSampleQueue_DroppedAnnounced(t *testing.T) {
	s, err := NewSubscriber(nil, SubscriberConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	sub, err := s.Subscribe(SubscriptionConfig{SampleQueue: 1})
	if err != nil {
		t.Fatal(err)
	}
	for c := uint16(0); c < 4; c++ {
		s.HandleFrame(frameWith(t, nil, c)) // 0 queued, 1..3 dropped
	}
	if smp := <-sub.Samples(); smp.ASDU.SmpCnt != 0 || smp.Dropped != 0 {
		t.Fatalf("first sample %d Dropped %d", smp.ASDU.SmpCnt, smp.Dropped)
	}
	s.HandleFrame(frameWith(t, nil, 4))
	if smp := <-sub.Samples(); smp.ASDU.SmpCnt != 4 || smp.Dropped != 3 {
		t.Errorf("sample after the drops: %d Dropped %d, want 4 and 3", smp.ASDU.SmpCnt, smp.Dropped)
	}
}

// C5: the event channel announces its drops.
func TestEvent_LostBeforeAnnounced(t *testing.T) {
	s, err := NewSubscriber(nil, SubscriberConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	sub, err := s.Subscribe(SubscriptionConfig{EventQueue: 1})
	if err != nil {
		t.Fatal(err)
	}
	s.HandleFrame(frameWith(t, nil, 0)) // EventStart
	s.HandleFrame(frameWith(t, nil, 5)) // EventGap: dropped
	s.HandleFrame(frameWith(t, nil, 9)) // EventGap: dropped
	if ev := <-sub.Events(); ev.Kind != EventStart || ev.LostBefore != 0 {
		t.Fatalf("first event %+v", ev)
	}
	s.HandleFrame(frameWith(t, nil, 12))
	if ev := <-sub.Events(); ev.Kind != EventGap || ev.SmpCnt != 12 || ev.LostBefore != 2 {
		t.Errorf("event after the drops: %+v, want the gap at 12 with LostBefore 2", ev)
	}
}

// C11, C6: Close waits for an OnASDU that does not return at most
// DefaultCloseTimeout, counts it, starts no further call, and the
// subscription's goroutine ends when the call returns.
func TestDefault_SVCloseBounded(t *testing.T) {
	for _, viaSubscriber := range []bool{false, true} {
		name := "Subscription"
		if viaSubscriber {
			name = "Subscriber"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, err := NewSubscriber(nil, SubscriberConfig{})
				if err != nil {
					t.Fatal(err)
				}
				entered, release := make(chan struct{}), make(chan struct{})
				var mu sync.Mutex
				var got []Sample
				sub, err := s.Subscribe(SubscriptionConfig{OnASDU: heldOnASDU(entered, release, &mu, &got)})
				if err != nil {
					t.Fatal(err)
				}
				s.HandleFrame(frameWith(t, nil, 0))
				<-entered
				s.HandleFrame(frameWith(t, nil, 1)) // queued, never delivered
				start := time.Now()
				closer := sub.Close
				if viaSubscriber {
					closer = s.Close
				}
				if err := closer(); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Close = %v, want DeadlineExceeded", err)
				}
				if d := time.Since(start); d != DefaultCloseTimeout {
					t.Errorf("Close took %v, want %v", d, DefaultCloseTimeout)
				}
				if c := sub.Counters(); c.CloseAbandoned != 1 {
					t.Errorf("CloseAbandoned = %d, want 1", c.CloseAbandoned)
				}
				close(release)
				synctest.Wait()
				mu.Lock()
				n := len(got)
				mu.Unlock()
				if n != 1 {
					t.Errorf("%d OnASDU calls, want 1: none starts after Close", n)
				}
				if err := sub.Close(); err != nil {
					t.Errorf("Close after OnASDU returned = %v", err)
				}
			})
		})
	}
}

// C4: a Close called from the OnASDU of another subscription while this
// one delivers cannot tell the two goroutines apart: it returns at once and
// counts itself in CloseAbandoned, so that two subscriptions never wait for
// each other.
func TestOnASDU_CloseFromAnotherSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sb, err := NewSubscriber(nil, SubscriberConfig{})
		if err != nil {
			t.Fatal(err)
		}
		entered, release := make(chan struct{}), make(chan struct{})
		var mu sync.Mutex
		var got []Sample
		b, err := sb.Subscribe(SubscriptionConfig{OnASDU: heldOnASDU(entered, release, &mu, &got)})
		if err != nil {
			t.Fatal(err)
		}
		sb.HandleFrame(frameWith(t, nil, 0))
		<-entered
		sa, err := NewSubscriber(nil, SubscriberConfig{})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		var once sync.Once
		a, err := sa.Subscribe(SubscriptionConfig{OnASDU: func(*Sample) {
			once.Do(func() { done <- b.Close() })
		}})
		if err != nil {
			t.Fatal(err)
		}
		sa.HandleFrame(frameWith(t, nil, 0))
		if err := <-done; err != nil {
			t.Fatalf("b.Close from a's OnASDU = %v, want nil", err)
		}
		if c := b.Counters(); c.CloseAbandoned != 1 {
			t.Errorf("b CloseAbandoned = %d, want 1", c.CloseAbandoned)
		}
		if c := a.Counters(); c.CloseAbandoned != 0 {
			t.Errorf("a CloseAbandoned = %d, want 0", c.CloseAbandoned)
		}
		close(release)
		synctest.Wait()
		_ = sa.Close()
		_ = sb.Close()
	})
}

// C4: OnASDU may close its subscription and the subscriber: Close does
// not wait for the call it is made from.
func TestOnASDU_CloseFromTheCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := NewSubscriber(nil, SubscriberConfig{})
		if err != nil {
			t.Fatal(err)
		}
		var sub *Subscription
		done := make(chan [2]error, 1)
		sub, err = s.Subscribe(SubscriptionConfig{OnASDU: func(*Sample) {
			done <- [2]error{sub.Close(), s.Close()}
		}})
		if err != nil {
			t.Fatal(err)
		}
		s.HandleFrame(frameWith(t, nil, 0))
		if errs := <-done; errs[0] != nil || errs[1] != nil {
			t.Errorf("Close from OnASDU = %v", errs)
		}
		synctest.Wait()
	})
}

// C10: an OnASDU that calls runtime.Goexit is counted, and the next ASDU
// is delivered on a new goroutine.
func TestOnASDU_Goexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := NewSubscriber(nil, SubscriberConfig{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		var got []uint16
		var mu sync.Mutex
		sub, err := s.Subscribe(SubscriptionConfig{OnASDU: func(smp *Sample) {
			mu.Lock()
			got = append(got, smp.ASDU.SmpCnt)
			mu.Unlock()
			if smp.ASDU.SmpCnt == 1 {
				runtime.Goexit()
			}
		}})
		if err != nil {
			t.Fatal(err)
		}
		s.HandleFrame(frameWith(t, nil, 0, 1, 2)) // one frame, three ASDUs
		s.HandleFrame(frameWith(t, nil, 3))
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(got, []uint16{0, 1, 2, 3}) {
			t.Errorf("delivered %v, want [0 1 2 3]", got)
		}
		if c := sub.Counters(); c.CallbacksRecovered != 1 {
			t.Errorf("CallbacksRecovered = %d, want 1", c.CallbacksRecovered)
		}
	})
}

// C12, C6: the subscription's goroutine runs only while frames arrive:
// it ends once the stream stopped for asduIdleExit, and repeated bursts
// leave no goroutine behind.
func TestOnASDU_GoroutineEndsWhenIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := NewSubscriber(nil, SubscriberConfig{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		sub, err := s.Subscribe(SubscriptionConfig{OnASDU: func(*Sample) {}})
		if err != nil {
			t.Fatal(err)
		}
		for burst := range 3 {
			s.HandleFrame(frameWith(t, nil, uint16(burst)))
			synctest.Wait()
			if !sub.asdus.isRunning() {
				t.Fatalf("burst %d: no delivery goroutine after a frame", burst)
			}
			time.Sleep(asduIdleExit)
			synctest.Wait()
			if sub.asdus.isRunning() {
				t.Fatalf("burst %d: the delivery goroutine still runs after %v without a frame", burst, asduIdleExit)
			}
		}
	})
}

// C1, C5: with the default configuration an OnDecodeError that blocks
// holds neither the receiving goroutine nor a subscription; a flood of
// undecodable frames beyond the queue is dropped and counted.
func TestDefault_BlockedOnDecodeErrorHoldsNoReception(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		s, err := NewSubscriber(nil, SubscriberConfig{
			OnDecodeError: func([]byte, error) {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		var delivered atomic.Int32
		if _, err := s.Subscribe(SubscriptionConfig{OnASDU: func(*Sample) { delivered.Add(1) }}); err != nil {
			t.Fatal(err)
		}
		s.HandleFrame(badFrame(t))
		<-entered
		for range DefaultDecodeErrorQueue + 5 {
			s.HandleFrame(badFrame(t))
		}
		s.HandleFrame(frameWith(t, nil, 0))
		synctest.Wait()
		if delivered.Load() != 1 {
			t.Errorf("%d ASDUs delivered while OnDecodeError is held, want 1", delivered.Load())
		}
		if n := s.DecodeErrorsDropped(); n != 5 {
			t.Errorf("DecodeErrorsDropped = %d, want 5", n)
		}
		close(release)
		synctest.Wait()
	})
}

func TestASDUQueue_Config(t *testing.T) {
	s, err := NewSubscriber(nil, SubscriberConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if _, err := s.Subscribe(SubscriptionConfig{ASDUQueue: -1, OnASDU: func(*Sample) {}}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("ASDUQueue -1: %v, want ErrInvalidConfig", err)
	}
	sub, err := s.Subscribe(SubscriptionConfig{OnASDU: func(*Sample) {}})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(sub.asdus.slots); n != DefaultASDUQueue {
		t.Errorf("%d slots, want DefaultASDUQueue", n)
	}
}

// A frame that reaches the queue after Close (the receiving goroutine
// had accepted its ASDUs before the subscription was closed) is not
// queued and starts no delivery goroutine.
func TestASDUQueue_PutAfterClose(t *testing.T) {
	s, err := NewSubscriber(nil, SubscriberConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	sub, err := s.Subscribe(SubscriptionConfig{OnASDU: func(*Sample) { t.Error("OnASDU called after Close") }})
	if err != nil {
		t.Fatal(err)
	}
	f, err := Decode(frameWith(t, nil, 0))
	if err != nil {
		t.Fatal(err)
	}
	q := sub.asdus
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	q.put(f, time.Now(), []pendingASDU{{st: &stream{}}})
	if q.isRunning() || len(q.free) != DefaultASDUQueue {
		t.Errorf("running %v, %d free slots after a put on the closed queue; want false, %d", q.isRunning(), len(q.free), DefaultASDUQueue)
	}
}

// C11, C4: Close stops the OnDecodeError calls: the calls queued before
// it run before it returns and none starts after it; a call that does
// not return is waited for at most DefaultCloseTimeout and counted; a
// Close from OnDecodeError does not wait for itself.
func TestDefault_CloseStopsOnDecodeError(t *testing.T) {
	newSub := func(t *testing.T, fn func(n int32, s *Subscriber)) (*Subscriber, *atomic.Int32) {
		t.Helper()
		var calls atomic.Int32
		var s *Subscriber
		s, err := NewSubscriber(nil, SubscriberConfig{
			OnDecodeError: func([]byte, error) { fn(calls.Add(1), s) },
		})
		if err != nil {
			t.Fatal(err)
		}
		return s, &calls
	}
	t.Run("drains", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			hold := make(chan struct{})
			s, calls := newSub(t, func(n int32, _ *Subscriber) {
				if n == 1 {
					<-hold
				}
			})
			s.HandleFrame(badFrame(t))
			s.HandleFrame(badFrame(t)) // queued behind the held call
			synctest.Wait()
			done := make(chan error, 1)
			go func() { done <- s.Close() }()
			synctest.Wait()
			s.HandleFrame(badFrame(t)) // after Close: not queued
			close(hold)
			if err := <-done; err != nil {
				t.Fatalf("Close = %v", err)
			}
			if n := calls.Load(); n != 2 || s.DecodeErrorsDropped() != 0 {
				t.Errorf("%d calls when Close returned, %d dropped; want 2, 0", n, s.DecodeErrorsDropped())
			}
		})
	})
	t.Run("bounded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			s, _ := newSub(t, func(int32, *Subscriber) { <-release })
			s.HandleFrame(badFrame(t))
			synctest.Wait()
			start := time.Now()
			if err := s.Close(); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Close with OnDecodeError held = %v, want DeadlineExceeded", err)
			}
			if d := time.Since(start); d != DefaultCloseTimeout {
				t.Errorf("Close took %v, want %v", d, DefaultCloseTimeout)
			}
			if n := s.DecodeErrorsAbandoned(); n != 1 {
				t.Errorf("DecodeErrorsAbandoned = %d, want 1", n)
			}
			close(release)
			synctest.Wait()
			if err := s.Close(); err != nil {
				t.Errorf("Close after the call returned = %v", err)
			}
		})
	})
	t.Run("from the callback", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			got := make(chan error, 1)
			s, _ := newSub(t, func(_ int32, s *Subscriber) { got <- s.Close() })
			s.HandleFrame(badFrame(t))
			if err := <-got; err != nil {
				t.Errorf("Close from OnDecodeError = %v", err)
			}
			synctest.Wait()
		})
	})
}
