package segread

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestGateNilAndDisabled: capacity <= 0 means "no gate": Acquire never blocks,
// every method is a no-op and a release is always safe to call.
func TestGateNilAndDisabled(t *testing.T) {
	require.Nil(t, NewGate(GateConfig{Capacity: 0}))
	require.Nil(t, NewGate(GateConfig{Capacity: -3}))

	var g *Gate
	require.Zero(t, g.Capacity())
	require.Zero(t, g.Reserved())
	require.Zero(t, g.InFlight())
	require.Zero(t, g.Waiting())
	g.SetObserver(nil) // must not panic
	g.Release()        // must not panic

	release, err := g.Acquire(context.Background(), NewOwner(), PriorityNormal)
	require.NoError(t, err)
	require.NotNil(t, release)
	release()
	release() // idempotent

	// NewGatedLimiter with a nil gate behaves exactly like NewLimiter.
	l := NewGatedLimiter(2, g, PriorityHigh)
	require.Equal(t, 2, l.Capacity())
	require.NoError(t, l.Acquire(t.Context()))
	l.Release()
	require.NoError(t, l.Acquire(t.Context()))
	l.Release()
	l.Release() // unbalanced release stays harmless
}

// TestGateReservedClamp: an out-of-range Reserved never disables the normal
// share entirely.
func TestGateReservedClamp(t *testing.T) {
	g := NewGate(GateConfig{Capacity: 2, Reserved: 5})
	require.Equal(t, 2, g.Capacity())
	require.Equal(t, 1, g.Reserved())

	g = NewGate(GateConfig{Capacity: 2, Reserved: -1})
	require.Zero(t, g.Reserved())
}

// TestGateCapacityNeverExceeded hammers one gate with 200 goroutines from five
// owners and verifies the in-flight count never exceeds Capacity (run with
// -race -count=3).
func TestGateCapacityNeverExceeded(t *testing.T) {
	const (
		capacity = 8
		workers  = 200
	)
	g := NewGate(GateConfig{Capacity: capacity})
	owners := make([]*Owner, 5)
	for i := range owners {
		owners[i] = NewOwner()
	}

	var (
		inflight    atomic.Int64
		maxInflight atomic.Int64
		errs        = make(chan error, workers)
		wg          sync.WaitGroup
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			release, err := g.Acquire(t.Context(), owners[i%len(owners)], PriorityNormal)
			if err != nil {
				errs <- err
				return
			}
			n := inflight.Add(1)
			for {
				m := maxInflight.Load()
				if n <= m || maxInflight.CompareAndSwap(m, n) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			inflight.Add(-1)
			release()
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.LessOrEqual(t, maxInflight.Load(), int64(capacity), "the gate exceeded its capacity")
	require.Greater(t, maxInflight.Load(), int64(1), "the gate should actually run work in parallel")
	require.Zero(t, g.InFlight())
	require.Zero(t, g.Waiting())
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			require.FailNow(t, "condition not reached in time")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestGateFairnessRoundRobin proves the per-owner round robin: with one slot, a
// query with 100 queued tasks cannot starve a query that joins later with one
// task. B is served on the second hand-off, while A's last task is served last.
func TestGateFairnessRoundRobin(t *testing.T) {
	g := NewGate(GateConfig{Capacity: 1})
	holder, err := g.Acquire(t.Context(), NewOwner(), PriorityNormal)
	require.NoError(t, err)
	defer holder()

	ownerA, ownerB := NewOwner(), NewOwner()
	var (
		order  atomic.Int64
		aMax   atomic.Int64
		bOrder atomic.Int64
		errs   = make(chan error, 101)
		wg     sync.WaitGroup
	)
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, aerr := g.Acquire(t.Context(), ownerA, PriorityNormal)
			if aerr != nil {
				errs <- aerr
				return
			}
			n := order.Add(1)
			for {
				m := aMax.Load()
				if n <= m || aMax.CompareAndSwap(m, n) {
					break
				}
			}
			release()
		}()
	}
	waitFor(t, func() bool { return g.Waiting() == 100 })

	wg.Add(1)
	go func() {
		defer wg.Done()
		release, aerr := g.Acquire(t.Context(), ownerB, PriorityNormal)
		if aerr != nil {
			errs <- aerr
			return
		}
		bOrder.Store(order.Add(1))
		release()
	}()
	waitFor(t, func() bool { return g.Waiting() == 101 })

	holder()
	wg.Wait()
	close(errs)
	for aerr := range errs {
		require.NoError(t, aerr)
	}

	require.Equal(t, int64(101), order.Load())
	require.LessOrEqual(t, bOrder.Load(), int64(3), "the late single-task query must jump the queue")
	require.Greater(t, aMax.Load(), int64(90), "the tail of the 100-task query is served last")
	require.Zero(t, g.InFlight())
	require.Zero(t, g.Waiting())
}

// TestGateReservedSlots: normal acquirers stop at Capacity-Reserved while high
// priority acquirers still get the reserved slots.
func TestGateReservedSlots(t *testing.T) {
	g := NewGate(GateConfig{Capacity: 4, Reserved: 2})
	ctx := t.Context()

	n1, err := g.Acquire(ctx, NewOwner(), PriorityNormal)
	require.NoError(t, err)
	n2, err := g.Acquire(ctx, NewOwner(), PriorityNormal)
	require.NoError(t, err)
	require.Equal(t, 2, g.InFlight())

	// The normal share is exhausted: a short-deadline acquire must fail.
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	_, err = g.Acquire(short, NewOwner(), PriorityNormal)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 2, g.InFlight(), "a failed acquire must not leak a slot")
	require.Zero(t, g.Waiting(), "a cancelled waiter must leave the queue")

	// High priority still gets the two reserved slots.
	h1, err := g.Acquire(ctx, NewOwner(), PriorityHigh)
	require.NoError(t, err)
	h2, err := g.Acquire(ctx, NewOwner(), PriorityHigh)
	require.NoError(t, err)
	require.Equal(t, 4, g.InFlight())

	short2, cancel2 := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel2()
	_, err = g.Acquire(short2, NewOwner(), PriorityHigh)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	h1()
	h2()
	n1()
	n2()
	require.Zero(t, g.InFlight())
}

// TestGateQueueTimeout: a waiter that cannot be served within QueueTimeout fails
// with ErrGateBusy and leaves no slot or waiter behind.
func TestGateQueueTimeout(t *testing.T) {
	g := NewGate(GateConfig{Capacity: 1, QueueTimeout: 20 * time.Millisecond})
	holder, err := g.Acquire(t.Context(), NewOwner(), PriorityNormal)
	require.NoError(t, err)

	start := time.Now()
	_, err = g.Acquire(t.Context(), NewOwner(), PriorityNormal)
	elapsed := time.Since(start)
	require.ErrorIs(t, err, ErrGateBusy)
	require.ErrorContains(t, err, "busy")
	require.GreaterOrEqual(t, elapsed, 15*time.Millisecond)
	require.Equal(t, 1, g.InFlight())
	require.Zero(t, g.Waiting())

	holder()
	release, err := g.Acquire(t.Context(), NewOwner(), PriorityNormal)
	require.NoError(t, err, "the gate must be usable again after a rejection")
	release()
	require.Zero(t, g.InFlight())
}

// TestGateContextCancel: cancelling the caller removes the waiter and returns
// ctx.Err() immediately (no slot and no goroutine leak).
func TestGateContextCancel(t *testing.T) {
	g := NewGate(GateConfig{Capacity: 1})
	holder, err := g.Acquire(t.Context(), NewOwner(), PriorityNormal)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() {
		_, aerr := g.Acquire(ctx, NewOwner(), PriorityNormal)
		errCh <- aerr
	}()
	waitFor(t, func() bool { return g.Waiting() == 1 })
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
	require.Zero(t, g.Waiting())
	require.Equal(t, 1, g.InFlight())

	holder()
	release, err := g.Acquire(t.Context(), NewOwner(), PriorityNormal)
	require.NoError(t, err)
	release()
	require.Zero(t, g.InFlight())
}

// TestGateObserver checks the observer callbacks: wait time, rejections, the
// in-flight gauge and the optional waiting gauge.
func TestGateObserver(t *testing.T) {
	obs := &gateRecordingObserver{}
	g := NewGate(GateConfig{Capacity: 1, QueueTimeout: 10 * time.Millisecond, Observer: obs})
	require.Same(t, obs, g.observer())

	holder, err := g.Acquire(t.Context(), NewOwner(), PriorityNormal)
	require.NoError(t, err)
	require.Equal(t, 1, obs.maxInflight())

	_, err = g.Acquire(t.Context(), NewOwner(), PriorityNormal)
	require.ErrorIs(t, err, ErrGateBusy)
	require.Equal(t, int64(1), obs.rejected.Load())
	require.Zero(t, obs.waits.Load(), "a rejected wait is counted as a rejection, not as a completed wait")

	// A served waiter reports a wait and drives the gauge back to zero. It must
	// really queue: the gate has to stay held until the waiter is waiting.
	holder()
	require.Zero(t, g.InFlight())
	holder2, err := g.Acquire(t.Context(), NewOwner(), PriorityNormal)
	require.NoError(t, err)
	waitingCh := make(chan struct{}, 1)
	go func() {
		release, aerr := g.Acquire(t.Context(), NewOwner(), PriorityNormal)
		if aerr == nil {
			release()
		}
		waitingCh <- struct{}{}
	}()
	waitFor(t, func() bool { return g.Waiting() == 1 })
	holder2()
	<-waitingCh
	require.GreaterOrEqual(t, obs.waits.Load(), int64(1))
	require.Equal(t, int64(0), obs.inflight.Load())
}

// gateRecordingObserver is a GateObserver for the tests.
type gateRecordingObserver struct {
	waits     atomic.Int64
	rejected  atomic.Int64
	inflight  atomic.Int64
	waiting   atomic.Int64
	inflightM atomic.Int64
}

func (o *gateRecordingObserver) OnWait(d time.Duration) {
	if d >= 0 {
		o.waits.Add(1)
	}
}

func (o *gateRecordingObserver) OnRejected() { o.rejected.Add(1) }

func (o *gateRecordingObserver) OnInflight(n int) {
	o.inflight.Store(int64(n))
	for {
		m := o.inflightM.Load()
		if int64(n) <= m || o.inflightM.CompareAndSwap(m, int64(n)) {
			return
		}
	}
}

func (o *gateRecordingObserver) OnWaiting(n int) { o.waiting.Store(int64(n)) }

func (o *gateRecordingObserver) maxInflight() int { return int(o.inflightM.Load()) }

// TestGateNoGoroutineLeak runs the busy and the cancelled paths repeatedly and
// verifies no helper goroutine survives.
func TestGateNoGoroutineLeak(t *testing.T) {
	runtime.GC()
	before := runtime.NumGoroutine()

	for i := 0; i < 50; i++ {
		g := NewGate(GateConfig{Capacity: 1, QueueTimeout: 5 * time.Millisecond})
		holder, err := g.Acquire(t.Context(), NewOwner(), PriorityNormal)
		require.NoError(t, err)

		errCh := make(chan error, 1)
		go func() {
			_, aerr := g.Acquire(t.Context(), NewOwner(), PriorityNormal)
			errCh <- aerr
		}()
		require.ErrorIs(t, <-errCh, ErrGateBusy)

		cctx, cancel := context.WithCancel(t.Context())
		go func() {
			_, aerr := g.Acquire(cctx, NewOwner(), PriorityNormal)
			errCh <- aerr
		}()
		waitFor(t, func() bool { return g.Waiting() == 1 })
		cancel()
		require.ErrorIs(t, <-errCh, context.Canceled)
		require.Zero(t, g.Waiting())

		holder()
		require.Zero(t, g.InFlight())
	}

	// The runtime may keep a few transient goroutines; allow a small slack.
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before+2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	require.LessOrEqual(t, runtime.NumGoroutine(), before+2, "goroutine leak in the gate")
}

// TestGateAcquireAfterCanceledContext: an already cancelled context fails
// immediately without touching the gate.
func TestGateAcquireAfterCanceledContext(t *testing.T) {
	g := NewGate(GateConfig{Capacity: 2})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := g.Acquire(ctx, NewOwner(), PriorityNormal)
	require.True(t, errors.Is(err, context.Canceled))
	require.Zero(t, g.InFlight())
	require.Zero(t, g.Waiting())
}
