package segread

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestGatedLimiterPerQueryBound: with a wide gate the per-query bound still
// applies.
func TestGatedLimiterPerQueryBound(t *testing.T) {
	gate := NewGate(GateConfig{Capacity: 32})
	l := NewGatedLimiter(2, gate, PriorityNormal)
	require.Equal(t, 2, l.Capacity())

	var (
		inflight atomic.Int64
		maxSeen  atomic.Int64
		wg       sync.WaitGroup
	)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, l.Acquire(t.Context()))
			n := inflight.Add(1)
			for {
				m := maxSeen.Load()
				if n <= m || maxSeen.CompareAndSwap(m, n) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			inflight.Add(-1)
			l.Release()
		}()
	}
	wg.Wait()
	require.Equal(t, int64(2), maxSeen.Load())
	require.Zero(t, gate.InFlight())
}

// TestGatedLimiterGateBound: with one gate slot the whole process runs one read
// at a time even when the per-query bound is larger.
func TestGatedLimiterGateBound(t *testing.T) {
	gate := NewGate(GateConfig{Capacity: 1})
	l := NewGatedLimiter(8, gate, PriorityNormal)
	require.Equal(t, 8, l.Capacity())

	var (
		inflight atomic.Int64
		maxSeen  atomic.Int64
		wg       sync.WaitGroup
	)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, l.Acquire(t.Context()))
			n := inflight.Add(1)
			for {
				m := maxSeen.Load()
				if n <= m || maxSeen.CompareAndSwap(m, n) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			inflight.Add(-1)
			l.Release()
		}()
	}
	wg.Wait()
	require.Equal(t, int64(1), maxSeen.Load())
	require.Zero(t, gate.InFlight())
}

// TestGatedLimiterForEachCompletes: ForEach goes through the gated limiter and
// still runs every task.
func TestGatedLimiterForEachCompletes(t *testing.T) {
	gate := NewGate(GateConfig{Capacity: 4})
	l := NewGatedLimiter(3, gate, PriorityNormal)
	var ran atomic.Int64
	err := ForEach(t.Context(), l, 20, func(context.Context, int) error {
		ran.Add(1)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, int64(20), ran.Load())
	require.Zero(t, gate.InFlight())
}

// TestGatedLimiterPropagatesGateBusy: a ForEach that cannot get a gate slot
// fails with ErrGateBusy (wrapped), leaks neither a gate nor a per-query slot,
// and works again once the gate frees up.
func TestGatedLimiterPropagatesGateBusy(t *testing.T) {
	ctx := t.Context()
	gate := NewGate(GateConfig{Capacity: 1, QueueTimeout: 10 * time.Millisecond})
	l := NewGatedLimiter(2, gate, PriorityNormal)

	holder, err := gate.Acquire(ctx, NewOwner(), PriorityNormal)
	require.NoError(t, err)

	var ran atomic.Int64
	err = ForEach(ctx, l, 5, func(context.Context, int) error {
		ran.Add(1)
		return nil
	})
	require.ErrorIs(t, err, ErrGateBusy)
	require.Zero(t, ran.Load())
	require.Equal(t, 1, gate.InFlight()) // only the holder
	require.Zero(t, gate.Waiting())      // the waiters were removed

	holder()
	require.Zero(t, gate.InFlight())

	ran.Store(0)
	require.NoError(t, ForEach(ctx, l, 5, func(context.Context, int) error {
		ran.Add(1)
		return nil
	}))
	require.Equal(t, int64(5), ran.Load())
	require.Zero(t, gate.InFlight())
}

// TestGatedLimiterReadConcurrently: the generic helper keeps working through the
// gate and returns the rows in task order.
func TestGatedLimiterReadConcurrently(t *testing.T) {
	gate := NewGate(GateConfig{Capacity: 2})
	l := NewGatedLimiter(2, gate, PriorityHigh)
	tasks := make([]Task, 10)
	got, err := ReadConcurrently(t.Context(), l, tasks, func(_ context.Context, task Task) ([]int, error) {
		return []int{1}, nil
	})
	require.NoError(t, err)
	require.Len(t, got, 10)
	require.Zero(t, gate.InFlight())
}

// TestGatedLimiterUnbalancedRelease: a release without an acquisition never
// takes a gate slot of another acquisition and never panics.
func TestGatedLimiterUnbalancedRelease(t *testing.T) {
	gate := NewGate(GateConfig{Capacity: 2})
	l := NewGatedLimiter(2, gate, PriorityNormal)

	l.Release() // no acquisition yet
	require.Zero(t, gate.InFlight())

	require.NoError(t, l.Acquire(t.Context()))
	require.Equal(t, 1, gate.InFlight())
	l.Release()
	l.Release() // second (unbalanced) release is a no-op
	require.Zero(t, gate.InFlight())

	require.NoError(t, l.Acquire(t.Context()))
	l.Release()
	require.Zero(t, gate.InFlight())
}

// TestGatedLimiterNilGate: a nil gate degrades to the plain per-query limiter.
func TestGatedLimiterNilGate(t *testing.T) {
	l := NewGatedLimiter(2, nil, PriorityNormal)
	require.Equal(t, 2, l.Capacity())
	require.NoError(t, l.Acquire(t.Context()))
	l.Release()
	require.Zero(t, l.held.Load())
}
