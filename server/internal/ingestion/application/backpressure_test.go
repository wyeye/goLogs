package application

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// gatedStatsBuffer blocks Stats until gate is closed and counts every call.
type gatedStatsBuffer struct {
	*fakeBuffer
	calls atomic.Int32
	gate  chan struct{}
	err   error
	stats buffer.Stats
}

func (b *gatedStatsBuffer) Stats(ctx context.Context) (buffer.Stats, error) {
	b.calls.Add(1)
	if b.gate != nil {
		select {
		case <-b.gate:
		case <-ctx.Done():
			return buffer.Stats{}, ctx.Err()
		}
	}
	if b.err != nil {
		return buffer.Stats{}, b.err
	}
	return b.stats, nil
}

type statsResult struct {
	stats buffer.Stats
	ok    bool
}

func waitForCalls(t *testing.T, b *gatedStatsBuffer, want int32) {
	t.Helper()
	require.Eventually(t, func() bool { return b.calls.Load() == want },
		time.Second, time.Millisecond, "stats calls = %d, want %d", b.calls.Load(), want)
}

// TestBackpressureRefreshCoalescedWithStaleValue: once the TTL expires only one
// caller refreshes; concurrent callers keep using the still-valid stale value.
func TestBackpressureRefreshCoalescedWithStaleValue(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	gate := make(chan struct{})
	fresh := buffer.Stats{Partitions: []buffer.PartitionStats{{Partition: 0, Len: 10}}}
	old := buffer.Stats{Partitions: []buffer.PartitionStats{{Partition: 0, Len: 1}}}
	fb := &gatedStatsBuffer{fakeBuffer: newFakeBuffer(), gate: gate, stats: fresh}
	b := newBackpressure(fb, 100, 0, time.Second, clock)

	// Seed a valid but stale cache entry.
	b.mu.Lock()
	b.stats = old
	b.fetched = clock.Now()
	b.valid = true
	b.mu.Unlock()
	clock.Advance(2 * time.Second)

	firstDone := make(chan statsResult, 1)
	go func() {
		st, ok := b.current(context.Background())
		firstDone <- statsResult{stats: st, ok: ok}
	}()
	waitForCalls(t, fb, 1)

	const callers = 32
	var wg sync.WaitGroup
	results := make(chan statsResult, callers)
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			st, ok := b.current(context.Background())
			results <- statsResult{stats: st, ok: ok}
		}()
	}
	wg.Wait()
	close(results)
	for res := range results {
		require.True(t, res.ok)
		require.Equal(t, old, res.stats, "concurrent callers must use the stale value while the refresh runs")
	}
	require.EqualValues(t, 1, fb.calls.Load(), "only one refresh may be in flight")

	close(gate)
	select {
	case res := <-firstDone:
		require.True(t, res.ok)
		require.Equal(t, fresh, res.stats)
	case <-time.After(5 * time.Second):
		t.Fatal("the shared refresh did not finish")
	}
	require.EqualValues(t, 1, fb.calls.Load())
}

// TestBackpressureRefreshCoalescedWithoutCache: with no cached value the
// concurrent callers wait for the single in-flight refresh instead of issuing
// their own buffer.Stats call.
func TestBackpressureRefreshCoalescedWithoutCache(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	gate := make(chan struct{})
	want := buffer.Stats{Partitions: []buffer.PartitionStats{{Partition: 0, Len: 7}}}
	fb := &gatedStatsBuffer{fakeBuffer: newFakeBuffer(), gate: gate, stats: want}
	b := newBackpressure(fb, 100, 0, time.Second, clock)

	firstDone := make(chan statsResult, 1)
	go func() {
		st, ok := b.current(context.Background())
		firstDone <- statsResult{stats: st, ok: ok}
	}()
	waitForCalls(t, fb, 1)

	const callers = 16
	results := make(chan statsResult, callers)
	for i := 0; i < callers; i++ {
		go func() {
			st, ok := b.current(context.Background())
			results <- statsResult{stats: st, ok: ok}
		}()
	}
	// The waiters must not start a refresh of their own.
	time.Sleep(50 * time.Millisecond)
	require.EqualValues(t, 1, fb.calls.Load())
	select {
	case res := <-results:
		t.Fatalf("caller returned before the shared refresh completed: %+v", res)
	default:
	}

	close(gate)
	for i := 0; i < callers; i++ {
		select {
		case res := <-results:
			require.True(t, res.ok)
			require.Equal(t, want, res.stats)
		case <-time.After(5 * time.Second):
			t.Fatal("a waiter did not observe the shared refresh")
		}
	}
	select {
	case res := <-firstDone:
		require.True(t, res.ok)
		require.Equal(t, want, res.stats)
	case <-time.After(5 * time.Second):
		t.Fatal("the refresher did not finish")
	}
	require.EqualValues(t, 1, fb.calls.Load())
}

// TestBackpressureCallerCancellationDoesNotInvalidateCache: a failing Stats call
// made on behalf of a caller whose context is already cancelled must not clear
// the cached value (the refresh itself runs detached from that context).
func TestBackpressureCallerCancellationDoesNotInvalidateCache(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	cached := buffer.Stats{Partitions: []buffer.PartitionStats{{Partition: 0, Len: 3}}}
	fb := &gatedStatsBuffer{fakeBuffer: newFakeBuffer(), err: context.Canceled}
	b := newBackpressure(fb, 100, 0, time.Second, clock)

	b.mu.Lock()
	b.stats = cached
	b.fetched = clock.Now()
	b.valid = true
	b.mu.Unlock()
	clock.Advance(2 * time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	st, ok := b.current(ctx)
	require.False(t, ok)
	require.Equal(t, buffer.Stats{}, st)

	b.mu.Lock()
	valid := b.valid
	got := b.stats
	b.mu.Unlock()
	require.True(t, valid, "a caller cancellation must not invalidate the cache")
	require.Equal(t, cached, got)

	// A real stats failure from a live caller still invalidates the cache
	// (error => not overloaded).
	st, ok = b.current(context.Background())
	require.False(t, ok)
	require.Equal(t, buffer.Stats{}, st)
	b.mu.Lock()
	valid = b.valid
	b.mu.Unlock()
	require.False(t, valid)
}

// cancelAfterBuffer cancels its own Stats context from the outside; used to check
// that the detached refresh context runs to completion.
type cancelAfterBuffer struct {
	*fakeBuffer
	calls  atomic.Int32
	cancel context.CancelFunc
	stats  buffer.Stats
}

func (b *cancelAfterBuffer) Stats(ctx context.Context) (buffer.Stats, error) {
	b.calls.Add(1)
	// Cancel the caller while Stats is running: the refresh context must not be
	// cancelled because it was derived with context.WithoutCancel.
	b.cancel()
	if err := ctx.Err(); err != nil {
		return buffer.Stats{}, err
	}
	return b.stats, nil
}

// TestBackpressureRefreshOutlivesCaller: cancelling the triggering request does
// not abort or poison the shared refresh.
func TestBackpressureRefreshOutlivesCaller(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	want := buffer.Stats{Partitions: []buffer.PartitionStats{{Partition: 0, Len: 1}}}
	ctx, cancel := context.WithCancel(context.Background())
	fb := &cancelAfterBuffer{fakeBuffer: newFakeBuffer(), cancel: cancel, stats: want}
	b := newBackpressure(fb, 100, 0, time.Second, clock)

	st, ok := b.current(ctx)
	require.True(t, ok)
	require.Equal(t, want, st)
	require.EqualValues(t, 1, fb.calls.Load())
	require.ErrorIs(t, ctx.Err(), context.Canceled)
}
