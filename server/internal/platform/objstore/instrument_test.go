package objstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCountingStoreCountsRequestsAndBytes(t *testing.T) {
	ctx := context.Background()
	mem := NewMemory()
	c := NewCounting(mem)

	require.NoError(t, c.Put(ctx, "a", bytes.NewReader(bytes.Repeat([]byte("x"), 100)), 100, map[string]string{"K": "V"}))
	_, err := c.Head(ctx, "a")
	require.NoError(t, err)

	require.Equal(t, int64(1), c.Puts())
	require.Equal(t, int64(100), c.PutBytes())
	require.Equal(t, int64(1), c.Heads())
	require.Equal(t, int64(0), c.GetRanges())

	// A full read counts every byte.
	rc, err := c.GetRange(ctx, "a", 0, 40)
	require.NoError(t, err)
	data, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.Len(t, data, 40)
	require.NoError(t, rc.Close())
	require.Equal(t, int64(1), c.GetRanges())
	require.Equal(t, int64(40), c.GetBytes())

	// A partial read counts only the bytes actually read.
	rc, err = c.GetRange(ctx, "a", 0, 50)
	require.NoError(t, err)
	buf := make([]byte, 10)
	n, err := rc.Read(buf)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.NoError(t, rc.Close())
	require.Equal(t, int64(2), c.GetRanges())
	require.Equal(t, int64(50), c.GetBytes(), "only the bytes read from the reader are counted")

	// A missing object is a GetRange attempt too (it costs an RTT).
	_, err = c.GetRange(ctx, "missing", 0, 1)
	require.ErrorIs(t, err, ErrNotFound)
	require.Equal(t, int64(3), c.GetRanges())

	listed := 0
	require.NoError(t, c.List(ctx, "", func(ObjectInfo) error { listed++; return nil }))
	require.Equal(t, 1, listed)
	require.Equal(t, int64(1), c.Lists())

	// Deleting a missing key is counted as an attempt.
	require.NoError(t, c.Delete(ctx, "missing"))
	require.Equal(t, int64(1), c.Deletes())

	snap := c.Snapshot()
	require.Equal(t, CountSnapshot{
		Gets: 3, GetBytes: 50, Puts: 1, PutBytes: 100, Heads: 1, Lists: 1, Deletes: 1,
	}, snap)

	c.Reset()
	require.Equal(t, CountSnapshot{}, c.Snapshot())
	// The wrapped store is untouched by Reset.
	_, err = mem.Head(ctx, "a")
	require.NoError(t, err)
}

func TestCountingStoreDelegatesErrors(t *testing.T) {
	ctx := context.Background()
	c := NewCounting(NewMemory())
	_, err := c.Head(ctx, "nope")
	require.ErrorIs(t, err, ErrNotFound)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = c.GetRange(cancelled, "nope", 0, 1)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int64(1), c.GetRanges(), "a cancelled attempt still counted the call")
}

func TestCountingStoreNilInner(t *testing.T) {
	var nilStore *CountingStore
	require.Equal(t, int64(0), nilStore.GetRanges())
	require.Equal(t, int64(0), nilStore.GetBytes())
	require.Equal(t, int64(0), nilStore.Puts())
	require.Equal(t, int64(0), nilStore.PutBytes())
	require.Equal(t, int64(0), nilStore.Heads())
	require.Equal(t, int64(0), nilStore.Lists())
	require.Equal(t, int64(0), nilStore.Deletes())
	nilStore.Reset()
	require.Equal(t, CountSnapshot{}, nilStore.Snapshot())

	c := NewCounting(nil)
	require.ErrorIs(t, c.Put(context.Background(), "k", bytes.NewReader(nil), 0, nil), errNoInnerStore)
	_, err := c.GetRange(context.Background(), "k", 0, 1)
	require.ErrorIs(t, err, errNoInnerStore)
	_, err = c.Head(context.Background(), "k")
	require.ErrorIs(t, err, errNoInnerStore)
	require.ErrorIs(t, c.List(context.Background(), "", func(ObjectInfo) error { return nil }), errNoInnerStore)
	require.ErrorIs(t, c.Delete(context.Background(), "k"), errNoInnerStore)
}

// testLatency exposes nextDelay of the store returned by NewLatency.
func testLatency(t *testing.T, inner Store, cfg LatencyConfig) *latencyStore {
	t.Helper()
	st, ok := NewLatency(inner, cfg).(*latencyStore)
	require.True(t, ok)
	return st
}

func TestLatencyStoreIsDeterministic(t *testing.T) {
	cfg := LatencyConfig{Base: time.Millisecond, Jitter: 3 * time.Millisecond, PerMiB: 2 * time.Millisecond, Seed: 42}
	a := testLatency(t, NewMemory(), cfg)
	b := testLatency(t, NewMemory(), cfg)
	sizes := []int64{0, 1, 1 << 20, 3 << 20, 12345}
	for i, size := range sizes {
		require.Equal(t, a.nextDelay(size), b.nextDelay(size), "draw %d of size %d", i, size)
	}

	other := testLatency(t, NewMemory(), LatencyConfig{Base: cfg.Base, Jitter: cfg.Jitter, PerMiB: cfg.PerMiB, Seed: 43})
	same := 0
	a = testLatency(t, NewMemory(), cfg)
	for i := 0; i < 8; i++ {
		if a.nextDelay(0) == other.nextDelay(0) {
			same++
		}
	}
	require.Less(t, same, 8, "a different seed must produce a different jitter sequence")
}

func TestLatencyStoreDelayComposition(t *testing.T) {
	cfg := LatencyConfig{Base: 4 * time.Millisecond, PerMiB: 2 * time.Millisecond, Seed: 1}
	st := testLatency(t, NewMemory(), cfg)
	require.Equal(t, 4*time.Millisecond, st.nextDelay(0))
	// The PerMiB term is proportional, so a 1 KB request adds a few microseconds.
	require.Greater(t, st.nextDelay(1000), 4*time.Millisecond)
	require.Less(t, st.nextDelay(1000), 5*time.Millisecond)
	require.Equal(t, 6*time.Millisecond, st.nextDelay(1<<20))
	require.Equal(t, 9*time.Millisecond, st.nextDelay(5<<19), "2.5 MiB")
	// Negative lengths have no known size: base only.
	require.Equal(t, 4*time.Millisecond, st.nextDelay(-1))
}

func TestLatencyStoreSleepsOnRequests(t *testing.T) {
	ctx := context.Background()
	inner := NewCounting(NewMemory())
	const base = 5 * time.Millisecond
	st := NewLatency(inner, LatencyConfig{Base: base, Jitter: time.Millisecond, PerMiB: 4 * time.Millisecond, Seed: 7})

	start := time.Now()
	require.NoError(t, st.Put(ctx, "k", bytes.NewReader(bytes.Repeat([]byte("x"), 2<<20)), 2<<20, nil))
	put := time.Since(start)
	start = time.Now()
	_, err := st.Head(ctx, "k")
	require.NoError(t, err)
	head := time.Since(start)
	start = time.Now()
	rc, err := st.GetRange(ctx, "k", 0, 2<<20)
	require.NoError(t, err)
	defer func() { _ = rc.Close() }()
	get := time.Since(start)

	require.GreaterOrEqual(t, put, 13*time.Millisecond, "Base + PerMiB*2")
	require.GreaterOrEqual(t, get, 13*time.Millisecond)
	require.GreaterOrEqual(t, head, base)
	require.Less(t, get, 2*time.Second)
	require.Equal(t, int64(1), inner.GetRanges(), "the inner store is reached once")
}

func TestLatencyStoreHonoursContextCancel(t *testing.T) {
	inner := NewCounting(NewMemory())
	st := NewLatency(inner, LatencyConfig{Base: 5 * time.Second, Seed: 1})
	// Store something with a fast store first so the object exists.
	require.NoError(t, inner.Put(context.Background(), "k", bytes.NewReader([]byte("v")), 1, nil))
	before := inner.GetRanges()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := st.GetRange(ctx, "k", 0, 1)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), time.Second, "the sleep must stop when the context ends")
	require.Equal(t, before, inner.GetRanges(), "the inner store must not see the cancelled request")

	ctx2, cancel2 := context.WithCancel(context.Background())
	cancel2()
	_, err = st.Head(ctx2, "k")
	require.ErrorIs(t, err, context.Canceled)

	// A cancelled context must not block Put either.
	start = time.Now()
	err = st.Put(ctx2, "k2", bytes.NewReader([]byte("v")), 1, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, time.Since(start), time.Second)
}

func TestLatencyStoreDelegatesStoreErrors(t *testing.T) {
	st := NewLatency(NewMemory(), LatencyConfig{Base: time.Millisecond, Seed: 1})
	_, err := st.GetRange(context.Background(), "missing", 0, 1)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = st.Head(context.Background(), "missing")
	require.ErrorIs(t, err, ErrNotFound)
	require.ErrorIs(t, NewLatency(nil, LatencyConfig{}).Delete(context.Background(), "k"), errNoInnerStore)
	require.False(t, errors.Is(nil, errNoInnerStore))
}
