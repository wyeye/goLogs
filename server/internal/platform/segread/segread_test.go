package segread

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
)

// testStore returns an in-memory store holding one object.
func testStore(t *testing.T, key string, body []byte) *objstore.Memory {
	t.Helper()
	st := objstore.NewMemory()
	require.NoError(t, st.Put(t.Context(), key, bytes.NewReader(body), int64(len(body)), nil))
	return st
}

// TestObjectReaderRange covers the range validation of the glseg.RangeReader.
func TestObjectReaderRange(t *testing.T) {
	body := make([]byte, 100)
	for i := range body {
		body[i] = byte(i)
	}
	st := testStore(t, "k", body)
	r := NewObjectReader(st, "k", int64(len(body)))
	require.Equal(t, int64(100), r.Size())
	require.Equal(t, "k", r.Key())

	got, err := r.ReadRange(t.Context(), 10, 5)
	require.NoError(t, err)
	require.Equal(t, body[10:15], got)

	// A negative length reads to the end.
	got, err = r.ReadRange(t.Context(), 90, -1)
	require.NoError(t, err)
	require.Equal(t, body[90:], got)

	got, err = r.ReadRange(t.Context(), 100, 0)
	require.NoError(t, err)
	require.Empty(t, got)

	cases := []struct {
		name   string
		off    int64
		length int64
	}{
		{"negative-offset", -1, 1},
		{"past-end", 101, 1},
		{"too-long", 90, 11},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := r.ReadRange(t.Context(), tc.off, tc.length)
			require.Error(t, err)
		})
	}

	// A size larger than the object yields a short read error, never silent
	// truncation.
	_, err = NewObjectReader(st, "k", 200).ReadRange(t.Context(), 0, 200)
	require.Error(t, err)

	// A missing object surfaces the store error.
	_, err = NewObjectReader(st, "missing", 10).ReadRange(t.Context(), 0, 10)
	require.Error(t, err)
}

// TestFooterCacheLRU covers the LRU eviction and the hit/miss counters.
func TestFooterCacheLRU(t *testing.T) {
	c := NewFooterCache(2)
	require.Equal(t, 2, c.Capacity())
	f1, f2, f3 := &glseg.Footer{}, &glseg.Footer{}, &glseg.Footer{}
	c.Put("1", f1)
	c.Put("2", f2)
	_, ok := c.Get("1") // touch 1 so 2 becomes the LRU entry
	require.True(t, ok)
	c.Put("3", f3)
	require.Equal(t, 2, c.Len())
	_, ok = c.Get("2")
	require.False(t, ok, "the least recently used footer is evicted")
	got, ok := c.Get("1")
	require.True(t, ok)
	require.Same(t, f1, got)
	got, ok = c.Get("3")
	require.True(t, ok)
	require.Same(t, f3, got)

	hits, misses := c.Stats()
	require.Equal(t, int64(3), hits)
	require.Equal(t, int64(1), misses)

	c.Delete("1")
	require.Equal(t, 1, c.Len())
	c.Reset()
	require.Zero(t, c.Len())
	hits, misses = c.Stats()
	require.Zero(t, hits)
	require.Zero(t, misses)
}

// TestFooterCacheNil ensures a nil cache is usable and never caches.
func TestFooterCacheNil(t *testing.T) {
	var c *FooterCache
	c.Put("1", &glseg.Footer{})
	_, ok := c.Get("1")
	require.False(t, ok)
	require.Zero(t, c.Len())
	c.Delete("1")
	c.Reset()
	hits, misses := c.Stats()
	require.Zero(t, hits)
	require.Zero(t, misses)
}

// TestFooterCacheConcurrent exercises the cache from several goroutines (run
// with -race).
func TestFooterCacheConcurrent(t *testing.T) {
	c := NewFooterCache(16)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				id := fmt.Sprintf("%d", i%32)
				if i%3 == 0 {
					c.Put(id, &glseg.Footer{})
				}
				c.Get(id)
				c.Len()
			}
		}(w)
	}
	wg.Wait()
	require.LessOrEqual(t, c.Len(), 16)
}

// TestLimiterBound checks Acquire/Release bounds and context cancellation.
func TestLimiterBound(t *testing.T) {
	l := NewLimiter(2)
	require.Equal(t, 2, l.Capacity())
	require.NoError(t, l.Acquire(t.Context()))
	require.NoError(t, l.Acquire(t.Context()))

	ctx, cancel := context.WithCancel(t.Context())
	blocked := make(chan error, 1)
	go func() { blocked <- l.Acquire(ctx) }()
	select {
	case err := <-blocked:
		t.Fatalf("Acquire did not block: %v", err)
	default:
	}
	cancel()
	require.ErrorIs(t, <-blocked, context.Canceled)

	l.Release()
	l.Release()
	l.Release() // unbalanced release is ignored
	require.NoError(t, l.Acquire(t.Context()))
	l.Release()

	var nilLimiter *Limiter
	require.NoError(t, nilLimiter.Acquire(t.Context()))
	nilLimiter.Release()
	require.Zero(t, nilLimiter.Capacity())
}

// TestForEach checks ordering-independent execution, the first error and
// cancellation.
func TestForEach(t *testing.T) {
	var mu sync.Mutex
	seen := map[int]bool{}
	err := ForEach(t.Context(), NewLimiter(3), 10, func(_ context.Context, i int) error {
		mu.Lock()
		seen[i] = true
		mu.Unlock()
		return nil
	})
	require.NoError(t, err)
	require.Len(t, seen, 10)

	sentinel := errors.New("boom")
	calls := 0
	err = ForEach(t.Context(), NewLimiter(2), 100, func(_ context.Context, i int) error {
		mu.Lock()
		calls++
		mu.Unlock()
		if i == 5 {
			return sentinel
		}
		return nil
	})
	require.ErrorIs(t, err, sentinel)

	err = ForEach(context.Background(), NewLimiter(2), 100, func(ctx context.Context, i int) error {
		if i == 3 {
			return context.Canceled
		}
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, ForEach(t.Context(), NewLimiter(1), 0, func(context.Context, int) error { return nil }))
	require.Error(t, ForEach(t.Context(), NewLimiter(1), 1, nil))
}

// TestReadConcurrently checks the results keep task order despite concurrency.
func TestReadConcurrently(t *testing.T) {
	tasks := make([]Task, 10)
	for i := range tasks {
		tasks[i] = Task{Segment: &Segment{}, Block: glseg.BlockRef{Index: i}}
	}
	got, err := ReadConcurrently(t.Context(), NewLimiter(4), tasks, func(_ context.Context, task Task) ([]int, error) {
		return []int{task.Block.Index}, nil
	})
	require.NoError(t, err)
	require.Len(t, got, 10)
	for i := range got {
		require.Equal(t, []int{i}, got[i])
	}

	sentinel := errors.New("read failed")
	_, err = ReadConcurrently(t.Context(), NewLimiter(2), tasks, func(_ context.Context, task Task) ([]int, error) {
		if task.Block.Index == 7 {
			return nil, sentinel
		}
		return nil, nil
	})
	require.ErrorIs(t, err, sentinel)
}

// segmentFixture builds a Segment with a manifest row and one block per time
// range.
func segmentFixture(id string, minTs, maxTs int64, blocks ...glseg.BlockRef) *Segment {
	if len(blocks) == 0 {
		blocks = []glseg.BlockRef{{Index: 0, MinTsUS: minTs, MaxTsUS: maxTs, CompLen: 10}}
	}
	return &Segment{
		Manifest: logdomain.ChunkManifest{SegmentID: id, MinTsUS: minTs, MaxTsUS: maxTs},
		Footer:   &glseg.Footer{},
		Blocks:   blocks,
	}
}

// TestGroupSegments checks the time-overlap grouping.
func TestGroupSegments(t *testing.T) {
	segs := []*Segment{
		segmentFixture("c", 300, 400),
		segmentFixture("a", 100, 200),
		segmentFixture("b", 150, 350), // bridges a and c into one group
		segmentFixture("e", 800, 900),
		{Manifest: logdomain.ChunkManifest{SegmentID: "pruned"}, Footer: &glseg.Footer{}}, // no blocks
	}
	groups := GroupSegments(segs)
	require.Len(t, groups, 2)
	require.Equal(t, []string{"a", "b", "c"}, []string{
		groups[0].Segments[0].SegmentID(), groups[0].Segments[1].SegmentID(), groups[0].Segments[2].SegmentID(),
	})
	require.Equal(t, int64(100), groups[0].MinTsUS)
	require.Equal(t, int64(400), groups[0].MaxTsUS)
	require.Equal(t, "e", groups[1].Segments[0].SegmentID())
	require.Empty(t, GroupSegments(nil))
}

// TestTasksOrder checks the block read order of a group.
func TestTasksOrder(t *testing.T) {
	a := segmentFixture("a", 100, 300,
		glseg.BlockRef{Index: 0, MinTsUS: 100, MaxTsUS: 200, CompLen: 10},
		glseg.BlockRef{Index: 1, MinTsUS: 201, MaxTsUS: 300, CompLen: 10})
	b := segmentFixture("b", 150, 400,
		glseg.BlockRef{Index: 0, MinTsUS: 150, MaxTsUS: 250, CompLen: 10},
		glseg.BlockRef{Index: 1, MinTsUS: 251, MaxTsUS: 400, CompLen: 10})
	groups := GroupSegments([]*Segment{a, b})
	require.Len(t, groups, 1)

	desc := groups[0].Tasks(true)
	require.Len(t, desc, 4)
	require.Equal(t, int64(400), desc[0].Block.MaxTsUS)
	require.Equal(t, int64(200), desc[3].Block.MaxTsUS)
	for i := 1; i < len(desc); i++ {
		require.GreaterOrEqual(t, desc[i-1].Block.MaxTsUS, desc[i].Block.MaxTsUS)
	}

	asc := groups[0].Tasks(false)
	require.Len(t, asc, 4)
	require.Equal(t, int64(100), asc[0].Block.MinTsUS)
	require.Equal(t, int64(251), asc[3].Block.MinTsUS)
	for i := 1; i < len(asc); i++ {
		require.LessOrEqual(t, asc[i-1].Block.MinTsUS, asc[i].Block.MinTsUS)
	}
	require.Equal(t, int64(10), asc[0].Bytes())
}

// TestFooterCacheByteBound: the cache is bounded by estimated heap bytes, not
// only by entry count (saturated-Bloom footers are MiBs each).
func TestFooterCacheByteBound(t *testing.T) {
	per := (&glseg.Footer{}).MemoryBytes()
	require.Positive(t, per)
	c := NewFooterCacheBytes(100, 2*per+per/2) // room for two footers
	c.Put("1", &glseg.Footer{})
	c.Put("2", &glseg.Footer{})
	c.Put("3", &glseg.Footer{})
	require.Equal(t, 2, c.Len())
	require.Equal(t, 2*per, c.Bytes())
	_, ok := c.Get("1")
	require.False(t, ok, "the oldest footer was evicted by the byte bound")

	// A single oversized footer is still kept (it is the one in use).
	tiny := NewFooterCacheBytes(100, per/2)
	tiny.Put("x", &glseg.Footer{})
	require.Equal(t, 1, tiny.Len())
	tiny.Delete("x")
	require.Zero(t, tiny.Bytes())
}

// TestObjectReaderConcurrentReadRange pins the D5 contract: glseg.ReadFooter
// issues the 16-byte header GET and the footer GET concurrently on ONE
// RangeReader, so every implementation must be concurrency-safe. `-race` covers
// the shared ObjectReader here; the byte comparison covers correctness.
func TestObjectReaderConcurrentReadRange(t *testing.T) {
	body := make([]byte, 128<<10)
	for i := range body {
		body[i] = byte(i * 7)
	}
	st := testStore(t, "k", body)
	r := NewObjectReader(st, "k", int64(len(body)))

	const workers = 8
	var wg sync.WaitGroup
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// Half of the callers do the footer+header pair of ReadFooter, half read
			// a block-like window: all of them share the one reader.
			header := make(chan error, 1)
			go func() {
				got, err := r.ReadRange(context.Background(), 0, glseg.HeaderSize)
				if err == nil && !bytes.Equal(got, body[:glseg.HeaderSize]) {
					err = errors.New("header bytes differ")
				}
				header <- err
			}()
			off := int64(i * 1024)
			got, err := r.ReadRange(context.Background(), off, 4096)
			if err == nil && !bytes.Equal(got, body[off:off+4096]) {
				err = errors.New("block bytes differ")
			}
			if herr := <-header; err == nil {
				err = herr
			}
			errs[i] = err
		}(i)
	}
	wg.Wait()
	for i := range errs {
		require.NoErrorf(t, errs[i], "caller %d", i)
	}
}
