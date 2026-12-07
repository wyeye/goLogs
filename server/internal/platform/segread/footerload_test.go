package segread

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// rangeCountingStore is an objstore.Memory wrapper that counts GetRange calls
// (the GETs a footer load issues) and can hold them until released.
type rangeCountingStore struct {
	inner *objstore.Memory

	mu          sync.Mutex
	gets        int
	gate        chan struct{}
	firstGet    chan struct{}
	firstGetOne sync.Once
	fail        error
}

func newRangeCountingStore() *rangeCountingStore {
	return &rangeCountingStore{inner: objstore.NewMemory()}
}

var _ objstore.Store = (*rangeCountingStore)(nil)

func (s *rangeCountingStore) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	return s.inner.Put(ctx, key, body, size, meta)
}

func (s *rangeCountingStore) Head(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	return s.inner.Head(ctx, key)
}

func (s *rangeCountingStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	s.mu.Lock()
	s.gets++
	gate, firstGet := s.gate, s.firstGet
	fail := s.fail
	s.mu.Unlock()
	if firstGet != nil {
		s.firstGetOne.Do(func() { close(firstGet) })
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if fail != nil {
		return nil, fail
	}
	return s.inner.GetRange(ctx, key, off, length)
}

func (s *rangeCountingStore) Delete(ctx context.Context, key string) error {
	return s.inner.Delete(ctx, key)
}

func (s *rangeCountingStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectInfo) error) error {
	return s.inner.List(ctx, prefix, fn)
}

func (s *rangeCountingStore) getCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gets
}

// blockGets makes every GetRange wait until release is called.
func (s *rangeCountingStore) blockGets() (firstGet <-chan struct{}, release func()) {
	gate := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	s.mu.Lock()
	s.gate = gate
	s.firstGet = started
	s.mu.Unlock()
	return started, func() {
		s.mu.Lock()
		g := s.gate
		s.gate = nil
		s.mu.Unlock()
		once.Do(func() { close(g) })
	}
}

// recordingObserver records what the cache reports.
type recordingObserver struct {
	mu       sync.Mutex
	loads    int
	gets     int
	shared   int
	negative int
}

func (o *recordingObserver) OnLoad(gets int, nbytes int64, elapsed time.Duration, shared bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.loads++
	o.gets += gets
	if shared {
		o.shared++
	}
}

func (o *recordingObserver) OnNegativeHit() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.negative++
}

func (o *recordingObserver) snapshot() (loads, gets, shared, negative int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.loads, o.gets, o.shared, o.negative
}

// testSegment encodes a small log segment and returns its bytes, size and footer
// length.
func testSegment(t *testing.T, id string, rows int) (body []byte, footerLen int64) {
	t.Helper()
	opts := glseg.Options{
		Service:       "svc-footer",
		BucketStartUS: 1_700_000_000_000_000,
		SegmentID:     id,
		BlockRawBytes: 4 << 10,
	}
	b := glseg.NewLogBuilder(opts)
	for i := 0; i < rows; i++ {
		b.Add(logdomain.LogRecord{
			ID:       kernel.RecordID(int64(1_000_000 + i)),
			TsUS:     opts.BucketStartUS + int64(i),
			RecvUS:   opts.BucketStartUS + int64(i) + 10,
			Level:    kernel.LevelInfo,
			Service:  opts.Service,
			Instance: "pod-1",
			Msg:      fmt.Sprintf("row %d", i),
		})
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(t, err)
	require.Equal(t, int64(buf.Len()), size)
	return buf.Bytes(), meta.FooterLen
}

// putSegment stores body under key.
func putSegment(t *testing.T, st objstore.Store, key string, body []byte) int64 {
	t.Helper()
	require.NoError(t, st.Put(t.Context(), key, bytes.NewReader(body), int64(len(body)), nil))
	return int64(len(body))
}

// reduceTail makes the small test objects larger than the speculative tail
// window, so the footer_len hint (one footer GET + one concurrent header GET) is
// exercised without building a >256KiB object (COMMON.md §2b).
func reduceTail(t *testing.T, n int64) {
	t.Helper()
	old := glseg.TailReadBytes
	t.Cleanup(func() { glseg.TailReadBytes = old })
	glseg.TailReadBytes = n
}

// TestFooterCacheLoadFooterLenHint: a hinted load issues exactly two GETs (the
// footer+trailer range and the concurrent 16-byte header), caches the footer and
// reports the load to the observer.
func TestFooterCacheLoadFooterLenHint(t *testing.T) {
	if glseg.TailReadBytes == 0 {
		t.Fatal("unexpected zero tail read")
	}
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 200)
	require.Positive(t, footerLen)
	key := "logs/svc-footer/x.glseg"
	size := putSegment(t, st, key, body)
	require.Greater(t, size, int64(1024), "the object must be larger than the reduced tail window")
	reduceTail(t, 1024)

	obs := &recordingObserver{}
	c := NewFooterCache(8)
	c.SetObserver(obs)

	f, cached, err := c.Load(t.Context(), st, key, "seg1", size, footerLen)
	require.NoError(t, err)
	require.False(t, cached)
	require.Equal(t, footerLen, f.FooterLen())
	require.Equal(t, 2, st.getCount(), "one footer GET + one concurrent header GET")

	loads, gets, shared, negative := obs.snapshot()
	require.Equal(t, 1, loads)
	require.Equal(t, 2, gets)
	require.Zero(t, shared)
	require.Zero(t, negative)

	// A cached footer is served without a GET.
	f2, cached, err := c.Load(t.Context(), st, key, "seg1", size, footerLen)
	require.NoError(t, err)
	require.True(t, cached)
	require.Same(t, f, f2)
	require.Equal(t, 2, st.getCount())

	// An unknown hint (0) falls back to the speculative read.
	c.Delete("seg1")
	_, cached, err = c.Load(t.Context(), st, key, "seg1", size, 0)
	require.NoError(t, err)
	require.False(t, cached)
	require.Greater(t, st.getCount(), 2)

	hits, misses := c.Stats()
	require.Equal(t, int64(1), hits)
	require.Equal(t, int64(2), misses)
}

// TestFooterCacheNilLoadsWithoutCaching: a nil cache is valid and never caches.
func TestFooterCacheNilLoadsWithoutCaching(t *testing.T) {
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 10)
	key := "logs/svc-footer/x.glseg"
	size := putSegment(t, st, key, body)

	var c *FooterCache
	f, cached, err := c.Load(t.Context(), st, key, "seg1", size, footerLen)
	require.NoError(t, err)
	require.False(t, cached)
	require.NotNil(t, f)
	_, cached, err = c.Load(t.Context(), st, key, "seg1", size, footerLen)
	require.NoError(t, err)
	require.False(t, cached, "a nil cache must never serve from memory")
}

// TestFooterCacheSingleflight: N concurrent loads of one segment run ONE read;
// the observer reports a single shared load.
func TestFooterCacheSingleflight(t *testing.T) {
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 200)
	key := "logs/svc-footer/x.glseg"
	size := putSegment(t, st, key, body)
	require.Greater(t, size, int64(1024), "the object must be larger than the reduced tail window")
	reduceTail(t, 1024)

	started, release := st.blockGets()
	obs := &recordingObserver{}
	c := NewFooterCache(8)
	c.SetObserver(obs)

	const n = 16
	var wg sync.WaitGroup
	results := make([]*glseg.Footer, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], _, errs[i] = c.Load(context.Background(), st, key, "seg1", size, footerLen)
		}(i)
	}
	// Every goroutine must have joined the same in-flight load before it is
	// released.
	require.Eventually(t, func() bool { return flightWaiters(c, "seg1") == n }, time.Second, time.Millisecond)
	<-started
	release()
	wg.Wait()

	for i := range results {
		require.NoErrorf(t, errs[i], "caller %d", i)
		require.NotNil(t, results[i])
		require.Same(t, results[0], results[i], "all callers share one parsed footer")
	}
	loads, gets, shared, _ := obs.snapshot()
	require.Equal(t, 1, loads, "one underlying load")
	require.Equal(t, 2, gets, "guarded footer GET + header GET")
	require.Equal(t, 1, shared, "the load was shared")
	require.Equal(t, 2, st.getCount(), "N callers must not issue N reads")
}

// flightWaiters returns the number of waiters of the in-flight load of id
// (0 when none is in flight). The cache mutex is used directly because this is
// an in-package test.
func flightWaiters(c *FooterCache, id string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if call := c.flights[id]; call != nil {
		return call.waiters
	}
	return 0
}

// TestFooterCacheSingleflightCallerCancel: one caller cancelling its own context
// returns promptly and does not fail the other caller sharing the load (the load
// runs under a detached context with its own timeout).
func TestFooterCacheSingleflightCallerCancel(t *testing.T) {
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 200)
	key := "logs/svc-footer/x.glseg"
	size := putSegment(t, st, key, body)
	require.Greater(t, size, int64(1024), "the object must be larger than the reduced tail window")
	reduceTail(t, 1024)
	started, release := st.blockGets()

	c := NewFooterCache(8)
	c.SetLoadTimeout(5 * time.Second)

	ctxA, cancelA := context.WithCancel(context.Background())
	errA := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _, err := c.Load(ctxA, st, key, "seg1", size, footerLen)
		errA <- err
	}()
	<-started

	errB := make(chan error, 1)
	var footerB *glseg.Footer
	wg.Add(1)
	go func() {
		defer wg.Done()
		f, _, err := c.Load(context.Background(), st, key, "seg1", size, footerLen)
		footerB = f
		errB <- err
	}()
	require.Eventually(t, func() bool { return flightWaiters(c, "seg1") == 2 }, time.Second, time.Millisecond)

	cancelA()
	require.ErrorIs(t, <-errA, context.Canceled)

	release()
	require.NoError(t, <-errB)
	require.NotNil(t, footerB)
	wg.Wait()
	require.Equal(t, footerLen, footerB.FooterLen())
}

// TestFooterCacheAllWaitersCancelledNoLeak: when every caller cancels, the
// detached load still finishes (populating the cache) and no goroutine or flight
// entry is left behind.
func TestFooterCacheAllWaitersCancelledNoLeak(t *testing.T) {
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 200)
	key := "logs/svc-footer/x.glseg"
	size := putSegment(t, st, key, body)
	require.Greater(t, size, int64(1024), "the object must be larger than the reduced tail window")
	reduceTail(t, 1024)
	started, release := st.blockGets()

	c := NewFooterCache(8)
	c.SetLoadTimeout(5 * time.Second)
	before := runtime.NumGoroutine()

	const n = 8
	ctxs := make([]context.CancelFunc, n)
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		ctxs[i] = cancel
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _, errs[i] = c.Load(ctx, st, key, "seg1", size, footerLen)
		}(i)
	}
	require.Eventually(t, func() bool { return flightWaiters(c, "seg1") == n }, time.Second, time.Millisecond)
	<-started
	for _, cancel := range ctxs {
		cancel()
	}
	wg.Wait()
	for i := range errs {
		require.ErrorIs(t, errs[i], context.Canceled)
	}

	// The load keeps running detached and populates the cache.
	release()
	require.Eventually(t, func() bool { return c.Len() == 1 }, 2*time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return flightWaiters(c, "seg1") == 0 }, 2*time.Second, time.Millisecond)
	f, ok := c.Get("seg1")
	require.True(t, ok)
	require.NotNil(t, f)
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= before+2 }, 2*time.Second, 5*time.Millisecond)
}

// TestFooterCacheNegativeCache: stable failures are remembered for the TTL and
// returned without another GET; the TTL, the classification and the bound are
// all exercised.
func TestFooterCacheNegativeCache(t *testing.T) {
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	c := NewFooterCache(8)
	c.SetClock(func() time.Time { return now })
	obs := &recordingObserver{}
	c.SetObserver(obs)

	st := newRangeCountingStore()
	// A too-small object is not_glseg and needs no GET at all, so any GetRange
	// call would be visible.
	key := "logs/svc-footer/tiny.glseg"
	putSegment(t, st, key, []byte("junk"))

	f, cached, err := c.Load(t.Context(), st, key, "tiny", 4, 0)
	require.Nil(t, f)
	require.False(t, cached)
	require.Equal(t, ReasonNotGlseg, SegmentErrorReason(err))
	require.Equal(t, 1, c.NegativeLen())

	f, cached, err = c.Load(t.Context(), st, key, "tiny", 4, 0)
	require.Nil(t, f)
	require.False(t, cached)
	require.Equal(t, ReasonNotGlseg, SegmentErrorReason(err), "the classified reason survives the negative cache")
	_, _, _, negative := obs.snapshot()
	require.Equal(t, 1, negative, "the second read was answered from the negative cache")
	require.Equal(t, 0, st.getCount(), "neither load touched the object store")

	// Expiry: after the TTL the object is read again (and, being still corrupt,
	// remembered again).
	now = now.Add(DefaultNegativeTTL + time.Second)
	_, _, err = c.Load(t.Context(), st, key, "tiny", 4, 0)
	require.Equal(t, ReasonNotGlseg, SegmentErrorReason(err))
	require.Equal(t, 1, c.NegativeLen(), "the fresh failure is remembered again")

	// 0 disables the negative cache entirely.
	c.SetNegativeTTL(0)
	c.Delete("tiny") // also forgets the remembered failure
	before := c.NegativeLen()
	_, _, err = c.Load(t.Context(), st, key, "tiny", 4, 0)
	require.Equal(t, ReasonNotGlseg, SegmentErrorReason(err))
	require.Equal(t, before, c.NegativeLen(), "a disabled negative cache remembers nothing")
	c.SetNegativeTTL(DefaultNegativeTTL)
}

// TestFooterCacheNegativeCacheCorruptAndNotFound covers the other cacheable
// reasons plus the transient errors that must never be remembered.
func TestFooterCacheNegativeCacheCorruptAndNotFound(t *testing.T) {
	c := NewFooterCache(8)
	st := newRangeCountingStore()

	// corrupt: a valid segment whose footer CRC no longer matches.
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 20)
	corrupt := append([]byte(nil), body...)
	corrupt[len(corrupt)-16-int(footerLen)+5] ^= 0xff
	key := "logs/svc-footer/corrupt.glseg"
	size := putSegment(t, st, key, corrupt)
	_, _, err := c.Load(t.Context(), st, key, "corrupt", size, footerLen)
	require.Equal(t, ReasonCorrupt, SegmentErrorReason(err))
	getsAfterFirst := st.getCount()
	_, _, err = c.Load(t.Context(), st, key, "corrupt", size, footerLen)
	require.Equal(t, ReasonCorrupt, SegmentErrorReason(err))
	require.Equal(t, getsAfterFirst, st.getCount(), "a remembered corrupt segment is not re-read")

	// not_found: the object is missing.
	_, _, err = c.Load(t.Context(), st, "logs/missing.glseg", "missing", 100, 0)
	require.Equal(t, ReasonNotFound, SegmentErrorReason(err))
	_, _, err = c.Load(t.Context(), st, "logs/missing.glseg", "missing", 100, 0)
	require.Equal(t, ReasonNotFound, SegmentErrorReason(err))
	require.Contains(t, c.negativeReason("missing"), ReasonNotFound)

	// read/transient errors are never remembered: every call hits the store.
	st.mu.Lock()
	st.fail = errors.New("s3: 503 slow down")
	st.mu.Unlock()
	_, _, err = c.Load(t.Context(), st, key, "transient", size, footerLen)
	require.Equal(t, ReasonRead, SegmentErrorReason(err))
	_, _, err = c.Load(t.Context(), st, key, "transient", size, footerLen)
	require.Equal(t, ReasonRead, SegmentErrorReason(err))
	require.Empty(t, c.negativeReason("transient"), "transient errors must not enter the negative cache")
}

// negativeReason returns the classified reason of the remembered failure of id
// ("" when it is not remembered). In-package helper for the tests: it looks at
// every remembered (id, size) pair.
func (c *FooterCache) negativeReason(id string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, e := range c.negative {
		if key.id == id {
			return SegmentErrorReason(e.err)
		}
	}
	return ""
}

// TestFooterCacheNegativeCacheBounded: the negative cache never grows past
// maxNegativeEntries; the oldest entries are evicted.
func TestFooterCacheNegativeCacheBounded(t *testing.T) {
	c := NewFooterCache(8)
	st := newRangeCountingStore()
	const extra = 8
	total := maxNegativeEntries + extra
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("seg-%05d", i)
		// Too-small objects classify as not_glseg without any GET.
		putSegment(t, st, "logs/"+id+".glseg", []byte("x"))
		_, _, err := c.Load(t.Context(), st, "logs/"+id+".glseg", id, 1, 0)
		require.Equal(t, ReasonNotGlseg, SegmentErrorReason(err))
	}
	require.Equal(t, maxNegativeEntries, c.NegativeLen())
	require.Empty(t, c.negativeReason(fmt.Sprintf("seg-%05d", 0)), "the oldest entry is evicted")
	require.NotEmpty(t, c.negativeReason(fmt.Sprintf("seg-%05d", total-1)))
	c.Reset()
	require.Zero(t, c.NegativeLen(), "Reset drops the negative cache too")
}

// TestFooterCacheNegativeCacheKeyedBySize pins D3: the classification of a footer
// failure depends on the caller-supplied size (a stale tiny StoredBytes yields
// "too small"/not_glseg), so negative entries are keyed by (id, size) and a stale
// size can never poison a later correct Load of the same segment id.
func TestFooterCacheNegativeCacheKeyedBySize(t *testing.T) {
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 20)
	key := "logs/svc-footer/size-key.glseg"
	size := putSegment(t, st, key, body)
	c := NewFooterCache(8)

	// A stale tiny size classifies as not_glseg without any GET.
	_, _, err := c.Load(t.Context(), st, key, "seg-size", 4, 0)
	require.Equal(t, ReasonNotGlseg, SegmentErrorReason(err))
	require.Equal(t, 1, c.NegativeLen())
	require.Equal(t, 0, st.getCount())

	// The same id with the correct size must be read, not answered from the
	// remembered failure of the stale size.
	f, cached, err := c.Load(t.Context(), st, key, "seg-size", size, footerLen)
	require.NoError(t, err, "a stale size must not poison a correct load")
	require.False(t, cached)
	require.NotNil(t, f)
	require.Equal(t, footerLen, f.FooterLen())
	require.Positive(t, st.getCount(), "the correct load really read the object")

	// The stale-size entry stays until its TTL — it is harmless, it can only ever
	// answer a caller that still passes the stale size — and the correctly loaded
	// footer is served from the positive cache.
	gets := st.getCount()
	require.Equal(t, ReasonNotGlseg, c.negativeReason("seg-size"))
	f2, cached, err := c.Load(t.Context(), st, key, "seg-size", size, footerLen)
	require.NoError(t, err)
	require.True(t, cached)
	require.Same(t, f, f2)
	require.Equal(t, gets, st.getCount(), "a cache hit issues no GET")

	// A successful load of the same (id, size) pair supersedes its remembered
	// failure: Delete the footer and prove the next load really reads.
	c.Delete("seg-size")
	require.Zero(t, c.NegativeLen(), "Delete forgets every size of the segment")
	_, cached, err = c.Load(t.Context(), st, key, "seg-size", size, footerLen)
	require.NoError(t, err)
	require.False(t, cached)
	require.Greater(t, st.getCount(), gets)
}

// TestFooterCacheLoadTimeoutSentinel pins D2: a footer load whose own detached
// deadline expires fails with ErrFooterLoadTimeout for the leader AND its
// followers, is never a context.DeadlineExceeded (the callers' contexts are
// alive), is skipped by the SkipTracker as reason "read" (fatal=false) instead of
// aborting the query, and is never negative-cached.
func TestFooterCacheLoadTimeoutSentinel(t *testing.T) {
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 200)
	key := "logs/svc-footer/timeout.glseg"
	size := putSegment(t, st, key, body)
	require.Greater(t, size, int64(1024), "the object must be larger than the reduced tail window")
	reduceTail(t, 1024)

	started, release := st.blockGets()
	defer release()

	c := NewFooterCache(8)
	c.SetLoadTimeout(40 * time.Millisecond)

	const n = 4
	var wg sync.WaitGroup
	errs := make([]error, n)
	cacheds := make([]bool, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, cacheds[i], errs[i] = c.Load(context.Background(), st, key, "seg-stall", size, footerLen)
		}(i)
	}
	require.Eventually(t, func() bool { return flightWaiters(c, "seg-stall") == n }, time.Second, time.Millisecond)
	<-started
	wg.Wait()

	for i := range errs {
		require.ErrorIsf(t, errs[i], ErrFooterLoadTimeout, "waiter %d", i)
		require.Falsef(t, errors.Is(errs[i], context.DeadlineExceeded), "waiter %d must not look like a caller timeout", i)
		require.Falsef(t, errors.Is(errs[i], context.Canceled), "waiter %d must not look like a caller cancellation", i)
		require.False(t, cacheds[i])
		require.Equal(t, ReasonRead, SegmentErrorReason(errs[i]))
	}
	require.Zero(t, c.NegativeLen(), "a footer load timeout is never negative-cached")

	var reasons []string
	skips := NewSkipTracker(func(reason string) { reasons = append(reasons, reason) })
	require.False(t, skips.Skip("seg-stall", errs[0]), "a read timeout must be skipped, not abort the query")
	require.Equal(t, 1, skips.Count())
	require.Equal(t, []string{ReasonRead}, reasons)

	// A waiter whose OWN context ends still gets its own context error; the
	// detached load keeps running (and here finishes once the store is released).
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, _, err := c.Load(ctx, st, key, "seg-stall", size, footerLen)
		errCh <- err
	}()
	require.Eventually(t, func() bool { return flightWaiters(c, "seg-stall") == 1 }, time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)

	release()
	require.Eventually(t, func() bool { return c.Len() == 1 }, 2*time.Second, time.Millisecond,
		"the detached load still populates the cache")
}

// TestFooterCacheAdmissionLeaderOnly pins the D4 mechanics of the cache: only the
// flight leader calls the I/O admission, followers and cache hits take no slot,
// and the load still runs once.
func TestFooterCacheAdmissionLeaderOnly(t *testing.T) {
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 200)
	key := "logs/svc-footer/leader.glseg"
	size := putSegment(t, st, key, body)
	reduceTail(t, 1024)

	gate := NewGate(GateConfig{Capacity: 1, QueueTimeout: 25 * time.Millisecond})
	require.NotNil(t, gate)
	lim := NewGatedLimiter(4, gate, PriorityNormal)
	opts := LoadOpts{Acquire: lim.AcquireFunc()}
	require.NotNil(t, opts.Acquire)

	started, release := st.blockGets()
	c := NewFooterCache(8)

	const n = 8
	var wg sync.WaitGroup
	results := make([]*glseg.Footer, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], _, errs[i] = c.Load(context.Background(), st, key, "seg-leader", size, footerLen, opts)
		}(i)
	}
	require.Eventually(t, func() bool { return flightWaiters(c, "seg-leader") == n }, time.Second, time.Millisecond)
	<-started
	require.Equal(t, 1, gate.InFlight(), "one leader, one slot — the followers hold none")
	// The followers wait longer than the gate queue timeout without being
	// rejected: they never try to acquire.
	require.Never(t, func() bool { return gate.Waiting() > 0 }, 40*time.Millisecond, 5*time.Millisecond,
		"followers must not queue on the gate")
	release()
	wg.Wait()
	for i := range errs {
		require.NoErrorf(t, errs[i], "follower %d", i)
		require.False(t, errors.Is(errs[i], ErrGateBusy))
		require.Same(t, results[0], results[i])
	}
	require.Zero(t, gate.InFlight())
	require.Zero(t, gate.Waiting())
	require.Equal(t, 2, st.getCount(), "one footer load, not N")

	// A cache hit takes no slot even when the gate is saturated.
	holder, err := gate.Acquire(t.Context(), NewOwner(), PriorityNormal)
	require.NoError(t, err)
	require.Equal(t, 1, gate.InFlight())
	f, cached, err := c.Load(t.Context(), st, key, "seg-leader", size, footerLen, opts)
	require.NoError(t, err)
	require.True(t, cached)
	require.Same(t, results[0], f)
	require.Equal(t, 1, gate.InFlight(), "a cache hit never acquires")
	holder()
	require.Zero(t, gate.InFlight())
}

// TestFooterCacheAdmissionBusyPropagates pins the D4 busy policy: an admission
// failure of the leader is returned unchanged to the leader and to every follower
// of its flight (propagate, no leader retry), stays ErrGateBusy, is never
// negative-cached and does not poison a later load once the gate is free.
func TestFooterCacheAdmissionBusyPropagates(t *testing.T) {
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 20)
	key := "logs/svc-footer/busy.glseg"
	size := putSegment(t, st, key, body)
	c := NewFooterCache(8)

	// Deterministic leader/follower: the leader blocks inside the admission until
	// the test released it with ErrGateBusy.
	admitted := make(chan struct{})
	releaseAdmission := make(chan struct{})
	var once sync.Once
	acq := func(ctx context.Context) (func(), error) {
		once.Do(func() { close(admitted) })
		select {
		case <-releaseAdmission:
			return nil, ErrGateBusy
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	opts := LoadOpts{Acquire: acq}

	const n = 2
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _, errs[i] = c.Load(context.Background(), st, key, "seg-busy", size, footerLen, opts)
		}(i)
	}
	require.Eventually(t, func() bool { return flightWaiters(c, "seg-busy") == n }, time.Second, time.Millisecond)
	<-admitted
	close(releaseAdmission)
	wg.Wait()
	for i := range errs {
		require.ErrorIsf(t, errs[i], ErrGateBusy, "waiter %d", i)
		require.False(t, errors.Is(errs[i], context.DeadlineExceeded))
	}
	require.Zero(t, c.NegativeLen(), "a busy gate is never negative-cached")
	require.Equal(t, 0, st.getCount(), "no GET was issued without an admission")

	// The real gate path: the only slot is held by another owner.
	gate := NewGate(GateConfig{Capacity: 1, QueueTimeout: 20 * time.Millisecond})
	lim := NewGatedLimiter(2, gate, PriorityHigh)
	realOpts := LoadOpts{Acquire: lim.AcquireFunc()}
	holder, err := gate.Acquire(t.Context(), NewOwner(), PriorityNormal)
	require.NoError(t, err)
	_, _, err = c.Load(t.Context(), st, key, "seg-busy", size, footerLen, realOpts)
	require.ErrorIs(t, err, ErrGateBusy)
	require.False(t, errors.Is(err, context.DeadlineExceeded))
	require.Zero(t, c.NegativeLen())
	require.Equal(t, 0, st.getCount())
	require.Zero(t, gate.Waiting())

	// Once the gate is free the same load succeeds.
	holder()
	f, cached, err := c.Load(t.Context(), st, key, "seg-busy", size, footerLen, realOpts)
	require.NoError(t, err)
	require.False(t, cached)
	require.NotNil(t, f)
	require.Greater(t, st.getCount(), 0)
	require.Zero(t, gate.InFlight())
}

// TestFooterCacheAdmissionContextErrorIsLoadTimeout: an admission that waits on a
// gate without a queue timeout and dies with the flight's OWN detached deadline is
// reported as ErrFooterLoadTimeout, not as a caller cancellation (D2 + D4).
func TestFooterCacheAdmissionContextErrorIsLoadTimeout(t *testing.T) {
	st := newRangeCountingStore()
	body, footerLen := testSegment(t, "abcdef0123456789abcdef0123456789", 20)
	key := "logs/svc-footer/admit-timeout.glseg"
	size := putSegment(t, st, key, body)

	c := NewFooterCache(8)
	c.SetLoadTimeout(40 * time.Millisecond)
	// A gate with NO queue timeout only gives up when the flight context ends.
	gate := NewGate(GateConfig{Capacity: 1})
	lim := NewGatedLimiter(1, gate, PriorityNormal)
	opts := LoadOpts{Acquire: lim.AcquireFunc()}

	holder, err := gate.Acquire(t.Context(), NewOwner(), PriorityNormal)
	require.NoError(t, err)
	defer holder()

	_, _, err = c.Load(t.Context(), st, key, "seg-admit", size, footerLen, opts)
	require.ErrorIs(t, err, ErrFooterLoadTimeout)
	require.False(t, errors.Is(err, context.DeadlineExceeded))
	require.False(t, errors.Is(err, context.Canceled))
	require.Equal(t, ReasonRead, SegmentErrorReason(err))
	require.Zero(t, c.NegativeLen())
}
