package segread

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// rangeLogStore records the byte ranges of every GetRange so a test can assert
// exactly which reads a footer load and a lazy index-tier load performed. It can
// block or fail selected ranges.
type rangeLogStore struct {
	inner *objstore.Memory

	mu     sync.Mutex
	ranges [][2]int64
	block  map[string]chan struct{}
	fail   func(key string, off, length int64) error
	short  bool
}

func newRangeLogStore() *rangeLogStore {
	return &rangeLogStore{inner: objstore.NewMemory(), block: map[string]chan struct{}{}}
}

var _ objstore.Store = (*rangeLogStore)(nil)

func (s *rangeLogStore) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	return s.inner.Put(ctx, key, body, size, meta)
}

func (s *rangeLogStore) Head(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	return s.inner.Head(ctx, key)
}

func (s *rangeLogStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	s.mu.Lock()
	s.ranges = append(s.ranges, [2]int64{off, length})
	gate := s.block[key]
	fail := s.fail
	short := s.short
	s.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if fail != nil {
		if err := fail(key, off, length); err != nil {
			return nil, err
		}
	}
	rc, err := s.inner.GetRange(ctx, key, off, length)
	if err != nil {
		return nil, err
	}
	if short {
		// One byte short: the caller must detect the truncation instead of parsing
		// a partial Bloom.
		data, rerr := io.ReadAll(rc)
		_ = rc.Close()
		if rerr != nil {
			return nil, rerr
		}
		if len(data) == 0 {
			return io.NopCloser(bytes.NewReader(data)), nil
		}
		return io.NopCloser(bytes.NewReader(data[:len(data)-1])), nil
	}
	return rc, nil
}

func (s *rangeLogStore) Delete(ctx context.Context, key string) error {
	return s.inner.Delete(ctx, key)
}

func (s *rangeLogStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectInfo) error) error {
	return s.inner.List(ctx, prefix, fn)
}

func (s *rangeLogStore) resetRanges() {
	s.mu.Lock()
	s.ranges = nil
	s.mu.Unlock()
}

func (s *rangeLogStore) recorded() [][2]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([][2]int64, len(s.ranges))
	copy(out, s.ranges)
	return out
}

func (s *rangeLogStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.ranges)
}

// tierSegmentForCache encodes a multi-block log segment with trace ids (so it has
// block trace Blooms) and an indexed message (so it has a token Bloom).
func tierSegmentForCache(t *testing.T, id string, rows int) (body []byte, footerLen int64) {
	t.Helper()
	const bucketUS = int64(1_700_000_000_000_000)
	opts := glseg.Options{
		Service:       "svc-tier",
		BucketStartUS: bucketUS,
		SegmentID:     id,
		BlockRawBytes: 4 << 10,
	}
	b := glseg.NewLogBuilder(opts)
	for i := 0; i < rows; i++ {
		b.Add(logdomain.LogRecord{
			ID:       kernel.RecordID(int64(2_000_000 + i)),
			TsUS:     bucketUS + int64(i)*1000,
			RecvUS:   bucketUS + int64(i)*1000 + 10,
			Level:    kernel.LevelInfo,
			Service:  opts.Service,
			Instance: "pod-1",
			TraceID:  kernel.TraceID(fmt.Sprintf("%032x", i+1)),
			Msg:      fmt.Sprintf("row %d create order", i),
		})
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(t, err)
	require.Equal(t, int64(buf.Len()), size)
	require.NotNil(t, meta.Blooms.Token)
	require.Greater(t, meta.BlockCount(), 2)
	return buf.Bytes(), meta.FooterLen
}

// tierObserver records the tier-qualified counters.
type tierObserver struct {
	mu      sync.Mutex
	hits    map[string]int
	misses  map[string]int
	lazyGet int
}

func newTierObserver() *tierObserver {
	return &tierObserver{hits: map[string]int{}, misses: map[string]int{}}
}

func (o *tierObserver) OnTierHit(tier string)  { o.mu.Lock(); o.hits[tier]++; o.mu.Unlock() }
func (o *tierObserver) OnTierMiss(tier string) { o.mu.Lock(); o.misses[tier]++; o.mu.Unlock() }
func (o *tierObserver) OnIndexLazyLoad()       { o.mu.Lock(); o.lazyGet++; o.mu.Unlock() }

func (o *tierObserver) snapshot() (hits, misses map[string]int, lazy int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	h, m := map[string]int{}, map[string]int{}
	for k, v := range o.hits {
		h[k] = v
	}
	for k, v := range o.misses {
		m[k] = v
	}
	return h, m, o.lazyGet
}

// tierFixture stores one tiered segment and returns a cache prepared for it.
func tierFixture(t *testing.T) (st *rangeLogStore, key, id string, size, footerLen int64, c *FooterCache, obs *tierObserver) {
	t.Helper()
	st = newRangeLogStore()
	body, fl := tierSegmentForCache(t, "abcdef0123456789abcdef0123456789", 300)
	key = "logs/svc-tier/x.glseg"
	require.NoError(t, st.Put(t.Context(), key, bytes.NewReader(body), int64(len(body)), nil))
	size, footerLen = int64(len(body)), fl
	obs = newTierObserver()
	c = NewFooterCacheConfig(FooterCacheConfig{Capacity: 8, TierObserver: obs})
	return st, key, "seg-tier", size, footerLen, c, obs
}

// TestFooterCacheNeedIndexKeepsBloomsFromTheSameRead: a keyword/trace query asks
// for the index tier, so the Blooms are taken from the footer GET that is already
// paid for — no extra read ever happens later.
func TestFooterCacheNeedIndexKeepsBloomsFromTheSameRead(t *testing.T) {
	st, key, id, size, footerLen, c, obs := tierFixture(t)

	f, cached, err := c.Load(t.Context(), st, key, id, size, footerLen, LoadOpts{NeedIndex: true})
	require.NoError(t, err)
	require.False(t, cached)
	require.False(t, f.IndexResident(), "the index tier is owned by the index cache, not the footer")
	require.Greater(t, c.IndexLen(), 1, "the token Bloom and the block Blooms were deposited")
	require.Positive(t, c.IndexBytes())
	require.Equal(t, f.SummaryBytes(), c.Bytes(), "the summary tier accounts the footer without Blooms")

	before := st.count()
	ok, err := f.MayContainAllTokensCtx(t.Context(), [][]byte{[]byte("create")})
	require.NoError(t, err)
	require.True(t, ok)
	blocks, err := f.SelectBlocksCtx(t.Context(), kernel.MustTimeRange(f.Meta.MinTsUS, f.Meta.MaxTsUS+1), kernel.TraceID(fmt.Sprintf("%032x", 5)))
	require.NoError(t, err)
	require.NotEmpty(t, blocks)
	require.Equal(t, before, st.count(), "the Blooms came with the footer GET")

	_, _, lazy := obs.snapshot()
	require.Zero(t, lazy)
}

// TestFooterCacheSummaryOnlyLazyLoads pins the lazy path: a summary-only footer
// fetches exactly the Bloom it needs, with ONE ranged GET of exactly that Bloom,
// once.
func TestFooterCacheSummaryOnlyLazyLoads(t *testing.T) {
	st, key, id, size, footerLen, c, obs := tierFixture(t)

	f, _, err := c.Load(t.Context(), st, key, id, size, footerLen)
	require.NoError(t, err)
	require.False(t, f.IndexResident())
	require.Zero(t, c.IndexLen(), "a summary-only load deposits nothing")
	require.Zero(t, c.IndexBytes())
	footLoadGets := st.count()

	tok := f.TokenBloomRef()
	require.NotNil(t, tok)
	areaOff, _ := f.BloomArea()

	ok, err := f.MayContainAllTokensCtx(t.Context(), [][]byte{[]byte("create")})
	require.NoError(t, err)
	require.True(t, ok)
	ranges := st.recorded()[footLoadGets:]
	require.Len(t, ranges, 1, "the token Bloom is fetched with exactly one ranged GET")
	require.Equal(t, [2]int64{areaOff + tok.Off, tok.Len}, ranges[0],
		"the GET covers exactly the token Bloom")

	// A second query reuses the cached Bloom.
	before := st.count()
	ok, err = f.MayContainAllTokensCtx(t.Context(), [][]byte{[]byte("create")})
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = f.MayContainAllTokensCtx(t.Context(), [][]byte{[]byte("zzzznotpresenttoken")})
	require.NoError(t, err)
	require.False(t, ok, "the fetched Bloom prunes an absent token")
	require.Equal(t, before, st.count(), "an index-tier hit issues no GET")

	hits, misses, lazy := obs.snapshot()
	require.Equal(t, 2, hits[TierIndex], "the second and third lookup hit the index tier")
	require.Equal(t, 1, misses[TierIndex])
	require.Equal(t, 1, lazy)
}

// TestFooterCacheLazyBlockBloomsOnlyForSelectedBlocks: a trace query only fetches
// the block Blooms of the blocks inside its time range.
func TestFooterCacheLazyBlockBloomsOnlyForSelectedBlocks(t *testing.T) {
	st, key, id, size, footerLen, c, _ := tierFixture(t)
	f, _, err := c.Load(t.Context(), st, key, id, size, footerLen)
	require.NoError(t, err)
	footGets := st.count()

	blocks := f.AllBlocks()
	require.Greater(t, len(blocks), 2)
	// One block worth of time range: only that block's Bloom may be fetched.
	b := blocks[1]
	rng := kernel.MustTimeRange(b.MinTsUS, b.MaxTsUS+1)
	_, err = f.SelectBlocksCtx(t.Context(), rng, kernel.TraceID(fmt.Sprintf("%032x", 1)))
	require.NoError(t, err)
	require.Equal(t, 1, st.count()-footGets, "only the Bloom of the block inside the range is read")

	// A wider range with a trace that sits in the first block: the time pruning
	// alone already restricts which Blooms are fetched.
	wide := kernel.MustTimeRange(f.Meta.MinTsUS, f.Meta.MaxTsUS+1)
	sel, err := f.SelectBlocksCtx(t.Context(), wide, kernel.TraceID(fmt.Sprintf("%032x", 1)))
	require.NoError(t, err)
	require.NotEmpty(t, sel)

	before := st.count()
	_, err = f.SelectBlocksCtx(t.Context(), rng, kernel.TraceID(fmt.Sprintf("%032x", 1)))
	require.NoError(t, err)
	_, err = f.SelectBlocksCtx(t.Context(), wide, kernel.TraceID(fmt.Sprintf("%032x", 1)))
	require.NoError(t, err)
	require.Equal(t, before, st.count(), "the block Blooms are cached")

	// Deleting the segment drops its index tier, so the next use re-reads.
	c.Delete(id)
	require.Zero(t, c.IndexLen())
	require.Zero(t, c.Len())
	f2, _, err := c.Load(t.Context(), st, key, id, size, footerLen)
	require.NoError(t, err)
	afterDelete := st.count()
	_, err = f2.SelectBlocksCtx(t.Context(), rng, kernel.TraceID(fmt.Sprintf("%032x", 1)))
	require.NoError(t, err)
	require.Greater(t, st.count(), afterDelete)
}

// TestFooterCacheLazyBloomSingleflight: N goroutines that need the same missing
// Bloom collapse into ONE ranged GET and all see the same answer.
func TestFooterCacheLazyBloomSingleflight(t *testing.T) {
	st, key, id, size, footerLen, c, _ := tierFixture(t)
	f, _, err := c.Load(t.Context(), st, key, id, size, footerLen)
	require.NoError(t, err)
	footGets := st.count()

	gate := make(chan struct{})
	st.mu.Lock()
	st.block[key] = gate
	st.mu.Unlock()

	const n = 12
	var wg sync.WaitGroup
	results := make([]bool, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = f.MayContainAllTokensCtx(context.Background(), [][]byte{[]byte("create")})
		}(i)
	}
	require.Eventually(t, func() bool { return bloomWaiters(c, bloomTokenKey(id)) == n }, 2*time.Second, time.Millisecond)
	st.mu.Lock()
	st.block[key] = nil
	st.mu.Unlock()
	close(gate)
	wg.Wait()
	for i := range results {
		require.NoErrorf(t, errs[i], "caller %d", i)
		require.True(t, results[i])
	}
	require.Equal(t, footGets+1, st.count(), "N callers must not issue N bloom GETs")
}

// bloomWaiters returns the number of callers waiting on the bloom flight of key.
func bloomWaiters(c *FooterCache, key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if call := c.bloomFlights[key]; call != nil {
		return call.waiters
	}
	return 0
}

// TestFooterCacheLazyBloomErrors: a failing Bloom read is reported (the segment
// must be skipped by the caller), a short read is a corruption, and neither answer
// prunes anything.
func TestFooterCacheLazyBloomErrors(t *testing.T) {
	st, key, id, size, footerLen, c, obs := tierFixture(t)
	f, _, err := c.Load(t.Context(), st, key, id, size, footerLen)
	require.NoError(t, err)

	st.mu.Lock()
	st.fail = func(string, int64, int64) error { return errors.New("s3: 503 slow down") }
	st.mu.Unlock()
	ok, err := f.MayContainAllTokensCtx(t.Context(), [][]byte{[]byte("create")})
	require.True(t, ok, "a failed Bloom load never prunes the segment")
	require.Error(t, err)
	require.Equal(t, ReasonRead, SegmentErrorReason(err))

	// The failure is not remembered as a negative entry: the next call retries.
	before := st.count()
	_, _ = f.MayContainAllTokensCtx(t.Context(), [][]byte{[]byte("create")})
	require.Greater(t, st.count(), before)

	// A short read is a corrupt segment, not a silent prune.
	st.mu.Lock()
	st.fail = nil
	st.short = true
	st.mu.Unlock()
	ok, err = f.MayContainAllTokensCtx(t.Context(), [][]byte{[]byte("create")})
	require.True(t, ok)
	require.ErrorIs(t, err, glseg.ErrCorrupt)

	st.mu.Lock()
	st.short = false
	st.mu.Unlock()
	ok, err = f.MayContainAllTokensCtx(t.Context(), [][]byte{[]byte("create")})
	require.NoError(t, err)
	require.True(t, ok)
	_, misses, _ := obs.snapshot()
	require.Positive(t, misses[TierIndex])
}

// TestFooterCacheLazyBloomContext: a cancelled context aborts the lazy load and is
// never mistaken for a segment failure.
func TestFooterCacheLazyBloomContext(t *testing.T) {
	st, key, id, size, footerLen, c, _ := tierFixture(t)
	f, _, err := c.Load(t.Context(), st, key, id, size, footerLen)
	require.NoError(t, err)

	gate := make(chan struct{})
	st.mu.Lock()
	st.block[key] = gate
	st.mu.Unlock()
	defer close(gate)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, lerr := f.MayContainAllTokensCtx(ctx, [][]byte{[]byte("create")})
		done <- lerr
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case lerr := <-done:
		require.ErrorIs(t, lerr, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("a cancelled caller must return promptly")
	}
}

// countingAcquirer counts the admissions it grants and can fail them.
type countingAcquirer struct {
	mu    sync.Mutex
	calls int
	err   error
}

func (a *countingAcquirer) acquire(context.Context) (func(), error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	if a.err != nil {
		return nil, a.err
	}
	return func() {}, nil
}

func (a *countingAcquirer) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls
}

// TestFooterCacheLazyBloomAdmission: the lazy Bloom GET goes through the per-query
// admission hook the caller carries in the context, exactly once (and a busy gate
// propagates unchanged).
func TestFooterCacheLazyBloomAdmission(t *testing.T) {
	st, key, id, size, footerLen, c, _ := tierFixture(t)
	f, _, err := c.Load(t.Context(), st, key, id, size, footerLen)
	require.NoError(t, err)

	acq := &countingAcquirer{}
	ctx := WithLoadOpts(t.Context(), LoadOpts{Acquire: acq.acquire})
	_, err = f.MayContainAllTokensCtx(ctx, [][]byte{[]byte("create")})
	require.NoError(t, err)
	require.Equal(t, 1, acq.calls, "one admission per ranged Bloom GET")

	// A cached Bloom needs no admission at all.
	_, err = f.MayContainAllTokensCtx(ctx, [][]byte{[]byte("create")})
	require.NoError(t, err)
	require.Equal(t, 1, acq.calls)

	// A rejected admission aborts with the unchanged error and is not cached.
	c.Delete(id)
	f2, _, err := c.Load(t.Context(), st, key, id, size, footerLen)
	require.NoError(t, err)
	busy := &countingAcquirer{err: ErrGateBusy}
	ctxBusy := WithLoadOpts(t.Context(), LoadOpts{Acquire: busy.acquire})
	ok, err := f2.MayContainAllTokensCtx(ctxBusy, [][]byte{[]byte("create")})
	require.True(t, ok)
	require.ErrorIs(t, err, ErrGateBusy)
	ok, err = f2.MayContainAllTokensCtx(ctx, [][]byte{[]byte("create")})
	require.NoError(t, err, "a gate rejection is never cached")
	require.True(t, ok)
}

// TestFooterCacheIndexTierBudget: the index tier is bounded by bytes and evicts
// like the summary tier.
func TestFooterCacheIndexTierBudget(t *testing.T) {
	c := NewFooterCacheConfig(FooterCacheConfig{Capacity: 8, IndexBytes: 4096, IndexEntries: 64})
	st, key, id, size, footerLen, _, _ := tierFixture(t)
	_ = st
	_ = key
	require.Zero(t, c.IndexBytes())

	// Deposit synthetic Blooms that are bigger than the whole budget: the newest
	// entry is still kept, and the tier never grows unbounded.
	for i := 0; i < 20; i++ {
		bits := make([]byte, 2048)
		bits[0] = byte(i)
		bl, err := glseg.ParseBloom(glseg.BloomRef{Len: int64(len(bits)), K: 7}, bits)
		require.NoError(t, err)
		c.putBloom(fmt.Sprintf("%s\x00b%d", id, i), bl)
	}
	require.LessOrEqual(t, c.IndexLen(), c.index.Capacity())
	require.Equal(t, 1, c.IndexLen(), "each entry alone exceeds the budget")
	_ = size
	_ = footerLen
}

// TestFooterCacheTierStats: the tier-qualified snapshot reports both tiers.
func TestFooterCacheTierStats(t *testing.T) {
	st, key, id, size, footerLen, c, _ := tierFixture(t)
	_, _, err := c.Load(t.Context(), st, key, id, size, footerLen, LoadOpts{NeedIndex: true})
	require.NoError(t, err)
	summary := c.TierStats(TierSummary)
	require.Equal(t, 1, summary.Entries)
	require.Positive(t, summary.Capacity)
	require.Positive(t, summary.Bytes)
	index := c.TierStats(TierIndex)
	require.Greater(t, index.Entries, 1)
	require.Positive(t, index.Bytes)
	require.Zero(t, c.TierStats(TierIndex).Capacity, "the index tier is byte-bounded")

	// A hit promotes inside the SLRU, a miss is counted.
	_, ok := c.Get(id)
	require.True(t, ok)
	require.Equal(t, int64(1), c.TierStats(TierSummary).Hits)
	_, ok = c.Get("absent")
	require.False(t, ok)
	require.Equal(t, int64(2), c.TierStats(TierSummary).Misses, "the load miss and the absent key")
	require.Equal(t, int64(1), c.TierStats(TierSummary).Promotions)

	c.Reset()
	require.Zero(t, c.Len())
	require.Zero(t, c.IndexLen())
	require.Zero(t, c.Bytes())
}

// TestBloomRangeBounds pins the defensive bounds of a lazy Bloom range: a hostile
// or corrupted descriptor can never request bytes outside the bloom area or a huge
// allocation.
func TestBloomRangeBounds(t *testing.T) {
	s := &bloomSession{bloomOff: 100, bloomLen: 50}
	off, length, ok := s.bloomRange(glseg.BloomRef{Off: 10, Len: 20})
	require.True(t, ok)
	require.Equal(t, int64(110), off)
	require.Equal(t, int64(20), length)

	for name, ref := range map[string]glseg.BloomRef{
		"negative off":    {Off: -1, Len: 10},
		"zero len":        {Off: 10, Len: 0},
		"beyond area":     {Off: 45, Len: 10},
		"off past area":   {Off: 51, Len: 1},
		"huge len":        {Off: 0, Len: glseg.MaxFooterBytes() + 1},
		"overflowing off": {Off: 1 << 62, Len: 10},
	} {
		_, _, ok := s.bloomRange(ref)
		require.Falsef(t, ok, "%s must be rejected", name)
	}
}
