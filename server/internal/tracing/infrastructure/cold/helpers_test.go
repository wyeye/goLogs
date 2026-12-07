package cold

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

var (
	baseUS = time.Date(2025, 1, 1, 3, 0, 0, 0, time.UTC).UnixMicro()
	hourUS = int64(3600) * 1_000_000
	secUS  = int64(1_000_000)

	traceMain  = kernel.TraceID("0af7651916cd43dd8448eb211c80319c")
	traceOther = kernel.TraceID("4bf92f3577b34da6a3ce929d0e0e4736")
)

const (
	orderSvc = "order-svc"
	paySvc   = "pay-svc"
)

// countingStore counts range reads per key so tests can assert that pruned
// segments are opened for their footer only.
type countingStore struct {
	inner *objstore.Memory

	mu          sync.Mutex
	perKey      map[string]int
	inflight    int
	maxInflight int
	delay       time.Duration
	hook        func(ctx context.Context, key string, off, length int64) error
}

func newCountingStore() *countingStore {
	return &countingStore{inner: objstore.NewMemory(), perKey: map[string]int{}}
}

var _ objstore.Store = (*countingStore)(nil)

func (s *countingStore) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	return s.inner.Put(ctx, key, body, size, meta)
}

func (s *countingStore) Head(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	return s.inner.Head(ctx, key)
}

func (s *countingStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	s.mu.Lock()
	s.perKey[key]++
	s.inflight++
	if s.inflight > s.maxInflight {
		s.maxInflight = s.inflight
	}
	delay, hook := s.delay, s.hook
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.inflight--
		s.mu.Unlock()
	}()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if hook != nil {
		if err := hook(ctx, key, off, length); err != nil {
			return nil, err
		}
	}
	return s.inner.GetRange(ctx, key, off, length)
}

func (s *countingStore) Delete(ctx context.Context, key string) error {
	return s.inner.Delete(ctx, key)
}

func (s *countingStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectInfo) error) error {
	return s.inner.List(ctx, prefix, fn)
}

func (s *countingStore) resetReads() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.perKey = map[string]int{}
	s.maxInflight = 0
}

func (s *countingStore) readsOf(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.perKey[key]
}

func (s *countingStore) peakConcurrency() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxInflight
}

// spanSpec describes one span segment of the fixture.
type spanSpec struct {
	service       string
	bucketUS      int64
	spans         []tracingdomain.Span
	blockRawBytes int
}

// fixture holds committed span segments plus their manifest rows.
type fixture struct {
	t        *testing.T
	store    *countingStore
	manifest *memory.Manifest
	reader   *Reader
	keys     map[string]string // segment id -> object key
}

func newFixture(t *testing.T, specs []spanSpec, mutate ...func(*Config)) *fixture {
	t.Helper()
	f := &fixture{
		t:        t,
		store:    newCountingStore(),
		manifest: memory.NewManifest(nil),
		keys:     map[string]string{},
	}
	for _, spec := range specs {
		f.addSegment(spec)
	}
	cfg := Config{
		Manifest:        f.manifest,
		Store:           f.store,
		Concurrency:     8,
		FooterCacheSize: 32,
		Clock:           kernel.NewFakeClock(time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)),
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	for _, m := range mutate {
		if m != nil {
			m(&cfg)
		}
	}
	r, err := New(cfg)
	require.NoError(t, err)
	f.reader = r
	return f
}

func (f *fixture) addSegment(spec spanSpec) string {
	f.t.Helper()
	blockRaw := spec.blockRawBytes
	if blockRaw == 0 {
		blockRaw = 4 << 10
	}
	b := glseg.NewSpanBuilder(glseg.Options{
		Service:       spec.service,
		BucketStartUS: spec.bucketUS,
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: blockRaw,
		CreatedUS:     spec.bucketUS,
	})
	for _, span := range spec.spans {
		b.Add(span)
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(f.t, err)
	key := glseg.ObjectKey(glseg.KindSpan, spec.service, kernel.TimeFromMicro(spec.bucketUS), time.UTC, meta.SegmentID)
	require.NoError(f.t, f.store.Put(context.Background(), key, bytes.NewReader(buf.Bytes()), size, map[string]string{
		"golog-format": "1",
		"golog-kind":   string(meta.Kind),
	}))
	require.NoError(f.t, f.manifest.Insert(context.Background(), logdomain.ChunkManifest{
		SegmentID:     meta.SegmentID,
		Kind:          logdomain.SegmentSpan,
		Service:       meta.Service,
		BucketStartUS: meta.BucketStartUS,
		MinTsUS:       meta.MinTsUS,
		MaxTsUS:       meta.MaxTsUS,
		MinRecvUS:     meta.MinRecvUS,
		MaxRecvUS:     meta.MaxRecvUS,
		RowCount:      meta.Rows,
		RawBytes:      meta.RawBytes,
		StoredBytes:   size,
		FooterLen:     meta.FooterLen,
		S3Key:         key,
		FormatVersion: int(meta.FormatVersion),
		CreatedUS:     meta.CreatedUS,
	}))
	f.keys[meta.SegmentID] = key
	return meta.SegmentID
}

// spanID builds a deterministic 16-char span id from n.
func spanID(n int) kernel.SpanID { return kernel.SpanID(fmt.Sprintf("%016x", n)) }

// span builds a span.
func span(trace kernel.TraceID, n int, service, name string, startUS int64) tracingdomain.Span {
	return tracingdomain.Span{
		TraceID:    trace,
		SpanID:     spanID(n),
		Service:    service,
		Instance:   "pod-1",
		Name:       name,
		Kind:       tracingdomain.KindServer,
		StartUS:    startUS,
		DurationUS: int64(1000),
		Status:     tracingdomain.StatusOK,
		RecvUS:     startUS + 10,
	}
}

// traceFixture builds three span segments: a gateway/service pair at 03:00 and a
// pay service at 05:00, with a replayed duplicate span in two segments.
func traceFixture(t *testing.T, mutate ...func(*Config)) *fixture {
	t.Helper()
	main := []tracingdomain.Span{
		span(traceMain, 1, orderSvc, "POST /orders", baseUS),
		span(traceMain, 2, orderSvc, "SELECT orders", baseUS+1000),
		span(traceMain, 3, paySvc, "POST /pay", baseUS+2000),
		span(traceOther, 4, orderSvc, "unrelated", baseUS+2500),
	}
	later := []tracingdomain.Span{
		span(traceMain, 5, paySvc, "POST /pay", baseUS+2*hourUS),
		span(traceOther, 6, paySvc, "other trace", baseUS+2*hourUS+1000),
	}
	// A crash replay stores span 1 twice (two segments of the same hour,
	// docs/glseg.md §7).
	replay := []tracingdomain.Span{span(traceMain, 1, orderSvc, "POST /orders", baseUS)}
	return newFixture(t, []spanSpec{
		{service: orderSvc, bucketUS: baseUS, spans: main, blockRawBytes: 2 << 10},
		{service: orderSvc, bucketUS: baseUS, spans: replay, blockRawBytes: 2 << 10},
		{service: paySvc, bucketUS: baseUS + 2*hourUS, spans: later, blockRawBytes: 2 << 10},
	}, mutate...)
}

// TestByTraceAcrossSegments checks the spans of a trace are found across
// services/buckets, de-duplicated and ordered by (start_us, span_id).
func TestByTraceAcrossSegments(t *testing.T) {
	f := traceFixture(t)
	rng, err := kernel.NewTimeRange(baseUS, baseUS+3*hourUS)
	require.NoError(t, err)
	spans, stats, err := f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.False(t, stats.Truncated)
	require.Equal(t, 3, stats.CandidateSegments)
	require.Len(t, spans, 4)
	wantIDs := []kernel.SpanID{spanID(1), spanID(2), spanID(3), spanID(5)}
	for i, want := range wantIDs {
		require.Equal(t, want, spans[i].SpanID)
		require.Equal(t, traceMain, spans[i].TraceID)
	}
	// Ordered by start time.
	for i := 1; i < len(spans); i++ {
		require.LessOrEqual(t, spans[i-1].StartUS, spans[i].StartUS)
	}
}

// TestByTraceTimeWindow checks the start-time window is respected.
func TestByTraceTimeWindow(t *testing.T) {
	f := traceFixture(t)
	rng, err := kernel.NewTimeRange(baseUS, baseUS+hourUS)
	require.NoError(t, err)
	spans, _, err := f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, spans, 3, "the 05:00 span is outside the window")
	for _, s := range spans {
		require.True(t, rng.Contains(s.StartUS))
	}
}

// TestByTracePruning proves segments without the trace are not opened for their
// blocks: the segment-level trace Bloom prunes them after the footer read.
func TestByTracePruning(t *testing.T) {
	without := []tracingdomain.Span{span(traceOther, 9, orderSvc, "other", baseUS+500)}
	f := newFixture(t, []spanSpec{
		{service: orderSvc, bucketUS: baseUS, spans: []tracingdomain.Span{
			span(traceMain, 1, orderSvc, "POST /orders", baseUS),
		}},
		{service: orderSvc, bucketUS: baseUS, spans: without},
	})
	ids := make([]string, 0, len(f.keys))
	for id := range f.keys {
		ids = append(ids, id)
	}
	require.Len(t, ids, 2)

	f.store.resetReads()
	rng, err := kernel.NewTimeRange(baseUS, baseUS+hourUS)
	require.NoError(t, err)
	spans, stats, err := f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, spans, 1)
	require.Equal(t, 1, stats.PrunedSegments)
	require.Equal(t, 1, stats.ScannedSegments)

	pruned, scanned := 0, 0
	for _, id := range ids {
		switch reads := f.store.readsOf(f.keys[id]); reads {
		case 1:
			pruned++
		case 0:
			t.Fatalf("segment %s was not opened at all", id)
		default:
			scanned++
		}
	}
	require.Equal(t, 1, pruned)
	require.Equal(t, 1, scanned)
}

// TestByTraceBudget covers the pre-read budget error shapes.
func TestByTraceBudget(t *testing.T) {
	f := traceFixture(t)
	rng, err := kernel.NewTimeRange(baseUS, baseUS+3*hourUS)
	require.NoError(t, err)

	_, _, err = f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{MaxBytes: 1})
	var budgetErr *kernel.BudgetExceededError
	require.ErrorAs(t, err, &budgetErr)
	require.Positive(t, budgetErr.EstimatedBytes)

	// Two candidates may read at most MaxSegments*4 = 4 footers; the explicit
	// Find limit is guard+1 = 5, so five rows prove the limit was exceeded and
	// the query is rejected before any read happens (HI-11).
	many := make([]spanSpec, 0, 6)
	for i := 0; i < 6; i++ {
		many = append(many, spanSpec{service: orderSvc, bucketUS: baseUS, spans: []tracingdomain.Span{
			span(traceMain, 100+i, orderSvc, "s", baseUS+int64(i)*secUS),
		}})
	}
	mf := newFixture(t, many)
	mf.store.resetReads()
	_, _, err = mf.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{MaxSegments: 1})
	require.ErrorAs(t, err, &budgetErr)
	require.Equal(t, 5, budgetErr.EstimatedSegments)
	require.Zero(t, mf.store.readsOf(mf.keys[mf.segIDs()[0]]), "no object may be read")
}

// TestByTraceMidScanTruncation stops the scan by the segment budget after the
// newest time group and returns the partial result with Truncated=true.
func TestByTraceMidScanTruncation(t *testing.T) {
	f := traceFixture(t)
	rng, err := kernel.NewTimeRange(baseUS, baseUS+3*hourUS)
	require.NoError(t, err)
	spans, stats, err := f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{MaxSegments: 1})
	require.NoError(t, err)
	require.True(t, stats.Truncated)
	require.NotEmpty(t, spans)
	for _, s := range spans {
		require.GreaterOrEqual(t, s.StartUS, baseUS+2*hourUS, "only the newest group is scanned")
	}
}

// TestByTraceCancellation checks a cancelled context returns the partial result
// and the context error.
func TestByTraceCancellation(t *testing.T) {
	f := traceFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var reads atomic.Int64
	f.store.hook = func(context.Context, string, int64, int64) error {
		if reads.Add(1) == 2 {
			cancel()
		}
		return nil
	}
	rng, err := kernel.NewTimeRange(baseUS, baseUS+3*hourUS)
	require.NoError(t, err)
	_, stats, err := f.reader.ByTrace(ctx, traceMain, rng, kernel.ScanBudget{})
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, stats.Truncated)
}

// TestByTraceInvalid covers argument validation.
func TestByTraceInvalid(t *testing.T) {
	f := traceFixture(t)
	rng, err := kernel.NewTimeRange(baseUS, baseUS+hourUS)
	require.NoError(t, err)

	_, _, err = f.reader.ByTrace(t.Context(), kernel.TraceID("nope"), rng, kernel.ScanBudget{})
	require.ErrorIs(t, err, tracingdomain.ErrInvalidQuery)

	_, _, err = f.reader.ByTrace(t.Context(), traceMain, kernel.TimeRange{}, kernel.ScanBudget{})
	require.ErrorIs(t, err, kernel.ErrTimeRangeRequired)

	spans, stats, err := f.reader.ByTrace(t.Context(), traceMain,
		mustRange(t, baseUS+10*hourUS, baseUS+11*hourUS), kernel.ScanBudget{})
	require.NoError(t, err)
	require.Empty(t, spans)
	require.NotNil(t, spans)
	require.Zero(t, stats.CandidateSegments)
}

// TestByTraceConcurrencyBound checks the bounded concurrency of a trace lookup.
func TestByTraceConcurrencyBound(t *testing.T) {
	const concurrency = 2
	f := traceFixture(t, func(c *Config) { c.Concurrency = concurrency })
	f.store.delay = time.Millisecond
	rng, err := kernel.NewTimeRange(baseUS, baseUS+3*hourUS)
	require.NoError(t, err)
	_, stats, err := f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Positive(t, stats.ScannedSegments)
	require.LessOrEqual(t, f.store.peakConcurrency(), concurrency)
}

// TestByTraceSharedFooterCache checks a cache shared with another reader is
// reused.
func TestByTraceSharedFooterCache(t *testing.T) {
	cache := segread.NewFooterCache(8)
	f := traceFixture(t, func(c *Config) { c.FooterCache = cache })
	rng, err := kernel.NewTimeRange(baseUS, baseUS+3*hourUS)
	require.NoError(t, err)
	_, _, err = f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Equal(t, 3, cache.Len())
	hits, misses := cache.Stats()
	require.Equal(t, int64(0), hits)
	require.Equal(t, int64(3), misses)
	_, _, err = f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	hits, _ = cache.Stats()
	require.Greater(t, hits, int64(0))
}

// TestByTraceNoGoroutineLeak checks a trace lookup leaves no goroutines behind,
// including when it is cancelled.
func TestByTraceNoGoroutineLeak(t *testing.T) {
	f := traceFixture(t)
	rng, err := kernel.NewTimeRange(baseUS, baseUS+3*hourUS)
	require.NoError(t, err)
	// Warm up (the zstd decoder pools allocate goroutines on first use).
	_, _, err = f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	before := runtime.NumGoroutine()
	for i := 0; i < 5; i++ {
		_, _, err = f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		f.store.hook = func(context.Context, string, int64, int64) error {
			cancel()
			return nil
		}
		_, _, err = f.reader.ByTrace(ctx, traceMain, rng, kernel.ScanBudget{})
		require.ErrorIs(t, err, context.Canceled)
		cancel()
	}
	f.store.hook = nil
	deadline := time.Now().Add(2 * time.Second)
	for {
		if runtime.NumGoroutine() <= before+1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak: %d -> %d", before, runtime.NumGoroutine())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// segIDs returns the segment ids of the fixture in deterministic order.
func (f *fixture) segIDs() []string {
	ids := make([]string, 0, len(f.keys))
	for id := range f.keys {
		ids = append(ids, id)
	}
	return ids
}

// mustRange builds a time range.
func mustRange(t *testing.T, fromUS, toUS int64) kernel.TimeRange {
	t.Helper()
	r, err := kernel.NewTimeRange(fromUS, toUS)
	require.NoError(t, err)
	return r
}

// recordingFindManifest records the manifest query and can force the returned
// candidate page (HI-11 regression: the Find limit must be explicit and an
// oversized page must be reported, never silently clipped).
type recordingFindManifest struct {
	*memory.Manifest
	mu     sync.Mutex
	last   logdomain.ManifestQuery
	forced []logdomain.ChunkManifest
}

func (m *recordingFindManifest) Find(ctx context.Context, q logdomain.ManifestQuery) ([]logdomain.ChunkManifest, error) {
	m.mu.Lock()
	m.last = q
	forced := m.forced
	m.mu.Unlock()
	if forced != nil {
		return append([]logdomain.ChunkManifest(nil), forced...), nil
	}
	return m.Manifest.Find(ctx, q)
}

func (m *recordingFindManifest) lastQuery() logdomain.ManifestQuery {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.last
}

func TestByTraceCandidateLimitIsExplicit(t *testing.T) {
	f := traceFixture(t)
	rec := &recordingFindManifest{Manifest: f.manifest}
	f.reader.cfg.Manifest = rec
	rng, err := kernel.NewTimeRange(baseUS, baseUS+3*hourUS)
	require.NoError(t, err)
	setForced := func(n int) {
		forced := make([]logdomain.ChunkManifest, n)
		for i := range forced {
			forced[i] = logdomain.ChunkManifest{SegmentID: fmt.Sprintf("f%05d", i), Kind: logdomain.SegmentSpan}
		}
		rec.mu.Lock()
		rec.forced = forced
		rec.mu.Unlock()
	}

	setForced(5)
	_, _, err = f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{MaxSegments: 1})
	var budgetErr *kernel.BudgetExceededError
	require.ErrorAs(t, err, &budgetErr)
	require.Equal(t, 5, rec.lastQuery().Limit, "Limit must be MaxSegments*4 + 1")
	require.Equal(t, 5, budgetErr.EstimatedSegments)

	setForced(logdomain.DefaultQueryLimit + 1)
	_, _, err = f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.ErrorAs(t, err, &budgetErr)
	require.Equal(t, logdomain.DefaultQueryLimit+1, budgetErr.EstimatedSegments)
	require.Equal(t, logdomain.DefaultQueryLimit+1, rec.lastQuery().Limit)
}
