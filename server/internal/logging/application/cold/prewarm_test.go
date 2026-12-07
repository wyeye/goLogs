package cold

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// prewarmManifest wraps the in-memory manifest with the optional "published
// since" listing of the production repository, and fails on demand.
type prewarmManifest struct {
	*memory.Manifest
	findErr  error
	sinceErr error
	mu       sync.Mutex
	finds    int
	since    int
}

func (m *prewarmManifest) Find(ctx context.Context, q logdomain.ManifestQuery) ([]logdomain.ChunkManifest, error) {
	m.mu.Lock()
	m.finds++
	err := m.findErr
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return m.Manifest.Find(ctx, q)
}

func (m *prewarmManifest) ListCommittedSince(ctx context.Context, kind logdomain.SegmentKind, afterUS int64, limit int) ([]logdomain.ChunkManifest, error) {
	m.mu.Lock()
	m.since++
	err := m.sinceErr
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return m.Manifest.ListCommittedSince(ctx, kind, afterUS, limit)
}

func (m *prewarmManifest) counts() (finds, since int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.finds, m.since
}

// prewarmStore is a small in-memory store that bounds the observable concurrency.
type prewarmStore struct {
	inner *objstore.Memory

	mu          sync.Mutex
	reads       int
	inflight    int
	maxInflight int
	delay       time.Duration
	hook        func(key string, off, length int64) error
}

func newPrewarmStore() *prewarmStore {
	return &prewarmStore{inner: objstore.NewMemory()}
}

var _ objstore.Store = (*prewarmStore)(nil)

func (s *prewarmStore) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	return s.inner.Put(ctx, key, body, size, meta)
}

func (s *prewarmStore) Head(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	return s.inner.Head(ctx, key)
}

func (s *prewarmStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	s.mu.Lock()
	s.reads++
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
		if err := hook(key, off, length); err != nil {
			return nil, err
		}
	}
	return s.inner.GetRange(ctx, key, off, length)
}

func (s *prewarmStore) Delete(ctx context.Context, key string) error { return s.inner.Delete(ctx, key) }

func (s *prewarmStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectInfo) error) error {
	return s.inner.List(ctx, prefix, fn)
}

func (s *prewarmStore) stats() (reads, maxInflight int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads, s.maxInflight
}

// prewarmFixture is a set of committed log segments plus the manifest rows.
type prewarmFixture struct {
	t        *testing.T
	store    *prewarmStore
	manifest *prewarmManifest
	clock    *kernel.FakeClock
	ids      []string
	rows     []logdomain.ChunkManifest
}

func newPrewarmFixture(t *testing.T, segments int) *prewarmFixture {
	t.Helper()
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC))
	mem := memory.NewManifest(func() int64 { return clock.Now().UnixMicro() })
	f := &prewarmFixture{
		t:        t,
		store:    newPrewarmStore(),
		manifest: &prewarmManifest{Manifest: mem},
		clock:    clock,
	}
	for i := 0; i < segments; i++ {
		f.addSegment(int64(i))
	}
	return f
}

// addSegment encodes, uploads and registers one segment for the record index i.
func (f *prewarmFixture) addSegment(i int64) string {
	f.t.Helper()
	bucketUS := f.clock.Now().Truncate(time.Hour).UnixMicro() - hourUS
	opts := glseg.Options{
		Service:       "svc-warm",
		BucketStartUS: bucketUS,
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: smallBlockBytes,
		CreatedUS:     f.clock.Now().UnixMicro(),
	}
	b := glseg.NewLogBuilder(opts)
	for r := 0; r < 20; r++ {
		ts := bucketUS + i*1_000_000 + int64(r)*1000
		b.Add(logRec(int64(900_000)+i*100+int64(r), ts, kernel.LevelInfo, opts.Service, "pod-1", "warm row"))
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(f.t, err)
	key := glseg.ObjectKey(glseg.KindLog, opts.Service, kernel.TimeFromMicro(bucketUS), time.UTC, meta.SegmentID)
	require.NoError(f.t, f.store.Put(context.Background(), key, bytes.NewReader(buf.Bytes()), size, nil))
	row := logdomain.ChunkManifest{
		SegmentID:     meta.SegmentID,
		Kind:          logdomain.SegmentLog,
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
		CreatedUS:     opts.CreatedUS,
	}
	require.NoError(f.t, f.manifest.Insert(context.Background(), row))
	f.ids = append(f.ids, meta.SegmentID)
	f.rows = append(f.rows, row)
	return meta.SegmentID
}

// newPrewarmer builds a prewarmer over the fixture.
func (f *prewarmFixture) newPrewarmer(t *testing.T, cache *segread.FooterCache, mutate ...func(*PrewarmConfig)) *Prewarmer {
	t.Helper()
	cfg := PrewarmConfig{
		Manifest:    f.manifest,
		Since:       f.manifest,
		Store:       f.store,
		Cache:       cache,
		Window:      time.Hour,
		Interval:    10 * time.Millisecond,
		Concurrency: 2,
		Clock:       f.clock,
		Logger:      testLogger(t),
	}
	for _, m := range mutate {
		if m != nil {
			m(&cfg)
		}
	}
	p, err := NewPrewarmer(cfg)
	require.NoError(t, err)
	return p
}

// TestPrewarmLoadsWindowRows: the startup pass loads the summary tier of every
// committed segment of the window through the shared footer cache.
func TestPrewarmLoadsWindowRows(t *testing.T) {
	f := newPrewarmFixture(t, 4)
	cache := segread.NewFooterCacheConfig(segread.FooterCacheConfig{Capacity: 16})
	p := f.newPrewarmer(t, cache)

	require.NoError(t, p.RunOnce(t.Context()))
	require.Equal(t, len(f.ids), cache.Len(), "every window segment is cached")
	for _, id := range f.ids {
		footer, ok := cache.Get(id)
		require.True(t, ok)
		require.False(t, footer.IndexResident(), "the prewarmer loads the summary tier only")
		require.Zero(t, cache.IndexLen(), "no index-tier bytes are loaded")
	}
	loaded, failures, lag := p.Stats()
	require.Equal(t, int64(len(f.ids)), loaded)
	require.Zero(t, failures)
	require.GreaterOrEqual(t, lag, time.Duration(0))

	// A second pass re-lists the same rows and turns them into cache hits: no new
	// object read.
	reads, _ := f.store.stats()
	require.NoError(t, p.RunOnce(t.Context()))
	reads2, _ := f.store.stats()
	require.Equal(t, reads, reads2, "a warm cache costs no object read")
}

// TestPrewarmIncrementalPicksUpNewSegments: the incremental pass finds the
// segments published after the watermark (including a compactor-like late row).
func TestPrewarmIncrementalPicksUpNewSegments(t *testing.T) {
	f := newPrewarmFixture(t, 2)
	cache := segread.NewFooterCacheConfig(segread.FooterCacheConfig{Capacity: 16})
	obs := &recordingPrewarmObserver{}
	p := f.newPrewarmer(t, cache, func(c *PrewarmConfig) { c.Observer = obs })

	require.NoError(t, p.RunOnce(t.Context()))
	f.clock.Advance(time.Minute)
	newID := f.addSegment(7)
	reads, _ := f.store.stats()

	require.NoError(t, p.RunOnce(t.Context()))
	reads2, _ := f.store.stats()
	require.Greater(t, reads2, reads, "the new segment is read")
	_, ok := cache.Get(newID)
	require.True(t, ok, "the new segment is prewarmed")
	_, since := f.manifest.counts()
	require.Positive(t, since, "the incremental pass uses the created-since listing")
	total, failures, _ := obs.snapshot()
	require.Equal(t, int64(3), total, "3 distinct segment loads")
	require.Zero(t, failures)
}

// TestPrewarmHonoursConcurrency: the prewarm loads are bounded by
// footer_warm_concurrency.
func TestPrewarmHonoursConcurrency(t *testing.T) {
	f := newPrewarmFixture(t, 8)
	f.store.delay = 2 * time.Millisecond
	cache := segread.NewFooterCacheConfig(segread.FooterCacheConfig{Capacity: 16})
	p := f.newPrewarmer(t, cache, func(c *PrewarmConfig) { c.Concurrency = 2 })
	require.NoError(t, p.RunOnce(t.Context()))
	_, peak := f.store.stats()
	require.LessOrEqual(t, peak, 2, "at most footer_warm_concurrency in-flight footer loads")
	require.Greater(t, peak, 1, "the prewarm actually runs concurrently")
	require.Equal(t, 8, cache.Len())
}

// TestPrewarmBacksOffOnBusyGate: a saturated read gate never fails startup and the
// prewarmer backs off instead of hammering the gate.
func TestPrewarmBacksOffOnBusyGate(t *testing.T) {
	f := newPrewarmFixture(t, 3)
	gate := segread.NewGate(segread.GateConfig{Capacity: 1, QueueTimeout: 5 * time.Millisecond})
	hold, err := gate.Acquire(t.Context(), segread.NewOwner(), segread.PriorityHigh)
	require.NoError(t, err)

	cache := segread.NewFooterCacheConfig(segread.FooterCacheConfig{Capacity: 16})
	obs := &recordingPrewarmObserver{}
	p := f.newPrewarmer(t, cache, func(c *PrewarmConfig) {
		c.Gate = gate
		c.Concurrency = 1
		c.Observer = obs
	})
	// The startup pass fails with ErrGateBusy but never returns an error.
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	require.Eventually(t, func() bool {
		_, failures, _ := obs.snapshot()
		return failures > 0
	}, 2*time.Second, 5*time.Millisecond)
	require.Zero(t, cache.Len(), "nothing could be loaded while the gate is busy")
	hold()

	// Once the gate is free the incremental pass catches up.
	require.Eventually(t, func() bool { return cache.Len() == len(f.ids) }, 2*time.Second, 10*time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err, "cancellation is a clean stop")
	case <-time.After(2 * time.Second):
		t.Fatal("the prewarmer did not stop on cancellation")
	}
}

// TestPrewarmStopsOnCancel: Run returns as soon as the context is cancelled and
// leaves no goroutine behind.
func TestPrewarmStopsOnCancel(t *testing.T) {
	f := newPrewarmFixture(t, 2)
	cache := segread.NewFooterCacheConfig(segread.FooterCacheConfig{Capacity: 8})
	p := f.newPrewarmer(t, cache)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("the prewarmer did not stop on cancellation")
	}
}

// TestPrewarmDisabled: a zero window is rejected (the composition root then never
// starts the prewarmer, so it has zero effect).
func TestPrewarmDisabled(t *testing.T) {
	_, err := NewPrewarmer(PrewarmConfig{Cache: segread.NewFooterCache(4)})
	require.Error(t, err)
	f := newPrewarmFixture(t, 1)
	cache := segread.NewFooterCacheConfig(segread.FooterCacheConfig{Capacity: 4})
	_, err = NewPrewarmer(PrewarmConfig{
		Manifest: f.manifest, Store: f.store, Cache: cache, Window: 0, Clock: f.clock,
	})
	require.Error(t, err)
	require.Zero(t, cache.Len())
}

// TestPrewarmManifestErrorsAreNotFatal: a failing listing only costs a warning.
func TestPrewarmManifestErrorsAreNotFatal(t *testing.T) {
	f := newPrewarmFixture(t, 2)
	cache := segread.NewFooterCacheConfig(segread.FooterCacheConfig{Capacity: 8})
	obs := &recordingPrewarmObserver{}
	p := f.newPrewarmer(t, cache, func(c *PrewarmConfig) { c.Observer = obs })
	f.manifest.findErr = errors.New("mysql: connection refused")
	f.manifest.sinceErr = errors.New("mysql: connection refused")
	require.Error(t, p.runWindow(t.Context()))
	require.Error(t, p.runIncremental(t.Context()))
	// Run() logs and counts the failure and keeps going: prewarming never fails.
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	require.Eventually(t, func() bool {
		_, failures, _ := obs.snapshot()
		return failures > 0
	}, 2*time.Second, 5*time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	require.Zero(t, cache.Len())
}

// TestPrewarmUnreadableSegmentDoesNotStopThePass: one missing object only costs a
// warning (the rest of the window is warmed).
func TestPrewarmUnreadableSegmentDoesNotStopThePass(t *testing.T) {
	f := newPrewarmFixture(t, 3)
	cache := segread.NewFooterCacheConfig(segread.FooterCacheConfig{Capacity: 8})
	obs := &recordingPrewarmObserver{}
	p := f.newPrewarmer(t, cache, func(c *PrewarmConfig) { c.Observer = obs })
	f.store.hook = func(key string, off, length int64) error {
		if key == f.rows[1].S3Key {
			return fmt.Errorf("s3: %w", objstore.ErrNotFound)
		}
		return nil
	}
	require.NoError(t, p.RunOnce(t.Context()))
	require.Equal(t, len(f.ids)-1, cache.Len(), "the other segments are warmed")
	_, failures, _ := obs.snapshot()
	require.Positive(t, failures)
}

// recordingPrewarmObserver records the prewarmer's counters.
type recordingPrewarmObserver struct {
	mu       sync.Mutex
	loaded   int64
	failures int64
	lags     []time.Duration
}

func (o *recordingPrewarmObserver) OnPrewarmLoaded(n int) {
	o.mu.Lock()
	o.loaded += int64(n)
	o.mu.Unlock()
}
func (o *recordingPrewarmObserver) OnPrewarmError() { o.mu.Lock(); o.failures++; o.mu.Unlock() }
func (o *recordingPrewarmObserver) OnPrewarmLag(d time.Duration) {
	o.mu.Lock()
	o.lags = append(o.lags, d)
	o.mu.Unlock()
}

func (o *recordingPrewarmObserver) snapshot() (loaded, failures int64, lags int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.loaded, o.failures, len(o.lags)
}

// TestSearchTieredFootersEqualResident is the tier-equivalence property test: the
// same fixture answers identically whether its footers are fully resident or
// cached summary-only (the state the prewarmer leaves them in), for randomised
// queries with keywords, trace ids, time ranges and both orders.
func TestSearchTieredFootersEqualResident(t *testing.T) {
	specs := twoHourSpecs()
	f := newFixture(t, specs)
	queries := randomizedQueries(t, f.all, 24)
	budget := kernel.ScanBudget{MaxBytes: 64 << 20, MaxSegments: 5000}

	run := func(prewarmOnly bool, q logdomain.LogQuery) (logdomain.LogPage, kernel.ScanStats, error) {
		f.reader.Cache().Reset()
		// Load every footer the way the tier under test would see it: the prewarmer
		// loads the summary tier, a cold keyword/trace query asks for the index tier.
		rows, err := f.manifest.Find(t.Context(), logdomain.ManifestQuery{
			Kind: logdomain.SegmentLog, Range: mustRange(t, baseUS, baseUS+24*hourUS),
		})
		require.NoError(t, err)
		for _, m := range rows {
			_, _, lerr := f.reader.Cache().Load(t.Context(), f.store, m.S3Key, m.SegmentID, m.StoredBytes, m.FooterLen,
				segread.LoadOpts{NeedIndex: !prewarmOnly})
			require.NoError(t, lerr)
		}
		return f.reader.Search(t.Context(), q, budget)
	}

	for i, q := range queries {
		warmPage, warmStats, warmErr := run(true, q)
		coldPage, coldStats, coldErr := run(false, q)
		require.Equalf(t, warmErr, coldErr, "query %d", i)
		require.Equalf(t, len(warmPage.Items), len(coldPage.Items), "query %d", i)
		require.Equalf(t, warmPage.HasMore, coldPage.HasMore, "query %d", i)
		for j := range warmPage.Items {
			require.Equalf(t, warmPage.Items[j].ID, coldPage.Items[j].ID, "query %d row %d", i, j)
		}
		require.Equal(t, warmStats.CandidateSegments, coldStats.CandidateSegments, "query %d", i)
		require.Equal(t, warmStats.PrunedSegments, coldStats.PrunedSegments, "query %d", i)
		require.Equal(t, warmStats.ScannedSegments, coldStats.ScannedSegments, "query %d", i)
		require.Equal(t, warmStats.ScannedBytes, coldStats.ScannedBytes, "query %d", i)
		require.Equal(t, warmStats.SkippedSegments, coldStats.SkippedSegments, "query %d", i)
		require.Equal(t, warmStats.Truncated, coldStats.Truncated, "query %d", i)
	}
}

// randomizedQueries builds deterministic pseudo-random queries over the fixture.
func randomizedQueries(t *testing.T, recs []logdomain.LogRecord, n int) []logdomain.LogQuery {
	t.Helper()
	rnd := rand.New(rand.NewSource(11))
	traces := make([]kernel.TraceID, 0, 4)
	for _, rec := range recs {
		if rec.TraceID != "" && len(traces) < 4 {
			traces = append(traces, rec.TraceID)
		}
	}
	keywords := []string{"", "payment", "zzzznotpresenttoken", "captured"}
	services := [][]string{nil, {"svc-a"}, {"svc-b"}}
	out := make([]logdomain.LogQuery, 0, n)
	for i := 0; i < n; i++ {
		from := baseUS + int64(rnd.Intn(2))*hourUS
		to := from + int64(rnd.Intn(3)+1)*hourUS/2
		q := logdomain.LogQuery{
			Range:    mustRange(t, from, to),
			Order:    logdomain.OrderAsc,
			Limit:    10 + rnd.Intn(40),
			Services: services[rnd.Intn(len(services))],
		}
		if rnd.Intn(2) == 0 {
			q.Order = logdomain.OrderDesc
		}
		if kw := keywords[rnd.Intn(len(keywords))]; kw != "" {
			q.Keywords = mustKeywords(t, kw)
		}
		if len(traces) > 0 && rnd.Intn(3) == 0 {
			q.TraceID = traces[rnd.Intn(len(traces))]
		}
		out = append(out, q)
	}
	return out
}

// TestSearchLazyBloomFailureSkipsSegment: a segment whose index tier cannot be read
// is skipped (R1-009), never pruned as "no match".
func TestSearchLazyBloomFailureSkipsSegment(t *testing.T) {
	specs := []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(810000, baseUS+secUS, kernel.LevelInfo, orderSvc, "pod-1", "payment captured"),
			logRec(810001, baseUS+2*secUS, kernel.LevelInfo, orderSvc, "pod-2", "payment failed"),
		}},
		{service: orderSvc, bucketUS: baseUS + hourUS, records: []logdomain.LogRecord{
			logRec(810002, baseUS+hourUS+secUS, kernel.LevelInfo, orderSvc, "pod-1", "payment captured"),
			logRec(810003, baseUS+hourUS+2*secUS, kernel.LevelInfo, orderSvc, "pod-2", "payment failed"),
		}},
		{service: orderSvc, bucketUS: baseUS + 2*hourUS, records: []logdomain.LogRecord{
			logRec(810004, baseUS+2*hourUS+secUS, kernel.LevelInfo, orderSvc, "pod-1", "payment captured"),
		}},
	}
	f := newFixture(t, specs)
	rng := mustRange(t, baseUS, baseUS+3*hourUS)
	rows, err := f.manifest.Find(t.Context(), logdomain.ManifestQuery{Kind: logdomain.SegmentLog, Range: rng, Limit: 100})
	require.NoError(t, err)
	require.Len(t, rows, 3)

	// Warm the summary tier only, then fail exactly the token Bloom read of one
	// segment.
	for _, m := range rows {
		_, _, lerr := f.reader.Cache().Load(t.Context(), f.store, m.S3Key, m.SegmentID, m.StoredBytes, m.FooterLen)
		require.NoError(t, lerr)
	}
	victim := rows[0]
	footer, ok := f.reader.Cache().Get(victim.SegmentID)
	require.True(t, ok)
	ref := footer.TokenBloomRef()
	require.NotNil(t, ref, "the fixture segment has a token Bloom")
	areaOff, _ := footer.BloomArea()
	bloomOff, bloomLen := areaOff+ref.Off, ref.Len
	f.store.hook = func(_ context.Context, key string, off, length int64) error {
		if key == victim.S3Key && off == bloomOff && length == bloomLen {
			return fmt.Errorf("s3: 500 internal error")
		}
		return nil
	}

	q := logdomain.LogQuery{Range: rng, Order: logdomain.OrderDesc, Limit: 50, Keywords: mustKeywords(t, "payment")}
	page, stats, err := f.reader.Search(t.Context(), q, kernel.ScanBudget{})
	require.NoError(t, err, "one unreadable segment must not fail the query")
	require.Equal(t, 1, stats.SkippedSegments)
	require.NotEmpty(t, page.Items, "the other segments still answer")
}

// TestLookupTieredFootersEqualResident: a point lookup answers identically whether
// the footers are fully resident or cached summary-only (F2). A lookup passes no
// trace id, so it must never touch the index tier at all.
func TestLookupTieredFootersEqualResident(t *testing.T) {
	f := lookupFixture(t)
	cases := []struct {
		id   kernel.RecordID
		tsUS int64
	}{
		{700000, baseUS},
		{700020, baseUS + 20*30*secUS},
		{810002, baseUS + hourUS + 1*secUS},
		{820001, baseUS},
		{999999, baseUS}, // absent
	}
	run := func(summaryOnly bool, id kernel.RecordID, tsUS int64) (*logdomain.LogRecord, kernel.ScanStats, error) {
		f.reader.Cache().Reset()
		rows, err := f.manifest.Find(t.Context(), logdomain.ManifestQuery{
			Kind: logdomain.SegmentLog, Range: mustRange(t, baseUS, baseUS+25*hourUS), Limit: 100,
		})
		require.NoError(t, err)
		for _, m := range rows {
			_, _, lerr := f.reader.Cache().Load(t.Context(), f.store, m.S3Key, m.SegmentID, m.StoredBytes, m.FooterLen,
				segread.LoadOpts{NeedIndex: !summaryOnly})
			require.NoError(t, lerr)
		}
		return f.reader.lookup(t.Context(), id, orderSvc, tsUS)
	}
	for _, tc := range cases {
		warmRec, warmStats, warmErr := run(true, tc.id, tc.tsUS)
		fullRec, fullStats, fullErr := run(false, tc.id, tc.tsUS)
		if warmRec == nil {
			require.Nil(t, fullRec, "id %d", tc.id)
		} else {
			require.NotNil(t, fullRec, "id %d", tc.id)
			require.Equal(t, fullRec.ID, warmRec.ID)
			require.Equal(t, fullRec.TsUS, warmRec.TsUS)
		}
		require.Equal(t, fullErr, warmErr, "id %d", tc.id)
		require.Equal(t, fullStats.CandidateSegments, warmStats.CandidateSegments, "id %d", tc.id)
		require.Equal(t, fullStats.PrunedSegments, warmStats.PrunedSegments, "id %d", tc.id)
		require.Equal(t, fullStats.ScannedSegments, warmStats.ScannedSegments, "id %d", tc.id)
		require.Equal(t, fullStats.ScannedBytes, warmStats.ScannedBytes, "id %d", tc.id)
	}
	// A point lookup never loads the index tier: with the summary-only footers in the
	// cache, a lookup must not deposit a single Bloom.
	f.reader.Cache().Reset()
	rows, err := f.manifest.Find(t.Context(), logdomain.ManifestQuery{
		Kind: logdomain.SegmentLog, Range: mustRange(t, baseUS, baseUS+25*hourUS), Limit: 100,
	})
	require.NoError(t, err)
	for _, m := range rows {
		_, _, lerr := f.reader.Cache().Load(t.Context(), f.store, m.S3Key, m.SegmentID, m.StoredBytes, m.FooterLen)
		require.NoError(t, lerr)
	}
	_, _, lerr := f.reader.lookup(t.Context(), 700000, orderSvc, baseUS)
	require.NoError(t, lerr)
	require.Zero(t, f.reader.Cache().IndexLen(),
		"a point lookup must not fetch token or block blooms")
}
