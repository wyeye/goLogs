package cold

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// gatedSpecs builds ten hour segments with ten records each: enough segments for
// the process-wide gate to be visibly narrower than the per-query share.
func gatedSpecs() []segSpec {
	specs := make([]segSpec, 0, 10)
	for h := int64(0); h < 10; h++ {
		recs := make([]logdomain.LogRecord, 0, 10)
		for i := int64(0); i < 10; i++ {
			recs = append(recs, logRec(600000+h*100+i, baseUS+h*hourUS+i*secUS,
				variousLevels[int(i)%len(variousLevels)], orderSvc, "pod-1",
				msgsOrder[int(i)%len(msgsOrder)]))
		}
		specs = append(specs, segSpec{
			service: orderSvc, bucketUS: baseUS + h*hourUS,
			records: recs, blockRawBytes: 2 << 10,
		})
	}
	return specs
}

// TestSearchThroughGateMatchesUngated is the Q2 equivalence test: a search over
// ten segments behind a gate of capacity 2 returns exactly the same pages as the
// ungated reader, and the gate (not the wider per-query share) bounds the reads.
func TestSearchThroughGateMatchesUngated(t *testing.T) {
	specs := gatedSpecs()
	rng := mustRange(t, baseUS, baseUS+10*hourUS)

	ungated := newFixture(t, specs)
	gate := segread.NewGate(segread.GateConfig{Capacity: 2})
	require.NotNil(t, gate)
	gated := newFixture(t, specs, func(c *Config) {
		c.Concurrency = 8 // wider than the gate: the gate must be the real bound
		c.Gate = gate
	})
	gated.store.delay = time.Millisecond
	defer func() { gated.store.delay = 0 }()

	queries := []struct {
		name string
		q    logdomain.LogQuery
	}{
		{"all", logdomain.LogQuery{Range: rng}},
		{"asc", logdomain.LogQuery{Range: rng, Order: logdomain.OrderAsc}},
		{"keyword", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "payment")}},
	}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			want := searchAll(t, ungated.reader, tc.q, 7, kernel.ScanBudget{})
			got := searchAll(t, gated.reader, tc.q, 7, kernel.ScanBudget{})
			require.Equal(t, len(want), len(got), "want:\n%s\ngot:\n%s", describeAll(want), describeAll(got))
			for i := range want {
				require.Equal(t, want[i].ID, got[i].ID, "page item %d", i)
				require.Equal(t, want[i].TsUS, got[i].TsUS)
				require.Equal(t, want[i].Msg, got[i].Msg)
			}
			require.LessOrEqual(t, gated.store.peakConcurrency(), 2, "the gate must bound the whole query")
			require.Zero(t, gate.InFlight())
			require.Zero(t, gate.Waiting())
		})
	}
}

// TestLookupNotBlockedBySaturatedNormalGate proves the reserved share: with one
// normal slot held (capacity 2, reserved 1) a broad search would be unable to
// read, but the PriorityHigh point lookup still uses the reserved slot and
// succeeds.
func TestLookupNotBlockedBySaturatedNormalGate(t *testing.T) {
	gate := segread.NewGate(segread.GateConfig{Capacity: 2, Reserved: 1, QueueTimeout: 50 * time.Millisecond})
	f, _ := standardFixture(t, func(c *Config) { c.Gate = gate })

	normal, err := gate.Acquire(t.Context(), segread.NewOwner(), segread.PriorityNormal)
	require.NoError(t, err)
	require.Equal(t, 1, gate.InFlight())

	// The normal share (capacity - reserved = 1) is exhausted.
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	_, err = gate.Acquire(ctx, segread.NewOwner(), segread.PriorityNormal)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)

	rec, err := f.reader.Lookup(t.Context(), 700000, orderSvc, baseUS)
	require.NoError(t, err, "a point lookup must use the reserved slots")
	require.NotNil(t, rec)
	require.Equal(t, kernel.RecordID(700000), rec.ID)

	normal()
	require.Zero(t, gate.InFlight())
	require.Zero(t, gate.Waiting())
}

// TestSearchBusyGateIsFatalNotSkipped pins requirement 4: a busy gate aborts the
// query with ErrGateBusy instead of turning the unread segments into skipped
// ones (they must not count in golog_cold_segment_error_total).
func TestSearchBusyGateIsFatalNotSkipped(t *testing.T) {
	var segmentErrors atomic.Int64
	gate := segread.NewGate(segread.GateConfig{Capacity: 1, QueueTimeout: 20 * time.Millisecond})
	f := newFixture(t, standardSpecs(), func(c *Config) {
		c.Gate = gate
		c.OnSegmentError = func(string) { segmentErrors.Add(1) }
	})
	rng := mustRange(t, baseUS, baseUS+5*hourUS)

	holder, err := gate.Acquire(t.Context(), segread.NewOwner(), segread.PriorityNormal)
	require.NoError(t, err)

	page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng}, kernel.ScanBudget{})
	require.ErrorIs(t, err, segread.ErrGateBusy)
	require.Zero(t, stats.SkippedSegments, "a busy gate is not a skipped segment")
	require.Zero(t, segmentErrors.Load(), "a busy gate must not count a segment error")
	require.Empty(t, page.Items)

	holder()
	require.Zero(t, gate.InFlight())
	require.Zero(t, gate.Waiting())

	// Once the gate is free the same reader answers normally.
	res, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.NotEmpty(t, res.Items)
	require.Positive(t, stats.ScannedSegments)
}

// TestLookupBusyGateAborts covers the lookup failure path: with the only gate
// slot held the lookup fails with ErrGateBusy (never a skipped segment and never
// a not-found) and works again after the slot is released.
func TestLookupBusyGateAborts(t *testing.T) {
	var segmentErrors atomic.Int64
	gate := segread.NewGate(segread.GateConfig{Capacity: 1, QueueTimeout: 20 * time.Millisecond})
	f, _ := standardFixture(t, func(c *Config) {
		c.Gate = gate
		c.OnSegmentError = func(string) { segmentErrors.Add(1) }
	})

	holder, err := gate.Acquire(t.Context(), segread.NewOwner(), segread.PriorityNormal)
	require.NoError(t, err)

	rec, err := f.reader.Lookup(t.Context(), 700000, orderSvc, baseUS)
	require.ErrorIs(t, err, segread.ErrGateBusy)
	require.Nil(t, rec)
	require.Zero(t, segmentErrors.Load())
	require.Zero(t, gate.Waiting())

	holder()
	found, err := f.reader.Lookup(t.Context(), 700000, orderSvc, baseUS)
	require.NoError(t, err)
	require.NotNil(t, found)
	require.Zero(t, gate.InFlight())
}

// TestReaderWithoutGateKeepsBehaviour: a nil gate (query.global_concurrency=0)
// leaves the per-query bound in charge, exactly as before Q2.
func TestReaderWithoutGateKeepsBehaviour(t *testing.T) {
	f, rng := standardFixture(t, func(c *Config) {
		c.Gate = nil
		c.Concurrency = 2
	})
	f.store.delay = 200 * time.Microsecond
	_, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Positive(t, stats.ScannedSegments)
	require.LessOrEqual(t, f.store.peakConcurrency(), 2)
}

// segAt returns the manifest row of the fixture segment bucketed at bucketUS.
func segAt(t *testing.T, f *fixture, bucketUS int64) logdomain.ChunkManifest {
	t.Helper()
	for id := range f.keys {
		m, err := f.manifest.Get(t.Context(), id)
		require.NoError(t, err)
		if m.BucketStartUS == bucketUS {
			return *m
		}
	}
	t.Fatalf("no fixture segment bucketed at %d", bucketUS)
	return logdomain.ChunkManifest{}
}

// primeFooter loads the footer of row through the shared cache without any gate
// admission, so a later query finds it cached.
func primeFooter(t *testing.T, f *fixture, row logdomain.ChunkManifest) {
	t.Helper()
	_, cached, err := f.reader.Cache().Load(t.Context(), f.store, row.S3Key, row.SegmentID, row.StoredBytes, row.FooterLen)
	require.NoError(t, err)
	require.False(t, cached)
}

// twoHourSpecs builds two one-record hour segments.
func twoHourSpecs() []segSpec {
	return []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(800000, baseUS+secUS, kernel.LevelInfo, orderSvc, "pod-1", "payment captured"),
		}},
		{service: orderSvc, bucketUS: baseUS + hourUS, records: []logdomain.LogRecord{
			logRec(800001, baseUS+hourUS+secUS, kernel.LevelInfo, orderSvc, "pod-1", "payment captured"),
		}},
	}
}

// TestSearchGateHeldOnlyByFooterFlightLeader is the D4 regression test: a stalled
// footer GET holds ONE gate slot, the followers of the same segment hold none, and
// an unrelated query still gets a slot instead of being rejected as busy. Before
// D4 every caller (and every singleflight follower) took a slot before
// FooterCache.Load, so N waiters of one stalled segment filled the gate.
func TestSearchGateHeldOnlyByFooterFlightLeader(t *testing.T) {
	gate := segread.NewGate(segread.GateConfig{Capacity: 2, QueueTimeout: 50 * time.Millisecond})
	require.NotNil(t, gate)
	f := newFixture(t, twoHourSpecs(), func(c *Config) {
		c.Gate = gate
		c.Concurrency = 2
	})
	rng := mustRange(t, baseUS, baseUS+2*hourUS)
	rowA := segAt(t, f, baseUS)
	rowB := segAt(t, f, baseUS+hourUS)
	// Prime the first segment so only ONE real footer GET is in flight: with a
	// single stalled load the leader/follower roles are deterministic.
	primeFooter(t, f, rowA)

	stalled := make(chan struct{})
	releaseRead := make(chan struct{})
	var once sync.Once
	f.store.mu.Lock()
	f.store.hook = func(ctx context.Context, key string, _ int64, _ int64) error {
		if key != rowB.S3Key {
			return nil
		}
		once.Do(func() { close(stalled) })
		select {
		case <-releaseRead:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.store.mu.Unlock()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseRead) }) }
	defer release() // the test body releases earlier; this keeps early failures from leaking

	type result struct {
		page  logdomain.LogPage
		stats kernel.ScanStats
		err   error
	}
	q := logdomain.LogQuery{Range: rng}
	var wg sync.WaitGroup
	search := func() <-chan result {
		ch := make(chan result, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, s, err := f.reader.Search(t.Context(), q, kernel.ScanBudget{})
			ch <- result{p, s, err}
		}()
		return ch
	}

	first := search()
	<-stalled
	require.Equal(t, 1, gate.InFlight(), "the stalled footer leader holds exactly one slot")

	second := search()
	// The second query joins the same in-flight load: it takes no second slot and
	// issues no second footer GET.
	require.Eventually(t, func() bool {
		return gate.InFlight() == 1 && f.store.readsOf(rowB.S3Key) == 1
	}, time.Second, time.Millisecond)
	require.Never(t, func() bool { return gate.InFlight() > 1 }, 60*time.Millisecond, 5*time.Millisecond,
		"followers must not hold gate slots")

	// An unrelated query can use the one free slot while the flight is stalled: it
	// must not be rejected with ErrGateBusy.
	other := newFixture(t, twoHourSpecs(), func(c *Config) { c.Gate = gate })
	require.Equal(t, 1, gate.InFlight())
	opage, ostats, oerr := other.reader.Search(t.Context(), q, kernel.ScanBudget{})
	require.NoError(t, oerr, "a stalled footer flight must not exhaust the gate")
	require.NotEmpty(t, opage.Items)
	require.Positive(t, ostats.ScannedSegments)

	release()
	wg.Wait()
	firstRes, secondRes := <-first, <-second
	require.NoError(t, firstRes.err)
	require.NoError(t, secondRes.err)
	require.Equal(t, len(firstRes.page.Items), len(secondRes.page.Items))
	for i := range firstRes.page.Items {
		require.Equal(t, firstRes.page.Items[i].ID, secondRes.page.Items[i].ID)
	}
	require.False(t, firstRes.stats.Truncated)
	require.Zero(t, gate.InFlight())
	require.Zero(t, gate.Waiting())
}

// TestSearchCachedFootersTakeNoGateSlot pins the other half of D4: a footer served
// from the cache needs no admission at all, so a query whose footers are all
// cached completes while the only gate slot is held by somebody else.
func TestSearchCachedFootersTakeNoGateSlot(t *testing.T) {
	gate := segread.NewGate(segread.GateConfig{Capacity: 1, QueueTimeout: 20 * time.Millisecond})
	f, rng := standardFixture(t, func(c *Config) {
		c.Gate = gate
		c.Concurrency = 4
	})
	// A token that no fixture record contains: every candidate is pruned at footer
	// level, so no block GET (which still needs a gate slot) happens.
	q := logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "qqzzxx")}

	page, stats, err := f.reader.Search(t.Context(), q, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Empty(t, page.Items)
	require.Equal(t, stats.CandidateSegments, stats.PrunedSegments,
		"this test needs a query that prunes every candidate at footer level")
	require.Zero(t, gate.InFlight())
	reads := f.store.totalReads()

	holder, err := gate.Acquire(t.Context(), segread.NewOwner(), segread.PriorityHigh)
	require.NoError(t, err)
	require.Equal(t, 1, gate.InFlight())

	page, stats, err = f.reader.Search(t.Context(), q, kernel.ScanBudget{})
	require.NoError(t, err, "cache hits must not need a gate slot")
	require.Empty(t, page.Items)
	require.Equal(t, stats.CandidateSegments, stats.PrunedSegments)
	require.Equal(t, reads, f.store.totalReads(), "the second query must not read the object store")
	require.Zero(t, gate.Waiting())
	holder()
	require.Zero(t, gate.InFlight())
}
