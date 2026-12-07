package compactor

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	coldlog "github.com/wyeye/goLogs/server/internal/logging/application/cold"
	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	tracingcold "github.com/wyeye/goLogs/server/internal/tracing/infrastructure/cold"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// TestRunOnceMergesLogSegments merges five small segments of one hour into one,
// de-duplicating the replayed record and keeping the sources until retention
// deletes them (docs/glseg.md §7).
func TestRunOnceMergesLogSegments(t *testing.T) {
	f := newFixture(t)
	var want []logdomain.LogRecord
	var sources []logdomain.ChunkManifest
	for s := 0; s < 5; s++ {
		recs := make([]logdomain.LogRecord, 0, 5)
		for i := 0; i < 5; i++ {
			rec := f.logRec(bucketUS+int64(s*5+i)*secUS, kernel.LevelInfo, svc, fmt.Sprintf("record %d-%d", s, i))
			recs = append(recs, rec)
			want = append(want, rec)
		}
		sources = append(sources, f.addLogSegment(svc, bucketUS, recs))
	}
	// A crash replay stored one record a second time in another segment.
	sources = append(sources, f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{want[3]}))
	require.Len(t, f.visible(t, logdomain.SegmentLog), 6)

	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, Stats{Groups: 1, Merged: 1, SegmentsIn: 6, SegmentsOut: 1}, stats)

	visible := f.visible(t, logdomain.SegmentLog)
	require.Len(t, visible, 1, "only the merged segment stays visible")
	merged := visible[0]
	require.Equal(t, int64(len(want)), merged.RowCount, "the replayed record is stored once")
	require.Equal(t, svc, merged.Service)
	require.Equal(t, bucketUS, merged.BucketStartUS)
	require.Empty(t, merged.SupersededBy)
	require.Nil(t, merged.SourcePartition, "a merged segment has no buffer source")
	require.Empty(t, merged.SourceEntryFrom)
	require.Empty(t, merged.SourceEntryTo)

	// Sources are COMPACTED, point at the merged segment and still exist in S3
	// until the retention grace period is over.
	sourceIDs := make([]string, 0, len(sources))
	for _, src := range sources {
		sourceIDs = append(sourceIDs, src.SegmentID)
		state, supersededBy := f.stateOf(t, src.SegmentID)
		require.Equal(t, logdomain.ChunkCompacted, state)
		require.Equal(t, merged.SegmentID, supersededBy)
		require.True(t, f.store.hasObject(t, src.S3Key), "sources are deleted by retention, not the compactor")
	}

	// MergedFrom is recorded in the footer (docs/glseg.md §3.3).
	footer, err := glseg.ReadFooter(t.Context(), newTestReader(t, f.store, merged.S3Key, merged.StoredBytes))
	require.NoError(t, err)
	sort.Strings(sourceIDs)
	gotFrom := append([]string(nil), footer.Meta.MergedFrom...)
	sort.Strings(gotFrom)
	require.Equal(t, sourceIDs, gotFrom)
	require.Nil(t, footer.Meta.Source, "merged segments carry merged_from, not source")

	// Content equality with the union of the sources.
	got := f.readLogSegment(merged)
	require.Equal(t, len(want), len(got))
	wantSorted := append([]logdomain.LogRecord(nil), want...)
	logdomain.SortRecords(wantSorted)
	ids := make([]kernel.RecordID, len(got))
	for i := range got {
		ids[i] = got[i].ID
	}
	wantIDs := make([]kernel.RecordID, len(wantSorted))
	for i := range wantSorted {
		wantIDs[i] = wantSorted[i].ID
	}
	require.Equal(t, wantIDs, ids)
}

// TestRunOnceMergesSpanSegments merges span segments and de-duplicates by
// (trace_id, span_id).
func TestRunOnceMergesSpanSegments(t *testing.T) {
	f := newFixture(t)
	all := []struct {
		service string
		spans   []tracingdomain.Span
	}{
		{svc, []tracingdomain.Span{span(traceA, 1, svc, bucketUS), span(traceA, 2, svc, bucketUS+secUS)}},
		{svc, []tracingdomain.Span{span(traceA, 2, svc, bucketUS+secUS), span(traceA, 3, svc, bucketUS+2*secUS)}},
		{svc, []tracingdomain.Span{span(traceA, 4, svc, bucketUS+3*secUS)}},
	}
	for _, s := range all {
		f.addSpanSegment(s.service, bucketUS, s.spans)
	}
	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, Stats{Groups: 1, Merged: 1, SegmentsIn: 3, SegmentsOut: 1}, stats)

	visible := f.visible(t, logdomain.SegmentSpan)
	require.Len(t, visible, 1)
	merged := visible[0]
	require.Equal(t, int64(4), merged.RowCount)
	spans := f.readSpanSegment(merged)
	gotIDs := make([]kernel.SpanID, len(spans))
	for i := range spans {
		gotIDs[i] = spans[i].SpanID
	}
	wantIDs := []kernel.SpanID{
		kernel.SpanID("0000000000000001"), kernel.SpanID("0000000000000002"),
		kernel.SpanID("0000000000000003"), kernel.SpanID("0000000000000004"),
	}
	require.Equal(t, wantIDs, gotIDs)
}

// TestReadersSeeEachRecordOnceBeforeAndAfter cross-checks the cold readers: the
// merged state must be indistinguishable from the source state (docs/glseg.md
// §7: duplicates only cost storage).
func TestReadersSeeEachRecordOnceBeforeAndAfter(t *testing.T) {
	f := newFixture(t)
	var recs []logdomain.LogRecord
	for s := 0; s < 3; s++ {
		batch := make([]logdomain.LogRecord, 0, 10)
		for i := 0; i < 10; i++ {
			batch = append(batch, f.logRec(bucketUS+int64(s*10+i)*secUS, kernel.LevelInfo, svc,
				fmt.Sprintf("alpha beta record %d", s*10+i)))
		}
		recs = append(recs, batch...)
		f.addLogSegment(svc, bucketUS, batch)
	}
	// Replayed duplicate of an early record.
	f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{recs[2]})

	reader, err := coldlog.New(coldlog.Config{
		Manifest: f.manifest,
		Store:    f.store,
		Clock:    f.clock,
		Logger:   f.c.cfg.Logger,
	})
	require.NoError(t, err)
	q := logdomain.LogQuery{
		Range:    mustRange(t, bucketUS-48*hourUS, bucketUS+48*hourUS),
		Keywords: mustKeywords(t, "alpha"),
		Limit:    100,
	}
	before, statsBefore, err := reader.Search(t.Context(), q, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, before.Items, 30)
	require.Equal(t, 4, statsBefore.CandidateSegments)

	_, err = f.c.RunOnce(t.Context())
	require.NoError(t, err)

	after, statsAfter, err := reader.Search(t.Context(), q, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Equal(t, 1, statsAfter.CandidateSegments)
	require.Equal(t, len(before.Items), len(after.Items))
	for i := range before.Items {
		require.Equal(t, before.Items[i].ID, after.Items[i].ID)
		require.Equal(t, before.Items[i].TsUS, after.Items[i].TsUS)
	}
}

// TestSettleAndMinSegmentsRules covers the quiet period after the receive hour
// and the minimum group size.
func TestSettleAndMinSegmentsRules(t *testing.T) {
	f := newFixture(t)
	for i := 0; i < 2; i++ {
		f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{
			f.logRec(bucketUS+int64(i)*secUS, kernel.LevelInfo, svc, "hello"),
		})
	}
	// 03:09 is still inside the settle window of the 03:00 bucket.
	f.clock.Set(time.Date(2025, 1, 1, 4, 9, 0, 0, time.UTC))
	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, Stats{}, stats)
	require.Len(t, f.visible(t, logdomain.SegmentLog), 2)

	// 04:11 is past SettleAfter (10m) after the end of the hour.
	f.clock.Set(time.Date(2025, 1, 1, 4, 11, 0, 0, time.UTC))
	stats, err = f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, Stats{Groups: 1, Merged: 1, SegmentsIn: 2, SegmentsOut: 1}, stats)

	// A single segment group is left alone even when it is old.
	f2 := newFixture(t)
	f2.addLogSegment(svc, bucketUS, []logdomain.LogRecord{f2.logRec(bucketUS, kernel.LevelInfo, svc, "lonely")})
	stats, err = f2.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, Stats{}, stats)
	require.Len(t, f2.visible(t, logdomain.SegmentLog), 1)
}

// TestSplitByMaxMergedRawBytes checks oversized groups are cut into
// time-contiguous merged segments.
func TestSplitByMaxMergedRawBytes(t *testing.T) {
	f := newFixture(t)
	var rows []logdomain.ChunkManifest
	for s := 0; s < 6; s++ {
		recs := make([]logdomain.LogRecord, 0, 20)
		for i := 0; i < 20; i++ {
			recs = append(recs, f.logRec(bucketUS+int64(s*100+i)*secUS, kernel.LevelInfo, svc,
				"a record with a message long enough to have a size"))
		}
		rows = append(rows, f.addLogSegment(svc, bucketUS, recs))
	}
	// Allow two sources per merged segment.
	maxRaw := rows[0].RawBytes + rows[1].RawBytes + 1
	f.c.cfg.MaxMergedRawBytes = maxRaw

	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, 3, stats.Merged)
	require.Equal(t, 3, stats.SegmentsOut)
	require.Equal(t, 6, stats.SegmentsIn)

	visible := f.visible(t, logdomain.SegmentLog)
	require.Len(t, visible, 3)
	// Time-contiguous: increasing ranges, each from two adjacent sources.
	for i := 1; i < len(visible); i++ {
		require.Less(t, visible[i-1].MaxTsUS, visible[i].MinTsUS)
	}
	for _, m := range visible {
		require.LessOrEqual(t, m.RawBytes, maxRaw)
		footer, err := glseg.ReadFooter(t.Context(), newTestReader(t, f.store, m.S3Key, m.StoredBytes))
		require.NoError(t, err)
		require.Len(t, footer.Meta.MergedFrom, 2)
	}
	// Every source is COMPACTED exactly once.
	for _, row := range rows {
		state, _ := f.stateOf(t, row.SegmentID)
		require.Equal(t, logdomain.ChunkCompacted, state)
	}
}

// TestRunOnceIdempotent runs the compactor twice: the second run has nothing to do.
func TestRunOnceIdempotent(t *testing.T) {
	f := newFixture(t)
	for i := 0; i < 3; i++ {
		f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{
			f.logRec(bucketUS+int64(i)*secUS, kernel.LevelInfo, svc, "hello"),
		})
	}
	first, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, first.Merged)

	second, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, Stats{}, second)
	require.Len(t, f.visible(t, logdomain.SegmentLog), 1)
}

// TestCrashBetweenUploadAndCommit simulates a crash after the upload and before
// the manifest commit: the run fails, nothing becomes visible twice, the uploaded
// object is an orphan and a retry succeeds (docs/glseg.md §7).
func TestCrashBetweenUploadAndCommit(t *testing.T) {
	failing := &failingManifest{ChunkManifestRepository: nil, failures: 1}
	f := newFixture(t, func(c *Config) { c.Manifest = failing })
	failing.ChunkManifestRepository = f.manifest

	for i := 0; i < 3; i++ {
		f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{
			f.logRec(bucketUS+int64(i)*secUS, kernel.LevelInfo, svc, fmt.Sprintf("record %d", i)),
		})
	}
	before := f.visible(t, logdomain.SegmentLog)
	require.Len(t, before, 3)

	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err, "a group failure is counted, not returned")
	require.Equal(t, Stats{Groups: 1, Errors: 1}, stats)

	// Nothing visible changed and the sources are still COMMITTED.
	require.Len(t, f.visible(t, logdomain.SegmentLog), 3)
	for _, row := range before {
		state, _ := f.stateOf(t, row.SegmentID)
		require.Equal(t, logdomain.ChunkCommitted, state)
	}
	// The uploaded object stayed behind as an orphan.
	var objects int
	require.NoError(t, f.store.List(t.Context(), "logs/", func(objstore.ObjectInfo) error { objects++; return nil }))
	require.Equal(t, 4, objects, "three sources plus one orphan")

	// The retry succeeds and the result is correct.
	stats, err = f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, Stats{Groups: 1, Merged: 1, SegmentsIn: 3, SegmentsOut: 1}, stats)
	visible := f.visible(t, logdomain.SegmentLog)
	require.Len(t, visible, 1)
	require.Equal(t, int64(3), visible[0].RowCount)

	// The orphan is collected once it is older than two hours.
	f.clock.Advance(3 * time.Hour)
	deleted, err := f.c.GCOrphans(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, deleted)
}

// TestRunUnderCancel checks Run returns the context error and does perform runs.
func TestRunUnderCancel(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.Interval = 10 * time.Millisecond })
	for i := 0; i < 2; i++ {
		f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{
			f.logRec(bucketUS+int64(i)*secUS, kernel.LevelInfo, svc, "hello"),
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- f.c.Run(ctx) }()
	require.Eventually(t, func() bool {
		return len(f.visible(t, logdomain.SegmentLog)) == 1
	}, 2*time.Second, 5*time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop")
	}
}

// TestRunReportsStatsToOnRun: the composition root publishes the compaction
// backlog gauge from the OnRun callback instead of re-implementing the Run loop.
func TestRunReportsStatsToOnRun(t *testing.T) {
	var mu sync.Mutex
	var seen []Stats
	f := newFixture(t, func(c *Config) {
		c.Interval = 10 * time.Millisecond
		c.OnRun = func(s Stats) { mu.Lock(); seen = append(seen, s); mu.Unlock() }
	})
	for i := 0; i < 2; i++ {
		f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{
			f.logRec(bucketUS+int64(i)*secUS, kernel.LevelInfo, svc, "hello"),
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = f.c.Run(ctx) }()
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, s := range seen {
			if s.Merged == 1 {
				return true
			}
		}
		return false
	}, 2*time.Second, 5*time.Millisecond)
}

// TestNewValidation covers the required configuration.
func TestNewValidation(t *testing.T) {
	_, err := New(Config{})
	require.Error(t, err)
	_, err = New(Config{Manifest: memoryManifest(), Store: newCountingStore()})
	require.NoError(t, err)
	_, err = New(Config{Manifest: memoryManifest(), Store: newCountingStore(), MinSegments: -1})
	require.Error(t, err)
	_, err = New(Config{Manifest: memoryManifest(), Store: newCountingStore(), BatchLimit: -1})
	require.Error(t, err)
	_, err = New(Config{Manifest: memoryManifest(), Store: newCountingStore(), GCInterval: -1})
	require.Error(t, err)
	_, err = New(Config{Manifest: memoryManifest(), Store: newCountingStore(), LeaseTTL: -1})
	require.Error(t, err)
	_, err = New(Config{Manifest: memoryManifest(), Store: newCountingStore(), MaxMergedRawBytes: -1})
	require.Error(t, err)
}

// TestConfigDefaults checks the documented defaults.
func TestConfigDefaults(t *testing.T) {
	c, err := New(Config{Manifest: memoryManifest(), Store: newCountingStore()})
	require.NoError(t, err)
	cfg := c.Config()
	require.Equal(t, DefaultMinSegments, cfg.MinSegments)
	require.Equal(t, int64(DefaultMaxMergedRawBytes), cfg.MaxMergedRawBytes)
	require.Equal(t, DefaultSettleAfter, cfg.SettleAfter)
	require.Equal(t, DefaultInterval, cfg.Interval)
	require.Equal(t, DefaultBatchLimit, cfg.BatchLimit)
	require.Equal(t, DefaultBlockRawBytes, cfg.BlockRawBytes)
	require.NotNil(t, cfg.BucketLocation)
	require.NotEmpty(t, cfg.NodeID)
	require.NotEmpty(t, cfg.TempDir)
}

// TestGroupRowsAndPlanSplits covers the planning helpers.
func TestGroupRowsAndPlanSplits(t *testing.T) {
	rows := []logdomain.ChunkManifest{
		{SegmentID: "b", Kind: logdomain.SegmentLog, Service: "s", BucketStartUS: bucketUS, MinTsUS: 20, RawBytes: 10},
		{SegmentID: "a", Kind: logdomain.SegmentLog, Service: "s", BucketStartUS: bucketUS, MinTsUS: 10, RawBytes: 10},
		{SegmentID: "c", Kind: logdomain.SegmentLog, Service: "s", BucketStartUS: bucketUS + hourUS, MinTsUS: 30, RawBytes: 10},
		{SegmentID: "d", Kind: logdomain.SegmentSpan, Service: "s", BucketStartUS: bucketUS, MinTsUS: 40, RawBytes: 10},
	}
	groups := groupRows(rows)
	require.Len(t, groups, 3)
	members := groups[groupKey{kind: logdomain.SegmentLog, service: "s", bucketUS: bucketUS}]
	require.Len(t, members, 2)
	require.Equal(t, "a", members[0].SegmentID, "members are in event-time order")

	splits := planSplits(members, 15)
	require.Len(t, splits, 2)
	require.Equal(t, "a", splits[0][0].SegmentID)
	require.Equal(t, "b", splits[1][0].SegmentID)
	require.Len(t, planSplits(members, 0)[0], 2, "0 means no limit")

	keys := sortedGroupKeys(groups)
	require.Len(t, keys, 3)
	require.Equal(t, logdomain.SegmentLog, keys[0].kind)
	require.LessOrEqual(t, keys[0].bucketUS, keys[1].bucketUS)
}

// TestBlockBatches checks the read batches stay bounded.
func TestBlockBatches(t *testing.T) {
	blocks := make([]glseg.BlockRef, 0, 100)
	for i := 0; i < 100; i++ {
		blocks = append(blocks, glseg.BlockRef{Index: i, CompLen: 1 << 20})
	}
	batches := blockBatches(blocks)
	require.NotEmpty(t, batches)
	total := 0
	for _, b := range batches {
		require.LessOrEqual(t, len(b), maxReadBatchBlocks)
		var bytes int64
		for _, blk := range b {
			bytes += blk.CompLen
		}
		require.LessOrEqual(t, bytes, int64(maxReadBatchBytes))
		total += len(b)
	}
	require.Equal(t, 100, total)
}

// TestSegmentIDFromKey covers the GC key parsing.
func TestSegmentIDFromKey(t *testing.T) {
	id := "0123456789abcdef0123456789abcdef"
	require.Equal(t, id, segmentIDFromKey("logs/svc/dt=2025-01-01/hh=03/"+id+".glseg"))
	require.Equal(t, id, segmentIDFromKey("spans/svc/dt=2025-01-01/hh=03/"+id+".glseg"))
	require.Empty(t, segmentIDFromKey("logs/svc/dt=2025-01-01/hh=03/notes.txt"))
	require.Empty(t, segmentIDFromKey("logs/svc/dt=2025-01-01/hh=03/tooshort.glseg"))
	require.Empty(t, segmentIDFromKey("logs/svc/dt=2025-01-01/hh=03/ZZZZ456789abcdef0123456789abcdef.glseg"))
}

// mustKeywords parses a keyword query.
func mustKeywords(t *testing.T, q string) *textindex.KeywordQuery {
	t.Helper()
	kq, err := textindex.ParseKeywords(q)
	require.NoError(t, err)
	return kq
}

// memoryManifest returns an empty in-memory manifest for validation tests.
func memoryManifest() *memory.Manifest { return memory.NewManifest(nil) }

// TestColdSpanReaderSeesSpansOnceAfterMerge cross-checks the cold span reader
// before and after a merge.
func TestColdSpanReaderSeesSpansOnceAfterMerge(t *testing.T) {
	f := newFixture(t)
	for s := 0; s < 3; s++ {
		f.addSpanSegment(svc, bucketUS, []tracingdomain.Span{span(traceA, 1+s, svc, bucketUS+int64(s)*secUS)})
	}
	reader, err := tracingcold.New(tracingcold.Config{
		Manifest: f.manifest,
		Store:    f.store,
		Logger:   f.c.cfg.Logger,
	})
	require.NoError(t, err)
	rng := mustRange(t, bucketUS-48*hourUS, bucketUS+48*hourUS)
	before, _, err := reader.ByTrace(t.Context(), traceA, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, before, 3)

	_, err = f.c.RunOnce(t.Context())
	require.NoError(t, err)

	after, stats, err := reader.ByTrace(t.Context(), traceA, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Equal(t, 1, stats.CandidateSegments)
	require.Len(t, after, 3)
	for i := range before {
		require.Equal(t, before[i].SpanID, after[i].SpanID)
		require.Equal(t, before[i].StartUS, after[i].StartUS)
	}
}
