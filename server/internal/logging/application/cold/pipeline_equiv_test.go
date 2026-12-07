package cold

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// The Q1 equivalence property test of docs/perf-design.md §6.3: on randomized
// data sets (random segments, blocks, overlapping time ranges, duplicated record
// ids, both orders, all filters, After cursors, scan budgets that truncate, a
// corrupt segment and a missing segment) the ordered sliding-window pipeline must
// return exactly the same page as the pre-Q1 batch scan (legacySearch).
//
// Documented differences (never the page):
//
//   - Accounting: the batch scan counted every block of the batch in which the page
//     became decided (and every block of its last, partially relevant batch),
//     while the pipeline cancels the blocks the cut-off excluded and therefore
//     never counts them. ScannedBytes/ScannedSegments may therefore be up to one
//     window of pre-issued blocks larger (or smaller when a unit was cancelled);
//     Items/HasMore/SkippedSegments must be identical.
//   - The truncation flag: the batch scan decided it when it FORMED a batch, so a
//     budget that was already irrelevant (the cut-off excluded every remaining
//     block) could still be reported as "truncated"; the pipeline decides it on
//     the final state and reports the complete page.

// randomQuery builds one randomized query over the fixture records.
func randomQuery(t *testing.T, rnd *rand.Rand, all []logdomain.LogRecord, rng kernel.TimeRange) logdomain.LogQuery {
	t.Helper()
	q := logdomain.LogQuery{Range: rng}
	if rnd.Intn(2) == 0 {
		q.Order = logdomain.OrderAsc
	}
	q.Limit = 1 + rnd.Intn(5)
	switch rnd.Intn(7) {
	case 0, 1:
		// no filter
	case 2:
		q.Keywords = mustKeywords(t, "payment")
	case 3:
		q.TraceID = traceA
	case 4:
		q.LevelMin = kernel.LevelWarn
	case 5:
		q.Instance = "pod-1"
	case 6:
		q.Services = []string{paySvc}
	}
	// Half of the queries continue from a cursor of the previous page.
	if len(all) > 1 && rnd.Intn(2) == 0 {
		pos := all[rnd.Intn(len(all))]
		q.After = &logdomain.LogPosition{TsUS: pos.TsUS, ID: pos.ID}
	}
	return q
}

// randomSpecs builds 1..5 segments with random records, blocks and overlapping
// time ranges; record ids repeat across segments (crash replay duplicates).
func randomSpecs(rnd *rand.Rand) []segSpec {
	nSegs := 1 + rnd.Intn(5)
	services := []string{orderSvc, paySvc}
	msgs := append(append([]string{}, msgsOrder...), msgsPay...)
	specs := make([]segSpec, 0, nSegs)
	usedCross := make(map[int64]struct{}, 8)
	for s := 0; s < nSegs; s++ {
		n := 1 + rnd.Intn(24)
		recs := make([]logdomain.LogRecord, 0, n)
		ids := make(map[int64]struct{}, n)
		bucket := baseUS + int64(rnd.Intn(3))*hourUS
		for i := 0; i < n; i++ {
			var id int64
			for {
				if len(usedCross) > 0 && rnd.Intn(5) == 0 {
					// Replay a record of another segment with the same id (crash
					// replay, docs/glseg.md §7).
					for k := range usedCross {
						id = k
						break
					}
				} else {
					id = int64(1_000_000 + rnd.Intn(40))
				}
				if _, dup := ids[id]; !dup {
					break
				}
			}
			ids[id] = struct{}{}
			usedCross[id] = struct{}{}
			ts := bucket + int64(rnd.Intn(3600))*secUS
			rec := logRec(id, ts, variousLevels[rnd.Intn(len(variousLevels))],
				services[rnd.Intn(len(services))], []string{"pod-1", "pod-2"}[rnd.Intn(2)],
				msgs[rnd.Intn(len(msgs))])
			if rnd.Intn(4) == 0 {
				rec = withTrace(rec, []kernel.TraceID{traceA, traceB}[rnd.Intn(2)], spanA)
			}
			if rnd.Intn(5) == 0 {
				rec = withError(rec, "java.net.SocketTimeoutException", "read timed out")
			}
			recs = append(recs, rec)
		}
		blockRaw := []int{1024, 2048, 4 << 10, 8 << 10}[rnd.Intn(4)]
		specs = append(specs, segSpec{service: services[rnd.Intn(len(services))], bucketUS: bucket, records: recs, blockRawBytes: blockRaw})
	}
	return specs
}

// randomBudget returns no budget, a byte budget that truncates or a segment
// budget, chosen by rnd.
func randomBudget(rnd *rand.Rand, total int64) kernel.ScanBudget {
	switch rnd.Intn(4) {
	case 0:
		return kernel.ScanBudget{MaxBytes: total / int64(2+rnd.Intn(8))}
	case 1:
		return kernel.ScanBudget{MaxSegments: 1 + rnd.Intn(2)}
	case 2:
		return kernel.ScanBudget{MaxBytes: total, MaxSegments: 5000}
	default:
		return kernel.ScanBudget{}
	}
}

// comparePipelines asserts that the pipeline result matches the legacy oracle.
// window is the widest block-fetch window of the query and maxBlockBytes the
// largest compressed block of the fixture: the pipeline may issue up to `window`
// units before the page cut-off is known, so it can count a few more bytes and at
// most `window` more segments than the batch scan (which only ever reserved the
// batch it was forming). Everything the caller OBSERVES (the page) must match.
func comparePipelines(t *testing.T, label string, window int, maxBlockBytes int64,
	wantPage logdomain.LogPage, wantStats kernel.ScanStats, wantErr error,
	gotPage logdomain.LogPage, gotStats kernel.ScanStats, gotErr error) {
	t.Helper()
	require.Equal(t, wantErr != nil, gotErr != nil, "%s: error mismatch: legacy=%v pipeline=%v", label, wantErr, gotErr)
	require.Equal(t, wantPage.HasMore, gotPage.HasMore, "%s: HasMore", label)
	require.Len(t, gotPage.Items, len(wantPage.Items), "%s: item count\nlegacy:\n%s\npipeline:\n%s",
		label, describeAll(wantPage.Items), describeAll(gotPage.Items))
	for i := range wantPage.Items {
		require.Equal(t, wantPage.Items[i].ID, gotPage.Items[i].ID, "%s: item %d id", label, i)
		require.Equal(t, wantPage.Items[i].TsUS, gotPage.Items[i].TsUS, "%s: item %d ts", label, i)
		require.Equal(t, wantPage.Items[i].Msg, gotPage.Items[i].Msg, "%s: item %d msg", label, i)
	}
	if wantStats.Truncated != gotStats.Truncated {
		// The only allowed difference: the batch scan decided its budget stop flag
		// when it FORMED a batch, so it could report "truncated" for a budget that
		// had already stopped mattering (the page cut-off had excluded every
		// remaining block). The pipeline decides the flag on the final state, so it
		// reports the complete page instead. The page above is identical and the
		// opposite direction (pipeline truncated, batch scan not) is not allowed.
		require.True(t, wantStats.Truncated && !gotStats.Truncated,
			"%s: truncation flags: legacy=%v pipeline=%v", label, wantStats.Truncated, gotStats.Truncated)
	}
	require.Equal(t, wantStats.SkippedSegments, gotStats.SkippedSegments, "%s: skipped segments", label)
	require.Equal(t, wantStats.CandidateSegments, gotStats.CandidateSegments, "%s: candidate segments", label)
	require.LessOrEqual(t, gotStats.ScannedSegments, wantStats.ScannedSegments+window,
		"%s: the pipeline can only see at most `window` pre-issued segments more than the batch scan", label)
	require.LessOrEqual(t, gotStats.ScannedBytes, wantStats.ScannedBytes+int64(window)*maxBlockBytes,
		"%s: the pipeline can only read at most `window` pre-issued blocks more than the batch scan", label)
	// A pre-issued unit that is still consumed after the page was decided is the
	// documented accounting difference: the page is identical, the counters are
	// bounded by the window (the batch scan never looked ahead of its batch). When
	// the scan consumed every relevant task the two agree exactly (checked by the
	// `window` bound above being tight for window == 1 configurations).
}

// maxBlockCompBytes returns the largest compressed block of the fixture
// segments (read through the footer cache).
func maxBlockCompBytes(t *testing.T, f *fixture) int64 {
	t.Helper()
	var max int64
	for _, id := range f.segIDList() {
		row, err := f.manifest.Get(t.Context(), id)
		require.NoError(t, err)
		footer, _, err := f.reader.cache.Load(t.Context(), f.store, row.S3Key, row.SegmentID, row.StoredBytes, row.FooterLen)
		if err != nil {
			continue // unreadable on purpose in the R1-009 test
		}
		for _, b := range footer.AllBlocks() {
			if b.CompLen > max {
				max = b.CompLen
			}
		}
	}
	return max
}

// TestPipelineMatchesLegacyBatchScan is the randomized equivalence property.
func TestPipelineMatchesLegacyBatchScan(t *testing.T) {
	const rounds = 20
	for round := 0; round < rounds; round++ {
		rnd := rand.New(rand.NewSource(int64(round) + 1))
		specs := randomSpecs(rnd)
		concurrency := 1 + rnd.Intn(4)
		f := newFixture(t, specs, func(c *Config) { c.Concurrency = concurrency })
		rng := mustRange(t, baseUS-3600*secUS, baseUS+4*hourUS)
		total := int64(0)
		for _, id := range f.segIDList() {
			row, err := f.manifest.Get(t.Context(), id)
			require.NoError(t, err)
			total += row.StoredBytes
		}
		maxBlock := maxBlockCompBytes(t, f)
		for q := 0; q < 4; q++ {
			query := randomQuery(t, rnd, f.all, rng)
			budget := randomBudget(rnd, total)
			label := fmt.Sprintf("round=%d/query=%d", round, q)

			f.reader.Cache().Reset()
			wantPage, wantStats, wantErr := f.reader.legacySearch(t.Context(), query, budget)
			f.reader.Cache().Reset()
			gotPage, gotStats, gotErr := f.reader.Search(t.Context(), query, budget)
			comparePipelines(t, label, concurrency, maxBlock, wantPage, wantStats, wantErr, gotPage, gotStats, gotErr)
		}
	}
}

// TestPipelineMatchesLegacyWithUnreadableSegments covers R1-009: a corrupt and an
// already-deleted segment are skipped by both implementations, and the pages stay
// identical.
func TestPipelineMatchesLegacyWithUnreadableSegments(t *testing.T) {
	healthy := func(prefix int64, bucketUS int64) segSpec {
		recs := make([]logdomain.LogRecord, 0, 20)
		for i := 0; i < 20; i++ {
			recs = append(recs, logRec(prefix+int64(i), bucketUS+int64(i)*secUS,
				variousLevels[i%len(variousLevels)], orderSvc, "pod-1", msgsOrder[i%len(msgsOrder)]))
		}
		return segSpec{service: orderSvc, bucketUS: bucketUS, records: recs, blockRawBytes: 2 << 10}
	}
	specs := []segSpec{
		healthy(100000, baseUS),
		healthy(200000, baseUS),          // corrupt below
		healthy(300000, baseUS+hourUS),   // deleted below
		healthy(400000, baseUS+2*hourUS), // healthy
	}
	f := newFixture(t, specs, func(c *Config) { c.Concurrency = 3 })
	ids := f.segIDList()
	require.Len(t, ids, 4)
	// Overwrite one object with same-sized junk (bad magic -> ErrNotGlseg) and
	// delete another one (ErrNotFound).
	corruptKey := f.keyOf(ids[1])
	junk := make([]byte, 4096)
	require.NoError(t, f.store.Put(t.Context(), corruptKey, bytes.NewReader(junk), int64(len(junk)), nil))
	missingKey := f.keyOf(ids[2])
	require.NoError(t, f.store.Delete(t.Context(), missingKey))

	rng := mustRange(t, baseUS, baseUS+4*hourUS)
	queries := []logdomain.LogQuery{
		{Range: rng},
		{Range: rng, Order: logdomain.OrderAsc, Limit: 3},
		{Range: rng, LevelMin: kernel.LevelWarn, Limit: 2},
	}
	budgets := []kernel.ScanBudget{{}, {MaxSegments: 2}, {MaxBytes: 4096}}
	maxBlock := maxBlockCompBytes(t, f)
	for qi, query := range queries {
		for bi, budget := range budgets {
			label := fmt.Sprintf("query=%d/budget=%d", qi, bi)
			f.reader.Cache().Reset()
			wantPage, wantStats, wantErr := f.reader.legacySearch(t.Context(), query, budget)
			f.reader.Cache().Reset()
			gotPage, gotStats, gotErr := f.reader.Search(t.Context(), query, budget)
			comparePipelines(t, label, 3, maxBlock, wantPage, wantStats, wantErr, gotPage, gotStats, gotErr)
			if bi == 0 {
				require.Equal(t, 2, gotStats.SkippedSegments, "%s: both unreadable segments must be skipped", label)
			}
		}
	}
}

// TestPipelineMatchesLegacyCancelledScan: when the caller cancels, both
// implementations return the context error with a truncated partial page.
func TestPipelineMatchesLegacyCancelledScan(t *testing.T) {
	f, rng := standardFixture(t, nil)
	query := logdomain.LogQuery{Range: rng}

	legacyCtx, legacyCancel := context.WithCancel(t.Context())
	var legacyReads atomic.Int64
	f.store.setHook(func(context.Context, string, int64, int64) error {
		if legacyReads.Add(1) == 4 {
			legacyCancel()
		}
		return nil
	})
	_, legacyStats, legacyErr := f.reader.legacySearch(legacyCtx, query, kernel.ScanBudget{})
	legacyCancel()
	require.ErrorIs(t, legacyErr, context.Canceled)
	require.True(t, legacyStats.Truncated)

	pipeCtx, pipeCancel := context.WithCancel(t.Context())
	var pipeReads atomic.Int64
	f.store.setHook(func(context.Context, string, int64, int64) error {
		if pipeReads.Add(1) == 4 {
			pipeCancel()
		}
		return nil
	})
	page, stats, err := f.reader.Search(pipeCtx, query, kernel.ScanBudget{})
	pipeCancel()
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, stats.Truncated)
	require.NotNil(t, page.Items)
}
