package cold

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const (
	orderSvc = "order-svc"
	paySvc   = "pay-svc"
)

var (
	traceA = kernel.TraceID("0af7651916cd43dd8448eb211c80319c")
	spanA  = kernel.SpanID("b7ad6b7169203331")
	traceB = kernel.TraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	spanB  = kernel.SpanID("00f067aa0ba902b7")
)

// variousLevels cycles through the four interesting levels.
var variousLevels = []kernel.Level{kernel.LevelDebug, kernel.LevelInfo, kernel.LevelWarn, kernel.LevelError}

var msgsOrder = []string{
	"order created",
	"order timeout waiting for payment",
	"order cache warmed",
	"db connection reset by peer",
}

var msgsPay = []string{
	"payment captured",
	"payment gateway timeout",
	"payment retry scheduled",
}

var msgsCJK = []string{
	"订单超时未支付",
	"订单创建成功",
	"缓存已刷新",
}

// standardSpecs builds the fixture used by most tests:
//
//	segA  order-svc 03:00, 30 records, traceA on every 6th, structured errors
//	segB  order-svc 03:00, 20 records overlapping segA plus a replayed duplicate
//	segC  pay-svc   05:00, 25 records, traceB on every 5th (a later time group)
//	segD  order-svc 07:00, 16 CJK records, traceA on every 4th (another group)
func standardSpecs() []segSpec {
	segA := make([]logdomain.LogRecord, 0, 30)
	for i := 0; i < 30; i++ {
		rec := logRec(int64(700000+i), baseUS+int64(i)*20*secUS, variousLevels[i%len(variousLevels)],
			orderSvc, "pod-1", msgsOrder[i%len(msgsOrder)])
		if i%6 == 0 {
			rec = withTrace(rec, traceA, spanA)
		}
		if i%5 == 0 {
			rec = withError(rec, "java.net.SocketTimeoutException", "read timed out after 3000ms")
		}
		segA = append(segA, rec)
	}

	segB := make([]logdomain.LogRecord, 0, 21)
	for i := 0; i < 20; i++ {
		rec := logRec(int64(800000+i), baseUS+10*secUS+int64(i)*25*secUS, variousLevels[(i+1)%len(variousLevels)],
			orderSvc, "pod-2", msgsOrder[(i+2)%len(msgsOrder)])
		if i%4 == 0 {
			rec = withTrace(rec, traceA, spanA)
		}
		segB = append(segB, rec)
	}
	// Crash replay: the same record (identical id and event time) lands in two
	// segments (docs/glseg.md §7).
	segB = append(segB, segA[3])

	segC := make([]logdomain.LogRecord, 0, 25)
	for i := 0; i < 25; i++ {
		rec := logRec(int64(900000+i), baseUS+2*hourUS+int64(i)*15*secUS, variousLevels[i%2],
			paySvc, "pod-3", msgsPay[i%len(msgsPay)])
		if i%5 == 0 {
			rec = withTrace(rec, traceB, spanB)
		}
		segC = append(segC, rec)
	}

	segD := make([]logdomain.LogRecord, 0, 16)
	for i := 0; i < 16; i++ {
		rec := logRec(int64(950000+i), baseUS+4*hourUS+int64(i)*10*secUS, kernel.LevelInfo,
			orderSvc, "pod-1", msgsCJK[i%len(msgsCJK)])
		if i%4 == 0 {
			rec = withTrace(rec, traceA, spanA)
		}
		segD = append(segD, rec)
	}

	return []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: segA, blockRawBytes: 4 << 10},
		{service: orderSvc, bucketUS: baseUS, records: segB, blockRawBytes: 4 << 10},
		{service: paySvc, bucketUS: baseUS + 2*hourUS, records: segC, blockRawBytes: 4 << 10},
		{service: orderSvc, bucketUS: baseUS + 4*hourUS, records: segD, blockRawBytes: 4 << 10},
	}
}

// standardFixture returns the standard fixture and its query time range.
func standardFixture(t *testing.T, mutate func(*Config)) (*fixture, kernel.TimeRange) {
	t.Helper()
	f := newFixture(t, standardSpecs(), mutate)
	return f, mustRange(t, baseUS, baseUS+5*hourUS)
}

// TestSearchMatchesOracle pages the whole result set of several queries with
// different page sizes and compares every page with the in-memory oracle.
func TestSearchMatchesOracle(t *testing.T) {
	f, rng := standardFixture(t, nil)

	cases := []struct {
		name string
		q    logdomain.LogQuery
	}{
		{"all-services-desc", logdomain.LogQuery{Range: rng}},
		{"all-services-asc", logdomain.LogQuery{Range: rng, Order: logdomain.OrderAsc}},
		{"one-service", logdomain.LogQuery{Range: rng, Services: []string{orderSvc}}},
		{"two-services", logdomain.LogQuery{Range: rng, Services: []string{orderSvc, paySvc}}},
		{"level-warn", logdomain.LogQuery{Range: rng, LevelMin: kernel.LevelWarn}},
		{"instance", logdomain.LogQuery{Range: rng, Instance: "pod-2"}},
		{"trace", logdomain.LogQuery{Range: rng, TraceID: traceA}},
		{"trace-span", logdomain.LogQuery{Range: rng, TraceID: traceA, SpanID: spanA}},
		{"keyword", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "payment")}},
		{"narrow-window", logdomain.LogQuery{Range: mustRange(t, baseUS+30*secUS, baseUS+200*secUS)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := oracle(f.all, tc.q)
			for _, limit := range []int{1, 7, 100} {
				got := searchAll(t, f.reader, tc.q, limit, kernel.ScanBudget{})
				require.Equal(t, len(want), len(got), "limit %d\nwant:\n%s\ngot:\n%s", limit, describeAll(want), describeAll(got))
				for i := range want {
					require.Equal(t, want[i].ID, got[i].ID, "limit %d page item %d", limit, i)
					require.Equal(t, want[i].TsUS, got[i].TsUS)
				}
			}
		})
	}
}

// TestSearchFilterSemantics checks each filter individually and in combination,
// including the [from,to) time range edges and keyword phrase/negation/contains
// and CJK behaviour (docs/api.md §3.2, D-12).
func TestSearchFilterSemantics(t *testing.T) {
	f := newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, blockRawBytes: 2048, records: []logdomain.LogRecord{
			logRec(1001, baseUS+1*secUS, kernel.LevelDebug, orderSvc, "pod-1", "alpha beta gamma"),
			logRec(1002, baseUS+2*secUS, kernel.LevelInfo, orderSvc, "pod-2", "alpha gamma delta"),
			logRec(1003, baseUS+3*secUS, kernel.LevelWarn, orderSvc, "pod-1", "query timed out"),
			logRec(1004, baseUS+4*secUS, kernel.LevelError, orderSvc, "pod-2", "订单超时未支付"),
			logRec(1005, baseUS+5*secUS, kernel.LevelFatal, orderSvc, "pod-1", "boom"),
			withError(logRec(1006, baseUS+6*secUS, kernel.LevelError, orderSvc, "pod-2", "unrelated message"),
				"java.net.SocketTimeoutException", "read timed out"),
		}},
		{service: paySvc, bucketUS: baseUS, blockRawBytes: 2048, records: []logdomain.LogRecord{
			logRec(2001, baseUS-1*secUS, kernel.LevelInfo, paySvc, "pod-9", "alpha before the window"),
			logRec(2002, baseUS+2*secUS, kernel.LevelInfo, paySvc, "pod-9", "alpha inside"),
			logRec(2003, baseUS+7*secUS, kernel.LevelInfo, paySvc, "pod-9", "alpha at the end"),
		}},
	})
	rng := mustRange(t, baseUS, baseUS+7*secUS)

	cases := []struct {
		name string
		q    logdomain.LogQuery
	}{
		{"range-edges", logdomain.LogQuery{Range: rng}},
		{"instance", logdomain.LogQuery{Range: rng, Instance: "pod-1"}},
		{"level-debug", logdomain.LogQuery{Range: rng, LevelMin: kernel.LevelDebug}},
		{"level-error", logdomain.LogQuery{Range: rng, LevelMin: kernel.LevelError}},
		{"level-fatal", logdomain.LogQuery{Range: rng, LevelMin: kernel.LevelFatal}},
		{"service-and-level", logdomain.LogQuery{Range: rng, Services: []string{paySvc}, LevelMin: kernel.LevelInfo}},
		{"keyword-word", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "alpha")}},
		{"keyword-and", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "alpha gamma")}},
		{"keyword-phrase", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, `"query timed out"`)}},
		{"keyword-phrase-miss", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, `"timed query"`)}},
		{"keyword-negation", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "alpha -delta")}},
		{"keyword-contains", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "contains:imeo")}},
		{"keyword-cjk", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "超时")}},
		{"keyword-cjk-single", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "订")}},
		{"keyword-error-field", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "sockettimeoutexception")}},
		{"keyword-error-message", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "timed")}},
		{"keyword-case", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "ALPHA")}},
		{"keyword-plus-level", logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "alpha"), LevelMin: kernel.LevelInfo}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, order := range []logdomain.Order{logdomain.OrderDesc, logdomain.OrderAsc} {
				q := tc.q
				q.Order = order
				want := oracle(f.all, q)
				got := searchAll(t, f.reader, q, 2, kernel.ScanBudget{})
				require.Equal(t, len(want), len(got), "want:\n%s\ngot:\n%s", describeAll(want), describeAll(got))
				ids := make([]kernel.RecordID, len(got))
				for i := range got {
					ids[i] = got[i].ID
				}
				wantIDs := make([]kernel.RecordID, len(want))
				for i := range want {
					wantIDs[i] = want[i].ID
				}
				require.Equal(t, wantIDs, ids)
			}
		})
	}
}

// TestSearchDedupesReplayDuplicates proves a record stored in two segments is
// returned once (docs/glseg.md §7).
func TestSearchDedupesReplayDuplicates(t *testing.T) {
	dup := logRec(4242, baseUS+5*secUS, kernel.LevelInfo, orderSvc, "pod-1", "duplicated record")
	f := newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(4241, baseUS+4*secUS, kernel.LevelInfo, orderSvc, "pod-1", "first"),
			dup,
		}},
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{dup}},
	})
	page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{
		Range: mustRange(t, baseUS, baseUS+hourUS),
	}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.False(t, stats.Truncated)
	require.Len(t, page.Items, 2, "the replayed record must be collapsed by id")
	require.Equal(t, kernel.RecordID(4242), page.Items[0].ID)
	require.Equal(t, kernel.RecordID(4241), page.Items[1].ID)
	require.False(t, page.HasMore)
}

// TestSearchEarlyTerminationAcrossGroups proves that time-overlap groups older
// than the page are not read at all: their segments are opened for the footer
// only (one tail range read) and never for a block.
func TestSearchEarlyTerminationAcrossGroups(t *testing.T) {
	specs := []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(11, baseUS+1*secUS, kernel.LevelInfo, orderSvc, "pod-1", "old one"),
		}},
		{service: orderSvc, bucketUS: baseUS + hourUS, records: []logdomain.LogRecord{
			logRec(12, baseUS+hourUS+1*secUS, kernel.LevelInfo, orderSvc, "pod-1", "middle one"),
		}},
		{service: orderSvc, bucketUS: baseUS + 2*hourUS, records: []logdomain.LogRecord{
			logRec(13, baseUS+2*hourUS+1*secUS, kernel.LevelInfo, orderSvc, "pod-1", "newest one"),
			logRec(14, baseUS+2*hourUS+2*secUS, kernel.LevelInfo, orderSvc, "pod-1", "newest two"),
			logRec(15, baseUS+2*hourUS+3*secUS, kernel.LevelInfo, orderSvc, "pod-1", "newest three"),
		}},
	}
	f := newFixture(t, specs, func(c *Config) { c.FooterCacheSize = 8 })
	ids := f.segIDList()
	require.Len(t, ids, 3)
	newest := f.newestSegment(t)

	f.store.resetReads()
	page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{
		Range: mustRange(t, baseUS, baseUS+3*hourUS),
		Limit: 1,
	}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, kernel.RecordID(15), page.Items[0].ID)
	require.True(t, page.HasMore)
	require.Equal(t, 3, stats.CandidateSegments)
	require.Equal(t, 1, stats.ScannedSegments)

	// The two older segments were only opened for their footer.
	for _, id := range ids {
		key := f.keyOf(id)
		reads := f.store.readsOf(key)
		if id == newest {
			require.GreaterOrEqual(t, reads, 2, "newest segment: footer + block")
			continue
		}
		require.Equal(t, 1, reads, "older segment %s must be read for its footer only", key)
	}
}

// TestSearchEarlyTerminationWithinSegment proves that older blocks of one
// segment are skipped once the page is full: the scan reads blocks newest first
// (docs/architecture.md §4).
func TestSearchEarlyTerminationWithinSegment(t *testing.T) {
	// 60 records with a 2KiB block target produce several blocks inside one
	// segment.
	recs := make([]logdomain.LogRecord, 0, 60)
	for i := 0; i < 60; i++ {
		recs = append(recs, logRec(int64(500+i), baseUS+int64(i)*secUS, kernel.LevelInfo, orderSvc, "pod-1",
			"a fairly long message so that each record needs more than one block row"))
	}
	f := newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: recs, blockRawBytes: 2 << 10},
	}, nil)
	var segID string
	for id := range f.keys {
		segID = id
	}
	key := f.keyOf(segID)

	// Sanity check: the segment really has several blocks.
	row, err := f.manifest.Get(t.Context(), segID)
	require.NoError(t, err)
	footer, _, err := f.reader.cache.Load(t.Context(), f.store, key, segID, row.StoredBytes, row.FooterLen)
	require.NoError(t, err)
	require.Greater(t, len(footer.AllBlocks()), 3)

	f.store.resetReads()
	f.reader.cache.Delete(segID) // count the footer read as well
	page, _, err := f.reader.Search(t.Context(), logdomain.LogQuery{
		Range: mustRange(t, baseUS, baseUS+hourUS),
		Limit: 2,
	}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, page.Items, 2)
	require.Equal(t, kernel.RecordID(559), page.Items[0].ID)
	require.Equal(t, kernel.RecordID(558), page.Items[1].ID)
	require.True(t, page.HasMore)
	require.LessOrEqual(t, f.store.readsOf(key), 3, "only the footer and the newest block(s) may be read")
}

// TestSearchFooterPruning proves the trace and token Blooms prune whole
// segments: a pruned segment is opened for its footer only, never for a block.
func TestSearchFooterPruning(t *testing.T) {
	traceOnly := logRec(31, baseUS+30*secUS, kernel.LevelInfo, orderSvc, "pod-1", "trace record")
	traceOnly = withTrace(traceOnly, traceB, spanB)
	f := newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(30, baseUS+10*secUS, kernel.LevelInfo, orderSvc, "pod-1", "payment captured"),
			traceOnly,
		}},
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(40, baseUS+20*secUS, kernel.LevelInfo, orderSvc, "pod-1", "cache warmed"),
		}},
	})
	require.Len(t, f.segIDList(), 2)

	t.Run("trace-bloom", func(t *testing.T) {
		f.store.resetReads()
		page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{
			Range: mustRange(t, baseUS, baseUS+hourUS), TraceID: traceB,
		}, kernel.ScanBudget{})
		require.NoError(t, err)
		require.Len(t, page.Items, 1)
		require.Equal(t, kernel.RecordID(31), page.Items[0].ID)
		require.Equal(t, 1, stats.PrunedSegments)
		require.Equal(t, 1, stats.ScannedSegments)
	})

	t.Run("token-bloom", func(t *testing.T) {
		f.store.resetReads()
		page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{
			Range: mustRange(t, baseUS, baseUS+hourUS), Keywords: mustKeywords(t, "payment"),
		}, kernel.ScanBudget{})
		require.NoError(t, err)
		require.Len(t, page.Items, 1)
		require.Equal(t, kernel.RecordID(30), page.Items[0].ID)
		require.Equal(t, 1, stats.PrunedSegments)
	})

	t.Run("no-pruning-possible", func(t *testing.T) {
		// A contains: term cannot use the token Bloom (docs/api.md §3.2) and a
		// negative-only Bloom match cannot exclude anything: both segments scan.
		f.store.resetReads()
		page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{
			Range: mustRange(t, baseUS, baseUS+hourUS), Keywords: mustKeywords(t, "contains:captured"),
		}, kernel.ScanBudget{})
		require.NoError(t, err)
		require.Len(t, page.Items, 1)
		require.Equal(t, 0, stats.PrunedSegments)
		require.Equal(t, 2, stats.ScannedSegments)
	})
}

// TestSearchBudgetPreCheck covers the error shapes of the pre-read estimate
// (docs/api.md §2, SCAN_BUDGET_EXCEEDED).
func TestSearchBudgetPreCheck(t *testing.T) {
	f, rng := standardFixture(t, nil)
	q := logdomain.LogQuery{Range: rng} // no trace, no keywords: no footer pruning possible

	_, _, err := f.reader.Search(t.Context(), q, kernel.ScanBudget{MaxBytes: 1})
	var budgetErr *kernel.BudgetExceededError
	require.ErrorAs(t, err, &budgetErr)
	require.Equal(t, int64(1), budgetErr.Budget.MaxBytes)
	require.Positive(t, budgetErr.EstimatedBytes)
	require.Equal(t, 4, budgetErr.EstimatedSegments)

	_, _, err = f.reader.Search(t.Context(), q, kernel.ScanBudget{MaxSegments: 2})
	require.ErrorAs(t, err, &budgetErr)
	require.Equal(t, 2, budgetErr.Budget.MaxSegments)

	// A prunable query may read at most MaxSegments*4 footers before giving up.
	many := make([]segSpec, 0, 5)
	for i := 0; i < 5; i++ {
		many = append(many, segSpec{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(int64(3000+i), baseUS+int64(i)*secUS, kernel.LevelInfo, orderSvc, "pod-1", "payment captured"),
		}})
	}
	mf := newFixture(t, many, nil)
	_, _, err = mf.reader.Search(t.Context(), logdomain.LogQuery{Range: mustRange(t, baseUS, baseUS+hourUS), Keywords: mustKeywords(t, "payment")},
		kernel.ScanBudget{MaxSegments: 1, MaxBytes: 1})
	require.ErrorAs(t, err, &budgetErr)
	require.Equal(t, 5, budgetErr.EstimatedSegments)

	// Generous budgets pass.
	_, _, err = f.reader.Search(t.Context(), q, kernel.ScanBudget{MaxBytes: 1 << 30, MaxSegments: 100})
	require.NoError(t, err)
}

// TestSearchMidScanTruncation proves a budget stop during the block scan
// returns the partial page with Stats.Truncated (docs/api.md §3.1).
func TestSearchMidScanTruncation(t *testing.T) {
	f, rng := standardFixture(t, nil)
	// traceA lives in segA (03:00) and segD (07:00): two time groups, so one
	// footer per candidate passes the MaxSegments*4 cap but the segment budget
	// ends the scan after the newest group.
	page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng, TraceID: traceA},
		kernel.ScanBudget{MaxSegments: 1})
	require.NoError(t, err, "a mid-scan budget stop is not an error")
	require.True(t, stats.Truncated)
	require.Equal(t, 1, stats.ScannedSegments)
	require.NotEmpty(t, page.Items)
	for _, rec := range page.Items {
		require.GreaterOrEqual(t, rec.TsUS, baseUS+4*hourUS, "only the newest group may be scanned")
	}
}

// TestSearchContextCancellation stops the scan from inside the store and expects
// the partial page with Truncated=true plus the context error.
func TestSearchContextCancellation(t *testing.T) {
	f, rng := standardFixture(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var reads atomic.Int64
	f.store.hook = func(ctx context.Context, key string, off, length int64) error {
		if reads.Add(1) == 3 {
			cancel()
		}
		return nil
	}
	page, stats, err := f.reader.Search(ctx, logdomain.LogQuery{Range: rng}, kernel.ScanBudget{MaxBytes: 1 << 30})
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, stats.Truncated)
	require.NotNil(t, page.Items)
}

// TestSearchConcurrencyBound checks that no more reads than Concurrency are in
// flight at once.
func TestSearchConcurrencyBound(t *testing.T) {
	const concurrency = 3
	f, rng := standardFixture(t, func(c *Config) { c.Concurrency = concurrency })
	f.store.delay = time.Millisecond
	_, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Positive(t, stats.ScannedSegments)
	require.LessOrEqual(t, f.store.peakConcurrency(), concurrency)
}

// TestSearchFooterCache checks that footers are cached and reused across
// queries: the second identical query does not read the footer of a segment it
// prunes.
func TestSearchFooterCache(t *testing.T) {
	f := newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(61, baseUS+1*secUS, kernel.LevelInfo, orderSvc, "pod-1", "payment captured"),
		}},
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(62, baseUS+2*secUS, kernel.LevelInfo, orderSvc, "pod-1", "cache warmed"),
		}},
	}, func(c *Config) { c.FooterCacheSize = 4 })
	q := logdomain.LogQuery{Range: mustRange(t, baseUS, baseUS+hourUS), Keywords: mustKeywords(t, "payment")}

	f.store.resetReads()
	_, misses0 := f.reader.Cache().Stats()
	_, _, err := f.reader.Search(t.Context(), q, kernel.ScanBudget{})
	require.NoError(t, err)
	hits1, misses1 := f.reader.Cache().Stats()
	require.Greater(t, misses1-misses0, int64(0))
	firstReads := f.store.totalReads()

	f.store.resetReads()
	_, _, err = f.reader.Search(t.Context(), q, kernel.ScanBudget{})
	require.NoError(t, err)
	hits2, misses2 := f.reader.Cache().Stats()
	require.Greater(t, hits2-hits1, int64(0), "the second query must hit the cache")
	require.Zero(t, misses2-misses1, "all footers must come from the cache")
	require.Less(t, f.store.totalReads(), firstReads, "cache hits must reduce object store reads")
	require.Equal(t, 2, f.reader.Cache().Len())
	require.Equal(t, 4, f.reader.Cache().Capacity())
}

// TestSearchNoGoroutineLeak checks the reader does not leave goroutines behind,
// including on cancellation.
func TestSearchNoGoroutineLeak(t *testing.T) {
	f, rng := standardFixture(t, nil)
	// Warm up (the zstd decoder pools and test helpers allocate goroutines).
	_, _, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng}, kernel.ScanBudget{})
	require.NoError(t, err)

	before := runtime.NumGoroutine()
	for i := 0; i < 5; i++ {
		_, _, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng, Order: logdomain.OrderAsc},
			kernel.ScanBudget{})
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(t.Context())
		f.store.hook = func(context.Context, string, int64, int64) error {
			cancel()
			return nil
		}
		_, _, err = f.reader.Search(ctx, logdomain.LogQuery{Range: rng}, kernel.ScanBudget{})
		require.ErrorIs(t, err, context.Canceled)
		cancel()
	}
	f.store.hook = nil
	deadline := time.Now().Add(2 * time.Second)
	for {
		after := runtime.NumGoroutine()
		if after <= before+1 {
			return
		}
		if time.Now().After(deadline) {
			require.LessOrEqualf(t, after, before+1, "goroutine leak: %d -> %d", before, after)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestSearchInvalidQuery covers query validation and empty windows.
func TestSearchInvalidQuery(t *testing.T) {
	f, rng := standardFixture(t, nil)
	_, _, err := f.reader.Search(t.Context(), logdomain.LogQuery{}, kernel.ScanBudget{})
	require.ErrorIs(t, err, kernel.ErrTimeRangeRequired)

	_, _, err = f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng, Limit: 5000}, kernel.ScanBudget{})
	require.ErrorIs(t, err, logdomain.ErrInvalidQuery)

	page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{
		Range: mustRange(t, baseUS-100*hourUS, baseUS-99*hourUS),
	}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Empty(t, page.Items)
	require.NotNil(t, page.Items)
	require.Zero(t, stats.CandidateSegments)
	require.False(t, page.HasMore)

	// A query with services that have no segments is empty, not an error.
	page, _, err = f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng, Services: []string{"ghost-svc"}}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Empty(t, page.Items)
}

// TestSearchBudgetEstimatesBeforeReadingBlocks proves the pre-check rejects a
// query before any object is read (docs/api.md §2).
func TestSearchBudgetEstimatesBeforeReadingBlocks(t *testing.T) {
	f, rng := standardFixture(t, nil)
	f.store.resetReads()
	_, _, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng}, kernel.ScanBudget{MaxBytes: 1})
	require.Error(t, err)
	require.Zero(t, f.store.totalReads(), "the pre-check must not read any object")
}

// TestSearchErrors checks that footer/read failures are surfaced.
func TestSearchErrors(t *testing.T) {
	f, rng := standardFixture(t, nil)
	f.store.hook = func(context.Context, string, int64, int64) error { return context.DeadlineExceeded }
	_, _, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng}, kernel.ScanBudget{})
	require.Error(t, err)
	require.False(t, errors.Is(err, errScanStopped))
}

// TestSearchCoalescesAdjacentBlockReads: a scan that needs every block of a
// segment must read them with coalesced ranged GETs (one request for adjacent
// blocks), not one GET per block.
func TestSearchCoalescesAdjacentBlockReads(t *testing.T) {
	recs := make([]logdomain.LogRecord, 0, 90)
	for i := 0; i < 90; i++ {
		recs = append(recs, logRec(int64(700+i), baseUS+int64(i)*secUS, kernel.LevelInfo, orderSvc, "pod-1",
			"a fairly long message so that each record needs more than one block row"))
	}
	f := newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: recs, blockRawBytes: 2 << 10},
	}, nil)
	var segID string
	for id := range f.keys {
		segID = id
	}
	key := f.keyOf(segID)
	row, err := f.manifest.Get(t.Context(), segID)
	require.NoError(t, err)
	footer, _, err := f.reader.cache.Load(t.Context(), f.store, key, segID, row.StoredBytes, row.FooterLen)
	require.NoError(t, err)
	blocks := len(footer.AllBlocks())
	require.Greater(t, blocks, 4)

	f.store.resetReads()
	f.reader.cache.Delete(segID)
	page, _, err := f.reader.Search(t.Context(), logdomain.LogQuery{
		Range: mustRange(t, baseUS, baseUS+hourUS),
		Limit: 120, // more than the segment holds: every block is needed
	}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, page.Items, 90)
	// footer (+ header check) + the probe block + ONE coalesced read for the rest.
	require.Less(t, f.store.readsOf(key), blocks, "adjacent blocks are fetched together (reads=%d, blocks=%d)", f.store.readsOf(key), blocks)
}
