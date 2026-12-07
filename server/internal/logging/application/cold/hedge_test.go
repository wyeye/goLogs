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

// hedgeObserver records the block pipeline's counters (it is the cold reader's
// segread.PipelineObserver hook).
type hedgeObserver struct {
	mu        sync.Mutex
	hedges    []string
	cancelled int
	windows   []int
}

func (o *hedgeObserver) OnPipelineCancelled(blocks int) {
	o.mu.Lock()
	o.cancelled += blocks
	o.mu.Unlock()
}

func (o *hedgeObserver) OnPipelineWindow(n int) {
	o.mu.Lock()
	o.windows = append(o.windows, n)
	o.mu.Unlock()
}

func (o *hedgeObserver) OnHedge(outcome string) {
	o.mu.Lock()
	o.hedges = append(o.hedges, outcome)
	o.mu.Unlock()
}

func (o *hedgeObserver) snapshot() (hedges []string, cancelled int, windows []int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.hedges...), o.cancelled, append([]int(nil), o.windows...)
}

// hedgeSpecs builds one segment with several blocks (a coalesced block unit).
func hedgeSpecs() []segSpec {
	recs := make([]logdomain.LogRecord, 0, 40)
	for i := 0; i < 40; i++ {
		recs = append(recs, logRec(900000+int64(i), baseUS+int64(i)*(secUS/10), kernel.LevelInfo,
			orderSvc, "pod-1", "a fairly long message so that the segment needs several blocks"))
	}
	return []segSpec{{service: orderSvc, bucketUS: baseUS, records: recs, blockRawBytes: 2 << 10}}
}

// TestSearchHedgedGetWinsOverSlowFirstGet is the deterministic hedging test of
// docs/perf-design.md §3 Q1 P3: the first block GET is slower than hedge_after,
// the duplicate returns first, the loser is cancelled and the page is correct.
func TestSearchHedgedGetWinsOverSlowFirstGet(t *testing.T) {
	const hedgeAfter = 20 * time.Millisecond
	obs := &hedgeObserver{}
	f := newFixture(t, hedgeSpecs(), func(c *Config) {
		// The segment has one block unit; the dataset is small enough that the
		// hedge gets its own per-query slot (a hedge still takes one, so with
		// concurrency=1 it could never run in parallel with the original).
		c.Concurrency = 4
		c.HedgeAfter = hedgeAfter
		c.Pipeline = obs
	})
	var blockGets atomic.Int64
	f.store.setHook(func(ctx context.Context, key string, off, length int64) error {
		if off == 0 {
			return nil // footer read
		}
		if blockGets.Add(1) == 1 {
			// The original GET hangs until its context is cancelled (or far beyond
			// the hedge delay), so the duplicate wins.
			select {
			case <-time.After(2 * time.Second):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})

	page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{
		Range: mustRange(t, baseUS, baseUS+hourUS),
		Limit: 100,
	}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.False(t, stats.Truncated)
	require.Len(t, page.Items, 40, "the hedged GET must return the same rows")
	require.Equal(t, kernel.RecordID(900039), page.Items[0].ID)

	hedges, _, windows := obs.snapshot()
	require.Equal(t, []string{segread.HedgeOutcomeWon}, hedges, "the duplicate GET must win and be reported")
	require.Equal(t, int64(2), blockGets.Load(), "one block GET plus ONE hedge")
	require.Len(t, windows, 1, "the final window of the query is reported once")
	require.GreaterOrEqual(t, windows[0], segread.DefaultInitialWindow)
}

// TestSearchHedgingOffByDefault: query.hedge_after=0 (the default) issues no
// duplicate GET at all, even when a block GET is slow.
func TestSearchHedgingOffByDefault(t *testing.T) {
	obs := &hedgeObserver{}
	f := newFixture(t, hedgeSpecs(), func(c *Config) {
		c.Concurrency = 4
		c.Pipeline = obs
	})
	var blockGets atomic.Int64
	f.store.setHook(func(ctx context.Context, key string, off, length int64) error {
		if off == 0 {
			return nil
		}
		blockGets.Add(1)
		time.Sleep(2 * time.Millisecond)
		return nil
	})
	page, _, err := f.reader.Search(t.Context(), logdomain.LogQuery{
		Range: mustRange(t, baseUS, baseUS+hourUS),
		Limit: 100,
	}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, page.Items, 40)
	hedges, _, _ := obs.snapshot()
	require.Empty(t, hedges, "hedging is off by default")
	require.Equal(t, int64(1), blockGets.Load(), "exactly one block GET")
}

// TestSearchPipelineReportsCancelledAndWindow covers the two counters of the
// pipeline that the cold search publishes: the blocks the page cut-off avoided
// and the widest window (golog_cold_blocks_cancelled_total /
// golog_cold_pipeline_window).
func TestSearchPipelineReportsCancelledAndWindow(t *testing.T) {
	obs := &hedgeObserver{}
	// 40 records, small blocks: a limit of 2 makes the cut-off cancel the rest.
	f := newFixture(t, hedgeSpecs(), func(c *Config) {
		c.Concurrency = 2
		c.Pipeline = obs
	})
	page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{
		Range: mustRange(t, baseUS, baseUS+hourUS),
		Limit: 2,
	}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, page.Items, 2)
	require.True(t, page.HasMore)
	require.False(t, stats.Truncated)
	hedges, cancelled, windows := obs.snapshot()
	require.Empty(t, hedges)
	require.Positive(t, cancelled, "the cut-off must report the skipped/cancelled blocks")
	require.Equal(t, []int{2}, windows)
}
