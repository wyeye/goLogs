package cold

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// errRead is a plain (non-glseg) read failure.
var errRead = fmt.Errorf("connection reset by peer")

// reasons collects the OnSegmentError labels of one query.
type reasons struct {
	mu   sync.Mutex
	seen []string
}

func (r *reasons) add(reason string) {
	r.mu.Lock()
	r.seen = append(r.seen, reason)
	r.mu.Unlock()
}

func (r *reasons) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.seen...)
}

// threeSegmentFixture builds three non-overlapping segments of one service.
func threeSegmentFixture(t *testing.T, mutate ...func(*Config)) (*fixture, kernel.TimeRange) {
	t.Helper()
	specs := make([]segSpec, 0, 3)
	for i := 0; i < 3; i++ {
		bucket := baseUS + int64(i)*hourUS
		specs = append(specs, segSpec{
			service:  orderSvc,
			bucketUS: bucket,
			records: []logdomain.LogRecord{
				logRec(int64(1000+i), bucket+secUS, kernel.LevelInfo, orderSvc, "pod-1",
					fmt.Sprintf("segment %d record", i)),
			},
		})
	}
	return newFixture(t, specs, mutate...), mustRange(t, baseUS, baseUS+3*hourUS)
}

// TestSearchSkipsUnreadableSegment is the R1-009 regression test: before the fix
// one unreadable object made the whole query fail with 503; now the other
// segments are returned, the segment is skipped with a warning and the reason
// counter hook fires.
func TestSearchSkipsUnreadableSegment(t *testing.T) {
	rec := &reasons{}
	f, rng := threeSegmentFixture(t, func(c *Config) { c.OnSegmentError = rec.add })

	ids := f.segIDList()
	require.Len(t, ids, 3)
	bad := f.keyOf(ids[1])
	f.store.hook = func(_ context.Context, key string, _, _ int64) error {
		if key == bad {
			return fmt.Errorf("s3 get: %w", glseg.ErrCorrupt)
		}
		return nil
	}
	f.reader.cache.Reset()

	page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng}, kernel.ScanBudget{})
	require.NoError(t, err, "one bad object must not fail the query")
	require.Len(t, page.Items, 2, "the records of the readable segments are returned")
	returned := map[kernel.RecordID]bool{}
	for _, item := range page.Items {
		returned[item.ID] = true
	}
	missing := 0
	for _, id := range []kernel.RecordID{1000, 1001, 1002} {
		if !returned[id] {
			missing++
		}
	}
	require.Equal(t, 1, missing, "exactly the record of the skipped segment is missing")
	require.Equal(t, 1, stats.SkippedSegments)
	require.Zero(t, stats.PrunedSegments)
	require.Equal(t, []string{"corrupt"}, rec.snapshot())
}

// TestSearchSkipsSegmentWhoseBlocksFail covers the block-read stage: a segment
// whose footer is fine but whose block read fails is skipped as well.
func TestSearchSkipsSegmentWhoseBlocksFail(t *testing.T) {
	rec := &reasons{}
	f, rng := threeSegmentFixture(t, func(c *Config) { c.OnSegmentError = rec.add })
	ids := f.segIDList()
	bad := f.keyOf(ids[0])
	// Small fixtures are read with a single whole-object tail read (off == 0);
	// block reads start at the first BlockHeader (offset 16).
	f.store.hook = func(_ context.Context, key string, off, _ int64) error {
		if key == bad && off >= glseg.HeaderSize && off < 2048 {
			return fmt.Errorf("s3 range get: %w", glseg.ErrCorrupt)
		}
		return nil
	}
	f.reader.cache.Reset()

	page, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng}, kernel.ScanBudget{})
	require.NoError(t, err)
	require.Len(t, page.Items, 2)
	require.Equal(t, 1, stats.SkippedSegments)
	require.Equal(t, []string{"corrupt"}, rec.snapshot())
}

// TestSearchFailsWhenEverySegmentIsUnreadable keeps the hard guarantee: a query
// that could not read a single candidate reports the failure instead of an empty
// page (R1-009).
func TestSearchFailsWhenEverySegmentIsUnreadable(t *testing.T) {
	f, rng := threeSegmentFixture(t)
	f.store.hook = func(context.Context, string, int64, int64) error {
		return fmt.Errorf("s3 unavailable: %w", errRead)
	}
	f.reader.cache.Reset()

	_, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng}, kernel.ScanBudget{})
	require.Error(t, err)
	require.ErrorIs(t, err, errRead)
	require.NotErrorIs(t, err, errScanStopped)
	require.Equal(t, 3, stats.SkippedSegments)
}

// TestSearchNeverSwallowsContextError makes sure a cancelled query is an error,
// not a skipped segment (R1-009: "never silently drop when the error is a ctx
// error").
func TestSearchNeverSwallowsContextError(t *testing.T) {
	f, rng := threeSegmentFixture(t)
	f.store.hook = func(context.Context, string, int64, int64) error {
		return fmt.Errorf("read: %w", context.Canceled)
	}
	f.reader.cache.Reset()

	_, stats, err := f.reader.Search(t.Context(), logdomain.LogQuery{Range: rng}, kernel.ScanBudget{})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, stats.SkippedSegments)
}

// TestLookupNarrowsToReceiveHour is the R1-024 regression test: one segment per
// receive hour over 24h whose event times all lie ~24h before their receive time
// (ts_past_skew, docs/decisions.md D-07). Every segment's [min_ts,max_ts] then
// contains the ts_us hint, so the event-range filter cannot discard any candidate
// and only the receive hour embedded in the id may narrow the lookup. Before the
// fix every candidate footer and block was read (13 here, all 24 in the worst
// case); now only the three buckets around the receive hour are opened.
func TestLookupNarrowsToReceiveHour(t *testing.T) {
	snow, err := kernel.NewSnowflake(1)
	require.NoError(t, err)

	specs := make([]segSpec, 0, 24)
	var target kernel.RecordID
	targetTs := int64(baseUS)
	for i := 0; i < 24; i++ {
		bucket := baseUS + int64(i)*hourUS
		recvUS := bucket + secUS
		id := snow.Next(kernel.TimeFromMicro(recvUS))
		rec := logRec(int64(id), targetTs, kernel.LevelInfo, orderSvc, "pod-1", fmt.Sprintf("record %d", i))
		rec.ID = id
		rec.RecvUS = recvUS
		specs = append(specs, segSpec{
			service:       orderSvc,
			bucketUS:      bucket,
			records:       []logdomain.LogRecord{rec},
			blockRawBytes: 1 << 10,
		})
		if i == 12 {
			target = id
		}
	}
	f := newFixture(t, specs)
	ids := f.segIDList()
	require.Len(t, ids, 24)

	f.store.resetReads()
	f.reader.cache.Reset()
	rec, err := f.reader.Lookup(t.Context(), target, orderSvc, targetTs)
	require.NoError(t, err)
	require.NotNil(t, rec)
	require.Equal(t, target, rec.ID)

	opened := countOpened(t, f, ids)
	require.LessOrEqual(t, opened, 3, "the lookup must only open the receive hour ±1 (%d opened)", opened)

	// A miss must be just as cheap (this is the deterministic case: before the
	// fix the loop read every candidate footer before answering ErrNotFound).
	missing := snow.Next(kernel.TimeFromMicro(baseUS + 12*hourUS))
	f.store.resetReads()
	_, err = f.reader.Lookup(t.Context(), missing, orderSvc, targetTs)
	require.ErrorIs(t, err, logdomain.ErrNotFound)
	require.LessOrEqual(t, countOpened(t, f, ids), 3, "a miss must not read every candidate footer")
}

// countOpened returns the number of segments whose object was read.
func countOpened(t *testing.T, f *fixture, ids []string) int {
	t.Helper()
	opened := 0
	for _, id := range ids {
		if f.store.readsOf(f.keyOf(id)) > 0 {
			opened++
		}
	}
	return opened
}

// TestLookupFooterBudget bounds a pathological receive hour: with a budget of two
// footer reads and no matching segment, the lookup stops with a budget error
// instead of reading every candidate.
func TestLookupFooterBudget(t *testing.T) {
	snow, err := kernel.NewSnowflake(2)
	require.NoError(t, err)
	var specs []segSpec
	var target kernel.RecordID
	var targetTs int64
	// Six overlapping, un-compacted segments of the same service and hour: every
	// candidate contains tsUS, so only the footer budget bounds the lookup.
	tsUS := baseUS + secUS
	recvUS := tsUS + 500_000
	for i := 0; i < 6; i++ {
		id := snow.Next(kernel.TimeFromMicro(recvUS))
		rec := logRec(int64(id)+100000, tsUS, kernel.LevelInfo, orderSvc, "pod-1", "x")
		rec.RecvUS = recvUS
		specs = append(specs, segSpec{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{rec}})
		if i == 0 {
			target = id // an id that no segment holds
		}
	}
	targetTs = tsUS
	f := newFixture(t, specs, func(c *Config) { c.MaxLookupFooterReads = 2 })

	f.reader.cache.Reset()
	_, err = f.reader.Lookup(t.Context(), target, orderSvc, targetTs)
	var budget *kernel.BudgetExceededError
	require.ErrorAs(t, err, &budget)
	require.Equal(t, 2, budget.Budget.MaxSegments)
}

// TestLookupSkipsUnreadableSegment: a corrupt object must not turn a point lookup
// into a backend failure while another candidate may still hold the record.
func TestLookupSkipsUnreadableSegment(t *testing.T) {
	f := newFixture(t, []segSpec{
		{service: orderSvc, bucketUS: baseUS, records: []logdomain.LogRecord{
			logRec(555001, baseUS+secUS, kernel.LevelInfo, orderSvc, "pod-1", "first"),
			logRec(555002, baseUS+2*secUS, kernel.LevelInfo, orderSvc, "pod-1", "second"),
		}},
	})
	f.store.hook = func(context.Context, string, int64, int64) error {
		return fmt.Errorf("read: %w", glseg.ErrCorrupt)
	}
	f.reader.cache.Reset()
	_, err := f.reader.Lookup(t.Context(), 555001, orderSvc, baseUS+secUS)
	require.ErrorIs(t, err, glseg.ErrCorrupt, "the only candidate failed to read")
}
