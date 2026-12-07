package application

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	catalog "github.com/wyeye/goLogs/server/internal/catalog/domain"
	ingestiondomain "github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func newTestAggregator(t *testing.T, clock kernel.Clock, cfg UsageAggregatorConfig) (*UsageAggregator, *fakeUsage, *fakeResolver) {
	t.Helper()
	repo := newFakeUsage()
	res := newFakeResolver()
	cfg.Clock = clock
	if cfg.NodeID == "" {
		cfg.NodeID = "node-1"
	}
	agg, err := NewUsageAggregator(cfg, repo, res)
	require.NoError(t, err)
	return agg, repo, res
}

func TestNewUsageAggregatorValidation(t *testing.T) {
	repo := newFakeUsage()
	res := newFakeResolver()
	if _, err := NewUsageAggregator(UsageAggregatorConfig{NodeID: "n"}, nil, res); err == nil {
		t.Fatal("nil repo must be rejected")
	}
	if _, err := NewUsageAggregator(UsageAggregatorConfig{NodeID: "n"}, repo, nil); err == nil {
		t.Fatal("nil resolver must be rejected")
	}
	if _, err := NewUsageAggregator(UsageAggregatorConfig{}, repo, res); err == nil {
		t.Fatal("empty node id must be rejected")
	}
}

func TestUsageAggregatorWritesAbsoluteTotals(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 15, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	agg, repo, res := newTestAggregator(t, clock, UsageAggregatorConfig{})
	ctx := context.Background()
	hour := catalog.HourStartUS(base.UnixMicro(), time.UTC)

	agg.Record(ingestiondomain.UsageDelta{
		AppID: 7, Service: "order-svc", HourUS: hour,
		Records: 100, Bytes: 10_000, WarnCount: 3, ErrorCount: 2, DroppedRecords: 1, DroppedBytes: 10,
	})
	require.Equal(t, 0, repo.upsertCount(), "Record must not write")
	require.Equal(t, 1, agg.PendingRows())

	require.NoError(t, agg.Flush(ctx))
	id := res.id(7, "order-svc")
	require.NotZero(t, id)
	row, ok := repo.row(id, hour, "node-1")
	require.True(t, ok)
	require.Equal(t, int64(100), row.Records)
	require.Equal(t, int64(10_000), row.Bytes)
	require.Equal(t, int64(3), row.WarnCount)
	require.Equal(t, int64(2), row.ErrorCount)
	require.Equal(t, int64(1), row.DroppedRecords)
	require.Equal(t, int64(10), row.DroppedBytes)
	require.Equal(t, int64(7), row.AppID)
	require.Equal(t, base.UnixMicro(), row.UpdatedUS)

	// A second delta is added and the whole absolute total is rewritten.
	agg.Record(ingestiondomain.UsageDelta{AppID: 7, Service: "order-svc", HourUS: hour, Records: 50, Bytes: 5000})
	require.NoError(t, agg.Flush(ctx))
	row, _ = repo.row(id, hour, "node-1")
	require.Equal(t, int64(150), row.Records)
	require.Equal(t, int64(15_000), row.Bytes)
	require.Equal(t, 1, repo.rowCount(), "one row per (service, hour, node)")
	require.Equal(t, 2, repo.upsertCount())

	stats := agg.Stats()
	require.Equal(t, uint64(2), stats.Flushes)
	require.Equal(t, uint64(2), stats.Rows)
	require.Zero(t, stats.Errors)
}

func TestUsageAggregatorMultipleServicesAndNodes(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 5, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	agg, repo, res := newTestAggregator(t, clock, UsageAggregatorConfig{NodeID: "n42"})
	ctx := context.Background()
	hour := catalog.HourStartUS(base.UnixMicro(), time.UTC)

	agg.Record(ingestiondomain.UsageDelta{AppID: 1, Service: "a", HourUS: hour, Records: 10})
	agg.Record(ingestiondomain.UsageDelta{AppID: 1, Service: "b", HourUS: hour, Records: 20})
	agg.Record(ingestiondomain.UsageDelta{AppID: 2, Service: "a", HourUS: hour, Records: 30})
	require.NoError(t, agg.Flush(ctx))

	require.Equal(t, 3, repo.rowCount())
	a1, ok := repo.row(res.id(1, "a"), hour, "n42")
	require.True(t, ok)
	require.Equal(t, int64(10), a1.Records)
	a2, ok := repo.row(res.id(2, "a"), hour, "n42")
	require.True(t, ok)
	require.Equal(t, int64(30), a2.Records, "same service name in another app is a separate service")
	require.Equal(t, 3, res.callCount())
}

func TestUsageAggregatorHourRollover(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 15, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	agg, repo, res := newTestAggregator(t, clock, UsageAggregatorConfig{})
	ctx := context.Background()
	h10 := catalog.HourStartUS(base.UnixMicro(), time.UTC)
	agg.Record(ingestiondomain.UsageDelta{AppID: 1, Service: "a", HourUS: h10, Records: 10})
	require.NoError(t, agg.Flush(ctx))
	require.Equal(t, 1, agg.PendingRows())

	// Next hour: both hours are written, the previous hour one final time.
	clock.Advance(time.Hour) // 11:15
	h11 := catalog.HourStartUS(clock.Now().UnixMicro(), time.UTC)
	require.Equal(t, h10+catalog.HourUS, h11)
	agg.Record(ingestiondomain.UsageDelta{AppID: 1, Service: "a", HourUS: h11, Records: 20})
	require.NoError(t, agg.Flush(ctx))
	require.Equal(t, 2, agg.PendingRows())
	batch := repo.batch()
	require.Len(t, batch, 2)
	seen := map[int64]int64{}
	for _, r := range batch {
		seen[r.HourUS] = r.Records
	}
	require.Equal(t, int64(10), seen[h10])
	require.Equal(t, int64(20), seen[h11])

	// An hour later h10 is two hours old: it was flushed already and is dropped
	// from memory, h11 (the previous hour) is written again.
	clock.Advance(time.Hour) // 12:15
	require.NoError(t, agg.Flush(ctx))
	require.Equal(t, 1, agg.PendingRows())
	batch = repo.batch()
	require.Len(t, batch, 1)
	require.Equal(t, h11, batch[0].HourUS)
	require.Equal(t, int64(20), batch[0].Records)

	// Two hours later h11 is finalized too, so a flush has nothing left to
	// write and the memory footprint is empty.
	clock.Advance(2 * time.Hour) // 14:15
	before := repo.upsertCount()
	require.NoError(t, agg.Flush(ctx))
	require.Zero(t, agg.PendingRows())
	require.Equal(t, before, repo.upsertCount())
	_ = res
}

func TestUsageAggregatorRetriesFailedFlush(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 15, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	agg, repo, res := newTestAggregator(t, clock, UsageAggregatorConfig{})
	ctx := context.Background()
	hour := catalog.HourStartUS(base.UnixMicro(), time.UTC)
	agg.Record(ingestiondomain.UsageDelta{AppID: 1, Service: "a", HourUS: hour, Records: 5})

	res.err = errBoom
	require.ErrorIs(t, agg.Flush(ctx), errBoom)
	require.Equal(t, 1, agg.PendingRows(), "failed rows stay in memory")
	require.Equal(t, uint64(1), agg.Stats().Errors)

	repo.mu.Lock()
	repo.errUps = errBoom
	repo.mu.Unlock()
	require.ErrorIs(t, agg.Flush(ctx), errBoom)
	require.Equal(t, 1, agg.PendingRows())

	repo.mu.Lock()
	repo.errUps = nil
	repo.mu.Unlock()
	res.err = nil
	require.NoError(t, agg.Flush(ctx))
	require.Greater(t, repo.upsertCount(), 0)
	row, ok := repo.row(res.id(1, "a"), hour, "node-1")
	require.True(t, ok)
	require.Equal(t, int64(5), row.Records)
}

func TestUsageAggregatorRunFlushesAndFinalFlush(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 15, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	tick := make(chan time.Time)
	agg, repo, res := newTestAggregator(t, clock, UsageAggregatorConfig{Tick: tick, FlushInterval: time.Hour})
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- agg.Run(ctx) }()
	hour := catalog.HourStartUS(base.UnixMicro(), time.UTC)
	agg.Record(ingestiondomain.UsageDelta{AppID: 1, Service: "a", HourUS: hour, Records: 7})
	tick <- clock.Now()
	require.Eventually(t, func() bool {
		row, ok := repo.row(res.id(1, "a"), hour, "node-1")
		return ok && row.Records == 7
	}, 2*time.Second, 5*time.Millisecond)

	// Data recorded after the last tick is written by the final flush.
	agg.Record(ingestiondomain.UsageDelta{AppID: 1, Service: "a", HourUS: hour, Records: 3})
	cancel()
	require.NoError(t, <-errCh)
	row, ok := repo.row(res.id(1, "a"), hour, "node-1")
	require.True(t, ok)
	require.Equal(t, int64(10), row.Records)
}

func TestUsageAggregatorRecordIgnoresInvalidDeltas(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 3, 1, 10, 15, 0, 0, time.UTC))
	agg, _, _ := newTestAggregator(t, clock, UsageAggregatorConfig{})
	agg.Record(ingestiondomain.UsageDelta{AppID: 1, HourUS: 100})
	agg.Record(ingestiondomain.UsageDelta{AppID: 1, Service: "a"})
	require.Zero(t, agg.PendingRows())
}

// TestUsageAggregatorRowBudget is the R1-004 regression test for the usage map:
// inventing (app, service, hour) keys cannot grow it without bound, and the
// flush resolves each (app, service) only once.
func TestUsageAggregatorRowBudget(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 15, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	dropped := 0
	agg, _, res := newTestAggregator(t, clock, UsageAggregatorConfig{
		MaxRows: 50, OnRowsDropped: func(n int) { dropped += n },
	})
	ctx := context.Background()
	hour := catalog.HourStartUS(base.UnixMicro(), time.UTC)

	for i := 0; i < 5000; i++ {
		agg.Record(ingestiondomain.UsageDelta{
			AppID: 7, Service: fmt.Sprintf("svc-%d", i), HourUS: hour, Records: 1, Bytes: 10,
		})
		require.LessOrEqual(t, agg.PendingRows(), 50, "the row map must stay bounded")
	}
	require.Equal(t, 50, agg.PendingRows())
	require.EqualValues(t, 4950, agg.Stats().Dropped)
	require.Equal(t, 4950, dropped)

	// One flush resolves the service id once per (app, service).
	require.NoError(t, agg.Flush(ctx))
	require.Equal(t, 50, res.callCount())
}

// TestUsageAggregatorFlushRacesRecord is the HI-13 regression test: Flush used to
// copy the live row after releasing a.mu while Record mutates the same row under
// the lock. Run with -race.
func TestUsageAggregatorFlushRacesRecord(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 15, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	agg, _, _ := newTestAggregator(t, clock, UsageAggregatorConfig{})
	ctx := context.Background()
	hour := catalog.HourStartUS(base.UnixMicro(), time.UTC)

	stop := make(chan struct{})
	done := make(chan struct{})
	recorded := make(chan struct{})
	go func() {
		defer close(done)
		i := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			agg.Record(ingestiondomain.UsageDelta{
				AppID: 7, Service: fmt.Sprintf("svc-%d", i%3), HourUS: hour,
				Records: 1, Bytes: 10, WarnCount: 1,
			})
			if i == 0 {
				close(recorded)
			}
			i++
		}
	}()
	<-recorded
	for i := 0; i < 40; i++ {
		require.NoError(t, agg.Flush(ctx))
	}
	close(stop)
	<-done
	require.Positive(t, agg.Stats().Rows)
}
