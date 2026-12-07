package application

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// fakeDayDB is a DayTableDB with a fixed set of existing tables.
type fakeDayDB struct {
	mu     sync.Mutex
	exists map[string]bool
	err    error
	calls  int
	last   []string
}

func newFakeDayDB(existing ...string) *fakeDayDB {
	f := &fakeDayDB{exists: make(map[string]bool, len(existing))}
	for _, t := range existing {
		f.exists[t] = true
	}
	return f
}

func (f *fakeDayDB) CheckTables(_ context.Context, tables []string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.last = append([]string(nil), tables...)
	if f.err != nil {
		return nil, f.err
	}
	var missing []string
	for _, t := range tables {
		if !f.exists[t] {
			missing = append(missing, t)
		}
	}
	return missing, nil
}

func (f *fakeDayDB) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func TestNewTablePlanner(t *testing.T) {
	if _, err := NewTablePlanner(TablePlannerConfig{Dialect: "oracle"}); err == nil {
		t.Fatal("unknown dialect must be rejected")
	}
	p, err := NewTablePlanner(TablePlannerConfig{})
	require.NoError(t, err)
	require.Equal(t, DefaultLookaheadDays, p.cfg.LookaheadDays)
	require.Equal(t, DefaultWatchInterval, p.cfg.WatchInterval)
	if _, err := p.MissingTables(context.Background(), time.Now(), 3, time.UTC); err == nil {
		t.Fatal("a planner without a DayTableDB must fail instead of panicking")
	}
	if _, err := p.MissingTables(context.Background(), time.Now(), -1, time.UTC); err == nil {
		t.Fatal("negative lookahead must be rejected")
	}
}

func TestMissingTablesAcrossMonthAndYearEnd(t *testing.T) {
	ctx := context.Background()
	db := newFakeDayDB("log_hot_20241231", "span_hot_20241231", "log_hot_20250101", "span_hot_20250101", "log_hot_20250102")
	p, err := NewTablePlanner(TablePlannerConfig{DB: db})
	require.NoError(t, err)
	now := time.Date(2024, 12, 31, 23, 30, 0, 0, time.UTC)

	// today..today+2 = 20241231, 20250101, 20250102.
	missing, err := p.MissingTables(ctx, now, 2, time.UTC)
	require.NoError(t, err)
	require.Equal(t, []string{"span_hot_20250102"}, missing)
	require.Equal(t, []string{
		"log_hot_20241231", "span_hot_20241231",
		"log_hot_20250101", "span_hot_20250101",
		"log_hot_20250102", "span_hot_20250102",
	}, db.last)

	missing, err = p.MissingTables(ctx, now, 3, time.UTC)
	require.NoError(t, err)
	require.Equal(t, []string{"span_hot_20250102", "log_hot_20250103", "span_hot_20250103"}, missing)
}

func TestMissingTablesUsesBucketTimezone(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	// 2025-01-01T17:00:00Z is already 2025-01-02 in Shanghai.
	now := time.Date(2025, 1, 1, 17, 0, 0, 0, time.UTC)
	db := newFakeDayDB()
	p, err := NewTablePlanner(TablePlannerConfig{DB: db, Location: shanghai})
	require.NoError(t, err)

	missing, err := p.MissingTables(context.Background(), now, 0, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250102", "span_hot_20250102"}, missing)

	missing, err = p.MissingTables(context.Background(), now, 0, time.UTC)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250101", "span_hot_20250101"}, missing)

	db.err = errors.New("db down")
	_, err = p.MissingTables(context.Background(), now, 0, nil)
	require.Error(t, err)
}

func TestExpiredTables(t *testing.T) {
	p, err := NewTablePlanner(TablePlannerConfig{})
	require.NoError(t, err)
	now := time.Date(2025, 5, 20, 10, 0, 0, 0, time.UTC)
	existing := []string{
		"log_hot_20250501", // 19 days before today: expired (cutoff is 20250505)
		"span_hot_20250501",
		"log_hot_20250504", // expired (before cutoff)
		"log_hot_20250505", // kept (cutoff day is inclusive)
		"log_hot_20250510",
		"span_hot_20250519",
		"service",          // not a day table
		"log_hot_2025050",  // wrong width
		"log_hot_20251301", // invalid date
		"log_hot_20250504", // duplicate
	}
	expired, err := p.ExpiredTables(context.Background(), now, 15, time.UTC, existing)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250501", "span_hot_20250501", "log_hot_20250504"}, expired)

	// hot_days = 0 means "everything before today" is expired.
	expired, err = p.ExpiredTables(context.Background(), now, 0, time.UTC, []string{"log_hot_20250519", "log_hot_20250520"})
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250519"}, expired)

	if _, err := p.ExpiredTables(context.Background(), now, -1, time.UTC, existing); err == nil {
		t.Fatal("negative hot days must be rejected")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.ExpiredTables(ctx, now, 15, time.UTC, existing); err == nil {
		t.Fatal("a cancelled context must be honoured")
	}
}

func TestDDLPlan(t *testing.T) {
	res := newFakePolicyResolver()
	res.set(domain.RetentionPolicy{HotDays: 5, ColdDays: 30, HotMinLevel: kernel.LevelWarn})
	p, err := NewTablePlanner(TablePlannerConfig{Dialect: "mysql", Policies: res, Location: time.UTC})
	require.NoError(t, err)
	now := time.Date(2025, 12, 30, 9, 0, 0, 0, time.UTC)

	plan, err := p.DDLPlan(context.Background(), now, 3, time.UTC)
	require.NoError(t, err)
	require.Equal(t, 3, plan.Days)
	require.Equal(t, "2025-12-30", plan.FromDate)
	require.Equal(t, "2026-01-01", plan.ToDate)
	// 3 days x 2 kinds of CREATE plus 2 expired days x 2 kinds of DROP.
	require.Len(t, plan.Items, 10)
	require.Len(t, plan.Statements, 10)

	require.Equal(t, "CREATE", plan.Items[0].Action)
	require.Equal(t, "log_hot", plan.Items[0].Kind)
	require.Equal(t, "log_hot_20251230", plan.Items[0].Table)
	require.Contains(t, plan.Items[0].SQL, "CREATE TABLE IF NOT EXISTS log_hot_20251230")
	require.Equal(t, "span_hot", plan.Items[1].Kind)
	require.Equal(t, "span_hot_20251230", plan.Items[1].Table)
	require.Equal(t, "log_hot_20251231", plan.Items[2].Table)
	require.Equal(t, "log_hot_20260101", plan.Items[4].Table)
	require.Equal(t, "span_hot_20260101", plan.Items[5].Table)

	require.Equal(t, "DROP", plan.Items[6].Action)
	require.Equal(t, "log_hot_20251224", plan.Items[6].Table, "today - hot_days - 1 (today-hot_days is still live)")
	require.Equal(t, "DROP TABLE IF EXISTS log_hot_20251224;", plan.Items[6].SQL)
	require.Equal(t, "log_hot_20251223", plan.Items[8].Table, "today - hot_days - 2")

	for i, sql := range plan.Statements {
		require.Equal(t, plan.Items[i].SQL, sql)
		require.NotEmpty(t, sql)
	}

	// Without a resolver the built-in hot_days (15) is used.
	p2, err := NewTablePlanner(TablePlannerConfig{})
	require.NoError(t, err)
	plan, err = p2.DDLPlan(context.Background(), now, 1, time.UTC)
	require.NoError(t, err)
	require.Equal(t, "log_hot_20251214", plan.Items[2].Table)
	require.Equal(t, "span_hot_20251214", plan.Items[3].Table)
	require.Equal(t, "log_hot_20251213", plan.Items[4].Table)

	for _, days := range []int{0, -1, MaxPlanDays + 1} {
		if _, err := p.DDLPlan(context.Background(), now, days, time.UTC); err == nil {
			t.Fatalf("days=%d must be rejected", days)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.DDLPlan(ctx, now, 1, time.UTC); err == nil {
		t.Fatal("a cancelled context must be honoured")
	}
}

func TestDDLPlanUsesBucketTimezone(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	p, err := NewTablePlanner(TablePlannerConfig{Location: shanghai})
	require.NoError(t, err)
	now := time.Date(2025, 1, 31, 20, 0, 0, 0, time.UTC) // 2025-02-01 04:00 in Shanghai
	plan, err := p.DDLPlan(context.Background(), now, 2, nil)
	require.NoError(t, err)
	require.Equal(t, "2025-02-01", plan.FromDate)
	require.Equal(t, "2025-02-02", plan.ToDate)
	require.Equal(t, "log_hot_20250201", plan.Items[0].Table)
	// An explicit UTC location overrides the configured bucket tz.
	plan, err = p.DDLPlan(context.Background(), now, 1, time.UTC)
	require.NoError(t, err)
	require.Equal(t, "2025-01-31", plan.FromDate)
}

func TestPlannerWatch(t *testing.T) {
	db := newFakeDayDB(
		"log_hot_20250101",
		"log_hot_20250102", "span_hot_20250102",
		"log_hot_20250103", "span_hot_20250103",
		"log_hot_20250104", "span_hot_20250104",
	)
	var mu sync.Mutex
	var calls [][]string
	p, err := NewTablePlanner(TablePlannerConfig{
		DB:            db,
		Clock:         kernel.NewFakeClock(time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)),
		WatchInterval: 10 * time.Millisecond,
		OnMissing: func(n int, tables []string) {
			mu.Lock()
			require.Equal(t, len(tables), n)
			calls = append(calls, tables)
			mu.Unlock()
		},
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { p.Watch(ctx); close(done) }()
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(calls) >= 2
	}, 3*time.Second, 5*time.Millisecond)
	cancel()
	<-done
	mu.Lock()
	first := append([]string(nil), calls[0]...)
	mu.Unlock()
	require.Equal(t, []string{"span_hot_20250101"}, first)

	// CheckOnce is the /readyz entry point.
	missing, err := p.CheckOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"span_hot_20250101"}, missing)
	require.Greater(t, db.callCount(), 1)
}

// TestDDLPlanPostgres checks that the plan is rendered in the configured
// dialect: PostgreSQL day tables keep their indexes as separate statements and
// identifiers in DROP statements are double-quoted. MySQL/GoldenDB keep the
// historical bare form (TestDDLPlan).
func TestDDLPlanPostgres(t *testing.T) {
	p, err := NewTablePlanner(TablePlannerConfig{Dialect: "postgres", Location: time.UTC})
	require.NoError(t, err)
	now := time.Date(2025, 12, 30, 9, 0, 0, 0, time.UTC)

	plan, err := p.DDLPlan(context.Background(), now, 1, time.UTC)
	require.NoError(t, err)
	require.Len(t, plan.Items, 6, "2 CREATE (log+span) + 2x2 DROP")

	create := plan.Items[0]
	require.Equal(t, "CREATE", create.Action)
	require.Contains(t, create.SQL, "CREATE TABLE IF NOT EXISTS log_hot_20251230")
	require.Contains(t, create.SQL, `trace_id       VARCHAR(32) COLLATE "C" NOT NULL DEFAULT ''`)
	require.Contains(t, create.SQL, "CREATE INDEX IF NOT EXISTS idx_log_hot_20251230_ts ON log_hot_20251230 (ts_us, id)")
	require.NotContains(t, create.SQL, "ENGINE=")
	require.NotContains(t, create.SQL, "TINYINT")

	// The default hot_days (15) puts the first dropped day at today-16.
	require.Equal(t, "DROP", plan.Items[2].Action)
	require.Equal(t, "log_hot_20251214", plan.Items[2].Table)
	require.Equal(t, `DROP TABLE IF EXISTS "log_hot_20251214";`, plan.Items[2].SQL)
	require.Equal(t, `DROP TABLE IF EXISTS "span_hot_20251214";`, plan.Items[3].SQL)
	for i, sql := range plan.Statements {
		require.Equal(t, plan.Items[i].SQL, sql)
	}
}
