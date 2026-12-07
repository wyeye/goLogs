package hotlog

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func shanghai(t *testing.T) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	return loc
}

func mustUS(t *testing.T, s string, loc *time.Location) int64 {
	t.Helper()
	ts, err := time.ParseInLocation("2006-01-02T15:04:05.000000", s, loc)
	require.NoError(t, err)
	return ts.UnixMicro()
}

func TestNewRouterValidation(t *testing.T) {
	t.Parallel()
	loc := time.UTC
	_, err := NewRouter(RouterConfig{})
	require.Error(t, err)

	_, err = NewRouter(RouterConfig{Prefix: "Log_Hot_"})
	require.Error(t, err)

	_, err = NewRouter(RouterConfig{Prefix: sqldb.PrefixLogHot, Location: loc, RetentionDays: -1})
	require.Error(t, err)

	_, err = NewRouter(RouterConfig{Prefix: sqldb.PrefixLogHot, Location: loc, MaxTables: -1})
	require.Error(t, err)

	r, err := NewRouter(RouterConfig{Prefix: sqldb.PrefixLogHot, Location: loc})
	require.NoError(t, err)
	require.Equal(t, sqldb.PrefixLogHot, r.Prefix())
	require.Equal(t, loc, r.Location())
}

func TestRouterDefaultLocation(t *testing.T) {
	r, err := NewRouter(RouterConfig{Prefix: sqldb.PrefixLogHot})
	require.NoError(t, err)
	require.Equal(t, "Asia/Shanghai", r.Location().String())
}

func TestRouterTableRoutesReceiveDay(t *testing.T) {
	t.Parallel()
	loc := shanghai(t)
	r, err := NewRouter(RouterConfig{Prefix: sqldb.PrefixLogHot, Location: loc})
	require.NoError(t, err)

	day := func(name string) int64 {
		return mustUS(t, name, loc)
	}
	require.Equal(t, "log_hot_20250101", r.Table(day("2025-01-01T00:00:00.000000")))
	require.Equal(t, "log_hot_20250101", r.Table(day("2025-01-01T23:59:59.999999")))
	require.Equal(t, "log_hot_20250102", r.Table(day("2025-01-02T00:00:00.000000")))
}

func TestRouterTablesWidensBySkew(t *testing.T) {
	t.Parallel()
	loc := shanghai(t)
	r, err := NewRouter(RouterConfig{Prefix: sqldb.PrefixLogHot, Location: loc})
	require.NoError(t, err)

	// A one-hour window at midday touches two days: +24h widening reaches into
	// the next day because events may be received up to 24h after they happened
	// (docs/storage.md §4.3: "typical 1h window spans 1~2 tables").
	from := mustUS(t, "2025-01-01T10:00:00.000000", loc)
	to := mustUS(t, "2025-01-01T11:00:00.000000", loc)
	tables, err := r.Tables(from, to)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250101", "log_hot_20250102"}, tables)

	// A window ending just after local midnight covers the next two days too
	// (events received after midnight may carry an event time a few minutes
	// before it, and events up to 24h later may be received on the next day).
	from = mustUS(t, "2025-01-01T23:00:00.000000", loc)
	to = mustUS(t, "2025-01-02T00:00:30.000000", loc)
	tables, err = r.Tables(from, to)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250101", "log_hot_20250102", "log_hot_20250103"}, tables)

	// from-5min crosses into the previous day.
	from = mustUS(t, "2025-01-02T00:03:00.000000", loc)
	to = mustUS(t, "2025-01-02T00:04:00.000000", loc)
	tables, err = r.Tables(from, to)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250101", "log_hot_20250102", "log_hot_20250103"}, tables)

	// to+24h crosses into the following day (event time up to 24h before receive).
	from = mustUS(t, "2025-01-01T00:00:00.000000", loc)
	to = mustUS(t, "2025-01-01T00:00:01.000000", loc)
	tables, err = r.Tables(from, to)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20241231", "log_hot_20250101", "log_hot_20250102"}, tables)
}

func TestRouterTablesEmptyWindow(t *testing.T) {
	t.Parallel()
	r, err := NewRouter(RouterConfig{Prefix: sqldb.PrefixLogHot, Location: time.UTC})
	require.NoError(t, err)
	tables, err := r.Tables(100, 100)
	require.NoError(t, err)
	require.Empty(t, tables)
	tables, err = r.Tables(200, 100)
	require.NoError(t, err)
	require.Empty(t, tables)
}

func TestRouterTablesMonthAndYearBoundaries(t *testing.T) {
	t.Parallel()
	loc := shanghai(t)
	r, err := NewRouter(RouterConfig{Prefix: sqldb.PrefixLogHot, Location: loc})
	require.NoError(t, err)

	// Month boundary: 2025-01-31 -> 2025-02-01 (+24h widening).
	from := mustUS(t, "2025-01-31T23:00:00.000000", loc)
	to := mustUS(t, "2025-01-31T23:59:00.000000", loc)
	tables, err := r.Tables(from, to)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250131", "log_hot_20250201"}, tables)

	// Year boundary: 2024-12-31 -> 2025-01-01.
	from = mustUS(t, "2024-12-31T23:00:00.000000", loc)
	to = mustUS(t, "2024-12-31T23:59:00.000000", loc)
	tables, err = r.Tables(from, to)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20241231", "log_hot_20250101"}, tables)

	// Leap day.
	from = mustUS(t, "2024-02-28T23:00:00.000000", loc)
	to = mustUS(t, "2024-02-28T23:59:00.000000", loc)
	tables, err = r.Tables(from, to)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20240228", "log_hot_20240229"}, tables)
}

func TestRouterTablesRespectsBucketTZ(t *testing.T) {
	t.Parallel()
	sh := shanghai(t)
	// 2025-01-01T20:00Z is 2025-01-02 04:00 in Shanghai but still 2025-01-01 in UTC.
	from := time.Date(2025, 1, 1, 20, 0, 0, 0, time.UTC).UnixMicro()
	to := from + int64(time.Hour/time.Microsecond)

	utcRouter, err := NewRouter(RouterConfig{Prefix: sqldb.PrefixSpanHot, Location: time.UTC})
	require.NoError(t, err)
	utcTables, err := utcRouter.Tables(from, to)
	require.NoError(t, err)
	require.Equal(t, []string{"span_hot_20250101", "span_hot_20250102"}, utcTables)

	shRouter, err := NewRouter(RouterConfig{Prefix: sqldb.PrefixSpanHot, Location: sh})
	require.NoError(t, err)
	shTables, err := shRouter.Tables(from, to)
	require.NoError(t, err)
	// to+24h = 2025-01-02T21:00Z = 2025-01-03 05:00 in Shanghai.
	require.Equal(t, []string{"span_hot_20250102", "span_hot_20250103"}, shTables)
}

func TestRouterTablesRetentionClamp(t *testing.T) {
	t.Parallel()
	loc := time.UTC
	now := time.Date(2025, 5, 20, 12, 0, 0, 0, loc)
	clock := kernel.NewFakeClock(now)
	r, err := NewRouter(RouterConfig{
		Prefix:        sqldb.PrefixLogHot,
		Location:      loc,
		RetentionDays: 3,
		Clock:         clock,
	})
	require.NoError(t, err)

	// Window well before the retention floor: nothing to query.
	old, _ := kernel.NewTimeRange(
		time.Date(2025, 5, 1, 0, 0, 0, 0, loc).UnixMicro(),
		time.Date(2025, 5, 2, 0, 0, 0, 0, loc).UnixMicro(),
	)
	tables, err := r.Tables(old.FromUS(), old.ToUS())
	require.NoError(t, err)
	require.Empty(t, tables)

	// Window straddling the floor: clamped to the floor day (2025-05-17).
	from := time.Date(2025, 5, 10, 0, 0, 0, 0, loc).UnixMicro()
	to := time.Date(2025, 5, 18, 0, 0, 0, 0, loc).UnixMicro()
	tables, err = r.Tables(from, to)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250517", "log_hot_20250518"}, tables)

	// A recent window inside the retention period is not clamped below.
	from = time.Date(2025, 5, 20, 0, 0, 0, 0, loc).UnixMicro()
	to = time.Date(2025, 5, 20, 1, 0, 0, 0, loc).UnixMicro()
	tables, err = r.Tables(from, to)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250519", "log_hot_20250520", "log_hot_20250521"}, tables)
}

func TestRouterMaxTables(t *testing.T) {
	t.Parallel()
	loc := time.UTC
	r, err := NewRouter(RouterConfig{Prefix: sqldb.PrefixLogHot, Location: loc, MaxTables: 2})
	require.NoError(t, err)
	from := time.Date(2025, 1, 1, 0, 0, 0, 0, loc).UnixMicro()
	to := time.Date(2025, 1, 10, 0, 0, 0, 0, loc).UnixMicro()
	_, err = r.Tables(from, to)
	require.ErrorIs(t, err, ErrTooManyTables)
}

func TestRouterDayStart(t *testing.T) {
	t.Parallel()
	loc := shanghai(t)
	r, err := NewRouter(RouterConfig{Prefix: sqldb.PrefixLogHot, Location: loc})
	require.NoError(t, err)
	tm := time.Date(2025, 3, 9, 15, 30, 0, 0, loc)
	require.Equal(t, time.Date(2025, 3, 9, 0, 0, 0, 0, loc), r.DayStart(tm))
}

// TestRouterTablesFullDayCount checks a 7-day window yields the documented
// "about 8 tables" (docs/storage.md §4.3).
func TestRouterTablesFullDayCount(t *testing.T) {
	t.Parallel()
	loc := time.UTC
	r, err := NewRouter(RouterConfig{Prefix: sqldb.PrefixLogHot, Location: loc})
	require.NoError(t, err)
	from := time.Date(2025, 1, 1, 0, 0, 0, 0, loc).UnixMicro()
	to := time.Date(2025, 1, 8, 0, 0, 0, 0, loc).UnixMicro()
	tables, err := r.Tables(from, to)
	require.NoError(t, err)
	require.Len(t, tables, 9)
	require.Equal(t, "log_hot_20241231", tables[0])
	require.Equal(t, "log_hot_20250108", tables[8])
}
