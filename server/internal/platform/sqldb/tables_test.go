package sqldb

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func mustLoad(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	require.NoError(t, err)
	return loc
}

func TestDayTableName(t *testing.T) {
	t.Parallel()
	shanghai := mustLoad(t, "Asia/Shanghai")

	cases := []struct {
		name   string
		prefix string
		day    time.Time
		loc    *time.Location
		want   string
	}{
		{
			name:   "shanghai late UTC evening is next day",
			prefix: PrefixLogHot,
			day:    time.Date(2024, 12, 31, 16, 30, 0, 0, time.UTC),
			loc:    shanghai,
			want:   "log_hot_20250101",
		},
		{
			name:   "same instant in UTC",
			prefix: PrefixLogHot,
			day:    time.Date(2024, 12, 31, 16, 30, 0, 0, time.UTC),
			loc:    time.UTC,
			want:   "log_hot_20241231",
		},
		{
			name:   "nil location means UTC",
			prefix: PrefixSpanHot,
			day:    time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
			loc:    nil,
			want:   "span_hot_20250101",
		},
		{
			name:   "shanghai local midnight",
			prefix: PrefixSpanHot,
			day:    time.Date(2025, 3, 9, 0, 0, 0, 0, shanghai),
			loc:    shanghai,
			want:   "span_hot_20250309",
		},
		{
			name:   "year boundary",
			prefix: PrefixLogHot,
			day:    time.Date(2025, 1, 1, 23, 59, 59, 999999999, shanghai),
			loc:    shanghai,
			want:   "log_hot_20250101",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, c.want, DayTableName(c.prefix, c.day, c.loc))
		})
	}
}

func TestDayTables(t *testing.T) {
	t.Parallel()
	shanghai := mustLoad(t, "Asia/Shanghai")

	cases := []struct {
		name string
		from time.Time
		to   time.Time
		loc  *time.Location
		want []string
	}{
		{
			name: "single day",
			from: time.Date(2025, 1, 1, 10, 0, 0, 0, shanghai),
			to:   time.Date(2025, 1, 1, 11, 0, 0, 0, shanghai),
			loc:  shanghai,
			want: []string{"log_hot_20250101"},
		},
		{
			name: "end at local midnight is exclusive",
			from: time.Date(2025, 1, 30, 0, 0, 0, 0, shanghai),
			to:   time.Date(2025, 2, 2, 0, 0, 0, 0, shanghai),
			loc:  shanghai,
			want: []string{"log_hot_20250130", "log_hot_20250131", "log_hot_20250201"},
		},
		{
			name: "crosses month and year",
			from: time.Date(2024, 12, 30, 12, 0, 0, 0, time.UTC),
			to:   time.Date(2025, 1, 2, 12, 0, 0, 0, time.UTC),
			loc:  time.UTC,
			want: []string{"log_hot_20241230", "log_hot_20241231", "log_hot_20250101", "log_hot_20250102"},
		},
		{
			name: "sub-second window touching two days",
			from: time.Date(2025, 1, 1, 23, 59, 59, 999999999, time.UTC),
			to:   time.Date(2025, 1, 2, 0, 0, 0, 2, time.UTC),
			loc:  time.UTC,
			want: []string{"log_hot_20250101", "log_hot_20250102"},
		},
		{
			name: "shanghai window touching three UTC days",
			from: time.Date(2025, 6, 1, 15, 0, 0, 0, time.UTC), // 2025-06-01 23:00 +08
			to:   time.Date(2025, 6, 3, 17, 0, 0, 0, time.UTC), // 2025-06-04 01:00 +08
			loc:  shanghai,
			want: []string{"log_hot_20250601", "log_hot_20250602", "log_hot_20250603", "log_hot_20250604"},
		},
		{
			name: "empty window",
			from: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
			to:   time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
			loc:  time.UTC,
			want: nil,
		},
		{
			name: "inverted window",
			from: time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC),
			to:   time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
			loc:  time.UTC,
			want: nil,
		},
		{
			name: "nil location means UTC",
			from: time.Date(2025, 2, 28, 23, 0, 0, 0, time.UTC),
			to:   time.Date(2025, 3, 1, 1, 0, 0, 0, time.UTC),
			loc:  nil,
			want: []string{"log_hot_20250228", "log_hot_20250301"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got := DayTables(PrefixLogHot, c.from, c.to, c.loc)
			require.Equal(t, c.want, got)
		})
	}
}

func TestDayTablesRetentionWindow(t *testing.T) {
	t.Parallel()
	// A 7d event-time window widened by the collector's correction (24h back) is
	// at most 9 receive-time day tables (docs/storage.md §4.3).
	shanghai := mustLoad(t, "Asia/Shanghai")
	from := time.Date(2025, 5, 1, 0, 0, 0, 0, shanghai)
	to := from.AddDate(0, 0, 7)
	tables := DayTables(PrefixLogHot, from.Add(-24*time.Hour), to.Add(5*time.Minute), shanghai)
	require.Len(t, tables, 9)
	require.Equal(t, "log_hot_20250430", tables[0])
	require.Equal(t, "log_hot_20250508", tables[8])
}

func TestParseDayTable(t *testing.T) {
	t.Parallel()
	day, ok := ParseDayTable(PrefixLogHot, "log_hot_20250101")
	require.True(t, ok)
	require.Equal(t, time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), day)

	day, ok = ParseDayTable(PrefixSpanHot, "span_hot_20240229") // leap day
	require.True(t, ok)
	require.Equal(t, time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC), day)

	cases := []string{
		"",
		"log_hot_",
		"log_hot_2025010",
		"log_hot_202501011",
		"log_hot_2025-01-01",
		"log_hot_20250100",
		"log_hot_20250230",
		"log_hot_2025O101",
		"log_hot_2025010a",
		"span_hot_20250101",
		"log_hot20250101",
		"log_hot_20250101_extra",
		"LOG_HOT_20250101",
	}
	for _, name := range cases {
		_, ok := ParseDayTable(PrefixLogHot, name)
		require.False(t, ok, "name %q", name)
	}
}

func TestDayTableKind(t *testing.T) {
	t.Parallel()
	require.Equal(t, PrefixLogHot, KindLog.Prefix())
	require.Equal(t, PrefixSpanHot, KindSpan.Prefix())
	require.Equal(t, PrefixSpanHot, DayTableKind(" SPaN ").Prefix())
	require.Equal(t, "", DayTableKind("metrics").Prefix())
	require.Equal(t, []DayTableKind{KindLog, KindSpan}, DayTableKinds())
}

func TestPlaceholders(t *testing.T) {
	t.Parallel()
	require.Equal(t, "", Placeholders(0))
	require.Equal(t, "", Placeholders(-3))
	require.Equal(t, "?", Placeholders(1))
	require.Equal(t, "?,?,?", Placeholders(3))
	require.Equal(t, "", InPlaceholders(0))
	require.Equal(t, "(?)", InPlaceholders(1))
	require.Equal(t, "(?,?,?)", InPlaceholders(3))
}
