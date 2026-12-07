package domain

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

func testRange(t *testing.T) kernel.TimeRange {
	t.Helper()
	r, err := kernel.NewTimeRange(1_735_689_600_000_000, 1_735_693_200_000_000)
	require.NoError(t, err)
	return r
}

func TestLogQueryValidate(t *testing.T) {
	t.Parallel()
	valid := LogQuery{Range: testRange(t)}
	require.NoError(t, valid.Validate())

	require.NoError(t, valid.WithDefaults().Validate())
	require.Equal(t, DefaultLogLimit, valid.WithDefaults().Limit)
	custom := valid
	custom.Limit = 7
	require.Equal(t, 7, custom.WithDefaults().Limit)

	traceID := kernel.TraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID := kernel.SpanID("00f067aa0ba902b7")

	cases := []struct {
		name   string
		mutate func(q *LogQuery)
		want   error
	}{
		{"zero range", func(q *LogQuery) { q.Range = kernel.TimeRange{} }, kernel.ErrTimeRangeRequired},
		{"negative limit", func(q *LogQuery) { q.Limit = -1 }, ErrInvalidQuery},
		{"limit too large", func(q *LogQuery) { q.Limit = MaxLogLimit + 1 }, ErrInvalidQuery},
		{"max limit ok", func(q *LogQuery) { q.Limit = MaxLogLimit }, nil},
		{"bad level", func(q *LogQuery) { q.LevelMin = 15 }, ErrInvalidQuery},
		{"debug level", func(q *LogQuery) { q.LevelMin = kernel.LevelDebug }, nil},
		{"zero level", func(q *LogQuery) { q.LevelMin = 0 }, nil},
		{"fatal level", func(q *LogQuery) { q.LevelMin = kernel.LevelFatal }, nil},
		{"span without trace", func(q *LogQuery) { q.SpanID = spanID }, ErrInvalidQuery},
		{"span with trace", func(q *LogQuery) { q.TraceID = traceID; q.SpanID = spanID }, nil},
		{"malformed trace", func(q *LogQuery) { q.TraceID = "xyz" }, ErrInvalidQuery},
		{"malformed span", func(q *LogQuery) { q.TraceID = traceID; q.SpanID = "xyz" }, ErrInvalidQuery},
		{"too many services", func(q *LogQuery) {
			q.Services = []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"}
		}, ErrInvalidQuery},
		{"max services", func(q *LogQuery) {
			q.Services = []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
		}, nil},
		{"empty service", func(q *LogQuery) { q.Services = []string{""} }, ErrInvalidQuery},
		{"bad order", func(q *LogQuery) { q.Order = Order(9) }, ErrInvalidQuery},
		{"asc order", func(q *LogQuery) { q.Order = OrderAsc }, nil},
		{"cursor", func(q *LogQuery) { q.After = &LogPosition{TsUS: 10, ID: kernel.RecordID(42)} }, nil},
		{"cursor zero id", func(q *LogQuery) { q.After = &LogPosition{TsUS: 10} }, ErrInvalidCursor},
		{"cursor negative ts", func(q *LogQuery) {
			q.After = &LogPosition{TsUS: -1, ID: kernel.RecordID(42)}
		}, ErrInvalidCursor},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := valid
			tc.mutate(&q)
			err := q.Validate()
			if tc.want == nil {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestLogQueryKeywordsDoNotAffectValidation(t *testing.T) {
	t.Parallel()
	kq, err := textindex.ParseKeywords("timeout -debug")
	require.NoError(t, err)
	q := LogQuery{Range: testRange(t), Keywords: kq}
	require.NoError(t, q.Validate())
}

func TestOrderString(t *testing.T) {
	t.Parallel()
	require.Equal(t, "desc", OrderDesc.String())
	require.Equal(t, "asc", OrderAsc.String())
	require.True(t, OrderDesc.Valid())
	require.False(t, Order(7).Valid())
	require.Equal(t, "Order(7)", Order(7).String())
}

func TestTableMissingError(t *testing.T) {
	t.Parallel()
	err := error(&TableMissingError{Table: "log_hot_20250101"})
	require.Contains(t, err.Error(), "log_hot_20250101")
	require.ErrorIs(t, err, ErrTableMissing)
	var tm *TableMissingError
	require.True(t, errors.As(err, &tm))
	require.Equal(t, "log_hot_20250101", tm.Table)
}
