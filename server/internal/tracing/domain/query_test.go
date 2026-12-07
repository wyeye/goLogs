package domain

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func testRange(t *testing.T) kernel.TimeRange {
	t.Helper()
	r, err := kernel.NewTimeRange(1_735_689_600_000_000, 1_735_693_200_000_000)
	require.NoError(t, err)
	return r
}

func TestSpanQueryValidate(t *testing.T) {
	t.Parallel()
	valid := SpanQuery{Range: testRange(t)}
	require.NoError(t, valid.Validate())
	require.Equal(t, DefaultSpanLimit, valid.WithDefaults().Limit)

	traceID := kernel.TraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	errStatus := StatusError

	cases := []struct {
		name   string
		mutate func(q *SpanQuery)
		want   error
	}{
		{"zero range", func(q *SpanQuery) { q.Range = kernel.TimeRange{} }, kernel.ErrTimeRangeRequired},
		{"negative limit", func(q *SpanQuery) { q.Limit = -1 }, ErrInvalidQuery},
		{"limit too large", func(q *SpanQuery) { q.Limit = MaxSpanLimit + 1 }, ErrInvalidQuery},
		{"limit max", func(q *SpanQuery) { q.Limit = MaxSpanLimit }, nil},
		{"bad sort", func(q *SpanQuery) { q.Sort = SpanSort(3) }, ErrInvalidQuery},
		{"duration sort", func(q *SpanQuery) { q.Sort = SortDurationDesc }, nil},
		{"negative min duration", func(q *SpanQuery) { q.MinDurationUS = -1 }, ErrInvalidQuery},
		{"status error", func(q *SpanQuery) { q.Status = &errStatus }, nil},
		{"involved services", func(q *SpanQuery) { q.InvolvedServices = []string{"a", "b"} }, nil},
		{"empty involved service", func(q *SpanQuery) { q.InvolvedServices = []string{""} }, ErrInvalidQuery},
		{"bad status", func(q *SpanQuery) { s := SpanStatus(9); q.Status = &s }, ErrInvalidQuery},
		{"cursor start", func(q *SpanQuery) {
			q.After = &SpanPosition{TraceID: traceID, StartUS: 5}
		}, nil},
		{"cursor duration", func(q *SpanQuery) {
			q.Sort = SortDurationDesc
			q.After = &SpanPosition{TraceID: traceID, DurationUS: 5}
		}, nil},
		{"cursor bad trace", func(q *SpanQuery) { q.After = &SpanPosition{StartUS: 5} }, ErrInvalidCursor},
		{"cursor negative", func(q *SpanQuery) {
			q.After = &SpanPosition{TraceID: traceID, StartUS: -5}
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

func TestSpanSortString(t *testing.T) {
	t.Parallel()
	require.Equal(t, "start_desc", SortStartDesc.String())
	require.Equal(t, "duration_desc", SortDurationDesc.String())
	require.True(t, SortStartDesc.Valid())
	require.False(t, SpanSort(5).Valid())
}

func TestSpanTableMissingError(t *testing.T) {
	t.Parallel()
	err := error(&TableMissingError{Table: "span_hot_20250101"})
	require.Contains(t, err.Error(), "span_hot_20250101")
	require.ErrorIs(t, err, ErrTableMissing)
	var tm *TableMissingError
	require.True(t, errors.As(err, &tm))
	require.Equal(t, "span_hot_20250101", tm.Table)
}
