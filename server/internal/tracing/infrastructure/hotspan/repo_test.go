package hotspan

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testRepo returns a Repository that is never used for I/O (it only renders SQL).
func testRepo(t *testing.T) *Repository {
	t.Helper()
	r, err := New(&sqldb.DB{DB: new(sql.DB), Dialect: sqldb.MySQL{}}, Options{Location: time.UTC})
	require.NoError(t, err)
	return r
}

func testRepoWithOptions(t *testing.T, opts Options) *Repository {
	t.Helper()
	if opts.Location == nil {
		opts.Location = time.UTC
	}
	r, err := New(&sqldb.DB{DB: new(sql.DB), Dialect: sqldb.MySQL{}}, opts)
	require.NoError(t, err)
	return r
}

const testTraceID = kernel.TraceID("4bf92f3577b34da6a3ce929d0e0e4736")

func TestNewValidatesOptions(t *testing.T) {
	t.Parallel()
	_, err := New(nil, Options{})
	require.Error(t, err)

	db := &sqldb.DB{DB: new(sql.DB), Dialect: sqldb.MySQL{}}
	_, err = New(db, Options{QueryConcurrency: -2})
	require.Error(t, err)

	r, err := New(db, Options{QueryConcurrency: 3})
	require.NoError(t, err)
	require.Equal(t, 3, r.concurrency)
	require.Equal(t, "span_hot_", r.router.Prefix())
}

func TestRootsWhereFilters(t *testing.T) {
	t.Parallel()
	status := tracingdomain.StatusError
	q := tracingdomain.SpanQuery{
		Range:         kernel.MustTimeRange(1000, 2000),
		Service:       "gateway",
		NamePrefix:    "POST 50%_off",
		Status:        &status,
		MinDurationUS: 500,
	}
	where, args := testRepo(t).rootsWhere([]string{"span_hot_20250101"}, q)
	require.Contains(t, where, "is_root = 1")
	require.Contains(t, where, "start_us >= ?")
	require.Contains(t, where, "start_us < ?")
	require.Contains(t, where, "service = ?")
	require.Contains(t, where, `name LIKE ? ESCAPE '!'`)
	require.Contains(t, where, "status = ?")
	require.Contains(t, where, "duration_us >= ?")
	require.Equal(t, []any{
		int64(1000), int64(2000), "gateway", `POST 50!%!_off%`,
		int64(tracingdomain.StatusError), int64(500),
	}, args)
}

func TestRootsWhereNoFilters(t *testing.T) {
	t.Parallel()
	where, args := testRepo(t).rootsWhere([]string{"span_hot_20250101"}, tracingdomain.SpanQuery{Range: kernel.MustTimeRange(1, 2)})
	require.Equal(t, "is_root = 1 AND start_us >= ? AND start_us < ?", where)
	require.Equal(t, []any{int64(1), int64(2)}, args)
}

func TestRootsWhereCursorStartDesc(t *testing.T) {
	t.Parallel()
	q := tracingdomain.SpanQuery{
		Range: kernel.MustTimeRange(1, 2),
		After: &tracingdomain.SpanPosition{StartUS: 1500, DurationUS: 9, TraceID: testTraceID},
	}
	where, args := testRepo(t).rootsWhere([]string{"span_hot_20250101"}, q)
	require.Contains(t, where, "(start_us < ? OR (start_us = ? AND trace_id < ?))")
	require.Equal(t, []any{int64(1), int64(2), int64(1500), int64(1500), string(testTraceID)}, args)
}

func TestRootsWhereCursorDurationDesc(t *testing.T) {
	t.Parallel()
	q := tracingdomain.SpanQuery{
		Range: kernel.MustTimeRange(1, 2),
		Sort:  tracingdomain.SortDurationDesc,
		After: &tracingdomain.SpanPosition{StartUS: 1500, DurationUS: 77, TraceID: testTraceID},
	}
	where, args := testRepo(t).rootsWhere([]string{"span_hot_20250101"}, q)
	require.Contains(t, where, "(duration_us < ? OR (duration_us = ? AND trace_id < ?))")
	require.Equal(t, []any{int64(1), int64(2), int64(77), int64(77), string(testTraceID)}, args)
}

func TestRootsWhereInvolvedServices(t *testing.T) {
	t.Parallel()
	q := tracingdomain.SpanQuery{
		Range:            kernel.MustTimeRange(1000, 2000),
		Service:          "gateway",
		InvolvedServices: []string{"inventory-svc", "pay-svc"},
	}
	tables := []string{"span_hot_20250101", "span_hot_20250102"}
	where, args := testRepo(t).rootsWhere(tables, q)
	// A semi-join over every candidate day table (a span of the trace may be
	// received on another day), each branch served by idx_svc_start.
	require.Contains(t, where,
		"trace_id IN (SELECT trace_id FROM `span_hot_20250101` "+
			"WHERE service IN (?, ?) AND start_us >= ? AND start_us < ? UNION ALL "+
			"SELECT trace_id FROM `span_hot_20250102` "+
			"WHERE service IN (?, ?) AND start_us >= ? AND start_us < ?)")
	require.Equal(t, []any{
		int64(1000), int64(2000), "gateway",
		"inventory-svc", "pay-svc", int64(1000), int64(2000),
		"inventory-svc", "pay-svc", int64(1000), int64(2000),
	}, args)

	// A single candidate table renders a plain IN subquery (no UNION).
	where, args = testRepo(t).rootsWhere([]string{"span_hot_20250101"}, q)
	require.NotContains(t, where, "UNION")
	require.Equal(t, []any{
		int64(1000), int64(2000), "gateway",
		"inventory-svc", "pay-svc", int64(1000), int64(2000),
	}, args)
}

func TestSummarizeSQL(t *testing.T) {
	t.Parallel()
	r := testRepo(t)
	ids := []kernel.TraceID{testTraceID, kernel.TraceID("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")}
	query, args := r.summarizeSQL("span_hot_20250101", ids, kernel.MustTimeRange(10, 20))
	require.Contains(t, query, "FROM `span_hot_20250101`")
	require.Contains(t, query, "WHERE trace_id IN (?,?) AND start_us >= ? AND start_us < ?")
	require.True(t, strings.HasSuffix(query, "GROUP BY trace_id, service"), query)
	require.Contains(t, query, "SUM(CASE WHEN status = ? THEN 1 ELSE 0 END)")
	require.Equal(t, []any{
		int64(tracingdomain.StatusError),
		string(testTraceID), "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		int64(10), int64(20),
	}, args)
}

func TestRootsSQLOrder(t *testing.T) {
	t.Parallel()
	r := testRepo(t)
	q := tracingdomain.SpanQuery{Range: kernel.MustTimeRange(1, 2), Limit: 7}
	query, args := r.rootsSQL("span_hot_20250101", []string{"span_hot_20250101"}, q, 8)
	require.Contains(t, query, "FROM `span_hot_20250101`")
	require.True(t, strings.HasSuffix(query, "ORDER BY start_us DESC, trace_id DESC LIMIT ?"), query)
	require.Equal(t, int64(8), args[len(args)-1])

	q.Sort = tracingdomain.SortDurationDesc
	query, _ = r.rootsSQL("span_hot_20250101", []string{"span_hot_20250101"}, q, 8)
	require.True(t, strings.HasSuffix(query, "ORDER BY duration_us DESC, trace_id DESC LIMIT ?"), query)
}

func TestByTraceSQL(t *testing.T) {
	t.Parallel()
	r := testRepo(t)
	query, args := r.byTraceSQL("span_hot_20250101", testTraceID, kernel.MustTimeRange(10, 20), r.byTraceLimit)
	require.Contains(t, query, "FROM `span_hot_20250101`")
	require.Contains(t, query, "WHERE trace_id = ? AND start_us >= ? AND start_us < ?")
	// R1-015: the trace detail is bounded by a LIMIT, one row above the cap so
	// truncation is detectable.
	require.True(t, strings.HasSuffix(query, "ORDER BY start_us ASC, span_id ASC LIMIT ?"), query)
	require.Equal(t, []any{string(testTraceID), int64(10), int64(20), int64(DefaultByTraceSpans + 1)}, args)

	// A negative option removes the LIMIT entirely.
	unlimited := testRepoWithOptions(t, Options{MaxByTraceSpans: -1})
	query, args = unlimited.byTraceSQL("span_hot_20250101", testTraceID, kernel.MustTimeRange(10, 20), unlimited.byTraceLimit)
	require.NotContains(t, query, "LIMIT")
	require.Len(t, args, 3)
}

func TestSpanArgs(t *testing.T) {
	t.Parallel()
	s := tracingdomain.Span{
		TraceID:       testTraceID,
		SpanID:        "00f067aa0ba902b7",
		ParentSpanID:  "",
		Service:       "gateway",
		Instance:      "pod-1",
		Name:          "GET /x",
		Kind:          tracingdomain.KindServer,
		StartUS:       100,
		DurationUS:    50,
		Status:        tracingdomain.StatusError,
		StatusMessage: "boom",
		Attrs:         map[string]any{"b": float64(2), "a": "x"},
		RecvUS:        120,
		Flags:         kernel.FlagTsSkewed,
	}
	args := spanArgs(&s)
	require.Len(t, args, len(spanHotColumns))
	require.Equal(t, string(testTraceID), args[0])
	require.Equal(t, string(s.SpanID), args[1])
	require.Equal(t, "", args[2])
	require.Equal(t, 1, args[3], "no parent means root")
	require.Equal(t, `{"a":"x","b":2}`, args[12])
	require.Equal(t, int64(120), args[13])
	require.Equal(t, int64(1), args[14])

	child := s
	child.ParentSpanID = "0011223344556677"
	child.Attrs = nil
	child.RecvUS = 0
	args = spanArgs(&child)
	require.Equal(t, 0, args[3])
	require.Nil(t, args[12])
	require.Equal(t, int64(100), args[13], "recv falls back to start_us")
}

func TestMergeByStart(t *testing.T) {
	t.Parallel()
	sp := func(start int64, id string) tracingdomain.Span {
		return tracingdomain.Span{StartUS: start, SpanID: kernel.SpanID(id)}
	}
	a := []tracingdomain.Span{sp(10, "0000000000000001"), sp(30, "0000000000000003")}
	b := []tracingdomain.Span{sp(20, "0000000000000002"), sp(30, "0000000000000003"), sp(40, "0000000000000004")}
	got := mergeByStart([][]tracingdomain.Span{a, b})
	require.Equal(t, []kernel.SpanID{
		"0000000000000001", "0000000000000002", "0000000000000003", "0000000000000004",
	}, spanIDs(got))
}

func TestMergeRootsStartDesc(t *testing.T) {
	t.Parallel()
	root := func(trace string, start, dur int64) tracingdomain.Span {
		return tracingdomain.Span{TraceID: kernel.TraceID(trace), StartUS: start, DurationUS: dur}
	}
	a := []tracingdomain.Span{root("00000000000000000000000000000001", 30, 1), root("00000000000000000000000000000002", 10, 1)}
	b := []tracingdomain.Span{root("00000000000000000000000000000003", 20, 1), root("00000000000000000000000000000002", 10, 1)}
	items, more := mergeRoots([][]tracingdomain.Span{a, b}, tracingdomain.SortStartDesc, 10)
	require.Equal(t, []kernel.TraceID{
		"00000000000000000000000000000001",
		"00000000000000000000000000000003",
		"00000000000000000000000000000002",
	}, traceIDs(items))
	require.False(t, more)
}

func TestMergeRootsDurationDescAndLimit(t *testing.T) {
	t.Parallel()
	root := func(trace string, start, dur int64) tracingdomain.Span {
		return tracingdomain.Span{TraceID: kernel.TraceID(trace), StartUS: start, DurationUS: dur}
	}
	a := []tracingdomain.Span{root("00000000000000000000000000000001", 30, 5), root("00000000000000000000000000000002", 10, 1)}
	b := []tracingdomain.Span{root("00000000000000000000000000000003", 20, 9)}
	items, more := mergeRoots([][]tracingdomain.Span{a, b}, tracingdomain.SortDurationDesc, 2)
	require.Equal(t, []kernel.TraceID{
		"00000000000000000000000000000003",
		"00000000000000000000000000000001",
	}, traceIDs(items))
	require.True(t, more)

	items, more = mergeRoots([][]tracingdomain.Span{a, b}, tracingdomain.SortDurationDesc, 3)
	require.Len(t, items, 3)
	require.False(t, more)
}

func TestMergeRootsTieOrderedByTraceIDDesc(t *testing.T) {
	t.Parallel()
	root := func(trace string) tracingdomain.Span {
		return tracingdomain.Span{TraceID: kernel.TraceID(trace), StartUS: 5, DurationUS: 5}
	}
	a := []tracingdomain.Span{root("00000000000000000000000000000001")}
	b := []tracingdomain.Span{root("00000000000000000000000000000009")}
	items, _ := mergeRoots([][]tracingdomain.Span{a, b}, tracingdomain.SortStartDesc, 10)
	require.Equal(t, []kernel.TraceID{
		"00000000000000000000000000000009",
		"00000000000000000000000000000001",
	}, traceIDs(items))
}

func spanIDs(spans []tracingdomain.Span) []kernel.SpanID {
	out := make([]kernel.SpanID, len(spans))
	for i := range spans {
		out[i] = spans[i].SpanID
	}
	return out
}

func traceIDs(spans []tracingdomain.Span) []kernel.TraceID {
	out := make([]kernel.TraceID, len(spans))
	for i := range spans {
		out[i] = spans[i].TraceID
	}
	return out
}

// HI-08: a configured positive cap must also query cap+1 rows, otherwise the
// truncation probe row is never requested and truncation is never detected.
func TestByTraceLimitProbesOneRowAboveConfiguredCap(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opts Options
		want int
	}{
		{"default", Options{}, DefaultByTraceSpans + 1},
		{"configured", Options{MaxByTraceSpans: 100}, 101},
		{"unlimited", Options{MaxByTraceSpans: -1}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := testRepoWithOptions(t, tc.opts)
			require.Equal(t, tc.want, r.byTraceLimit)
			query, args := r.byTraceSQL("span_hot_20250101", testTraceID, kernel.MustTimeRange(10, 20), r.byTraceLimit)
			if tc.want == 0 {
				require.NotContains(t, query, "LIMIT")
				return
			}
			require.True(t, strings.HasSuffix(query, "LIMIT ?"), query)
			require.Equal(t, int64(tc.want), args[len(args)-1], "the query must ask for cap+1 rows")
		})
	}
}
