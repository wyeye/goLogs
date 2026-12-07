package hotlog

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// testRepo returns a Repository that is never used for I/O (it only renders SQL).
func testRepo(t *testing.T) *Repository {
	t.Helper()
	r, err := New(&sqldb.DB{DB: new(sql.DB), Dialect: sqldb.MySQL{}}, Options{Location: time.UTC})
	require.NoError(t, err)
	return r
}

func mustKeywords(t *testing.T, q string) *textindex.KeywordQuery {
	t.Helper()
	kq, err := textindex.ParseKeywords(q)
	require.NoError(t, err)
	return kq
}

func TestNewValidatesOptions(t *testing.T) {
	t.Parallel()
	_, err := New(nil, Options{})
	require.Error(t, err)

	db := &sqldb.DB{DB: new(sql.DB), Dialect: sqldb.MySQL{}}
	_, err = New(db, Options{QueryConcurrency: -1})
	require.Error(t, err)

	r, err := New(db, Options{QueryConcurrency: 2})
	require.NoError(t, err)
	require.Equal(t, 2, r.concurrency)
	require.Equal(t, DefaultQueryConcurrency, testRepo(t).concurrency)
}

func TestLogWhereBaseAndFilters(t *testing.T) {
	t.Parallel()
	rng := kernel.MustTimeRange(1000, 2000)
	q := domain.LogQuery{
		Range:    rng,
		Services: []string{"svc-a", "svc-b"},
		Instance: "pod-1",
		LevelMin: kernel.LevelWarn,
		TraceID:  "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:   "00f067aa0ba902b7",
	}
	where, args := logWhere(q, nil)
	require.Contains(t, where, "ts_us >= ?")
	require.Contains(t, where, "ts_us < ?")
	require.Contains(t, where, "service IN (?,?)")
	require.Contains(t, where, "instance = ?")
	require.Contains(t, where, "level >= ?")
	require.Contains(t, where, "trace_id = ?")
	require.Contains(t, where, "span_id = ?")
	require.NotContains(t, where, "LIKE")
	require.NotContains(t, where, "ts_us < ? OR") // no cursor
	require.Equal(t, []any{
		int64(1000), int64(2000),
		"svc-a", "svc-b", "pod-1", int64(kernel.LevelWarn),
		"4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7",
	}, args)
}

func TestLogWhereOmitsEmptyFilters(t *testing.T) {
	t.Parallel()
	where, args := logWhere(domain.LogQuery{Range: kernel.MustTimeRange(1, 2)}, nil)
	require.Equal(t, "ts_us >= ? AND ts_us < ?", where)
	require.Equal(t, []any{int64(1), int64(2)}, args)
}

func TestLogWhereCursorDesc(t *testing.T) {
	t.Parallel()
	q := domain.LogQuery{Range: kernel.MustTimeRange(1, 2), Order: domain.OrderDesc}
	where, args := logWhere(q, &domain.LogPosition{TsUS: 1500, ID: 42})
	require.Equal(t, "ts_us >= ? AND ts_us < ? AND (ts_us < ? OR (ts_us = ? AND id < ?))", where)
	require.Equal(t, []any{int64(1), int64(2), int64(1500), int64(1500), int64(42)}, args)
}

func TestLogWhereCursorAsc(t *testing.T) {
	t.Parallel()
	q := domain.LogQuery{Range: kernel.MustTimeRange(1, 2), Order: domain.OrderAsc}
	where, args := logWhere(q, &domain.LogPosition{TsUS: 1500, ID: 42})
	require.Equal(t, "ts_us >= ? AND ts_us < ? AND (ts_us > ? OR (ts_us = ? AND id > ?))", where)
	require.Equal(t, []any{int64(1), int64(2), int64(1500), int64(1500), int64(42)}, args)
}

// TestPageSQLHasNoTextPredicate documents the R1-017 change: the keyword match is
// the tokenizer post-filter, so the SQL page stays a plain index-ordered LIMIT
// (a LIKE pre-filter would force the server to scan the whole range).
func TestPageSQLHasNoTextPredicate(t *testing.T) {
	t.Parallel()
	r := testRepo(t)
	q := domain.LogQuery{
		Range:    kernel.MustTimeRange(1, 2),
		Keywords: mustKeywords(t, "timeout"),
		Limit:    7,
	}
	query, args := r.pageSQL("log_hot_20250101", q, nil, 8, false)
	require.NotContains(t, query, "LIKE")
	require.NotContains(t, query, "LOWER(")
	require.True(t, strings.HasSuffix(query, "ORDER BY ts_us DESC, id DESC LIMIT ?"), query)
	require.Equal(t, []any{int64(1), int64(2), int64(8)}, args)
}

// fakePages installs a page fetcher that serves a day table of total non-matching
// rows in keyset pages. It returns the number of calls and the number of rows the
// scan asked the table for.
func fakePages(r *Repository, total int) (calls, served *int) {
	calls, served = new(int), new(int)
	left := total
	r.fetchPage = func(_ context.Context, _ string, _ domain.LogQuery, after *domain.LogPosition, n int) ([]domain.LogRecord, *domain.LogPosition, int, error) {
		*calls++
		if left == 0 {
			return nil, nil, 0, nil // the range is exhausted
		}
		got := n
		if got > left {
			got = left
		}
		left -= got
		*served += got
		ts := int64(1_000_000)
		if after != nil {
			ts = after.TsUS - 1
		}
		return nil, &domain.LogPosition{TsUS: ts, ID: kernel.RecordID(ts)}, got, nil
	}
	return calls, served
}

func keywordQuery(t *testing.T, limit int, q string) domain.LogQuery {
	t.Helper()
	return domain.LogQuery{
		Range:    kernel.MustTimeRange(1, 2),
		Keywords: mustKeywords(t, q),
		Limit:    limit,
	}
}

// TestKeywordScanStopsAtRowBudget is the R1-017 regression test: a keyword query
// whose terms match nothing must stop after max_scanned_rows instead of scanning
// the whole day table, and the result must report the truncation.
func TestKeywordScanStopsAtRowBudget(t *testing.T) {
	t.Parallel()
	var tables []string
	r := &Repository{maxKeywordScanRows: 10, onScanTruncated: func(table string) { tables = append(tables, table) }}
	calls, served := fakePages(r, 1_000_000)

	res, err := r.fetchTable(context.Background(), "log_hot_20250101", keywordQuery(t, 100, "rare-token"))
	require.NoError(t, err)
	require.True(t, res.truncated)
	require.False(t, res.complete, "a truncated table may have more")
	require.Empty(t, res.recs)
	require.Equal(t, 10, *served, "the scan must stop at the row budget")
	require.Equal(t, 1, *calls)
	require.Equal(t, []string{"log_hot_20250101"}, tables)
}

// TestKeywordScanWithoutBudgetReadsToTheEnd proves the budget is an additive
// guard: without it the scan still stops when the table range is exhausted.
func TestKeywordScanWithoutBudgetReadsToTheEnd(t *testing.T) {
	t.Parallel()
	r := &Repository{maxKeywordScanRows: 0}
	calls, served := fakePages(r, 100)
	res, err := r.fetchTable(context.Background(), "log_hot_20250101", keywordQuery(t, 10, "rare-token"))
	require.NoError(t, err)
	require.False(t, res.truncated)
	require.True(t, res.complete)
	require.Equal(t, 100, *served)
	require.Equal(t, 4, *calls, "100 rows in pages of limit*factor (30)")
}

// TestKeywordScanExhaustedTable: when the table runs out inside the budget the
// scan is complete and not truncated.
func TestKeywordScanExhaustedTable(t *testing.T) {
	t.Parallel()
	r := &Repository{maxKeywordScanRows: 1000}
	left := 1
	r.fetchPage = func(_ context.Context, _ string, _ domain.LogQuery, _ *domain.LogPosition, n int) ([]domain.LogRecord, *domain.LogPosition, int, error) {
		if left == 0 {
			return nil, nil, 0, nil
		}
		left--
		return nil, &domain.LogPosition{TsUS: 2, ID: 5}, 1, nil
	}
	res, err := r.fetchTable(context.Background(), "log_hot_20250101", keywordQuery(t, 10, "rare-token"))
	require.NoError(t, err)
	require.True(t, res.complete)
	require.False(t, res.truncated)
}

func TestPageSQL(t *testing.T) {
	t.Parallel()
	r := testRepo(t)
	q := domain.LogQuery{
		Range: kernel.MustTimeRange(1, 2),
		Order: domain.OrderDesc,
		Limit: 7,
	}
	query, args := r.pageSQL("log_hot_20250101", q, nil, 8, false)
	require.Contains(t, query, "SELECT `id`, `ts_us`")
	require.Contains(t, query, "FROM `log_hot_20250101`")
	require.Contains(t, query, "WHERE ts_us >= ? AND ts_us < ?")
	require.True(t, strings.HasSuffix(query, "ORDER BY ts_us DESC, id DESC LIMIT ?"), query)
	require.Equal(t, int64(8), args[len(args)-1])

	asc := q
	asc.Order = domain.OrderAsc
	query, _ = r.pageSQL("log_hot_20250101", asc, nil, 8, false)
	require.Contains(t, query, "ORDER BY ts_us ASC, id ASC")
}

func TestMergeLogsDesc(t *testing.T) {
	t.Parallel()
	rec := func(ts int64, id int64) domain.LogRecord {
		return domain.LogRecord{TsUS: ts, ID: kernel.RecordID(id)}
	}
	a := []domain.LogRecord{rec(30, 300), rec(20, 200), rec(10, 100)}
	b := []domain.LogRecord{rec(25, 250), rec(20, 200), rec(5, 50)}
	items, more := mergeLogs([][]domain.LogRecord{a, b}, domain.OrderDesc, 100)
	require.Equal(t, []kernel.RecordID{300, 250, 200, 100, 50}, ids(items))
	require.False(t, more)
}

func TestMergeLogsAsc(t *testing.T) {
	t.Parallel()
	rec := func(ts int64, id int64) domain.LogRecord {
		return domain.LogRecord{TsUS: ts, ID: kernel.RecordID(id)}
	}
	a := []domain.LogRecord{rec(10, 100), rec(20, 200), rec(30, 300)}
	b := []domain.LogRecord{rec(5, 50), rec(20, 200), rec(25, 250)}
	items, more := mergeLogs([][]domain.LogRecord{a, b}, domain.OrderAsc, 100)
	require.Equal(t, []kernel.RecordID{50, 100, 200, 250, 300}, ids(items))
	require.False(t, more)
}

func TestMergeLogsTieOnID(t *testing.T) {
	t.Parallel()
	// Same ts, different ids: order by id desc.
	rec := func(ts, id int64) domain.LogRecord { return domain.LogRecord{TsUS: ts, ID: kernel.RecordID(id)} }
	a := []domain.LogRecord{rec(10, 300), rec(10, 100)}
	b := []domain.LogRecord{rec(10, 200)}
	items, _ := mergeLogs([][]domain.LogRecord{a, b}, domain.OrderDesc, 10)
	require.Equal(t, []kernel.RecordID{300, 200, 100}, ids(items))
}

func TestMergeLogsLimitAndHasMore(t *testing.T) {
	t.Parallel()
	rec := func(id int64) domain.LogRecord { return domain.LogRecord{TsUS: 10, ID: kernel.RecordID(id)} }
	stream := []domain.LogRecord{rec(5), rec(4), rec(3), rec(2), rec(1)}
	items, more := mergeLogs([][]domain.LogRecord{stream}, domain.OrderDesc, 3)
	require.Equal(t, []kernel.RecordID{5, 4, 3}, ids(items))
	require.True(t, more)

	items, more = mergeLogs([][]domain.LogRecord{stream[:3]}, domain.OrderDesc, 3)
	require.Len(t, items, 3)
	require.False(t, more)
}

func TestMergeLogsEmpty(t *testing.T) {
	t.Parallel()
	items, more := mergeLogs(nil, domain.OrderDesc, 10)
	require.Empty(t, items)
	require.False(t, more)
}

func ids(recs []domain.LogRecord) []kernel.RecordID {
	out := make([]kernel.RecordID, len(recs))
	for i := range recs {
		out[i] = recs[i].ID
	}
	return out
}

func TestLogArgs(t *testing.T) {
	t.Parallel()
	rec := domain.LogRecord{
		ID:       kernel.RecordID(123),
		TsUS:     11,
		RecvUS:   22,
		Level:    kernel.LevelError,
		Service:  "svc",
		Instance: "pod",
		TraceID:  "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:   "00f067aa0ba902b7",
		Logger:   "lg",
		Thread:   "th",
		Caller:   "c.go:1",
		Msg:      "boom",
		Fields:   map[string]any{"b": float64(2), "a": "x"},
		Error:    &domain.ErrorInfo{Type: "E", Message: "m", Stack: "s"},
		Flags:    kernel.FlagTsSkewed | kernel.FlagTruncated,
	}
	args := logArgs(&rec)
	require.Len(t, args, len(logHotColumns))
	require.Equal(t, int64(123), args[0])
	require.Equal(t, int64(11), args[1])
	require.Equal(t, int64(22), args[2])
	require.Equal(t, int64(kernel.LevelError), args[3])
	require.Equal(t, `{"a":"x","b":2}`, args[12])
	require.Equal(t, "E", args[13])
	require.Equal(t, "m", args[14])
	require.Equal(t, "s", args[15])
	require.Equal(t, int64(3), args[16])

	empty := domain.LogRecord{TsUS: 5}
	args = logArgs(&empty)
	require.Equal(t, int64(5), args[2], "recv falls back to ts_us when neither recv_us nor id is set")
	require.Nil(t, args[12], "fields is NULL without fields")
	require.Equal(t, "", args[13], "error_type is NOT NULL")
	require.Nil(t, args[14])
	require.Nil(t, args[15])
}

func TestReceiveUSPrefersRecvThenIDThenTs(t *testing.T) {
	t.Parallel()
	require.Equal(t, int64(30), receiveUS(&domain.LogRecord{RecvUS: 30, TsUS: 10}))
	// A record without recv_us but with a valid id routes by the id's receive ms.
	id := kernel.RecordID((1_735_689_601_000 - kernel.SnowflakeEpochMS) << 22)
	require.Equal(t, id.Time().UnixMicro(), receiveUS(&domain.LogRecord{ID: id, TsUS: 10}))
	require.Equal(t, int64(10), receiveUS(&domain.LogRecord{TsUS: 10}))
}

func TestSearchTexts(t *testing.T) {
	t.Parallel()
	rec := domain.LogRecord{Msg: "m"}
	require.Equal(t, []string{"m"}, searchTexts(&rec))
	rec.Error = &domain.ErrorInfo{Type: "T", Message: "E"}
	require.Equal(t, []string{"m", "T", "E"}, searchTexts(&rec))
}

func TestGetByIDRejectsInvalidID(t *testing.T) {
	t.Parallel()
	rec, err := testRepo(t).GetByID(nil, 0) //nolint:staticcheck // nil ctx is rejected before any DB use
	require.Nil(t, rec)
	require.Error(t, err)
}

// TestKeywordRoundBudgetIsNotReportedComplete: when the per-table round budget is
// spent while the table still has rows, the result must not claim completeness
// just because fewer than limit+1 matches were collected (that silently dropped
// every later match of the table).
func TestKeywordRoundBudgetIsNotReportedComplete(t *testing.T) {
	t.Parallel()
	r := &Repository{maxKeywordScanRows: 0}
	next := int64(1_000_000)
	r.fetchPage = func(_ context.Context, _ string, _ domain.LogQuery, _ *domain.LogPosition, n int) ([]domain.LogRecord, *domain.LogPosition, int, error) {
		next -= 1000
		rec := domain.LogRecord{ID: kernel.RecordID(next), TsUS: next, Msg: "connection timeout while dialing"}
		// A full page (scanned == n) with exactly one match: the table goes on.
		return []domain.LogRecord{rec}, &domain.LogPosition{TsUS: next, ID: kernel.RecordID(next)}, n, nil
	}
	res, err := r.fetchTable(context.Background(), "log_hot_20250101", keywordQuery(t, 100, "timeout"))
	require.NoError(t, err)
	require.Len(t, res.recs, keywordFetchRounds, "one match per round")
	require.False(t, res.complete, "the table was not scanned to its end")
}

// K-03: when a keyword scan stops at its row budget in one day table, rows of
// the other tables that lie beyond that table's scan frontier must be withheld
// (a hit of the unscanned part could sort before them) and the page must say
// where to resume, even when it has no item at all.
func TestKeywordScanResumesAfterTheFrontier(t *testing.T) {
	t.Parallel()
	r := testRepo(t)
	r.maxKeywordScanRows = 10
	today := time.Now().UTC().Truncate(24 * time.Hour)
	yesterday := today.Add(-24 * time.Hour)
	todayTable := "log_hot_" + today.Format("20060102")

	frontierTS := today.Add(6 * time.Hour).UnixMicro()
	older := func(id int64, ts int64) domain.LogRecord {
		return domain.LogRecord{ID: kernel.RecordID(id), TsUS: ts, RecvUS: ts, Msg: "timeout in handler", Service: "svc", Level: kernel.LevelError}
	}
	r.fetchPage = func(_ context.Context, table string, _ domain.LogQuery, _ *domain.LogPosition, n int) ([]domain.LogRecord, *domain.LogPosition, int, error) {
		if table == todayTable {
			// Nothing matches: the budget (10 rows) is spent before the table ends.
			return nil, &domain.LogPosition{TsUS: frontierTS, ID: 77}, n, nil
		}
		// Yesterday's table is exhausted inside the budget and holds two matches.
		ts := yesterday.Add(12 * time.Hour).UnixMicro()
		return []domain.LogRecord{older(2, ts+1), older(1, ts)}, &domain.LogPosition{TsUS: ts, ID: 1}, 2, nil
	}
	rng := kernel.MustTimeRange(yesterday.UnixMicro(), today.Add(23*time.Hour).UnixMicro())
	q := domain.LogQuery{Range: rng, Keywords: mustKeywords(t, "timeout"), Limit: 10}

	page, err := r.Query(context.Background(), q)
	require.NoError(t, err)
	require.Empty(t, page.Items, "yesterday's hits lie beyond today's scan frontier and are withheld")
	require.True(t, page.HasMore)
	require.True(t, page.ScanTruncated)
	require.NotNil(t, page.ResumeAfter)
	require.Equal(t, frontierTS, page.ResumeAfter.TsUS)
	require.Equal(t, kernel.RecordID(77), page.ResumeAfter.ID)

	// Ascending order: the frontier of the oldest-first scan bounds the page the
	// other way round, so yesterday's hits (older) are inside the safe prefix.
	q.Order = domain.OrderAsc
	r.fetchPage = func(_ context.Context, table string, _ domain.LogQuery, _ *domain.LogPosition, n int) ([]domain.LogRecord, *domain.LogPosition, int, error) {
		if table == todayTable {
			return nil, &domain.LogPosition{TsUS: frontierTS, ID: 77}, n, nil
		}
		ts := yesterday.Add(12 * time.Hour).UnixMicro()
		return []domain.LogRecord{older(1, ts), older(2, ts+1)}, &domain.LogPosition{TsUS: ts + 1, ID: 2}, 2, nil
	}
	page, err = r.Query(context.Background(), q)
	require.NoError(t, err)
	require.Len(t, page.Items, 2, "everything older than the frontier was scanned in both tables")
	require.NotNil(t, page.ResumeAfter)
	require.True(t, page.HasMore)
}

// TestGetByIDTablesCoverDayBoundary pins item 8: a point lookup tries the id's
// day table first and the adjacent ones inside idLookupSkew, so a record whose
// receive day differs from its id's day is still found.
func TestGetByIDTablesCoverDayBoundary(t *testing.T) {
	t.Parallel()
	r := testRepo(t) // UTC
	cases := []struct {
		name string
		at   time.Time
		want []string
	}{
		{
			name: "just after midnight",
			at:   time.Date(2025, 1, 2, 0, 0, 10, 0, time.UTC),
			want: []string{"log_hot_20250102", "log_hot_20250101", "log_hot_20250103"},
		},
		{
			name: "just before midnight",
			at:   time.Date(2025, 1, 1, 23, 59, 10, 0, time.UTC),
			want: []string{"log_hot_20250101", "log_hot_20241231", "log_hot_20250102"},
		},
		{
			name: "noon",
			at:   time.Date(2025, 1, 2, 12, 0, 0, 0, time.UTC),
			want: []string{"log_hot_20250102", "log_hot_20250101", "log_hot_20250103"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, r.getByIDTables(tc.at))
		})
	}
}

// TestKeywordScanSkipsTheLargeColumns: the keyword scan reads many rows only to
// run the tokenizer on message/error text, so it must not select the field JSON
// and the stack trace; the full select list is kept for ordinary pages.
func TestKeywordScanSkipsTheLargeColumns(t *testing.T) {
	t.Parallel()
	r := testRepo(t)
	q := domain.LogQuery{Range: kernel.MustTimeRange(1, 2), Keywords: mustKeywords(t, "timeout"), Limit: 7}

	light, _ := r.pageSQL("log_hot_20250101", q, nil, 8, true)
	require.NotContains(t, light, "error_stack")
	require.Contains(t, light, "NULL")
	require.Contains(t, light, "message")
	require.Contains(t, light, "error_message")

	full, _ := r.pageSQL("log_hot_20250101", q, nil, 8, false)
	require.Contains(t, full, "error_stack")
	require.Contains(t, full, "fields")
	require.NotContains(t, full, "NULL")
}
