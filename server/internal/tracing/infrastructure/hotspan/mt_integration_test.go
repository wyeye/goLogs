package hotspan

import (
	"context"
	"database/sql"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Multi-service trace list integration (server task "multi-service tracing").
//
// Isolation (COMMON.md §3): own MySQL database golog_test_mt; the test uses no
// Redis prefix and no S3 bucket. It covers the two new read queries:
//   - ListRoots with involved_service (semi-join on the same day table),
//   - SummarizeTraces (one aggregate query per day table keyed by the page's
//     trace ids).
const mtDBName = "golog_test_mt"

func newMTTestDB(t *testing.T) *sqldb.DB {
	t.Helper()
	root := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if root == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN not set; skipping the multi-service MySQL integration test")
	}
	adminDSN := mtDSNWithSchema(t, root, "")
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	admin, err := sql.Open("mysql", adminDSN)
	require.NoError(t, err)
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		a, aerr := sql.Open("mysql", adminDSN)
		if aerr != nil {
			return
		}
		defer func() { _ = a.Close() }()
		_, _ = a.ExecContext(cctx, "DROP DATABASE IF EXISTS "+mtDBName)
	})
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+mtDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+mtDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	_ = admin.Close()

	db, err := sqldb.Open(context.Background(), sqldb.Config{
		DSN:          mtDSNWithSchema(t, root, mtDBName),
		Dialect:      "mysql",
		MaxOpenConns: 8,
		MaxIdleConns: 4,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.Equal(t, mtDBName, db.Schema())
	return db
}

func mtDSNWithSchema(t *testing.T, dsn, schema string) string {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(dsn)
	require.NoError(t, err)
	cfg.DBName = schema
	return cfg.FormatDSN()
}

func mtLocation(t *testing.T) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	return loc
}

// mtFixture is the multi-service corpus of the integration test.
type mtFixture struct {
	loc    *time.Location
	day    time.Time // bucket_tz midnight of 2025-04-01
	day2   time.Time // the next day (holds spans received late)
	full   kernel.TimeRange
	spans  []tracingdomain.Span
	traces map[string]kernel.TraceID
}

func buildMTFixture(t *testing.T) *mtFixture {
	t.Helper()
	loc := mtLocation(t)
	day := time.Date(2025, 4, 1, 0, 0, 0, 0, loc)
	f := &mtFixture{
		loc:    loc,
		day:    day,
		day2:   day.AddDate(0, 0, 1),
		full:   kernel.MustTimeRange(day.UnixMicro(), day.AddDate(0, 0, 1).UnixMicro()),
		traces: make(map[string]kernel.TraceID),
	}
	add := func(name string, span tracingdomain.Span) {
		if _, ok := f.traces[name]; !ok {
			f.traces[name] = span.TraceID
		}
		f.spans = append(f.spans, span)
	}
	span := func(traceID kernel.TraceID, id, parent kernel.SpanID, service, name string, start time.Time, durationUS int64) tracingdomain.Span {
		return tracingdomain.Span{
			TraceID:      traceID,
			SpanID:       id,
			ParentSpanID: parent,
			Service:      service,
			Instance:     "pod-1",
			Name:         name,
			Kind:         tracingdomain.KindServer,
			StartUS:      start.UnixMicro(),
			DurationUS:   durationUS,
			Status:       tracingdomain.StatusOK,
			RecvUS:       start.UnixMicro(),
		}
	}

	// A: gateway -> order-svc + inventory-svc; the inventory child is received
	// 20h later, so it lives in the next day table.
	traceA := kernel.NewTraceID()
	aRoot := span(traceA, "00000000000000a1", "", "gateway", "POST /orders", day.Add(10*time.Hour), 100_000)
	add("A", aRoot)
	aOrder := span(traceA, "00000000000000a2", aRoot.SpanID, "order-svc", "reserve", day.Add(10*time.Hour+time.Second), 60_000)
	add("A", aOrder)
	aInv := span(traceA, "00000000000000a3", aRoot.SpanID, "inventory-svc", "GetStock", day.Add(10*time.Hour+2*time.Second), 50_000)
	aInv.Status = tracingdomain.StatusError
	aInv.RecvUS = aInv.StartUS + int64(20*time.Hour/time.Microsecond)
	add("A", aInv)

	// B: pay-svc -> inventory-svc.
	traceB := kernel.NewTraceID()
	bRoot := span(traceB, "00000000000000b1", "", "pay-svc", "POST /pay", day.Add(11*time.Hour), 80_000)
	add("B", bRoot)
	bInv := span(traceB, "00000000000000b2", bRoot.SpanID, "inventory-svc", "Release", day.Add(11*time.Hour+time.Second), 30_000)
	add("B", bInv)

	// C: gateway -> order-svc, the child is ERROR.
	traceC := kernel.NewTraceID()
	cRoot := span(traceC, "00000000000000c1", "", "gateway", "POST /orders", day.Add(12*time.Hour), 40_000)
	add("C", cRoot)
	cOrder := span(traceC, "00000000000000c2", cRoot.SpanID, "order-svc", "reserve", day.Add(12*time.Hour+time.Second), 20_000)
	cOrder.Status = tracingdomain.StatusError
	add("C", cOrder)

	// D: a single-service trace.
	dRoot := span(kernel.NewTraceID(), "00000000000000d1", "", "gateway", "GET /health", day.Add(13*time.Hour), 5_000)
	add("D", dRoot)

	// E: the root is before the narrow window, only its inventory child is in
	// it (the trace must not be listed: the list is root-based).
	traceE := kernel.NewTraceID()
	eRoot := span(traceE, "00000000000000e1", "", "gateway", "POST /orders", day.Add(9*time.Hour), 70_000)
	add("E", eRoot)
	eInv := span(traceE, "00000000000000e2", eRoot.SpanID, "inventory-svc", "Reserve", day.Add(9*time.Hour+30*time.Minute), 10_000)
	add("E", eInv)

	sort.SliceStable(f.spans, func(i, j int) bool { return f.spans[i].StartUS < f.spans[j].StartUS })
	return f
}

func mtRepo(t *testing.T, db *sqldb.DB) *Repository {
	t.Helper()
	repo, err := New(db, Options{Location: mtLocation(t), QueryConcurrency: 4})
	require.NoError(t, err)
	return repo
}

// mtRootTraces lists one page of roots and returns their trace ids.
func mtRootTraces(t *testing.T, repo *Repository, q tracingdomain.SpanQuery) []kernel.TraceID {
	t.Helper()
	q.Limit = tracingdomain.MaxSpanLimit
	page, err := repo.ListRoots(context.Background(), q)
	require.NoError(t, err)
	ids := make([]kernel.TraceID, len(page.Items))
	for i := range page.Items {
		ids[i] = page.Items[i].TraceID
	}
	return ids
}

func TestHotSpanMultiServiceListIntegration(t *testing.T) {
	db := newMTTestDB(t)
	f := buildMTFixture(t)
	for _, day := range []time.Time{f.day, f.day2, f.day.AddDate(0, 0, 2)} {
		require.NoError(t, sqldb.CreateDayTables(context.Background(), db, day, f.loc))
	}
	repo := mtRepo(t, db)
	ctx := context.Background()
	require.NoError(t, repo.InsertBatch(ctx, f.spans))

	// A's inventory child is really stored in another day table (receive time).
	var storedInNextDay bool
	for _, s := range f.spans {
		if s.SpanID == "00000000000000a3" {
			storedInNextDay = repo.Router().Table(s.RecvUS) != repo.Router().Table(s.StartUS)
		}
	}
	require.True(t, storedInNextDay, "fixture must span two day tables")

	t.Run("involved service is OR and ignores the root service", func(t *testing.T) {
		got := mtRootTraces(t, repo, tracingdomain.SpanQuery{
			Range:            f.full,
			InvolvedServices: []string{"inventory-svc"},
		})
		require.ElementsMatch(t,
			[]kernel.TraceID{f.traces["A"], f.traces["B"], f.traces["E"]}, got)

		got = mtRootTraces(t, repo, tracingdomain.SpanQuery{
			Range:            f.full,
			InvolvedServices: []string{"inventory-svc", "order-svc"},
		})
		require.ElementsMatch(t,
			[]kernel.TraceID{f.traces["A"], f.traces["B"], f.traces["C"], f.traces["E"]}, got)

		// An unknown involved service matches nothing.
		got = mtRootTraces(t, repo, tracingdomain.SpanQuery{
			Range:            f.full,
			InvolvedServices: []string{"nope"},
		})
		require.Empty(t, got)
	})

	t.Run("involved service is ANDed with the root service", func(t *testing.T) {
		got := mtRootTraces(t, repo, tracingdomain.SpanQuery{
			Range:            f.full,
			Service:          "gateway",
			InvolvedServices: []string{"inventory-svc"},
		})
		require.ElementsMatch(t, []kernel.TraceID{f.traces["A"], f.traces["E"]}, got)

		// The root-only filter is unchanged: order-svc is not a root service.
		got = mtRootTraces(t, repo, tracingdomain.SpanQuery{Range: f.full, Service: "order-svc"})
		require.Empty(t, got)
	})

	t.Run("window applies to the involved span and the root", func(t *testing.T) {
		// Only E's inventory child is inside this window: the root is outside,
		// so the trace is not listed even though the semi-join matches.
		narrow := kernel.MustTimeRange(
			f.day.Add(9*time.Hour+15*time.Minute).UnixMicro(),
			f.day.Add(9*time.Hour+45*time.Minute).UnixMicro(),
		)
		got := mtRootTraces(t, repo, tracingdomain.SpanQuery{
			Range:            narrow,
			InvolvedServices: []string{"inventory-svc"},
		})
		require.Empty(t, got)
	})

	t.Run("pagination stays duplicate free", func(t *testing.T) {
		q := tracingdomain.SpanQuery{
			Range:            f.full,
			InvolvedServices: []string{"inventory-svc", "order-svc"},
			Limit:            1,
		}
		var all []kernel.TraceID
		seen := make(map[kernel.TraceID]bool)
		var after *tracingdomain.SpanPosition
		for page := 0; page < 10; page++ {
			cur := q
			cur.After = after
			got, err := repo.ListRoots(ctx, cur)
			require.NoError(t, err)
			for _, sp := range got.Items {
				require.False(t, seen[sp.TraceID], "duplicate trace %s", sp.TraceID)
				seen[sp.TraceID] = true
				all = append(all, sp.TraceID)
			}
			if !got.HasMore {
				break
			}
			require.NotEmpty(t, got.Items)
			last := got.Items[len(got.Items)-1]
			after = &tracingdomain.SpanPosition{StartUS: last.StartUS, TraceID: last.TraceID}
		}
		require.ElementsMatch(t,
			[]kernel.TraceID{f.traces["A"], f.traces["B"], f.traces["C"], f.traces["E"]}, all)
	})
}

func TestHotSpanSummarizeTracesIntegration(t *testing.T) {
	db := newMTTestDB(t)
	f := buildMTFixture(t)
	for _, day := range []time.Time{f.day, f.day2, f.day.AddDate(0, 0, 2)} {
		require.NoError(t, sqldb.CreateDayTables(context.Background(), db, day, f.loc))
	}
	repo := mtRepo(t, db)
	ctx := context.Background()
	require.NoError(t, repo.InsertBatch(ctx, f.spans))

	t.Run("counts errors and services of one page", func(t *testing.T) {
		ids := []kernel.TraceID{f.traces["A"], f.traces["B"], f.traces["C"], f.traces["D"]}
		got, err := repo.SummarizeTraces(ctx, ids, f.full)
		require.NoError(t, err)
		require.Len(t, got, 4)

		require.Equal(t, tracingdomain.TraceSpanAggregate{
			SpanCount: 3, ErrorCount: 1, Services: []string{"gateway", "inventory-svc", "order-svc"},
		}, got[f.traces["A"]], "the child received in the next day table is counted")
		require.Equal(t, tracingdomain.TraceSpanAggregate{
			SpanCount: 2, ErrorCount: 0, Services: []string{"inventory-svc", "pay-svc"},
		}, got[f.traces["B"]])
		require.Equal(t, tracingdomain.TraceSpanAggregate{
			SpanCount: 2, ErrorCount: 1, Services: []string{"gateway", "order-svc"},
		}, got[f.traces["C"]])
		require.Equal(t, tracingdomain.TraceSpanAggregate{
			SpanCount: 1, ErrorCount: 0, Services: []string{"gateway"},
		}, got[f.traces["D"]])
	})

	t.Run("window and trace ids bound the aggregate", func(t *testing.T) {
		// Only the root of A is inside this window.
		narrow := kernel.MustTimeRange(
			f.day.Add(10*time.Hour).UnixMicro(),
			f.day.Add(10*time.Hour+time.Second).UnixMicro(),
		)
		got, err := repo.SummarizeTraces(ctx, []kernel.TraceID{f.traces["A"]}, narrow)
		require.NoError(t, err)
		require.Equal(t, tracingdomain.TraceSpanAggregate{
			SpanCount: 1, ErrorCount: 0, Services: []string{"gateway"},
		}, got[f.traces["A"]])

		// A trace id that is not in the hot tables stays absent.
		unknown := kernel.NewTraceID()
		got, err = repo.SummarizeTraces(ctx, []kernel.TraceID{unknown, f.traces["D"]}, f.full)
		require.NoError(t, err)
		_, present := got[unknown]
		require.False(t, present)
		require.Len(t, got, 1)
	})

	t.Run("duplicates collapse and bad input is rejected", func(t *testing.T) {
		got, err := repo.SummarizeTraces(ctx, []kernel.TraceID{f.traces["D"], f.traces["D"]}, f.full)
		require.NoError(t, err)
		require.Equal(t, 1, got[f.traces["D"]].SpanCount)

		got, err = repo.SummarizeTraces(ctx, nil, f.full)
		require.NoError(t, err)
		require.Empty(t, got)

		_, err = repo.SummarizeTraces(ctx, []kernel.TraceID{"nope"}, f.full)
		require.ErrorIs(t, err, tracingdomain.ErrInvalidQuery)

		_, err = repo.SummarizeTraces(ctx, []kernel.TraceID{f.traces["D"]}, kernel.TimeRange{})
		require.ErrorIs(t, err, kernel.ErrTimeRangeRequired)

	})
}

// TestHotSpanMultiServiceQueryPlans pins the index design of the two new
// queries with EXPLAIN: involved_service must be a range access on
// idx_svc_start (service, start_us) and the aggregate must use the primary key
// (trace_id, span_id). No extra index is required, so the day-table DDL keeps
// its four secondary indexes (docs/storage.md §3.3).
func TestHotSpanMultiServiceQueryPlans(t *testing.T) {
	db := newMTTestDB(t)
	f := buildMTFixture(t)
	for _, day := range []time.Time{f.day, f.day2, f.day.AddDate(0, 0, 2)} {
		require.NoError(t, sqldb.CreateDayTables(context.Background(), db, day, f.loc))
	}
	repo := mtRepo(t, db)
	require.NoError(t, repo.InsertBatch(context.Background(), f.spans))

	table := repo.Router().Table(f.spans[0].RecvUS)
	candidates, err := repo.Router().Tables(f.full.FromUS(), f.full.ToUS())
	require.NoError(t, err)
	// The window widens by the time-correction bounds, so probe which candidate
	// tables exist (ListRoots does the same for involved_service).
	missing, err := db.CheckTables(context.Background(), candidates)
	require.NoError(t, err)
	tables := make([]string, 0, len(candidates))
	for _, name := range candidates {
		if !containsString(missing, name) {
			tables = append(tables, name)
		}
	}
	rootQuery, rootArgs := repo.rootsSQL(table, tables, tracingdomain.SpanQuery{
		Range:            f.full,
		Service:          "gateway",
		InvolvedServices: []string{"inventory-svc"},
		Limit:            10,
	}, 11)
	summaryQuery, summaryArgs := repo.summarizeSQL(table,
		[]kernel.TraceID{f.traces["A"], f.traces["B"]}, f.full)

	for _, tc := range []struct {
		name  string
		query string
		args  []any
		want  []string // EXPLAIN.key values that prove the design
	}{
		{"involved_service", rootQuery, rootArgs, []string{"idx_svc_start", "idx_root_start", "PRIMARY"}},
		{"aggregate", summaryQuery, summaryArgs, []string{"PRIMARY"}},
	} {
		plan := explainRows(t, db, tc.query, tc.args...)
		require.NotEmpty(t, plan, tc.name)
		for _, row := range plan {
			t.Logf("%s plan: select_type=%s table=%s type=%s possible_keys=%s key=%s rows=%s extra=%s",
				tc.name, row.selectType, row.table, row.accessType, row.possibleKeys, row.key, row.rows, row.extra)
		}
		used := make(map[string]bool, len(plan))
		for _, row := range plan {
			require.NotEqual(t, "ALL", row.accessType,
				"%s: EXPLAIN reports a full table scan: %+v", tc.name, plan)
			used[row.key] = true
		}
		var matched bool
		for _, want := range tc.want {
			if used[want] {
				matched = true
			}
		}
		require.True(t, matched, "%s: expected one of %v in the plan, got %+v", tc.name, tc.want, plan)
	}
}

// explainRow is the subset of EXPLAIN columns the plan test reads.
type explainRow struct {
	selectType   string
	table        string
	accessType   string
	possibleKeys string
	key          string
	rows         string
	extra        string
}

// explainRows runs EXPLAIN on query and decodes the columns by name (the column
// set differs between MySQL versions).
func explainRows(t *testing.T, db *sqldb.DB, query string, args ...any) []explainRow {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), "EXPLAIN "+query, args...)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	require.NoError(t, err)
	var out []explainRow
	for rows.Next() {
		raw := make([]sql.NullString, len(cols))
		dest := make([]any, len(cols))
		for i := range raw {
			dest[i] = &raw[i]
		}
		require.NoError(t, rows.Scan(dest...))
		values := make(map[string]string, len(cols))
		for i, name := range cols {
			values[strings.ToLower(name)] = raw[i].String
		}
		out = append(out, explainRow{
			selectType:   values["select_type"],
			table:        values["table"],
			accessType:   values["type"],
			possibleKeys: values["possible_keys"],
			key:          values["key"],
			rows:         values["rows"],
			extra:        values["extra"],
		})
	}
	require.NoError(t, rows.Err())
	return out
}
