package hotspan_test

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/internal/tracing/infrastructure/hotspan"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// testDBName is this package's isolated database (COMMON.md §3, task t11). The
// hot-log tests use golog_test_t11 so the two packages can run in parallel.
const testDBName = "golog_test_t11_span"

func newTestDB(t *testing.T) *sqldb.DB {
	t.Helper()
	root := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if root == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN not set; skipping MySQL integration test")
	}
	adminDSN := dsnWithSchema(t, root, "")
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
		_, _ = a.ExecContext(cctx, "DROP DATABASE IF EXISTS "+testDBName)
	})
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+testDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+testDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	_ = admin.Close()

	db, err := sqldb.Open(context.Background(), sqldb.Config{
		DSN:          dsnWithSchema(t, root, testDBName),
		Dialect:      "mysql",
		MaxOpenConns: 8,
		MaxIdleConns: 4,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.Equal(t, testDBName, db.Schema())
	return db
}

func dsnWithSchema(t *testing.T, dsn, schema string) string {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(dsn)
	require.NoError(t, err)
	cfg.DBName = schema
	return cfg.FormatDSN()
}

func shanghai(t *testing.T) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	return loc
}

var (
	spanServices = []string{"gateway", "order-svc", "pay-svc"}
	spanNames    = []string{"GET /orders", "POST /orders", "GET /payments", "GET /orders 50%_off", "orders_worker"}
)

// dataset is the deterministic span corpus: roots over three receive days and a
// few traces whose spans are spread over two day tables.
type dataset struct {
	loc  *time.Location
	days []time.Time
	// recvDays are all receive days touched by the corpus (the day tables the
	// tests must create).
	recvDays []time.Time
	spans    []tracingdomain.Span
	traces   []kernel.TraceID
}

func buildDataset(t *testing.T) *dataset {
	t.Helper()
	loc := shanghai(t)
	rng := rand.New(rand.NewPCG(4242, 11))
	base := time.Date(2025, 4, 1, 0, 0, 0, 0, loc)
	ds := &dataset{loc: loc}
	for d := 0; d < 3; d++ {
		ds.days = append(ds.days, base.AddDate(0, 0, d))
	}
	// Roots: 500 per day; receives stay on the same day (start + <=20h keeps it
	// ambiguous, which is the point: a start near midnight may be stored in the
	// next day's table).
	for d := 0; d < 3; d++ {
		day := ds.days[d]
		for i := 0; i < 500; i++ {
			start := day.Add(time.Duration(i) * 100 * time.Second)
			delay := time.Duration(1+rng.IntN(20*60)) * time.Minute
			sp := tracingdomain.Span{
				TraceID:    kernel.NewTraceID(),
				SpanID:     kernel.NewSpanID(),
				Service:    spanServices[rng.IntN(len(spanServices))],
				Instance:   "pod-1",
				Name:       spanNames[rng.IntN(len(spanNames))],
				Kind:       tracingdomain.KindServer,
				StartUS:    start.UnixMicro(),
				DurationUS: int64(rng.IntN(5000)+1) * 1000,
				Status:     tracingdomain.SpanStatus(rng.IntN(3)),
				Attrs:      map[string]any{"http.method": "GET"},
				RecvUS:     start.Add(delay).UnixMicro(),
				Flags:      kernel.FlagTsSkewed,
			}
			if rng.IntN(10) == 0 {
				sp.StatusMessage = "upstream failed"
			}
			ds.spans = append(ds.spans, sp)
		}
	}
	// Traces with several spans, some received the next day.
	for k := 0; k < 5; k++ {
		traceID := kernel.NewTraceID()
		ds.traces = append(ds.traces, traceID)
		// Late in the day so that the 20h-delayed receive of every other span
		// falls into the next day's table.
		rootStart := ds.days[0].Add(20*time.Hour + time.Duration(k)*30*time.Minute)
		for i := 0; i < 6; i++ {
			start := rootStart.Add(time.Duration(i) * 5 * time.Minute)
			recv := start.Add(2 * time.Minute)
			if i%2 == 0 {
				recv = start.Add(20 * time.Hour)
			}
			sp := tracingdomain.Span{
				TraceID:    traceID,
				SpanID:     kernel.NewSpanID(),
				Service:    spanServices[i%len(spanServices)],
				Name:       fmt.Sprintf("step-%d", i),
				Kind:       tracingdomain.KindInternal,
				StartUS:    start.UnixMicro(),
				DurationUS: int64(100+i) * 1000,
				Status:     tracingdomain.StatusOK,
				RecvUS:     recv.UnixMicro(),
			}
			if i > 0 {
				sp.ParentSpanID = kernel.SpanID("00000000000000aa")
			}
			ds.spans = append(ds.spans, sp)
		}
	}
	// Every receive day that must have a day table.
	seen := map[string]time.Time{}
	for _, sp := range ds.spans {
		recv := sp.RecvUS
		if recv == 0 {
			recv = sp.StartUS
		}
		in := time.UnixMicro(recv).In(loc)
		day := time.Date(in.Year(), in.Month(), in.Day(), 0, 0, 0, 0, loc)
		seen[day.Format("20060102")] = day
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		ds.recvDays = append(ds.recvDays, seen[k])
	}
	return ds
}

func newRepo(t *testing.T, db *sqldb.DB) *hotspan.Repository {
	t.Helper()
	repo, err := hotspan.New(db, hotspan.Options{Location: shanghai(t), QueryConcurrency: 4})
	require.NoError(t, err)
	return repo
}

func createDays(t *testing.T, db *sqldb.DB, days []time.Time) {
	t.Helper()
	loc := shanghai(t)
	for _, day := range days {
		require.NoError(t, sqldb.CreateDayTables(context.Background(), db, day, loc))
	}
}

// expectRoots is the oracle for ListRoots.
func expectRoots(spans []tracingdomain.Span, q tracingdomain.SpanQuery) []tracingdomain.Span {
	var out []tracingdomain.Span
	for _, sp := range spans {
		if !sp.IsRoot() || !q.Range.Contains(sp.StartUS) {
			continue
		}
		if q.Service != "" && sp.Service != q.Service {
			continue
		}
		if q.NamePrefix != "" && !strings.HasPrefix(sp.Name, q.NamePrefix) {
			continue
		}
		if q.Status != nil && sp.Status != *q.Status {
			continue
		}
		if q.MinDurationUS > 0 && sp.DurationUS < q.MinDurationUS {
			continue
		}
		out = append(out, sp)
	}
	switch q.Sort {
	case tracingdomain.SortDurationDesc:
		sort.Slice(out, func(i, j int) bool {
			if out[i].DurationUS != out[j].DurationUS {
				return out[i].DurationUS > out[j].DurationUS
			}
			return out[i].TraceID > out[j].TraceID
		})
	default:
		sort.Slice(out, func(i, j int) bool {
			if out[i].StartUS != out[j].StartUS {
				return out[i].StartUS > out[j].StartUS
			}
			return out[i].TraceID > out[j].TraceID
		})
	}
	return out
}

// fetchAllRoots paginates through ListRoots like the UI does.
func fetchAllRoots(t *testing.T, repo *hotspan.Repository, q tracingdomain.SpanQuery, pageLimit int) []tracingdomain.Span {
	t.Helper()
	q.Limit = pageLimit
	ctx := context.Background()
	var all []tracingdomain.Span
	var after *tracingdomain.SpanPosition
	seen := make(map[kernel.TraceID]bool)
	for page := 0; ; page++ {
		if page > 10000 {
			t.Fatal("pagination did not terminate")
		}
		cur := q
		cur.After = after
		got, err := repo.ListRoots(ctx, cur)
		require.NoError(t, err)
		require.LessOrEqual(t, len(got.Items), pageLimit)
		for _, sp := range got.Items {
			require.False(t, seen[sp.TraceID], "duplicate trace %s across pages", sp.TraceID)
			seen[sp.TraceID] = true
		}
		all = append(all, got.Items...)
		if !got.HasMore {
			break
		}
		require.NotEmpty(t, got.Items, "page %d: HasMore=true but no items", page)
		last := got.Items[len(got.Items)-1]
		after = &tracingdomain.SpanPosition{
			StartUS:    last.StartUS,
			DurationUS: last.DurationUS,
			TraceID:    last.TraceID,
		}
	}
	return all
}

func requireSameRoots(t *testing.T, want, got []tracingdomain.Span) {
	t.Helper()
	if len(want) != len(got) {
		wantSet := make(map[kernel.TraceID]kernel.TraceID, len(want))
		for _, sp := range want {
			wantSet[sp.TraceID] = sp.TraceID
		}
		gotSet := make(map[kernel.TraceID]bool, len(got))
		for _, sp := range got {
			gotSet[sp.TraceID] = true
		}
		var missing []string
		for _, sp := range want {
			if !gotSet[sp.TraceID] && len(missing) < 20 {
				missing = append(missing, fmt.Sprintf("%s@%d", sp.TraceID, sp.StartUS))
			}
		}
		var extra int
		for _, sp := range got {
			if _, ok := wantSet[sp.TraceID]; !ok {
				extra++
			}
		}
		t.Logf("missing %d (first: %v), extra %d", len(want)-len(got)-extra, missing, extra)
	}
	require.Len(t, got, len(want), "root count")
	for i := range want {
		require.Equal(t, want[i].TraceID, got[i].TraceID, "span %d trace_id", i)
		require.Equal(t, want[i].StartUS, got[i].StartUS, "span %d start_us", i)
	}
}

func TestHotSpanRepositoryIntegration(t *testing.T) {
	db := newTestDB(t)
	ds := buildDataset(t)
	createDays(t, db, ds.recvDays)
	repo := newRepo(t, db)
	ctx := context.Background()

	full := kernel.MustTimeRange(
		ds.days[0].Add(-24*time.Hour).UnixMicro(),
		ds.days[len(ds.days)-1].Add(48*time.Hour).UnixMicro(),
	)

	t.Run("insert is idempotent", func(t *testing.T) {
		require.NoError(t, repo.InsertBatch(ctx, ds.spans))
		require.NoError(t, repo.InsertBatch(ctx, ds.spans))
		all := fetchAllRoots(t, repo, tracingdomain.SpanQuery{Range: full}, 1000)
		require.Len(t, all, len(expectRoots(ds.spans, tracingdomain.SpanQuery{Range: full})))
	})

	t.Run("by trace", func(t *testing.T) {
		traceID := ds.traces[0]
		spans, err := repo.ByTrace(ctx, traceID, full)
		require.NoError(t, err)
		require.Len(t, spans, 6)
		for i := 1; i < len(spans); i++ {
			prev, cur := spans[i-1], spans[i]
			require.True(t, prev.StartUS < cur.StartUS ||
				(prev.StartUS == cur.StartUS && prev.SpanID < cur.SpanID), "ordered by (start_us, span_id)")
		}
		for _, sp := range spans {
			require.Equal(t, traceID, sp.TraceID)
		}
		// The trace spans are stored in two different day tables (receive time
		// up to 20h after the start): both must contribute.
		first := repo.Router().Table(spans[0].RecvUS)
		second := repo.Router().Table(spans[1].RecvUS)
		require.NotEqual(t, first, second)

		// A narrower window excludes early spans.
		narrow := kernel.MustTimeRange(spans[2].StartUS, spans[5].StartUS+1)
		got, err := repo.ByTrace(ctx, traceID, narrow)
		require.NoError(t, err)
		require.Len(t, got, 4)

		_, err = repo.ByTrace(ctx, kernel.TraceID("nope"), full)
		require.ErrorIs(t, err, tracingdomain.ErrInvalidQuery)
		_, err = repo.ByTrace(ctx, traceID, kernel.TimeRange{})
		require.ErrorIs(t, err, kernel.ErrTimeRangeRequired)
		// Unknown trace: empty, no error.
		got, err = repo.ByTrace(ctx, kernel.NewTraceID(), full)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("list roots filters match the oracle", func(t *testing.T) {
		errStatus := tracingdomain.StatusError
		okStatus := tracingdomain.StatusOK
		cases := map[string]tracingdomain.SpanQuery{
			"all":            {Range: full},
			"service":        {Range: full, Service: "pay-svc"},
			"name prefix":    {Range: full, NamePrefix: "GET /orders"},
			"escaped prefix": {Range: full, NamePrefix: "GET /orders 50%"},
			"underscore":     {Range: full, NamePrefix: "orders_worker"},
			"status error":   {Range: full, Status: &errStatus},
			"status ok":      {Range: full, Status: &okStatus},
			"min duration":   {Range: full, MinDurationUS: 3_000_000},
			"combined":       {Range: full, Service: "gateway", Status: &errStatus, MinDurationUS: 1_000_000},
			"duration sort":  {Range: full, Sort: tracingdomain.SortDurationDesc},
			"narrow": {Range: kernel.MustTimeRange(
				ds.days[1].Add(2*time.Hour).UnixMicro(),
				ds.days[1].Add(4*time.Hour).UnixMicro(),
			)},
			"no data": {Range: kernel.MustTimeRange(1, 2)},
		}
		for name, q := range cases {
			t.Run(name, func(t *testing.T) {
				q.Limit = 1000
				want := expectRoots(ds.spans, q)
				got := fetchAllRoots(t, repo, q, 1000)
				requireSameRoots(t, want, got)
			})
		}
	})

	t.Run("pagination equals the full list", func(t *testing.T) {
		for _, sortBy := range []tracingdomain.SpanSort{tracingdomain.SortStartDesc, tracingdomain.SortDurationDesc} {
			q := tracingdomain.SpanQuery{Range: full, Sort: sortBy}
			want := expectRoots(ds.spans, q)
			got := fetchAllRoots(t, repo, q, 7)
			requireSameRoots(t, want, got)
		}
		// Drawn from the middle of the data so pages span day tables.
		q := tracingdomain.SpanQuery{Range: kernel.MustTimeRange(
			ds.days[1].UnixMicro(), ds.days[2].Add(12*time.Hour).UnixMicro(),
		)}
		requireSameRoots(t, expectRoots(ds.spans, q), fetchAllRoots(t, repo, q, 11))
	})

	t.Run("has more is exact", func(t *testing.T) {
		// A window small enough to page through within the API limit.
		narrow := kernel.MustTimeRange(
			ds.days[1].Add(2*time.Hour).UnixMicro(),
			ds.days[1].Add(3*time.Hour).UnixMicro(),
		)
		q := tracingdomain.SpanQuery{Range: narrow, Limit: 10}
		want := expectRoots(ds.spans, q)
		require.Greater(t, len(want), 1)

		q.Limit = len(want)
		page, err := repo.ListRoots(ctx, q)
		require.NoError(t, err)
		require.Len(t, page.Items, len(want))
		require.False(t, page.HasMore)

		q.Limit = len(want) - 1
		page, err = repo.ListRoots(ctx, q)
		require.NoError(t, err)
		require.Len(t, page.Items, len(want)-1)
		require.True(t, page.HasMore)
	})

	t.Run("invalid query", func(t *testing.T) {
		_, err := repo.ListRoots(ctx, tracingdomain.SpanQuery{})
		require.ErrorIs(t, err, kernel.ErrTimeRangeRequired)
		_, err = repo.ListRoots(ctx, tracingdomain.SpanQuery{Range: full, Limit: 5000})
		require.ErrorIs(t, err, tracingdomain.ErrInvalidQuery)
	})

	t.Run("missing middle table", func(t *testing.T) {
		middle := ds.recvDays[1]
		table := repo.Router().Table(middle.UnixMicro())
		_, err := db.ExecContext(ctx, "DROP TABLE "+db.Dialect.QuoteIdent(table))
		require.NoError(t, err)
		t.Cleanup(func() {
			cctx := context.Background()
			require.NoError(t, sqldb.CreateDayTables(cctx, db, middle, shanghai(t)))
			require.NoError(t, repo.InsertBatch(cctx, ds.spans))
		})

		all := fetchAllRoots(t, repo, tracingdomain.SpanQuery{Range: full}, 500)
		wantAll := expectRoots(ds.spans, tracingdomain.SpanQuery{Range: full})
		var lost int
		for _, sp := range wantAll {
			if repo.Router().Table(sp.RecvUS) == table {
				lost++
			}
		}
		require.Greater(t, lost, 0)
		require.Equalf(t, len(wantAll)-lost, len(all),
			"want %d roots (%d of %d live in the dropped table %s)", len(wantAll)-lost, lost, len(wantAll), table)

		// A trace with spans in the dropped table returns the other spans only.
		traceID := ds.traces[0]
		spans, err := repo.ByTrace(ctx, traceID, full)
		require.NoError(t, err)
		require.NotEmpty(t, spans)
		require.Less(t, len(spans), 6, "the spans received on the dropped day are gone")
		for _, sp := range spans {
			require.NotEqual(t, table, repo.Router().Table(sp.RecvUS))
		}

		// Writes to the dropped table fail with the domain TableMissingError.
		err = repo.InsertBatch(ctx, ds.spans)
		var missing *tracingdomain.TableMissingError
		require.ErrorAs(t, err, &missing)
		require.Equal(t, table, missing.Table)
		require.ErrorIs(t, err, tracingdomain.ErrTableMissing)
	})

	t.Run("concurrent queries", func(t *testing.T) {
		var wg sync.WaitGroup
		errs := make(chan error, 16)
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				q := tracingdomain.SpanQuery{
					Range:   full,
					Service: spanServices[i%len(spanServices)],
					Limit:   10,
					Sort:    tracingdomain.SpanSort(i % 2),
				}
				want := expectRoots(ds.spans, q)
				if len(want) > 10 {
					want = want[:10]
				}
				page, err := repo.ListRoots(context.Background(), q)
				if err != nil {
					errs <- err
					return
				}
				if len(page.Items) != len(want) {
					errs <- fmt.Errorf("worker %d: got %d roots, want %d", i, len(page.Items), len(want))
					return
				}
				for j := range want {
					if page.Items[j].TraceID != want[j].TraceID {
						errs <- fmt.Errorf("worker %d: root %d mismatch", i, j)
						return
					}
				}
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}
	})
}

// TestHotSpanNoTables checks queries and writes without any day table.
func TestHotSpanNoTables(t *testing.T) {
	db := newTestDB(t)
	repo := newRepo(t, db)
	ctx := context.Background()

	page, err := repo.ListRoots(ctx, tracingdomain.SpanQuery{Range: kernel.MustTimeRange(1_735_000_000_000_000, 1_735_000_060_000_000)})
	require.NoError(t, err)
	require.Empty(t, page.Items)

	spans, err := repo.ByTrace(ctx, kernel.NewTraceID(), kernel.MustTimeRange(1_735_000_000_000_000, 1_735_000_060_000_000))
	require.NoError(t, err)
	require.Empty(t, spans)

	err = repo.InsertBatch(ctx, []tracingdomain.Span{{
		TraceID: kernel.NewTraceID(),
		SpanID:  kernel.NewSpanID(),
		StartUS: 1_735_000_000_000_000,
		RecvUS:  1_735_000_000_000_000,
	}})
	var missing *tracingdomain.TableMissingError
	require.ErrorAs(t, err, &missing)
	require.Equal(t, "span_hot_20241224", missing.Table)
}

// TestNamePrefixLikeEscaping documents that LIKE metacharacters of a name prefix
// are escaped (checked against a live MySQL because the escape clause is SQL).
func TestNamePrefixLikeEscaping(t *testing.T) {
	db := newTestDB(t)
	loc := shanghai(t)
	day := time.Date(2025, 4, 1, 0, 0, 0, 0, loc)
	require.NoError(t, sqldb.CreateDayTables(context.Background(), db, day, loc))
	repo := newRepo(t, db)
	ctx := context.Background()

	start := day.Add(2 * time.Hour).UnixMicro()
	mk := func(name string) tracingdomain.Span {
		return tracingdomain.Span{
			TraceID: kernel.NewTraceID(), SpanID: kernel.NewSpanID(), Service: "svc",
			Name: name, StartUS: start, DurationUS: 1000, RecvUS: start,
		}
	}
	spans := []tracingdomain.Span{
		mk("GET /orders 50%_off"),
		mk("GET /orders 5000off"),
		mk("GET /orders 50X_off"),
		mk(`GET /orders a\b`),
		mk(`GET /orders ab`),
	}
	require.NoError(t, repo.InsertBatch(ctx, spans))

	rng := kernel.MustTimeRange(start-1, start+1)
	page, err := repo.ListRoots(ctx, tracingdomain.SpanQuery{Range: rng, NamePrefix: "GET /orders 50%"})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, "GET /orders 50%_off", page.Items[0].Name)

	page, err = repo.ListRoots(ctx, tracingdomain.SpanQuery{Range: rng, NamePrefix: `GET /orders a\`})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, `GET /orders a\b`, page.Items[0].Name)
}

// TestEscapeLikeHelper confirms the helper used for name prefixes.
func TestEscapeLikeHelper(t *testing.T) {
	t.Parallel()
	require.Equal(t, `a!%b!_c\d`, textindex.EscapeLike(`a%b_c\d`))
	require.Equal(t, "abc", textindex.EscapeLike("abc"))
}
