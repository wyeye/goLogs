package hotlog_test

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/hotlog"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// testDBName is this package's isolated database (COMMON.md §3, task t11). The
// hot-span tests use golog_test_t11_span so the two packages can run in
// parallel.
const testDBName = "golog_test_t11"

// newTestDB creates the isolated database and drops it when the test ends. It
// skips when no MySQL DSN is configured so `go test ./...` works without
// infrastructure.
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

// dataset is the deterministic test corpus: records over three receive days with
// event times up to 20h earlier (so day tables are not globally time ordered).
type dataset struct {
	loc  *time.Location
	days []time.Time // receive days, ascending
	recs []domain.LogRecord
	// traceID/spanID of the records that carry a trace context.
	traceIDs []kernel.TraceID
}

var (
	hotServices  = []string{"svc-a", "svc-b", "svc-c"}
	hotInstances = []string{"pod-1", "pod-2"}
	hotLevels    = []kernel.Level{kernel.LevelDebug, kernel.LevelInfo, kernel.LevelWarn, kernel.LevelError, kernel.LevelFatal}
	hotMessages  = []string{
		"order timeout while calling payment",
		"Order Timeout again",
		"payment failed: query timed out",
		"cache miss for order 12345",
		"订单超时 请重试",
		"订单order123 处理完成",
		"discount 50%_off applied",
		`path C:\tmp\logs written`,
		"connection reset by peer",
		"database deadlock detected",
		"retry budget exhausted",
		"grpc status code = Unavailable",
	}
)

func buildDataset(t *testing.T, perDay int) *dataset {
	t.Helper()
	loc := shanghai(t)
	rng := rand.New(rand.NewPCG(20250101, 7))
	gen, err := kernel.NewSnowflake(11)
	require.NoError(t, err)

	base := time.Date(2025, 3, 1, 0, 0, 0, 0, loc)
	traces := make([]kernel.TraceID, 5)
	spans := make([]kernel.SpanID, 5)
	for i := range traces {
		traces[i] = kernel.NewTraceID()
		spans[i] = kernel.NewSpanID()
	}
	ds := &dataset{loc: loc, traceIDs: traces}
	for d := 0; d < 3; d++ {
		day := base.AddDate(0, 0, d)
		ds.days = append(ds.days, day)
		// Ascending receive times keep the snowflake ids monotonic per day.
		for i := 0; i < perDay; i++ {
			recv := day.Add(time.Duration(i) * 30 * time.Second)
			// Event time 1min..20h before receive (within the collector bound).
			back := time.Duration(1+rng.IntN(20*60-1)) * time.Minute
			ts := recv.Add(-back)
			rec := domain.LogRecord{
				ID:       gen.Next(recv),
				TsUS:     ts.UnixMicro(),
				RecvUS:   recv.UnixMicro(),
				Level:    hotLevels[rng.IntN(len(hotLevels))],
				Service:  hotServices[rng.IntN(len(hotServices))],
				Instance: hotInstances[rng.IntN(len(hotInstances))],
				Logger:   "com.example.Handler",
				Thread:   "http-nio-8080-exec-1",
				Caller:   "Handler.java:42",
				Msg:      hotMessages[rng.IntN(len(hotMessages))],
			}
			if rng.IntN(4) == 0 {
				rec.Fields = map[string]any{"attempt": float64(rng.IntN(5)), "tenant": "acme"}
			}
			switch rng.IntN(6) {
			case 0:
				rec.Error = &domain.ErrorInfo{Type: "java.net.SocketTimeoutException", Message: "Read timed out", Stack: "at a.b.C.d(C.java:1)"}
			case 1:
				rec.Error = &domain.ErrorInfo{Type: "timeout", Message: "order timeout", Stack: "at x"}
			}
			if i%50 == 0 {
				k := rng.IntN(len(traces))
				rec.TraceID = traces[k]
				rec.SpanID = spans[k]
			}
			rec.Flags = kernel.FlagTsSkewed
			ds.recs = append(ds.recs, rec)
		}
	}
	return ds
}

// logRange returns the event-time window covering the whole dataset.
func (ds *dataset) logRange(before, after time.Duration) kernel.TimeRange {
	from := ds.days[0].Add(-before).UnixMicro()
	to := ds.days[len(ds.days)-1].Add(24 * time.Hour).Add(after).UnixMicro()
	return kernel.MustTimeRange(from, to)
}

func newRepo(t *testing.T, db *sqldb.DB) *hotlog.Repository {
	t.Helper()
	repo, err := hotlog.New(db, hotlog.Options{
		Location:         shanghai(t),
		QueryConcurrency: 4,
	})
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

// expectLogs applies a query to the in-memory corpus (the oracle).
func expectLogs(recs []domain.LogRecord, q domain.LogQuery) []domain.LogRecord {
	svc := make(map[string]bool, len(q.Services))
	for _, s := range q.Services {
		svc[s] = true
	}
	var out []domain.LogRecord
	for _, r := range recs {
		if !q.Range.Contains(r.TsUS) {
			continue
		}
		if len(svc) > 0 && !svc[r.Service] {
			continue
		}
		if q.Instance != "" && r.Instance != q.Instance {
			continue
		}
		if q.LevelMin != 0 && r.Level < q.LevelMin {
			continue
		}
		if !q.TraceID.IsZero() && r.TraceID != q.TraceID {
			continue
		}
		if !q.SpanID.IsZero() && r.SpanID != q.SpanID {
			continue
		}
		if q.Keywords != nil {
			texts := []string{r.Msg}
			if !r.Error.IsZero() {
				texts = append(texts, r.Error.Type, r.Error.Message)
			}
			if !q.Keywords.Match(texts...) {
				continue
			}
		}
		out = append(out, r)
	}
	domain.SortRecords(out)
	if q.Order == domain.OrderDesc {
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
	}
	return out
}

// fetchAll paginates through a query and returns every page's items.
func fetchAll(t *testing.T, repo *hotlog.Repository, q domain.LogQuery, pageLimit int) []domain.LogRecord {
	t.Helper()
	q.Limit = pageLimit
	ctx := context.Background()
	var all []domain.LogRecord
	var after *domain.LogPosition
	seen := make(map[kernel.RecordID]bool)
	for page := 0; ; page++ {
		if page > 10000 {
			t.Fatal("pagination did not terminate")
		}
		cur := q
		cur.After = after
		got, err := repo.Query(ctx, cur)
		require.NoError(t, err)
		require.LessOrEqual(t, len(got.Items), pageLimit)
		for _, rec := range got.Items {
			require.False(t, seen[rec.ID], "duplicate record %d across pages", rec.ID)
			seen[rec.ID] = true
		}
		all = append(all, got.Items...)
		if !got.HasMore {
			break
		}
		require.NotEmpty(t, got.Items, "page %d: HasMore=true but no items", page)
		last := got.Items[len(got.Items)-1]
		after = &domain.LogPosition{TsUS: last.TsUS, ID: last.ID}
	}
	return all
}

func requireSameLogs(t *testing.T, want, got []domain.LogRecord) {
	t.Helper()
	require.Len(t, got, len(want), "record count")
	for i := range want {
		require.Equal(t, want[i].ID, got[i].ID, "record %d id", i)
		require.Equal(t, want[i].TsUS, got[i].TsUS, "record %d ts_us", i)
	}
}

func TestHotLogRepositoryIntegration(t *testing.T) {
	db := newTestDB(t)
	const perDay = 1667 // ~5000 records in total
	ds := buildDataset(t, perDay)
	createDays(t, db, ds.days)

	repo := newRepo(t, db)
	ctx := context.Background()

	// The full window starts 24h before the first receive day so that records
	// whose event time is up to 20h earlier are inside it.
	full := ds.logRange(24*time.Hour, 0)
	narrow := kernel.MustTimeRange(
		ds.days[1].Add(2*time.Hour).UnixMicro(),
		ds.days[1].Add(3*time.Hour).UnixMicro(),
	)

	t.Run("insert is idempotent", func(t *testing.T) {
		require.NoError(t, repo.InsertBatch(ctx, ds.recs))
		require.NoError(t, repo.InsertBatch(ctx, ds.recs))
		page, err := repo.Query(ctx, domain.LogQuery{Range: full, Limit: 1000})
		require.NoError(t, err)
		require.True(t, page.HasMore)
		all := fetchAll(t, repo, domain.LogQuery{Range: full}, 1000)
		require.Len(t, all, len(ds.recs))
	})

	t.Run("filters match the oracle", func(t *testing.T) {
		traceID := ds.traceIDs[0]
		var traceSpan kernel.SpanID
		for _, r := range ds.recs {
			if r.TraceID == traceID {
				traceSpan = r.SpanID
				break
			}
		}
		require.NotEmpty(t, traceSpan)

		cases := map[string]domain.LogQuery{
			"all":             {Range: full},
			"service":         {Range: full, Services: []string{"svc-b"}},
			"multi service":   {Range: full, Services: []string{"svc-a", "svc-c"}},
			"instance":        {Range: full, Instance: "pod-2"},
			"level error":     {Range: full, LevelMin: kernel.LevelError},
			"level warn":      {Range: full, LevelMin: kernel.LevelWarn},
			"level fatal":     {Range: full, LevelMin: kernel.LevelFatal},
			"service+level":   {Range: full, Services: []string{"svc-a"}, LevelMin: kernel.LevelWarn},
			"svc+inst+level":  {Range: full, Services: []string{"svc-a", "svc-b"}, Instance: "pod-1", LevelMin: kernel.LevelError},
			"trace":           {Range: full, TraceID: traceID},
			"trace+span":      {Range: full, TraceID: traceID, SpanID: traceSpan},
			"narrow window":   {Range: narrow},
			"no data":         {Range: kernel.MustTimeRange(1_700_000_000_000_000, 1_700_000_060_000_000)},
			"ascending":       {Range: full, Order: domain.OrderAsc},
			"ascending+level": {Range: full, Order: domain.OrderAsc, LevelMin: kernel.LevelWarn},
		}
		for name, q := range cases {
			t.Run(name, func(t *testing.T) {
				want := expectLogs(ds.recs, q)
				got := fetchAll(t, repo, q, 500)
				requireSameLogs(t, want, got)
			})
		}
	})

	t.Run("pagination with small limit equals the full list", func(t *testing.T) {
		for _, order := range []domain.Order{domain.OrderDesc, domain.OrderAsc} {
			q := domain.LogQuery{Range: full, Order: order}
			want := expectLogs(ds.recs, q)
			got := fetchAll(t, repo, q, 7)
			requireSameLogs(t, want, got)

			// Windows that cover only part of the data.
			want = expectLogs(ds.recs, domain.LogQuery{Range: narrow, Order: order})
			got = fetchAll(t, repo, domain.LogQuery{Range: narrow, Order: order}, 3)
			requireSameLogs(t, want, got)
		}
	})

	t.Run("has more is exact", func(t *testing.T) {
		q := domain.LogQuery{Range: narrow, Limit: 10}
		want := expectLogs(ds.recs, q)
		require.Greater(t, len(want), 1)

		q.Limit = len(want)
		page, err := repo.Query(ctx, q)
		require.NoError(t, err)
		require.Len(t, page.Items, len(want))
		require.False(t, page.HasMore)

		q.Limit = len(want) - 1
		page, err = repo.Query(ctx, q)
		require.NoError(t, err)
		require.Len(t, page.Items, len(want)-1)
		require.True(t, page.HasMore)
	})

	t.Run("keyword filters match the oracle", func(t *testing.T) {
		queries := []string{
			"timeout order",
			`"query timed out"`,
			"order -cache",
			"contains:50%_off",
			`contains:C:\tmp`,
			"订单",
			"订单超时",
			"-订单 order",
			"timeout",
		}
		for _, raw := range queries {
			t.Run(raw, func(t *testing.T) {
				kw, err := textindex.ParseKeywords(raw)
				require.NoError(t, err)
				for _, order := range []domain.Order{domain.OrderDesc, domain.OrderAsc} {
					q := domain.LogQuery{Range: full, Keywords: kw, Order: order}
					want := expectLogs(ds.recs, q)
					got := fetchAll(t, repo, q, 100)
					requireSameLogs(t, want, got)
				}
			})
		}
	})

	t.Run("keyword with level and service", func(t *testing.T) {
		kw, err := textindex.ParseKeywords("timeout")
		require.NoError(t, err)
		q := domain.LogQuery{Range: full, Keywords: kw, Services: []string{"svc-a"}, LevelMin: kernel.LevelWarn}
		requireSameLogs(t, expectLogs(ds.recs, q), fetchAll(t, repo, q, 50))
	})

	t.Run("get by id", func(t *testing.T) {
		for _, idx := range []int{0, len(ds.recs) / 2, len(ds.recs) - 1} {
			want := ds.recs[idx]
			got, err := repo.GetByID(ctx, want.ID)
			require.NoError(t, err)
			require.Equal(t, want.ID, got.ID)
			require.Equal(t, want.TsUS, got.TsUS)
			require.Equal(t, want.RecvUS, got.RecvUS)
			require.Equal(t, want.Level, got.Level)
			require.Equal(t, want.Msg, got.Msg)
			require.Equal(t, want.Fields, got.Fields)
			require.Equal(t, want.Flags, got.Flags)
			if want.Error == nil {
				require.Nil(t, got.Error)
			} else {
				require.Equal(t, want.Error, got.Error)
			}
		}
		_, err := repo.GetByID(ctx, kernel.RecordID(1))
		require.ErrorIs(t, err, domain.ErrNotFound)
	})

	t.Run("get by id across the day boundary", func(t *testing.T) {
		// The snowflake id is minted just before local midnight, while the
		// collector receives the record just after it: the row lives in the
		// neighbouring day table of the id's day.
		loc := shanghai(t)
		idDay := time.Date(2025, 5, 10, 23, 59, 0, 0, loc)
		recvDay := time.Date(2025, 5, 11, 0, 1, 0, 0, loc)
		require.NoError(t, sqldb.CreateDayTables(ctx, db, idDay, loc))
		require.NoError(t, sqldb.CreateDayTables(ctx, db, recvDay, loc))

		sf, err := kernel.NewSnowflake(7)
		require.NoError(t, err)
		rec := domain.LogRecord{
			ID:       sf.Next(idDay),
			TsUS:     idDay.UnixMicro(),
			RecvUS:   recvDay.UnixMicro(),
			Level:    kernel.LevelWarn,
			Service:  "midnight-svc",
			Instance: "pod-1",
			Msg:      "received just after midnight",
		}
		require.NoError(t, repo.InsertBatch(ctx, []domain.LogRecord{rec}))
		require.NotEqual(t, repo.Router().Table(rec.ID.Time().UnixMicro()), repo.Router().Table(rec.RecvUS),
			"the fixture must actually straddle two day tables")

		got, err := repo.GetByID(ctx, rec.ID)
		require.NoError(t, err, "a miss in the id's day table must try the adjacent table")
		require.Equal(t, rec.ID, got.ID)
		require.Equal(t, rec.RecvUS, got.RecvUS)
		require.Equal(t, rec.Msg, got.Msg)
	})

	t.Run("missing middle table is treated as empty", func(t *testing.T) {
		middle := ds.days[1]
		table := repo.Router().Table(middle.UnixMicro())
		_, err := db.ExecContext(ctx, "DROP TABLE "+db.Dialect.QuoteIdent(table))
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, sqldb.CreateDayTables(context.Background(), db, middle, shanghai(t)))
		})

		got := fetchAll(t, repo, domain.LogQuery{Range: full}, 500)
		var lost int
		for _, r := range ds.recs {
			if r.RecvUS >= middle.UnixMicro() && r.RecvUS < middle.Add(24*time.Hour).UnixMicro() {
				lost++
			}
		}
		require.Len(t, got, len(ds.recs)-lost)

		// Writing to the dropped table must report a domain TableMissingError.
		err = repo.InsertBatch(ctx, ds.recs)
		var missing *domain.TableMissingError
		require.ErrorAs(t, err, &missing)
		require.Equal(t, table, missing.Table)
		require.ErrorIs(t, err, domain.ErrTableMissing)

		// A record of the dropped day is not retrievable any more.
		for _, r := range ds.recs {
			if r.RecvUS >= middle.UnixMicro() && r.RecvUS < middle.Add(24*time.Hour).UnixMicro() {
				_, getErr := repo.GetByID(ctx, r.ID)
				require.ErrorIs(t, getErr, domain.ErrNotFound)
				break
			}
		}
	})

	t.Run("concurrent queries", func(t *testing.T) {
		var wg sync.WaitGroup
		errs := make(chan error, 16)
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				q := domain.LogQuery{
					Range:    full,
					Services: []string{hotServices[i%len(hotServices)]},
					Limit:    10,
					Order:    domain.Order(i % 2),
				}
				want := expectLogs(ds.recs, domain.LogQuery{Range: q.Range, Services: q.Services, Order: q.Order})
				if len(want) > 10 {
					want = want[:10]
				}
				page, err := repo.Query(context.Background(), q)
				if err != nil {
					errs <- err
					return
				}
				if len(page.Items) != len(want) {
					errs <- fmt.Errorf("worker %d: got %d records, want %d", i, len(page.Items), len(want))
					return
				}
				for j := range want {
					if page.Items[j].ID != want[j].ID {
						errs <- fmt.Errorf("worker %d: record %d mismatch", i, j)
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

	t.Run("invalid queries", func(t *testing.T) {
		_, err := repo.Query(ctx, domain.LogQuery{})
		require.ErrorIs(t, err, kernel.ErrTimeRangeRequired)
		_, err = repo.Query(ctx, domain.LogQuery{Range: full, Limit: 5000})
		require.ErrorIs(t, err, domain.ErrInvalidQuery)
	})
}

// TestHotLogRepositoryDefaults checks the empty repository paths (no day tables
// exist at all).
func TestHotLogRepositoryNoTables(t *testing.T) {
	db := newTestDB(t)
	repo := newRepo(t, db)
	ctx := context.Background()

	// No day table exists: a query must succeed with an empty page.
	page, err := repo.Query(ctx, domain.LogQuery{Range: kernel.MustTimeRange(1_735_000_000_000_000, 1_735_000_060_000_000)})
	require.NoError(t, err)
	require.Empty(t, page.Items)
	require.False(t, page.HasMore)

	// Inserting into a window without day tables reports the missing table.
	rec := domain.LogRecord{ID: kernel.RecordID(1), TsUS: 1_735_000_000_000_000, RecvUS: 1_735_000_000_000_000}
	err = repo.InsertBatch(ctx, []domain.LogRecord{rec})
	var missing *domain.TableMissingError
	require.ErrorAs(t, err, &missing)
	require.Equal(t, "log_hot_20241224", missing.Table)
}
