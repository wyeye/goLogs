package indexer

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/hotlog"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/internal/tracing/infrastructure/hotspan"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// e2eDBName is this test's isolated database (COMMON.md §3).
const e2eDBName = "golog_test_perfr1_e2e"

// e2eRedisPrefix is this test's isolated Redis namespace.
const e2eRedisPrefix = "golog:test:perfr1:e2e:"

// TestIndexerEndToEnd covers the whole hot path: a real Redis Streams buffer ->
// HotIndexer -> MySQL day tables -> hot log/span queries. It runs with raw and
// with zstd-compressed payloads (R1, docs/perf-design.md §5) and with the R2
// hot-stream split off and on: the indexer reads decompressed entries either way
// and applies its own level filter, so the hot tables must be identical in all
// four combinations.
func TestIndexerEndToEnd(t *testing.T) {
	rootDSN := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if rootDSN == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN not set; skipping MySQL end-to-end test")
	}
	redisAddr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if redisAddr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set; skipping end-to-end test")
	}
	for _, compression := range []string{buffer.CompressionNone, buffer.CompressionZstd} {
		for _, hotSplit := range []bool{false, true} {
			compression, hotSplit := compression, hotSplit
			t.Run(fmt.Sprintf("compression=%s/hot_split=%t", compression, hotSplit), func(t *testing.T) {
				testIndexerEndToEnd(t, rootDSN, redisAddr, compression, hotSplit)
			})
		}
	}
}

func testIndexerEndToEnd(t *testing.T, rootDSN, redisAddr, compression string, hotSplit bool) {
	db := newE2EDB(t, rootDSN)
	redisBuf, rc := newE2EBuffer(t, redisAddr, compression, hotSplit)

	loc := loadLocation(t, "Asia/Shanghai")
	now := time.Now().UTC()
	nowLocal := now.In(loc)
	today := time.Date(nowLocal.Year(), nowLocal.Month(), nowLocal.Day(), 0, 0, 0, 0, loc)
	require.NoError(t, sqldb.CreateDayTables(context.Background(), db, today, loc))

	logs, err := hotlog.New(db, hotlog.Options{Location: loc})
	require.NoError(t, err)
	spans, err := hotspan.New(db, hotspan.Options{Location: loc})
	require.NoError(t, err)

	ix, err := New(Config{
		Buffer:    redisBuf,
		Logs:      logs,
		Spans:     spans,
		BatchRows: 2000,
		BatchWait: 20 * time.Millisecond,
		ReadBatch: 16,
		ReadBlock: 20 * time.Millisecond,
		LeaseTTL:  time.Second,
		Logger:    slogDiscard(),
	})
	require.NoError(t, err)

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ix.Run(runCtx) }()

	// Producer side: one log entry (INFO must be filtered out by the default hot
	// level) and one span entry.
	gen, err := kernel.NewSnowflake(7)
	require.NoError(t, err)
	tsUS := now.Add(-2 * time.Minute).UnixMicro()
	recvUS := now.UnixMicro()
	recs := []domain.LogRecord{
		{
			ID: gen.Next(now), TsUS: tsUS, RecvUS: recvUS, Level: kernel.LevelError,
			Service: "e2e-svc", Instance: "pod-1", Msg: "order timeout while calling payment",
			Flags: kernel.FlagTsSkewed,
			Error: &domain.ErrorInfo{Type: "java.net.SocketTimeoutException", Message: "read timed out"},
		},
		{ID: gen.Next(now), TsUS: tsUS, RecvUS: recvUS, Level: kernel.LevelWarn, Service: "e2e-svc", Instance: "pod-1", Msg: "cache miss"},
		{ID: gen.Next(now), TsUS: tsUS, RecvUS: recvUS, Level: kernel.LevelInfo, Service: "e2e-svc", Instance: "pod-1", Msg: "info only"},
	}
	logEntry := buffer.Entry{
		Kind: buffer.KindLog, Service: "e2e-svc", RecvUS: recvUS, Count: len(recs), Payload: ndjson(t, recs),
	}
	if hotSplit {
		// The collector's hot subset: the WARN+ records only (R2).
		hot := []domain.LogRecord{recs[0], recs[1]}
		logEntry.HotPayload, logEntry.HotCount = ndjson(t, hot), len(hot)
	}
	_, err = redisBuf.Append(runCtx, 0, logEntry)
	require.NoError(t, err)

	traceID := kernel.NewTraceID()
	rootID := kernel.NewSpanID()
	childID := kernel.NewSpanID()
	spansIn := []tracingdomain.Span{
		{
			TraceID: traceID, SpanID: rootID, Service: "e2e-svc", Instance: "pod-1",
			Name: "POST /orders", Kind: tracingdomain.KindServer, StartUS: tsUS,
			DurationUS: 53456, Status: tracingdomain.StatusError, RecvUS: recvUS,
			Attrs: map[string]any{"http.method": "POST"},
		},
		{
			TraceID: traceID, SpanID: childID, ParentSpanID: rootID, Service: "pay-svc",
			Name: "charge", Kind: tracingdomain.KindClient, StartUS: tsUS + 1000,
			DurationUS: 20000, Status: tracingdomain.StatusOK, RecvUS: recvUS,
		},
	}
	spanEntry := buffer.Entry{
		Kind: buffer.KindSpan, Service: "e2e-svc", RecvUS: recvUS, Count: len(spansIn), Payload: ndjson(t, spansIn),
	}
	if hotSplit {
		spanEntry.HotPayload, spanEntry.HotCount = ndjson(t, spansIn), len(spansIn) // every span is hot
	}
	_, err = redisBuf.Append(runCtx, 0, spanEntry)
	require.NoError(t, err)

	rng := kernel.MustTimeRange(now.Add(-time.Hour).UnixMicro(), now.Add(time.Hour).UnixMicro())
	waitFor(t, "hot rows queryable", func() bool {
		page, qerr := logs.Query(context.Background(), domain.LogQuery{
			Range: rng, Services: []string{"e2e-svc"}, Limit: 10,
		})
		return qerr == nil && len(page.Items) == 2
	})

	// The INFO record never reached the hot tables, the ERROR one did.
	page, err := logs.Query(context.Background(), domain.LogQuery{
		Range: rng, Services: []string{"e2e-svc"}, LevelMin: kernel.LevelError, Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, kernel.LevelError, page.Items[0].Level)
	require.Equal(t, "java.net.SocketTimeoutException", page.Items[0].Error.Type)
	got, err := logs.GetByID(context.Background(), recs[0].ID)
	require.NoError(t, err)
	require.Equal(t, recs[0].Msg, got.Msg)

	// Keyword search on the hot table.
	kw, err := textindex.ParseKeywords("order timeout")
	require.NoError(t, err)
	page, err = logs.Query(context.Background(), domain.LogQuery{Range: rng, Keywords: kw, Limit: 10})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, recs[0].ID, page.Items[0].ID)

	// Trace assembly and the trace list.
	waitFor(t, "hot spans queryable", func() bool {
		sp, berr := spans.ByTrace(context.Background(), traceID, rng)
		return berr == nil && len(sp) == 2
	})
	traceSpans, err := spans.ByTrace(context.Background(), traceID, rng)
	require.NoError(t, err)
	require.Len(t, traceSpans, 2)
	require.Equal(t, rootID, traceSpans[0].SpanID)
	require.Equal(t, childID, traceSpans[1].SpanID)

	roots, err := spans.ListRoots(context.Background(), tracingdomain.SpanQuery{Range: rng, Service: "e2e-svc"})
	require.NoError(t, err)
	require.Len(t, roots.Items, 1)
	require.Equal(t, traceID, roots.Items[0].TraceID)
	require.Equal(t, int64(53456), roots.Items[0].DurationUS)

	// Shutdown: Run returns after finishing the in-flight work, nothing pending.
	cancel()
	select {
	case runErr := <-done:
		require.ErrorIs(t, runErr, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("indexer did not stop")
	}
	st, err := redisBuf.Stats(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 0, st.Partitions[0].Groups[GroupName].Pending)

	// The zstd subtest must have really exercised the compression path: at least
	// one stored entry carries the R1 codec field (the payload is still what the
	// indexer read above). With the split on the hot stream is checked as well.
	streams := []string{"buf"}
	if hotSplit {
		streams = append(streams, "hot")
	}
	for _, stream := range streams {
		key := redisx.NewKeys(e2eRedisPrefix).Join(stream, "{0}")
		if compression == buffer.CompressionZstd {
			msgs, err := rc.XRange(context.Background(), key, "-", "+").Result()
			require.NoError(t, err)
			require.NotEmpty(t, msgs)
			compressed := 0
			for _, m := range msgs {
				if codec, ok := m.Values["codec"]; ok && fmt.Sprint(codec) == "zstd" {
					compressed++
					require.NotEmpty(t, m.Values["rawlen"])
				}
			}
			require.NotZero(t, compressed, "the zstd subtest must store at least one compressed entry in %s", stream)
		}
	}
	// The split really happened: the hot stream holds the log entry's hot subset
	// and the span entry, and no indexer group exists on the full stream.
	bufStats, err := redisBuf.Stats(context.Background())
	require.NoError(t, err)
	hot, hasHot := bufStats.Partitions[0].Stream(buffer.StreamHot)
	if hotSplit {
		require.True(t, hasHot)
		require.EqualValues(t, 2, hot.Len)
		require.NotContains(t, bufStats.Partitions[0].Streams[buffer.StreamBuf].Groups, GroupName)
	} else {
		require.False(t, hasHot)
	}
}

func loadLocation(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	require.NoError(t, err)
	return loc
}

// newE2EDB creates the isolated database and drops it when the test ends.
func newE2EDB(t *testing.T, rootDSN string) *sqldb.DB {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	adminDSN := e2eDSN(t, rootDSN, "")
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
		_, _ = a.ExecContext(cctx, "DROP DATABASE IF EXISTS "+e2eDBName)
	})
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+e2eDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+e2eDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	_ = admin.Close()

	db, err := sqldb.Open(context.Background(), sqldb.Config{
		DSN:          e2eDSN(t, rootDSN, e2eDBName),
		Dialect:      "mysql",
		MaxOpenConns: 8,
		MaxIdleConns: 4,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func e2eDSN(t *testing.T, dsn, schema string) string {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(dsn)
	require.NoError(t, err)
	cfg.DBName = schema
	return cfg.FormatDSN()
}

// newE2EBuffer creates a Redis-backed buffer in the task's key namespace and
// removes its keys when the test ends. compression selects the Append codec; a
// one-byte threshold makes even the small test entries attempt compression.
// hotSplit enables the R2 hot stream (the indexer then reads hot:{0}).
func newE2EBuffer(t *testing.T, addr, compression string, hotSplit bool) (buffer.Buffer, redis.UniversalClient) {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		iter := client.Scan(cctx, 0, e2eRedisPrefix+"*", 200).Iterator()
		for iter.Next(cctx) {
			client.Del(cctx, iter.Val())
		}
		_ = client.Close()
	})
	b, err := buffer.NewRedis(client, redisx.NewKeys(e2eRedisPrefix), buffer.Config{
		Partitions:       1,
		Groups:           []string{GroupName},
		Compression:      compression,
		CompressMinBytes: 1,
		ZstdLevel:        buffer.DefaultZstdLevel,
		HotSplit:         hotSplit,
	})
	require.NoError(t, err)
	return b, client
}

// TestIndexerEndToEndTableMissing covers the missing-table path against a real
// database: the day table is created only after the first insert failed.
func TestIndexerEndToEndTableMissing(t *testing.T) {
	rootDSN := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if rootDSN == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN not set; skipping MySQL end-to-end test")
	}
	db := newE2EDB(t, rootDSN)
	loc := loadLocation(t, "Asia/Shanghai")
	now := time.Now().UTC()
	nowLocal := now.In(loc)
	today := time.Date(nowLocal.Year(), nowLocal.Month(), nowLocal.Day(), 0, 0, 0, 0, loc)

	logs, err := hotlog.New(db, hotlog.Options{Location: loc})
	require.NoError(t, err)
	spans, err := hotspan.New(db, hotspan.Options{Location: loc})
	require.NoError(t, err)

	missing := make(chan string, 4)
	ix, err := New(Config{
		Buffer:         buffer.NewMemory(1, GroupName),
		Logs:           logs,
		Spans:          spans,
		BatchRows:      10,
		BatchWait:      10 * time.Millisecond,
		ReadBlock:      10 * time.Millisecond,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
		Logger:         slogDiscard(),
		OnMissingTable: func(table string) {
			select {
			case missing <- table:
			default:
			}
		},
	})
	require.NoError(t, err)

	mem, ok := ix.cfg.Buffer.(*buffer.Memory)
	require.True(t, ok)
	gen, err := kernel.NewSnowflake(7)
	require.NoError(t, err)
	rec := domain.LogRecord{
		ID: gen.Next(now), TsUS: now.UnixMicro(), RecvUS: now.UnixMicro(),
		Level: kernel.LevelError, Service: "e2e-svc", Msg: "boom",
	}
	_, err = mem.Append(context.Background(), 0, buffer.Entry{
		Kind: buffer.KindLog, Service: "e2e-svc", RecvUS: now.UnixMicro(), Count: 1,
		Payload: ndjson(t, []domain.LogRecord{rec}),
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ix.Run(ctx) }()

	var table string
	select {
	case table = <-missing:
	case <-time.After(10 * time.Second):
		t.Fatal("no missing-table report")
	}
	require.Equal(t, logs.Router().Table(now.UnixMicro()), table)

	// The entry must still be unacknowledged.
	st, err := mem.Stats(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 1, st.Partitions[0].Groups[GroupName].Pending)

	// The DBA creates the table; the indexer retries and succeeds.
	require.NoError(t, sqldb.CreateDayTables(context.Background(), db, today, loc))
	waitFor(t, "row inserted after the table appeared", func() bool {
		got, qerr := logs.GetByID(context.Background(), rec.ID)
		return qerr == nil && got.Msg == "boom"
	})
	waitFor(t, "entry acknowledged", func() bool {
		st, serr := mem.Stats(context.Background())
		return serr == nil && st.Partitions[0].Groups[GroupName].Pending == 0
	})

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("indexer did not stop")
	}
}
