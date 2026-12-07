package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	accessdomain "github.com/wyeye/goLogs/server/internal/access/domain"
	accessmysql "github.com/wyeye/goLogs/server/internal/access/infrastructure/mysql"
	catalogapp "github.com/wyeye/goLogs/server/internal/catalog/application"
	catalogdomain "github.com/wyeye/goLogs/server/internal/catalog/domain"
	catalogmysql "github.com/wyeye/goLogs/server/internal/catalog/infrastructure/mysql"
	"github.com/wyeye/goLogs/server/internal/logging/application/cold"
	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/hotlog"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/internal/tracing/infrastructure/hotspan"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Integration isolation (COMMON.md §3): own database, own Redis key prefix.
const (
	integrationDBName     = "golog_test_t12b"
	integrationKeyPrefix  = "golog:test:t12b:"
	integrationConsoleTok = "t12b-console-token"
)

// integrationEnv holds the real-infrastructure fixtures of the test.
type integrationEnv struct {
	db         *sqldb.DB
	handler    *Handler
	tail       *redisx.Tail
	redis      *redis.Client
	now        time.Time
	hotIDsDesc []string
	errorID    string
	errorTsUS  int64
	coldID     string
}

// newIntegrationDB creates (and drops afterwards) the isolated MySQL database.
func newIntegrationDB(t *testing.T) *sqldb.DB {
	t.Helper()
	root := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if root == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN is not set; skipping the query HTTP integration test")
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
		_, _ = a.ExecContext(cctx, "DROP DATABASE IF EXISTS "+integrationDBName)
	})
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+integrationDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+integrationDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	_ = admin.Close()

	db, err := sqldb.Open(context.Background(), sqldb.Config{
		DSN:          dsnWithSchema(t, root, integrationDBName),
		Dialect:      "mysql",
		MaxOpenConns: 8,
		MaxIdleConns: 4,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.Equal(t, integrationDBName, db.Schema())
	require.NoError(t, sqldb.ApplyStaticDDL(context.Background(), db))
	return db
}

// dsnWithSchema points a root DSN at one schema.
func dsnWithSchema(t *testing.T, dsn, schema string) string {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(dsn)
	require.NoError(t, err)
	cfg.DBName = schema
	return cfg.FormatDSN()
}

// newIntegrationRedis connects to the shared Redis and removes every key of this
// task's prefix at the end (never FLUSHDB, COMMON.md §3).
func newIntegrationRedis(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR is not set; skipping the live-tail integration test")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, client.Ping(ctx).Err())
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ccancel()
		iter := client.Scan(cctx, 0, integrationKeyPrefix+"*", 100).Iterator()
		var keys []string
		for iter.Next(cctx) {
			keys = append(keys, iter.Val())
		}
		if len(keys) > 0 {
			_ = client.Del(cctx, keys...).Err()
		}
		_ = client.Close()
	})
	return client
}

// TestQueryHTTPIntegration wires the real application services over real MySQL
// hot tables, an in-memory S3 cold reader and Redis Pub/Sub, then exercises the
// HTTP API end to end (pagination through the cursor, trace detail, live tail).
func TestQueryHTTPIntegration(t *testing.T) {
	env := newIntegrationFixture(t)
	mux := http.NewServeMux()
	env.handler.Routes(mux)
	logger := slog.New(slog.DiscardHandler)
	srv := httptest.NewServer(httpx.Chain(mux,
		httpx.Recover(logger),
		httpx.RequestLog(logger),
		httpx.ConsoleAuth([]string{integrationConsoleTok}, httpx.AllowQueryToken(PathLogStream)),
		httpx.SecurityHeaders(),
	))
	defer srv.Close()

	t.Run("hot log pagination through the cursor", func(t *testing.T) {
		fromMS := env.now.Add(-2 * time.Hour).UnixMilli()
		toMS := env.now.UnixMilli()
		base := fmt.Sprintf("%s%s?from=%d&to=%d&service=%s&level_min=WARN&order=desc&limit=2",
			srv.URL, PathLogs, fromMS, toMS, "order-svc")

		var seen []string
		cursor := ""
		for page := 0; page < 5; page++ {
			target := base
			if cursor != "" {
				target += "&cursor=" + cursor
			}
			body := doJSON(t, target, http.StatusOK)
			var resp queryapp.SearchLogsResponse
			require.NoError(t, json.Unmarshal(body, &resp))
			require.Equal(t, "hot", resp.Stats.Path)
			require.LessOrEqual(t, len(resp.Items), 2)
			for _, item := range resp.Items {
				seen = append(seen, item.ID)
			}
			if resp.NextCursor == nil {
				break
			}
			cursor = *resp.NextCursor
		}
		require.Equal(t, env.hotIDsDesc, seen, "every WARN+ record is paged exactly once, newest first")

		// A cursor is bound to its filters (docs/api.md §3.1).
		first := firstPage(t, base)
		require.NotNil(t, first.NextCursor)
		mismatched := fmt.Sprintf("%s%s?from=%d&to=%d&service=order-svc&level_min=ERROR&limit=2&cursor=%s",
			srv.URL, PathLogs, fromMS, toMS, *first.NextCursor)
		body := doJSON(t, mismatched, http.StatusBadRequest)
		var apiErr apiErrorBody
		require.NoError(t, json.Unmarshal(body, &apiErr))
		require.Equal(t, httpx.CodeInvalidCursor, apiErr.Error.Code)
	})

	t.Run("cold path over the glseg segment", func(t *testing.T) {
		fromMS := env.now.Add(-4 * time.Hour).UnixMilli()
		toMS := env.now.Add(-2 * time.Hour).UnixMilli()
		target := fmt.Sprintf("%s%s?from=%d&to=%d&service=order-svc&level_min=DEBUG", srv.URL, PathLogs, fromMS, toMS)
		body := doJSON(t, target, http.StatusOK)
		var resp queryapp.SearchLogsResponse
		require.NoError(t, json.Unmarshal(body, &resp))
		require.Equal(t, "cold", resp.Stats.Path)
		require.Positive(t, resp.Stats.ScannedSegments)
		require.Len(t, resp.Items, 2)
		require.Equal(t, "DEBUG", resp.Items[0].Level, "desc by event time")
		require.Equal(t, "INFO", resp.Items[1].Level)
	})

	t.Run("log point lookup", func(t *testing.T) {
		body := doJSON(t, fmt.Sprintf("%s%s/%s?service=order-svc&ts_us=%d",
			srv.URL, PathLogs, env.errorID, env.errorTsUS), http.StatusOK)
		var rec queryapp.LogRecordDTO
		require.NoError(t, json.Unmarshal(body, &rec))
		require.Equal(t, env.errorID, rec.ID)
		require.Equal(t, "ERROR", rec.Level)
		require.NotNil(t, rec.Error)
		require.Equal(t, "SQLTimeoutException", rec.Error.Type)

		// A cold (INFO) record without the hints is a 400 with details.required.
		body = doJSON(t, fmt.Sprintf("%s%s/%s", srv.URL, PathLogs, env.coldID), http.StatusBadRequest)
		var apiErr apiErrorBody
		require.NoError(t, json.Unmarshal(body, &apiErr))
		require.Equal(t, httpx.CodeInvalidParam, apiErr.Error.Code)
		require.ElementsMatch(t, []any{"service", "ts_us"}, apiErr.Error.Details["required"])
	})

	t.Run("service catalog", func(t *testing.T) {
		target := fmt.Sprintf("%s%s?from=%d&to=%d", srv.URL, PathServices,
			env.now.Add(-3*time.Hour).UnixMilli(), env.now.UnixMilli())
		body := doJSON(t, target, http.StatusOK)
		var resp queryapp.ServiceListResponse
		require.NoError(t, json.Unmarshal(body, &resp))
		require.NotEmpty(t, resp.Items)
		require.Equal(t, "order-svc", resp.Items[0].Name)
		require.Positive(t, resp.Items[0].LogCount)

		body = doJSON(t, srv.URL+"/api/v1/services/order-svc/instances", http.StatusOK)
		var instances queryapp.InstanceListResponse
		require.NoError(t, json.Unmarshal(body, &instances))
		require.Equal(t, "order-svc", instances.Service)
		require.NotEmpty(t, instances.Items)
	})

	t.Run("trace list and detail", func(t *testing.T) {
		fromMS := env.now.Add(-2 * time.Hour).UnixMilli()
		toMS := env.now.UnixMilli()
		body := doJSON(t, fmt.Sprintf("%s%s?from=%d&to=%d&service=order-svc", srv.URL, PathTraces, fromMS, toMS), http.StatusOK)
		var list queryapp.TraceListResponse
		require.NoError(t, json.Unmarshal(body, &list))
		require.Len(t, list.Items, 1)
		traceID := list.Items[0].TraceID

		body = doJSON(t, fmt.Sprintf("%s%s/%s?from=%d&to=%d", srv.URL, PathTraces, traceID,
			env.now.Add(-2*time.Hour).UnixMilli(), env.now.UnixMilli()), http.StatusOK)
		var detail queryapp.TraceDetailResponse
		require.NoError(t, json.Unmarshal(body, &detail))
		require.Equal(t, traceID, detail.TraceID)
		require.Equal(t, 3, detail.SpanCount)
		require.Len(t, detail.Spans, 3)
		require.Equal(t, 0, detail.Spans[0].Depth)
		require.Equal(t, 1, detail.Spans[1].Depth)
		require.Equal(t, 1, detail.Spans[2].Depth)
		require.Zero(t, detail.Spans[0].OffsetUS)
		require.Contains(t, detail.Services, "order-svc")
		require.Equal(t, "ERROR", detail.Status)
		require.Equal(t, []queryapp.WarningCode{queryapp.WarningColdUnavailable}, detail.Warnings)
	})

	t.Run("live tail over redis pub/sub", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet,
			srv.URL+PathLogStream+"?service=order-svc&level_min=INFO&token="+integrationConsoleTok, nil)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, "text/event-stream; charset=utf-8", resp.Header.Get("Content-Type"))

		reader := bufio.NewReader(resp.Body)
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		require.Contains(t, line, "golog live tail")

		// The Query node announced the watch marker (docs/api.md §3.5).
		require.Eventually(t, func() bool {
			n, err := env.redis.Exists(context.Background(),
				integrationKeyPrefix+"tail:watch:order-svc").Result()
			return err == nil && n > 0
		}, 5*time.Second, 20*time.Millisecond)

		payload, err := json.Marshal(map[string]any{
			"id": "777001", "ts_us": env.now.UnixMicro(), "level": "ERROR",
			"service": "order-svc", "instance": "pod-1", "msg": "live tail boom",
			"fields": map[string]any{"env": "test"}, "error": nil,
		})
		require.NoError(t, err)
		require.NoError(t, env.tail.Publish(ctx, "order-svc", payload))

		deadline := time.Now().Add(10 * time.Second)
		var data string
		for data == "" {
			require.True(t, time.Now().Before(deadline), "no live tail event received")
			line, err := reader.ReadString('\n')
			require.NoError(t, err)
			if after, ok := strings.CutPrefix(line, "data: "); ok {
				data = strings.TrimSpace(after)
			}
		}
		var rec queryapp.LogRecordDTO
		require.NoError(t, json.Unmarshal([]byte(data), &rec))
		require.Equal(t, "777001", rec.ID)
		require.Equal(t, "ERROR", rec.Level)
		require.Equal(t, "order-svc", rec.Service)
	})
}

// newIntegrationFixture builds the database contents, the application services
// and the HTTP handler of the integration test.
func newIntegrationFixture(t *testing.T) *integrationEnv {
	t.Helper()
	db := newIntegrationDB(t)
	client := newIntegrationRedis(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	clock := kernel.NewFakeClock(now)
	loc := time.UTC

	for _, day := range []time.Time{now, now.Add(-24 * time.Hour)} {
		require.NoError(t, sqldb.CreateDayTables(ctx, db, day, loc))
	}

	snowflake, err := kernel.NewSnowflake(7)
	require.NoError(t, err)

	hotLogs, err := hotlog.New(db, hotlog.Options{Location: loc, Clock: clock})
	require.NoError(t, err)
	hotSpans, err := hotspan.New(db, hotspan.Options{Location: loc, Clock: clock})
	require.NoError(t, err)

	// Five WARN+ records, one minute apart, ending 61 minutes ago so they are
	// complete in the hot tables. IDs are snowflake ids derived from recv time.
	const service = "order-svc"
	var hotRecords []loggingdomain.LogRecord
	for i := 0; i < 5; i++ {
		tsUS := now.Add(-61*time.Minute - time.Duration(4-i)*time.Minute).UnixMicro()
		recv := kernel.TimeFromMicro(tsUS).Add(time.Millisecond)
		rec := loggingdomain.LogRecord{
			ID:       snowflake.Next(recv),
			TsUS:     tsUS,
			RecvUS:   recv.UnixMicro(),
			Level:    kernel.LevelWarn,
			Service:  service,
			Instance: "pod-1",
			Msg:      fmt.Sprintf("slow query %d", i+1),
		}
		if i == 4 {
			rec.Level = kernel.LevelError
			rec.Msg = "create order failed: query timed out"
			rec.Error = &loggingdomain.ErrorInfo{Type: "SQLTimeoutException", Message: "query timed out"}
		}
		hotRecords = append(hotRecords, rec)
	}
	require.NoError(t, hotLogs.InsertBatch(ctx, hotRecords))
	hotIDsDesc := make([]string, len(hotRecords))
	for i, rec := range hotRecords {
		hotIDsDesc[len(hotRecords)-1-i] = rec.ID.String()
	}

	// A closed S3 segment with INFO/DEBUG records (in-memory object store and
	// manifest, tiny block size per COMMON.md §2b).
	bucket := now.Truncate(time.Hour).Add(-3 * time.Hour)
	store := objstore.NewMemory()
	manifest := memory.NewManifest(nil)
	builder := glseg.NewLogBuilder(glseg.Options{
		Service:       service,
		BucketStartUS: bucket.UnixMicro(),
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: 8 << 10,
		CreatedUS:     bucket.UnixMicro(),
	})
	var coldIDs []string
	for i, level := range []kernel.Level{kernel.LevelInfo, kernel.LevelDebug} {
		recv := bucket.Add(time.Duration(10+i) * time.Second)
		rec := loggingdomain.LogRecord{
			ID: snowflake.Next(recv), TsUS: recv.UnixMicro(), RecvUS: recv.UnixMicro(),
			Level: level, Service: service, Instance: "pod-1",
			Msg: fmt.Sprintf("cold record %d", i+1),
		}
		coldIDs = append(coldIDs, rec.ID.String())
		builder.Add(rec)
	}
	var buf bytes.Buffer
	meta, size, err := builder.Encode(&buf)
	require.NoError(t, err)
	key := glseg.ObjectKey(glseg.KindLog, service, bucket, loc, meta.SegmentID)
	require.NoError(t, store.Put(ctx, key, bytes.NewReader(buf.Bytes()), size, map[string]string{"golog-format": "1"}))
	require.NoError(t, manifest.Insert(ctx, loggingdomain.ChunkManifest{
		SegmentID:     meta.SegmentID,
		Kind:          loggingdomain.SegmentLog,
		Service:       service,
		BucketStartUS: meta.BucketStartUS,
		MinTsUS:       meta.MinTsUS,
		MaxTsUS:       meta.MaxTsUS,
		MinRecvUS:     meta.MinRecvUS,
		MaxRecvUS:     meta.MaxRecvUS,
		RowCount:      meta.Rows,
		RawBytes:      meta.RawBytes,
		StoredBytes:   size,
		S3Key:         key,
		FormatVersion: int(meta.FormatVersion),
		CreatedUS:     meta.CreatedUS,
	}))
	coldLogs, err := cold.New(cold.Config{Manifest: manifest, Store: store})
	require.NoError(t, err)

	// One trace with a root and two children in the hot span tables.
	traceID := kernel.TraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	rootID := kernel.SpanID("00f067aa0ba902b7")
	childA := kernel.SpanID("00f067aa0ba902b8")
	childB := kernel.SpanID("00f067aa0ba902b9")
	rootStart := now.Add(-30 * time.Minute).UnixMicro()
	spans := []tracingdomain.Span{
		{
			TraceID: traceID, SpanID: rootID, Service: service, Instance: "pod-1",
			Name: "POST /orders", Kind: tracingdomain.KindServer, StartUS: rootStart,
			DurationUS: 50_000, Status: tracingdomain.StatusError, StatusMessage: "boom",
			RecvUS: now.Add(-30 * time.Minute).UnixMicro(),
		},
		{
			TraceID: traceID, SpanID: childA, ParentSpanID: rootID, Service: service,
			Instance: "pod-1", Name: "SELECT orders", Kind: tracingdomain.KindClient,
			StartUS: rootStart + 5_000, DurationUS: 20_000,
			Status: tracingdomain.StatusOK, RecvUS: now.Add(-30 * time.Minute).UnixMicro(),
		},
		{
			TraceID: traceID, SpanID: childB, ParentSpanID: rootID, Service: service,
			Instance: "pod-1", Name: "INSERT audit", Kind: tracingdomain.KindClient,
			StartUS: rootStart + 30_000, DurationUS: 10_000,
			Status: tracingdomain.StatusOK, RecvUS: now.Add(-30 * time.Minute).UnixMicro(),
		},
	}
	require.NoError(t, hotSpans.InsertBatch(ctx, spans))

	// Real catalog queries over the same database (services belong to an app).
	appStore, err := accessmysql.New(db)
	require.NoError(t, err)
	appID := int64(snowflake.Next(now))
	require.NoError(t, appStore.Create(ctx, accessdomain.Application{
		ID: appID, Name: "t12b-app", Status: accessdomain.StatusActive,
		CreatedUS: now.UnixMicro(), UpdatedUS: now.UnixMicro(),
	}))
	services, err := catalogmysql.NewServiceRepository(db, snowflake, clock)
	require.NoError(t, err)
	usage, err := catalogmysql.NewUsageRepository(db, loc)
	require.NoError(t, err)
	serviceID, err := services.UpsertService(ctx, appID, service, now.UnixMicro())
	require.NoError(t, err)
	_, err = services.UpsertInstance(ctx, catalogInstance(serviceID, "pod-1", now))
	require.NoError(t, err)
	require.NoError(t, insertUsage(ctx, usage, serviceID, now))

	queries, err := catalogapp.NewQueries(services, usage, loc)
	require.NoError(t, err)

	// Redis live tail.
	keys := redisx.NewKeys(integrationKeyPrefix)
	tail := redisx.NewTail(client, keys)
	redisTail, err := queryapp.NewRedisTail(tail)
	require.NoError(t, err)

	appCfg := queryapp.DefaultConfig()
	appCfg.HotLogs = hotLogs
	appCfg.ColdLogs = coldLogs
	appCfg.HotSpans = hotSpans
	appCfg.CatalogQueries = queries
	appCfg.TailSource = redisTail
	appCfg.CursorSecret = []byte("t12b-integration-cursor-secret")
	appCfg.Clock = clock
	appCfg.TailBuffer = 32

	logsService, err := queryapp.NewLogsService(appCfg)
	require.NoError(t, err)
	traceService, err := queryapp.NewTraceService(appCfg)
	require.NoError(t, err)
	catalogFacade, err := queryapp.NewCatalogFacade(appCfg)
	require.NoError(t, err)
	tailService, err := queryapp.NewTailService(appCfg)
	require.NoError(t, err)

	ops, err := NewManifestOps(manifest)
	require.NoError(t, err)

	handler, err := New(Config{Clock: clock, QueryTimeout: 20 * time.Second, Logger: slog.New(slog.DiscardHandler)},
		Deps{Logs: logsService, Traces: traceService, Catalog: catalogFacade, Tail: tailService, Ops: ops})
	require.NoError(t, err)

	return &integrationEnv{
		db: db, handler: handler, tail: tail, redis: client, now: now,
		hotIDsDesc: hotIDsDesc,
		errorID:    hotIDsDesc[0],
		errorTsUS:  hotRecords[len(hotRecords)-1].TsUS,
		coldID:     coldIDs[0],
	}
}

// doJSON performs a console-authenticated GET and returns the body.
func doJSON(t *testing.T, target string, wantStatus int) []byte {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, target, nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+integrationConsoleTok)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	_, err = buf.ReadFrom(resp.Body)
	require.NoError(t, err)
	require.Equal(t, wantStatus, resp.StatusCode, "GET %s: %s", target, buf.String())
	return buf.Bytes()
}

// firstPage returns the first page of a log search.
func firstPage(t *testing.T, target string) queryapp.SearchLogsResponse {
	t.Helper()
	var resp queryapp.SearchLogsResponse
	require.NoError(t, json.Unmarshal(doJSON(t, target, http.StatusOK), &resp))
	return resp
}

// catalogInstance builds the instance row of the fixture.
func catalogInstance(serviceID int64, name string, now time.Time) catalogdomain.Instance {
	return catalogdomain.Instance{
		ServiceID: serviceID, Instance: name, Version: "1.0.0", Host: "pod-node-1",
		Lang: "java", SDK: "golog-java/0.1.0",
		FirstSeenUS: now.Add(-3 * time.Hour).UnixMicro(),
		LastSeenUS:  now.Add(-time.Minute).UnixMicro(),
	}
}

// insertUsage writes one usage_hourly row of the fixture.
func insertUsage(ctx context.Context, usage *catalogmysql.UsageRepository, serviceID int64, now time.Time) error {
	return usage.UpsertNodeHourly(ctx, []catalogdomain.UsageRow{{
		ServiceID:  serviceID,
		HourUS:     now.Add(-2 * time.Hour).Truncate(time.Hour).UnixMicro(),
		NodeID:     "node-fixture",
		AppID:      0,
		Records:    120,
		Bytes:      8192,
		WarnCount:  5,
		ErrorCount: 1,
		UpdatedUS:  now.UnixMicro(),
	}})
}
