package main

// Integration test of the composition root: it starts the full server in-process
// through the same Start() path main uses, against the shared dev infrastructure
// (MySQL, Redis, S3 mock) and drives every role through real HTTP:
//
//	readyz/metrics → admin app+key → ingest 300 logs + 2 spans → hot queries →
//	forced chunker flush → cold queries → trace assembly → Live Tail SSE →
//	graceful shutdown with no pending buffer entries and no goroutine leaks,
//	then the same flow split over two processes (collector | chunker,indexer,query).
//
// It is skipped unless GOLOG_TEST_MYSQL_ROOT_DSN, GOLOG_TEST_REDIS_ADDR and
// GOLOG_TEST_S3_ENDPOINT are set (source deploy/test.env).

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/application/indexer"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const testConsoleToken = "f3-console-token"

// testEnv is one isolated MySQL schema + Redis prefix + S3 bucket.
type testEnv struct {
	mysqlDSN   string
	redisAddr  string
	prefix     string
	bucket     string
	s3Endpoint string
	s3Access   string
	s3Secret   string
	s3Region   string
	redis      redis.UniversalClient
}

// requireTestEnv skips the test when the integration infrastructure is missing.
func requireTestEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{"GOLOG_TEST_MYSQL_ROOT_DSN", "GOLOG_TEST_REDIS_ADDR", "GOLOG_TEST_S3_ENDPOINT"} {
		if os.Getenv(name) == "" {
			t.Skipf("%s is not set; source deploy/test.env to run integration tests", name)
		}
	}
}

// newTestEnv creates a fresh database, Redis keyspace prefix and S3 bucket and
// registers their cleanup.
func newTestEnv(t *testing.T, name string) *testEnv {
	t.Helper()
	requireTestEnv(t)

	env := &testEnv{
		prefix:     "golog:test:ux:server:" + name + ":",
		bucket:     "golog-test-ux-" + name,
		s3Endpoint: os.Getenv("GOLOG_TEST_S3_ENDPOINT"),
		s3Access:   os.Getenv("GOLOG_TEST_S3_ACCESS_KEY"),
		s3Secret:   os.Getenv("GOLOG_TEST_S3_SECRET_KEY"),
		s3Region:   os.Getenv("GOLOG_TEST_S3_REGION"),
		redisAddr:  os.Getenv("GOLOG_TEST_REDIS_ADDR"),
	}
	if env.s3Region == "" {
		env.s3Region = "us-east-1"
	}
	env.mysqlDSN = createTestDatabase(t, "golog_test_ux_"+name)

	rdb, err := redisx.New(redisx.Config{Addrs: []string{env.redisAddr}, Prefix: env.prefix})
	require.NoError(t, err)
	env.redis = rdb

	// Start from a clean Redis keyspace in case a previous run left keys.
	deleteRedisKeys(t, rdb, env.prefix)

	t.Cleanup(func() {
		deleteRedisKeys(t, rdb, env.prefix)
		_ = rdb.Close()
		dropTestDatabase(t, env.mysqlDSN)
		deleteTestBucket(t, env)
	})
	return env
}

// createTestDatabase drops and creates the schema described by the root DSN and
// returns a DSN pointing at it.
func createTestDatabase(t *testing.T, name string) string {
	t.Helper()
	rootDSN := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	mcfg, err := mysql.ParseDSN(rootDSN)
	require.NoError(t, err)
	mcfg.DBName = ""
	mcfg.MultiStatements = true
	admin, err := sql.Open("mysql", mcfg.FormatDSN())
	require.NoError(t, err)
	defer func() { _ = admin.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS `"+name+"`")
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE `"+name+"` CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	mcfg.DBName = name
	return mcfg.FormatDSN()
}

// dropTestDatabase removes the schema.
func dropTestDatabase(t *testing.T, dsn string) {
	t.Helper()
	mcfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return
	}
	dbName := mcfg.DBName
	mcfg.DBName = ""
	admin, err := sql.Open("mysql", mcfg.FormatDSN())
	if err != nil {
		return
	}
	defer func() { _ = admin.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, _ = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS `"+dbName+"`")
}

// deleteRedisKeys removes every key of the test prefix (never FLUSHDB).
func deleteRedisKeys(t *testing.T, rdb redis.UniversalClient, prefix string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	iter := rdb.Scan(ctx, 0, prefix+"*", 500).Iterator()
	var keys []string
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
	}
	_ = iter.Err()
	for i := 0; i < len(keys); i += 500 {
		end := i + 500
		if end > len(keys) {
			end = len(keys)
		}
		_ = rdb.Del(ctx, keys[i:end]...).Err()
	}
}

// deleteTestBucket removes the objects and the bucket of the test env.
func deleteTestBucket(t *testing.T, env *testEnv) {
	t.Helper()
	client, err := minio.New(env.s3Endpoint, &minio.Options{
		Creds:        credentials.NewStaticV4(env.s3Access, env.s3Secret, ""),
		Secure:       false,
		Region:       env.s3Region,
		BucketLookup: minio.BucketLookupPath,
	})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for obj := range client.ListObjects(ctx, env.bucket, minio.ListObjectsOptions{Recursive: true}) {
		if obj.Err != nil {
			break
		}
		_ = client.RemoveObject(ctx, env.bucket, obj.Key, minio.RemoveObjectOptions{})
	}
	_ = client.RemoveBucket(ctx, env.bucket)
}

// testConfig returns a valid configuration for the test env and role list.
func testConfig(env *testEnv, roles config.Roles) *config.Config {
	cfg := config.Default()
	cfg.Roles = roles
	cfg.Node.ID = "f3-" + strings.ReplaceAll(strings.Join(roles, "-"), ",", "-")
	cfg.MySQL.DSN = env.mysqlDSN
	cfg.Redis.Addrs = []string{env.redisAddr}
	cfg.Redis.Prefix = env.prefix
	cfg.S3.Endpoint = env.s3Endpoint
	cfg.S3.AccessKey = env.s3Access
	cfg.S3.SecretKey = env.s3Secret
	cfg.S3.Region = env.s3Region
	cfg.S3.UseSSL = false
	cfg.S3.PathStyle = true
	cfg.S3.Bucket = env.bucket
	cfg.S3.CreateBucket = true
	cfg.HTTP.Listen = "127.0.0.1:0"
	cfg.HTTP.ConsoleTokens = []string{testConsoleToken}
	cfg.Query.CursorSecret = "f3-cursor-secret-0123456789abcdef"
	cfg.Retention.DDLWatchInterval = config.Duration(time.Second)
	cfg.Retention.DDLLookaheadDays = 2
	cfg.Indexer.BatchWait = config.Duration(50 * time.Millisecond)
	cfg.Logging.Level = "debug"
	cfg.Logging.JSON = false
	return &cfg
}

// testLogger returns a slog logger writing into the test log.
func testLogger(t *testing.T) *slog.Logger {
	t.Helper()
	return slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// testWriter forwards slog output to t.Log.
type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

// startApp starts an App and registers its shutdown.
func startApp(t *testing.T, cfg *config.Config, opts Options) *App {
	t.Helper()
	app, err := Start(context.Background(), cfg, Options{
		AutoMigrate: opts.AutoMigrate,
		Dev:         opts.Dev,
		LogOutput:   testLogger(t),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		_ = app.Shutdown(ctx)
	})
	return app
}

// apiClient wraps the real HTTP API of a started app.
type apiClient struct {
	t    *testing.T
	base string
	http *http.Client
}

// newAPIClient returns a client for app.
func newAPIClient(t *testing.T, app *App) *apiClient {
	t.Helper()
	return &apiClient{
		t:    t,
		base: "http://" + app.Addr(),
		// Keep-alive would leave transport goroutines behind after shutdown;
		// the API behaviour under test does not depend on it.
		http: &http.Client{
			Timeout:   30 * time.Second,
			Transport: &http.Transport{DisableKeepAlives: true},
		},
	}
}

// do performs one request and returns status and body.
func (c *apiClient) do(method, path, token string, body any) (int, []byte) {
	c.t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		require.NoError(c.t, err)
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, c.base+path, reader)
	require.NoError(c.t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.http.Do(req)
	require.NoError(c.t, err, "%s %s", method, path)
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(c.t, err)
	return resp.StatusCode, data
}

// doJSON performs a request, requires status and decodes the JSON body into out.
func (c *apiClient) doJSON(method, path, token string, body any, wantStatus int, out any) {
	c.t.Helper()
	status, data := c.do(method, path, token, body)
	require.Equalf(c.t, wantStatus, status, "%s %s: %s", method, path, string(data))
	if out != nil {
		require.NoError(c.t, json.Unmarshal(data, out), "%s %s: %s", method, path, string(data))
	}
}

// waitFor polls fn until it returns nil or the timeout expires.
func waitFor(t *testing.T, timeout time.Duration, what string, fn func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		if err := fn(); err == nil {
			return
		} else {
			last = err
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.NoError(t, last, "timed out waiting for %s", what)
	require.FailNow(t, "timed out waiting for "+what)
}

// appJSON is the subset of the admin app response the test needs.
type appJSON struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// keyResponse is the issue-key response.
type keyResponse struct {
	Key struct {
		ID     string `json:"id"`
		Prefix string `json:"prefix"`
	} `json:"key"`
	Plaintext string `json:"plaintext"`
}

// logPage is the subset of GET /logs the test needs.
type logPage struct {
	Items []struct {
		ID      string `json:"id"`
		Level   string `json:"level"`
		Message string `json:"msg"`
		Service string `json:"service"`
		TraceID string `json:"trace_id"`
	} `json:"items"`
	Stats struct {
		Path string `json:"path"`
	} `json:"stats"`
	Warnings []string `json:"warnings"`
}

// tracePage is the subset of GET /traces/{id} the test needs.
type tracePage struct {
	TraceID   string `json:"trace_id"`
	SpanCount int    `json:"span_count"`
	Spans     []struct {
		SpanID       string `json:"span_id"`
		ParentSpanID string `json:"parent_span_id"`
		Name         string `json:"name"`
		Depth        int    `json:"depth"`
	} `json:"spans"`
}

// ingestBatch is the native protocol request body (docs/protocol.md §2/§3).
type ingestBatch struct {
	V        int            `json:"v"`
	BatchID  string         `json:"batch_id"`
	Resource map[string]any `json:"resource"`
	Logs     []any          `json:"logs,omitempty"`
	Spans    []any          `json:"spans,omitempty"`
}

// ingestResult is the 202 body.
type ingestResult struct {
	Accepted int `json:"accepted"`
	Rejected []struct {
		Index  int    `json:"index"`
		Reason string `json:"reason"`
	} `json:"rejected"`
}

// prepareData creates an application and an API key through the console API.
func prepareData(t *testing.T, api *apiClient) (appID, apiKey string) {
	t.Helper()
	var app appJSON
	api.doJSON(http.MethodPost, "/api/v1/apps", testConsoleToken,
		map[string]any{"name": "e2e-app"}, http.StatusCreated, &app)
	require.NotEmpty(t, app.ID)

	var key keyResponse
	api.doJSON(http.MethodPost, "/api/v1/apps/"+app.ID+"/keys", testConsoleToken,
		map[string]any{"env": "prod"}, http.StatusCreated, &key)
	require.True(t, strings.HasPrefix(key.Plaintext, "gl_prod_"), key.Plaintext)
	return app.ID, key.Plaintext
}

// logLevels is the level of test log record i: every 10th ERROR, every 5th WARN,
// the rest INFO (60 hot records out of 300).
func logLevel(i int) string {
	switch {
	case i%10 == 0:
		return "ERROR"
	case i%5 == 0:
		return "WARN"
	default:
		return "INFO"
	}
}

// sendLogs ingests n log records of service at event time ts.
func sendLogs(t *testing.T, api *apiClient, apiKey, service string, n int, ts time.Time) {
	t.Helper()
	records := make([]any, 0, n)
	for i := 0; i < n; i++ {
		records = append(records, map[string]any{
			"ts_us":  ts.UnixMicro() + int64(i),
			"level":  logLevel(i),
			"msg":    fmt.Sprintf("e2e-%s-%03d", strings.ToLower(logLevel(i)), i),
			"logger": "test.logger",
		})
	}
	var res ingestResult
	api.doJSON(http.MethodPost, "/api/v1/ingest/logs", apiKey, ingestBatch{
		V:        1,
		BatchID:  kernel.NewSegmentID(),
		Resource: map[string]any{"service": service, "instance": "pod-1", "env": "test"},
		Logs:     records,
	}, http.StatusAccepted, &res)
	require.Empty(t, res.Rejected)
	require.Equal(t, n, res.Accepted)
}

// sendSpans ingests a root span and a child span of a trace.
func sendSpans(t *testing.T, api *apiClient, apiKey, service string, traceID kernel.TraceID, start time.Time) {
	t.Helper()
	spans := []any{
		map[string]any{
			"trace_id": traceID, "span_id": "00f067aa0ba902b7", "parent_span_id": "",
			"name": "POST /orders", "kind": "SERVER",
			"start_us": start.UnixMicro(), "duration_us": 53456,
			"status": "ERROR", "status_message": "SQLTimeoutException",
			"attrs": map[string]any{"http.method": "POST", "http.status_code": 500},
		},
		map[string]any{
			"trace_id": traceID, "span_id": "1111111111111111", "parent_span_id": "00f067aa0ba902b7",
			"name": "db.query", "kind": "CLIENT",
			"start_us": start.Add(10 * time.Millisecond).UnixMicro(), "duration_us": 40000,
			"status": "UNSET", "attrs": map[string]any{},
		},
	}
	var res ingestResult
	api.doJSON(http.MethodPost, "/api/v1/ingest/spans", apiKey, ingestBatch{
		V:        1,
		BatchID:  kernel.NewSegmentID(),
		Resource: map[string]any{"service": service, "instance": "pod-1"},
		Spans:    spans,
	}, http.StatusAccepted, &res)
	require.Equal(t, 2, res.Accepted)
}

// queryLogs calls GET /api/v1/logs with an explicit window.
func queryLogs(t *testing.T, api *apiClient, query string) logPage {
	t.Helper()
	var page logPage
	api.doJSON(http.MethodGet, "/api/v1/logs?"+query, testConsoleToken, nil, http.StatusOK, &page)
	return page
}

// flushChunker calls the development flush hook.
func flushChunker(t *testing.T, api *apiClient) {
	t.Helper()
	api.doJSON(http.MethodPost, "/api/v1/ops/flush", testConsoleToken, nil, http.StatusOK, nil)
}

// pendingEntries sums the delivered-but-unacked entries of every group.
func pendingEntries(t *testing.T, env *testEnv, partitions int, groups ...string) int64 {
	t.Helper()
	buf, err := buffer.NewRedis(env.redis, redisx.NewKeys(env.prefix), buffer.Config{
		Partitions: partitions, Groups: groups,
	})
	require.NoError(t, err)
	stats, err := buf.Stats(context.Background())
	require.NoError(t, err)
	var pending int64
	for _, p := range stats.Partitions {
		for _, g := range p.Groups {
			pending += g.Pending
		}
	}
	return pending
}

func TestFullServerEndToEnd(t *testing.T) {
	env := newTestEnv(t, "e2e")
	cfg := testConfig(env, config.Roles(config.AllRoles()))

	beforeGoroutines := runtime.NumGoroutine()
	app := startApp(t, cfg, Options{AutoMigrate: true, Dev: true})
	api := newAPIClient(t, app)

	// --- operational endpoints -------------------------------------------------
	var ready struct {
		Status string `json:"status"`
		Checks []struct {
			Name   string `json:"name"`
			Status string `json:"status"`
			Error  string `json:"error"`
		} `json:"checks"`
	}
	api.doJSON(http.MethodGet, "/readyz", "", nil, http.StatusOK, &ready)
	require.Contains(t, []string{"ok", "warning"}, ready.Status)
	names := make([]string, len(ready.Checks))
	for i, c := range ready.Checks {
		names[i] = c.Name
	}
	require.Subset(t, names, []string{"mysql", "redis", "store", "buffer", "day_tables"})

	status, metricsBody := api.do(http.MethodGet, "/metrics", "", nil)
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, string(metricsBody), "golog_buffer_len")
	require.Contains(t, string(metricsBody), "golog_hot_missing_tables")

	// Console auth is enforced.
	status, body := api.do(http.MethodGet, "/api/v1/logs?from=1&to=2", "", nil)
	require.Equal(t, http.StatusUnauthorized, status)
	require.Contains(t, string(body), "UNAUTHORIZED")

	// The embedded Web UI is served with SPA fallback.
	status, uiBody := api.do(http.MethodGet, "/", "", nil)
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, string(uiBody), "<html")
	status, uiBody = api.do(http.MethodGet, "/logs", "", nil)
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, string(uiBody), "<html")

	// Unknown API paths are JSON 404, not the SPA.
	status, body = api.do(http.MethodGet, "/api/v1/nope", testConsoleToken, nil)
	require.Equal(t, http.StatusNotFound, status)
	require.Contains(t, string(body), "NOT_FOUND")

	appID, apiKey := prepareData(t, api)

	// --- ingest and hot path ---------------------------------------------------
	now := time.Now()
	eventTS := now.Add(-10 * time.Minute)
	sendLogs(t, api, apiKey, "e2e-svc", 300, eventTS)
	traceID := kernel.NewTraceID()
	sendSpans(t, api, apiKey, "e2e-svc", traceID, eventTS)
	tailService := "e2e-tail-" + kernel.NewSegmentID()[:8]

	hotFrom := now.Add(-time.Hour).UnixMilli()
	hotTo := now.Add(time.Second).UnixMilli()
	hotQuery := fmt.Sprintf("from=%d&to=%d&service=e2e-svc&level_min=WARN&limit=1000", hotFrom, hotTo)

	var hot logPage
	waitFor(t, 30*time.Second, "WARN+ logs in the hot tables", func() error {
		hot = queryLogs(t, api, hotQuery)
		if len(hot.Items) < 60 {
			return fmt.Errorf("hot items = %d, want 60", len(hot.Items))
		}
		return nil
	})
	require.Equal(t, "hot", hot.Stats.Path)
	for _, item := range hot.Items {
		require.Contains(t, []string{"WARN", "ERROR", "FATAL"}, item.Level)
	}

	// --- trace assembly --------------------------------------------------------
	detailPath := fmt.Sprintf("/api/v1/traces/%s?from=%d&to=%d", traceID, hotFrom, hotTo)
	var trace tracePage
	waitFor(t, 30*time.Second, "trace detail with two spans", func() error {
		// Poll with a raw status check: the spans of the trace are indexed by the
		// HotIndexer a moment after the logs, so a 404 here is a retryable
		// "not indexed yet" (on a loaded machine it can take a few hundred ms).
		status, data := api.do(http.MethodGet, detailPath, testConsoleToken, nil)
		if status != http.StatusOK {
			return fmt.Errorf("%s returned %d: %s", detailPath, status, string(data))
		}
		if err := json.Unmarshal(data, &trace); err != nil {
			return err
		}
		if trace.SpanCount < 2 {
			return fmt.Errorf("span_count = %d, want 2", trace.SpanCount)
		}
		return nil
	})
	require.Equal(t, string(traceID), trace.TraceID)
	require.Len(t, trace.Spans, 2)
	require.Equal(t, "POST /orders", trace.Spans[0].Name)
	require.Equal(t, 0, trace.Spans[0].Depth)
	require.Equal(t, "00f067aa0ba902b7", trace.Spans[1].ParentSpanID)
	require.Equal(t, 1, trace.Spans[1].Depth)

	// --- cold path after a forced chunker flush --------------------------------
	coldFrom := now.Add(-20 * time.Minute).UnixMilli()
	coldTo := now.Add(-6 * time.Minute).UnixMilli()
	coldQuery := fmt.Sprintf("from=%d&to=%d&service=e2e-svc&level_min=DEBUG&limit=1000", coldFrom, coldTo)
	waitFor(t, 45*time.Second, "INFO+ logs in the cold path", func() error {
		flushChunker(t, api)
		page := queryLogs(t, api, coldQuery)
		if len(page.Items) < 300 {
			return fmt.Errorf("cold items = %d (path %s), want 300", len(page.Items), page.Stats.Path)
		}
		return nil
	})
	cold := queryLogs(t, api, coldQuery)
	require.Equal(t, "cold", cold.Stats.Path)
	infos := 0
	for _, item := range cold.Items {
		if item.Level == "INFO" {
			infos++
		}
	}
	require.Greater(t, infos, 0, "cold path must return INFO records the hot tables do not hold")
	// Cold and hot must agree on the hot subset.
	require.GreaterOrEqual(t, len(cold.Items), len(hot.Items))

	// --- Storage usage ---------------------------------------------------------
	// The flushed segments and the hot rows of the e2e application are
	// attributed to it; the database always reports its metadata tables.
	var usage struct {
		Totals struct {
			DatabaseBytes    int64 `json:"database_bytes"`
			ObjectStoreBytes int64 `json:"object_store_bytes"`
			TotalBytes       int64 `json:"total_bytes"`
		} `json:"totals"`
		Database    struct{ Available bool } `json:"database"`
		ObjectStore struct {
			Available   bool  `json:"available"`
			StoredBytes int64 `json:"stored_bytes"`
		} `json:"object_store"`
		Redis struct {
			Available bool  `json:"available"`
			UsedBytes int64 `json:"used_bytes"`
		} `json:"redis"`
		Apps []struct {
			AppID       string `json:"app_id"`
			Name        string `json:"name"`
			ObjectBytes int64  `json:"object_bytes"`
			Services    []struct {
				Service string `json:"service"`
			} `json:"services"`
		} `json:"apps"`
	}
	api.doJSON(http.MethodGet, "/api/v1/storage/usage?refresh=true", testConsoleToken, nil, http.StatusOK, &usage)
	require.True(t, usage.Database.Available)
	require.True(t, usage.ObjectStore.Available)
	require.Positive(t, usage.ObjectStore.StoredBytes, "flushed segments occupy the object store")
	require.Positive(t, usage.Totals.DatabaseBytes)
	require.Equal(t, usage.Totals.DatabaseBytes+usage.Totals.ObjectStoreBytes, usage.Totals.TotalBytes)
	require.True(t, usage.Redis.Available)
	require.Positive(t, usage.Redis.UsedBytes)
	var e2eApp bool
	for _, a := range usage.Apps {
		if a.AppID == appID {
			e2eApp = true
			require.Positive(t, a.ObjectBytes, "segments are attributed to the application")
			require.NotEmpty(t, a.Services)
		}
	}
	require.True(t, e2eApp, "the e2e application is listed")

	// --- Live Tail SSE ---------------------------------------------------------
	tailURL := fmt.Sprintf("%s/api/v1/logs/stream?service=%s&level_min=INFO&token=%s",
		api.base, tailService, testConsoleToken)
	sseCtx, sseCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer sseCancel()
	req, err := http.NewRequestWithContext(sseCtx, http.MethodGet, tailURL, nil)
	require.NoError(t, err)
	sseClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := sseClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, resp.Header.Get("Content-Type"), "text/event-stream")
	require.Equal(t, "no", resp.Header.Get("X-Accel-Buffering"))

	// The preamble is flushed before the subscription loop: reading it proves
	// the stream and its watch marker are established.
	reader := bufio.NewReader(resp.Body)
	preamble, err := reader.ReadString('\n')
	require.NoError(t, err)
	require.Contains(t, preamble, "golog live tail")

	tailEvents := make(chan string, 1)
	go func() {
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				close(tailEvents)
				return
			}
			line = strings.TrimRight(line, "\n")
			// Send data lines; the test matches its message.
			if strings.HasPrefix(line, "data: ") {
				select {
				case tailEvents <- strings.TrimPrefix(line, "data: "):
				default:
				}
			}
		}
	}()

	sendLogs(t, api, apiKey, tailService, 1, time.Now())

	waitFor(t, 15*time.Second, "live tail event", func() error {
		select {
		case data, ok := <-tailEvents:
			if !ok {
				return fmt.Errorf("live tail stream closed")
			}
			if !strings.Contains(data, tailService) {
				return fmt.Errorf("unexpected tail payload %s", data)
			}
			return nil
		case <-time.After(200 * time.Millisecond):
			return fmt.Errorf("no live tail event yet")
		}
	})

	// A missing future day table is a warning, not a fatal readiness failure
	// (docs/storage.md §4.2). Drop tomorrow's log table, which no writer uses.
	loc, locErr := time.LoadLocation(cfg.BucketTZ)
	require.NoError(t, locErr)
	tomorrow := time.Now().In(loc).AddDate(0, 0, 1).Format("20060102")
	adminDB, err := sql.Open("mysql", cfg.MySQL.DSN)
	require.NoError(t, err)
	_, err = adminDB.Exec("DROP TABLE `log_hot_" + tomorrow + "`")
	require.NoError(t, err)
	_ = adminDB.Close()
	app.Readiness().Invalidate()
	api.doJSON(http.MethodGet, "/readyz", "", nil, http.StatusOK, &ready)
	require.Equal(t, "warning", ready.Status)
	droppedWarn := false
	for _, c := range ready.Checks {
		if c.Name == "day_tables" {
			require.Equal(t, "failed", c.Status)
			require.NotEmpty(t, c.Error)
			droppedWarn = true
		}
	}
	require.True(t, droppedWarn, "day_tables check must report the missing table")

	// Close the SSE stream before shutting down: the handler exits on client
	// disconnect and Shutdown would otherwise wait for it.
	sseCancel()
	_ = resp.Body.Close()

	// --- graceful shutdown -----------------------------------------------------
	shCtx, shCancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer shCancel()
	require.NoError(t, app.Shutdown(shCtx))
	require.NoError(t, app.Wait())
	// Release the test client's keep-alive connections; they are not leaks of
	// the server.
	api.http.CloseIdleConnections()
	http.DefaultClient.CloseIdleConnections()

	require.Eventually(t, func() bool {
		return pendingEntries(t, env, cfg.Buffer.Partitions, cfg.Buffer.Groups...) == 0
	}, 10*time.Second, 100*time.Millisecond, "buffer must have no pending entries after shutdown")

	// Go's HTTP transport keeps idle S3 connections for its IdleConnTimeout, so
	// the raw goroutine count is not a leak signal; check that no goroutine of a
	// goLogs component (consumer loops, flush loops, buffer consumers) survived.
	leakDeadline := time.Now().Add(10 * time.Second)
	for len(applicationGoroutines()) > 0 && time.Now().Before(leakDeadline) {
		time.Sleep(100 * time.Millisecond)
	}
	if leftovers := applicationGoroutines(); len(leftovers) > 0 {
		t.Logf("goroutine dump:\n%s", goroutineDump())
		require.FailNow(t, "goroutine leak", "still running:\n%s", strings.Join(leftovers, "\n"))
	}
	require.LessOrEqual(t, runtime.NumGoroutine(), beforeGoroutines+20,
		"unexpected goroutine growth (idle HTTP connections are allowed)")
}

// goroutineDump renders the goroutine stacks for leak diagnostics.
func goroutineDump() string {
	var buf bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&buf, 1); err != nil {
		return "pprof: " + err.Error()
	}
	return buf.String()
}

// applicationGoroutines returns the stacks of goroutines that still run inside a
// goLogs application package (background loops, consumers, flushers). Idle
// net/http transport goroutines are excluded on purpose.
func applicationGoroutines() []string {
	var buf bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&buf, 1); err != nil {
		return nil
	}
	markers := []string{
		"internal/logging/application/",
		"internal/query/application/",
		"internal/retention/application/",
		"internal/catalog/application/",
		"internal/ingestion/application/",
		"internal/platform/buffer.",
		"internal/platform/lease.",
		"cmd/golog-server.(*App)",
	}
	var out []string
	for _, block := range strings.Split(buf.String(), "\n\n") {
		for _, marker := range markers {
			if strings.Contains(block, marker) {
				lines := strings.Split(block, "\n")
				out = append(out, lines[0]+" | "+strings.Join(lines[1:min(len(lines), 3)], " "))
				break
			}
		}
	}
	return out
}

func TestStartupFailsFastWithoutTables(t *testing.T) {
	env := newTestEnv(t, "notables")
	cfg := testConfig(env, config.Roles{config.RoleCollector})

	_, err := Start(context.Background(), cfg, Options{LogOutput: testLogger(t)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "missing static tables")
	require.Contains(t, err.Error(), "golog-ddl static")
	require.Contains(t, err.Error(), "--auto-migrate")
}

func TestSplitDeployment(t *testing.T) {
	env := newTestEnv(t, "split")

	collectorCfg := testConfig(env, config.Roles{config.RoleCollector})
	collectorCfg.Node.ID = "f3-node-a"
	workersCfg := testConfig(env, config.Roles{config.RoleChunker, config.RoleIndexer, config.RoleQuery})
	workersCfg.Node.ID = "f3-node-b"
	require.NotEqual(t, collectorCfg.Node.ID, workersCfg.Node.ID)

	// The collector process creates the tables (dev auto-migrate); the worker
	// process then finds them and serves the read side.
	collector := startApp(t, collectorCfg, Options{AutoMigrate: true, Dev: true})
	workers := startApp(t, workersCfg, Options{Dev: true})
	require.NotEqual(t, collector.Addr(), workers.Addr())
	require.NotEqual(t, collector.NodeID(), workers.NodeID(), "each process must claim its own snowflake node id")

	ingestAPI := newAPIClient(t, collector)
	queryAPI := newAPIClient(t, workers)

	// The collector has no console/query API at all (only /healthz,/readyz,/metrics
	// and the ingest endpoints).
	status, _ := ingestAPI.do(http.MethodGet, "/api/v1/logs?from=1&to=2", testConsoleToken, nil)
	require.Equal(t, http.StatusNotFound, status)

	_, apiKey := prepareData(t, queryAPI) // admin API lives on the query node

	now := time.Now()
	eventTS := now.Add(-10 * time.Minute)
	sendLogs(t, ingestAPI, apiKey, "split-svc", 300, eventTS)
	traceID := kernel.NewTraceID()
	sendSpans(t, ingestAPI, apiKey, "split-svc", traceID, eventTS)

	hotQuery := fmt.Sprintf("from=%d&to=%d&service=split-svc&level_min=WARN&limit=1000",
		now.Add(-time.Hour).UnixMilli(), now.Add(time.Second).UnixMilli())
	waitFor(t, 30*time.Second, "WARN+ logs written by the query node's indexer", func() error {
		page := queryLogs(t, queryAPI, hotQuery)
		if len(page.Items) < 60 {
			return fmt.Errorf("hot items = %d, want 60", len(page.Items))
		}
		return nil
	})

	coldQuery := fmt.Sprintf("from=%d&to=%d&service=split-svc&level_min=DEBUG&limit=1000",
		now.Add(-20*time.Minute).UnixMilli(), now.Add(-6*time.Minute).UnixMilli())
	waitFor(t, 45*time.Second, "cold logs written by the worker chunker", func() error {
		flushChunker(t, queryAPI) // the chunker runs on the worker node
		page := queryLogs(t, queryAPI, coldQuery)
		if len(page.Items) < 300 {
			return fmt.Errorf("cold items = %d (path %s), want 300", len(page.Items), page.Stats.Path)
		}
		return nil
	})

	shCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	require.NoError(t, collector.Shutdown(shCtx))
	require.NoError(t, workers.Shutdown(shCtx))
	require.NoError(t, collector.Wait())
	require.NoError(t, workers.Wait())

	require.Eventually(t, func() bool {
		return pendingEntries(t, env, workersCfg.Buffer.Partitions, workersCfg.Buffer.Groups...) == 0
	}, 10*time.Second, 100*time.Millisecond, "buffer must have no pending entries after shutdown")
}

// A missing FUTURE hot day table is a warning (docs/storage.md §4.2), never a
// startup failure: a restart or rollout during a late DBA batch must not
// crash-loop the hot-table roles.
func TestStartupToleratesMissingFutureDayTables(t *testing.T) {
	env := newTestEnv(t, "futuretables")

	creator := testConfig(env, config.Roles{config.RoleCollector})
	creator.Node.ID = "f3-future-a"
	startApp(t, creator, Options{AutoMigrate: true, Dev: true}) // creates today..+lookahead

	reader := testConfig(env, config.Roles{config.RoleQuery})
	reader.Node.ID = "f3-future-b"
	reader.Retention.DDLLookaheadDays = creator.Retention.DDLLookaheadDays + 10 // tables that do not exist
	app := startApp(t, reader, Options{Dev: true})                              // production mode: no auto-migrate
	require.NotNil(t, app)
}

// K-01: `backfill-hot` rebuilds the hot rows (WARN+ logs and spans) from the S3
// segments, both for an explicit receive interval and from the gap markers the
// indexer leaves when it skips rows of a missing day table.
func TestBackfillHotRebuildsHotRowsFromSegments(t *testing.T) {
	env := newTestEnv(t, "backfill")
	cfg := testConfig(env, config.Roles(config.AllRoles()))
	app := startApp(t, cfg, Options{AutoMigrate: true, Dev: true})
	api := newAPIClient(t, app)
	_, apiKey := prepareData(t, api)

	now := time.Now()
	eventTS := now.Add(-10 * time.Minute)
	sendLogs(t, api, apiKey, "bf-svc", 100, eventTS)
	traceID := kernel.NewTraceID()
	sendSpans(t, api, apiKey, "bf-svc", traceID, eventTS)

	hotFrom, hotTo := now.Add(-time.Hour).UnixMilli(), now.Add(time.Second).UnixMilli()
	hotQuery := fmt.Sprintf("from=%d&to=%d&service=bf-svc&level_min=WARN&limit=1000", hotFrom, hotTo)
	var want int
	waitFor(t, 30*time.Second, "WARN+ logs in the hot tables", func() error {
		want = len(queryLogs(t, api, hotQuery).Items)
		if want < 20 {
			return fmt.Errorf("hot items = %d", want)
		}
		return nil
	})
	tracePath := fmt.Sprintf("/api/v1/traces/%s?from=%d&to=%d", traceID, hotFrom, hotTo)
	waitFor(t, 30*time.Second, "spans in the hot tables", func() error {
		if status, _ := api.do(http.MethodGet, tracePath, testConsoleToken, nil); status != http.StatusOK {
			return fmt.Errorf("trace status %d", status)
		}
		return nil
	})
	// The segments must be committed before the hot rows can be rebuilt.
	waitFor(t, 45*time.Second, "segments committed", func() error {
		flushChunker(t, api)
		var n int
		db, err := sql.Open("mysql", cfg.MySQL.DSN)
		if err != nil {
			return err
		}
		defer func() { _ = db.Close() }()
		if err := db.QueryRow("SELECT COUNT(*) FROM chunk_manifest WHERE state = 1").Scan(&n); err != nil {
			return err
		}
		if n < 2 {
			return fmt.Errorf("committed segments = %d", n)
		}
		return nil
	})

	db, err := sql.Open("mysql", cfg.MySQL.DSN)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	wipeHot := func() {
		for _, prefix := range []string{"log_hot_%", "span_hot_%"} {
			rows, err := db.Query("SHOW TABLES LIKE '" + prefix + "'")
			require.NoError(t, err)
			var tables []string
			for rows.Next() {
				var name string
				require.NoError(t, rows.Scan(&name))
				tables = append(tables, name)
			}
			require.NoError(t, rows.Err())
			_ = rows.Close()
			for _, name := range tables {
				_, err := db.Exec("DELETE FROM `" + name + "`")
				require.NoError(t, err)
			}
		}
	}
	hotCount := func() int { return len(queryLogs(t, api, hotQuery).Items) }
	// The trace detail merges hot and cold, so count the hot span rows directly.
	hotSpanRows := func() int {
		rows, err := db.Query("SHOW TABLES LIKE 'span_hot_%'")
		require.NoError(t, err)
		var tables []string
		for rows.Next() {
			var name string
			require.NoError(t, rows.Scan(&name))
			tables = append(tables, name)
		}
		_ = rows.Close()
		total := 0
		for _, name := range tables {
			var n int
			require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM `"+name+"`").Scan(&n))
			total += n
		}
		return total
	}

	// 1. explicit interval
	wipeHot()
	require.Equal(t, 0, hotCount(), "the hot rows are gone")
	require.Zero(t, hotSpanRows())
	var out bytes.Buffer
	err = runBackfill(context.Background(), cfg, backfillOptions{
		from: now.Add(-time.Hour).Format(time.RFC3339), to: now.Add(time.Minute).Format(time.RFC3339),
	}, testLogger(t), &out)
	require.NoError(t, err, out.String())
	require.Equal(t, want, hotCount(), "WARN+ rows are back: %s", out.String())
	require.Equal(t, 2, hotSpanRows(), "spans are back")

	// dry run writes nothing
	wipeHot()
	require.NoError(t, runBackfill(context.Background(), cfg, backfillOptions{
		from: now.Add(-time.Hour).Format(time.RFC3339), to: now.Add(time.Minute).Format(time.RFC3339), dryRun: true,
	}, testLogger(t), io.Discard))
	require.Equal(t, 0, hotCount())
	require.Zero(t, hotSpanRows())

	// 2. gap markers: replayed and removed
	// The indexer's OnSkipped hook persists the marker.
	app.recordHotGap(indexer.SkippedGap{Kind: buffer.KindLog, Partition: 0, Rows: 1,
		FromUS: now.Add(-30 * time.Minute).UnixMicro(), ToUS: now.Add(time.Minute).UnixMicro()})
	var stored int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM sys_meta WHERE meta_key LIKE ?", hotGapPrefix+"%").Scan(&stored))
	require.Equal(t, 1, stored, "the skip is recorded as a marker")
	out.Reset()
	require.NoError(t, runBackfill(context.Background(), cfg, backfillOptions{gaps: true}, testLogger(t), &out), out.String())
	require.Equal(t, want, hotCount())
	var markers int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM sys_meta WHERE meta_key LIKE ?", hotGapPrefix+"%").Scan(&markers))
	require.Zero(t, markers, "the marker is removed after a successful backfill")

	// no markers: nothing to do
	out.Reset()
	require.NoError(t, runBackfill(context.Background(), cfg, backfillOptions{gaps: true}, testLogger(t), &out))
	require.Contains(t, out.String(), "nothing to backfill")
}
