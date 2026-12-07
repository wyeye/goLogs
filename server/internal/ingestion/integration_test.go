package ingestion

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/internal/ingestion/internal/testfakes"
	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

var integrationNow = time.Date(2025, 1, 1, 3, 4, 5, 0, time.UTC)

// redisFixture is the isolated Redis namespace of one integration test.
type redisFixture struct {
	client redis.UniversalClient
	keys   redisx.Keys
	prefix string
}

// newRedisFixture connects to the shared dev Redis with a task-local key prefix
// and removes every key it creates on cleanup (COMMON §3).
func newRedisFixture(t *testing.T) *redisFixture {
	t.Helper()
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set")
	}
	c := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		t.Skipf("Redis not reachable at %s: %v", addr, err)
	}
	prefix := fmt.Sprintf("golog:test:f3:ingest:%d:", time.Now().UnixNano())
	f := &redisFixture{client: c, keys: redisx.NewKeys(prefix), prefix: prefix}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		iter := c.Scan(cleanupCtx, 0, prefix+"*", 200).Iterator()
		for iter.Next(cleanupCtx) {
			_ = c.Del(cleanupCtx, iter.Val()).Err()
		}
		_ = c.Close()
	})
	return f
}

// collector is a running Collector wired with real Redis.
type collector struct {
	svc  *Service
	buf  buffer.Buffer
	srv  *httptest.Server
	f    *redisFixture
	auth *testfakes.Auth
}

// newCollector builds a Collector with a real Redis buffer, dedupe, quota and
// tail. mutate adapts the config; wrap adapts the buffer.
func newCollector(t *testing.T, f *redisFixture, mutate func(*Config), wrap func(buffer.Buffer) buffer.Buffer) *collector {
	t.Helper()
	b, err := buffer.NewRedis(f.client, f.keys, buffer.Config{Partitions: 2})
	require.NoError(t, err)
	var depBuffer buffer.Buffer = b
	if wrap != nil {
		depBuffer = wrap(b)
	}
	snow, err := kernel.NewSnowflake(1)
	require.NoError(t, err)
	auth := &testfakes.Auth{Identity: domain.AppIdentity{AppID: 7, AppName: "acme"}}
	cfg := Config{
		Partitions:          2,
		QuotaEnabled:        true,
		TailEnabled:         true,
		RateLimitEnabled:    false,
		BackpressureEnabled: true,
		MaxPartitionLen:     1000,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	svc, err := NewService(cfg, Deps{
		Auth:   auth,
		Buffer: depBuffer,
		Redis:  f.client,
		Keys:   f.keys,
		IDs:    snow,
		Clock:  kernel.NewFakeClock(integrationNow),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	mux := http.NewServeMux()
	svc.Routes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &collector{svc: svc, buf: b, srv: srv, f: f, auth: auth}
}

func (c *collector) post(t *testing.T, path string, body []byte, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, c.srv.URL+path, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Authorization", "Bearer "+testfakes.Key)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := c.srv.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp, out
}

// logsBody builds a native log batch of n records.
func logsBody(t *testing.T, batchID string, n int) []byte {
	t.Helper()
	recs := make([]any, n)
	for i := range recs {
		recs[i] = map[string]any{
			"ts_us":  integrationNow.UnixMicro() + int64(i),
			"level":  "INFO",
			"msg":    fmt.Sprintf("message-%d", i),
			"fields": map[string]any{"i": i},
		}
	}
	b, err := json.Marshal(map[string]any{
		"v":        1,
		"batch_id": batchID,
		"resource": map[string]any{"service": "order-svc", "instance": "pod-1"},
		"logs":     recs,
	})
	require.NoError(t, err)
	return b
}

// readEntry reads one entry of the given partition with a deadline.
func readEntry(t *testing.T, b buffer.Buffer, partition int) buffer.Entry {
	t.Helper()
	consumer, err := b.NewConsumer("chunker", partition, "f3-e2e")
	require.NoError(t, err)
	t.Cleanup(func() { _ = consumer.Close() })
	ctx := context.Background()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		entries, err := consumer.Read(ctx, 10, 200*time.Millisecond)
		require.NoError(t, err)
		if len(entries) > 0 {
			// Ack so the entry is not re-delivered to the next consumer's
			// recovery phase (buffer semantics, docs/architecture.md §3.1).
			require.NoError(t, consumer.Ack(ctx, entries[0].ID))
			return entries[0]
		}
	}
	t.Fatal("no buffer entry within 5s")
	return buffer.Entry{}
}

func TestEndToEndRedisBuffer(t *testing.T) {
	f := newRedisFixture(t)
	c := newCollector(t, f, nil, nil)
	c.auth.Identity.QuotaDailyBytes = func() *int64 { v := int64(1 << 20); return &v }()
	ctx := context.Background()

	const n = 25
	body := logsBody(t, "b-e2e", n)
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, err := zw.Write(body)
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	resp, out := c.post(t, "/api/v1/ingest/logs", gz.Bytes(), map[string]string{
		"Content-Encoding": "gzip",
		"X-Golog-Batch-Id": "b-e2e",
	})
	require.Equal(t, http.StatusAccepted, resp.StatusCode, string(out))
	var result struct {
		Accepted int                `json:"accepted"`
		Rejected []domain.Rejection `json:"rejected"`
	}
	require.NoError(t, json.Unmarshal(out, &result))
	require.Equal(t, n, result.Accepted)
	require.Empty(t, result.Rejected)

	// The dedupe marker of buffer part 0 and the quota counter live in the
	// task-local namespace (R1-007/R1-008: one marker per batch part).
	require.Equal(t, int64(1), f.client.Exists(ctx, f.keys.Join("batch", "7", "b-e2e", "0")).Val())
	require.Equal(t, int64(1), f.client.Exists(ctx, f.keys.Join("quota", "7", "20250101")).Val())

	// Consume the entry from the real Redis stream.
	partition := buffer.PartitionFor("order-svc", "pod-1", c.buf.Partitions(), false)
	entry := readEntry(t, c.buf, partition)
	require.Equal(t, buffer.KindLog, entry.Kind)
	require.Equal(t, "order-svc", entry.Service)
	require.Equal(t, integrationNow.UnixMicro(), entry.RecvUS)
	require.Equal(t, n, entry.Count)

	lines := strings.Split(strings.TrimSuffix(string(entry.Payload), "\n"), "\n")
	require.Len(t, lines, n)
	var prevID int64
	for i, line := range lines {
		var rec logdomain.LogRecord
		require.NoError(t, json.Unmarshal([]byte(line), &rec))
		require.Equal(t, fmt.Sprintf("message-%d", i), rec.Msg)
		require.Equal(t, integrationNow.UnixMicro()+int64(i), rec.TsUS)
		require.Equal(t, kernel.LevelInfo, rec.Level)
		require.Equal(t, "order-svc", rec.Service)
		require.Equal(t, "pod-1", rec.Instance)
		require.Equal(t, integrationNow.UnixMicro(), rec.RecvUS)
		require.NotZero(t, rec.ID)
		require.Greater(t, int64(rec.ID), prevID, "ids are strictly increasing")
		prevID = int64(rec.ID)
	}

	// A retry of the same batch is a duplicate and writes nothing.
	resp, out = c.post(t, "/api/v1/ingest/logs", gz.Bytes(), map[string]string{
		"Content-Encoding": "gzip",
		"X-Golog-Batch-Id": "b-e2e",
	})
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
	var dup struct {
		Accepted  int  `json:"accepted"`
		Duplicate bool `json:"duplicate"`
	}
	require.NoError(t, json.Unmarshal(out, &dup))
	require.True(t, dup.Duplicate)
	require.Zero(t, dup.Accepted)
	consumer, err := c.buf.NewConsumer("chunker", partition, "f3-dup")
	require.NoError(t, err)
	defer consumer.Close()
	entries, err := consumer.Read(ctx, 10, 300*time.Millisecond)
	require.NoError(t, err)
	require.Empty(t, entries, "a duplicate batch must not append entries")
}

func TestRedisDedupeRollbackOnAppendFailure(t *testing.T) {
	f := newRedisFixture(t)
	fb := &failingBuffer{}
	c := newCollector(t, f, nil, func(b buffer.Buffer) buffer.Buffer {
		fb.Buffer = b
		return fb
	})
	ctx := context.Background()
	body := logsBody(t, "b-rollback", 3)

	fb.setFailing(true)
	resp, out := c.post(t, "/api/v1/ingest/logs", body, map[string]string{"X-Golog-Batch-Id": "b-rollback"})
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode, string(out))
	require.Equal(t, int64(0), f.client.Exists(ctx, f.keys.Join("batch", "7", "b-rollback", "0")).Val(),
		"the dedupe marker must be released so the SDK retry is not a duplicate")

	// The retry succeeds instead of being reported as a duplicate.
	fb.setFailing(false)
	resp, out = c.post(t, "/api/v1/ingest/logs", body, map[string]string{"X-Golog-Batch-Id": "b-rollback"})
	require.Equal(t, http.StatusAccepted, resp.StatusCode, string(out))
	var result struct {
		Accepted  int  `json:"accepted"`
		Duplicate bool `json:"duplicate"`
	}
	require.NoError(t, json.Unmarshal(out, &result))
	require.Equal(t, 3, result.Accepted)
	require.False(t, result.Duplicate)
}

// failingBuffer simulates a Redis write outage.
type failingBuffer struct {
	buffer.Buffer
	mu      sync.Mutex
	failing bool
}

func (f *failingBuffer) setFailing(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failing = v
}

func (f *failingBuffer) Append(ctx context.Context, partition int, e buffer.Entry) (string, error) {
	f.mu.Lock()
	failing := f.failing
	f.mu.Unlock()
	if failing {
		return "", errors.New("simulated redis append failure")
	}
	return f.Buffer.Append(ctx, partition, e)
}

func TestRedisQuotaExceeded(t *testing.T) {
	f := newRedisFixture(t)
	c := newCollector(t, f, nil, nil)
	c.auth.Identity.QuotaDailyBytes = func() *int64 { v := int64(10); return &v }()

	resp, out := c.post(t, "/api/v1/ingest/logs", logsBody(t, "b-quota", 2), nil)
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	require.Equal(t, "quota", resp.Header.Get("X-Golog-Reason"))
	require.NotEmpty(t, resp.Header.Get("Retry-After"))
	var errResp struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeQuotaExceeded, errResp.Error.Code)

	used, err := redisx.NewQuota(f.client, f.keys).Used(context.Background(), 7, "20250101")
	require.NoError(t, err)
	require.Zero(t, used, "an over-quota increment is rolled back")

	// The retryable 429 releases the batch dedupe key (a real DEL), so the SDK
	// retry is accepted once the quota allows it.
	require.Equal(t, int64(0), f.client.Exists(context.Background(), f.keys.Join("batch", "7", "b-quota")).Val())
	c.auth.Identity.QuotaDailyBytes = nil
	resp, out = c.post(t, "/api/v1/ingest/logs", logsBody(t, "b-quota", 2), nil)
	require.Equal(t, http.StatusAccepted, resp.StatusCode, string(out))
	var ok struct {
		Accepted  int  `json:"accepted"`
		Duplicate bool `json:"duplicate"`
	}
	require.NoError(t, json.Unmarshal(out, &ok))
	require.Equal(t, 2, ok.Accepted)
	require.False(t, ok.Duplicate)
}

func TestRedisLiveTail(t *testing.T) {
	f := newRedisFixture(t)
	c := newCollector(t, f, nil, nil)
	ctx := context.Background()

	tail := redisx.NewTail(f.client, f.keys)
	require.NoError(t, tail.MarkWatched(ctx, "order-svc", 30*time.Second))
	messages, closeSub, err := tail.Subscribe(ctx, []string{"order-svc"})
	require.NoError(t, err)
	defer func() { _ = closeSub() }()

	resp, _ := c.post(t, "/api/v1/ingest/logs", logsBody(t, "b-tail", 2), nil)
	require.Equal(t, http.StatusAccepted, resp.StatusCode)

	select {
	case msg := <-messages:
		require.Equal(t, "order-svc", msg.Service)
		var rec map[string]any
		require.NoError(t, json.Unmarshal(msg.Payload, &rec))
		require.Equal(t, "message-0", rec["msg"])
		require.Equal(t, "INFO", rec["level"])
		require.NotEmpty(t, rec["id"])
	case <-time.After(5 * time.Second):
		t.Fatal("no live tail message")
	}
}

func TestEndToEndSpans(t *testing.T) {
	f := newRedisFixture(t)
	c := newCollector(t, f, nil, nil)
	body, err := json.Marshal(map[string]any{
		"v":        1,
		"batch_id": "sp-e2e",
		"resource": map[string]any{"service": "order-svc", "instance": "pod-1"},
		"spans": []any{map[string]any{
			"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0ba902b7",
			"name": "POST /orders", "kind": "SERVER", "start_us": integrationNow.UnixMicro(),
			"duration_us": 1000, "status": "OK",
		}},
	})
	require.NoError(t, err)
	resp, out := c.post(t, "/api/v1/ingest/spans", body, nil)
	require.Equal(t, http.StatusAccepted, resp.StatusCode, string(out))

	partition := buffer.PartitionFor("order-svc", "pod-1", c.buf.Partitions(), false)
	entry := readEntry(t, c.buf, partition)
	require.Equal(t, buffer.KindSpan, entry.Kind)
	require.Equal(t, 1, entry.Count)
}

func TestHealthIndependent(t *testing.T) {
	// Without Redis the Service must still be constructible when the Redis
	// features are disabled, so operators can run a degraded collector.
	clock := kernel.NewFakeClock(integrationNow)
	snow, err := kernel.NewSnowflake(1)
	require.NoError(t, err)
	svc, err := NewService(Config{}, Deps{
		Auth:   &testfakes.Auth{Identity: domain.AppIdentity{AppID: 7, AppName: "acme"}},
		Buffer: testfakes.NewBuffer(2),
		IDs:    snow,
		Clock:  clock,
	})
	require.NoError(t, err)
	mux := http.NewServeMux()
	svc.Routes(mux)
}
