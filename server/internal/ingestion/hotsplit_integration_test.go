package ingestion

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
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

// perfr2RedisPrefix is this task's isolated Redis namespace (COMMON.md §3).
const perfr2RedisPrefix = "golog:test:perfr2:ingest:"

// fixedHotLevel is a HotLevelResolver returning one level (the production wiring
// uses the retention provider the HotIndexer also uses).
type fixedHotLevel kernel.Level

// HotMinLevel implements application.HotLevelResolver.
func (f fixedHotLevel) HotMinLevel(context.Context, string) kernel.Level { return kernel.Level(f) }

// newPerfR2Fixture connects to the dev Redis under a unique perfr2 key prefix and
// removes every key it creates.
func newPerfR2Fixture(t *testing.T) *redisFixture {
	t.Helper()
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set")
	}
	c := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, c.Ping(ctx).Err())
	prefix := fmt.Sprintf("%s%d:", perfr2RedisPrefix, time.Now().UnixNano())
	f := &redisFixture{client: c, keys: redisx.NewKeys(prefix), prefix: prefix}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ccancel()
		iter := c.Scan(cctx, 0, prefix+"*", 200).Iterator()
		for iter.Next(cctx) {
			_ = c.Del(cctx, iter.Val()).Err()
		}
		_ = c.Close()
	})
	return f
}

// newHotSplitCollector wires a Collector to a real Redis buffer with the R2 hot
// split (on or off) and the given payload codec.
func newHotSplitCollector(t *testing.T, f *redisFixture, hotSplit bool, compression string) *collector {
	t.Helper()
	b, err := buffer.NewRedis(f.client, f.keys, buffer.Config{
		Partitions:       2,
		Groups:           []string{buffer.GroupChunker, buffer.GroupIndexer},
		HotSplit:         hotSplit,
		Compression:      compression,
		CompressMinBytes: 1, // compress even the small test batches
	})
	require.NoError(t, err)
	snow, err := kernel.NewSnowflake(1)
	require.NoError(t, err)
	cfg := Config{
		Partitions:          2,
		HotSplit:            hotSplit,
		RateLimitEnabled:    false,
		BackpressureEnabled: true,
		MaxPartitionLen:     1000,
	}
	svc, err := NewService(cfg, Deps{
		Auth:     &testfakes.Auth{Identity: domain.AppIdentity{AppID: 7, AppName: "acme"}},
		Buffer:   b,
		IDs:      snow,
		Clock:    kernel.NewFakeClock(integrationNow),
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		HotLevel: fixedHotLevel(kernel.LevelWarn),
	})
	require.NoError(t, err)
	mux := http.NewServeMux()
	svc.Routes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &collector{svc: svc, buf: b, srv: srv, f: f}
}

// hotLogsBody builds a log batch with one record per level.
func hotLogsBody(t *testing.T, batchID string, nowUS int64) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"v":        1,
		"batch_id": batchID,
		"resource": map[string]any{"service": "order-svc", "instance": "pod-1"},
		"logs": []any{
			map[string]any{"ts_us": nowUS, "level": "info", "msg": "cold-only"},
			map[string]any{"ts_us": nowUS, "level": "WARN", "msg": "hot-warn"},
			map[string]any{"ts_us": nowUS, "level": "ERROR", "msg": "hot-error"},
		},
	})
	require.NoError(t, err)
	return body
}

// readEntryOfGroup reads one entry of a partition from the given consumer group.
func readEntryOfGroup(t *testing.T, b buffer.Buffer, group string, partition int) buffer.Entry {
	t.Helper()
	consumer, err := b.NewConsumer(group, partition, "perfr2-"+group)
	require.NoError(t, err)
	t.Cleanup(func() { _ = consumer.Close() })
	ctx := context.Background()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		entries, err := consumer.Read(ctx, 10, 200*time.Millisecond)
		require.NoError(t, err)
		for _, e := range entries {
			require.NoError(t, consumer.Ack(ctx, e.ID))
			return e
		}
	}
	t.Fatalf("no entry of group %s within 5s", group)
	return buffer.Entry{}
}

// TestHotSplitEndToEnd is the ingest half of R2: the collector writes the full
// batch to buf:{p} and, with the split on, only the hot records (WARN+ logs and
// every span) to hot:{p}, whether the payload is raw or zstd-compressed
// (docs/perf-design.md §5 R1 + R2).
func TestHotSplitEndToEnd(t *testing.T) {
	for _, compression := range []string{buffer.CompressionNone, buffer.CompressionZstd} {
		for _, hotSplit := range []bool{false, true} {
			compression, hotSplit := compression, hotSplit
			t.Run(fmt.Sprintf("compression=%s/hot_split=%t", compression, hotSplit), func(t *testing.T) {
				testHotSplitEndToEnd(t, compression, hotSplit)
			})
		}
	}
}

func testHotSplitEndToEnd(t *testing.T, compression string, hotSplit bool) {
	f := newPerfR2Fixture(t)
	c := newHotSplitCollector(t, f, hotSplit, compression)
	ctx := context.Background()
	partition := buffer.PartitionFor("order-svc", "pod-1", c.buf.Partitions(), false)

	resp, out := c.post(t, "/api/v1/ingest/logs", hotLogsBody(t, "b-hot", integrationNow.UnixMicro()), nil)
	require.Equal(t, 202, resp.StatusCode, string(out))
	spanBatch := []byte(`{"v":1,"batch_id":"sp-hot","resource":{"service":"order-svc","instance":"pod-1"},` +
		`"spans":[{"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","name":"POST /orders",` +
		`"kind":"SERVER","start_us":` + fmt.Sprint(integrationNow.UnixMicro()) + `,"duration_us":1000,"status":"OK"},` +
		`{"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"1111111111111111","name":"db.query",` +
		`"kind":"CLIENT","start_us":` + fmt.Sprint(integrationNow.UnixMicro()) + `,"duration_us":500,"status":"OK"}]}`)
	resp, out = c.post(t, "/api/v1/ingest/spans", spanBatch, nil)
	require.Equal(t, 202, resp.StatusCode, string(out))

	// The full stream always carries everything.
	full := readEntryOfGroup(t, c.buf, buffer.GroupChunker, partition)
	require.Equal(t, buffer.KindLog, full.Kind)
	require.Equal(t, 3, full.Count)
	fullSpans := readEntryOfGroup(t, c.buf, buffer.GroupChunker, partition)
	require.Equal(t, buffer.KindSpan, fullSpans.Kind)
	require.Equal(t, 2, fullSpans.Count)

	// The indexer group reads the hot stream when the split is on, and the full
	// stream otherwise.
	indexerLog := readEntryOfGroup(t, c.buf, buffer.GroupIndexer, partition)
	if hotSplit {
		require.Equal(t, 2, indexerLog.Count, "only the WARN+ logs are hot")
		var recs []logdomain.LogRecord
		for _, line := range ndjsonLines(indexerLog.Payload) {
			var rec logdomain.LogRecord
			require.NoError(t, json.Unmarshal([]byte(line), &rec))
			recs = append(recs, rec)
		}
		require.Len(t, recs, 2)
		require.Equal(t, "hot-warn", recs[0].Msg)
		require.Equal(t, "hot-error", recs[1].Msg)
		indexerSpans := readEntryOfGroup(t, c.buf, buffer.GroupIndexer, partition)
		require.Equal(t, 2, indexerSpans.Count, "every span is hot")
	} else {
		require.Equal(t, 3, indexerLog.Count, "without the split the indexer reads the full batch")
	}

	// Both streams really exist (or not) under their hash-tagged keys, and both
	// are compressed when zstd is enabled.
	st, err := c.buf.Stats(ctx)
	require.NoError(t, err)
	hot, hasHot := st.Partitions[partition].Stream(buffer.StreamHot)
	require.Equal(t, hotSplit, hasHot, "the hot stream exists exactly when the split is enabled")
	if hotSplit {
		require.EqualValues(t, 2, hot.Len, "one hot log entry and one hot span entry")
	}
	if compression == buffer.CompressionZstd {
		keys := []string{streamKey(f.keys, buffer.StreamBuf, partition)}
		if hotSplit {
			keys = append(keys, streamKey(f.keys, buffer.StreamHot, partition))
		}
		for _, key := range keys {
			msgs, err := f.client.XRange(ctx, key, "-", "+").Result()
			require.NoError(t, err)
			require.NotEmpty(t, msgs)
			compressed := 0
			for _, m := range msgs {
				if codec, ok := m.Values["codec"]; ok && fmt.Sprint(codec) == "zstd" {
					compressed++
				}
			}
			require.NotZero(t, compressed, "stream %s must store compressed entries", key)
		}
	}
}

// streamKey mirrors buffer's key layout (the package keeps its builder private).
func streamKey(k redisx.Keys, stream string, partition int) string {
	return k.Join(stream, fmt.Sprintf("{%d}", partition))
}

// ndjsonLines splits a payload into non-empty lines.
func ndjsonLines(payload []byte) []string {
	var out []string
	start := 0
	for i, b := range payload {
		if b != '\n' {
			continue
		}
		if i > start {
			out = append(out, string(payload[start:i]))
		}
		start = i + 1
	}
	if start < len(payload) {
		out = append(out, string(payload[start:]))
	}
	return out
}
