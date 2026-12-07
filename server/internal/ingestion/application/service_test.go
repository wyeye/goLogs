package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// ptr returns a pointer to v.
func ptr[T any](v T) *T { return &v }

// logBody builds a native log batch body.
func logBody(t *testing.T, batchID string, records ...map[string]any) []byte {
	t.Helper()
	recs := make([]any, len(records))
	for i, r := range records {
		recs[i] = r
	}
	b, err := json.Marshal(map[string]any{
		"v":        1,
		"batch_id": batchID,
		"resource": map[string]any{"service": "order-svc", "instance": "pod-1", "version": "1.4.2", "env": "prod", "lang": "go"},
		"logs":     recs,
	})
	require.NoError(t, err)
	return b
}

// rec builds one valid log record map at the test clock's event time.
func rec(tsUS int64, level, msg string) map[string]any {
	return map[string]any{"ts_us": tsUS, "level": level, "msg": msg}
}

// decodeEntries decodes every buffer entry payload back into records.
func decodeEntries(t *testing.T, entries []buffer.Entry) []logdomain.LogRecord {
	t.Helper()
	var out []logdomain.LogRecord
	for _, e := range entries {
		for _, line := range strings.Split(strings.TrimSuffix(string(e.Payload), "\n"), "\n") {
			if line == "" {
				continue
			}
			var r logdomain.LogRecord
			require.NoError(t, json.Unmarshal([]byte(line), &r), line)
			out = append(out, r)
		}
	}
	return out
}

func TestIngestLogsAccepted(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	nowUS := testNow.UnixMicro()

	body := logBody(t, "b-1",
		map[string]any{"ts_us": nowUS - 1000, "level": "info", "msg": "m0", "logger": "lg", "thread": "th", "caller": "f.go:1",
			"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0ba902b7",
			"fields": map[string]any{"a": 1}, "error": map[string]any{"type": "E", "message": "m"}},
		map[string]any{"ts_us": nowUS, "level": "WARN", "msg": "m1"},
		map[string]any{"ts_us": nowUS + 1000, "level": "ERROR", "msg": "m2"},
	)
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-1")
	require.Nil(t, perr)
	require.Equal(t, 3, res.Accepted)
	require.Zero(t, res.Dropped)
	require.NotNil(t, res.Rejected)
	require.Empty(t, res.Rejected)
	require.False(t, res.Duplicate)

	entries := td.buffer.snapshot()
	require.Len(t, entries, 1)
	e := entries[0]
	require.Equal(t, buffer.KindLog, e.Kind)
	require.Equal(t, "order-svc", e.Service)
	require.Equal(t, nowUS, e.RecvUS)
	require.Equal(t, 3, e.Count)
	require.LessOrEqual(t, len(e.Payload), buffer.MaxEntryBytes)

	recs := decodeEntries(t, entries)
	require.Len(t, recs, 3)
	for i, r := range recs {
		require.Equal(t, "order-svc", r.Service)
		require.Equal(t, "pod-1", r.Instance)
		require.Equal(t, nowUS, r.RecvUS)
		require.NotZero(t, r.ID, "ids are assigned before the append")
		if i > 0 {
			require.Greater(t, int64(r.ID), int64(recs[i-1].ID), "ids must be strictly increasing")
		}
	}
	require.Equal(t, []string{"m0", "m1", "m2"}, []string{recs[0].Msg, recs[1].Msg, recs[2].Msg})
	require.Equal(t, kernel.LevelInfo, recs[0].Level)
	require.Equal(t, kernel.LevelWarn, recs[1].Level)
	require.Equal(t, kernel.LevelError, recs[2].Level)
	require.Equal(t, kernel.TraceID("4bf92f3577b34da6a3ce929d0e0e4736"), recs[0].TraceID)
	require.Equal(t, "lg", recs[0].Logger)
	require.Equal(t, nowUS-1000, recs[0].TsUS)
	require.Equal(t, "E", recs[0].Error.Type)

	// Metrics and usage.
	require.EqualValues(t, len(body), td.metrics.bytes["acme"])
	require.EqualValues(t, 3, td.metrics.records["log"])
	deltas := td.usage.all()
	require.Len(t, deltas, 1)
	require.EqualValues(t, 3, deltas[0].Records)
	require.EqualValues(t, len(body), deltas[0].Bytes)
	require.EqualValues(t, 1, deltas[0].WarnCount)
	require.EqualValues(t, 1, deltas[0].ErrorCount)
	require.EqualValues(t, hourStartUS(testNow, s.loc), deltas[0].HourUS)
	require.Len(t, td.observer.seen, 1)
	require.Equal(t, "order-svc", td.observer.seen[0].Service)
}

func TestIngestLogsRejections(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	body := logBody(t, "b-rej",
		rec(testNow.UnixMicro(), "INFO", "ok"),
		map[string]any{"ts_us": 1, "level": "NOPE", "msg": "m"},
		map[string]any{"level": "INFO", "msg": "m"},
		map[string]any{"ts_us": 1, "level": "INFO"},
		map[string]any{"ts_us": 1, "level": "INFO", "msg": "m", "span_id": "00f067aa0ba902b7"},
		map[string]any{"ts_us": 1, "level": "INFO", "msg": "m", "fields": []any{1}},
	)
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, 1, res.Accepted)
	require.Equal(t, []domain.Rejection{
		{Index: 1, Reason: domain.ReasonInvalidLevel},
		{Index: 2, Reason: domain.ReasonInvalidTS},
		{Index: 3, Reason: domain.ReasonMissingMsg},
		{Index: 4, Reason: domain.ReasonSpanWithoutTrace},
		{Index: 5, Reason: domain.ReasonInvalidField},
	}, res.Rejected)
	require.EqualValues(t, 1, td.metrics.rejected[domain.ReasonInvalidLevel])
	require.EqualValues(t, 1, td.metrics.rejected[domain.ReasonInvalidField])
}

func TestIngestLogsDuplicate(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	body := logBody(t, "b-dup", rec(testNow.UnixMicro(), "INFO", "once"))

	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, 1, res.Accepted)

	res, perr = s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.True(t, res.Duplicate)
	require.Zero(t, res.Accepted)
	require.NotNil(t, res.Rejected)
	require.Len(t, td.buffer.snapshot(), 1)

	// The X-Golog-Batch-Id header is honoured as well (it is checked before parsing).
	res, perr = s.IngestLogs(context.Background(), testAPIKey, body, "b-dup")
	require.Nil(t, perr)
	require.True(t, res.Duplicate)
	require.Zero(t, res.Accepted)

	// A duplicate detection failure is a backend failure (503).
	td.deduper.err = errors.New("redis down")
	_, perr = s.IngestLogs(context.Background(), testAPIKey, logBody(t, "b-x", rec(testNow.UnixMicro(), "INFO", "m")), "")
	require.NotNil(t, perr)
	require.Equal(t, 503, perr.Status)
	require.Equal(t, domain.CodeBackendUnavailable, perr.Code)
}

func TestIngestLogsAppendFailureReleasesDedupe(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	body := logBody(t, "b-retry", rec(testNow.UnixMicro(), "INFO", "m"))

	td.buffer.appendErr = errors.New("redis append failed")
	_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-retry")
	require.NotNil(t, perr)
	require.Equal(t, 503, perr.Status)
	require.Equal(t, domain.CodeBackendUnavailable, perr.Code)
	// The part marker claimed before the append is rolled back with this
	// attempt's token (R1-007), so the retry is not answered as a duplicate.
	require.Equal(t, []string{"42/b-retry/0"}, td.deduper.forgot)

	// The SDK retry must not be answered as a duplicate.
	td.buffer.appendErr = nil
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-retry")
	require.Nil(t, perr)
	require.Equal(t, 1, res.Accepted)
	require.False(t, res.Duplicate)
}

func TestIngestRetryableFailuresReleaseDedupe(t *testing.T) {
	// A retryable error before the append must not leave a dedupe marker behind,
	// otherwise the SDK retry of the very same batch would be answered as a
	// duplicate. Since the marker is claimed per buffer part right before the
	// append (R1-007), these errors claim nothing at all.
	t.Run("quota", func(t *testing.T) {
		td := newTestDeps(t)
		td.auth.identity.QuotaDailyBytes = ptr[int64](5)
		s := newTestService(t, td, nil)
		body := logBody(t, "b-qretry", rec(testNow.UnixMicro(), "INFO", "m"))

		_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
		require.NotNil(t, perr)
		require.Equal(t, 429, perr.Status)
		require.Empty(t, td.deduper.forgot, "a batch rejected before the append claims no dedupe key")

		td.auth.identity.QuotaDailyBytes = nil
		res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
		require.Nil(t, perr)
		require.Equal(t, 1, res.Accepted)
		require.False(t, res.Duplicate)
	})

	t.Run("backpressure", func(t *testing.T) {
		td := newTestDeps(t)
		s := newTestService(t, td, func(c *Config) {
			c.BackpressureEnabled = true
			c.MaxPartitionLen = 10
		})
		body := logBody(t, "b-bpretry", rec(testNow.UnixMicro(), "INFO", "m"))
		td.buffer.stats = &buffer.Stats{Partitions: []buffer.PartitionStats{{Len: 11}}}
		_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-bpretry")
		require.NotNil(t, perr)
		require.Equal(t, 429, perr.Status)
		require.Empty(t, td.deduper.forgot)

		td.buffer.stats = &buffer.Stats{}
		td.clock.Advance(2 * time.Second)
		res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-bpretry")
		require.Nil(t, perr)
		require.Equal(t, 1, res.Accepted)
	})

	t.Run("parse_error", func(t *testing.T) {
		td := newTestDeps(t)
		s := newTestService(t, td, nil)
		// A malformed body is rejected before any dedupe key is claimed.
		_, perr := s.IngestLogs(context.Background(), testAPIKey, []byte("{"), "b-parse")
		require.NotNil(t, perr)
		require.Equal(t, 400, perr.Status)
		require.Empty(t, td.deduper.forgot)

		res, perr := s.IngestLogs(context.Background(), testAPIKey, logBody(t, "b-parse", rec(testNow.UnixMicro(), "INFO", "m")), "b-parse")
		require.Nil(t, perr)
		require.Equal(t, 1, res.Accepted)
	})

	t.Run("spans_quota", func(t *testing.T) {
		td := newTestDeps(t)
		td.auth.identity.QuotaDailyBytes = ptr[int64](5)
		s := newTestService(t, td, nil)
		body, err := json.Marshal(map[string]any{
			"v":        1,
			"batch_id": "sp-retry",
			"resource": map[string]any{"service": "order-svc", "instance": "pod-1"},
			"spans": []any{map[string]any{
				"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0ba902b7",
				"name": "n", "start_us": testNow.UnixMicro(), "duration_us": 1,
			}},
		})
		require.NoError(t, err)
		_, perr := s.IngestSpans(context.Background(), testAPIKey, body, "")
		require.NotNil(t, perr)
		require.Equal(t, 429, perr.Status)
		require.Empty(t, td.deduper.forgot)

		td.auth.identity.QuotaDailyBytes = nil
		res, perr := s.IngestSpans(context.Background(), testAPIKey, body, "")
		require.Nil(t, perr)
		require.Equal(t, 1, res.Accepted)
	})
}

func TestIngestLogsAuthErrors(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)

	_, perr := s.IngestLogs(context.Background(), "", nil, "")
	require.NotNil(t, perr)
	require.Equal(t, 401, perr.Status)
	require.Equal(t, domain.CodeUnauthorized, perr.Code)

	_, perr = s.IngestLogs(context.Background(), "gl_wrong", nil, "")
	require.Equal(t, 401, perr.Status)

	td.auth.err = domain.ErrAppDisabled
	_, perr = s.IngestLogs(context.Background(), testAPIKey, nil, "")
	require.Equal(t, 403, perr.Status)
	require.Equal(t, domain.CodeForbidden, perr.Code)

	td.auth.err = errors.New("db down")
	_, perr = s.IngestLogs(context.Background(), testAPIKey, nil, "")
	require.Equal(t, 503, perr.Status)
}

func TestIngestLogsSampling(t *testing.T) {
	td := newTestDeps(t)
	td.rules.rules = []domain.SamplingRule{
		{Service: "", LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo, Action: domain.SamplingDrop, Priority: 1},
	}
	s := newTestService(t, td, nil)
	body := logBody(t, "b-sample",
		rec(testNow.UnixMicro(), "DEBUG", "d"),
		rec(testNow.UnixMicro(), "INFO", "i"),
		rec(testNow.UnixMicro(), "WARN", "w"),
		rec(testNow.UnixMicro(), "ERROR", "e"),
		rec(testNow.UnixMicro(), "FATAL", "f"),
	)
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, 3, res.Accepted, "WARN and above are never dropped")
	require.Equal(t, 2, res.Dropped)
	require.EqualValues(t, 2, td.metrics.dropped["sampling_rule"])
	recs := decodeEntries(t, td.buffer.snapshot())
	require.Equal(t, []string{"w", "e", "f"}, []string{recs[0].Msg, recs[1].Msg, recs[2].Msg})
	deltas := td.usage.all()
	require.EqualValues(t, 2, deltas[0].DroppedRecords)
	require.Positive(t, deltas[0].DroppedBytes)

	// No rules source at all keeps everything.
	td2 := newTestDeps(t)
	td2.deps.Rules = nil
	s2 := newTestService(t, td2, nil)
	res, perr = s2.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, 5, res.Accepted)
	require.Zero(t, res.Dropped)

	// A failing rule source keeps everything and does not fail the request.
	td3 := newTestDeps(t)
	td3.rules.err = errors.New("access db down")
	s3 := newTestService(t, td3, nil)
	res, perr = s3.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, 5, res.Accepted)
}

func TestIngestLogsSamplingDeterministic(t *testing.T) {
	newService := func() *Service {
		td := newTestDeps(t)
		td.rules.rules = []domain.SamplingRule{
			{Service: "", LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo, Action: domain.SamplingSample, RatioPPM: 500_000, Priority: 1},
		}
		td.deps.Deduper = nil // dedupe off, so the same batch id is processed twice
		return newTestService(t, td, nil)
	}
	body := logBody(t, "b-ratio") // placeholder, rewritten below
	records := make([]map[string]any, 200)
	for i := range records {
		records[i] = rec(testNow.UnixMicro(), "INFO", fmt.Sprintf("m%d", i))
	}
	body = logBody(t, "b-ratio", records...)

	s := newService()
	first, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	second, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, first.Accepted, second.Accepted, "the same batch id samples identically")
	require.Equal(t, first.Dropped, second.Dropped)
	require.NotZero(t, first.Dropped, "a 50% ratio should drop something from 200 records")
	require.NotZero(t, first.Accepted)
}

func TestIngestLogsRateLimit(t *testing.T) {
	td := newTestDeps(t)
	td.auth.identity.RateLimitBps = ptr[int64](1000)
	s := newTestService(t, td, func(c *Config) { c.RateLimitEnabled = true })

	// 2.5 KiB messages -> ~2.7 KiB request bodies; the bucket capacity is 4 KiB.
	padded := strings.Repeat("x", 2500)
	body := func(id string) []byte {
		return logBody(t, id, rec(testNow.UnixMicro(), "INFO", padded))
	}

	// The bucket starts full, so the first batch fits.
	_, perr := s.IngestLogs(context.Background(), testAPIKey, body("b-rate-1"), "")
	require.Nil(t, perr)

	// The second batch does not fit into the remaining tokens.
	_, perr = s.IngestLogs(context.Background(), testAPIKey, body("b-rate-2"), "")
	require.NotNil(t, perr)
	require.Equal(t, 429, perr.Status)
	require.Equal(t, domain.CodeRateLimited, perr.Code)
	require.Equal(t, "rate", perr.ReasonCode())
	require.Greater(t, perr.RetryAfter, time.Duration(0))

	// Tokens refill with time.
	td.clock.Advance(10 * time.Second)
	_, perr = s.IngestLogs(context.Background(), testAPIKey, body("b-rate-3"), "")
	require.Nil(t, perr)

	// Unlimited rate (nil) never rejects.
	td.auth.identity.RateLimitBps = nil
	_, perr = s.IngestLogs(context.Background(), testAPIKey, body("b-rate-4"), "")
	require.Nil(t, perr)

	// Disabled rate limiting ignores the configured rate.
	td.auth.identity.RateLimitBps = ptr[int64](1)
	s2 := newTestService(t, td, func(c *Config) { c.RateLimitEnabled = false })
	_, perr = s2.IngestLogs(context.Background(), testAPIKey, body("b-rate-5"), "")
	require.Nil(t, perr)
}

func TestIngestLogsQuota(t *testing.T) {
	td := newTestDeps(t)
	td.auth.identity.QuotaDailyBytes = ptr[int64](10)
	s := newTestService(t, td, nil)
	body := logBody(t, "b-quota", rec(testNow.UnixMicro(), "INFO", "m"))
	_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.NotNil(t, perr)
	require.Equal(t, 429, perr.Status)
	require.Equal(t, domain.CodeQuotaExceeded, perr.Code)
	require.Equal(t, "quota", perr.ReasonCode())
	require.Greater(t, perr.RetryAfter, time.Duration(0))
	require.LessOrEqual(t, perr.RetryAfter, DefaultMaxRetryAfter)
	require.Len(t, td.buffer.snapshot(), 0)
	require.Equal(t, "20250101", td.quota.day, "quota day is computed in the bucket timezone")

	// A quota backend error does not block ingestion (the buffer write needs
	// Redis too, so a real outage is reported there).
	td2 := newTestDeps(t)
	td2.auth.identity.QuotaDailyBytes = ptr[int64](1 << 20)
	td2.quota.err = errors.New("script failed")
	s2 := newTestService(t, td2, nil)
	res, perr := s2.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, 1, res.Accepted)
}

func TestIngestLogsBackpressure(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, func(c *Config) {
		c.BackpressureEnabled = true
		c.MaxPartitionLen = 100
	})
	body := func(id string) []byte { return logBody(t, id, rec(testNow.UnixMicro(), "INFO", "m")) }

	// Under the limit: fine.
	_, perr := s.IngestLogs(context.Background(), testAPIKey, body("b-bp-1"), "")
	require.Nil(t, perr)

	// Too many entries in a partition: 429 backpressure.
	td.buffer.mu.Lock()
	td.buffer.stats = &buffer.Stats{Partitions: []buffer.PartitionStats{{Partition: 0, Len: 101}, {Partition: 1, Len: 3}}}
	td.buffer.mu.Unlock()
	td.clock.Advance(2 * 1e9) // expire the stats cache
	_, perr = s.IngestLogs(context.Background(), testAPIKey, body("b-bp-2"), "")
	require.NotNil(t, perr)
	require.Equal(t, 429, perr.Status)
	require.Equal(t, domain.CodeBackpressure, perr.Code)
	require.Equal(t, "backpressure", perr.ReasonCode())

	// Redis memory above the ratio is backpressure too.
	td.buffer.mu.Lock()
	td.buffer.stats = &buffer.Stats{UsedMemoryBytes: 90, MaxMemoryBytes: 100}
	td.buffer.mu.Unlock()
	td.clock.Advance(2 * 1e9)
	_, perr = s.IngestLogs(context.Background(), testAPIKey, body("b-bp-3"), "")
	require.NotNil(t, perr)
	require.Equal(t, domain.CodeBackpressure, perr.Code)

	// Buffer stats errors are not treated as backpressure.
	td.buffer.mu.Lock()
	td.buffer.statsErr = errors.New("redis down")
	td.buffer.mu.Unlock()
	td.clock.Advance(2 * 1e9)
	_, perr = s.IngestLogs(context.Background(), testAPIKey, body("b-bp-4"), "")
	require.Nil(t, perr)
}

func TestIngestLogsBackpressureStatsCached(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, func(c *Config) { c.BackpressureEnabled = true })
	td.buffer.stats = &buffer.Stats{}
	b := &countingBuffer{fakeBuffer: td.buffer}
	td.deps.Buffer = b
	s = newTestService(t, td, func(c *Config) { c.BackpressureEnabled = true })
	for i := 0; i < 3; i++ {
		body := logBody(t, fmt.Sprintf("b-cache-%d", i), rec(testNow.UnixMicro(), "INFO", "m"))
		_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
		require.Nil(t, perr)
	}
	require.Equal(t, 1, b.statsCalls, "buffer stats are cached for StatsTTL")
}

// countingBuffer counts Stats calls.
type countingBuffer struct {
	*fakeBuffer
	statsCalls int
}

func (b *countingBuffer) Stats(ctx context.Context) (buffer.Stats, error) {
	b.statsCalls++
	return b.fakeBuffer.Stats(ctx)
}

func TestIngestLogsLiveTail(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	body := logBody(t, "b-tail",
		rec(testNow.UnixMicro(), "INFO", "tail-me"),
		map[string]any{"ts_us": testNow.UnixMicro(), "level": "ERROR", "msg": "err", "fields": map[string]any{"k": "v"}},
	)

	// Nobody watches the service: nothing is published.
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, 2, res.Accepted)
	require.Zero(t, td.tail.count("order-svc"))

	// Watched: one compact message per record.
	td.tail.mu.Lock()
	td.tail.watched["order-svc"] = true
	td.tail.mu.Unlock()
	td.clock.Advance(1e9)
	_, perr = s.IngestLogs(context.Background(), testAPIKey, logBody(t, "b-tail2", rec(testNow.UnixMicro(), "INFO", "tail-me"),
		map[string]any{"ts_us": testNow.UnixMicro(), "level": "ERROR", "msg": "err", "fields": map[string]any{"k": "v"}}), "")
	require.Nil(t, perr)
	require.Equal(t, 2, td.tail.count("order-svc"))
	payload := td.tail.published["order-svc"][1]
	var msg map[string]any
	require.NoError(t, json.Unmarshal(payload, &msg))
	require.Equal(t, "ERROR", msg["level"])
	require.Equal(t, "err", msg["msg"])
	require.Equal(t, "order-svc", msg["service"])
	require.Equal(t, "pod-1", msg["instance"])
	require.Equal(t, map[string]any{"k": "v"}, msg["fields"])
	require.NotEmpty(t, msg["id"])

	// Publish errors are swallowed.
	td.tail.mu.Lock()
	td.tail.err = errors.New("pubsub down")
	td.tail.mu.Unlock()
	td.clock.Advance(1e9)
	res, perr = s.IngestLogs(context.Background(), testAPIKey, logBody(t, "b-tail3", rec(testNow.UnixMicro(), "INFO", "x")), "")
	require.Nil(t, perr)
	require.Equal(t, 1, res.Accepted)

	// Observer errors are swallowed as well.
	td.observer.err = errors.New("catalog db down")
	res, perr = s.IngestLogs(context.Background(), testAPIKey, logBody(t, "b-tail4", rec(testNow.UnixMicro(), "INFO", "x")), "")
	require.Nil(t, perr)
	require.Equal(t, 1, res.Accepted)
}

func TestIngestSpans(t *testing.T) {
	td := newTestDeps(t)
	// Sampling rules never apply to spans.
	td.rules.rules = []domain.SamplingRule{{Service: "", LevelMin: 0, LevelMax: 0, Action: domain.SamplingDrop, Priority: 1}}
	s := newTestService(t, td, nil)
	nowUS := testNow.UnixMicro()
	body, err := json.Marshal(map[string]any{
		"v":        1,
		"batch_id": "sp-1",
		"resource": map[string]any{"service": "order-svc", "instance": "pod-1"},
		"spans": []any{
			map[string]any{"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0ba902b7", "name": "POST /orders",
				"kind": "SERVER", "start_us": nowUS, "duration_us": 53456, "status": "ERROR", "status_message": "boom",
				"attrs": map[string]any{"http.method": "POST"}},
			map[string]any{"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "1111111111111111", "name": "db.query",
				"start_us": nowUS, "duration_us": -5},
			map[string]any{"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "2222222222222222", "name": "root",
				"start_us": nowUS, "duration_us": 1},
		},
	})
	require.NoError(t, err)

	res, perr := s.IngestSpans(context.Background(), testAPIKey, body, "sp-1")
	require.Nil(t, perr)
	require.Equal(t, 2, res.Accepted)
	require.Zero(t, res.Dropped)
	require.Equal(t, []domain.Rejection{{Index: 1, Reason: domain.ReasonInvalidDuration}}, res.Rejected)

	entries := td.buffer.snapshot()
	require.Len(t, entries, 1)
	require.Equal(t, buffer.KindSpan, entries[0].Kind)
	require.Equal(t, 2, entries[0].Count)
	lines := strings.Split(strings.TrimSuffix(string(entries[0].Payload), "\n"), "\n")
	require.Len(t, lines, 2)
	var sp map[string]any
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &sp))
	require.Equal(t, "SERVER", sp["kind"])
	require.Equal(t, "ERROR", sp["status"])
	require.Equal(t, "POST /orders", sp["name"])
	require.Equal(t, "order-svc", sp["service"])
	require.Equal(t, map[string]any{"http.method": "POST"}, sp["attrs"])
	require.Equal(t, "boom", sp["status_message"])
	require.NotContains(t, sp, "id")

	deltas := td.usage.all()
	require.EqualValues(t, 2, deltas[0].Records)
	require.EqualValues(t, 1, deltas[0].ErrorCount)
	require.EqualValues(t, 2, td.metrics.records["span"])
}

func TestIngestBatchRecordLimit(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, func(c *Config) { c.Limits.MaxRecordsPerBatch = 10 })
	records := make([]json.RawMessage, 11)
	for i := range records {
		records[i] = json.RawMessage(fmt.Sprintf(`{"ts_us":%d,"level":"INFO","msg":"m"}`, testNow.UnixMicro()))
	}
	_, perr := s.IngestLogBatch(context.Background(), td.auth.identity,
		&domain.LogBatch{Version: 1, Resource: domain.Resource{Service: "order-svc", Instance: "pod-1"}, Records: records},
		BatchOptions{Bytes: 100})
	require.NotNil(t, perr)
	require.Equal(t, 413, perr.Status)
	require.Equal(t, domain.CodeBatchTooLarge, perr.Code)
	require.Empty(t, td.buffer.snapshot())
}

func TestIngestEntrySplitting(t *testing.T) {
	td := newTestDeps(t)
	const target = 64 << 10
	s := newTestService(t, td, func(c *Config) {
		c.EntryTargetBytes = target
		c.Limits.MaxRecordsPerBatch = 20_000 // this test deliberately exceeds the protocol batch size
	})

	const n = 10_000
	records := make([]map[string]any, n)
	for i := range records {
		records[i] = rec(testNow.UnixMicro()+int64(i), "INFO", fmt.Sprintf("record-%d", i))
	}
	body := logBody(t, "b-split", records...)
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, n, res.Accepted)

	entries := td.buffer.snapshot()
	require.GreaterOrEqual(t, len(entries), 2, "the batch must be split")
	total := 0
	for _, e := range entries {
		require.LessOrEqual(t, len(e.Payload), target)
		require.LessOrEqual(t, len(e.Payload), buffer.MaxEntryBytes)
		require.LessOrEqual(t, len(e.Payload), 256<<10, "keep test buffers small (host hazard)")
		total += e.Count
	}
	require.Equal(t, n, total)

	recs := decodeEntries(t, entries)
	require.Len(t, recs, n)
	for i := range recs {
		require.Equal(t, fmt.Sprintf("record-%d", i), recs[i].Msg, "record order must be preserved")
		if i > 0 {
			require.Greater(t, int64(recs[i].ID), int64(recs[i-1].ID), "ids must be strictly increasing")
		}
	}
}

func TestPartitioning(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, func(c *Config) { c.SpreadServices = []string{"order-svc"} })
	body := logBody(t, "b-part", rec(testNow.UnixMicro(), "INFO", "m"))
	_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	entries := td.buffer.snapshot()
	require.Len(t, entries, 1)
	want := buffer.PartitionFor("order-svc", "pod-1", td.buffer.Partitions(), true)
	require.Equal(t, want, entries[0].Partition)

	// Without the spread configuration the instance is ignored.
	s2 := newTestService(t, newTestDeps(t), nil)
	td2 := s2.deps.Buffer.(*fakeBuffer)
	_, perr = s2.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, buffer.PartitionFor("order-svc", "pod-1", td2.Partitions(), false), td2.snapshot()[0].Partition)
}

func TestIngestTimeCorrection(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	nowUS := testNow.UnixMicro()
	body := logBody(t, "b-skew",
		rec(nowUS-domain.DefaultPastSkewUS, "INFO", "old-exactly"),
		rec(nowUS-domain.DefaultPastSkewUS-1, "INFO", "too-old"),
		rec(nowUS+domain.DefaultFutureSkewUS, "INFO", "future-exactly"),
		rec(nowUS+domain.DefaultFutureSkewUS+1, "INFO", "too-new"),
	)
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, 4, res.Accepted)
	recs := decodeEntries(t, td.buffer.snapshot())
	require.Equal(t, nowUS-domain.DefaultPastSkewUS, recs[0].TsUS)
	require.False(t, recs[0].Flags.Has(kernel.FlagTsSkewed))
	require.Equal(t, nowUS, recs[1].TsUS)
	require.True(t, recs[1].Flags.Has(kernel.FlagTsSkewed))
	require.Equal(t, nowUS+domain.DefaultFutureSkewUS, recs[2].TsUS)
	require.False(t, recs[2].Flags.Has(kernel.FlagTsSkewed))
	require.Equal(t, nowUS, recs[3].TsUS)
	require.True(t, recs[3].Flags.Has(kernel.FlagTsSkewed))
}

func TestIngestBodySizeLimit(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, func(c *Config) {
		c.Limits.MaxDecompressedBytes = 1024
	})
	body := logBody(t, "b-big", rec(testNow.UnixMicro(), "INFO", strings.Repeat("x", 2048)))
	_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.NotNil(t, perr)
	require.Equal(t, 413, perr.Status)
	require.Equal(t, domain.CodePayloadTooLarge, perr.Code)
}

func TestNewServiceValidation(t *testing.T) {
	td := newTestDeps(t)
	_, err := NewService(Config{}, Deps{})
	require.Error(t, err)

	bad := td.deps
	bad.Auth = nil
	_, err = NewService(Config{}, bad)
	require.Error(t, err)

	bad = td.deps
	bad.Buffer = nil
	_, err = NewService(Config{}, bad)
	require.Error(t, err)

	bad = td.deps
	bad.IDs = nil
	_, err = NewService(Config{}, bad)
	require.Error(t, err)

	_, err = NewService(Config{EntryTargetBytes: buffer.MaxEntryBytes + 1}, td.deps)
	require.Error(t, err)

	_, err = NewService(Config{BucketLocation: "Nowhere/Nope"}, td.deps)
	require.Error(t, err)

	// Features that need Redis fail fast when neither Redis nor a port is given.
	bad = td.deps
	bad.Quota = nil
	_, err = NewService(Config{QuotaEnabled: true}, bad)
	require.Error(t, err)

	bad = td.deps
	bad.Tail = nil
	_, err = NewService(Config{TailEnabled: true}, bad)
	require.Error(t, err)
}

func TestBucketHelpers(t *testing.T) {
	loc, err := time.LoadLocation(DefaultBucketLocation)
	require.NoError(t, err)
	// 2025-01-01T00:30:00Z == 2025-01-01T08:30:00+08:00
	ts := testNow.Add(30 * 60 * 1e9)
	require.Equal(t, "20250101", dayString(ts, loc))
	require.Equal(t, int64(1735689600000000), hourStartUS(ts, loc)) // 2025-01-01T00:00:00Z
	// 08:30 +08:00 -> midnight is 15.5 hours away.
	require.Equal(t, (15*time.Hour + 30*time.Minute), untilNextDay(ts, loc))
}

// goldenCase mirrors one case of sdk/testdata/protocol/serialization.json.
type goldenCase struct {
	Name     string           `json:"name"`
	Kind     string           `json:"kind"`
	BatchID  string           `json:"batch_id"`
	Resource map[string]any   `json:"resource"`
	Records  []map[string]any `json:"records"`
	Expected struct {
		V        int              `json:"v"`
		BatchID  string           `json:"batch_id"`
		Resource map[string]any   `json:"resource"`
		Logs     []map[string]any `json:"logs"`
		Spans    []map[string]any `json:"spans"`
	} `json:"expected_body"`
}

func loadGoldenCases(t *testing.T) []goldenCase {
	t.Helper()
	raw, err := os.ReadFile("../../../../sdk/testdata/protocol/serialization.json")
	if err != nil {
		t.Skipf("protocol conformance vectors not readable: %v", err)
	}
	var doc struct {
		Cases []goldenCase `json:"cases"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	require.NotEmpty(t, doc.Cases)
	return doc.Cases
}

// goldenReceiveUS returns the receive time used for a conformance vector: the
// latest event time of its records (so no record needs skew correction).
func goldenReceiveUS(tc goldenCase) int64 {
	var max int64
	for _, r := range tc.Records {
		for _, key := range []string{"ts_us", "start_us"} {
			if v, ok := r[key].(float64); ok && int64(v) > max {
				max = int64(v)
			}
		}
	}
	if max == 0 {
		return testNow.UnixMicro()
	}
	return max
}

func TestIngestProtocolConformanceVectors(t *testing.T) {
	for _, tc := range loadGoldenCases(t) {
		tc := tc
		t.Run(tc.Name, func(t *testing.T) {
			td := newTestDeps(t)
			// The vectors are SDK serialization vectors: their event times are
			// arbitrary. Put the receive time inside them so the collector's
			// skew correction does not rewrite them and the records can be
			// compared exactly.
			td.clock.Set(time.UnixMicro(goldenReceiveUS(tc)))
			s := newTestService(t, td, nil)
			body, err := json.Marshal(tc.Expected)
			require.NoError(t, err)

			var res Result
			var perr *domain.ProtocolError
			switch tc.Kind {
			case "logs":
				res, perr = s.IngestLogs(context.Background(), testAPIKey, body, "")
			case "spans":
				res, perr = s.IngestSpans(context.Background(), testAPIKey, body, "")
			default:
				t.Fatalf("unknown kind %q", tc.Kind)
			}
			require.Nil(t, perr)
			require.Empty(t, res.Rejected, "every conformance record must be accepted")
			require.Equal(t, len(tc.Records), res.Accepted)
			require.Zero(t, res.Dropped)

			var want []map[string]any
			if tc.Kind == "logs" {
				want = tc.Expected.Logs
			} else {
				want = tc.Expected.Spans
			}
			var got []map[string]any
			for _, e := range td.buffer.snapshot() {
				for _, line := range strings.Split(strings.TrimSuffix(string(e.Payload), "\n"), "\n") {
					var m map[string]any
					require.NoError(t, json.Unmarshal([]byte(line), &m))
					got = append(got, m)
				}
			}
			require.Len(t, got, len(want))
			for i := range want {
				for k, wv := range want[i] {
					require.Equal(t, wv, got[i][k], "record %d field %q", i, k)
				}
			}
		})
	}
}

func TestIngestProtocolConformanceSpanDefaults(t *testing.T) {
	// Optional span fields: kind defaults to INTERNAL, status to UNSET and a
	// span without parent_span_id is a root span.
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	nowUS := testNow.UnixMicro()
	body, err := json.Marshal(map[string]any{
		"v":        1,
		"resource": map[string]any{"service": "order-svc", "instance": "pod-1"},
		"spans": []any{map[string]any{
			"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "1111111111111111",
			"name": "db.query", "start_us": nowUS, "duration_us": 0,
		}},
	})
	require.NoError(t, err)
	_, perr := s.IngestSpans(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	var sps []map[string]any
	for _, e := range td.buffer.snapshot() {
		for _, line := range strings.Split(strings.TrimSuffix(string(e.Payload), "\n"), "\n") {
			var m map[string]any
			require.NoError(t, json.Unmarshal([]byte(line), &m))
			sps = append(sps, m)
		}
	}
	require.Len(t, sps, 1)
	require.Equal(t, "INTERNAL", sps[0]["kind"])
	require.Equal(t, "UNSET", sps[0]["status"])
	require.NotContains(t, sps[0], "parent_span_id", "root spans omit parent_span_id")
	require.Equal(t, "order-svc", sps[0]["service"])
	require.NotContains(t, sps[0], "id")
	require.EqualValues(t, nowUS, sps[0]["recv_us"])
}

// TestAuthenticateAuthBusyMapsToBackpressure checks that an authenticator which
// sheds load is reported to the SDK as a retryable 429 BACKPRESSURE with a 1s
// Retry-After hint and counted as the auth_busy rejection reason.
func TestAuthenticateAuthBusyMapsToBackpressure(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	td.auth.err = domain.ErrAuthBusy

	_, perr := s.IngestLogs(context.Background(), testAPIKey, nil, "")
	require.NotNil(t, perr)
	require.Equal(t, 429, perr.Status)
	require.Equal(t, domain.CodeBackpressure, perr.Code)
	require.Equal(t, "backpressure", perr.ReasonCode())
	require.Equal(t, time.Second, perr.RetryAfter)
	require.EqualValues(t, 1, td.metrics.rejected["auth_busy"])
}

// flakyTail is a Tail (no BatchTail) that fails the failAt-th Publish call and
// records the payloads it was asked to publish.
type flakyTail struct {
	mu        sync.Mutex
	failAt    int
	calls     int
	published [][]byte
}

func (t *flakyTail) IsWatched(context.Context, string) bool { return true }

func (t *flakyTail) Publish(_ context.Context, _ string, payload []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.calls++
	if t.calls == t.failAt {
		return errors.New("tail publish failed")
	}
	t.published = append(t.published, append([]byte(nil), payload...))
	return nil
}

// TestIngestLiveTailPublishesRemainderAfterError is the publishTail regression
// test: the per-record fallback loop used to return on the first Publish error,
// so every record after the first failed one was silently dropped.
func TestIngestLiveTailPublishesRemainderAfterError(t *testing.T) {
	td := newTestDeps(t)
	tail := &flakyTail{failAt: 2}
	td.deps.Tail = tail
	s := newTestService(t, td, nil)
	body := logBody(t, "b-tail-flaky",
		rec(testNow.UnixMicro(), "INFO", "one"),
		rec(testNow.UnixMicro(), "INFO", "two"),
		rec(testNow.UnixMicro(), "INFO", "three"),
	)

	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, 3, res.Accepted)

	tail.mu.Lock()
	defer tail.mu.Unlock()
	require.Equal(t, 3, tail.calls, "every payload must be attempted despite the failure")
	require.Len(t, tail.published, 2, "the records after the failed one are still published")
}
