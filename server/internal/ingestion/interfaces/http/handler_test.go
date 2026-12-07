package httpapi

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/ingestion/application"
	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/internal/ingestion/internal/testfakes"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

var testNow = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

// env is a running Collector with fake backends.
type env struct {
	t       *testing.T
	svc     *application.Service
	auth    *testfakes.Auth
	buf     *testfakes.Buffer
	deduper *testfakes.Deduper
	quota   *testfakes.Quota
	tail    *testfakes.Tail
	clock   *kernel.FakeClock
	srv     *httptest.Server
	client  *http.Client
}

// newEnv builds and starts a Collector for the tests.
func newEnv(t *testing.T, mutate func(*application.Config)) *env {
	t.Helper()
	clock := kernel.NewFakeClock(testNow)
	snow, err := kernel.NewSnowflake(3)
	require.NoError(t, err)
	e := &env{
		t:       t,
		auth:    &testfakes.Auth{Identity: domain.AppIdentity{AppID: 7, AppName: "acme"}},
		buf:     testfakes.NewBuffer(4),
		deduper: testfakes.NewDeduper(),
		quota:   &testfakes.Quota{},
		tail:    testfakes.NewTail(),
		clock:   clock,
	}
	cfg := application.Config{
		QuotaEnabled: true,
		TailEnabled:  true,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	e.svc, err = application.NewService(cfg, application.Deps{
		Auth:    e.auth,
		Buffer:  e.buf,
		IDs:     snow,
		Clock:   clock,
		Deduper: e.deduper,
		Quota:   e.quota,
		Tail:    e.tail,
	})
	require.NoError(t, err)
	mux := http.NewServeMux()
	NewHandler(e.svc).Routes(mux)
	e.srv = httptest.NewServer(mux)
	t.Cleanup(e.srv.Close)
	e.client = e.srv.Client()
	return e
}

// response is the 202 body of docs/protocol.md §4.1.
type response struct {
	Accepted  int                `json:"accepted"`
	Dropped   int                `json:"dropped"`
	Rejected  []domain.Rejection `json:"rejected"`
	Duplicate bool               `json:"duplicate"`
}

// errorResponse is the error body of docs/protocol.md §4.2.
type errorResponse struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// post sends one ingest request.
func (e *env) post(path string, body []byte, headers map[string]string) (*http.Response, []byte) {
	e.t.Helper()
	req, err := http.NewRequest(http.MethodPost, e.srv.URL+path, bytes.NewReader(body))
	require.NoError(e.t, err)
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Authorization", "Bearer "+testfakes.Key)
	for k, v := range headers {
		if v == "" {
			req.Header.Del(k)
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req)
	require.NoError(e.t, err)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	require.NoError(e.t, err)
	return resp, out
}

// logBody builds a native log batch with the given records.
func logBody(t *testing.T, batchID string, records ...map[string]any) []byte {
	t.Helper()
	recs := make([]any, len(records))
	for i, r := range records {
		recs[i] = r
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

func rec(msg string) map[string]any {
	return map[string]any{"ts_us": testNow.UnixMicro(), "level": "INFO", "msg": msg}
}

func gzipBytes(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, err := zw.Write(b)
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	return buf.Bytes()
}

func TestServeLogsAccepted(t *testing.T) {
	e := newEnv(t, nil)
	body := logBody(t, "b-1", rec("m0"), rec("m1"), map[string]any{
		"ts_us": testNow.UnixMicro(), "level": "ERROR", "msg": "boom",
		"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0ba902b7",
	})
	resp, out := e.post("/api/v1/ingest/logs", body, nil)
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
	require.Equal(t, "application/json; charset=utf-8", resp.Header.Get("Content-Type"))
	var got response
	require.NoError(t, json.Unmarshal(out, &got))
	require.Equal(t, 3, got.Accepted)
	require.Zero(t, got.Dropped)
	require.Empty(t, got.Rejected)
	require.False(t, got.Duplicate)

	entries := e.buf.Entries()
	require.Len(t, entries, 1)
	require.Equal(t, 3, entries[0].Count)
	require.Equal(t, testNow.UnixMicro(), entries[0].RecvUS)
	require.Equal(t, "order-svc", entries[0].Service)
}

func TestServeLogsGzip(t *testing.T) {
	e := newEnv(t, nil)
	body := logBody(t, "b-gzip", rec("compressed"))
	_, out := e.post("/api/v1/ingest/logs", gzipBytes(t, body), map[string]string{"Content-Encoding": "gzip"})
	var got response
	require.NoError(t, json.Unmarshal(out, &got))
	require.Equal(t, 1, got.Accepted)

	// identity is an explicit no-op encoding.
	_, out = e.post("/api/v1/ingest/logs", logBody(t, "b-id", rec("plain")), map[string]string{"Content-Encoding": "identity"})
	require.NoError(t, json.Unmarshal(out, &got))
	require.Equal(t, 1, got.Accepted)

	// Unknown encodings and corrupt gzip are 4xx errors.
	resp, out := e.post("/api/v1/ingest/logs", body, map[string]string{"Content-Encoding": "br"})
	require.Equal(t, http.StatusUnsupportedMediaType, resp.StatusCode)
	var errResp errorResponse
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeUnsupportedEncoding, errResp.Error.Code)

	resp, out = e.post("/api/v1/ingest/logs", []byte("not gzip at all"), map[string]string{"Content-Encoding": "gzip"})
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeInvalidEncoding, errResp.Error.Code)
}

func TestServeLogsErrors(t *testing.T) {
	tooMany := make([]map[string]any, 5001)
	for i := range tooMany {
		tooMany[i] = rec("x")
	}
	tests := []struct {
		name   string
		body   []byte
		auth   string
		mutate func(*application.Config)
		status int
		code   string
	}{
		{name: "no_auth", body: logBody(t, "b", rec("m")), auth: "", status: 401, code: domain.CodeUnauthorized},
		{name: "malformed_auth", body: logBody(t, "b", rec("m")), auth: "Basic abc", status: 401, code: domain.CodeUnauthorized},
		{name: "bad_key", body: logBody(t, "b", rec("m")), auth: "Bearer nope", status: 401, code: domain.CodeUnauthorized},
		{name: "invalid_json", body: []byte("{"), status: 400, code: domain.CodeInvalidJSON},
		{name: "unsupported_version", body: []byte(`{"v":2,"resource":{"service":"s","instance":"i"},"logs":[]}`), status: 400, code: domain.CodeUnsupportedVersion},
		{name: "missing_resource", body: []byte(`{"v":1,"logs":[]}`), status: 400, code: domain.CodeMissingResource},
		{name: "batch_too_large", body: logBody(t, "b", tooMany...), status: 413, code: domain.CodeBatchTooLarge},
		{
			name: "decompressed_too_large", body: logBody(t, "b", rec(strings.Repeat("x", 4000))),
			mutate: func(c *application.Config) { c.Limits.MaxDecompressedBytes = 2048 },
			status: 413, code: domain.CodePayloadTooLarge,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, tc.mutate)
			if tc.name == "no_auth" {
				// Empty Authorization header would be replaced; post without it.
				req, err := http.NewRequest(http.MethodPost, e.srv.URL+"/api/v1/ingest/logs", bytes.NewReader(tc.body))
				require.NoError(t, err)
				resp, err := e.client.Do(req)
				require.NoError(t, err)
				defer resp.Body.Close()
				require.Equal(t, tc.status, resp.StatusCode)
				return
			}
			headers := map[string]string{}
			if tc.auth != "" {
				headers["Authorization"] = tc.auth
			}
			resp, out := e.post("/api/v1/ingest/logs", tc.body, headers)
			require.Equal(t, tc.status, resp.StatusCode, string(out))
			var errResp errorResponse
			require.NoError(t, json.Unmarshal(out, &errResp))
			require.Equal(t, tc.code, errResp.Error.Code)
			require.NotEmpty(t, errResp.Error.Message)
		})
	}
}

func TestServeLogsDisabledApp(t *testing.T) {
	e := newEnv(t, nil)
	e.auth.Err = domain.ErrAppDisabled
	resp, out := e.post("/api/v1/ingest/logs", logBody(t, "b", rec("m")), nil)
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	var errResp errorResponse
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeForbidden, errResp.Error.Code)
}

func TestServeLogsGzipBomb(t *testing.T) {
	e := newEnv(t, func(c *application.Config) {
		c.Limits.MaxDecompressedBytes = 64 << 10
	})
	// 1 MiB of 'a' compresses to ~1 KiB; the limit is 64 KiB.
	bomb := logBody(t, "bomb", rec(strings.Repeat("a", 1<<20)))
	resp, out := e.post("/api/v1/ingest/logs", gzipBytes(t, bomb), map[string]string{"Content-Encoding": "gzip"})
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	var errResp errorResponse
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodePayloadTooLarge, errResp.Error.Code)
}

func TestServeLogsCompressedLimit(t *testing.T) {
	e := newEnv(t, func(c *application.Config) {
		c.Limits.MaxCompressedBytes = 512
	})
	body := logBody(t, "b-comp", rec(strings.Repeat("x", 1000)))
	resp, out := e.post("/api/v1/ingest/logs", body, nil)
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	var errResp errorResponse
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodePayloadTooLarge, errResp.Error.Code)
}

func TestServeLogsRejectionShape(t *testing.T) {
	e := newEnv(t, nil)
	body := logBody(t, "b-rej",
		rec("ok"),
		map[string]any{"ts_us": 1, "level": "BOGUS", "msg": "m"},
		map[string]any{"level": "INFO", "msg": "m"},
	)
	resp, out := e.post("/api/v1/ingest/logs", body, nil)
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
	require.JSONEq(t, `{"accepted":1,"dropped":0,"rejected":[{"index":1,"reason":"invalid_level"},{"index":2,"reason":"invalid_ts"}]}`, string(out))
	var got response
	require.NoError(t, json.Unmarshal(out, &got))
	require.Len(t, got.Rejected, 2)
}

func TestServeLogsDuplicate(t *testing.T) {
	e := newEnv(t, nil)
	body := logBody(t, "b-dup", rec("m"))
	_, out := e.post("/api/v1/ingest/logs", body, nil)
	var got response
	require.NoError(t, json.Unmarshal(out, &got))
	require.Equal(t, 1, got.Accepted)

	resp, out := e.post("/api/v1/ingest/logs", body, map[string]string{"X-Golog-Batch-Id": "b-dup"})
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
	require.NoError(t, json.Unmarshal(out, &got))
	require.True(t, got.Duplicate)
	require.Zero(t, got.Accepted)
	require.Empty(t, got.Rejected)
	require.Len(t, e.buf.Entries(), 1)

	// The dedupe marker is claimed per buffer part, i.e. after the batch was
	// parsed (R1-007): an unparseable body is still rejected with 400 rather
	// than answered as a duplicate.
	resp, _ = e.post("/api/v1/ingest/logs", []byte("{"), map[string]string{"X-Golog-Batch-Id": "b-dup"})
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Len(t, e.buf.Entries(), 1)
}

// TestServeLogsAdmissionBudget is the R1-010 regression test: while one request
// holds the in-flight byte budget, the next one is answered 429 backpressure
// with a Retry-After hint instead of allocating its body.
func TestServeLogsAdmissionBudget(t *testing.T) {
	body := logBody(t, "b-adm-1", rec("m"))
	// The budget fits exactly one request of this size (the admission charge is
	// admissionCostFactor × the compressed body).
	e := newEnv(t, func(c *application.Config) {
		c.MaxInflightBytes = int64(len(body)) * admissionCostFactor
	})
	e.buf.AppendGate = make(chan struct{})
	e.buf.AppendRunning = make(chan struct{}, 4)

	done := make(chan *http.Response, 1)
	go func() {
		resp, _ := e.post("/api/v1/ingest/logs", body, nil)
		done <- resp
	}()
	select {
	case <-e.buf.AppendRunning:
	case <-time.After(3 * time.Second):
		t.Fatal("the first request never reached the buffer")
	}

	// The budget is held by the first (blocked) request; a second one must be
	// rejected without being admitted.
	resp, out := e.post("/api/v1/ingest/logs", logBody(t, "b-adm-2", rec("m")), nil)
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	require.NotEmpty(t, resp.Header.Get("Retry-After"))
	var errResp errorResponse
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeBackpressure, errResp.Error.Code)

	close(e.buf.AppendGate)
	select {
	case first := <-done:
		require.Equal(t, http.StatusAccepted, first.StatusCode)
	case <-time.After(5 * time.Second):
		t.Fatal("the first request did not finish")
	}
	require.Zero(t, e.svc.InflightBytes(), "the budget is released after the request")
}

// TestServeLogsBatchIDHeaderValidated covers R1-011 at the transport level.
func TestServeLogsBatchIDHeaderValidated(t *testing.T) {
	e := newEnv(t, nil)
	body := logBody(t, "b-hdr", rec("m"))
	resp, out := e.post("/api/v1/ingest/logs", body, map[string]string{
		"X-Golog-Batch-Id": strings.Repeat("x", 100<<10),
	})
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	var errResp errorResponse
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeInvalidParam, errResp.Error.Code)

	// A malformed (non [A-Za-z0-9_-]) id is rejected too.
	resp, _ = e.post("/api/v1/ingest/logs", body, map[string]string{"X-Golog-Batch-Id": "not a token"})
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestServeLogsRateLimitHeaders(t *testing.T) {
	e := newEnv(t, func(c *application.Config) { c.RateLimitEnabled = true })
	e.auth.Identity.RateLimitBps = int64Ptr(1000)
	padded := strings.Repeat("x", 2500)
	_, _ = e.post("/api/v1/ingest/logs", logBody(t, "b-rl-1", withMsg(padded)), nil)
	resp, out := e.post("/api/v1/ingest/logs", logBody(t, "b-rl-2", withMsg(padded)), nil)
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	require.Equal(t, "rate", resp.Header.Get("X-Golog-Reason"))
	require.NotEmpty(t, resp.Header.Get("Retry-After"))
	var errResp errorResponse
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeRateLimited, errResp.Error.Code)

	// The bucket refills.
	e.clock.Advance(10 * time.Second)
	resp, _ = e.post("/api/v1/ingest/logs", logBody(t, "b-rl-3", withMsg(padded)), nil)
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
}

func TestServeLogsQuotaHeaders(t *testing.T) {
	e := newEnv(t, nil)
	e.auth.Identity.QuotaDailyBytes = int64Ptr(10)
	resp, out := e.post("/api/v1/ingest/logs", logBody(t, "b-q", rec("m")), nil)
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	require.Equal(t, "quota", resp.Header.Get("X-Golog-Reason"))
	retry := resp.Header.Get("Retry-After")
	require.NotEmpty(t, retry)
	var errResp errorResponse
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeQuotaExceeded, errResp.Error.Code)
}

func TestServeLogsBackpressureHeaders(t *testing.T) {
	e := newEnv(t, func(c *application.Config) {
		c.BackpressureEnabled = true
		c.MaxPartitionLen = 10
	})
	e.buf.StatsValue = &buffer.Stats{Partitions: []buffer.PartitionStats{{Partition: 0, Len: 20}}}
	resp, out := e.post("/api/v1/ingest/logs", logBody(t, "b-bp", rec("m")), nil)
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	require.Equal(t, "backpressure", resp.Header.Get("X-Golog-Reason"))
	require.Equal(t, "1", resp.Header.Get("Retry-After"))
	var errResp errorResponse
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeBackpressure, errResp.Error.Code)
}

func TestServeLogsBackendUnavailable(t *testing.T) {
	e := newEnv(t, nil)
	e.buf.SetAppendErr(errors.New("redis down"))
	resp, out := e.post("/api/v1/ingest/logs", logBody(t, "b-503", rec("m")), nil)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	var errResp errorResponse
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeBackendUnavailable, errResp.Error.Code)
	// The dedupe marker of the part was released with the attempt token, so the
	// SDK retry is not answered as a "duplicate" (R1-007).
	require.Equal(t, []string{"7/b-503/0"}, e.deduper.Forgot)
}

func TestServeSpansEndpoint(t *testing.T) {
	e := newEnv(t, nil)
	body, err := json.Marshal(map[string]any{
		"v":        1,
		"batch_id": "sp-1",
		"resource": map[string]any{"service": "order-svc", "instance": "pod-1"},
		"spans": []any{map[string]any{
			"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0ba902b7",
			"name": "POST /orders", "kind": "SERVER", "start_us": testNow.UnixMicro(),
			"duration_us": 53456, "status": "ERROR", "status_message": "boom",
		}},
	})
	require.NoError(t, err)
	resp, out := e.post("/api/v1/ingest/spans", body, nil)
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
	var got response
	require.NoError(t, json.Unmarshal(out, &got))
	require.Equal(t, 1, got.Accepted)
	require.Empty(t, got.Rejected)

	// A GET is not allowed (the mux registers the POST pattern only).
	resp, err = e.client.Get(e.srv.URL + "/api/v1/ingest/logs")
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
}

func TestServeLogsLiveTail(t *testing.T) {
	e := newEnv(t, nil)
	body := logBody(t, "b-tail", rec("tail-me"))
	_, _ = e.post("/api/v1/ingest/logs", body, nil)
	require.Empty(t, e.tail.Published("order-svc"))

	e.tail.Watch("order-svc", true)
	_, _ = e.post("/api/v1/ingest/logs", logBody(t, "b-tail2", rec("tail-me")), nil)
	published := e.tail.Published("order-svc")
	require.Len(t, published, 1)
	var msg map[string]any
	require.NoError(t, json.Unmarshal(published[0], &msg))
	require.Equal(t, "tail-me", msg["msg"])
	require.NotEmpty(t, msg["id"])
}

// withMsg builds a log record whose message is msg.
func withMsg(msg string) map[string]any {
	return map[string]any{"ts_us": testNow.UnixMicro(), "level": "INFO", "msg": msg}
}

func int64Ptr(v int64) *int64 { return &v }

// BenchmarkIngestLogs1000 measures the handler-level cost of one 1000-record
// native log batch (fakes, no network hop beyond httptest).
func BenchmarkIngestLogs1000(b *testing.B) {
	clock := kernel.NewFakeClock(testNow)
	snow, err := kernel.NewSnowflake(3)
	if err != nil {
		b.Fatal(err)
	}
	buf := testfakes.NewBuffer(4)
	svc, err := application.NewService(application.Config{QuotaEnabled: false}, application.Deps{
		Auth:    &testfakes.Auth{Identity: domain.AppIdentity{AppID: 7, AppName: "acme"}},
		Buffer:  buf,
		IDs:     snow,
		Clock:   clock,
		Deduper: testfakes.NewDeduper(),
	})
	if err != nil {
		b.Fatal(err)
	}
	mux := http.NewServeMux()
	NewHandler(svc).Routes(mux)

	const records = 1000
	recs := make([]any, records)
	for i := range recs {
		recs[i] = map[string]any{"ts_us": testNow.UnixMicro(), "level": "INFO", "msg": fmt.Sprintf("benchmark record %d", i)}
	}
	body, err := json.Marshal(map[string]any{
		"v": 1, "resource": map[string]any{"service": "order-svc", "instance": "pod-1"}, "logs": recs,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i%1000 == 0 {
			buf.Reset()
		}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/logs", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+testfakes.Key)
		req.Header.Set("X-Golog-Batch-Id", fmt.Sprintf("bench-%d", i))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			b.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(records*b.N)/b.Elapsed().Seconds(), "records/s")
}

// BenchmarkIngestLogsRich1000 measures a 1000-record batch of realistic records
// (trace ids, logger/thread/caller, fields, some with errors) (fakes, no network hop beyond httptest).
func BenchmarkIngestLogsRich1000(b *testing.B) {
	clock := kernel.NewFakeClock(testNow)
	snow, err := kernel.NewSnowflake(3)
	if err != nil {
		b.Fatal(err)
	}
	buf := testfakes.NewBuffer(4)
	svc, err := application.NewService(application.Config{QuotaEnabled: false}, application.Deps{
		Auth:    &testfakes.Auth{Identity: domain.AppIdentity{AppID: 7, AppName: "acme"}},
		Buffer:  buf,
		IDs:     snow,
		Clock:   clock,
		Deduper: testfakes.NewDeduper(),
	})
	if err != nil {
		b.Fatal(err)
	}
	mux := http.NewServeMux()
	NewHandler(svc).Routes(mux)

	const records = 1000
	recs := make([]any, records)
	for i := range recs {
		rec := map[string]any{"ts_us": testNow.UnixMicro(), "level": "INFO", "msg": fmt.Sprintf("create order failed id=%d user=\"u-%d\"", i, i%97),
			"trace_id": "0123456789abcdef0123456789abcdef", "span_id": "0123456789abcdef", "logger": "com.acme.OrderService", "thread": "http-nio-8080-exec-1", "caller": "OrderService.java:42",
			"fields": map[string]any{"order_id": i, "user": fmt.Sprintf("u-%d", i%97), "retry": i%3 == 0, "ratio": 0.25, "path": "/api/v1/orders"}}
		if i%10 == 0 {
			rec["level"] = "ERROR"
			rec["error"] = map[string]any{"type": "java.sql.SQLTimeoutException", "message": "query timed out", "stack": "java.sql.SQLTimeoutException: query timed out\n\tat com.acme.OrderService.create(OrderService.java:42)\n\tat com.acme.Api.handle(Api.java:10)"}
		}
		recs[i] = rec
	}
	body, err := json.Marshal(map[string]any{
		"v": 1, "resource": map[string]any{"service": "order-svc", "instance": "pod-1"}, "logs": recs,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i%1000 == 0 {
			buf.Reset()
		}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/logs", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+testfakes.Key)
		req.Header.Set("X-Golog-Batch-Id", fmt.Sprintf("bench-%d", i))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			b.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(records*b.N)/b.Elapsed().Seconds(), "records/s")
}

// K-02: the admission charge follows the DECOMPRESSED size while the body is
// read. A body that gzips ~300:1 costs 5x its compressed size at the door, but
// expands to almost a megabyte: with a small in-flight budget it must be refused
// with 429 backpressure, with a larger one it is accepted and fully released.
func TestServeLogsAdmissionChargesDecompressedBytes(t *testing.T) {
	var records []map[string]any
	for i := 0; i < 30; i++ {
		records = append(records, rec(strings.Repeat("a", 30000)))
	}
	plain := logBody(t, "b-bomb", records...)
	body := gzipBytes(t, plain)
	require.Less(t, len(body)*admissionCostFactor, 100<<10, "the up-front charge must be tiny")
	require.Greater(t, len(plain), 800<<10)
	headers := map[string]string{"Content-Encoding": "gzip"}

	small := newEnv(t, func(c *application.Config) { c.MaxInflightBytes = 300 << 10 })
	resp, out := small.post("/api/v1/ingest/logs", body, headers)
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode, string(out))
	require.NotEmpty(t, resp.Header.Get("Retry-After"))
	var errResp errorResponse
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeBackpressure, errResp.Error.Code)
	require.Zero(t, small.svc.InflightBytes(), "the partial reservation is released")

	large := newEnv(t, func(c *application.Config) { c.MaxInflightBytes = 4 << 20 })
	resp, out = large.post("/api/v1/ingest/logs", body, headers)
	require.Equal(t, http.StatusAccepted, resp.StatusCode, string(out))
	require.Zero(t, large.svc.InflightBytes())
}
