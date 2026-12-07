package nethttp_test

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	golog "github.com/wyeye/goLogs/sdk/go"
	mw "github.com/wyeye/goLogs/sdk/go/middleware/nethttp"
)

// collector is a minimal fake goLogs Collector.
type collector struct {
	srv *httptest.Server

	mu   sync.Mutex
	reqs []map[string]any
}

func newCollector(t *testing.T) *collector {
	t.Helper()
	c := &collector{}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gunzip(body)
			if err != nil {
				t.Errorf("bad gzip: %v", err)
				w.WriteHeader(400)
				return
			}
			body = zr
		}
		var m map[string]any
		if err := json.Unmarshal(body, &m); err != nil {
			t.Errorf("bad json: %v", err)
		}
		c.mu.Lock()
		c.reqs = append(c.reqs, m)
		c.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		io.WriteString(w, `{"accepted":1}`)
	}))
	t.Cleanup(c.srv.Close)
	return c
}

func (c *collector) calls() []map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]map[string]any{}, c.reqs...)
}

// spans returns all spans seen so far.
func (c *collector) spans() []map[string]any {
	var out []map[string]any
	for _, body := range c.calls() {
		arr, ok := body["spans"].([]any)
		if !ok {
			continue
		}
		for _, el := range arr {
			if m, ok := el.(map[string]any); ok {
				out = append(out, m)
			}
		}
	}
	return out
}

// logs returns all log records seen so far.
func (c *collector) logs() []map[string]any {
	var out []map[string]any
	for _, body := range c.calls() {
		arr, ok := body["logs"].([]any)
		if !ok {
			continue
		}
		for _, el := range arr {
			if m, ok := el.(map[string]any); ok {
				out = append(out, m)
			}
		}
	}
	return out
}

func (c *collector) waitSpans(t *testing.T, n int) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s := c.spans(); len(s) >= n {
			return s
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d spans, got %d", n, len(c.spans()))
	return nil
}

func (c *collector) waitLogs(t *testing.T, n int) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if l := c.logs(); len(l) >= n {
			return l
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d log records, got %d", n, len(c.logs()))
	return nil
}

func newClient(t *testing.T, col *collector) *golog.Client {
	t.Helper()
	c, err := golog.New(golog.Config{
		Endpoint:         col.srv.URL,
		APIKey:           "gl_test_mw",
		Service:          "mw-test",
		Instance:         "mw-1",
		FlushInterval:    5 * time.Millisecond,
		Timeout:          2 * time.Second,
		TraceSampleRatio: golog.Float64(1),
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("golog.New: %v", err)
	}
	t.Cleanup(func() { c.Close(3 * time.Second) })
	return c
}

func TestMiddlewareStatusAndTraceHeader(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)

	handler := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if tc, ok := golog.TraceContextFromContext(r.Context()); !ok || tc.TraceID == "" {
			t.Error("span not in request context")
		}
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, "ok")
	}))
	srv := httptest.NewServer(handler)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/hello")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "ok" || resp.StatusCode != http.StatusCreated {
		t.Fatalf("response = %d %q", resp.StatusCode, body)
	}
	traceID := resp.Header.Get("X-Trace-Id")
	if len(traceID) != 32 {
		t.Fatalf("X-Trace-Id = %q", traceID)
	}

	spans := col.waitSpans(t, 1)
	s := spans[0]
	if s["name"] != "GET /hello" {
		t.Errorf("span name = %v, want GET /hello", s["name"])
	}
	if s["kind"] != "SERVER" {
		t.Errorf("span kind = %v", s["kind"])
	}
	if s["trace_id"] != traceID {
		t.Errorf("span trace_id = %v, header = %s", s["trace_id"], traceID)
	}
	if _, has := s["status"]; has {
		t.Errorf("2xx/3xx spans must stay UNSET, got %v", s["status"])
	}
	attrs, _ := s["attrs"].(map[string]any)
	if attrs["http.method"] != "GET" || attrs["http.target"] != "/hello" ||
		attrs["http.status_code"] != float64(http.StatusCreated) {
		t.Errorf("attrs = %v", attrs)
	}
}

func TestMiddlewareServerError(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	handler := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	srv := httptest.NewServer(handler)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/fail")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()

	s := col.waitSpans(t, 1)[0]
	if s["status"] != "ERROR" {
		t.Errorf("5xx spans must be ERROR, got %v", s["status"])
	}
	if attrs, _ := s["attrs"].(map[string]any); attrs["http.status_code"] != float64(500) {
		t.Errorf("attrs = %v", s["attrs"])
	}
}

func TestMiddlewareRecoversPanic(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	handler := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("kaboom")
	}))
	srv := httptest.NewServer(handler)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/panic")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500 (body %q)", resp.StatusCode, body)
	}

	s := col.waitSpans(t, 1)[0]
	if s["status"] != "ERROR" || s["status_message"] != "panic" {
		t.Errorf("span = %v", s)
	}
	attrs, _ := s["attrs"].(map[string]any)
	if attrs["error.message"] != "panic: kaboom" {
		t.Errorf("error attrs = %v", attrs)
	}

	logs := col.waitLogs(t, 1)
	rec := logs[0]
	if rec["level"] != "ERROR" || rec["msg"] != "panic recovered in http handler" {
		t.Fatalf("log record = %v", rec)
	}
	errObj, ok := rec["error"].(map[string]any)
	if !ok {
		t.Fatalf("panic log has no error object: %v", rec)
	}
	if stack, _ := errObj["stack"].(string); stack == "" {
		t.Error("panic log must carry a stack")
	}
	if rec["trace_id"] != s["trace_id"] || rec["span_id"] != s["span_id"] {
		t.Errorf("panic log does not carry the span ids: %v / %v", rec, s)
	}
}

func TestMiddlewareExtractsInboundTraceparent(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	handler := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv := httptest.NewServer(handler)
	defer srv.Close()

	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/inbound", nil)
	req.Header.Set("traceparent", parent)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()
	if got := resp.Header.Get("X-Trace-Id"); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("X-Trace-Id = %q", got)
	}
	s := col.waitSpans(t, 1)[0]
	if s["trace_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" || s["parent_span_id"] != "00f067aa0ba902b7" {
		t.Fatalf("span did not join the inbound trace: %v", s)
	}
}

func TestMiddlewareRouteFunc(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	middleware := mw.Middleware(c, mw.WithRouteFunc(func(r *http.Request) string {
		return "orders/{id}"
	}))
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv := httptest.NewServer(handler)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/orders/12345")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()
	s := col.waitSpans(t, 1)[0]
	if s["name"] != "GET orders/{id}" {
		t.Fatalf("span name = %v", s["name"])
	}
	if attrs, _ := s["attrs"].(map[string]any); attrs["http.route"] != "orders/{id}" {
		t.Errorf("route attr = %v", attrs["http.route"])
	}
}

func TestMiddlewarePreservesWriterInterfaces(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	inner := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := w.(http.Flusher); !ok {
			t.Error("wrapped ResponseWriter lost http.Flusher")
		}
		if _, ok := w.(http.Hijacker); !ok {
			t.Error("wrapped ResponseWriter lost http.Hijacker")
		}
		if u, ok := w.(interface{ Unwrap() http.ResponseWriter }); !ok || u.Unwrap() == nil {
			t.Error("wrapped ResponseWriter lost Unwrap")
		}
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		io.WriteString(w, "flushed")
	}))
	rec := httptest.NewRecorder()
	inner.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/flush", nil))
	if rec.Body.String() != "flushed" {
		t.Fatalf("body = %q", rec.Body.String())
	}
}

func TestMiddlewareWithoutClient(t *testing.T) {
	handler := mw.Middleware(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "pass")
	}))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/pass", nil))
	if rec.Body.String() != "pass" {
		t.Fatalf("body = %q", rec.Body.String())
	}
	if rec.Header().Get("X-Trace-Id") != "" {
		t.Error("no client must not set X-Trace-Id")
	}
}

// TestCrossServicePropagation checks that WrapTransport propagates the trace
// across two instrumented servers.
func TestCrossServicePropagation(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)

	// Service B.
	handlerB := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "b")
	}))
	srvB := httptest.NewServer(handlerB)
	defer srvB.Close()

	// Service A calls B through an instrumented transport.
	outbound := &http.Client{Transport: golog.WrapTransport(c, nil)}
	handlerA := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, srvB.URL+"/down", nil)
		if err != nil {
			t.Errorf("build request: %v", err)
			return
		}
		resp, err := outbound.Do(req)
		if err != nil {
			t.Errorf("call downstream: %v", err)
			http.Error(w, "downstream failed", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		io.WriteString(w, "a")
	}))
	srvA := httptest.NewServer(handlerA)
	defer srvA.Close()

	resp, err := http.Get(srvA.URL + "/entry")
	if err != nil {
		t.Fatalf("GET A: %v", err)
	}
	resp.Body.Close()

	spans := col.waitSpans(t, 3)
	byName := map[string]map[string]any{}
	for _, s := range spans {
		byName[s["name"].(string)] = s
	}
	serverA, ok := byName["GET /entry"]
	if !ok {
		t.Fatalf("missing span for service A: %v", byName)
	}
	serverB, ok := byName["GET /down"]
	if !ok {
		t.Fatalf("missing span for service B: %v", byName)
	}
	var clientSpan map[string]any
	for name, s := range byName {
		if s["kind"] == "CLIENT" {
			clientSpan = s
			_ = name
		}
	}
	if clientSpan == nil {
		t.Fatalf("missing client span: %v", byName)
	}
	if serverA["trace_id"] != serverB["trace_id"] || serverA["trace_id"] != clientSpan["trace_id"] {
		t.Fatalf("trace ids differ: A=%v B=%v client=%v", serverA["trace_id"], serverB["trace_id"], clientSpan["trace_id"])
	}
	if clientSpan["parent_span_id"] != serverA["span_id"] {
		t.Errorf("client span parent = %v, want A span %v", clientSpan["parent_span_id"], serverA["span_id"])
	}
	if serverB["parent_span_id"] != clientSpan["span_id"] {
		t.Errorf("B span parent = %v, want client span %v", serverB["parent_span_id"], clientSpan["span_id"])
	}
}

// TestTracestatePassThrough checks that the middleware extracts an inbound
// tracestate and WrapTransport propagates it unchanged to the next service
// (docs/protocol.md §7).
func TestTracestatePassThrough(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)

	const state = "congo=t61rcWkgMzE,rojo=00f067aa0ba902b7"
	stateCh := make(chan string, 1)
	handlerB := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stateCh <- r.Header.Get(golog.TracestateHeader)
		io.WriteString(w, "b")
	}))
	srvB := httptest.NewServer(handlerB)
	defer srvB.Close()

	outbound := &http.Client{Transport: golog.WrapTransport(c, nil)}
	handlerA := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, srvB.URL+"/down", nil)
		if err != nil {
			t.Errorf("build request: %v", err)
			return
		}
		resp, err := outbound.Do(req)
		if err != nil {
			t.Errorf("call downstream: %v", err)
			http.Error(w, "downstream failed", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		io.WriteString(w, "a")
	}))
	srvA := httptest.NewServer(handlerA)
	defer srvA.Close()

	req, err := http.NewRequest(http.MethodGet, srvA.URL+"/entry", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(golog.TraceparentHeader, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	req.Header.Set(golog.TracestateHeader, state)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET A: %v", err)
	}
	resp.Body.Close()

	select {
	case got := <-stateCh:
		if got != state {
			t.Fatalf("downstream tracestate = %q, want %q", got, state)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("downstream service was never called")
	}
}

// gunzip decodes a gzipped request body.
func gunzip(b []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	return io.ReadAll(zr)
}

func TestMiddlewareTargetDropsQuery(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	handler := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	srv := httptest.NewServer(handler)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/hello?access_token=secret&x=1")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()
	s := col.waitSpans(t, 1)[0]
	attrs, _ := s["attrs"].(map[string]any)
	if attrs["http.target"] != "/hello" {
		t.Errorf("http.target = %v, want the path only", attrs["http.target"])
	}
}

func TestMiddlewareRepanicsErrAbortHandler(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	handler := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	defer func() {
		if rec := recover(); rec != http.ErrAbortHandler {
			t.Fatalf("recovered %v, want http.ErrAbortHandler to keep unwinding", rec)
		}
		s := col.waitSpans(t, 1)[0]
		if s["status"] == "ERROR" {
			t.Errorf("an aborted response must not be reported as a failure: %v", s)
		}
		if attrs, _ := s["attrs"].(map[string]any); attrs["http.status_code"] != nil {
			t.Errorf("an abort before any write must not report a status code: %v", attrs)
		}
	}()
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/abort", nil))
	t.Fatal("handler returned instead of aborting")
}

func TestMiddlewareAbortAfterWriteRecordsWrittenStatus(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	handler := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
		panic(http.ErrAbortHandler)
	}))
	defer func() {
		if rec := recover(); rec != http.ErrAbortHandler {
			t.Fatalf("recovered %v, want http.ErrAbortHandler to keep unwinding", rec)
		}
		s := col.waitSpans(t, 1)[0]
		attrs, _ := s["attrs"].(map[string]any)
		if attrs["http.status_code"] != float64(http.StatusNoContent) {
			t.Errorf("http.status_code = %v, want the written 204", attrs["http.status_code"])
		}
	}()
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/abort-after-write", nil))
	t.Fatal("handler returned instead of aborting")
}
