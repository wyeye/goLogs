package gologgin_test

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
	gologgin "github.com/wyeye/goLogs/sdk/go/middleware/gin"
	"github.com/gin-gonic/gin"
)

func init() { gin.SetMode(gin.TestMode) }

// collector is a minimal fake goLogs Collector.
type collector struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []map[string]any
}

func newCollector(t *testing.T) *collector {
	t.Helper()
	c := &collector{}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gzip.NewReader(bytes.NewReader(body))
			if err != nil {
				t.Errorf("bad gzip: %v", err)
				w.WriteHeader(400)
				return
			}
			body, _ = io.ReadAll(zr)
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

func (c *collector) items(key string) []map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []map[string]any
	for _, body := range c.reqs {
		arr, _ := body[key].([]any)
		for _, el := range arr {
			if m, ok := el.(map[string]any); ok {
				out = append(out, m)
			}
		}
	}
	return out
}

func (c *collector) wait(t *testing.T, key string, n int) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s := c.items(key); len(s) >= n {
			return s
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d %s, got %d", n, key, len(c.items(key)))
	return nil
}

func newClient(t *testing.T, col *collector) *golog.Client {
	t.Helper()
	c, err := golog.New(golog.Config{
		Endpoint:         col.srv.URL,
		APIKey:           "gl_test_gin",
		Service:          "gin-test",
		Instance:         "gin-1",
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

func get(t *testing.T, h http.Handler, target string, hdr map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func attrsOf(s map[string]any) map[string]any {
	a, _ := s["attrs"].(map[string]any)
	return a
}

func TestRouteTemplateStatusAndTraceHeader(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	r := gin.New()
	r.Use(gologgin.Middleware(c))
	r.GET("/orders/:id", func(gc *gin.Context) {
		if tc, ok := golog.TraceContextFromContext(gc.Request.Context()); !ok || tc.TraceID == "" {
			t.Error("span not in request context")
		}
		gc.String(http.StatusCreated, "ok")
	})

	rec := get(t, r, "/orders/12345?token=secret", nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d", rec.Code)
	}
	traceID := rec.Header().Get("X-Trace-Id")
	if len(traceID) != 32 {
		t.Fatalf("X-Trace-Id = %q", traceID)
	}
	s := col.wait(t, "spans", 1)[0]
	if s["name"] != "GET /orders/:id" {
		t.Errorf("span name = %v, want the route template", s["name"])
	}
	if s["kind"] != "SERVER" || s["trace_id"] != traceID {
		t.Errorf("span = %v", s)
	}
	if _, has := s["status"]; has {
		t.Errorf("2xx spans must stay UNSET, got %v", s["status"])
	}
	a := attrsOf(s)
	if a["http.route"] != "/orders/:id" || a["http.target"] != "/orders/12345" ||
		a["http.method"] != "GET" || a["http.status_code"] != float64(http.StatusCreated) {
		t.Errorf("attrs = %v", a)
	}
}

func TestUnmatchedRouteHasLowCardinalityName(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	r := gin.New()
	r.Use(gologgin.Middleware(c))

	rec := get(t, r, "/wp-admin/x91", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d", rec.Code)
	}
	s := col.wait(t, "spans", 1)[0]
	if s["name"] != "GET "+gologgin.UnmatchedRoute {
		t.Errorf("span name = %v", s["name"])
	}
	if attrsOf(s)["http.target"] != "/wp-admin/x91" || attrsOf(s)["http.status_code"] != float64(404) {
		t.Errorf("attrs = %v", attrsOf(s))
	}
}

func TestServerErrorMarksSpanError(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	r := gin.New()
	r.Use(gologgin.Middleware(c))
	r.GET("/fail", func(gc *gin.Context) { gc.String(http.StatusInternalServerError, "boom") })

	get(t, r, "/fail", nil)
	s := col.wait(t, "spans", 1)[0]
	if s["status"] != "ERROR" || attrsOf(s)["http.status_code"] != float64(500) {
		t.Errorf("span = %v", s)
	}
}

func TestRecoversPanic(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	r := gin.New()
	r.Use(gologgin.Middleware(c))
	r.GET("/panic/:id", func(gc *gin.Context) { panic("kaboom") })

	rec := get(t, r, "/panic/7", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	s := col.wait(t, "spans", 1)[0]
	if s["status"] != "ERROR" || s["status_message"] != "panic" || attrsOf(s)["error.message"] != "panic: kaboom" {
		t.Errorf("span = %v", s)
	}
	if attrsOf(s)["http.status_code"] != float64(500) {
		t.Errorf("attrs = %v", attrsOf(s))
	}
	l := col.wait(t, "logs", 1)[0]
	if l["level"] != "ERROR" || l["msg"] != "panic recovered in http handler" {
		t.Fatalf("log = %v", l)
	}
	if e, _ := l["error"].(map[string]any); e == nil || e["stack"] == "" {
		t.Errorf("panic log must carry a stack: %v", l)
	}
	if l["trace_id"] != s["trace_id"] || l["span_id"] != s["span_id"] {
		t.Errorf("panic log does not carry the span ids: %v / %v", l, s)
	}
}

func TestWithoutRecoveryRepanics(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	r := gin.New()
	r.Use(gologgin.Middleware(c, gologgin.WithoutRecovery()))
	r.GET("/panic", func(gc *gin.Context) { panic("kaboom") })

	func() {
		defer func() {
			if recover() == nil {
				t.Error("panic must propagate with WithoutRecovery")
			}
		}()
		get(t, r, "/panic", nil)
	}()
	if s := col.wait(t, "spans", 1)[0]; s["status"] != "ERROR" {
		t.Errorf("span = %v", s)
	}
}

func TestExtractsInboundTraceparent(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	r := gin.New()
	r.Use(gologgin.Middleware(c))
	r.GET("/x", func(gc *gin.Context) { gc.Status(http.StatusOK) })

	const tid = "4bf92f3577b34da6a3ce929d0e0e4736"
	const pid = "00f067aa0ba902b7"
	rec := get(t, r, "/x", map[string]string{"traceparent": "00-" + tid + "-" + pid + "-01"})
	if rec.Header().Get("X-Trace-Id") != tid {
		t.Errorf("X-Trace-Id = %q, want %s", rec.Header().Get("X-Trace-Id"), tid)
	}
	s := col.wait(t, "spans", 1)[0]
	if s["trace_id"] != tid || s["parent_span_id"] != pid {
		t.Errorf("span = %v", s)
	}
}

func TestWithoutClient(t *testing.T) {
	r := gin.New()
	r.Use(gologgin.Middleware(nil))
	r.GET("/pass", func(gc *gin.Context) { gc.String(http.StatusOK, "pass") })
	rec := get(t, r, "/pass", nil)
	if rec.Body.String() != "pass" || rec.Header().Get("X-Trace-Id") != "" {
		t.Fatalf("response = %q hdr=%v", rec.Body.String(), rec.Header())
	}
}
