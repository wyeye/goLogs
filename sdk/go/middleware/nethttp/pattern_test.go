package nethttp_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	mw "github.com/wyeye/goLogs/sdk/go/middleware/nethttp"
)

// patternHandler simulates what net/http.ServeMux does on Go >= 1.22: it stores
// the matched pattern in http.Request.Pattern before calling the handler. The
// sdk/go module targets Go 1.21, so the toolchain keeps the pre-1.22 ServeMux
// behaviour (GODEBUG=httpmuxgo121=1) in its own test binary — see
// TestMiddlewareDerivesTheRouteFromServeMuxPattern for the real-mux case.
func patternHandler(pattern string, handle func(http.ResponseWriter, *http.Request)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Pattern = pattern
		handle(w, r)
	})
}

// TestMiddlewareAdoptsTheServeMuxPattern checks that the SERVER span is renamed
// from http.Request.Pattern after the handler ran, without any WithRouteFunc:
// the span name must be the low-cardinality template, not the concrete path.
func TestMiddlewareAdoptsTheServeMuxPattern(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	handler := mw.Middleware(c)(patternHandler("GET /orders/{id}",
		func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, "order")
		}))
	srv := httptest.NewServer(handler)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/orders/12345")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "order" {
		t.Fatalf("body = %q", body)
	}

	s := col.waitSpans(t, 1)[0]
	if s["name"] != "GET /orders/{id}" {
		t.Fatalf("span name = %v, want GET /orders/{id}", s["name"])
	}
	attrs, _ := s["attrs"].(map[string]any)
	if attrs["http.route"] != "/orders/{id}" {
		t.Errorf("http.route = %v, want /orders/{id}", attrs["http.route"])
	}
	if attrs["http.target"] != "/orders/12345" {
		t.Errorf("http.target = %v, want /orders/12345", attrs["http.target"])
	}

	// A second request with a different id must produce the same span name
	// (low cardinality).
	resp, err = http.Get(srv.URL + "/orders/7")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()
	names := map[string]bool{}
	for _, span := range col.waitSpans(t, 2) {
		names[span["name"].(string)] = true
	}
	if len(names) != 1 || !names["GET /orders/{id}"] {
		t.Fatalf("span names = %v, want only GET /orders/{id}", names)
	}
}

// TestMiddlewareAddsTheMethodToAPatternWithoutOne covers patterns registered
// without a method ("/orders/{id}"), which ServeMux also reports verbatim.
func TestMiddlewareAddsTheMethodToAPatternWithoutOne(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	handler := mw.Middleware(c)(patternHandler("/orders/{id}",
		func(w http.ResponseWriter, r *http.Request) {}))
	srv := httptest.NewServer(handler)
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/orders/42", "text/plain", nil)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	resp.Body.Close()

	s := col.waitSpans(t, 1)[0]
	if s["name"] != "POST /orders/{id}" {
		t.Fatalf("span name = %v, want POST /orders/{id}", s["name"])
	}
	if attrs, _ := s["attrs"].(map[string]any); attrs["http.route"] != "/orders/{id}" {
		t.Errorf("http.route = %v, want /orders/{id}", attrs["http.route"])
	}
}

// TestMiddlewarePatternWinsOverRouteFunc checks that a configured route
// function does not prevent the router pattern from naming the span.
func TestMiddlewarePatternWinsOverRouteFunc(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	handler := mw.Middleware(c, mw.WithRouteFunc(func(*http.Request) string {
		return "<route-func>"
	}))(patternHandler("POST /items", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	srv := httptest.NewServer(handler)
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/items", "text/plain", nil)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	resp.Body.Close()

	s := col.waitSpans(t, 1)[0]
	if s["name"] != "POST /items" {
		t.Fatalf("span name = %v, want POST /items (router pattern)", s["name"])
	}
	if attrs, _ := s["attrs"].(map[string]any); attrs["http.route"] != "/items" {
		t.Errorf("http.route = %v, want /items", attrs["http.route"])
	}
}

// TestMiddlewarePatternOnPanic checks that a panicking handler still gets the
// route template (the router matched the pattern before calling the handler).
func TestMiddlewarePatternOnPanic(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	handler := mw.Middleware(c)(patternHandler("GET /boom/{id}",
		func(w http.ResponseWriter, r *http.Request) {
			panic("kaboom")
		}))
	srv := httptest.NewServer(handler)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/boom/9")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()

	s := col.waitSpans(t, 1)[0]
	if s["name"] != "GET /boom/{id}" {
		t.Fatalf("span name = %v, want GET /boom/{id}", s["name"])
	}
	if s["status"] != "ERROR" {
		t.Errorf("span status = %v, want ERROR", s["status"])
	}
}

// TestMiddlewareKeepsThePathWithoutAPattern checks that requests without a
// pattern (custom routers) keep the provisional path name.
func TestMiddlewareKeepsThePathWithoutAPattern(t *testing.T) {
	col := newCollector(t)
	c := newClient(t, col)
	handler := mw.Middleware(c)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}))
	srv := httptest.NewServer(handler)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/no/pattern/1")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()
	s := col.waitSpans(t, 1)[0]
	if s["name"] != "GET /no/pattern/1" {
		t.Fatalf("span name = %v, want the request path", s["name"])
	}
}

// muxPatternsEnabled reports whether the running binary uses the Go >= 1.22
// ServeMux (GODEBUG httpmuxgo121=0). It is false for this module by default,
// because sdk/go targets Go 1.21, which makes cmd/go select
// httpmuxgo121=1 for the module's binaries.
func muxPatternsEnabled() bool {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /probe/{id}", func(http.ResponseWriter, *http.Request) {})
	request := httptest.NewRequest(http.MethodGet, "/probe/1", nil)
	mux.ServeHTTP(httptest.NewRecorder(), request)
	return request.Pattern == "GET /probe/{id}"
}

// TestMiddlewareDerivesTheRouteFromServeMuxPattern runs the same check against a
// real ServeMux with method+wildcard patterns. It needs Go >= 1.23 and the
// post-1.22 ServeMux; run it with GODEBUG=httpmuxgo121=0 go test ./middleware/nethttp/.
func TestMiddlewareDerivesTheRouteFromServeMuxPattern(t *testing.T) {
	if !muxPatternsEnabled() {
		t.Skip("http.ServeMux runs in Go 1.21 compatibility mode (GODEBUG=httpmuxgo121=1); " +
			"rerun with GODEBUG=httpmuxgo121=0")
	}
	col := newCollector(t)
	c := newClient(t, col)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "order "+r.PathValue("id"))
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	})
	srv := httptest.NewServer(mw.Middleware(c)(mux))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/orders/12345")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "order 12345" {
		t.Fatalf("body = %q", body)
	}

	s := col.waitSpans(t, 1)[0]
	if s["name"] != "GET /orders/{id}" {
		t.Fatalf("span name = %v, want GET /orders/{id}", s["name"])
	}
	if attrs, _ := s["attrs"].(map[string]any); attrs["http.route"] != "/orders/{id}" {
		t.Errorf("http.route = %v, want /orders/{id}", attrs["http.route"])
	}

	resp, err = http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	resp.Body.Close()
	names := map[string]bool{}
	for _, span := range col.waitSpans(t, 2) {
		names[span["name"].(string)] = true
	}
	for _, want := range []string{"GET /orders/{id}", "GET /healthz"} {
		if !names[want] {
			t.Errorf("missing span name %q (got %v)", want, names)
		}
	}
}
