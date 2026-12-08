package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	"github.com/wyeye/goLogs/server/web"
)

// echoPath reports the path the mounted handler actually sees.
func echoPath() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte(r.URL.Path + "|" + r.URL.RawQuery))
	})
}

func TestMountBasePathStripsPrefix(t *testing.T) {
	h := mountBasePath("/gologs", echoPath())

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/api/v1/logs?limit=5", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "/api/v1/logs|limit=5", rec.Body.String())

	// The root itself is inside the prefix too.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/", nil))
	require.Equal(t, "/|", rec.Body.String())

	// Nested prefixes work the same way.
	h = mountBasePath("/logs/gologs", echoPath())
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/logs/gologs/metrics", nil))
	require.Equal(t, "/metrics|", rec.Body.String())
}

func TestMountBasePathRedirectsBarePrefix(t *testing.T) {
	h := mountBasePath("/gologs", echoPath())

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs?token=t", nil))
	require.Equal(t, http.StatusPermanentRedirect, rec.Code)
	require.Equal(t, "/gologs/?token=t", rec.Header().Get("Location"))
}

func TestMountBasePathRejectsOutsidePaths(t *testing.T) {
	h := mountBasePath("/gologs", echoPath())

	for _, p := range []string{
		"/",
		"/healthz",
		"/api/v1/logs",
		"/gologsx/api/v1/logs", // prefix boundary, not a prefix match
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		require.Equalf(t, http.StatusNotFound, rec.Code, "path %s", p)
		var body struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		require.NoErrorf(t, json.Unmarshal(rec.Body.Bytes(), &body), "path %s", p)
		require.Equalf(t, "NOT_FOUND", body.Error.Code, "path %s", p)
		require.Containsf(t, body.Error.Message, "/gologs/", "path %s", p)
	}
}

func TestMountBasePathEmptyIsPassthrough(t *testing.T) {
	for _, base := range []string{"", "/"} {
		h := mountBasePath(base, echoPath())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil))
		require.Equal(t, "/api/v1/logs|", rec.Body.String())
	}
}

func TestMountBasePathKeepsEscapedPath(t *testing.T) {
	h := mountBasePath("/gologs", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(r.URL.EscapedPath()))
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/traces/a%2Fb", nil))
	require.Equal(t, "/traces/a%2Fb", rec.Body.String())
}

// TestBasePathAppSurface is the end-to-end check of http.base_path: the whole
// surface of a real App moves under the prefix and nothing is left at the root.
func TestBasePathAppSurface(t *testing.T) {
	const token = "metrics-token-0123456789"
	app := newOpsAppWith(t, func(cfg *config.Config) {
		cfg.HTTP.BasePath = "/gologs"
		cfg.HTTP.MetricsToken = token
	})

	// Bare prefix redirects to the canonical "/gologs/".
	rec := doGet(t, app.handler, "/gologs", "")
	require.Equal(t, http.StatusPermanentRedirect, rec.Code)
	require.Equal(t, "/gologs/", rec.Header().Get("Location"))

	// Operational endpoints answer under the prefix, with the same auth rules.
	rec = doGet(t, app.handler, "/gologs/healthz", "")
	require.Equal(t, http.StatusOK, rec.Code)
	rec = doGet(t, app.handler, "/gologs/metrics", "")
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	rec = doGet(t, app.handler, "/gologs/metrics", token)
	require.Equal(t, http.StatusOK, rec.Code)

	// The Web UI is served under the prefix (the embedded dist of a source
	// checkout holds no index.html, so the placeholder page answers).
	rec = doGet(t, app.handler, "/gologs/logs", "")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Header().Get("Content-Type"), "text/html")

	// Nothing stays at the root: unprefixed requests get the JSON 404 envelope.
	for _, p := range []string{"/healthz", "/metrics", "/api/v1/logs"} {
		rec = doGet(t, app.handler, p, token)
		require.Equalf(t, http.StatusNotFound, rec.Code, "path %s", p)
		require.Containsf(t, rec.Body.String(), `"NOT_FOUND"`, "path %s", p)
	}
}

// TestBasePathConsoleAuthSeesStrippedPath pins the interaction that would
// otherwise break silently: ConsoleAuth matches its AllowQueryToken prefixes
// against the stripped path, so Live Tail keeps working under a base path.
func TestBasePathConsoleAuthSeesStrippedPath(t *testing.T) {
	const token = "console-token-0123456789"
	mux := http.NewServeMux()
	mux.Handle("/api/v1/logs/stream", httpx.ConsoleAuth([]string{token},
		httpx.AllowQueryToken("/api/v1/logs/stream"))(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))

	h := mountBasePath("/gologs", mux)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/api/v1/logs/stream?token="+token, nil))
	require.Equal(t, http.StatusOK, rec.Code, "the EventSource token must be accepted under the prefix")

	// A different path keeps rejecting the query token (the allowlist is not
	// widened by the prefix).
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/api/v1/logs?token="+token, nil))
	require.Equal(t, http.StatusNotFound, rec.Code)
}

// TestBasePathRewritesRedirects keeps the client inside the prefix: ServeMux
// and handlers below the mount build Location from the stripped path.
func TestBasePathRewritesRedirects(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/logs", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/go", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/api/v1/logs?x=1", http.StatusFound)
	})
	mux.HandleFunc("/ext", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://example.com/x", http.StatusFound)
	})
	mux.HandleFunc("/proto", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "//example.com/x", http.StatusFound)
	})
	h := mountBasePath("/gologs", mux)

	// ServeMux's own path-clean redirect (built from the stripped path).
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/api/v1//logs", nil))
	require.Equal(t, http.StatusTemporaryRedirect, rec.Code)
	require.Equal(t, "/gologs/api/v1/logs", rec.Header().Get("Location"))

	// A handler redirect to a root-relative target.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/go", nil))
	require.Equal(t, http.StatusFound, rec.Code)
	require.Equal(t, "/gologs/api/v1/logs?x=1", rec.Header().Get("Location"))

	// Absolute URLs and protocol-relative references are not local paths and
	// must be left alone.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/ext", nil))
	require.Equal(t, "https://example.com/x", rec.Header().Get("Location"))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/proto", nil))
	require.Equal(t, "//example.com/x", rec.Header().Get("Location"))
}

// TestBasePathWriterKeepsFlushAndUnwrap pins what Live Tail needs: the wrapper
// must not hide the underlying Flusher from http.ResponseController.
func TestBasePathWriterKeepsFlushAndUnwrap(t *testing.T) {
	var flushed bool
	inner := &flushRecorder{ResponseRecorder: httptest.NewRecorder(), flushed: &flushed}
	h := mountBasePath("/gologs", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.True(t, httpx.SupportsFlush(w))
		require.NoError(t, http.NewResponseController(w).Flush())
	}))
	h.ServeHTTP(inner, httptest.NewRequest(http.MethodGet, "/gologs/api/v1/logs/stream", nil))
	require.True(t, flushed)
}

// flushRecorder is a ResponseWriter that can flush, like the real one behind
// StatusRecorder.
type flushRecorder struct {
	*httptest.ResponseRecorder
	flushed *bool
}

func (f *flushRecorder) Flush() { *f.flushed = true }

// TestBasePathServesSPAWithAssets is the UI half of a sub-path deployment: the
// index document is served under the prefix, its (build-time prefixed) asset
// URLs resolve, client-side routes fall back to the index and hashed assets
// keep the immutable cache policy.
func TestBasePathServesSPAWithAssets(t *testing.T) {
	ui, err := web.NewHandler(web.Config{FS: fstest.MapFS{
		"index.html":    {Data: []byte(`<script src="/gologs/assets/app.js"></script>`)},
		"assets/app.js": {Data: []byte("console.log(1)")},
	}})
	require.NoError(t, err)
	h := mountBasePath("/gologs", ui)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), "/gologs/assets/app.js")
	require.Contains(t, rec.Header().Get("Cache-Control"), "no-store")

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/assets/app.js", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "console.log(1)", rec.Body.String())
	require.Contains(t, rec.Header().Get("Cache-Control"), "immutable")

	// A client-side route (no file) gets the entry document.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/traces/abc", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), "/gologs/assets/app.js")
}

// TestBasePathKeepsAPINamespaceJSON pins that the SPA fallback does not swallow
// unknown API paths under a prefix: they keep the docs/api.md §1.1 envelope.
func TestBasePathKeepsAPINamespaceJSON(t *testing.T) {
	console := http.NewServeMux()
	console.HandleFunc("/api/v1/logs", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	root := http.NewServeMux()
	root.Handle("/api/", notFoundJSON(console))
	root.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte("<html>spa</html>"))
	})
	h := mountBasePath("/gologs", root)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/api/v1/logs", nil))
	require.Equal(t, http.StatusOK, rec.Code)

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/api/v2/nope", nil))
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Contains(t, rec.Header().Get("Content-Type"), "application/json")
	require.Contains(t, rec.Body.String(), `"NOT_FOUND"`)

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/gologs/logs", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), "spa")
}
