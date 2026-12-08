package web

import (
	"encoding/json"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"
)

// testFS is a minimal Vite-like build.
func testFS() fstest.MapFS {
	return fstest.MapFS{
		"index.html":              &fstest.MapFile{Data: []byte("<!doctype html><html><body>golog-ui</body></html>")},
		"favicon.svg":             &fstest.MapFile{Data: []byte("<svg></svg>")},
		"assets/index-abc123.js":  &fstest.MapFile{Data: []byte("console.log('ui')")},
		"assets/index-abc123.css": &fstest.MapFile{Data: []byte("body{}")},
	}
}

func newTestHandler(t *testing.T) *Handler {
	t.Helper()
	h, err := NewHandler(Config{FS: testFS()})
	require.NoError(t, err)
	return h
}

func TestServeIndexRoot(t *testing.T) {
	h := newTestHandler(t)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "text/html; charset=utf-8", rec.Header().Get("Content-Type"))
	require.Equal(t, "no-cache, no-store, must-revalidate", rec.Header().Get("Cache-Control"))
	require.Equal(t, "nosniff", rec.Header().Get("X-Content-Type-Options"))
	require.Contains(t, rec.Body.String(), "golog-ui")
}

func TestServeHashedAssetImmutable(t *testing.T) {
	h := newTestHandler(t)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/assets/index-abc123.js", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "public, max-age=31536000, immutable", rec.Header().Get("Cache-Control"))
	require.Equal(t, "text/javascript; charset=utf-8", rec.Header().Get("Content-Type"))
	require.Equal(t, "console.log('ui')", rec.Body.String())
}

func TestServeNonHashedFile(t *testing.T) {
	h := newTestHandler(t)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/favicon.svg", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "public, max-age=3600", rec.Header().Get("Cache-Control"))
	require.Equal(t, "image/svg+xml", rec.Header().Get("Content-Type"))
}

func TestSPAFallback(t *testing.T) {
	h := newTestHandler(t)
	for _, p := range []string{"/logs", "/traces/4bf92f3577b34da6a3ce929d0e0e4736", "/admin/apps", "/logs/nested/path?from=1"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		require.Equal(t, http.StatusOK, rec.Code, p)
		require.Contains(t, rec.Body.String(), "golog-ui", p)
		require.Equal(t, "no-cache, no-store, must-revalidate", rec.Header().Get("Cache-Control"), p)
	}
}

func TestUnknownAPIIsJSON404(t *testing.T) {
	h := newTestHandler(t)
	for _, p := range []string{"/api", "/api/v1/nope", "/api/v1/logs/unknown/extra/deep", "/v1", "/v1/nope"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		require.Equal(t, http.StatusNotFound, rec.Code, p)
		require.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"))
		var body struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), p)
		require.Equal(t, "NOT_FOUND", body.Error.Code, p)
	}
}

func TestCleanedPathCannotBypassAPIRouting(t *testing.T) {
	h := newTestHandler(t)
	// The API namespace is decided on the cleaned path, never on the raw URL:
	// a path that only reaches /api/... after cleaning must still be a JSON 404
	// (not the SPA document).
	for _, raw := range []string{
		"/api/../api/v1/nope",
		"/assets/../api/v1/logs",
		"//api/v1/nope",
		"/./api/v1/nope",
	} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.URL.Path = raw
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		require.Equal(t, http.StatusNotFound, rec.Code, raw)
		require.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"), raw)
		require.Contains(t, rec.Body.String(), "NOT_FOUND", raw)
	}
}

func TestAssetPrefixUsesCleanedPath(t *testing.T) {
	h := newTestHandler(t)
	// The raw path starts with /assets/ but cleaning resolves it to a
	// non-hashed file: it must NOT get the immutable asset cache policy.
	for _, raw := range []string{"/assets/../favicon.svg", "//assets/../favicon.svg"} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.URL.Path = raw
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, raw)
		require.Equal(t, "image/svg+xml", rec.Header().Get("Content-Type"), raw)
		require.Equal(t, "public, max-age=3600", rec.Header().Get("Cache-Control"), raw)
	}
}

func TestNoDirectoryListing(t *testing.T) {
	h := newTestHandler(t)
	// A directory path is served the SPA entry document, never a generated
	// directory index of the embedded files.
	for _, p := range []string{"/assets", "/assets/", "/assets/../assets"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		require.Equal(t, http.StatusOK, rec.Code, p)
		require.Equal(t, "text/html; charset=utf-8", rec.Header().Get("Content-Type"), p)
		require.Contains(t, rec.Body.String(), "golog-ui", p)
		require.NotContains(t, rec.Body.String(), "index-abc123.js", p)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	h := newTestHandler(t)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader("")))
	require.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	require.Contains(t, rec.Header().Get("Allow"), "GET")
}

func TestHeadRequest(t *testing.T) {
	h := newTestHandler(t)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodHead, "/assets/index-abc123.css", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Empty(t, rec.Body.String())
	require.NotEmpty(t, rec.Header().Get("Content-Length"))
}

func TestNewHandlerRejectsMissingIndex(t *testing.T) {
	_, err := NewHandler(Config{FS: fstest.MapFS{"other.txt": &fstest.MapFile{Data: []byte("x")}}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "index.html")
}

func TestEmbeddedPlaceholderHandler(t *testing.T) {
	// A source checkout ships no UI build (dist is git-ignored), so the zero
	// Config falls back to the built-in page that explains how to build it.
	h, err := NewHandler(Config{})
	require.NoError(t, err)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), "make web-embed")
	require.Equal(t, "text/html; charset=utf-8", rec.Header().Get("Content-Type"))
	require.Equal(t, "no-cache, no-store, must-revalidate", rec.Header().Get("Cache-Control"))

	// Client-side routes get the same page, but asset requests must not: an
	// unbuilt UI has no scripts or stylesheets to serve.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/logs", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), "make web-embed")

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/assets/index-abc123.js", nil))
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"))
}

func TestDistFS(t *testing.T) {
	fsys := DistFS()
	require.NotNil(t, fsys)
	// dist itself is a build output: only the keep-file is committed.
	_, err := fs.Stat(fsys, ".keep")
	require.NoError(t, err)
}

func TestContentType(t *testing.T) {
	cases := map[string]string{
		"a.html":        "text/html; charset=utf-8",
		"a.js":          "text/javascript; charset=utf-8",
		"a.mjs":         "text/javascript; charset=utf-8",
		"a.css":         "text/css; charset=utf-8",
		"a.json":        "application/json; charset=utf-8",
		"a.map":         "application/json; charset=utf-8",
		"a.svg":         "image/svg+xml",
		"a.txt":         "text/plain; charset=utf-8",
		"a.woff2":       "font/woff2",
		"a.unknown":     "application/octet-stream",
		"a.webmanifest": "application/manifest+json",
	}
	for name, want := range cases {
		require.Equal(t, want, contentType(name), name)
	}
}

func TestAssetBase(t *testing.T) {
	handler := func(index string) *Handler {
		t.Helper()
		h, err := NewHandler(Config{FS: fstest.MapFS{
			"index.html":    &fstest.MapFile{Data: []byte(index)},
			"assets/app.js": &fstest.MapFile{Data: []byte("x")},
		}})
		require.NoError(t, err)
		return h
	}

	root, ok := handler(`<script type="module" crossorigin src="/assets/index-abc.js"></script>`).AssetBase()
	require.True(t, ok)
	require.Empty(t, root, "a root build reports the empty prefix")

	sub, ok := handler(`<script type="module" crossorigin src="/gologs/assets/index-abc.js"></script>`).AssetBase()
	require.True(t, ok)
	require.Equal(t, "/gologs", sub)

	// Nested prefixes and stylesheet-only builds are found too.
	nested, ok := handler(`<link rel="stylesheet" href="/logs/gologs/assets/index.css">`).AssetBase()
	require.True(t, ok)
	require.Equal(t, "/logs/gologs", nested)

	// An asset on another host says nothing about this server's prefix.
	_, ok = handler(`<script src="https://cdn.example.com/assets/app.js"></script>`).AssetBase()
	require.False(t, ok)

	// No asset reference at all (e.g. the placeholder page).
	_, ok = handler(`<html><body>golog</body></html>`).AssetBase()
	require.False(t, ok)
}
