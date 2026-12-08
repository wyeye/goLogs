// Package web embeds the built Web UI into the golog-server binary
// (docs/architecture.md §10, docs/decisions.md D-15: React 18 + Vite, build
// output in web/dist, served by go:embed, no CDN) and serves it with the
// caching and SPA-fallback rules a single-page application needs.
//
// The handler is tolerant of a missing build: the embedded dist of a source
// checkout holds no index.html (dist is a build output and stays out of git), so
// the handler serves a built-in page that answers "/" with an explanation
// instead of a 404.
package web

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strings"
	"time"
)

// distFS holds the Vite build output. `all:` includes files whose names start
// with "_" or "." (Vite emits some). dist is not tracked by git; the committed
// dist/.keep only keeps the directory (go:embed needs one matchable file) so a
// fresh checkout compiles.
//
//go:embed all:dist
var distFS embed.FS

// placeholderIndex is the entry document served when the UI was never built.
// It lives in Go rather than in dist because dist belongs to Vite (which wipes
// it on every build).
const placeholderIndex = `<!doctype html>
<html lang="zh-CN">
  <head><meta charset="utf-8" /><title>goLogs</title></head>
  <body><p>goLogs UI not built. Run <code>make web-embed</code>.</p></body>
</html>
`

// Cache headers (seconds).
const (
	// immutableMaxAge is one year: hashed Vite assets never change under the
	// same URL.
	immutableMaxAge = 365 * 24 * 60 * 60
	// staticMaxAge is the cache lifetime of non-hashed files (favicon, ...).
	staticMaxAge = 3600
)

// DefaultAssetPrefix is the Vite asset directory served with an immutable cache
// policy.
const DefaultAssetPrefix = "/assets/"

// Config configures a Handler.
type Config struct {
	// FS is the UI file system (default: the embedded dist directory).
	FS fs.FS
	// AssetPrefix marks content-addressed files that can be cached forever
	// (default "/assets/").
	AssetPrefix string
	// IndexFile is the SPA entry document (default "index.html").
	IndexFile string
}

// Handler serves the Web UI: files as-is, index.html for SPA navigations and a
// JSON 404 for unknown API paths.
type Handler struct {
	fs          fs.FS
	assetPrefix string
	indexFile   string
	// placeholder, when set, replaces the entry document read from fs: the UI
	// was not built, so there is no index file to serve.
	placeholder []byte
}

// NewHandler validates cfg and returns the UI handler.
func NewHandler(cfg Config) (*Handler, error) {
	embedded := cfg.FS == nil
	fsys := cfg.FS
	if embedded {
		sub, err := fs.Sub(distFS, "dist")
		if err != nil {
			return nil, err
		}
		fsys = sub
	}
	if cfg.AssetPrefix == "" {
		cfg.AssetPrefix = DefaultAssetPrefix
	}
	if !strings.HasPrefix(cfg.AssetPrefix, "/") {
		cfg.AssetPrefix = "/" + cfg.AssetPrefix
	}
	if cfg.IndexFile == "" {
		cfg.IndexFile = "index.html"
	}
	h := &Handler{
		fs:          fsys,
		assetPrefix: cfg.AssetPrefix,
		indexFile:   cfg.IndexFile,
	}
	if _, err := fs.Stat(fsys, cfg.IndexFile); err != nil {
		if !embedded {
			// An explicitly supplied FS is a caller's build: falling back to the
			// "not built" page would hide a packaging mistake.
			return nil, errors.New("web: UI index file " + cfg.IndexFile + " is missing from the embedded dist")
		}
		h.placeholder = []byte(placeholderIndex)
	}
	return h, nil
}

// DistFS returns the embedded dist directory as an fs.FS (for tests and
// diagnostics).
func DistFS() fs.FS {
	sub, err := fs.Sub(distFS, "dist")
	if err != nil {
		return fs.FS(nil)
	}
	return sub
}

// maxIndexBytes bounds the entry document read by AssetBase.
const maxIndexBytes = 1 << 20

// AssetBase returns the URL prefix the entry document references its hashed
// assets with — the Vite `base` of the build ("" for the root) — and whether it
// could be determined. It is the build-time half of http.base_path: a UI built
// for "/" cannot be served under "/gologs" (its assets are absolute URLs), so
// the server compares this with its configuration at start-up.
//
// Only the entry document is inspected: Vite emits the assets as absolute paths
// in src/href attributes ("<base>assets/<name>"). An absolute URL on another
// host, a protocol-relative reference and a document without asset references
// all report ok=false.
func (h *Handler) AssetBase() (string, bool) {
	if h.placeholder != nil {
		// The UI was never built: there is no build prefix to compare.
		return "", false
	}
	file, err := h.fs.Open(h.indexFile)
	if err != nil {
		return "", false
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, maxIndexBytes))
	if err != nil {
		return "", false
	}
	for _, attr := range []string{`src="`, `href="`} {
		rest := data
		for {
			i := bytes.Index(rest, []byte(attr))
			if i < 0 {
				break
			}
			rest = rest[i+len(attr):]
			end := bytes.IndexByte(rest, '"')
			if end < 0 {
				break
			}
			value := string(rest[:end])
			if k := strings.Index(value, h.assetPrefix); k >= 0 {
				base := strings.TrimSuffix(value[:k], "/")
				// "" is the root; anything else must be a local path (an
				// external or protocol-relative asset host says nothing
				// about this server's prefix).
				if base == "" {
					return "", true
				}
				if strings.HasPrefix(base, "/") && !strings.HasPrefix(base, "//") {
					return base, true
				}
			}
		}
	}
	return "", false
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet, http.MethodHead:
	default:
		w.Header().Set("Allow", "GET, HEAD")
		writeAPIError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}

	urlPath := r.URL.Path
	if urlPath == "" {
		urlPath = "/"
	}
	clean := path.Clean(urlPath)
	if isAPIPath(clean) {
		writeAPIError(w, http.StatusNotFound, "NOT_FOUND", "no such API endpoint")
		return
	}

	name := strings.TrimPrefix(clean, "/")
	if name == "" || name == "." {
		h.serveFile(w, r, h.indexFile, true)
		return
	}
	if info, err := fs.Stat(h.fs, name); err == nil && !info.IsDir() {
		// Match the asset prefix against the cleaned path: `/assets/../x` must
		// not inherit the immutable cache policy of a hashed asset (and the raw
		// path must never decide routing at all).
		hashed := strings.HasPrefix(clean, h.assetPrefix)
		h.serveFile(w, r, name, hashed)
		return
	}

	if h.placeholder != nil && strings.HasPrefix(clean, h.assetPrefix) {
		// A UI that was never built has no assets: answering a script or
		// stylesheet request with the placeholder document would only hide the
		// real cause behind a console error.
		writeAPIError(w, http.StatusNotFound, "NOT_FOUND", "UI asset not found: the UI was not built")
		return
	}

	// Not a file: a client-side route. Hand the SPA its entry document.
	h.serveFile(w, r, h.indexFile, false)
}

// serveFile writes one file with the cache policy of its kind.
func (h *Handler) serveFile(w http.ResponseWriter, r *http.Request, name string, immutable bool) {
	var data []byte
	if name == h.indexFile && h.placeholder != nil {
		data = h.placeholder
	} else {
		file, err := h.fs.Open(name)
		if err != nil {
			writeAPIError(w, http.StatusNotFound, "NOT_FOUND", "UI asset not found")
			return
		}
		defer func() { _ = file.Close() }()
		data, err = io.ReadAll(file)
		if err != nil {
			writeAPIError(w, http.StatusInternalServerError, "INTERNAL", "could not read UI asset")
			return
		}
	}

	header := w.Header()
	header.Set("Content-Type", contentType(name))
	header.Set("X-Content-Type-Options", "nosniff")
	switch {
	case name == h.indexFile:
		// The entry document references hashed assets: it must be revalidated
		// on every navigation so a new deployment is picked up immediately.
		header.Set("Cache-Control", "no-cache, no-store, must-revalidate")
	case immutable:
		header.Set("Cache-Control", "public, max-age=31536000, immutable")
	default:
		header.Set("Cache-Control", "public, max-age=3600")
	}
	http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(data))
}

// contentType returns the Content-Type for a UI file name.
func contentType(name string) string {
	switch strings.ToLower(path.Ext(name)) {
	case ".html":
		return "text/html; charset=utf-8"
	case ".js", ".mjs":
		return "text/javascript; charset=utf-8"
	case ".css":
		return "text/css; charset=utf-8"
	case ".json", ".map":
		return "application/json; charset=utf-8"
	case ".svg":
		return "image/svg+xml"
	case ".txt":
		return "text/plain; charset=utf-8"
	case ".webmanifest":
		return "application/manifest+json"
	}
	if ct := mime.TypeByExtension(path.Ext(name)); ct != "" {
		return ct
	}
	return "application/octet-stream"
}

// isAPIPath reports whether path belongs to the API namespace, which must never
// be answered with the SPA document.
func isAPIPath(p string) bool {
	return p == "/api" || strings.HasPrefix(p, "/api/") ||
		p == "/v1" || strings.HasPrefix(p, "/v1/")
}

// apiError is the docs/api.md §1.1 error envelope.
type apiError struct {
	Error apiErrorBody `json:"error"`
}

type apiErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// writeAPIError writes a JSON error response.
func writeAPIError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(apiError{Error: apiErrorBody{Code: code, Message: message}})
}
