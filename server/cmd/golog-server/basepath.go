package main

import (
	"net/http"
	"strings"

	"github.com/wyeye/goLogs/server/internal/platform/config"
)

// mountBasePath serves h under the http.base_path prefix (docs/operations.md
// §2.4): every request must carry the prefix, which is stripped before h sees
// it, so the routes, the auth allowlists and the Web UI stay relative to the
// root they were written against.
//
// The wrapper sits *inside* httpx.Chain, so request logging still reports the
// external path (prefix included) while everything below it — ServeMux
// patterns, ConsoleAuth's AllowQueryToken prefixes, the embedded UI's /assets/
// cache rule — sees the stripped one.
//
// A reverse proxy in front of the server must forward the prefix unchanged; a
// proxy that also strips it would leave the server with unprefixed paths and a
// JSON 404.
func mountBasePath(base string, h http.Handler) http.Handler {
	base = config.NormalizeBasePath(base)
	if base == "" {
		return h
	}
	if h == nil {
		h = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if p == base {
			// "/gologs" would resolve the SPA's relative references against
			// "/", so send the client to the canonical "/gologs/".
			u := *r.URL
			u.Path = base + "/"
			u.RawPath = ""
			http.Redirect(w, r, u.RequestURI(), http.StatusPermanentRedirect)
			return
		}
		if !strings.HasPrefix(p, base+"/") {
			// Outside the prefix this process has no routes: answer with the
			// docs/api.md §1.1 envelope instead of the plain-text mux 404, and
			// name the prefix so a misconfigured proxy is obvious.
			writeJSON(w, http.StatusNotFound, map[string]any{
				"error": map[string]any{
					"code":    "NOT_FOUND",
					"message": "no such API endpoint (this server is mounted at " + base + "/)",
				},
			})
			return
		}
		stripped := new(http.Request)
		*stripped = *r
		u := *r.URL
		u.Path = strings.TrimPrefix(p, base)
		if r.URL.RawPath != "" {
			// Keep the escaped form consistent with the stripped Path, or
			// EscapedPath() would fall back to re-escaping Path (dropping e.g.
			// an escaped slash inside a path segment).
			if raw := strings.TrimPrefix(r.URL.RawPath, base); strings.HasPrefix(raw, "/") {
				u.RawPath = raw
			} else {
				u.RawPath = ""
			}
		}
		stripped.URL = &u
		h.ServeHTTP(&basePathWriter{ResponseWriter: w, base: base}, stripped)
	})
}

// basePathWriter prefixes the Location header of redirects issued by handlers
// below the mount: ServeMux builds its own trailing-slash and path-clean
// redirects from the stripped path, which would send the client outside the
// prefix. It also exposes the wrapped writer, so http.ResponseController and
// httpx.SupportsFlush reach the real Flusher through the Unwrap chain (Live
// Tail SSE flushes on every event).
type basePathWriter struct {
	http.ResponseWriter
	base string
}

// Unwrap returns the wrapped writer (http.ResponseController).
func (w *basePathWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// WriteHeader rewrites a local redirect target to the prefixed path.
func (w *basePathWriter) WriteHeader(status int) {
	if status >= http.StatusMultipleChoices && status < http.StatusBadRequest {
		if loc := w.Header().Get("Location"); isLocalPath(loc) {
			if loc != w.base && !strings.HasPrefix(loc, w.base+"/") {
				w.Header().Set("Location", w.base+loc)
			}
		}
	}
	w.ResponseWriter.WriteHeader(status)
}

// isLocalPath reports whether loc is an absolute path on this host (not an
// absolute URL and not a protocol-relative "//host" reference).
func isLocalPath(loc string) bool {
	return strings.HasPrefix(loc, "/") && !strings.HasPrefix(loc, "//")
}
