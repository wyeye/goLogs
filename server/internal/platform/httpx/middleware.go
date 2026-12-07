package httpx

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"net/url"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"time"
)

// StatusRecorder wraps a ResponseWriter and remembers the status code and the
// number of body bytes so RequestLog can report them. It preserves every
// optional HTTP interface the wrapped writer implements: Flush (required by SSE,
// docs/api.md §3.5), Unwrap (http.ResponseController) and the write-header
// state.
type StatusRecorder struct {
	http.ResponseWriter
	status      int
	bytes       int64
	wroteHeader bool
}

// NewStatusRecorder wraps w.
func NewStatusRecorder(w http.ResponseWriter) *StatusRecorder {
	return &StatusRecorder{ResponseWriter: w}
}

// WriteHeader records the status and forwards it.
func (r *StatusRecorder) WriteHeader(status int) {
	if !r.wroteHeader {
		r.status = status
		r.wroteHeader = true
	}
	r.ResponseWriter.WriteHeader(status)
}

// Write records the body size and forwards the write (implicitly sending 200 OK
// when the handler did not call WriteHeader).
func (r *StatusRecorder) Write(b []byte) (int, error) {
	if !r.wroteHeader {
		r.status = http.StatusOK
		r.wroteHeader = true
	}
	n, err := r.ResponseWriter.Write(b)
	r.bytes += int64(n)
	return n, err
}

// Flush implements http.Flusher. Flushing a writer that cannot flush (for
// example a recorder over httptest.ResponseRecorder's non-flushing wrapper) is
// a no-op; SupportsFlush tells handlers whether flushing works at all.
func (r *StatusRecorder) Flush() {
	if !r.wroteHeader {
		r.status = http.StatusOK
		r.wroteHeader = true
	}
	if f, ok := flusherBelow(r.ResponseWriter); ok {
		f.Flush()
	}
}

// FlushSupported reports whether the wrapped writer can flush.
func (r *StatusRecorder) FlushSupported() bool { return SupportsFlush(r.ResponseWriter) }

// Status returns the recorded status code (200 once a body byte was written, 0
// before anything was sent).
func (r *StatusRecorder) Status() int { return r.status }

// Bytes returns the number of body bytes written.
func (r *StatusRecorder) Bytes() int64 { return r.bytes }

// WroteHeader reports whether the response headers were sent already.
func (r *StatusRecorder) WroteHeader() bool { return r.wroteHeader }

// Unwrap returns the wrapped ResponseWriter (http.ResponseController).
func (r *StatusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// StatusOf returns the status of an already-wrapped writer, or 0 when w is not a
// StatusRecorder.
func StatusOf(w http.ResponseWriter) int {
	if sr, ok := w.(*StatusRecorder); ok {
		return sr.Status()
	}
	return 0
}

// SupportsFlush reports whether w (or the writer it wraps) implements
// http.Flusher. It is the guard SSE handlers use before committing the
// text/event-stream headers.
func SupportsFlush(w http.ResponseWriter) bool {
	if w == nil {
		return false
	}
	if s, ok := w.(interface{ FlushSupported() bool }); ok {
		return s.FlushSupported()
	}
	if _, ok := w.(http.Flusher); ok {
		return true
	}
	if u, ok := w.(interface{ Unwrap() http.ResponseWriter }); ok {
		if inner := u.Unwrap(); inner != nil && inner != w {
			return SupportsFlush(inner)
		}
	}
	return false
}

// flusherBelow walks the Unwrap chain to the first http.Flusher.
func flusherBelow(w http.ResponseWriter) (http.Flusher, bool) {
	for w != nil {
		if f, ok := w.(http.Flusher); ok {
			return f, true
		}
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return nil, false
		}
		w = u.Unwrap()
	}
	return nil, false
}

// Recover turns a handler panic into a 500 INTERNAL response (docs/api.md
// §1.1) and logs it with the stack trace. When the response is already
// committed it only logs, because the status line cannot be changed any more.
// http.ErrAbortHandler is re-panicked: it is the documented way to abort a
// response (for example after a client disconnect).
func Recover(logger *slog.Logger) func(http.Handler) http.Handler {
	logger = orDefaultLogger(logger)
	return func(next http.Handler) http.Handler {
		if next == nil {
			next = http.NotFoundHandler()
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rec := NewStatusRecorder(w)
			defer func() {
				recovered := recover()
				if recovered == nil {
					return
				}
				if err, ok := recovered.(error); ok && err == http.ErrAbortHandler {
					panic(recovered)
				}
				logger.ErrorContext(r.Context(), "http: handler panic",
					"method", r.Method,
					"path", r.URL.Path,
					"panic", recovered,
					"stack", string(debug.Stack()),
				)
				if rec.WroteHeader() {
					return
				}
				JSONError(rec, http.StatusInternalServerError, CodeInternal,
					"internal server error", nil)
			}()
			next.ServeHTTP(rec, r)
		})
	}
}

// RequestLog logs one line per request: method, path, status, duration and body
// bytes. The query string is logged with the `token` parameter removed, because
// EventSource clients pass the console token in the URL
// (docs/api.md §3.5).
func RequestLog(logger *slog.Logger) func(http.Handler) http.Handler {
	logger = orDefaultLogger(logger)
	return func(next http.Handler) http.Handler {
		if next == nil {
			next = http.NotFoundHandler()
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			started := time.Now()
			rec := NewStatusRecorder(w)
			next.ServeHTTP(rec, r)
			status := rec.Status()
			if status == 0 {
				status = http.StatusOK
			}
			level := slog.LevelInfo
			switch {
			case status >= 500:
				level = slog.LevelError
			case status >= 400:
				level = slog.LevelWarn
			}
			attrs := []any{
				"method", r.Method,
				"path", r.URL.Path,
				"status", status,
				"duration_ms", time.Since(started).Milliseconds(),
				"bytes", rec.Bytes(),
				"remote_addr", r.RemoteAddr,
			}
			if id := RequestIDFrom(r.Context()); id != "" {
				attrs = append(attrs, "request_id", id)
			}
			if q := redactQuery(r.URL.RawQuery); q != "" {
				attrs = append(attrs, "query", q)
			}
			logger.Log(r.Context(), level, "http request", attrs...)
		})
	}
}

// contentSecurityPolicy is the Content-Security-Policy of the embedded console.
// It allows only same-origin resources plus what the UI actually needs:
//   - style-src 'unsafe-inline': React sets inline `style` attributes (virtual
//     list heights, waterfall offsets); there are no inline <style> blocks.
//   - img-src data:: the favicon in web/index.html is an inline data: SVG.
//   - connect-src 'self': the REST API and the SSE stream are same-origin.
//
// There are no inline <script> blocks, no eval/new Function, no workers, no
// blob: URLs and no external fonts/CDNs in web/, so script-src stays strict
// 'self' (defence in depth for the token kept in localStorage).
const contentSecurityPolicy = "default-src 'self'; script-src 'self'; " +
	"style-src 'self' 'unsafe-inline'; img-src 'self' data:; " +
	"font-src 'self' data:; connect-src 'self'; object-src 'none'; " +
	"base-uri 'self'; frame-ancestors 'none'; form-action 'self'"

// SecurityHeaders sets the conservative browser hardening headers of
// docs/architecture.md §8 (the API serves JSON only; the UI is hosted by the
// same process). The headers are set before the handler runs so they apply to
// JSON error replies and SSE streams as well; an inner handler (or an outer
// middleware) that already chose a Content-Security-Policy is left alone.
func SecurityHeaders() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if next == nil {
			next = http.NotFoundHandler()
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h := w.Header()
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("X-Frame-Options", "DENY")
			h.Set("Referrer-Policy", "no-referrer")
			// Only fill in a policy nobody has set yet: a handler with stricter
			// (or per-route different) requirements may still overwrite it by
			// calling Set before it writes the response.
			if h.Get("Content-Security-Policy") == "" {
				h.Set("Content-Security-Policy", contentSecurityPolicy)
			}
			next.ServeHTTP(w, r)
		})
	}
}

// redactQuery returns the query string in a stable form with the credential
// parameters removed. Everything else is kept, sorted, so log lines are
// comparable.
func redactQuery(raw string) string {
	if raw == "" {
		return ""
	}
	values, err := url.ParseQuery(raw)
	if err != nil {
		// Unparsable: keep the parameter names only, never the values, so a
		// misplaced token cannot leak.
		names := make([]string, 0, 4)
		for _, part := range strings.Split(raw, "&") {
			name, _, _ := strings.Cut(part, "=")
			if name != "" {
				names = append(names, name+"=<redacted>")
			}
		}
		sort.Strings(names)
		return strings.Join(names, "&")
	}
	redacted := false
	for _, name := range []string{QueryTokenParam, "api_key", "authorization"} {
		if _, ok := values[name]; ok {
			values.Del(name)
			redacted = true
		}
	}
	if !redacted {
		return raw
	}
	return values.Encode()
}

// orDefaultLogger returns logger, or the process default when nil.
func orDefaultLogger(logger *slog.Logger) *slog.Logger {
	if logger != nil {
		return logger
	}
	return slog.Default()
}

// RequestIDHeader is the request/response header carrying the request id.
const RequestIDHeader = "X-Request-Id"

// requestIDKey is the context key of the request id.
type requestIDKey struct{}

// RequestID assigns a request id to every request: the incoming X-Request-Id
// (bounded, sanitised) or a random 16-hex-digit value. It echoes the id in the
// response and stores it in the context so RequestLog can report it.
func RequestID() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if next == nil {
			next = http.NotFoundHandler()
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := sanitizeRequestID(r.Header.Get(RequestIDHeader))
			if id == "" {
				id = newRequestID()
			}
			w.Header().Set(RequestIDHeader, id)
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, id)))
		})
	}
}

// RequestIDFrom returns the request id assigned by RequestID ("" when absent).
func RequestIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// maxRequestIDLen bounds a caller supplied request id.
const maxRequestIDLen = 64

// sanitizeRequestID keeps an incoming request id only when it is a short,
// printable token (it ends up in logs and response headers).
func sanitizeRequestID(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > maxRequestIDLen {
		return ""
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			c == '-' || c == '_' || c == '.' {
			continue
		}
		return ""
	}
	return raw
}

// newRequestID returns a random 16-hex-digit id.
func newRequestID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failures are fatal in practice; fall back to a constant
		// prefix plus the nanosecond clock instead of panicking in a middleware.
		return "req-" + strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(b[:])
}
