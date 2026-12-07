// Package nethttp provides goLogs tracing middleware for net/http servers.
//
// It extracts the W3C traceparent header, starts a SERVER span named
// "<METHOD> <route>", puts the span into the request context (so log records
// carry the trace/span ids), writes the X-Trace-Id response header and turns
// panics into ERROR spans instead of crashing the process.
package nethttp

import (
	"bufio"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strings"

	golog "github.com/wyeye/goLogs/sdk/go"
)

// Option configures the middleware.
type Option func(*config)

type config struct {
	routeFunc func(*http.Request) string
	logger    *slog.Logger
	recover   bool
}

// WithRouteFunc supplies a low-cardinality route name when the request has no
// http.Request.Pattern, i.e. when the handler does not route through a
// net/http ServeMux (chi, gorilla/mux, a hand-written router, ...). Without it
// the span name falls back to the raw request path, which has unbounded
// cardinality. It is not called when a ServeMux pattern is available after
// the handler ran.
func WithRouteFunc(f func(*http.Request) string) Option {
	return func(c *config) { c.routeFunc = f }
}

// WithLogger sets the logger used for recovered panics. The default is a
// logger backed by the client's own handler, so panics show up in goLogs.
func WithLogger(l *slog.Logger) Option {
	return func(c *config) { c.logger = l }
}

// WithoutRecovery disables panic recovery: panics are logged, the span is
// marked as failed and the panic continues to unwind.
func WithoutRecovery() Option {
	return func(c *config) { c.recover = false }
}

// Middleware returns the goLogs server middleware for c. A nil client makes the
// middleware a pass-through (it still propagates an inbound traceparent).
func Middleware(c *golog.Client, opts ...Option) func(http.Handler) http.Handler {
	cfg := config{recover: true}
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	if cfg.logger == nil {
		if c != nil {
			cfg.logger = slog.New(c.Handler())
		} else {
			cfg.logger = slog.Default()
		}
	}
	return func(next http.Handler) http.Handler {
		if next == nil {
			next = http.NotFoundHandler()
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			route := routeName(r, cfg.routeFunc)
			ctx := r.Context()
			if tc := golog.Extract(r.Header); tc.IsValid() {
				ctx = golog.ContextWithTraceContext(ctx, tc)
			}
			var span *golog.Span
			if c != nil {
				ctx, span = c.StartSpan(ctx, r.Method+" "+route, golog.WithKind(golog.KindServer))
				defer span.End()
				span.SetAttr("http.method", r.Method)
				span.SetAttr("http.target", targetOf(r))
				span.SetAttr("http.route", route)
				if id := span.TraceID(); id != "" {
					w.Header().Set(golog.TraceIDHeader, id)
				}
			}
			r = r.WithContext(ctx)
			rw := &responseWriter{ResponseWriter: w, status: http.StatusOK}
			panicked := false

			defer func() {
				// The router matched the request by now: adopt the ServeMux
				// pattern (http.Request.Pattern) so the span name is
				// the low-cardinality route template instead of the provisional
				// path. Handlers that do not use a ServeMux keep the
				// WithRouteFunc name (or the path).
				if span != nil {
					if name, template := patternRoute(r, route); template != route {
						route = template
						span.SetName(name)
						span.SetAttr("http.route", template)
					}
				}
				if rec := recover(); rec != nil {
					if rec == http.ErrAbortHandler {
						// The documented way to abort a response (net/http
						// swallows it silently): finish the span and keep
						// unwinding instead of reporting a failure. Only a
						// status that was actually written is recorded:
						// rw.status defaults to 200 even when the handler
						// aborted before touching the ResponseWriter.
						if span != nil && rw.wroteHeader {
							span.SetAttr("http.status_code", rw.status)
						}
						panic(rec)
					}
					err := asError(rec)
					cfg.logger.ErrorContext(ctx, "panic recovered in http handler",
						"err", err,
						"http.method", r.Method,
						"http.target", targetOf(r),
						"http.route", route,
						"stack", string(debug.Stack()),
					)
					if span != nil {
						span.RecordError(err)
						span.SetStatus(golog.StatusError, "panic")
						panicked = true
					}
					if !rw.wroteHeader && cfg.recover {
						rw.WriteHeader(http.StatusInternalServerError)
					}
					if !cfg.recover {
						panic(rec)
					}
				}
				if span != nil {
					span.SetAttr("http.status_code", rw.status)
					if !panicked && rw.status >= http.StatusInternalServerError {
						span.SetStatus(golog.StatusError, http.StatusText(rw.status))
					}
				}
			}()

			next.ServeHTTP(rw, r)
		})
	}
}

// targetOf returns the request path for http.target. The query string is left
// out on purpose: it routinely carries credentials and personal data, and the
// value is persisted with the span and the panic log.
func targetOf(r *http.Request) string {
	if r.URL != nil && r.URL.Path != "" {
		return r.URL.Path
	}
	return "/"
}

// routeName derives a low-cardinality route name for the span.
func routeName(r *http.Request, fn func(*http.Request) string) string {
	if pat := r.Pattern; pat != "" {
		return routeTemplate(pat)
	}
	if fn != nil {
		if s := fn(r); s != "" {
			return s
		}
	}
	if r.URL != nil && r.URL.Path != "" {
		return r.URL.Path
	}
	return "/"
}

// patternRoute returns the span name and the route template once the router
// matched the request. net/http stores the matched pattern in
// http.Request.Pattern, which is only set while the mux handles the request, so
// the span starts with a provisional name and is renamed afterwards. The
// pattern is also adopted when WithRouteFunc is configured: it is the router's
// own template and therefore always at least as precise. When the request has
// no pattern (custom routers) the provisional name is returned.
func patternRoute(r *http.Request, provisional string) (string, string) {
	pat := r.Pattern
	if pat == "" {
		return provisional, provisional
	}
	template := routeTemplate(pat)
	if method := r.Method; method != "" {
		// ServeMux patterns may already carry the method ("GET /orders/{id}").
		if i := strings.IndexByte(pat, ' '); i > 0 {
			return pat, template
		}
		return method + " " + template, template
	}
	return template, template
}

// routeTemplate strips a leading method (and host) from a ServeMux pattern,
// leaving the path template ("GET /orders/{id}" -> "/orders/{id}").
func routeTemplate(pattern string) string {
	if i := strings.IndexByte(pattern, ' '); i > 0 {
		return pattern[i+1:]
	}
	return pattern
}

// asError converts a recovered panic value into an error.
func asError(rec any) error {
	if err, ok := rec.(error); ok {
		return err
	}
	return fmt.Errorf("panic: %v", rec)
}

// responseWriter records the status code and forwards the optional
// interfaces of the wrapped http.ResponseWriter.
type responseWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *responseWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.status = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *responseWriter) Write(b []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *responseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Flush implements http.Flusher when the underlying writer supports it.
func (w *responseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		if !w.wroteHeader {
			w.WriteHeader(http.StatusOK)
		}
		f.Flush()
	}
}

// Hijack implements http.Hijacker when the underlying writer supports it.
func (w *responseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := w.ResponseWriter.(http.Hijacker); ok {
		w.wroteHeader = true
		return h.Hijack()
	}
	return nil, nil, fmt.Errorf("golog/nethttp: %w", http.ErrNotSupported)
}

// ReadFrom implements io.ReaderFrom, keeping the status and byte accounting.
func (w *responseWriter) ReadFrom(src io.Reader) (int64, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	if rf, ok := w.ResponseWriter.(io.ReaderFrom); ok {
		return rf.ReadFrom(src)
	}
	return io.Copy(struct{ io.Writer }{w.ResponseWriter}, src)
}

// Push implements http.Pusher when the underlying writer supports it.
func (w *responseWriter) Push(target string, opts *http.PushOptions) error {
	if p, ok := w.ResponseWriter.(http.Pusher); ok {
		return p.Push(target, opts)
	}
	return http.ErrNotSupported
}
