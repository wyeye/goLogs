// Package gologgin provides goLogs tracing middleware for gin.
//
// It is the gin counterpart of golog/middleware/nethttp: it extracts the W3C
// traceparent header, starts a SERVER span named "<METHOD> <route>" where route
// is gin's registered template ("/orders/:id", never the concrete path), puts
// the span into the request context (so log records carry the trace/span ids),
// writes the X-Trace-Id response header and turns panics into ERROR spans.
//
// It lives in its own module so the core SDK stays free of third-party
// dependencies.
package gologgin

import (
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"

	golog "github.com/wyeye/goLogs/sdk/go"
	"github.com/gin-gonic/gin"
)

// UnmatchedRoute is the route name used for requests no gin route matched
// (404/405). The concrete path is still recorded in http.target, but kept out
// of the span name so scanners cannot blow up the span-name cardinality.
const UnmatchedRoute = "unmatched"

// Option configures the middleware.
type Option func(*config)

type config struct {
	logger  *slog.Logger
	recover bool
}

// WithLogger sets the logger used for recovered panics. The default is a
// logger backed by the client's own handler, so panics show up in goLogs.
func WithLogger(l *slog.Logger) Option {
	return func(c *config) { c.logger = l }
}

// WithoutRecovery disables panic recovery: panics are logged, the span is
// marked as failed and the panic continues to unwind (to gin.Recovery, say).
func WithoutRecovery() Option {
	return func(c *config) { c.recover = false }
}

// Middleware returns the goLogs gin middleware for c. A nil client makes the
// middleware a pass-through (it still propagates an inbound traceparent).
//
//	r := gin.New()
//	r.Use(gologgin.Middleware(cl))
func Middleware(c *golog.Client, opts ...Option) gin.HandlerFunc {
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
	return func(gc *gin.Context) {
		r := gc.Request
		// gin resolves the route before the global middleware chain runs, so
		// the template is known up front; it is empty for 404/405.
		route := gc.FullPath()
		if route == "" {
			route = UnmatchedRoute
		}
		target := targetOf(r)

		ctx := r.Context()
		if tc := golog.Extract(r.Header); tc.IsValid() {
			ctx = golog.ContextWithTraceContext(ctx, tc)
		}
		var span *golog.Span
		if c != nil {
			ctx, span = c.StartSpan(ctx, r.Method+" "+route, golog.WithKind(golog.KindServer))
			defer span.End()
			span.SetAttr("http.method", r.Method)
			span.SetAttr("http.target", target)
			span.SetAttr("http.route", route)
			if id := span.TraceID(); id != "" {
				gc.Header(golog.TraceIDHeader, id)
			}
		}
		gc.Request = r.WithContext(ctx)

		panicked := false
		defer func() {
			if rec := recover(); rec != nil {
				if rec == http.ErrAbortHandler {
					// The documented way to abort a response: finish the span
					// and keep unwinding instead of reporting a failure.
					if span != nil && gc.Writer.Written() {
						span.SetAttr("http.status_code", gc.Writer.Status())
					}
					panic(rec)
				}
				err := asError(rec)
				cfg.logger.ErrorContext(ctx, "panic recovered in http handler",
					"err", err,
					"http.method", r.Method,
					"http.target", target,
					"http.route", route,
					"stack", string(debug.Stack()),
				)
				if span != nil {
					span.RecordError(err)
					span.SetStatus(golog.StatusError, "panic")
					panicked = true
				}
				if !cfg.recover {
					panic(rec)
				}
				if gc.Writer.Written() {
					gc.Abort()
				} else {
					gc.AbortWithStatus(http.StatusInternalServerError)
				}
			}
			if span != nil {
				status := gc.Writer.Status()
				span.SetAttr("http.status_code", status)
				if !panicked && status >= http.StatusInternalServerError {
					span.SetStatus(golog.StatusError, http.StatusText(status))
				}
			}
		}()

		gc.Next()
	}
}

// targetOf returns the request path for http.target. The query string is left
// out on purpose: it routinely carries credentials and personal data.
func targetOf(r *http.Request) string {
	if r.URL != nil && r.URL.Path != "" {
		return r.URL.Path
	}
	return "/"
}

func asError(rec any) error {
	if err, ok := rec.(error); ok {
		return err
	}
	return fmt.Errorf("panic: %v", rec)
}
