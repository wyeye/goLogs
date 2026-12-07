// Package httpapi serves the Query bounded context over HTTP: log search, point
// lookup and context, trace list/detail, the catalog endpoints, live tail (SSE)
// and the chunk manifest of the ops API (docs/api.md §3-§6).
//
// The handlers are a thin transport layer: they parse and validate the query
// string (docs/api.md §1, §3-§5), enforce the per-request timeout, call the
// application use cases through consumer-side interfaces (so tests can use
// fakes) and serialize the application DTOs unchanged, because those already
// match web/src/api/types.ts. Errors are mapped to the docs/api.md §1.1
// envelope by mapError.
//
// Console authentication is NOT handled here: the composition root wraps the
// mux with httpx.ConsoleAuth.
package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// APIPrefix is the versioned API prefix (docs/api.md).
const APIPrefix = "/api/v1"

// Paths of the endpoints served by this package.
const (
	// PathLogs is GET /api/v1/logs.
	PathLogs = APIPrefix + "/logs"
	// PathLogStream is GET /api/v1/logs/stream (SSE, docs/api.md §3.5).
	PathLogStream = APIPrefix + "/logs/stream"
	// PathLogByID is GET /api/v1/logs/{id}.
	PathLogByID = APIPrefix + "/logs/{id}"
	// PathLogContext is GET /api/v1/logs/{id}/context.
	PathLogContext = APIPrefix + "/logs/{id}/context"
	// PathTraces is GET /api/v1/traces.
	PathTraces = APIPrefix + "/traces"
	// PathTraceDetail is GET /api/v1/traces/{trace_id}.
	PathTraceDetail = APIPrefix + "/traces/{trace_id}"
	// PathServices is GET /api/v1/services.
	PathServices = APIPrefix + "/services"
	// PathServiceInstances is GET /api/v1/services/{name}/instances.
	PathServiceInstances = APIPrefix + "/services/{name}/instances"
	// PathStatsOverview is GET /api/v1/stats/overview.
	PathStatsOverview = APIPrefix + "/stats/overview"
	// PathOpsChunks is GET /api/v1/ops/chunks.
	PathOpsChunks = APIPrefix + "/ops/chunks"
)

// Request limits (docs/api.md §1, §3-§6).
const (
	// DefaultQueryTimeout is the per-request timeout (query_timeout of
	// docs/architecture.md §9).
	DefaultQueryTimeout = 30 * time.Second
	// DefaultMaxLimit is the largest accepted page size (docs/api.md §3.1).
	DefaultMaxLimit = 1000
	// DefaultStreamWriteTimeout bounds one Live Tail write+flush (not the whole
	// stream); the 15s heartbeat keeps a healthy idle stream writing, while a
	// stalled client fails its next write.
	DefaultStreamWriteTimeout = 30 * time.Second
	// DefaultMaxStreams bounds the concurrent Live Tail streams of one node.
	DefaultMaxStreams = 256
	// CodeTooManyStreams reports a node that reached MaxStreams (docs/api.md
	// §1.1, §3.5). The response carries Retry-After.
	CodeTooManyStreams = "TOO_MANY_STREAMS"
	// MaxServeServices is the largest number of service values of one query
	// (docs/api.md §3.1).
	MaxServeServices = 10
	// MaxStreamServices is the largest number of services of one live-tail
	// stream (docs/api.md §3.5).
	MaxStreamServices = 5
	// MaxOpsWindow is the largest window of GET /ops/chunks (T12b brief: 24h).
	MaxOpsWindow = 24 * time.Hour
	// MaxOpsChunks bounds the /ops/chunks response size (the UI table is not
	// paginated).
	MaxOpsChunks = 500
	// DefaultContextCount mirrors application.DefaultContextCount.
	DefaultContextCount = 20
	// MaxContextCount mirrors application.MaxContextCount.
	MaxContextCount = 200
	// MaxTraceMinDurationMS mirrors application.MaxTraceMinDurationMS.
	MaxTraceMinDurationMS = 86_400_000
	// MaxTraceServices mirrors application.MaxTraceServices.
	MaxTraceServices = 10
)

// Epoch-millisecond bounds of the `from`/`to` integer form (docs/api.md §1):
// values below 10^11 are ambiguous (epoch seconds? micros?) and are rejected
// instead of guessed; values above the JavaScript Date range cannot be
// represented by the UI.
const (
	minEpochMS int64 = 100_000_000_000
	maxEpochMS int64 = 8_640_000_000_000_000
	// The same bounds in microseconds, used by the `ts_us` point-lookup hint.
	minEpochUS int64 = minEpochMS * 1000
	maxEpochUS int64 = maxEpochMS * 1000
)

// integerPattern is the accepted shape of an integer parameter.
var integerPattern = regexp.MustCompile(`^-?\d+$`)

// apiError is a fully-formed API error response (docs/api.md §1.1). Handlers
// return it instead of writing errors inline, so parsing helpers stay testable.
type apiError struct {
	status  int
	code    string
	message string
	details any
	// retryAfter is the Retry-After header value (seconds, as a string) the
	// response carries; empty means no header.
	retryAfter string
	// cause is the original error, kept for the server logs only (the envelope
	// message stays generic).
	cause error
}

// Error implements error.
func (e *apiError) Error() string { return e.message }

// invalidParam reports a missing or malformed parameter with details.param.
func invalidParam(param, message string, extra map[string]any) *apiError {
	details := map[string]any{"param": param}
	for k, v := range extra {
		details[k] = v
	}
	return &apiError{status: http.StatusBadRequest, code: httpx.CodeInvalidParam, message: message, details: details}
}

// parseRange parses the mandatory from/to pair of a data query
// (docs/api.md §1).
func parseRange(r *http.Request) (kernel.TimeRange, *apiError) {
	q := r.URL.Query()
	fromRaw := strings.TrimSpace(q.Get("from"))
	toRaw := strings.TrimSpace(q.Get("to"))
	var missing []string
	if fromRaw == "" {
		missing = append(missing, "from")
	}
	if toRaw == "" {
		missing = append(missing, "to")
	}
	if len(missing) > 0 {
		return kernel.TimeRange{}, &apiError{
			status:  http.StatusBadRequest,
			code:    httpx.CodeTimeRangeRequired,
			message: "from and to are required for every data query",
			details: map[string]any{"required": missing},
		}
	}
	fromUS, aerr := parseTimeParam("from", fromRaw)
	if aerr != nil {
		return kernel.TimeRange{}, aerr
	}
	toUS, aerr := parseTimeParam("to", toRaw)
	if aerr != nil {
		return kernel.TimeRange{}, aerr
	}
	if fromUS >= toUS {
		return kernel.TimeRange{}, &apiError{
			status:  http.StatusBadRequest,
			code:    httpx.CodeTimeRangeInvalid,
			message: "from must be strictly before to",
			details: map[string]any{"from_us": fromUS, "to_us": toUS},
		}
	}
	return kernel.MustTimeRange(fromUS, toUS), nil
}

// parseTimeParam parses one RFC3339 timestamp or epoch-millisecond integer.
// Integer values below 10^11 are rejected as ambiguous instead of being
// guessed.
func parseTimeParam(param, raw string) (int64, *apiError) {
	if integerPattern.MatchString(raw) {
		ms, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || ms < minEpochMS || ms > maxEpochMS {
			return 0, &apiError{
				status:  http.StatusBadRequest,
				code:    httpx.CodeTimeRangeInvalid,
				message: "time parameters must be RFC3339 or epoch milliseconds (>= 1e11); ambiguous integer values are rejected",
				details: map[string]any{"param": param, "value": raw},
			}
		}
		return ms * 1000, nil
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return 0, &apiError{
			status:  http.StatusBadRequest,
			code:    httpx.CodeTimeRangeInvalid,
			message: "time parameters must be RFC3339 (with offset) or epoch milliseconds",
			details: map[string]any{"param": param, "value": raw},
		}
	}
	return t.UnixMicro(), nil
}

// parseServices collects the repeatable `service` parameter. Values must be
// repeated, never comma-separated: a comma is rejected instead of being split
// silently, so a typo cannot broaden a query.
func parseServices(r *http.Request, max int) ([]string, *apiError) {
	values := r.URL.Query()["service"]
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		if strings.Contains(name, ",") {
			return nil, invalidParam("service",
				"repeat the service parameter instead of separating names with commas", nil)
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	if len(out) > max {
		return nil, invalidParam("service",
			"at most "+strconv.Itoa(max)+" service values are allowed", map[string]any{"max": max})
	}
	return out, nil
}

// parseMultiServices collects a repeatable, comma-separable service parameter
// (involved_service of GET /traces, docs/api.md §4.1): values may be repeated
// and/or comma-separated, are trimmed, de-duplicated and capped at max. An
// empty value is ignored, so a trailing comma is harmless.
func parseMultiServices(r *http.Request, param string, max int) ([]string, *apiError) {
	values := r.URL.Query()[param]
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		for _, part := range strings.Split(raw, ",") {
			name := strings.TrimSpace(part)
			if name == "" {
				continue
			}
			if _, ok := seen[name]; ok {
				continue
			}
			seen[name] = struct{}{}
			out = append(out, name)
		}
	}
	if len(out) > max {
		return nil, invalidParam(param,
			"at most "+strconv.Itoa(max)+" service values are allowed", map[string]any{"max": max})
	}
	return out, nil
}

// parseLevel parses a level name (kernel.ParseLevel accepts the documented
// aliases). An empty value yields def.
func parseLevel(param, raw string, def kernel.Level) (kernel.Level, *apiError) {
	if strings.TrimSpace(raw) == "" {
		return def, nil
	}
	level, ok := kernel.ParseLevel(raw)
	if !ok {
		return 0, invalidParam(param, param+" must be one of DEBUG|INFO|WARN|ERROR|FATAL",
			map[string]any{"value": raw})
	}
	return level, nil
}

// parseOptionalInt parses an integer parameter bounded to [min, max]. present
// reports that the parameter was given; absent parameters are left to the
// application defaults.
func parseOptionalInt(r *http.Request, param string, min, max int) (value int, present bool, aerr *apiError) {
	raw := strings.TrimSpace(r.URL.Query().Get(param))
	if raw == "" {
		return 0, false, nil
	}
	if !integerPattern.MatchString(raw) {
		return 0, false, invalidParam(param, param+" must be an integer",
			map[string]any{"value": raw})
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < min || n > max {
		return 0, false, invalidParam(param,
			param+" must be between "+strconv.Itoa(min)+" and "+strconv.Itoa(max),
			map[string]any{"min": min, "max": max, "value": raw})
	}
	return n, true, nil
}

// parseRecordID parses the {id} path segment (docs/api.md §3.3: the id is a
// decimal snowflake string).
func parseRecordID(raw string) (kernel.RecordID, *apiError) {
	id, err := kernel.ParseRecordID(strings.TrimSpace(raw))
	if err != nil {
		return 0, invalidParam("id", "log id must be a positive decimal record id",
			map[string]any{"value": raw})
	}
	return id, nil
}

// parseTraceID parses the {trace_id} path segment.
func parseTraceID(raw string) (kernel.TraceID, *apiError) {
	id, err := kernel.ParseTraceID(strings.ToLower(strings.TrimSpace(raw)))
	if err != nil {
		return "", invalidParam("trace_id", "trace_id must be 32 lower-case hex chars",
			map[string]any{"value": raw})
	}
	return id, nil
}

// parseTraceFilter parses the trace_id/span_id filters of GET /logs.
func parseTraceFilter(r *http.Request) (kernel.TraceID, kernel.SpanID, *apiError) {
	q := r.URL.Query()
	traceID, err := kernel.ParseTraceID(strings.ToLower(strings.TrimSpace(q.Get("trace_id"))))
	if err != nil {
		return "", "", invalidParam("trace_id", "trace_id must be 32 lower-case hex chars",
			map[string]any{"value": q.Get("trace_id")})
	}
	spanRaw := strings.ToLower(strings.TrimSpace(q.Get("span_id")))
	if spanRaw != "" && traceID.IsZero() {
		return "", "", invalidParam("span_id", "span_id requires trace_id", nil)
	}
	spanID, err := kernel.ParseSpanID(spanRaw)
	if err != nil {
		return "", "", invalidParam("span_id", "span_id must be 16 lower-case hex chars",
			map[string]any{"value": q.Get("span_id")})
	}
	return traceID, spanID, nil
}

// parseOrder parses the log order parameter ("" means the application default).
func parseOrder(r *http.Request) (string, *apiError) {
	raw := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("order")))
	switch raw {
	case "", "desc", "asc":
		return raw, nil
	}
	return "", invalidParam("order", "order must be desc or asc", map[string]any{"value": raw})
}

// parseLimit parses the page size against the configured maximum.
func (h *Handler) parseLimit(r *http.Request) (int, *apiError) {
	limit, _, aerr := parseOptionalInt(r, "limit", 1, h.maxLimit())
	return limit, aerr
}

// maxLimit returns the configured page-size limit.
func (h *Handler) maxLimit() int {
	if h.cfg.MaxLimit > 0 {
		return h.cfg.MaxLimit
	}
	return DefaultMaxLimit
}

// mapError converts an application/domain error into the API error envelope of
// docs/api.md §1.1.
func (h *Handler) mapError(err error) *apiError {
	var (
		windowError *querydomain.WindowError
		budget      *kernel.BudgetExceededError
	)
	switch {
	case errors.As(err, &windowError):
		if windowError.Code == querydomain.CodeTimeRangeOutOfRetention {
			return &apiError{
				status:  http.StatusBadRequest,
				code:    httpx.CodeTimeRangeOutOfRetention,
				message: windowError.Error(),
				details: map[string]any{"retention_from_us": windowError.RetentionFromUS},
			}
		}
		return &apiError{
			status:  http.StatusBadRequest,
			code:    httpx.CodeTimeRangeTooLarge,
			message: windowError.Error(),
			details: map[string]any{"max_window_seconds": int64(windowError.MaxWindow / time.Second)},
		}
	case errors.As(err, &budget):
		return &apiError{
			status:  http.StatusBadRequest,
			code:    httpx.CodeScanBudgetExceeded,
			message: budget.Error(),
			details: map[string]any{
				"estimated_bytes":    budget.EstimatedBytes,
				"estimated_segments": budget.EstimatedSegments,
				"budget": map[string]any{
					"max_bytes":    budget.Budget.MaxBytes,
					"max_segments": budget.Budget.MaxSegments,
				},
				"hint": "add a service, raise level_min or shrink the time window",
			},
		}
	case errors.Is(err, errInvalidCursor):
		return &apiError{status: http.StatusBadRequest, code: httpx.CodeInvalidCursor, message: err.Error()}
	case errors.Is(err, errHintRequired):
		return &apiError{
			status:  http.StatusBadRequest,
			code:    httpx.CodeInvalidParam,
			message: err.Error(),
			details: map[string]any{
				"required": []string{"service", "ts_us"},
				"hint":     "cold log records require the service and ts_us hint parameters",
			},
		}
	case errors.Is(err, errServiceRequired):
		return &apiError{
			status:  http.StatusBadRequest,
			code:    httpx.CodeInvalidParam,
			message: err.Error(),
			details: map[string]any{
				"required": []string{"service"},
				"hint":     "contains: scans require a service filter because the cold path cannot prune by token",
			},
		}
	case errors.Is(err, kernel.ErrTimeRangeRequired):
		return &apiError{
			status:  http.StatusBadRequest,
			code:    httpx.CodeTimeRangeRequired,
			message: "from and to are required for every data query",
			details: map[string]any{"required": []string{"from", "to"}},
		}
	case errors.Is(err, kernel.ErrTimeRangeInvalid):
		return &apiError{status: http.StatusBadRequest, code: httpx.CodeTimeRangeInvalid, message: err.Error()}
	case errors.Is(err, errInvalidRequest):
		return &apiError{status: http.StatusBadRequest, code: httpx.CodeInvalidParam, message: err.Error()}
	case errors.Is(err, errNotFound):
		return &apiError{status: http.StatusNotFound, code: httpx.CodeNotFound, message: err.Error()}
	case errors.Is(err, context.DeadlineExceeded):
		return &apiError{
			status:  http.StatusGatewayTimeout,
			code:    httpx.CodeQueryTimeout,
			message: "the query timed out; narrow the time window or add a service",
		}
	case errors.Is(err, context.Canceled):
		return &apiError{status: http.StatusGatewayTimeout, code: httpx.CodeQueryTimeout, message: "the query was cancelled"}
	case errors.Is(err, errQueryBusy):
		// Q2: the cold path could not get a process-wide read slot within
		// query.queue_timeout. It is retryable, so 429 with Retry-After rather
		// than an unbounded queue or a 503 (docs/perf-design.md §3).
		return &apiError{
			status:     http.StatusTooManyRequests,
			code:       httpx.CodeQueryBusy,
			message:    "the query is busy: the cold-path read gate is saturated; retry shortly",
			retryAfter: "1",
		}
	case errors.Is(err, errUnavailable):
		return &apiError{
			status:  http.StatusServiceUnavailable,
			code:    httpx.CodeBackendUnavailable,
			message: "a backend required by the query is unavailable",
			cause:   err,
		}
	default:
		return &apiError{
			status:  http.StatusInternalServerError,
			code:    httpx.CodeInternal,
			message: "internal server error",
			cause:   err,
		}
	}
}

// writeError writes e and logs the internal details of a 500 (the envelope
// message is generic on purpose).
func (h *Handler) writeError(w http.ResponseWriter, r *http.Request, e *apiError) {
	if e == nil {
		return
	}
	if e.retryAfter != "" {
		w.Header().Set("Retry-After", e.retryAfter)
	}
	if e.status >= http.StatusInternalServerError {
		detail := any(e.message)
		if e.cause != nil {
			detail = e.cause
		}
		h.logger().ErrorContext(r.Context(), "query: http handler failed",
			"method", r.Method, "path", r.URL.Path, "code", e.code, "error", detail)
	}
	httpx.JSONError(w, e.status, e.code, e.message, e.details)
}

// logger returns the configured logger.
func (h *Handler) logger() *slog.Logger {
	if h.cfg.Logger != nil {
		return h.cfg.Logger
	}
	return slog.New(slog.DiscardHandler)
}
