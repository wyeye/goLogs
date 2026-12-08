// Package httpapi serves the Query bounded context over HTTP: log search, point
// lookup and context, trace list/detail, the catalog endpoints, live tail (SSE)
// and the chunk manifest of the ops API (docs/api.md §3-§6).
//
// The handlers are a thin transport layer: they parse and validate the query
// string with the shared queryparams package (docs/api.md §1, §3-§5), enforce
// the per-request timeout, call the application use cases through consumer-side
// interfaces (so tests can use fakes) and serialize the application DTOs
// unchanged, because those already match web/src/api/types.ts. Errors are mapped
// to the docs/api.md §1.1 envelope by queryerror.Map.
//
// Console authentication is NOT handled here: the composition root wraps the
// mux with httpx.ConsoleAuth.
package httpapi

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryerror"
	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryparams"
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
	DefaultMaxLimit = queryparams.DefaultMaxLimit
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
	MaxServeServices = queryparams.MaxServeServices
	// StreamServicesLimit is the largest number of services one live-tail stream
	// may watch (docs/api.md §3.5); an app_id expansion is held to the same
	// limit and must be narrowed with service.
	StreamServicesLimit = queryapp.MaxTailServices
	// MaxOpsWindow is the largest window of GET /ops/chunks (T12b brief: 24h).
	MaxOpsWindow = 24 * time.Hour
	// MaxOpsChunks bounds the /ops/chunks response size (the UI table is not
	// paginated).
	MaxOpsChunks = 500
	// DefaultContextCount mirrors application.DefaultContextCount.
	DefaultContextCount = 20
	// MaxContextCount mirrors application.MaxContextCount.
	MaxContextCount = queryparams.MaxContextCount
	// MaxTraceMinDurationMS mirrors application.MaxTraceMinDurationMS.
	MaxTraceMinDurationMS = queryparams.MaxTraceMinDurationMS
	// MaxTraceServices mirrors application.MaxTraceServices.
	MaxTraceServices = queryparams.MaxTraceServices
)

// apiError is the shared docs/api.md §1.1 error envelope used by every query
// transport (the page API and the MCP endpoint).
type apiError = queryerror.Error

// invalidParam reports a missing or malformed parameter with details.param.
func invalidParam(param, message string, extra map[string]any) *apiError {
	return queryerror.InvalidParam(param, message, extra)
}

// mapError converts an application/domain error into the API error envelope of
// docs/api.md §1.1.
func (h *Handler) mapError(err error) *apiError { return queryerror.Map(err) }

// writeError writes e and logs the internal details of a 500 (the envelope
// message is generic on purpose).
func (h *Handler) writeError(w http.ResponseWriter, r *http.Request, e *apiError) {
	if e == nil {
		return
	}
	if e.RetryAfter != "" {
		w.Header().Set("Retry-After", e.RetryAfter)
	}
	if e.Status >= http.StatusInternalServerError {
		detail := any(e.Message)
		if e.Cause != nil {
			detail = e.Cause
		}
		h.logger().ErrorContext(r.Context(), "query: http handler failed",
			"method", r.Method, "path", r.URL.Path, "code", e.Code, "error", detail)
	}
	httpx.JSONError(w, e.Status, e.Code, e.Message, e.Details)
}

// logger returns the configured logger.
func (h *Handler) logger() *slog.Logger {
	if h.cfg.Logger != nil {
		return h.cfg.Logger
	}
	return slog.New(slog.DiscardHandler)
}

// maxLimit returns the configured page-size limit.
func (h *Handler) maxLimit() int {
	if h.cfg.MaxLimit > 0 {
		return h.cfg.MaxLimit
	}
	return DefaultMaxLimit
}
