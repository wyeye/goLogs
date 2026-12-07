package httpapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Application error sentinels re-exported for mapError. The application layer
// owns them (docs/api.md §1.1); the HTTP layer only classifies them.
var (
	errInvalidRequest  = queryapp.ErrInvalidRequest
	errInvalidCursor   = queryapp.ErrInvalidCursor
	errHintRequired    = queryapp.ErrHintRequired
	errServiceRequired = queryapp.ErrServiceRequired
	errNotFound        = queryapp.ErrNotFound
	errUnavailable     = queryapp.ErrUnavailable
	// errQueryBusy is the Q2 busy read gate (HTTP 429 QUERY_BUSY).
	errQueryBusy = queryapp.ErrQueryBusy
)

// LogsAPI is the log query surface used by the handlers.
// *query/application.LogsService implements it.
type LogsAPI interface {
	// Search implements GET /logs.
	Search(ctx context.Context, req queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error)
	// GetByID implements GET /logs/{id}.
	GetByID(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (queryapp.LogRecordDTO, error)
	// Context implements GET /logs/{id}/context.
	Context(ctx context.Context, req queryapp.LogContextRequest) (queryapp.LogContextResponse, error)
}

// TracesAPI is the trace query surface used by the handlers.
// *query/application.TraceService implements it.
type TracesAPI interface {
	// List implements GET /traces.
	List(ctx context.Context, req queryapp.ListTracesRequest) (queryapp.TraceListResponse, error)
	// Detail implements GET /traces/{trace_id}.
	Detail(ctx context.Context, traceID kernel.TraceID, rng kernel.TimeRange) (queryapp.TraceDetailResponse, error)
}

// CatalogAPI is the catalog surface used by the handlers.
// *query/application.CatalogFacade implements it.
type CatalogAPI interface {
	// ListServices implements GET /services.
	ListServices(ctx context.Context, rng kernel.TimeRange, appID *int64) (queryapp.ServiceListResponse, error)
	// ListInstances implements GET /services/{name}/instances.
	ListInstances(ctx context.Context, serviceName string) (queryapp.InstanceListResponse, error)
	// StatsOverview implements GET /stats/overview.
	StatsOverview(ctx context.Context, rng kernel.TimeRange, service, step string) (queryapp.StatsOverviewResponse, error)
}

// TailAPI is the live-tail surface used by the SSE handler.
// *query/application.TailService implements it.
type TailAPI interface {
	// Subscribe starts a live-tail subscription; cancel releases it.
	Subscribe(ctx context.Context, services []string, levelMin kernel.Level, q string) (<-chan queryapp.TailEvent, func(), error)
}

// OpsAPI lists the chunk manifest rows of GET /ops/chunks. The composition root
// adapts the manifest repository with NewManifestOps.
type OpsAPI interface {
	// ListChunks returns the manifest rows of kind whose event-time range may
	// overlap rng for the given services (empty = all services).
	ListChunks(ctx context.Context, kind loggingdomain.SegmentKind, services []string, rng kernel.TimeRange) ([]ChunkDTO, error)
}

// The application layer implements these interfaces directly; the assertions
// below fail the build if a use case signature drifts.
var (
	_ LogsAPI    = (*queryapp.LogsService)(nil)
	_ TracesAPI  = (*queryapp.TraceService)(nil)
	_ CatalogAPI = (*queryapp.CatalogFacade)(nil)
	_ TailAPI    = (*queryapp.TailService)(nil)
)

// Config configures the Query HTTP handler. Zero values fall back to the
// documented defaults.
type Config struct {
	// QueryTimeout bounds one request (default DefaultQueryTimeout, 30s). It is
	// NOT applied to the live-tail SSE stream, which is long-lived by design.
	QueryTimeout time.Duration
	// MaxLimit is the largest accepted `limit` (default DefaultMaxLimit, 1000).
	// Values above loggingdomain.MaxLogLimit are clamped to that hard cap.
	MaxLimit int
	// StreamWriteTimeout bounds every Live Tail write+flush (default
	// DefaultStreamWriteTimeout, 30s).
	StreamWriteTimeout time.Duration
	// MaxStreams bounds the concurrent Live Tail streams of this handler
	// (default DefaultMaxStreams, 256).
	MaxStreams int
	// Logger is the structured logger (nil means a discarding logger).
	Logger *slog.Logger
	// Clock is the time source used by the ops window policy (nil means
	// kernel.SystemClock).
	Clock kernel.Clock
	// Policy supplies the deployment's hot/cold retention to the /ops/chunks
	// window policy (nil means the documented defaults). The ops endpoint keeps
	// its own 24h window bound.
	Policy *querydomain.WindowPolicy
}

// Deps are the application use cases behind the handlers. Logs, Traces and
// Catalog are required; Tail and Ops are optional (a missing Tail makes the SSE
// endpoint answer 503 BACKEND_UNAVAILABLE, a missing Ops does the same for
// /ops/chunks).
type Deps struct {
	Logs    LogsAPI
	Traces  TracesAPI
	Catalog CatalogAPI
	Tail    TailAPI
	Ops     OpsAPI
}

// Handler serves the query API endpoints.
type Handler struct {
	cfg  Config
	deps Deps
	// opsPolicy enforces the /ops/chunks window (docs/api.md §6): the stats
	// family with the ops window bound (MaxOpsWindow).
	opsPolicy *querydomain.WindowPolicy
	// streams counts the Live Tail streams currently served by this handler.
	streams atomic.Int64
}

// New validates the dependencies and returns a Handler.
func New(cfg Config, deps Deps) (*Handler, error) {
	switch {
	case deps.Logs == nil:
		return nil, errors.New("query/http: nil LogsAPI")
	case deps.Traces == nil:
		return nil, errors.New("query/http: nil TracesAPI")
	case deps.Catalog == nil:
		return nil, errors.New("query/http: nil CatalogAPI")
	}
	if cfg.QueryTimeout < 0 {
		return nil, fmt.Errorf("query/http: QueryTimeout must be >= 0, got %s", cfg.QueryTimeout)
	}
	if cfg.QueryTimeout == 0 {
		cfg.QueryTimeout = DefaultQueryTimeout
	}
	if cfg.MaxLimit < 0 {
		return nil, fmt.Errorf("query/http: MaxLimit must be >= 0, got %d", cfg.MaxLimit)
	}
	if cfg.MaxLimit == 0 {
		cfg.MaxLimit = DefaultMaxLimit
	}
	if cfg.MaxLimit > loggingdomain.MaxLogLimit {
		// The application validators (/logs and /traces) stop at the domain hard
		// cap; accepting a larger limit here would turn a documented cap into a
		// late 400. The effective limit is min(config, hard cap) everywhere.
		cfg.MaxLimit = loggingdomain.MaxLogLimit
	}
	if cfg.StreamWriteTimeout < 0 {
		return nil, fmt.Errorf("query/http: StreamWriteTimeout must be >= 0, got %s", cfg.StreamWriteTimeout)
	}
	if cfg.StreamWriteTimeout == 0 {
		cfg.StreamWriteTimeout = DefaultStreamWriteTimeout
	}
	if cfg.MaxStreams < 0 {
		return nil, fmt.Errorf("query/http: MaxStreams must be >= 0, got %d", cfg.MaxStreams)
	}
	if cfg.MaxStreams == 0 {
		cfg.MaxStreams = DefaultMaxStreams
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Clock == nil {
		cfg.Clock = kernel.SystemClock{}
	}
	policy, err := newOpsWindowPolicy(cfg.Policy)
	if err != nil {
		return nil, err
	}
	return &Handler{cfg: cfg, deps: deps, opsPolicy: policy}, nil
}

// Routes registers exactly the query endpoints of docs/api.md on mux:
//
//	GET /api/v1/logs
//	GET /api/v1/logs/stream              (SSE, docs/api.md §3.5)
//	GET /api/v1/logs/{id}
//	GET /api/v1/logs/{id}/context
//	GET /api/v1/traces
//	GET /api/v1/traces/{trace_id}
//	GET /api/v1/services
//	GET /api/v1/services/{name}/instances
//	GET /api/v1/stats/overview
//	GET /api/v1/ops/chunks
//
// Apps, keys, sampling rules, retention policies, /ops/ddl-plan and the
// operational endpoints are served by other packages.
func (h *Handler) Routes(mux *http.ServeMux) {
	if mux == nil || h == nil {
		return
	}
	mux.HandleFunc("GET "+PathLogs, h.searchLogs)
	mux.HandleFunc("GET "+PathLogStream, h.streamLogs)
	mux.HandleFunc("GET "+PathLogByID, h.getLog)
	mux.HandleFunc("GET "+PathLogContext, h.getLogContext)
	mux.HandleFunc("GET "+PathTraces, h.listTraces)
	mux.HandleFunc("GET "+PathTraceDetail, h.getTrace)
	mux.HandleFunc("GET "+PathServices, h.listServices)
	mux.HandleFunc("GET "+PathServiceInstances, h.listInstances)
	mux.HandleFunc("GET "+PathStatsOverview, h.statsOverview)
	mux.HandleFunc("GET "+PathOpsChunks, h.listChunks)
}

// requestContext applies Config.QueryTimeout to the request context.
func (h *Handler) requestContext(r *http.Request) (context.Context, context.CancelFunc) {
	if h.cfg.QueryTimeout <= 0 {
		return context.WithCancel(r.Context())
	}
	return context.WithTimeout(r.Context(), h.cfg.QueryTimeout)
}

// writeJSON writes v with the API JSON Content-Type and no caching.
func (h *Handler) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, status, v)
}
