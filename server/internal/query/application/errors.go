package application

import (
	"errors"
	"fmt"

	"github.com/wyeye/goLogs/server/internal/platform/segread"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Application errors (docs/api.md §1.1). The interfaces layer maps them to the
// API error envelope; the application layer never knows about HTTP.
var (
	// ErrInvalidRequest is wrapped by every parameter validation failure
	// (HTTP 400 INVALID_PARAM).
	ErrInvalidRequest = errors.New("query: invalid request")
	// ErrInvalidCursor reports an opaque cursor that is malformed, tampered,
	// expired or does not belong to the current filters (HTTP 400
	// INVALID_CURSOR). It is the domain sentinel, re-exported so the interfaces
	// layer needs a single import.
	ErrInvalidCursor = querydomain.ErrInvalidCursor
	// ErrHintRequired reports a point lookup of a cold record without the
	// service/ts_us hints (HTTP 400 INVALID_PARAM with details.required =
	// [service, ts_us]).
	ErrHintRequired = errors.New("query: service and ts_us hint parameters are required to look up a cold log record")
	// ErrServiceRequired reports a contains: keyword query without a service
	// filter: the cold path can only prune with service + time, so a substring
	// scan over every service would be unbounded (HTTP 400 INVALID_PARAM with
	// details.required = [service], docs/api.md §3.2).
	ErrServiceRequired = errors.New("query: contains: requires at least one service filter")
	// ErrNotFound reports that the requested log/trace does not exist
	// (HTTP 404).
	ErrNotFound = errors.New("query: not found")
	// ErrUnavailable reports a backend (relational database, S3, Redis) that
	// failed or is not configured (HTTP 503 BACKEND_UNAVAILABLE).
	ErrUnavailable = errors.New("query: backend unavailable")
	// ErrQueryBusy reports that the cold path could not get a slot of the
	// process-wide read gate within query.queue_timeout (HTTP 429 QUERY_BUSY,
	// docs/perf-design.md §3 Q2). It is the segread sentinel, re-exported so the
	// interfaces layer can map it without importing the platform package.
	ErrQueryBusy = segread.ErrGateBusy
)

// backendError wraps a backend failure with ErrUnavailable. A scan budget
// rejection is a client error (HTTP 400 SCAN_BUDGET_EXCEEDED) and a busy read
// gate a retryable one (HTTP 429 QUERY_BUSY), so both are wrapped without the
// sentinel (errors.As/errors.Is still find them).
func backendError(op string, err error) error {
	var budget *kernel.BudgetExceededError
	if errors.As(err, &budget) {
		return fmt.Errorf("query: %s: %w", op, err)
	}
	if errors.Is(err, ErrQueryBusy) {
		return fmt.Errorf("query: %s: %w", op, err)
	}
	return fmt.Errorf("%w: %s: %w", ErrUnavailable, op, err)
}
