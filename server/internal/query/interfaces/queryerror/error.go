// Package queryerror owns the API error envelope of docs/api.md §1.1 so that
// every query transport (the HTTP page API and the MCP endpoint) maps
// application/domain errors to exactly the same status, code, message and
// details.
//
// It is a transport-layer package: it imports the application layer to classify
// its sentinels, never the other way round.
package queryerror

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/internal/query/application/scope"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Error is a fully-formed API error (docs/api.md §1.1). Transports render it as
// the JSON envelope `{"error":{code,message,details}}`; MCP additionally keeps
// it verbatim (with isError=true) as the tool result.
type Error struct {
	// Status is the HTTP status code the page API uses for this error.
	Status int
	// Code is the docs/api.md §1.1 machine-readable code.
	Code string
	// Message is the human-readable message (never a secret).
	Message string
	// Details is the optional details object.
	Details any
	// RetryAfter is the Retry-After header value in seconds ("" means none).
	RetryAfter string
	// Cause is the original error, kept for server logs only.
	Cause error
}

// Error implements error.
func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// Unwrap exposes the original error.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Envelope renders the docs/api.md §1.1 error body. It is the shared shape of
// the HTTP response and the MCP error tool result.
func Envelope(e *Error) map[string]any {
	if e == nil {
		return nil
	}
	body := map[string]any{"code": e.Code, "message": e.Message}
	if e.Details != nil {
		body["details"] = e.Details
	}
	return map[string]any{"error": body}
}

// InvalidParam reports a missing or malformed parameter with details.param.
func InvalidParam(param, message string, extra map[string]any) *Error {
	details := map[string]any{"param": param}
	for k, v := range extra {
		details[k] = v
	}
	return &Error{Status: http.StatusBadRequest, Code: httpx.CodeInvalidParam, Message: message, Details: details}
}

// Map converts an application/domain error into the docs/api.md §1.1 envelope.
func Map(err error) *Error {
	var (
		windowError *querydomain.WindowError
		budget      *kernel.BudgetExceededError
		forbidden   *scope.ForbiddenServiceError
		needService *scope.ServiceRequiredError
	)
	switch {
	case errors.As(err, &windowError):
		if windowError.Code == querydomain.CodeTimeRangeOutOfRetention {
			return &Error{
				Status:  http.StatusBadRequest,
				Code:    httpx.CodeTimeRangeOutOfRetention,
				Message: windowError.Error(),
				Details: map[string]any{"retention_from_us": windowError.RetentionFromUS},
			}
		}
		return &Error{
			Status:  http.StatusBadRequest,
			Code:    httpx.CodeTimeRangeTooLarge,
			Message: windowError.Error(),
			Details: map[string]any{"max_window_seconds": int64(windowError.MaxWindow / time.Second)},
		}
	case errors.As(err, &budget):
		return &Error{
			Status:  http.StatusBadRequest,
			Code:    httpx.CodeScanBudgetExceeded,
			Message: budget.Error(),
			Details: map[string]any{
				"estimated_bytes":    budget.EstimatedBytes,
				"estimated_segments": budget.EstimatedSegments,
				"budget": map[string]any{
					"max_bytes":    budget.Budget.MaxBytes,
					"max_segments": budget.Budget.MaxSegments,
				},
				"hint": "add a service, raise level_min or shrink the time window",
			},
		}
	case errors.As(err, &forbidden):
		return &Error{
			Status:  http.StatusForbidden,
			Code:    httpx.CodeForbiddenService,
			Message: forbidden.Error(),
			Details: map[string]any{"services": forbidden.Services},
		}
	case errors.As(err, &needService):
		return &Error{
			Status:  http.StatusBadRequest,
			Code:    httpx.CodeInvalidParam,
			Message: needService.Error(),
			Details: map[string]any{
				"required": []string{"service"},
				"services": needService.Services,
				"hint":     "this token can read more services than one query may name; pass service (one of details.services) explicitly",
			},
		}
	case errors.Is(err, queryapp.ErrInvalidCursor):
		return &Error{Status: http.StatusBadRequest, Code: httpx.CodeInvalidCursor, Message: err.Error()}
	case errors.Is(err, queryapp.ErrHintRequired):
		return &Error{
			Status:  http.StatusBadRequest,
			Code:    httpx.CodeInvalidParam,
			Message: err.Error(),
			Details: map[string]any{
				"required": []string{"service", "ts_us"},
				"hint":     "cold log records require the service and ts_us hint parameters",
			},
		}
	case errors.Is(err, queryapp.ErrServiceRequired):
		return &Error{
			Status:  http.StatusBadRequest,
			Code:    httpx.CodeInvalidParam,
			Message: err.Error(),
			Details: map[string]any{
				"required": []string{"service"},
				"hint":     "contains: scans require a service filter because the cold path cannot prune by token",
			},
		}
	case errors.Is(err, kernel.ErrTimeRangeRequired):
		return &Error{
			Status:  http.StatusBadRequest,
			Code:    httpx.CodeTimeRangeRequired,
			Message: "from and to are required for every data query",
			Details: map[string]any{"required": []string{"from", "to"}},
		}
	case errors.Is(err, kernel.ErrTimeRangeInvalid):
		return &Error{Status: http.StatusBadRequest, Code: httpx.CodeTimeRangeInvalid, Message: err.Error()}
	case errors.Is(err, queryapp.ErrInvalidRequest):
		return &Error{Status: http.StatusBadRequest, Code: httpx.CodeInvalidParam, Message: err.Error()}
	case errors.Is(err, queryapp.ErrNotFound):
		return &Error{Status: http.StatusNotFound, Code: httpx.CodeNotFound, Message: err.Error()}
	case errors.Is(err, context.DeadlineExceeded):
		return &Error{
			Status:  http.StatusGatewayTimeout,
			Code:    httpx.CodeQueryTimeout,
			Message: "the query timed out; narrow the time window or add a service",
		}
	case errors.Is(err, context.Canceled):
		return &Error{Status: http.StatusGatewayTimeout, Code: httpx.CodeQueryTimeout, Message: "the query was cancelled"}
	case errors.Is(err, queryapp.ErrQueryBusy):
		// Q2: the cold path could not get a process-wide read slot.
		return &Error{
			Status:     http.StatusTooManyRequests,
			Code:       httpx.CodeQueryBusy,
			Message:    "the query is busy: the cold-path read gate is saturated; retry shortly",
			RetryAfter: "1",
		}
	case errors.Is(err, queryapp.ErrUnavailable):
		return &Error{
			Status:  http.StatusServiceUnavailable,
			Code:    httpx.CodeBackendUnavailable,
			Message: "a backend required by the query is unavailable",
			Cause:   err,
		}
	default:
		return &Error{
			Status:  http.StatusInternalServerError,
			Code:    httpx.CodeInternal,
			Message: "internal server error",
			Cause:   err,
		}
	}
}
