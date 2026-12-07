// Package httpx holds the shared HTTP plumbing of the goLogs server: the
// console authentication middleware, request logging, panic recovery, security
// headers and the JSON response/error envelope of docs/api.md §1.1.
//
// It is used by the composition root (cmd/golog-server) to wrap every API mux,
// so all packages share one wire format. The package is deliberately free of
// domain knowledge: it only speaks HTTP and stdlib.
package httpx

import (
	"encoding/json"
	"net/http"
)

// ContentTypeJSON is the Content-Type of every API JSON response
// (docs/api.md §1).
const ContentTypeJSON = "application/json; charset=utf-8"

// API error codes of docs/api.md §1.1.
const (
	// CodeInvalidParam is a missing or malformed parameter.
	CodeInvalidParam = "INVALID_PARAM"
	// CodeTimeRangeRequired reports a missing from/to parameter.
	CodeTimeRangeRequired = "TIME_RANGE_REQUIRED"
	// CodeTimeRangeInvalid reports from >= to or an unparsable time.
	CodeTimeRangeInvalid = "TIME_RANGE_INVALID"
	// CodeTimeRangeTooLarge reports a window above the query limit.
	CodeTimeRangeTooLarge = "TIME_RANGE_TOO_LARGE"
	// CodeTimeRangeOutOfRetention reports a window before the retention floor.
	CodeTimeRangeOutOfRetention = "TIME_RANGE_OUT_OF_RETENTION"
	// CodeScanBudgetExceeded reports a cold scan above the scan budget.
	CodeScanBudgetExceeded = "SCAN_BUDGET_EXCEEDED"
	// CodeInvalidCursor reports a malformed, expired or mismatched cursor.
	CodeInvalidCursor = "INVALID_CURSOR"
	// CodeUnauthorized reports a missing or invalid console token.
	CodeUnauthorized = "UNAUTHORIZED"
	// CodeForbidden reports an authenticated caller without permission.
	CodeForbidden = "FORBIDDEN"
	// CodeNotFound reports a missing resource.
	CodeNotFound = "NOT_FOUND"
	// CodeForbiddenService reports a query for a service outside the scope of an
	// MCP token (docs/mcp.md). The details list the services the token may read.
	CodeForbiddenService = "FORBIDDEN_SERVICE"
	// CodeRateLimited reports a throttled query.
	CodeRateLimited = "RATE_LIMITED"
	// CodeQueryBusy reports a query that could not get a process-wide cold-read
	// slot within query.queue_timeout (HTTP 429, with Retry-After).
	CodeQueryBusy = "QUERY_BUSY"
	// CodeBackendUnavailable reports an unusable backend (MySQL/S3/Redis).
	CodeBackendUnavailable = "BACKEND_UNAVAILABLE"
	// CodeQueryTimeout reports a query that exceeded query_timeout.
	CodeQueryTimeout = "QUERY_TIMEOUT"
	// CodeInternal reports an unexpected server failure; its message is generic
	// and the details stay in the logs.
	CodeInternal = "INTERNAL"
)

// ErrorBody is the `error` object of the API error envelope.
type ErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details any    `json:"details,omitempty"`
}

// ErrorEnvelope is the API error response of docs/api.md §1.1:
//
//	{ "error": { "code": "...", "message": "...", "details": { ... } } }
type ErrorEnvelope struct {
	Error ErrorBody `json:"error"`
}

// WriteJSON writes v as a JSON response with the given status code and the API
// Content-Type. Encoding errors are ignored: the status line and part of the
// body are already committed at that point.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	if w == nil {
		return
	}
	w.Header().Set("Content-Type", ContentTypeJSON)
	w.WriteHeader(status)
	if v == nil {
		return
	}
	_ = json.NewEncoder(w).Encode(v)
}

// JSONError writes the docs/api.md §1.1 error envelope. Response caching is
// disabled because errors must never be cached by an intermediary.
func JSONError(w http.ResponseWriter, status int, code, message string, details any) {
	if w == nil {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	WriteJSON(w, status, ErrorEnvelope{Error: ErrorBody{Code: code, Message: message, Details: details}})
}

// Chain wraps h with the given middlewares. The first middleware is the
// outermost one, i.e. Chain(h, a, b) is a(b(h)). Nil middlewares are skipped.
func Chain(h http.Handler, mws ...func(http.Handler) http.Handler) http.Handler {
	if h == nil {
		h = http.NotFoundHandler()
	}
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i] == nil {
			continue
		}
		h = mws[i](h)
	}
	return h
}
