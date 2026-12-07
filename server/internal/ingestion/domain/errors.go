package domain

import (
	"fmt"
	"time"
)

// Batch-level error codes, part of the published language (docs/protocol.md
// §4.2). SDKs switch on them, so the strings must not change.
const (
	CodeInvalidJSON         = "INVALID_JSON"
	CodeMissingResource     = "MISSING_RESOURCE"
	CodeInvalidResource     = "INVALID_RESOURCE"
	CodeUnsupportedVersion  = "UNSUPPORTED_VERSION"
	CodeBatchTooLarge       = "BATCH_TOO_LARGE"
	CodePayloadTooLarge     = "PAYLOAD_TOO_LARGE"
	CodeUnsupportedEncoding = "UNSUPPORTED_ENCODING"
	CodeInvalidEncoding     = "INVALID_ENCODING"
	CodeUnauthorized        = "UNAUTHORIZED"
	CodeForbidden           = "FORBIDDEN"
	CodeRateLimited         = "RATE_LIMITED"
	CodeQuotaExceeded       = "QUOTA_EXCEEDED"
	CodeBackpressure        = "BACKPRESSURE"
	CodeBackendUnavailable  = "BACKEND_UNAVAILABLE"
	// CodeInvalidParam is a malformed request parameter (e.g. a batch_id that is
	// not 1..64 characters of [A-Za-z0-9_-]).
	CodeInvalidParam = "INVALID_PARAM"
	// CodeServiceLimitExceeded rejects a batch that introduces a new service name
	// for an application that reached ingest.max_services_per_app (422).
	CodeServiceLimitExceeded = "SERVICE_LIMIT_EXCEEDED"
)

// Per-record rejection reasons (docs/protocol.md §4.1). The values are part of
// the protocol response and must not change; SDKs never retry these records.
const (
	ReasonInvalidLevel     = "invalid_level"
	ReasonInvalidTS        = "invalid_ts"
	ReasonInvalidTraceID   = "invalid_trace_id"
	ReasonInvalidSpanID    = "invalid_span_id"
	ReasonSpanWithoutTrace = "span_without_trace"
	ReasonInvalidField     = "invalid_field"
	ReasonMissingMsg       = "missing_msg"
	ReasonInvalidName      = "invalid_name"
	ReasonInvalidKind      = "invalid_kind"
	ReasonInvalidStatus    = "invalid_status"
	ReasonInvalidDuration  = "invalid_duration"
)

// Rejection is one invalid record of a batch: its position in `logs`/`spans`
// and the machine-readable reason.
type Rejection struct {
	Index  int    `json:"index"`
	Reason string `json:"reason"`
}

// ProtocolError is a whole-batch failure translated into the protocol: an error
// code, an HTTP status and (for 429) a retry hint. Per-record problems are
// Rejections instead.
type ProtocolError struct {
	// Status is the HTTP status code the transport must use.
	Status int
	// Code is the protocol error code (CodeInvalidJSON, ...).
	Code string
	// Message is a human readable explanation; it is safe to expose.
	Message string
	// RetryAfter, when > 0, tells the SDK how long to back off (429 responses).
	RetryAfter time.Duration
}

// Error implements error.
func (e *ProtocolError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// NewProtocolError builds a protocol error with an explicit HTTP status.
func NewProtocolError(status int, code, format string, args ...any) *ProtocolError {
	return &ProtocolError{Status: status, Code: code, Message: fmt.Sprintf(format, args...)}
}

// BadRequest builds a 400 protocol error.
func BadRequest(code, format string, args ...any) *ProtocolError {
	return NewProtocolError(400, code, format, args...)
}

// TooLarge builds a 413 protocol error.
func TooLarge(code, format string, args ...any) *ProtocolError {
	return NewProtocolError(413, code, format, args...)
}

// Unauthorized builds the 401 protocol error for an unknown/expired/revoked key.
func Unauthorized(format string, args ...any) *ProtocolError {
	return NewProtocolError(401, CodeUnauthorized, format, args...)
}

// Forbidden builds the 403 protocol error of a disabled application.
func Forbidden(format string, args ...any) *ProtocolError {
	return NewProtocolError(403, CodeForbidden, format, args...)
}

// RateLimited builds a 429 protocol error; reason is reflected to the SDK via
// the X-Golog-Reason header (docs/protocol.md §4.2).
func RateLimited(code, format string, retryAfter time.Duration, args ...any) *ProtocolError {
	e := NewProtocolError(429, code, format, args...)
	if retryAfter < 0 {
		retryAfter = 0
	}
	e.RetryAfter = retryAfter
	return e
}

// Unprocessable builds a 422 protocol error: the request is well formed but the
// application cannot accept it (e.g. its service-name budget is exhausted).
func Unprocessable(code, format string, args ...any) *ProtocolError {
	return NewProtocolError(422, code, format, args...)
}

// BackendUnavailable builds the 503 protocol error used when the durable buffer
// cannot be written.
func BackendUnavailable(format string, args ...any) *ProtocolError {
	return NewProtocolError(503, CodeBackendUnavailable, format, args...)
}

// ReasonCode returns the X-Golog-Reason header value of a 429 error, or "" for
// other errors. The values are part of docs/protocol.md §4.2.
func (e *ProtocolError) ReasonCode() string {
	if e == nil {
		return ""
	}
	switch e.Code {
	case CodeRateLimited:
		return "rate"
	case CodeQuotaExceeded:
		return "quota"
	case CodeBackpressure:
		return "backpressure"
	}
	return ""
}
