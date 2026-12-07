// Package application implements the Access use cases: application onboarding,
// API key issuance/revocation, quota and status changes, sampling rule
// management, and the two ingestion-facing adapters (AppAuthenticator and
// SamplingRuleSource) with their short-lived in-process caches.
//
// It depends on the domain model and the repository ports only
// (docs/domain-model.md §6). Error classification for the HTTP layer uses the
// sentinel errors re-exported below: repositories and the domain wrap
// ErrNotFound/ErrConflict/ErrInvalid, and ValidationError additionally carries
// structured details for the error envelope (docs/api.md §1.1).
package application

import (
	"errors"

	"github.com/wyeye/goLogs/server/internal/access/domain"
)

// Sentinel errors exposed to the interfaces layer. They are the domain sentinels
// re-exported so that callers do not need to import the domain package to
// classify an error.
var (
	// ErrNotFound maps to HTTP 404 NOT_FOUND.
	ErrNotFound = domain.ErrNotFound
	// ErrConflict maps to HTTP 409 CONFLICT.
	ErrConflict = domain.ErrConflict
	// ErrInvalid maps to HTTP 400 INVALID_PARAM.
	ErrInvalid = domain.ErrInvalid
	// ErrUnavailable reports that a backend dependency the request needs cannot
	// serve it right now, so the request failed for an environmental reason and
	// not because the client sent something wrong. The only current cause is id
	// allocation: the snowflake generator is throttled to zero once its node-id
	// lease is lost (its Next/NextID returns the zero id), and a zero id must not
	// surface as a 400 INVALID_PARAM. It maps to HTTP 503 BACKEND_UNAVAILABLE and
	// the request may be retried later (possibly on another node).
	ErrUnavailable = errors.New("access: backend unavailable")
)

// ValidationError is an input validation failure with optional structured
// details (e.g. the per-rule violations of a sampling policy). It unwraps to
// ErrInvalid.
type ValidationError struct {
	// Message is the human readable error message.
	Message string
	// Details is emitted as the "details" object of the error envelope.
	Details map[string]any
	// Cause is the underlying sentinel-bearing error (optional). It lets callers
	// use errors.Is/As for the specific domain invariants that failed (e.g.
	// domain.ErrDropWarnForbidden).
	Cause error
}

// Error implements error.
func (e *ValidationError) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// Unwrap returns Cause when set, ErrInvalid otherwise. Either way
// errors.Is(err, ErrInvalid) holds for every validation error.
func (e *ValidationError) Unwrap() error {
	if e != nil && e.Cause != nil {
		return e.Cause
	}
	return ErrInvalid
}

// classifyDomainRuleError turns a domain rule violation into a ValidationError
// carrying details.violations. Other errors pass through unchanged.
func classifyDomainRuleError(err error) error {
	if err == nil {
		return nil
	}
	var ve *domain.RuleViolationError
	if errors.As(err, &ve) {
		return &ValidationError{
			Message: "domain invariants violated",
			Details: map[string]any{"violations": ve.Violations},
			Cause:   ve,
		}
	}
	return err
}
