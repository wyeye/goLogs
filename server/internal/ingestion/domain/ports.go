// Package domain (ingestion) holds the Ingestion bounded context's domain model and
// the ports through which it talks to the Access and Catalog contexts.
package domain

import (
	"context"
	"errors"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

var (
	// ErrUnauthorized: API key missing, unknown, revoked or expired.
	ErrUnauthorized = errors.New("ingestion: unauthorized")
	// ErrAppDisabled: the key is valid but its application is disabled.
	ErrAppDisabled = errors.New("ingestion: application disabled")
	// ErrAuthBusy: the authenticator is shedding key lookups because too many
	// unknown keys were presented recently (a key-guessing flood). The answer is
	// retryable: SDKs back off on the resulting 429.
	ErrAuthBusy = errors.New("ingestion: authentication is shedding load")
	// ErrServiceLimitReached is returned by ServiceObserver.Observe when the
	// application already registered ingest.max_services_per_app service names
	// and the batch carries a new one (R1-004). The Collector answers 422 and
	// rejects the batch instead of growing the catalog without bound.
	ErrServiceLimitReached = errors.New("ingestion: service name limit reached")
)

// AppIdentity is the authenticated writer.
type AppIdentity struct {
	AppID           int64
	AppName         string
	QuotaDailyBytes *int64 // nil = unlimited
	RateLimitBps    *int64 // nil = unlimited
}

// AppAuthenticator resolves a plaintext API key. Implemented by the Access context
// (with a short in-process cache). Returns ErrUnauthorized / ErrAppDisabled.
type AppAuthenticator interface {
	Authenticate(ctx context.Context, apiKey string) (AppIdentity, error)
}

// SamplingAction is what a rule does with a matching log record.
type SamplingAction uint8

const (
	SamplingKeep   SamplingAction = 1
	SamplingDrop   SamplingAction = 2
	SamplingSample SamplingAction = 3
)

// SamplingRule mirrors the sampling_rule table. Service "" matches every service.
// Rules are evaluated in ascending Priority; the first match wins; no match = keep.
type SamplingRule struct {
	Service  string
	LevelMin kernel.Level
	LevelMax kernel.Level
	Action   SamplingAction
	RatioPPM int // SAMPLE only: keep probability in parts per million
	Priority int
}

// SamplingRuleSource returns the enabled rules of an application sorted by Priority.
// Implemented by Access (cached ~10s). Never returns rules that DROP level >= WARN
// unless explicitly allowed in the domain invariants.
type SamplingRuleSource interface {
	Rules(ctx context.Context, appID int64) ([]SamplingRule, error)
}

// Resource is the `resource` object of a batch (docs/protocol.md §2.1).
type Resource struct {
	Service, Instance, Version, Env, Host, Lang, SDK string
}

// ServiceObserver registers a service/instance sighting (Catalog context). It must
// be cheap: implementations throttle (e.g. at most one DB write per instance per
// minute) and must not fail the ingestion path — errors are logged by the caller.
// The single exception is ErrServiceLimitReached, which the Collector translates
// into a 422 for the batch.
type ServiceObserver interface {
	Observe(ctx context.Context, appID int64, res Resource, seenUS int64) error
}

// UsageDelta is a counter increment for one (app, service, hour).
type UsageDelta struct {
	AppID          int64
	Service        string
	HourUS         int64 // hour start in bucket_tz, UTC µs
	Records        int64
	Bytes          int64 // decompressed protocol bytes
	DroppedRecords int64
	DroppedBytes   int64
	WarnCount      int64
	ErrorCount     int64 // ERROR + FATAL
}

// UsageSink accumulates usage counters; Record must be non-blocking and
// goroutine-safe. The Catalog context's implementation flushes absolute per-node
// totals into usage_hourly periodically.
type UsageSink interface {
	Record(d UsageDelta)
}
