package application

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// BatchState is the state of one batch part in the dedupe store.
type BatchState int

const (
	// BatchNew means this attempt owns the part and must append it.
	BatchNew BatchState = iota + 1
	// BatchPending means another attempt of the same part is in flight: the
	// caller must answer a retryable 503 rather than a false "duplicate"
	// (R1-007).
	BatchPending
	// BatchDone means the part is already durably stored.
	BatchDone
)

// BatchDeduper is the batch dedupe port (docs/protocol.md §5). It is a small
// state machine per (app, batch_id, part) with token ownership, so a failed
// attempt can only roll back its own marker and a retry after a partial append
// re-appends only the missing parts (R1-007, R1-008). The production
// implementation is *redisx.Deduper (see dedupe.go).
type BatchDeduper interface {
	// Begin claims the part for this attempt and reports its state.
	Begin(ctx context.Context, app int64, batchID string, part int, token string) (BatchState, error)
	// Complete marks the part as durably stored.
	Complete(ctx context.Context, app int64, batchID string, part int, token string) error
	// Forget releases the part after a failed append, only if this attempt still
	// owns it (compare-and-delete on the token).
	Forget(ctx context.Context, app int64, batchID string, part int, token string) error
}

// QuotaCounter is the daily byte quota port (docs/decisions.md D-11). The
// production implementation is *redisx.Quota.
type QuotaCounter interface {
	Add(ctx context.Context, app int64, day string, n int64, limit *int64) (used int64, allowed bool, err error)
	// Refund subtracts n bytes again (never below zero) after a failed or partly
	// stored append, so transient buffer failures cannot exhaust the daily quota
	// (R1-018).
	Refund(ctx context.Context, app int64, day string, n int64) (used int64, err error)
}

// Tail publishes Live Tail records to subscribed Query nodes. The production
// implementation is *redisx.Tail.
type Tail interface {
	IsWatched(ctx context.Context, service string) bool
	Publish(ctx context.Context, service string, payload []byte) error
}

// BatchTail is the optional extension of Tail that publishes several records
// with one round trip. *redisx.Tail implements it; the collector falls back to
// Publish per record for implementations without it.
type BatchTail interface {
	PublishMany(ctx context.Context, service string, payloads [][]byte) error
}

// Metrics receives the collector's self-monitoring counters
// (docs/architecture.md §7). All methods must be cheap and goroutine-safe.
type Metrics interface {
	// AddIngestBytes counts decompressed request bytes per application
	// (golog_ingest_bytes_total{app}).
	AddIngestBytes(app string, n int64)
	// AddIngestRecords counts accepted records per kind "log"/"span"
	// (golog_ingest_records_total{kind}).
	AddIngestRecords(kind string, n int64)
	// AddIngestDropped counts records dropped by sampling rules
	// (golog_ingest_dropped_total{reason}).
	AddIngestDropped(reason string, n int64)
	// AddIngestRejected counts rejected records per reason
	// (golog_ingest_rejected_total{reason}).
	AddIngestRejected(reason string, n int64)
	// ObserveRequest records the latency of one request
	// (golog_ingest_request_duration_seconds{kind,status}).
	ObserveRequest(kind string, status int, d time.Duration)
	// SetInflightBytes publishes the request bytes currently admitted
	// (golog_ingest_inflight_bytes).
	SetInflightBytes(n int64)
	// AddIngestAdmissionRejected counts a request rejected by the in-flight byte
	// budget (golog_ingest_admission_rejected_total).
	AddIngestAdmissionRejected()
}

// noopMetrics is the default Metrics implementation.
type noopMetrics struct{}

func (noopMetrics) AddIngestBytes(string, int64)              {}
func (noopMetrics) AddIngestRecords(string, int64)            {}
func (noopMetrics) AddIngestDropped(string, int64)            {}
func (noopMetrics) AddIngestRejected(string, int64)           {}
func (noopMetrics) ObserveRequest(string, int, time.Duration) {}
func (noopMetrics) SetInflightBytes(int64)                    {}
func (noopMetrics) AddIngestAdmissionRejected()               {}

// HotLevelResolver resolves the minimum level a log record must have to belong
// to the hot subset of an entry (buffer.hot_split). The production
// implementation is the same retention.ServiceHotLevel the HotIndexer uses, so
// the collector's hot subset and the indexer's own level filter resolve
// identically (docs/storage.md §1).
type HotLevelResolver interface {
	// HotMinLevel returns the minimum hot level of service (0 = every level).
	HotMinLevel(ctx context.Context, service string) kernel.Level
}

// Deps are the collaborators of the ingestion service. Auth, Buffer and IDs are
// required; every other field is optional and disables the corresponding
// feature when nil.
type Deps struct {
	// Auth resolves API keys (Access context).
	Auth domain.AppAuthenticator
	// Rules returns the sampling rules of an application (Access context).
	// nil disables sampling (everything is kept).
	Rules domain.SamplingRuleSource
	// Observer registers service/instance sightings (Catalog context).
	Observer domain.ServiceObserver
	// Usage accumulates usage counters (Catalog context).
	Usage domain.UsageSink
	// Buffer is the durable buffer the records are appended to.
	Buffer buffer.Buffer
	// Redis is the client used to build the default Deduper, Quota and Tail
	// when those are not supplied explicitly.
	Redis redis.UniversalClient
	// Keys builds the Redis key names (used with Redis).
	Keys redisx.Keys
	// IDs allocates record ids (snowflake).
	IDs kernel.IDGenerator
	// Clock is the receive-time source; nil means the system clock.
	Clock kernel.Clock
	// Logger is the structured logger; nil means slog.Default().
	Logger *slog.Logger
	// Metrics receives self-monitoring counters; nil means a no-op.
	Metrics Metrics
	// Deduper overrides the default Redis batch deduper.
	Deduper BatchDeduper
	// Quota overrides the default Redis quota counter.
	Quota QuotaCounter
	// Tail overrides the default Redis Live Tail publisher.
	Tail Tail
	// HotLevel resolves the hot_min_level of a service; required when Config
	// .HotSplit is enabled.
	HotLevel HotLevelResolver
}

// resolve fills in the defaults that can be derived from the other fields.
func (d *Deps) resolve(cfg Config) error {
	if d.Auth == nil {
		return errors.New("ingestion: Deps.Auth is required")
	}
	if d.Buffer == nil {
		return errors.New("ingestion: Deps.Buffer is required")
	}
	if d.IDs == nil {
		return errors.New("ingestion: Deps.IDs is required")
	}
	if d.Clock == nil {
		d.Clock = kernel.SystemClock{}
	}
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	if d.Metrics == nil {
		d.Metrics = noopMetrics{}
	}
	if d.Redis != nil {
		if d.Deduper == nil {
			d.Deduper = defaultDeduper(d.Redis, d.Keys)
		}
		if d.Quota == nil {
			d.Quota = redisx.NewQuota(d.Redis, d.Keys)
		}
		if d.Tail == nil {
			d.Tail = redisx.NewTailWithClock(d.Redis, d.Keys, d.Clock)
		}
	}
	if cfg.QuotaEnabled && d.Quota == nil {
		return errors.New("ingestion: quota enabled but Deps.Quota/Deps.Redis is nil")
	}
	if cfg.TailEnabled && d.Tail == nil {
		return errors.New("ingestion: tail enabled but Deps.Tail/Deps.Redis is nil")
	}
	if cfg.HotSplit && d.HotLevel == nil {
		return errors.New("ingestion: buffer.hot_split enabled but Deps.HotLevel is nil")
	}
	return nil
}
