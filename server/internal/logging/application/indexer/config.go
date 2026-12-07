// Package indexer implements the Logging HotIndexer: a long-running service that
// consumes the "indexer" group of every DurableBuffer partition and writes the
// hot records (WARN+ logs, all spans) into the MySQL/GoldenDB day tables
// (docs/architecture.md §3, docs/storage.md §4.4).
//
// At-least-once semantics: buffer entries are acknowledged only after the rows
// they produced are inserted, and the insert is idempotent (INSERT IGNORE), so a
// crash or a missing day table replays safely without losing data.
package indexer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/lease"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// GroupName is the DurableBuffer consumer group the HotIndexer reads
// (docs/architecture.md §3.1: every partition has a "chunker" and an "indexer"
// group).
const GroupName = "indexer"

// Configuration defaults.
const (
	// DefaultBatchRows flushes the batch once it holds this many rows.
	DefaultBatchRows = 2000
	// DefaultBatchWait flushes the batch once its oldest row is this old.
	DefaultBatchWait = 100 * time.Millisecond
	// DefaultReadBatch is the number of buffer entries read per Read.
	DefaultReadBatch = 64
	// DefaultReadBlock is how long one Read waits for new entries.
	DefaultReadBlock = 500 * time.Millisecond
	// DefaultLeaseTTL is the TTL of the per-partition indexer lease.
	DefaultLeaseTTL = 30 * time.Second
	// DefaultInitialBackoff is the first retry delay after a failed insert.
	DefaultInitialBackoff = 1 * time.Second
	// DefaultMaxBackoff caps the retry delay after failed inserts.
	DefaultMaxBackoff = 30 * time.Second
	// DefaultLevelCacheTTL is how long a resolved hot_min_level is cached per
	// service.
	DefaultLevelCacheTTL = 30 * time.Second
	// shutdownTimeout bounds the best-effort insert of an unfinished batch on
	// shutdown.
	shutdownTimeout = 10 * time.Second
	// ackTimeout bounds one acknowledgment round trip. Acknowledgments use a
	// context detached from the run context: the rows are already durable, so a
	// shutdown must not leave them pending for the next owner to replay.
	ackTimeout = 10 * time.Second
	// readRetryDelay is the pause after a failed buffer Read (e.g. a Redis
	// hiccup) before retrying.
	readRetryDelay = 200 * time.Millisecond
	// minReadBlock is the smallest block duration of a Read.
	minReadBlock = 5 * time.Millisecond
	// maxLevelCacheEntries bounds the per-service level cache; beyond it the
	// cache is cleared.
	maxLevelCacheEntries = 4096
)

// HotLevelProvider resolves the minimum level a log record must have to be
// indexed into the hot tables (the app/service "hot_min_level",
// docs/storage.md §1). The buffer entry only carries the service, so the
// provider is keyed by service name.
type HotLevelProvider interface {
	// HotMinLevel returns the minimum hot level of service. A zero level means
	// "index every level".
	HotMinLevel(ctx context.Context, service string) kernel.Level
}

// FixedHotLevel is a HotLevelProvider that returns the same level for every
// service. The default is FixedHotLevel(kernel.LevelWarn) (docs/storage.md §1).
type FixedHotLevel kernel.Level

// HotMinLevel implements HotLevelProvider.
func (f FixedHotLevel) HotMinLevel(context.Context, string) kernel.Level { return kernel.Level(f) }

// TableRouter maps a row's receive time (UTC µs) to the hot day table that
// stores it. *hotlog.Repository and *hotspan.Repository implement it, so the
// Indexer groups a batch by the same day-table route the repository uses
// (bucket_tz aware). When a repository does not implement it, the Indexer falls
// back to UTC day tables.
type TableRouter interface {
	Table(recvUS int64) string
}

// Config configures an Indexer. Buffer, Logs and Spans are required.
type Config struct {
	// Buffer is the durable buffer to consume (required).
	Buffer buffer.Buffer
	// Logs is the hot log day-table repository (required).
	Logs domain.HotLogRepository
	// Spans is the hot span day-table repository (required).
	Spans tracingdomain.HotSpanRepository
	// LogTable returns the day table of a log receive time. When nil the
	// repository's Table method is used, falling back to UTC day tables.
	LogTable func(recvUS int64) string
	// SpanTable returns the day table of a span receive time. When nil the
	// repository's Table method is used, falling back to UTC day tables.
	SpanTable func(recvUS int64) string
	// Leases elects one indexer per partition; nil means "no leasing" (single
	// process, tests).
	Leases *lease.Manager
	// NodeID is the buffer consumer name and the lease owner (default
	// "indexer-<pid>").
	NodeID string
	// HotLevel resolves the per-service hot level (nil means WARN).
	HotLevel HotLevelProvider
	// LevelCacheTTL caches resolved hot levels (default DefaultLevelCacheTTL).
	LevelCacheTTL time.Duration
	// BatchRows flushes the batch once it holds this many rows.
	BatchRows int
	// BatchWait flushes the batch once its oldest row is this old.
	BatchWait time.Duration
	// ReadBatch is the number of entries requested per Read.
	ReadBatch int
	// ReadBlock is how long a Read blocks waiting for new entries.
	ReadBlock time.Duration
	// LeaseTTL is the TTL of the per-partition lease.
	LeaseTTL time.Duration
	// InitialBackoff is the first retry delay after a failed insert.
	InitialBackoff time.Duration
	// MaxBackoff caps the retry delay.
	MaxBackoff time.Duration
	// OnMissingTable is called (and the failure logged) whenever an insert
	// failed because a day table does not exist, so operators can alert on the
	// golog_hot_missing_tables condition (docs/storage.md §4.2, §4.4). It is
	// called on every retry.
	OnMissingTable func(table string)
	// DeadLetter quarantines buffer entries that can never be indexed (undecodable
	// NDJSON, unknown kind) so nothing is acknowledged and dropped silently
	// (R1-016). When it is nil such an entry is only logged and acknowledged (the
	// historical behaviour), because without a sink retaining it forever would
	// block the partition.
	DeadLetter DeadLetterSink
	// MissingTableSkipAfter is how long a batch may be blocked by a missing hot
	// day table before the Indexer skips the rows of that table, reports the
	// skipped receive-time interval through OnSkipped and moves on (K-01). The
	// data is not lost: the Chunker stores every record in S3 independently, and
	// `golog-server backfill-hot` replays the skipped interval into the hot table
	// once the DBA has created it. 0 means DefaultMissingTableSkipAfter, a
	// negative value disables skipping (retry forever, the pre-K-01 behaviour).
	MissingTableSkipAfter time.Duration
	// OnSkipped is called once per skipped group of rows (nil = log only).
	OnSkipped func(SkippedGap)
	// Clock drives batch timing and the level cache (default SystemClock).
	Clock kernel.Clock
	// Logger receives diagnostics (default slog.Default).
	Logger *slog.Logger
	// Metrics receives counters (nil means NoopMetrics).
	Metrics Metrics
}

// tableRouter returns the day-table route of repo: the repository's own
// Table(recvUS) when it implements TableRouter (bucket_tz aware), else the UTC
// day table of the receive time.
func tableRouter(repo any, prefix string) func(recvUS int64) string {
	if tr, ok := repo.(TableRouter); ok {
		return tr.Table
	}
	return func(recvUS int64) string {
		return sqldb.DayTableName(prefix, time.UnixMicro(recvUS).UTC(), time.UTC)
	}
}

// withDefaults validates cfg and fills in the defaults.
func (c Config) withDefaults() (Config, error) {
	if c.Buffer == nil {
		return c, errors.New("indexer: Buffer is required")
	}
	if c.Logs == nil {
		return c, errors.New("indexer: Logs is required")
	}
	if c.Spans == nil {
		return c, errors.New("indexer: Spans is required")
	}
	if c.HotLevel == nil {
		c.HotLevel = FixedHotLevel(kernel.LevelWarn)
	}
	if c.LogTable == nil {
		c.LogTable = tableRouter(c.Logs, sqldb.PrefixLogHot)
	}
	if c.SpanTable == nil {
		c.SpanTable = tableRouter(c.Spans, sqldb.PrefixSpanHot)
	}
	if c.LevelCacheTTL == 0 {
		c.LevelCacheTTL = DefaultLevelCacheTTL
	}
	if c.LevelCacheTTL < 0 {
		return c, fmt.Errorf("indexer: negative LevelCacheTTL %s", c.LevelCacheTTL)
	}
	if c.BatchRows == 0 {
		c.BatchRows = DefaultBatchRows
	}
	if c.BatchRows < 1 {
		return c, fmt.Errorf("indexer: BatchRows must be >= 1, got %d", c.BatchRows)
	}
	if c.BatchWait == 0 {
		c.BatchWait = DefaultBatchWait
	}
	if c.BatchWait < 0 {
		return c, fmt.Errorf("indexer: negative BatchWait %s", c.BatchWait)
	}
	if c.ReadBatch == 0 {
		c.ReadBatch = DefaultReadBatch
	}
	if c.ReadBatch < 1 {
		return c, fmt.Errorf("indexer: ReadBatch must be >= 1, got %d", c.ReadBatch)
	}
	if c.ReadBlock == 0 {
		c.ReadBlock = DefaultReadBlock
	}
	if c.ReadBlock < 0 {
		return c, fmt.Errorf("indexer: negative ReadBlock %s", c.ReadBlock)
	}
	if c.LeaseTTL == 0 {
		c.LeaseTTL = DefaultLeaseTTL
	}
	if c.LeaseTTL < 0 {
		return c, fmt.Errorf("indexer: negative LeaseTTL %s", c.LeaseTTL)
	}
	if c.InitialBackoff == 0 {
		c.InitialBackoff = DefaultInitialBackoff
	}
	if c.InitialBackoff < 0 {
		return c, fmt.Errorf("indexer: negative InitialBackoff %s", c.InitialBackoff)
	}
	if c.MaxBackoff == 0 {
		c.MaxBackoff = DefaultMaxBackoff
	}
	if c.MaxBackoff < 0 {
		return c, fmt.Errorf("indexer: negative MaxBackoff %s", c.MaxBackoff)
	}
	if c.MaxBackoff < c.InitialBackoff {
		return c, fmt.Errorf("indexer: MaxBackoff %s is smaller than InitialBackoff %s", c.MaxBackoff, c.InitialBackoff)
	}
	if c.MissingTableSkipAfter == 0 {
		c.MissingTableSkipAfter = DefaultMissingTableSkipAfter
	}
	if c.Clock == nil {
		c.Clock = kernel.SystemClock{}
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = NoopMetrics{}
	}
	if c.OnMissingTable == nil {
		c.OnMissingTable = func(string) {}
	}
	if c.NodeID == "" {
		c.NodeID = fmt.Sprintf("indexer-%d", os.Getpid())
	}
	return c, nil
}

// Metrics receives the HotIndexer's self-monitoring signals
// (docs/architecture.md §7). Implementations must be safe for concurrent use.
type Metrics interface {
	// EntriesRead reports one partition Read: entries, decoded records and rows
	// that could not be decoded.
	EntriesRead(kind buffer.Kind, entries, records, malformed int)
	// RowsInserted reports rows durably written to the hot tables.
	RowsInserted(kind buffer.Kind, rows int)
	// InsertFailed reports one failed insert attempt.
	InsertFailed(kind buffer.Kind)
	// PoisonEntry reports a buffer entry that carried no decodable record and
	// was acknowledged (it can never be indexed).
	PoisonEntry(kind buffer.Kind)
}

// NoopMetrics is the default Metrics implementation. It does nothing and is
// safe to share.
type NoopMetrics struct{}

// EntriesRead implements Metrics.
func (NoopMetrics) EntriesRead(buffer.Kind, int, int, int) {}

// RowsInserted implements Metrics.
func (NoopMetrics) RowsInserted(buffer.Kind, int) {}

// InsertFailed implements Metrics.
func (NoopMetrics) InsertFailed(buffer.Kind) {}

// PoisonEntry implements Metrics.
func (NoopMetrics) PoisonEntry(buffer.Kind) {}

// DefaultMissingTableSkipAfter is how long a missing day table blocks a
// partition before its rows are skipped (K-01). It is long enough for an
// on-call DBA to react to the golog_hot_missing_tables alert and short enough
// that the buffer trim, the memory of the Redis stream and the ingest
// back-pressure do not suffer.
const DefaultMissingTableSkipAfter = 30 * time.Minute

// SkippedGap describes rows the Indexer skipped because their hot day table
// stayed missing (K-01). The receive-time interval [FromUS, ToUS] is what
// `golog-server backfill-hot` needs to replay them from S3.
type SkippedGap struct {
	Kind       buffer.Kind
	Partition  int
	Rows       int
	FromUS     int64 // smallest receive time of the skipped rows (UTC µs)
	ToUS       int64 // largest receive time of the skipped rows (UTC µs)
	MissingErr error // the typed missing-table error that blocked them
}
