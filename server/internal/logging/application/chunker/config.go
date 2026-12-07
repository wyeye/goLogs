// Package chunker implements the Logging Chunker: a long-running service that
// consumes the "chunker" group of every DurableBuffer partition, groups the
// buffered records by (kind, service, receive hour), seals glseg segments and
// commits them to S3 + chunk_manifest before acknowledging the buffer
// (docs/architecture.md §3, §3.1; docs/glseg.md §7).
//
// At-least-once semantics: an entry is acknowledged only after its segment is
// verified in S3 and recorded in the manifest, so a crash replays the
// unacknowledged entries and produces (id-wise duplicate) rows that queries and
// the Compactor de-duplicate by record id (docs/decisions.md D-05).
package chunker

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/lease"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// GroupName is the DurableBuffer consumer group the Chunker reads
// (docs/architecture.md §3.1: every partition has a "chunker" and an "indexer"
// group).
const GroupName = "chunker"

// Configuration defaults (docs/architecture.md §9).
const (
	// DefaultSegmentTargetRawBytes is the seal threshold on the builder's NDJSON
	// size (segment_target_raw_bytes = 64MiB).
	DefaultSegmentTargetRawBytes = 64 << 20
	// DefaultSegmentMaxAge is the seal threshold on the age of the oldest entry
	// of a builder (segment_max_age = 5min).
	DefaultSegmentMaxAge = 5 * time.Minute
	// DefaultBlockRawBytes is the target uncompressed size of one glseg block
	// (block_raw_bytes = 1MiB).
	DefaultBlockRawBytes = 1 << 20
	// DefaultMaxOpenRawBytes caps the memory footprint of all open builders;
	// beyond it the largest builder is sealed early.
	DefaultMaxOpenRawBytes = 512 << 20
	// DefaultMaxOpenBuilders caps the number of open builders per partition
	// (each one costs DefaultBuilderOverheadBytes of fixed memory, R1-029).
	DefaultMaxOpenBuilders = 4000
	// DefaultBuilderOverheadBytes is the estimated fixed memory of one builder:
	// the byteChunks chunk (64KiB minimum), the seen map, the row-ref slice and
	// the glseg builder (R1-029).
	DefaultBuilderOverheadBytes = 64 << 10
	// DefaultMaxPendingBuilders caps the builders whose commit failed and wait
	// for their retry (R1-003). Reaching the cap stops the partition worker from
	// reading new entries.
	DefaultMaxPendingBuilders = 256
	// DefaultMaxPendingSpoolBytes caps the spool files of the pending builders
	// (R1-003).
	DefaultMaxPendingSpoolBytes = int64(4) << 30
	// DefaultDeadLetterPrefix is the object key prefix of quarantined payloads
	// (R1-016).
	DefaultDeadLetterPrefix = "dlq/"
	// DefaultReadBatch is the number of buffer entries read per Read.
	DefaultReadBatch = 64
	// DefaultReadBlock is how long one Read waits for new entries.
	DefaultReadBlock = 500 * time.Millisecond
	// DefaultLeaseTTL is the TTL of the per-partition chunker lease.
	DefaultLeaseTTL = 30 * time.Second
	// DefaultUploadRetries is the total number of upload attempts per sealed
	// segment (the first try plus four retries).
	DefaultUploadRetries = 5
	// DefaultUploadBackoff is the first retry delay; it doubles per attempt.
	DefaultUploadBackoff = 500 * time.Millisecond
	// defaultBucketTZ is the bucket_tz default (docs/architecture.md §9).
	defaultBucketTZ = "Asia/Shanghai"
	// maxUploadBackoff caps the retry delay.
	maxUploadBackoff = 15 * time.Second
	// flushTimeout bounds the best-effort flush Run does on shutdown.
	flushTimeout = 30 * time.Second
	// flushConcurrency bounds the parallel segment commits of FlushAll.
	flushConcurrency = 4
	// readRetryDelay is how long a partition worker waits after a failed Read
	// (e.g. a Redis hiccup) before retrying.
	readRetryDelay = 200 * time.Millisecond
	// backpressureMinDelay and backpressureMaxDelay bound the read pause the
	// partition worker applies while commits are failing and the pending set is
	// full (R1-003). The delay doubles per pause up to the maximum.
	backpressureMinDelay = 100 * time.Millisecond
	backpressureMaxDelay = 2 * time.Second
)

// Commit stages reported to Metrics.SegmentFailed.
const (
	stageEncode   = "encode"
	stagePut      = "put"
	stageVerify   = "verify"
	stageManifest = "manifest"
	stageAck      = "ack"
)

// Config configures a Chunker. The zero value is not usable; Buffer, Store and
// Manifest are required.
type Config struct {
	// Buffer is the durable buffer to consume (required).
	Buffer buffer.Buffer
	// Store is the object store the segments are written to (required).
	Store objstore.Store
	// Manifest records committed segments (required).
	Manifest domain.ChunkManifestRepository
	// Leases elects one Chunker per partition; nil means "no leasing" (single
	// process, tests).
	Leases *lease.Manager
	// NodeID is the buffer consumer name and the lease owner (default
	// "chunker-<pid>").
	NodeID string
	// BucketLocation is bucket_tz (nil means Asia/Shanghai).
	BucketLocation *time.Location
	// SegmentTargetRawBytes seals a builder once its NDJSON reaches this size.
	SegmentTargetRawBytes int
	// SegmentMaxAge seals a builder once its oldest entry is older than this
	// (wall clock via Clock).
	SegmentMaxAge time.Duration
	// BlockRawBytes is the target uncompressed size of one glseg block.
	BlockRawBytes int
	// MaxOpenRawBytes caps the estimated memory footprint of all open builders
	// together: the NDJSON bytes plus BuilderOverheadBytes per builder (open,
	// sealing or pending). Beyond it the largest builder is sealed early.
	MaxOpenRawBytes int64
	// MaxOpenBuilders caps the number of open builders per partition; beyond it
	// the oldest builder is sealed early (R1-029).
	MaxOpenBuilders int
	// BuilderOverheadBytes is the fixed memory estimated per builder; it is part
	// of the footprint MaxOpenRawBytes bounds (R1-029).
	BuilderOverheadBytes int64
	// MaxPendingBuilders caps the builders whose commit failed and wait for their
	// retry. While the cap is reached the partition worker does not read new
	// entries, so an S3/manifest outage cannot grow memory without bound
	// (R1-003).
	MaxPendingBuilders int
	// MaxPendingSpoolBytes caps the total size of the spool files of the pending
	// builders; the same backpressure rule applies (R1-003).
	MaxPendingSpoolBytes int64
	// DeadLetter quarantines the payloads of buffer entries that cannot be
	// decoded (R1-016). nil means "use an ObjectDeadLetter over Store with
	// DeadLetterPrefix".
	DeadLetter DeadLetterSink
	// DeadLetterPrefix is the object key prefix of the default DeadLetter sink
	// (default DefaultDeadLetterPrefix).
	DeadLetterPrefix string
	// ReadBatch is the number of entries requested per Read.
	ReadBatch int
	// ReadBlock is how long a Read blocks waiting for new entries.
	ReadBlock time.Duration
	// LeaseTTL is the TTL of the per-partition lease.
	LeaseTTL time.Duration
	// TempDir is the spool directory for encoded segments (default os.TempDir).
	TempDir string
	// UploadRetries is the total number of upload attempts per sealed segment.
	UploadRetries int
	// UploadBackoff is the first retry delay (doubling per attempt, capped).
	UploadBackoff time.Duration
	// Clock drives seal-age decisions and segment timestamps.
	Clock kernel.Clock
	// Logger receives diagnostics (default slog.Default).
	Logger *slog.Logger
	// Metrics receives counters; nil means NoopMetrics.
	Metrics Metrics
}

// withDefaults validates cfg and fills in the defaults.
func (c Config) withDefaults() (Config, error) {
	if c.Buffer == nil {
		return c, errors.New("chunker: Buffer is required")
	}
	if c.Store == nil {
		return c, errors.New("chunker: Store is required")
	}
	if c.Manifest == nil {
		return c, errors.New("chunker: Manifest is required")
	}
	if c.BucketLocation == nil {
		loc, err := time.LoadLocation(defaultBucketTZ)
		if err != nil {
			return c, fmt.Errorf("chunker: load bucket_tz %q: %w", defaultBucketTZ, err)
		}
		c.BucketLocation = loc
	}
	if c.SegmentTargetRawBytes == 0 {
		c.SegmentTargetRawBytes = DefaultSegmentTargetRawBytes
	}
	if c.SegmentTargetRawBytes < 0 {
		return c, fmt.Errorf("chunker: negative SegmentTargetRawBytes %d", c.SegmentTargetRawBytes)
	}
	if c.SegmentMaxAge == 0 {
		c.SegmentMaxAge = DefaultSegmentMaxAge
	}
	if c.SegmentMaxAge < 0 {
		return c, fmt.Errorf("chunker: negative SegmentMaxAge %s", c.SegmentMaxAge)
	}
	if c.BlockRawBytes == 0 {
		c.BlockRawBytes = DefaultBlockRawBytes
	}
	if c.BlockRawBytes < 0 {
		return c, fmt.Errorf("chunker: negative BlockRawBytes %d", c.BlockRawBytes)
	}
	if c.MaxOpenRawBytes == 0 {
		c.MaxOpenRawBytes = DefaultMaxOpenRawBytes
	}
	if c.MaxOpenRawBytes < 0 {
		return c, fmt.Errorf("chunker: negative MaxOpenRawBytes %d", c.MaxOpenRawBytes)
	}
	if c.MaxOpenBuilders == 0 {
		c.MaxOpenBuilders = DefaultMaxOpenBuilders
	}
	if c.MaxOpenBuilders < 0 {
		return c, fmt.Errorf("chunker: negative MaxOpenBuilders %d", c.MaxOpenBuilders)
	}
	if c.BuilderOverheadBytes == 0 {
		c.BuilderOverheadBytes = DefaultBuilderOverheadBytes
	}
	if c.BuilderOverheadBytes < 0 {
		return c, fmt.Errorf("chunker: negative BuilderOverheadBytes %d", c.BuilderOverheadBytes)
	}
	if c.MaxPendingBuilders == 0 {
		c.MaxPendingBuilders = DefaultMaxPendingBuilders
	}
	if c.MaxPendingBuilders < 0 {
		return c, fmt.Errorf("chunker: negative MaxPendingBuilders %d", c.MaxPendingBuilders)
	}
	if c.MaxPendingSpoolBytes == 0 {
		c.MaxPendingSpoolBytes = DefaultMaxPendingSpoolBytes
	}
	if c.MaxPendingSpoolBytes < 0 {
		return c, fmt.Errorf("chunker: negative MaxPendingSpoolBytes %d", c.MaxPendingSpoolBytes)
	}
	if c.DeadLetterPrefix == "" {
		c.DeadLetterPrefix = DefaultDeadLetterPrefix
	}
	if c.DeadLetter == nil {
		c.DeadLetter = NewObjectDeadLetter(c.Store, c.DeadLetterPrefix)
	}
	if c.ReadBatch == 0 {
		c.ReadBatch = DefaultReadBatch
	}
	if c.ReadBatch < 0 {
		return c, fmt.Errorf("chunker: negative ReadBatch %d", c.ReadBatch)
	}
	if c.ReadBlock == 0 {
		c.ReadBlock = DefaultReadBlock
	}
	if c.ReadBlock < 0 {
		return c, fmt.Errorf("chunker: negative ReadBlock %s", c.ReadBlock)
	}
	if c.LeaseTTL == 0 {
		c.LeaseTTL = DefaultLeaseTTL
	}
	if c.LeaseTTL < 0 {
		return c, fmt.Errorf("chunker: negative LeaseTTL %s", c.LeaseTTL)
	}
	if c.TempDir == "" {
		c.TempDir = os.TempDir()
	}
	if c.UploadRetries == 0 {
		c.UploadRetries = DefaultUploadRetries
	}
	if c.UploadRetries < 0 {
		return c, fmt.Errorf("chunker: negative UploadRetries %d", c.UploadRetries)
	}
	if c.UploadBackoff == 0 {
		c.UploadBackoff = DefaultUploadBackoff
	}
	if c.UploadBackoff < 0 {
		return c, fmt.Errorf("chunker: negative UploadBackoff %s", c.UploadBackoff)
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
	if c.NodeID == "" {
		c.NodeID = fmt.Sprintf("chunker-%d", os.Getpid())
	}
	return c, nil
}

// Metrics receives the Chunker's self-monitoring signals
// (docs/architecture.md §7: golog_chunk_commit_seconds, golog_chunk_open_bytes,
// golog_buffer_lag). Implementations must be safe for concurrent use.
type Metrics interface {
	// EntriesRead reports the buffer entries and decoded records of one
	// partition Read, plus the lines that could not be decoded.
	EntriesRead(kind buffer.Kind, entries, records, malformed int)
	// SegmentCommitted reports a committed segment: seal time included in
	// duration.
	SegmentCommitted(kind domain.SegmentKind, rows, rawBytes, storedBytes int64, duration time.Duration)
	// SegmentFailed reports one failed commit attempt and its stage (one of
	// "encode", "put", "verify", "manifest", "ack").
	SegmentFailed(kind domain.SegmentKind, stage string)
	// OpenBytes reports the NDJSON bytes currently held by open builders.
	OpenBytes(kind domain.SegmentKind, bytes int64)
	// AckLag reports how many buffer entries have been read but not
	// acknowledged yet.
	AckLag(kind buffer.Kind, entries int)
}

// DeadLetterMetrics is the optional Metrics extension counting payloads that
// were quarantined in the dead-letter sink (R1-016). Metrics implementations that
// do not provide it are used unchanged.
type DeadLetterMetrics interface {
	// DeadLettered reports one quarantined entry: its kind, the reason label and
	// the quarantined payload size.
	DeadLettered(kind domain.SegmentKind, reason string, bytes int64)
}

// NoopMetrics is the default Metrics implementation. It does nothing and is
// safe to share.
type NoopMetrics struct{}

// EntriesRead implements Metrics.
func (NoopMetrics) EntriesRead(buffer.Kind, int, int, int) {}

// SegmentCommitted implements Metrics.
func (NoopMetrics) SegmentCommitted(domain.SegmentKind, int64, int64, int64, time.Duration) {}

// SegmentFailed implements Metrics.
func (NoopMetrics) SegmentFailed(domain.SegmentKind, string) {}

// OpenBytes implements Metrics.
func (NoopMetrics) OpenBytes(domain.SegmentKind, int64) {}

// AckLag implements Metrics.
func (NoopMetrics) AckLag(buffer.Kind, int) {}
