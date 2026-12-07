// Package application implements the Ingestion use cases: the Collector
// pipeline described in docs/architecture.md §3.2 (authenticate → dedupe →
// limits → normalize → sample → rate limit → quota → backpressure → assign IDs →
// append to the DurableBuffer → live tail → usage/observer → respond).
package application

import (
	"fmt"
	"time"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
)

// Configuration defaults (docs/architecture.md §9 and docs/protocol.md §1.1).
const (
	// DefaultPartitions matches buffer_partitions in docs/architecture.md §9.
	DefaultPartitions = buffer.DefaultPartitions
	// DefaultMaxPartitionLen is the per-partition stream length above which the
	// collector answers 429 backpressure. It is a safety net: the primary
	// retention mechanism is trimming after consumption.
	DefaultMaxPartitionLen = 50_000
	// DefaultEntryTargetBytes is the NDJSON payload size the collector targets
	// when splitting a batch into buffer entries. It stays below
	// buffer.MaxEntryBytes (4 MiB) so a split entry always fits.
	DefaultEntryTargetBytes = 3 << 20
	// DefaultBucketLocation is the bucket timezone (docs/architecture.md §9).
	DefaultBucketLocation = "Asia/Shanghai"
	// DefaultBackpressureMemoryRatio is the Redis used/max memory ratio above
	// which the collector applies backpressure.
	DefaultBackpressureMemoryRatio = 0.85
	// DefaultStatsTTL is how long buffer stats are cached (docs/architecture.md
	// §3.2: "cached buffer.Stats ≤1s old").
	DefaultStatsTTL = time.Second
	// DefaultMaxRetryAfter caps the Retry-After hint of 429 responses.
	DefaultMaxRetryAfter = 300 * time.Second
	// DefaultMaxInflightBytes is the default admission budget of the collector.
	DefaultMaxInflightBytes = 256 << 20
	// DefaultMaxServicesPerApp mirrors config's ingest.max_services_per_app.
	DefaultMaxServicesPerApp = 500
	// DefaultGroupCommitMaxWindow is the largest accepted group-commit window
	// (ingest.group_commit_window <= 50ms): the window is pure added latency in
	// the ingest path, so a larger value needs a new design (async append), not a
	// config knob.
	DefaultGroupCommitMaxWindow = 50 * time.Millisecond
)

// Config configures the ingestion service.
type Config struct {
	// Limits are the protocol limits (docs/protocol.md §1.1); zero fields mean
	// protocol defaults.
	Limits domain.Limits
	// NodeID is the snowflake node id of this collector (informational: the
	// injected IDGenerator owns the bits).
	NodeID uint16
	// Partitions is the number of buffer partitions (buffer_partitions).
	Partitions int
	// MaxPartitionLen is the per-partition entry count that triggers
	// backpressure; 0 uses DefaultMaxPartitionLen, <0 disables the check.
	MaxPartitionLen int
	// SpreadServices lists services whose records are spread over all
	// partitions by hashing (service, instance) instead of service only
	// (docs/architecture.md §3.1: hot services).
	SpreadServices []string
	// EntryTargetBytes is the target NDJSON size of one buffer entry
	// (default 3 MiB, must be <= buffer.MaxEntryBytes).
	EntryTargetBytes int
	// BucketLocation is the bucket timezone used for quotas and usage hours
	// (default Asia/Shanghai).
	BucketLocation string
	// TailEnabled enables Live Tail publishing to Redis Pub/Sub.
	TailEnabled bool
	// RateLimitEnabled enables the per-application in-process rate limit.
	RateLimitEnabled bool
	// QuotaEnabled enables the daily Redis quota.
	QuotaEnabled bool
	// BackpressureEnabled enables the buffer/Redis backpressure check.
	BackpressureEnabled bool
	// BackpressureMemoryRatio is the Redis used/maxmemory threshold
	// (default 0.85); <=0 disables the memory part of the check.
	BackpressureMemoryRatio float64
	// StatsTTL is the buffer stats cache lifetime (default 1s).
	StatsTTL time.Duration
	// MaxRetryAfter caps Retry-After hints (default 300s).
	MaxRetryAfter time.Duration
	// MaxServicesPerApp is the number of distinct service names one application
	// may register (ingest.max_services_per_app, default 500). It only feeds the
	// 422 message: the limit itself is enforced by the Catalog registry
	// (R1-004).
	MaxServicesPerApp int
	// MaxInflightBytes is the process-wide admission budget of concurrently
	// ingested request bytes (default 256 MiB, <= 0 disables the limiter). It
	// bounds the memory one collector can be made to hold: a 16 MiB body is held
	// compressed and decompressed while it is decoded (R1-010).
	MaxInflightBytes int64
	// HotSplit builds the hot subset of every entry (logs at or above the
	// service's hot_min_level and every span) and lets the buffer append it to
	// the hot stream (buffer.hot_split, docs/perf-design.md §5 R2). Deps.HotLevel
	// must be set when this is enabled.
	HotSplit bool
	// GroupCommitWindow is the micro-batching window (ingest.group_commit_window):
	// concurrent appends of the same partition/kind/service are merged into one
	// buffer entry. 0 (the default) disables it and appends every entry directly.
	// It is the maximum added latency; validated to <= 50ms.
	GroupCommitWindow time.Duration
	// GroupCommitMaxBytes is the payload size the coalescer merges up to
	// (ingest.group_commit_max_bytes, default EntryTargetBytes). It counts the
	// entry payload plus its hot subset and never exceeds buffer.MaxEntryBytes.
	GroupCommitMaxBytes int
}

// normalize applies defaults and validates the configuration. The returned
// Config is the one the service uses.
func (c Config) normalize() (Config, error) {
	c.Limits = c.Limits.WithDefaults()
	if c.Partitions <= 0 {
		c.Partitions = DefaultPartitions
	}
	if c.Partitions > 1<<12 {
		return c, fmt.Errorf("ingestion: partitions %d out of range", c.Partitions)
	}
	if c.MaxPartitionLen == 0 {
		c.MaxPartitionLen = DefaultMaxPartitionLen
	}
	if c.EntryTargetBytes <= 0 {
		c.EntryTargetBytes = DefaultEntryTargetBytes
	}
	if c.EntryTargetBytes > buffer.MaxEntryBytes {
		return c, fmt.Errorf("ingestion: entry target %d exceeds buffer.MaxEntryBytes %d",
			c.EntryTargetBytes, buffer.MaxEntryBytes)
	}
	if c.BucketLocation == "" {
		c.BucketLocation = DefaultBucketLocation
	}
	if _, err := time.LoadLocation(c.BucketLocation); err != nil {
		return c, fmt.Errorf("ingestion: bucket location %q: %w", c.BucketLocation, err)
	}
	if c.BackpressureMemoryRatio == 0 {
		c.BackpressureMemoryRatio = DefaultBackpressureMemoryRatio
	}
	if c.StatsTTL <= 0 {
		c.StatsTTL = DefaultStatsTTL
	}
	if c.MaxRetryAfter <= 0 {
		c.MaxRetryAfter = DefaultMaxRetryAfter
	}
	if c.MaxServicesPerApp <= 0 {
		c.MaxServicesPerApp = DefaultMaxServicesPerApp
	}
	if c.MaxInflightBytes == 0 {
		c.MaxInflightBytes = DefaultMaxInflightBytes
	}
	if c.GroupCommitWindow < 0 {
		return c, fmt.Errorf("ingestion: negative group commit window %s", c.GroupCommitWindow)
	}
	if c.GroupCommitWindow > DefaultGroupCommitMaxWindow {
		return c, fmt.Errorf("ingestion: group commit window %s exceeds the %s maximum",
			c.GroupCommitWindow, DefaultGroupCommitMaxWindow)
	}
	if c.GroupCommitWindow > 0 {
		if c.GroupCommitMaxBytes == 0 {
			c.GroupCommitMaxBytes = c.EntryTargetBytes
		}
		if c.GroupCommitMaxBytes < 0 {
			return c, fmt.Errorf("ingestion: negative group commit max bytes %d", c.GroupCommitMaxBytes)
		}
		if c.GroupCommitMaxBytes > buffer.MaxEntryBytes {
			return c, fmt.Errorf("ingestion: group commit max bytes %d exceeds buffer.MaxEntryBytes %d",
				c.GroupCommitMaxBytes, buffer.MaxEntryBytes)
		}
	}
	return c, nil
}

// spread reports whether the service's partition key includes the instance.
func (c Config) spread(service string) bool {
	for _, s := range c.SpreadServices {
		if s == service {
			return true
		}
	}
	return false
}

// NewRedisDefaults returns a Config whose Redis-backed features (dedupe, quota,
// tail, backpressure) are enabled; it is the configuration used in production.
func NewRedisDefaults() Config {
	return Config{
		TailEnabled:         true,
		RateLimitEnabled:    true,
		QuotaEnabled:        true,
		BackpressureEnabled: true,
	}
}
