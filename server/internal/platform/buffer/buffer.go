// Package buffer is the DurableBuffer: the durable queue between the Collector
// and its consumers, implemented on Redis Streams (docs/architecture.md §3.1,
// docs/decisions.md D-13/D-14).
//
// The buffer has a fixed number of partitions, each a Redis Stream
// ("<prefix>buf:{<n>}"). A Collector batch becomes one stream entry holding the
// NDJSON payload of all records of one kind, so a batch costs one round trip.
// Every partition has one consumer group per downstream role ("chunker",
// "indexer"); each group sees every entry independently. A consumer acknowledges
// entries only after the work is durable (S3 object + manifest, or the hot-table
// insert), which may be minutes after they were read. Therefore a consumer
// receives each entry once while it is alive: when it starts it first RECOVERS
// the group's unacknowledged entries left by a previous (dead) owner of the
// partition, then it only reads new entries. Exclusive ownership of a
// (group, partition) is guaranteed outside the buffer by a Redis lease.
//
// Hot stream split (docs/perf-design.md §5 R2, Config.HotSplit): every partition
// may additionally have a "<prefix>hot:{<n>}" stream that carries only the hot
// subset of each entry (logs at or above the service's hot_min_level and every
// span), written by Append in the same MULTI/EXEC as the full entry. The
// "indexer" group then reads the hot stream instead of the full one, so it no
// longer pulls and parses 100% of the payload. Both streams only ever hold data
// one of the two groups still needs, and they are trimmed independently, so a
// stuck indexer no longer pins the full stream in Redis.
//
// Keys: "<prefix>buf:{<n>}" and "<prefix>hot:{<n>}"; both streams of a
// partition share the Redis Cluster hash tag "{<n>}", so the transactional
// double XADD of hot split never hits CROSSSLOT. Entry fields: k (kind), s
// (service), r (recv_us),
// c (count), d (payload bytes) and, when payload compression is enabled
// (docs/perf-design.md §5 R1), the optional codec ("raw" absent or explicit,
// "zstd") and rawlen (the decompressed byte length). The payload is always
// decompressed by the consumer, so Entry.Payload is raw NDJSON for every
// caller. Entry IDs are opaque strings (Redis stream ids, "<ms>-<seq>").
package buffer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/cespare/xxhash/v2"
)

// Kind distinguishes the two kinds of buffered records.
type Kind uint8

const (
	// KindLog is a batch of log records (logging/domain.LogRecord NDJSON).
	KindLog Kind = 1
	// KindSpan is a batch of spans (tracing/domain.Span NDJSON).
	KindSpan Kind = 2
)

// MaxEntryBytes is the maximum payload size of one entry (docs/architecture.md
// §3.1: "single entry ≤ ~4MiB"). Bigger batches must be split by the collector.
const MaxEntryBytes = 4 << 20

// Stream names of a partition. StreamBuf holds every record and is read by the
// "chunker" group; StreamHot holds only the hot subset and is read by the
// "indexer" group when Config.HotSplit is enabled (docs/perf-design.md §5 R2).
const (
	// StreamBuf is the full stream of a partition.
	StreamBuf = "buf"
	// StreamHot is the hot-subset stream of a partition (HotSplit only).
	StreamHot = "hot"
)

// Consumer group names of the buffer. They are part of the on-the-wire state
// (a Redis stream key keeps its groups when the process restarts), so they are
// exported for the role code and for the mode-switch guard.
const (
	// GroupChunker writes S3 segments from the full stream.
	GroupChunker = "chunker"
	// GroupIndexer writes the hot tables; it reads StreamHot when hot split is
	// enabled and StreamBuf otherwise.
	GroupIndexer = "indexer"
)

var (
	// ErrEntryTooLarge is returned by Append when the payload exceeds
	// MaxEntryBytes.
	ErrEntryTooLarge = errors.New("buffer: entry too large")
	// ErrClosed is returned by a Consumer after Close.
	ErrClosed = errors.New("buffer: consumer closed")
	// ErrStreamModeSwitch is returned by NewConsumer for the "indexer" group when
	// the indexer group of the stream the current mode does NOT read still holds
	// unindexed entries (pending > 0 or lag > 0). Starting the indexer on the
	// other stream would silently orphan those entries - they would never be
	// indexed and would pin the trim floor of their stream forever - so the
	// consumer refuses to start instead of dropping data. Drain the stream first
	// (docs/operations.md "hot_split") and restart with the mode that reads it.
	ErrStreamModeSwitch = errors.New("buffer: hot-split mode switch would orphan buffered entries")
)

// Entry is one buffered batch.
type Entry struct {
	// ID is the buffer-assigned entry id (opaque string). It is set by Append
	// and by Read; producers leave it empty.
	ID string
	// Partition is the stream index the entry belongs to.
	Partition int
	// Kind is the record kind of the batch.
	Kind Kind
	// Service is the service the records belong to (the partition key).
	Service string
	// RecvUS is the collector receive time of the batch, UTC microseconds.
	RecvUS int64
	// Count is the number of records in Payload.
	Count int
	// Payload is the batch as NDJSON (one record per line). Consumers always
	// receive the decompressed payload.
	Payload []byte
	// HotPayload is the hot subset of Payload as NDJSON: only the records the Hot
	// Indexer indexes (logs at or above the service's hot_min_level and every
	// span), in request order. Append writes it to the hot stream in the same
	// transaction as Payload when Config.HotSplit is enabled and HotCount > 0;
	// with hot split disabled it is ignored. Consumers never see it (the hot
	// stream delivers it as Payload).
	HotPayload []byte
	// HotCount is the number of records in HotPayload.
	HotCount int
	// CodecError reports that a compressed stream payload could not be decoded
	// (unknown codec, truncated frame, rawlen mismatch, decompression bomb).
	// Payload then holds the stored (compressed) bytes unchanged so the existing
	// poison-entry path (NDJSON decode failure -> dead-letter -> ACK) preserves
	// the evidence instead of silently dropping it. Always false for raw entries.
	CodecError bool
}

// Stats is a point-in-time snapshot of the buffer.
type Stats struct {
	// Partitions holds one entry per partition, ordered by partition index.
	Partitions []PartitionStats
	// UsedMemoryBytes is Redis used_memory (all keys) or, for the memory fake,
	// the buffered payload bytes.
	UsedMemoryBytes int64
	// MaxMemoryBytes is the Redis maxmemory setting (0 = unlimited).
	MaxMemoryBytes int64
	// ModeSwitch lists the partitions in which the indexer group of the stream
	// the current mode does NOT read still holds unindexed entries. Starting the
	// indexer role fails with ErrStreamModeSwitch while this is non-empty: the
	// data on that stream would never be indexed (docs/operations.md
	// "hot_split").
	ModeSwitch []StreamModeSwitch
}

// StreamModeSwitch reports unindexed entries on the stream the indexer does not
// read in the current mode (StreamBuf with hot split enabled, StreamHot with it
// disabled).
type StreamModeSwitch struct {
	// Partition is the partition index.
	Partition int
	// Stream is the stream that still holds unindexed entries.
	Stream string
	// Pending is the number of delivered-but-unacknowledged entries of the
	// indexer group on that stream.
	Pending int64
	// Lag is the number of entries that stream's indexer group has not been
	// delivered yet (-1 when Redis cannot tell).
	Lag int64
}

// PartitionStats is the state of one partition, per stream.
type PartitionStats struct {
	Partition int
	// Len is the number of entries in the full ("buf") stream. Ingest backpressure
	// (ingest.max_partition_len) measures this stream (docs/architecture.md §3.1).
	Len int64
	// Groups maps the consumer group name to its state on the full stream.
	Groups map[string]GroupStats
	// Streams holds the per-stream state keyed by StreamBuf and (with hot split
	// enabled, or while a legacy hot stream still exists) StreamHot.
	Streams map[string]StreamStats
}

// Stream returns the state of one stream of the partition.
func (p PartitionStats) Stream(name string) (StreamStats, bool) {
	st, ok := p.Streams[name]
	return st, ok
}

// StreamStats is the state of one stream of a partition.
type StreamStats struct {
	// Stream is StreamBuf or StreamHot.
	Stream string
	// Len is the number of entries currently in the stream.
	Len int64
	// Groups maps consumer group name to its state on this stream.
	Groups map[string]GroupStats
}

// GroupStats is the state of one consumer group.
type GroupStats struct {
	// Pending is the number of delivered-but-unacked entries.
	Pending int64
	// Lag is the number of entries not yet delivered to the group; -1 when the
	// server cannot determine it.
	Lag int64
}

// Buffer is a partitioned durable buffer.
type Buffer interface {
	// Partitions returns the number of partitions.
	Partitions() int
	// Append stores e in the given partition and returns the entry id.
	Append(ctx context.Context, partition int, e Entry) (id string, err error)
	// NewConsumer registers a consumer named name in group for one partition.
	// The stream is chosen by the group: "indexer" reads the hot stream when hot
	// split is enabled, every other group (and the indexer when it is disabled)
	// reads the full stream. For the "indexer" group the call fails with
	// ErrStreamModeSwitch when the indexer group of the other stream still holds
	// unindexed entries. Several consumers of the same group and partition must
	// not run concurrently: taking over a partition is coordinated outside the
	// buffer (a Redis lease, see package lease).
	NewConsumer(group string, partition int, name string) (Consumer, error)
	// Stats returns stream lengths, group state and memory usage of both streams.
	Stats(ctx context.Context) (Stats, error)
	// Trim removes entries acknowledged by every group that reads their stream
	// (XTRIM MINID to that stream's lowest group floor, approximate with a LIMIT).
	// With no groups it uses Config.Groups. Entries that any listed group has not
	// acknowledged are never removed. With hot split enabled the full stream is
	// trimmed by the groups that read it (chunker) and the hot stream by the
	// indexer group only, so a stalled indexer cannot pin the full stream.
	Trim(ctx context.Context, groups ...string) error
	// TrimHard enforces an emergency hard cap on the number of entries per
	// stream, removing the oldest entries regardless of pending state. It is a
	// last resort used when the configured cap is exceeded (R1-012): normal
	// removal is Trim. The hot stream (hot split only) is capped at
	// Config.HotMaxLenApprox, or at maxEntries when that is unset. dropped is the
	// number of entries removed; unacked is how many of them a group had
	// delivered but not acknowledged (those records are lost, the caller must log
	// and count them). maxEntries <= 0 disables the cap.
	TrimHard(ctx context.Context, maxEntries int64) (dropped, unacked int64, err error)
}

// Consumer reads and acknowledges entries of one group in one partition.
type Consumer interface {
	// Read returns up to max entries. Until recovery is finished it returns the
	// group's pending (delivered-but-unacked) entries, claiming them from any
	// previous consumer name when idle >= Config.ClaimMinIdle (each pending
	// entry is returned once per recovery); afterwards it returns only new
	// entries and blocks up to block waiting for them. It returns an empty slice
	// (and nil error) on timeout. Entries returned by Read and not acknowledged
	// are NOT redelivered to the same live consumer.
	Read(ctx context.Context, max int, block time.Duration) ([]Entry, error)
	// Ack marks entries as processed, removing them from the group's pending
	// list.
	Ack(ctx context.Context, ids ...string) error
	// Close marks the consumer closed; later Read/Ack calls return ErrClosed.
	Close() error
}

// Config configures a Redis-backed Buffer.
type Config struct {
	// Partitions is the number of streams (default 16).
	Partitions int
	// Groups are the consumer groups created per partition (default
	// {"chunker", "indexer"}).
	Groups []string
	// ClaimMinIdle is the minimum idle time of a pending entry for it to be
	// claimed during a consumer's recovery phase (default 0: the partition lease
	// guarantees the previous owner is gone, so everything pending is claimed).
	ClaimMinIdle time.Duration

	// Compression is the payload codec written by Append: "none" (default,
	// raw NDJSON) or "zstd" (docs/perf-design.md §5 R1). Consumers always
	// decode both, so a mixed stream (raw entries written before the switch and
	// zstd entries after it) reads correctly. The in-memory buffer ignores it.
	Compression string
	// CompressMinBytes is the smallest payload compressed; smaller payloads are
	// stored raw because the CPU is not worth the saving (default 4096).
	CompressMinBytes int
	// ZstdLevel is the compression level 1..9 (default 1), mapped to the
	// klauspost speed tiers.
	ZstdLevel int
	// Metrics receives the payload compression counters; nil disables them.
	Metrics PayloadMetrics

	// HotSplit writes the hot subset of every entry (Entry.HotPayload) to a
	// second stream (StreamHot) in the same MULTI/EXEC as the full entry, and
	// makes the "indexer" group read that stream instead of StreamBuf
	// (docs/perf-design.md §5 R2). Default false: today's single stream. The key
	// layout carries the hash tag in both modes, so toggling the switch never
	// moves data. Prepending and trimming follow the mode, see package doc.
	HotSplit bool
	// HotMaxLenApprox is the emergency hard cap (TrimHard) of the hot stream in
	// entries; <= 0 means "same as the full stream", i.e. the value TrimHard is
	// called with (buffer.max_len_approx). The hot stream holds only a few
	// percent of the records, so a proportionally smaller cap is enough; it is
	// still an emergency valve, never applied on XADD.
	HotMaxLenApprox int64
	// Logger receives the ERROR log line of the mode-switch guard (and nothing
	// else); nil means slog.Default().
	Logger *slog.Logger
}

// Defaults for Config.
const (
	// DefaultPartitions matches buffer_partitions in docs/architecture.md §9.
	DefaultPartitions = 16
	// DefaultClaimMinIdle is the default minimum idle time for recovery claims.
	DefaultClaimMinIdle = time.Duration(0)
	// DefaultCompressMinBytes is the default payload compression threshold.
	DefaultCompressMinBytes = 4096
	// DefaultZstdLevel is the default zstd compression level.
	DefaultZstdLevel = 1
)

// DefaultGroups are the consumer groups created per partition by default.
var DefaultGroups = []string{"chunker", "indexer"}

// normalize applies defaults and validates the configuration.
func (c Config) normalize() (Config, error) {
	if c.Partitions == 0 {
		c.Partitions = DefaultPartitions
	}
	if c.Partitions < 1 || c.Partitions > 1<<12 {
		return c, fmt.Errorf("buffer: partitions must be in [1,%d], got %d", 1<<12, c.Partitions)
	}
	if len(c.Groups) == 0 {
		c.Groups = append([]string(nil), DefaultGroups...)
	}
	seen := make(map[string]bool, len(c.Groups))
	for _, g := range c.Groups {
		if g == "" {
			return c, errors.New("buffer: empty consumer group name")
		}
		if seen[g] {
			return c, fmt.Errorf("buffer: duplicate consumer group %q", g)
		}
		seen[g] = true
	}
	if c.ClaimMinIdle < 0 {
		return c, fmt.Errorf("buffer: negative ClaimMinIdle %s", c.ClaimMinIdle)
	}
	switch strings.ToLower(strings.TrimSpace(c.Compression)) {
	case "", CompressionNone:
		c.Compression = CompressionNone
	case CompressionZstd:
		c.Compression = CompressionZstd
	default:
		return c, fmt.Errorf("buffer: unknown compression %q (want %q or %q)", c.Compression, CompressionNone, CompressionZstd)
	}
	if c.CompressMinBytes == 0 {
		c.CompressMinBytes = DefaultCompressMinBytes
	}
	if c.CompressMinBytes < 0 {
		return c, fmt.Errorf("buffer: negative CompressMinBytes %d", c.CompressMinBytes)
	}
	if c.CompressMinBytes > MaxEntryBytes {
		return c, fmt.Errorf("buffer: CompressMinBytes %d exceeds MaxEntryBytes %d", c.CompressMinBytes, MaxEntryBytes)
	}
	if c.ZstdLevel == 0 {
		c.ZstdLevel = DefaultZstdLevel
	}
	if c.ZstdLevel < MinZstdLevel || c.ZstdLevel > MaxZstdLevel {
		return c, fmt.Errorf("buffer: zstd level %d out of range [%d,%d]", c.ZstdLevel, MinZstdLevel, MaxZstdLevel)
	}
	if c.HotMaxLenApprox < 0 {
		return c, fmt.Errorf("buffer: negative HotMaxLenApprox %d", c.HotMaxLenApprox)
	}
	return c, nil
}

// PartitionFor maps a service (and optionally its instance) to a partition. It
// is stable across processes and runs: the same input always yields the same
// partition. spreadByInstance=true additionally hashes the instance so a hot
// service can be spread over all partitions (docs/architecture.md §3.1).
func PartitionFor(service, instance string, partitions int, spreadByInstance bool) int {
	if partitions <= 1 {
		return 0
	}
	var h uint64
	if spreadByInstance {
		h = xxhash.Sum64String(service + "\x00" + instance)
	} else {
		h = xxhash.Sum64String(service)
	}
	return int(h % uint64(partitions))
}

// streamKey returns the Redis key of one stream of a partition. Both streams of
// a partition carry the same hash tag ("{<n>}"), so the MULTI/EXEC that writes
// the full entry and its hot subset stays inside one Redis Cluster slot
// (docs/perf-design.md §5 R2 and §8 item 3). Every stream key of the buffer is
// built here - nowhere else - so the tag cannot be forgotten.
func streamKey(k keyBuilder, stream string, partition int) string {
	return k.Join(stream, "{"+strconv.Itoa(partition)+"}")
}

// StreamRef names one stream key of the buffer.
type StreamRef struct {
	// Stream is StreamBuf or StreamHot.
	Stream    string
	Partition int
	// Key is the full Redis key.
	Key string
}

// StreamRefs lists every stream key the buffer can own for the given key builder
// and partition count (both streams of every partition; a key that does not
// exist, e.g. the hot stream without hot_split, is simply absent in Redis). The
// list is computed from the naming scheme, so callers never need KEYS/SCAN to
// find the buffer's keys.
func StreamRefs(k interface{ Join(parts ...string) string }, partitions int) []StreamRef {
	out := make([]StreamRef, 0, 2*partitions)
	for p := 0; p < partitions; p++ {
		for _, stream := range []string{StreamBuf, StreamHot} {
			out = append(out, StreamRef{Stream: stream, Partition: p, Key: streamKey(k, stream, p)})
		}
	}
	return out
}

// keyBuilder mirrors redisx.Keys without importing it (keeps this file free of
// the Redis client type; see redis.go).
type keyBuilder interface {
	Join(parts ...string) string
}

// splitStreamID parses a Redis stream id "<ms>-<seq>". Invalid ids yield ok
// false and sort before every valid id.
func splitStreamID(id string) (ms, seq uint64, ok bool) {
	msPart, seqPart, found := strings.Cut(id, "-")
	if !found {
		return 0, 0, false
	}
	ms, err := strconv.ParseUint(msPart, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	seq, err = strconv.ParseUint(seqPart, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return ms, seq, true
}

// compareStreamID orders two stream ids numerically. Invalid ids compare equal
// to "0-0".
func compareStreamID(a, b string) int {
	ams, aseq, _ := splitStreamID(a)
	bms, bseq, _ := splitStreamID(b)
	switch {
	case ams < bms:
		return -1
	case ams > bms:
		return 1
	case aseq < bseq:
		return -1
	case aseq > bseq:
		return 1
	}
	return 0
}

// nextStreamID returns the smallest id greater than id.
func nextStreamID(id string) string {
	ms, seq, ok := splitStreamID(id)
	if !ok {
		return "0-1"
	}
	if seq == math.MaxUint64 {
		if ms == math.MaxUint64 {
			return id
		}
		return strconv.FormatUint(ms+1, 10) + "-0"
	}
	return strconv.FormatUint(ms, 10) + "-" + strconv.FormatUint(seq+1, 10)
}
