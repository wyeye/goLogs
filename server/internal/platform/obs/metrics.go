package obs

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/dlq"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Metric names of docs/architecture.md §7. They are part of the operational
// contract (dashboards, alerts) and must not be renamed casually.
const (
	// MetricChunkCommitSeconds is the latency of a segment commit.
	MetricChunkCommitSeconds = "golog_chunk_commit_seconds"
	// MetricChunkOpenBytes is the NDJSON bytes currently held by open builders.
	MetricChunkOpenBytes = "golog_chunk_open_bytes"
	// MetricChunkCommittedTotal counts committed segments.
	MetricChunkCommittedTotal = "golog_chunk_committed_total"
	// MetricChunkFailedTotal counts failed commit attempts per stage.
	MetricChunkFailedTotal = "golog_chunk_failed_total"
	// MetricChunkEntriesReadTotal counts buffer entries read by the chunker.
	MetricChunkEntriesReadTotal = "golog_chunk_entries_read_total"
	// MetricChunkAckLag is the number of read-but-unacked buffer entries.
	MetricChunkAckLag = "golog_chunk_ack_lag"

	// MetricHotRowsInsertedTotal counts rows durably written to hot tables.
	MetricHotRowsInsertedTotal = "golog_hot_rows_inserted_total"
	// MetricHotInsertFailedTotal counts failed hot inserts.
	MetricHotInsertFailedTotal = "golog_hot_insert_failed_total"
	// MetricHotPoisonEntriesTotal counts undecodable buffer entries.
	MetricHotPoisonEntriesTotal = "golog_hot_poison_entries_total"
	// MetricHotEntriesReadTotal counts buffer entries read by the indexer.
	MetricHotEntriesReadTotal = "golog_hot_entries_read_total"
	// MetricHotMissingTables is the number of missing upcoming day tables
	// (docs/storage.md §4.2: a warning, not a fatal condition).
	MetricHotMissingTables = "golog_hot_missing_tables"

	// MetricCompactionBacklog is the number of compaction groups left after the
	// last run.
	MetricCompactionBacklog = "golog_compaction_backlog"
	// MetricCompactionMergedTotal counts successful merge operations.
	MetricCompactionMergedTotal = "golog_compaction_merged_total"
	// MetricCompactionSegmentsInTotal counts source segments merged.
	MetricCompactionSegmentsInTotal = "golog_compaction_segments_in_total"
	// MetricCompactionFailedTotal counts failed merges per stage.
	MetricCompactionFailedTotal = "golog_compaction_failed_total"
	// MetricCompactionOrphansDeletedTotal counts orphan objects deleted.
	MetricCompactionOrphansDeletedTotal = "golog_compaction_orphans_deleted_total"

	// MetricCompactionStageSeconds is the duration of one merge stage per kind
	// and stage (read, decode, encode, put, verify, manifest); it shows where a
	// slow merge spends its time (docs/perf-design.md §4, C1).
	MetricCompactionStageSeconds = "golog_compaction_stage_seconds"
	// MetricCompactionGetTotal counts the object-store GETs one merge performs
	// (footer, block and verification reads), the baseline C1 reduces by
	// reading small sources whole.
	MetricCompactionGetTotal = "golog_compaction_get_total"

	// ---- C1 (perf/c1-compactor): compaction pool gauges -------------------
	// MetricCompactionInflightBytes is the uncompressed bytes reserved by the
	// compaction merges running now (compactor.max_inflight_raw_bytes budget).
	MetricCompactionInflightBytes = "golog_compaction_inflight_bytes"
	// MetricCompactionWorkersBusy is the number of compaction merges running
	// concurrently (compactor.workers pool).
	MetricCompactionWorkersBusy = "golog_compaction_workers_busy"

	// ---- C2 (perf/c2-streaming): tiered compaction ------------------------
	// MetricCompactionEarlyMergedTotal counts the early (open-hour) merges that
	// produced a level-1 segment (compactor.early_merge).
	MetricCompactionEarlyMergedTotal = "golog_compaction_early_merged_total"
	// MetricCompactionStreamFallbackTotal counts the merges that found an
	// out-of-order source and fell back to the builder merge path.
	MetricCompactionStreamFallbackTotal = "golog_compaction_stream_fallback_total"

	// MetricQueryScannedBytes is the compressed bytes read by cold queries.
	MetricQueryScannedBytes = "golog_query_scanned_bytes"
	// MetricQueryScannedSegments is the number of segments whose blocks were read.
	MetricQueryScannedSegments = "golog_query_scanned_segments"
	// MetricQueryDurationSeconds is the query latency per path.
	MetricQueryDurationSeconds = "golog_query_duration_seconds"
	// MetricQueryTotal counts queries per path and result.
	MetricQueryTotal = "golog_query_total"

	// MetricQueryGateInflight is the number of slots of the process-wide cold-read
	// gate currently in use (docs/perf-design.md §3 Q2).
	MetricQueryGateInflight = "golog_query_gate_inflight"
	// MetricQueryGateWaiting is the number of cold reads queued for a gate slot.
	MetricQueryGateWaiting = "golog_query_gate_waiting"
	// MetricQueryGateWaitSeconds is the time a cold read waited for a gate slot.
	MetricQueryGateWaitSeconds = "golog_query_gate_wait_seconds"
	// MetricQueryGateRejectedTotal counts the reads rejected with ErrGateBusy
	// (HTTP 429 QUERY_BUSY) after query.queue_timeout.
	MetricQueryGateRejectedTotal = "golog_query_gate_rejected_total"

	// MetricBufferLen is the number of entries in a partition stream. The stream
	// label is "buf" (the full stream) or "hot" (the R2 hot-subset stream).
	MetricBufferLen = "golog_buffer_len"
	// MetricBufferPending is the number of delivered-but-unacked entries per
	// consumer group and stream.
	MetricBufferPending = "golog_buffer_pending"
	// MetricBufferLag is the number of entries not yet delivered per group and
	// stream.
	MetricBufferLag = "golog_buffer_lag"
	// MetricBufferUsedMemoryBytes is the Redis used memory.
	MetricBufferUsedMemoryBytes = "golog_buffer_used_memory_bytes"
	// MetricBufferTrimTotal counts successful buffer trim cycles.
	MetricBufferTrimTotal = "golog_buffer_trim_total"
	// MetricBufferTrimErrorsTotal counts failed buffer trim cycles.
	MetricBufferTrimErrorsTotal = "golog_buffer_trim_errors_total"
	// MetricBufferHardTrimDroppedTotal counts entries the emergency hard cap
	// (buffer.max_len_approx) removed.
	MetricBufferHardTrimDroppedTotal = "golog_buffer_hard_trim_dropped_total"
	// MetricBufferHardTrimUnackedDroppedTotal counts hard-cap removals that a
	// consumer group had not acknowledged (data loss, must alert).
	MetricBufferHardTrimUnackedDroppedTotal = "golog_buffer_hard_trim_unacked_dropped_total"

	// R1 payload compression (docs/perf-design.md §5).
	// MetricBufferPayloadBytesTotal counts Append payload bytes per stage: "raw"
	// (NDJSON produced by ingestion) and "stored" (bytes written to the stream),
	// so raw/stored is the compression ratio.
	MetricBufferPayloadBytesTotal = "golog_buffer_payload_bytes_total"
	// MetricBufferCompressSeconds is the wall time of one payload compression.
	MetricBufferCompressSeconds = "golog_buffer_compress_seconds"
	// MetricBufferDecompressErrorsTotal counts entries whose stored payload could
	// not be decoded (unknown codec, truncated frame, rawlen mismatch, bomb); the
	// entry is delivered undecoded and quarantined by the poison path.
	MetricBufferDecompressErrorsTotal = "golog_buffer_decompress_errors_total"

	// MetricColdSegmentErrorTotal counts the segments a cold query had to skip
	// because they could not be read (R1-009), per segread reason label
	// ("corrupt", "not_glseg", "unsupported_version", "not_found", "read").
	MetricColdSegmentErrorTotal = "golog_cold_segment_error_total"
	// MetricHotScanTruncatedTotal counts the hot keyword scans that stopped at
	// query.max_keyword_scan_rows, per day table (R1-017).
	MetricHotScanTruncatedTotal = "golog_hot_scan_truncated_total"
	// MetricHotIndexerSkippedRowsTotal counts rows the hot indexer skipped because
	// their day table stayed missing past indexer.missing_table_skip_after.
	MetricHotIndexerSkippedRowsTotal = "golog_hot_indexer_skipped_rows_total"
	// MetricDeadLetterTotal counts the buffer entries whose payload was
	// quarantined in the dead-letter object store (R1-016), per stage
	// ("chunker", "indexer") and reason.
	MetricDeadLetterTotal = "golog_deadletter_total"
)

// Q1 cold block-read pipeline metrics (docs/perf-design.md §3 Q1, perf/q1-pipeline).
const (
	// MetricColdBlocksCancelledTotal counts the block reads a cold query avoided:
	// fetch units cancelled by the page cut-off plus the tasks the pipeline
	// skipped as no longer relevant (the waste the early cancel saves).
	MetricColdBlocksCancelledTotal = "golog_cold_blocks_cancelled_total"
	// MetricColdPipelineWindow is the final window (in-flight block GET units) of
	// a cold query's block pipeline; it shows how far the slow start grew.
	MetricColdPipelineWindow = "golog_cold_pipeline_window"
	// MetricColdHedgedTotal counts the hedged block GETs per outcome ("won",
	// "lost": the duplicate was cancelled or failed and the original was used).
	MetricColdHedgedTotal = "golog_cold_hedged_total"
)

// F1 footer load path metrics (the footer cache singleflight/exact-read work).
const (
	// MetricFooterLoadSeconds is the wall time of one underlying footer load
	// (glseg.ReadFooter, including its range GETs).
	MetricFooterLoadSeconds = "golog_footer_load_seconds"
	// MetricFooterGetCount is the number of range GETs one footer load issued
	// (1 with a manifest footer_len hint plus the concurrent header check, up to
	// 3 without a hint; the buckets are 1,2,3,4).
	MetricFooterGetCount = "golog_footer_get_count"
	// MetricFooterSingleflightSharedTotal counts footer loads that more than one
	// caller waited for (singleflight collapsed them into one read).
	MetricFooterSingleflightSharedTotal = "golog_footer_singleflight_shared_total"
	// MetricFooterNegativeHitsTotal counts footer reads answered from the
	// negative cache instead of the object store.
	MetricFooterNegativeHitsTotal = "golog_footer_negative_hits_total"
)

// F2 layered footer cache metrics (docs/perf-design.md §2 F2,
// perf/f2-footer-tier): two cache tiers, lazy index-tier loads, the background
// prewarmer and the optional on-disk L2.
const (
	// MetricFooterCacheHitsTotal counts footer cache hits per tier
	// (tier=summary|index).
	MetricFooterCacheHitsTotal = "golog_footer_cache_hits_total"
	// MetricFooterCacheMissesTotal counts footer cache misses per tier.
	MetricFooterCacheMissesTotal = "golog_footer_cache_misses_total"
	// MetricFooterCacheBytes is the estimated heap of one cache tier.
	MetricFooterCacheBytes = "golog_footer_cache_bytes"
	// MetricFooterCacheEntries is the entry count of one cache tier.
	MetricFooterCacheEntries = "golog_footer_cache_entries"
	// MetricFooterIndexLazyLoadsTotal counts index-tier Blooms fetched with a
	// ranged GET after the footer was cached summary-only.
	MetricFooterIndexLazyLoadsTotal = "golog_footer_index_lazy_loads_total"
	// MetricFooterPrewarmLoadedTotal counts footers the background prewarmer read
	// from the object store (cache hits excluded).
	MetricFooterPrewarmLoadedTotal = "golog_footer_prewarm_loaded_total"
	// MetricFooterPrewarmErrorsTotal counts failed prewarm passes and loads.
	MetricFooterPrewarmErrorsTotal = "golog_footer_prewarm_errors_total"
	// MetricFooterPrewarmLagSeconds is how far the prewarmed manifest head is
	// behind the clock.
	MetricFooterPrewarmLagSeconds = "golog_footer_prewarm_lag_seconds"
	// MetricFooterDiskHitsTotal counts footers served from the disk L2.
	MetricFooterDiskHitsTotal = "golog_footer_disk_hits_total"
	// MetricFooterDiskMissesTotal counts disk L2 lookups that found nothing.
	MetricFooterDiskMissesTotal = "golog_footer_disk_misses_total"
	// MetricFooterDiskErrorsTotal counts disk L2 failures (they never fail a query).
	MetricFooterDiskErrorsTotal = "golog_footer_disk_errors_total"
)

// FooterCacheTiers are the tier labels of the F2 footer cache metrics.
var FooterCacheTiers = []string{"summary", "index"}

// durationBuckets are shared by the latency histograms (seconds).
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300}

// Metrics owns every application metric of the process and exposes the narrow
// adapters the business packages expect (their Metrics interfaces).
type Metrics struct {
	chunkCommit    *prometheus.HistogramVec
	chunkOpenBytes *prometheus.GaugeVec
	chunkCommitted *prometheus.CounterVec
	chunkFailed    *prometheus.CounterVec
	chunkEntries   *prometheus.CounterVec
	chunkAckLag    *prometheus.GaugeVec

	hotRows       *prometheus.CounterVec
	hotInsertFail *prometheus.CounterVec
	hotPoison     *prometheus.CounterVec
	hotEntries    *prometheus.CounterVec
	hotMissing    prometheus.Gauge

	compactionBacklog prometheus.Gauge
	compactionMerged  *prometheus.CounterVec
	compactionSegIn   *prometheus.CounterVec
	compactionFailed  *prometheus.CounterVec
	compactionOrphans prometheus.Counter
	compactionStage   *prometheus.HistogramVec
	compactionGets    *prometheus.CounterVec

	// C1 (perf/c1-compactor): compaction pool gauges.
	compactionInflightBytes prometheus.Gauge
	compactionWorkersBusy   prometheus.Gauge

	// C2 (perf/c2-streaming): tiered compaction counters.
	compactionEarlyMerged  *prometheus.CounterVec
	compactionStreamFallbk *prometheus.CounterVec

	queryScannedBytes    *prometheus.CounterVec
	queryScannedSegments *prometheus.CounterVec
	queryDuration        *prometheus.HistogramVec
	queryTotal           *prometheus.CounterVec

	// Q2 process-wide read gate (docs/perf-design.md §3).
	queryGateInflight prometheus.Gauge
	queryGateWaiting  prometheus.Gauge
	queryGateWait     prometheus.Histogram
	queryGateRejected prometheus.Counter

	bufferTrim        prometheus.Counter
	bufferTrimErrors  prometheus.Counter
	bufferHardDropped prometheus.Counter
	bufferHardUnacked prometheus.Counter
	// R1 payload compression.
	bufferPayloadBytes    *prometheus.CounterVec
	bufferCompress        prometheus.Histogram
	bufferDecompressFails *prometheus.CounterVec
	coldSegmentErrors     *prometheus.CounterVec
	hotScanTruncated      *prometheus.CounterVec
	hotSkipped            *prometheus.CounterVec
	deadLetter            *prometheus.CounterVec
	inflightBytes         prometheus.Gauge
	inflightRejected      prometheus.Counter
	serviceLimit          prometheus.Counter
	usageRowsDropped      prometheus.Counter

	// F1 footer load path.
	footerLoad         prometheus.Histogram
	footerGets         prometheus.Histogram
	footerShared       prometheus.Counter
	footerNegativeHits prometheus.Counter

	// Q1 cold block-read pipeline (perf/q1-pipeline).
	coldBlocksCancelled prometheus.Counter
	coldPipelineWindow  prometheus.Histogram
	coldHedged          *prometheus.CounterVec

	// F2 (perf/f2-footer-tier): layered footer cache, prewarm, disk L2.
	footerCacheHits      *prometheus.CounterVec
	footerCacheMisses    *prometheus.CounterVec
	footerIndexLazyLoads prometheus.Counter
	footerPrewarmLoaded  prometheus.Counter
	footerPrewarmErrors  prometheus.Counter
	footerPrewarmLag     prometheus.Gauge
	footerDiskHits       prometheus.Counter
	footerDiskMisses     prometheus.Counter
	footerDiskErrors     prometheus.Counter
}

// NewMetrics builds and registers every application metric on reg.
func NewMetrics(reg *Registry) (*Metrics, error) {
	if reg == nil {
		return nil, errNilRegistry
	}
	m := &Metrics{
		chunkCommit: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    MetricChunkCommitSeconds,
			Help:    "Segment commit latency (seal, upload, verify, manifest) per kind.",
			Buckets: durationBuckets,
		}, []string{"kind"}),
		chunkOpenBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: MetricChunkOpenBytes,
			Help: "NDJSON bytes held by the Chunker's open segment builders per kind.",
		}, []string{"kind"}),
		chunkCommitted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricChunkCommittedTotal,
			Help: "Committed segments per kind.",
		}, []string{"kind"}),
		chunkFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricChunkFailedTotal,
			Help: "Failed segment commits per kind and stage.",
		}, []string{"kind", "stage"}),
		chunkEntries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricChunkEntriesReadTotal,
			Help: "DurableBuffer entries read by the Chunker per kind.",
		}, []string{"kind"}),
		chunkAckLag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: MetricChunkAckLag,
			Help: "Buffer entries read by the Chunker but not acknowledged yet, per kind.",
		}, []string{"kind"}),

		hotRows: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricHotRowsInsertedTotal,
			Help: "Rows written to the relational hot tables per kind.",
		}, []string{"kind"}),
		hotInsertFail: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricHotInsertFailedTotal,
			Help: "Failed hot-table insert attempts per kind.",
		}, []string{"kind"}),
		hotPoison: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricHotPoisonEntriesTotal,
			Help: "Buffer entries with no decodable record, discarded per kind.",
		}, []string{"kind"}),
		hotEntries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricHotEntriesReadTotal,
			Help: "DurableBuffer entries read by the HotIndexer per kind.",
		}, []string{"kind"}),
		hotMissing: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: MetricHotMissingTables,
			Help: "Number of upcoming hot day tables that do not exist (DBA action needed).",
		}),

		compactionBacklog: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: MetricCompactionBacklog,
			Help: "Compaction groups that still had more than one segment after the last run.",
		}),
		compactionMerged: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricCompactionMergedTotal,
			Help: "Successful merge operations per kind and produced segment level (1 early, 2 final).",
		}, []string{"kind", "level"}),
		compactionSegIn: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricCompactionSegmentsInTotal,
			Help: "Source segments merged per kind and produced segment level (1 early, 2 final).",
		}, []string{"kind", "level"}),
		compactionFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricCompactionFailedTotal,
			Help: "Failed merge operations per kind and stage.",
		}, []string{"kind", "stage"}),
		compactionOrphans: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricCompactionOrphansDeletedTotal,
			Help: "Orphan segment objects deleted by the compactor's GC.",
		}),
		compactionStage: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    MetricCompactionStageSeconds,
			Help:    "Compaction merge time per stage (read, decode, encode, put, verify, manifest) and kind.",
			Buckets: durationBuckets,
		}, []string{"kind", "stage"}),
		compactionGets: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricCompactionGetTotal,
			Help: "Object-store range GETs performed by compaction merges per kind.",
		}, []string{"kind"}),

		// C1 (perf/c1-compactor): compaction pool gauges.
		compactionInflightBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: MetricCompactionInflightBytes,
			Help: "Uncompressed bytes reserved by the compaction merges running now.",
		}),
		compactionWorkersBusy: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: MetricCompactionWorkersBusy,
			Help: "Compaction merges running concurrently (worker pool).",
		}),

		// C2 (perf/c2-streaming): tiered compaction + streaming fallback.
		compactionEarlyMerged: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricCompactionEarlyMergedTotal,
			Help: "Early (open-hour) merges that produced a level-1 segment, per kind.",
		}, []string{"kind"}),
		compactionStreamFallbk: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricCompactionStreamFallbackTotal,
			Help: "Merges that detected an out-of-order source and fell back to the builder path, per kind.",
		}, []string{"kind"}),

		queryScannedBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricQueryScannedBytes,
			Help: "Compressed segment bytes read by queries per path.",
		}, []string{"path"}),
		queryScannedSegments: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricQueryScannedSegments,
			Help: "Segments whose blocks were read by queries per path.",
		}, []string{"path"}),
		queryDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    MetricQueryDurationSeconds,
			Help:    "Query latency per path and result.",
			Buckets: durationBuckets,
		}, []string{"path", "status"}),
		queryTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricQueryTotal,
			Help: "Queries per path and result.",
		}, []string{"path", "status"}),

		queryGateInflight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: MetricQueryGateInflight,
			Help: "Slots of the process-wide cold-read gate currently in use.",
		}),
		queryGateWaiting: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: MetricQueryGateWaiting,
			Help: "Cold reads queued for a process-wide gate slot.",
		}),
		queryGateWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    MetricQueryGateWaitSeconds,
			Help:    "Time a cold read waited for a process-wide gate slot.",
			Buckets: durationBuckets,
		}),
		queryGateRejected: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricQueryGateRejectedTotal,
			Help: "Cold reads rejected with a busy gate (HTTP 429 QUERY_BUSY) after query.queue_timeout.",
		}),

		bufferTrim: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricBufferTrimTotal,
			Help: "Successful buffer trim cycles (ack-floor trimming).",
		}),
		bufferTrimErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricBufferTrimErrorsTotal,
			Help: "Failed buffer trim cycles (Redis errors).",
		}),
		bufferHardDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricBufferHardTrimDroppedTotal,
			Help: "Entries removed by the buffer's emergency hard cap (buffer.max_len_approx).",
		}),
		bufferHardUnacked: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricBufferHardTrimUnackedDroppedTotal,
			Help: "Hard-cap removals of entries a consumer group had not acknowledged (data loss).",
		}),
		// R1 buffer payload compression (perf/buffer).
		bufferPayloadBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricBufferPayloadBytesTotal,
			Help: "DurableBuffer payload bytes per stage: raw (NDJSON produced by ingestion) and stored (bytes written to the stream).",
		}, []string{"stage"}),
		bufferCompress: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    MetricBufferCompressSeconds,
			Help:    "Wall time of one DurableBuffer payload compression.",
			Buckets: durationBuckets,
		}),
		bufferDecompressFails: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricBufferDecompressErrorsTotal,
			Help: "DurableBuffer entries whose compressed payload could not be decoded per codec (delivered undecoded to the poison path).",
		}, []string{"codec"}),
		coldSegmentErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricColdSegmentErrorTotal,
			Help: "Segments a cold query skipped because they could not be read, per reason.",
		}, []string{"reason"}),
		hotScanTruncated: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricHotScanTruncatedTotal,
			Help: "Hot keyword scans that stopped at the row budget, per day table.",
		}, []string{"table"}),
		hotSkipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricHotIndexerSkippedRowsTotal,
			Help: "Rows the hot indexer skipped because their day table stayed missing (replay with backfill-hot), per kind.",
		}, []string{"kind"}),
		deadLetter: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricDeadLetterTotal,
			Help: "Buffer entries whose payload was quarantined in the dead-letter store, per stage and reason.",
		}, []string{"stage", "reason"}),

		// F1 footer load path (perf/footer).
		footerLoad: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    MetricFooterLoadSeconds,
			Help:    "Wall time of one footer load (glseg.ReadFooter).",
			Buckets: durationBuckets,
		}),
		footerGets: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    MetricFooterGetCount,
			Help:    "Range GETs issued by one footer load (1 with a footer_len hint, up to 3 without).",
			Buckets: []float64{1, 2, 3, 4},
		}),
		footerShared: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricFooterSingleflightSharedTotal,
			Help: "Footer loads that more than one caller waited for (singleflight).",
		}),
		footerNegativeHits: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricFooterNegativeHitsTotal,
			Help: "Footer reads answered from the negative cache instead of the object store.",
		}),

		// Q1 cold block-read pipeline (perf/q1-pipeline).
		coldBlocksCancelled: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricColdBlocksCancelledTotal,
			Help: "Block reads a cold query cancelled or skipped by the page cut-off (early cancel of the block pipeline).",
		}),
		coldPipelineWindow: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    MetricColdPipelineWindow,
			Help:    "Final window (in-flight block GET units) of the cold block-read pipeline per query.",
			Buckets: []float64{1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64},
		}),
		coldHedged: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricColdHedgedTotal,
			Help: "Hedged cold block GETs per outcome (won: the duplicate produced the result, lost: the original won).",
		}, []string{"outcome"}),

		// F2 (perf/f2-footer-tier): layered footer cache, prewarm and disk L2.
		footerCacheHits: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricFooterCacheHitsTotal,
			Help: "Footer cache hits per tier (summary: metadata/block table/segment trace bloom, index: token and block blooms).",
		}, []string{"tier"}),
		footerCacheMisses: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: MetricFooterCacheMissesTotal,
			Help: "Footer cache misses per tier.",
		}, []string{"tier"}),
		footerIndexLazyLoads: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricFooterIndexLazyLoadsTotal,
			Help: "Index-tier blooms fetched with one ranged GET after the footer was cached summary-only.",
		}),
		footerPrewarmLoaded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricFooterPrewarmLoadedTotal,
			Help: "Footer summaries the background prewarmer read from the object store (cache hits excluded).",
		}),
		footerPrewarmErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricFooterPrewarmErrorsTotal,
			Help: "Failed footer prewarm passes and loads.",
		}),
		footerPrewarmLag: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: MetricFooterPrewarmLagSeconds,
			Help: "How far the prewarmed manifest head is behind the clock, in seconds.",
		}),
		footerDiskHits: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricFooterDiskHitsTotal,
			Help: "Footers served from the optional on-disk L2.",
		}),
		footerDiskMisses: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricFooterDiskMissesTotal,
			Help: "On-disk L2 lookups that found no usable file.",
		}),
		footerDiskErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: MetricFooterDiskErrorsTotal,
			Help: "On-disk L2 failures (read, write, corrupt file); they never fail a query.",
		})}
	for _, c := range []prometheus.Collector{
		m.chunkCommit, m.chunkOpenBytes, m.chunkCommitted, m.chunkFailed, m.chunkEntries, m.chunkAckLag,
		m.hotRows, m.hotInsertFail, m.hotPoison, m.hotEntries, m.hotMissing,
		m.compactionBacklog, m.compactionMerged, m.compactionSegIn, m.compactionFailed, m.compactionOrphans,
		m.compactionStage, m.compactionGets,
		m.queryScannedBytes, m.queryScannedSegments, m.queryDuration, m.queryTotal,
		m.queryGateInflight, m.queryGateWaiting, m.queryGateWait, m.queryGateRejected,
		m.bufferTrim, m.bufferTrimErrors, m.bufferHardDropped, m.bufferHardUnacked,
		m.bufferPayloadBytes, m.bufferCompress, m.bufferDecompressFails,
		m.coldSegmentErrors, m.hotScanTruncated, m.hotSkipped, m.deadLetter,
		m.footerLoad, m.footerGets, m.footerShared, m.footerNegativeHits,
		m.coldBlocksCancelled, m.coldPipelineWindow, m.coldHedged,
		// F2 (perf/f2-footer-tier).
		m.footerCacheHits, m.footerCacheMisses, m.footerIndexLazyLoads,
		m.footerPrewarmLoaded, m.footerPrewarmErrors, m.footerPrewarmLag,
		m.footerDiskHits, m.footerDiskMisses, m.footerDiskErrors,
	} {
		if err := reg.Register(c); err != nil {
			return nil, err
		}
	}
	// C1 (perf/c1-compactor): compaction pool gauges.
	for _, c := range []prometheus.Collector{m.compactionInflightBytes, m.compactionWorkersBusy} {
		if err := reg.Register(c); err != nil {
			return nil, err
		}
	}
	// C2 (perf/c2-streaming): tiered compaction counters.
	for _, c := range []prometheus.Collector{m.compactionEarlyMerged, m.compactionStreamFallbk} {
		if err := reg.Register(c); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// errNilRegistry is returned by NewMetrics when no registry is given.
var errNilRegistry = errString("obs: nil registry")

// errString is a tiny error type so obs does not need fmt for one error.
type errString string

func (e errString) Error() string { return string(e) }

// kindName maps a buffer kind to its metric label.
func kindName(k buffer.Kind) string {
	if k == buffer.KindSpan {
		return "span"
	}
	return "log"
}

// segmentKindName maps a segment kind to its metric label.
func segmentKindName(k logdomain.SegmentKind) string {
	if k == logdomain.SegmentSpan {
		return "span"
	}
	return "log"
}

// SetHotMissingTables updates golog_hot_missing_tables.
func (m *Metrics) SetHotMissingTables(n int) {
	if m == nil || m.hotMissing == nil {
		return
	}
	m.hotMissing.Set(float64(n))
}

// SetCompactionBacklog updates golog_compaction_backlog.
func (m *Metrics) SetCompactionBacklog(n int) {
	if m == nil || m.compactionBacklog == nil {
		return
	}
	if n < 0 {
		n = 0
	}
	m.compactionBacklog.Set(float64(n))
}

// ObserveQuery records one finished query of any path ("hot", "cold", "mixed",
// "trace").
func (m *Metrics) ObserveQuery(path string, stats kernel.ScanStats, elapsed time.Duration, err error) {
	if m == nil {
		return
	}
	status := "ok"
	switch {
	case err != nil && stats.Truncated:
		status = "truncated"
	case err != nil:
		status = "error"
	case stats.Truncated:
		status = "truncated"
	}
	m.queryScannedBytes.WithLabelValues(path).Add(float64(stats.ScannedBytes))
	m.queryScannedSegments.WithLabelValues(path).Add(float64(stats.ScannedSegments))
	m.queryDuration.WithLabelValues(path, status).Observe(elapsed.Seconds())
	m.queryTotal.WithLabelValues(path, status).Inc()
}

// ---- chunker.Metrics ------------------------------------------------------

// ChunkerMetrics adapts *Metrics to logging/application/chunker.Metrics.
type ChunkerMetrics struct{ m *Metrics }

// Chunker returns the Chunker metrics adapter.
func (m *Metrics) Chunker() *ChunkerMetrics { return &ChunkerMetrics{m: m} }

// EntriesRead implements chunker.Metrics.
func (c *ChunkerMetrics) EntriesRead(kind buffer.Kind, entries, records, malformed int) {
	if c == nil || c.m == nil {
		return
	}
	c.m.chunkEntries.WithLabelValues(kindName(kind)).Add(float64(entries))
}

// SegmentCommitted implements chunker.Metrics.
func (c *ChunkerMetrics) SegmentCommitted(kind logdomain.SegmentKind, rows, rawBytes, storedBytes int64, duration time.Duration) {
	if c == nil || c.m == nil {
		return
	}
	label := segmentKindName(kind)
	c.m.chunkCommit.WithLabelValues(label).Observe(duration.Seconds())
	c.m.chunkCommitted.WithLabelValues(label).Inc()
}

// SegmentFailed implements chunker.Metrics.
func (c *ChunkerMetrics) SegmentFailed(kind logdomain.SegmentKind, stage string) {
	if c == nil || c.m == nil {
		return
	}
	c.m.chunkFailed.WithLabelValues(segmentKindName(kind), stage).Inc()
}

// OpenBytes implements chunker.Metrics.
func (c *ChunkerMetrics) OpenBytes(kind logdomain.SegmentKind, bytes int64) {
	if c == nil || c.m == nil {
		return
	}
	c.m.chunkOpenBytes.WithLabelValues(segmentKindName(kind)).Set(float64(bytes))
}

// AckLag implements chunker.Metrics.
func (c *ChunkerMetrics) AckLag(kind buffer.Kind, entries int) {
	if c == nil || c.m == nil {
		return
	}
	c.m.chunkAckLag.WithLabelValues(kindName(kind)).Set(float64(entries))
}

// DeadLettered implements chunker.DeadLetterMetrics: a buffer entry whose raw
// payload was quarantined in the dead-letter store (R1-016).
func (c *ChunkerMetrics) DeadLettered(kind logdomain.SegmentKind, reason string, bytes int64) {
	if c == nil || c.m == nil {
		return
	}
	c.m.ObserveDeadLetter(dlq.StageChunker, reason)
}

// ---- indexer.Metrics ------------------------------------------------------

// IndexerMetrics adapts *Metrics to logging/application/indexer.Metrics.
type IndexerMetrics struct{ m *Metrics }

// Indexer returns the HotIndexer metrics adapter.
func (m *Metrics) Indexer() *IndexerMetrics { return &IndexerMetrics{m: m} }

// EntriesRead implements indexer.Metrics.
func (i *IndexerMetrics) EntriesRead(kind buffer.Kind, entries, records, malformed int) {
	if i == nil || i.m == nil {
		return
	}
	i.m.hotEntries.WithLabelValues(kindName(kind)).Add(float64(entries))
}

// RowsInserted implements indexer.Metrics.
func (i *IndexerMetrics) RowsInserted(kind buffer.Kind, rows int) {
	if i == nil || i.m == nil {
		return
	}
	i.m.hotRows.WithLabelValues(kindName(kind)).Add(float64(rows))
}

// InsertFailed implements indexer.Metrics.
func (i *IndexerMetrics) InsertFailed(kind buffer.Kind) {
	if i == nil || i.m == nil {
		return
	}
	i.m.hotInsertFail.WithLabelValues(kindName(kind)).Inc()
}

// PoisonEntry implements indexer.Metrics.
func (i *IndexerMetrics) PoisonEntry(kind buffer.Kind) {
	if i == nil || i.m == nil {
		return
	}
	i.m.hotPoison.WithLabelValues(kindName(kind)).Inc()
}

// DeadLettered implements indexer.DeadLetterReporter: a buffer entry whose raw
// payload was quarantined in the dead-letter store (R1-016).
func (i *IndexerMetrics) DeadLettered(kind buffer.Kind, reason string, bytes int64) {
	if i == nil || i.m == nil {
		return
	}
	i.m.ObserveDeadLetter(dlq.StageIndexer, reason)
}

// ---- compactor.Metrics ----------------------------------------------------

// CompactorMetrics adapts *Metrics to logging/application/compactor.Metrics.
type CompactorMetrics struct{ m *Metrics }

// Compactor returns the Compactor metrics adapter.
func (m *Metrics) Compactor() *CompactorMetrics { return &CompactorMetrics{m: m} }

// GroupMerged implements compactor.Metrics. level is the level of the produced
// segment (1 early/open-hour merge, 2 final merge; C2).
func (c *CompactorMetrics) GroupMerged(kind logdomain.SegmentKind, level, sources int, rows, rawBytes, storedBytes int64, elapsed time.Duration) {
	if c == nil || c.m == nil {
		return
	}
	label := segmentKindName(kind)
	lvl := segmentLevelName(level)
	c.m.compactionMerged.WithLabelValues(label, lvl).Inc()
	c.m.compactionSegIn.WithLabelValues(label, lvl).Add(float64(sources))
	// C2 (perf/c2-streaming): the early (open-hour) merges get their own counter.
	if level == 1 && c.m.compactionEarlyMerged != nil {
		c.m.compactionEarlyMerged.WithLabelValues(label).Inc()
	}
}

// segmentLevelName renders the level label of a produced segment (C2): 0 fresh
// (not produced by a merge), 1 early/open-hour merge, 2 final merge.
func segmentLevelName(level int) string {
	switch level {
	case 1:
		return "1"
	case 2:
		return "2"
	default:
		return "0"
	}
}

// StreamFallback implements compactor.Metrics (C2, perf/c2-streaming).
func (c *CompactorMetrics) StreamFallback(kind logdomain.SegmentKind) {
	if c == nil || c.m == nil || c.m.compactionStreamFallbk == nil {
		return
	}
	c.m.compactionStreamFallbk.WithLabelValues(segmentKindName(kind)).Inc()
}

// GroupFailed implements compactor.Metrics.
func (c *CompactorMetrics) GroupFailed(kind logdomain.SegmentKind, stage string) {
	if c == nil || c.m == nil {
		return
	}
	c.m.compactionFailed.WithLabelValues(segmentKindName(kind), stage).Inc()
}

// OrphansCollected implements compactor.Metrics.
func (c *CompactorMetrics) OrphansCollected(scanned, deleted int) {
	if c == nil || c.m == nil {
		return
	}
	if deleted > 0 {
		c.m.compactionOrphans.Add(float64(deleted))
	}
}

// StageDone implements compactor.Metrics.
func (c *CompactorMetrics) StageDone(kind logdomain.SegmentKind, stage string, elapsed time.Duration) {
	if c == nil || c.m == nil {
		return
	}
	c.m.compactionStage.WithLabelValues(segmentKindName(kind), stage).Observe(elapsed.Seconds())
}

// GetsDone implements compactor.Metrics.
func (c *CompactorMetrics) GetsDone(kind logdomain.SegmentKind, gets int64) {
	if c == nil || c.m == nil {
		return
	}
	if gets > 0 {
		c.m.compactionGets.WithLabelValues(segmentKindName(kind)).Add(float64(gets))
	}
}

// InflightBytes implements compactor.Metrics (C1, perf/c1-compactor).
func (c *CompactorMetrics) InflightBytes(n int64) {
	if c == nil || c.m == nil || c.m.compactionInflightBytes == nil {
		return
	}
	if n < 0 {
		n = 0
	}
	c.m.compactionInflightBytes.Set(float64(n))
}

// WorkersBusy implements compactor.Metrics (C1, perf/c1-compactor).
func (c *CompactorMetrics) WorkersBusy(n int) {
	if c == nil || c.m == nil || c.m.compactionWorkersBusy == nil {
		return
	}
	if n < 0 {
		n = 0
	}
	c.m.compactionWorkersBusy.Set(float64(n))
}

// ---- cold readers ---------------------------------------------------------

// ColdLogMetrics adapts *Metrics to logging/application/cold.Metrics.
type ColdLogMetrics struct{ m *Metrics }

// ColdLogs returns the cold log reader metrics adapter.
func (m *Metrics) ColdLogs() *ColdLogMetrics { return &ColdLogMetrics{m: m} }

// QueryFinished implements cold.Metrics.
func (c *ColdLogMetrics) QueryFinished(op string, stats kernel.ScanStats, elapsed time.Duration, err error) {
	if c == nil || c.m == nil {
		return
	}
	c.m.ObserveQuery("cold", stats, elapsed, err)
}

// SegmentError reports a segment the cold log reader had to skip (R1-009); it
// is the hook passed as cold.Config.OnSegmentError.
func (c *ColdLogMetrics) SegmentError(reason string) {
	if c == nil || c.m == nil {
		return
	}
	c.m.ObserveColdSegmentError(reason)
}

// ColdSpanMetrics adapts *Metrics to tracing/infrastructure/cold.Metrics.
type ColdSpanMetrics struct{ m *Metrics }

// ColdSpans returns the cold span reader metrics adapter.
func (m *Metrics) ColdSpans() *ColdSpanMetrics { return &ColdSpanMetrics{m: m} }

// TraceFinished implements tracing/infrastructure/cold.Metrics.
func (c *ColdSpanMetrics) TraceFinished(stats kernel.ScanStats, elapsed time.Duration, err error) {
	if c == nil || c.m == nil {
		return
	}
	c.m.ObserveQuery("trace", stats, elapsed, err)
}

// SegmentError reports a segment the cold span reader had to skip (R1-009); it
// is the hook passed as the cold span reader's OnSegmentError.
func (c *ColdSpanMetrics) SegmentError(reason string) {
	if c == nil || c.m == nil {
		return
	}
	c.m.ObserveColdSegmentError(reason)
}

// QueryGateMetrics adapts *Metrics to segread.GateObserver: the process-wide cold
// read gate reports its in-flight slots, its waiters, the wait time and the busy
// rejections (docs/perf-design.md §3 Q2, golog_query_gate_*).
type QueryGateMetrics struct{ m *Metrics }

// QueryGate returns the cold-read gate metrics adapter.
func (m *Metrics) QueryGate() *QueryGateMetrics { return &QueryGateMetrics{m: m} }

// OnWait implements segread.GateObserver.
func (g *QueryGateMetrics) OnWait(d time.Duration) {
	if g == nil || g.m == nil || g.m.queryGateWait == nil || d < 0 {
		return
	}
	g.m.queryGateWait.Observe(d.Seconds())
}

// OnRejected implements segread.GateObserver.
func (g *QueryGateMetrics) OnRejected() {
	if g == nil || g.m == nil || g.m.queryGateRejected == nil {
		return
	}
	g.m.queryGateRejected.Inc()
}

// OnInflight implements segread.GateObserver.
func (g *QueryGateMetrics) OnInflight(n int) {
	if g == nil || g.m == nil || g.m.queryGateInflight == nil {
		return
	}
	g.m.queryGateInflight.Set(float64(n))
}

// OnWaiting implements segread.GateWaitingObserver.
func (g *QueryGateMetrics) OnWaiting(n int) {
	if g == nil || g.m == nil || g.m.queryGateWaiting == nil {
		return
	}
	g.m.queryGateWaiting.Set(float64(n))
}

// ---- dead letters, skipped segments, truncated scans ---------------------

// ObserveDeadLetter counts one quarantined payload (stage is dlq.StageChunker or
// dlq.StageIndexer, reason the caller's quarantine label).
func (m *Metrics) ObserveDeadLetter(stage, reason string) {
	if m == nil || m.deadLetter == nil {
		return
	}
	if stage == "" {
		stage = "unknown"
	}
	if reason == "" {
		reason = "unknown"
	}
	m.deadLetter.WithLabelValues(stage, reason).Inc()
}

// ObserveColdSegmentError counts one segment a cold query had to skip, per
// segread reason label.
func (m *Metrics) ObserveColdSegmentError(reason string) {
	if m == nil || m.coldSegmentErrors == nil {
		return
	}
	if reason == "" {
		reason = "read"
	}
	m.coldSegmentErrors.WithLabelValues(reason).Inc()
}

// ObserveHotScanTruncated counts one hot keyword scan that stopped at the row
// budget of query.max_keyword_scan_rows.
func (m *Metrics) ObserveHotScanTruncated(table string) {
	if m == nil || m.hotScanTruncated == nil {
		return
	}
	if table == "" {
		table = "unknown"
	}
	m.hotScanTruncated.WithLabelValues(table).Inc()
}

// ObserveHotIndexerSkipped counts rows skipped by the hot indexer (K-01).
func (m *Metrics) ObserveHotIndexerSkipped(kind string, rows int) {
	if m == nil || m.hotSkipped == nil || rows <= 0 {
		return
	}
	m.hotSkipped.WithLabelValues(kind).Add(float64(rows))
}

// ---- buffer trimmer -------------------------------------------------------

// BufferTrimmerMetrics adapts *Metrics to buffer.TrimMetrics.
type BufferTrimmerMetrics struct{ m *Metrics }

// BufferTrimmer returns the adapter the buffer Trimmer reports to.
func (m *Metrics) BufferTrimmer() *BufferTrimmerMetrics { return &BufferTrimmerMetrics{m: m} }

// Trimmed implements buffer.TrimMetrics.
func (b *BufferTrimmerMetrics) Trimmed() {
	if b == nil || b.m == nil {
		return
	}
	b.m.bufferTrim.Inc()
}

// TrimFailed implements buffer.TrimMetrics.
func (b *BufferTrimmerMetrics) TrimFailed() {
	if b == nil || b.m == nil {
		return
	}
	b.m.bufferTrimErrors.Inc()
}

// HardTrimmed implements buffer.TrimMetrics. Non-positive counts are ignored:
// a prometheus counter panics on a negative Add and the trimmer runs in a
// background goroutine without a recover (CR-04).
func (b *BufferTrimmerMetrics) HardTrimmed(dropped, unacked int64) {
	if b == nil || b.m == nil {
		return
	}
	if dropped > 0 {
		b.m.bufferHardDropped.Add(float64(dropped))
	}
	if unacked > 0 {
		b.m.bufferHardUnacked.Add(float64(unacked))
	}
}

// ---- buffer payload compression -----------------------------------------

// BufferPayloadMetrics adapts *Metrics to buffer.PayloadMetrics (R1 payload
// compression, docs/perf-design.md §5).
type BufferPayloadMetrics struct{ m *Metrics }

// BufferPayload returns the adapter the Redis buffer reports to.
func (m *Metrics) BufferPayload() *BufferPayloadMetrics {
	return &BufferPayloadMetrics{m: m}
}

// PayloadBytes implements buffer.PayloadMetrics.
func (b *BufferPayloadMetrics) PayloadBytes(stage string, n int) {
	if b == nil || b.m == nil || n <= 0 {
		return
	}
	b.m.bufferPayloadBytes.WithLabelValues(stage).Add(float64(n))
}

// Compressed implements buffer.PayloadMetrics.
func (b *BufferPayloadMetrics) Compressed(d time.Duration) {
	if b == nil || b.m == nil {
		return
	}
	b.m.bufferCompress.Observe(d.Seconds())
}

// DecompressFailed implements buffer.PayloadMetrics.
func (b *BufferPayloadMetrics) DecompressFailed(codec string) {
	if b == nil || b.m == nil {
		return
	}
	if codec == "" {
		codec = "unknown"
	}
	b.m.bufferDecompressFails.WithLabelValues(codec).Inc()
}

// ---- buffer gauges --------------------------------------------------------

// bufferGauges is a prometheus.Collector that exposes the last buffer.Stats
// sample. Sampling is separated from collection so a slow Redis never blocks
// /metrics.
type bufferGauges struct {
	lenDesc     *prometheus.Desc
	pendingDesc *prometheus.Desc
	lagDesc     *prometheus.Desc
	usedDesc    *prometheus.Desc

	mu    sync.RWMutex
	stats buffer.Stats
	ok    bool
}

// newBufferGauges returns the collector.
func newBufferGauges() *bufferGauges {
	return &bufferGauges{
		lenDesc: prometheus.NewDesc(MetricBufferLen,
			"Entries currently stored in one DurableBuffer partition stream (stream=buf|hot).",
			[]string{"partition", "stream"}, nil),
		pendingDesc: prometheus.NewDesc(MetricBufferPending,
			"Delivered-but-unacknowledged DurableBuffer entries per consumer group and stream.",
			[]string{"group", "stream"}, nil),
		lagDesc: prometheus.NewDesc(MetricBufferLag,
			"Entries not yet delivered to a consumer group per partition and stream (-1 unknown).",
			[]string{"group", "partition", "stream"}, nil),
		usedDesc: prometheus.NewDesc(MetricBufferUsedMemoryBytes,
			"Redis used memory in bytes (buffer capacity signal).", nil, nil),
	}
}

// Describe implements prometheus.Collector.
func (g *bufferGauges) Describe(ch chan<- *prometheus.Desc) {
	ch <- g.lenDesc
	ch <- g.pendingDesc
	ch <- g.lagDesc
	ch <- g.usedDesc
}

// Collect implements prometheus.Collector.
func (g *bufferGauges) Collect(ch chan<- prometheus.Metric) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if !g.ok {
		return
	}
	for _, p := range g.stats.Partitions {
		for _, ss := range streamsOf(p) {
			ch <- prometheus.MustNewConstMetric(g.lenDesc, prometheus.GaugeValue,
				float64(ss.Len), itoa(p.Partition), ss.Stream)
			for group, st := range ss.Groups {
				ch <- prometheus.MustNewConstMetric(g.lagDesc, prometheus.GaugeValue,
					float64(st.Lag), group, itoa(p.Partition), ss.Stream)
			}
		}
	}
	// Pending is summed over partitions per (group, stream): the operational
	// question is "how far behind is the chunker/indexer as a whole".
	type groupStream struct{ group, stream string }
	perGroup := make(map[groupStream]int64)
	for _, p := range g.stats.Partitions {
		for _, ss := range streamsOf(p) {
			for group, st := range ss.Groups {
				perGroup[groupStream{group: group, stream: ss.Stream}] += st.Pending
			}
		}
	}
	for key, pending := range perGroup {
		ch <- prometheus.MustNewConstMetric(g.pendingDesc, prometheus.GaugeValue, float64(pending), key.group, key.stream)
	}
	ch <- prometheus.MustNewConstMetric(g.usedDesc, prometheus.GaugeValue, float64(g.stats.UsedMemoryBytes))
}

// streamsOf returns the per-stream stats of a partition. A Buffer implementation
// that does not report Streams (an older fake) is reported as the full stream, so
// the label set stays complete.
func streamsOf(p buffer.PartitionStats) []buffer.StreamStats {
	if len(p.Streams) == 0 {
		return []buffer.StreamStats{{Stream: buffer.StreamBuf, Len: p.Len, Groups: p.Groups}}
	}
	out := make([]buffer.StreamStats, 0, len(p.Streams))
	// Stable order (buf before hot) so scrapes are comparable.
	for _, name := range []string{buffer.StreamBuf, buffer.StreamHot} {
		if ss, ok := p.Streams[name]; ok {
			out = append(out, ss)
		}
	}
	return out
}

// Set replaces the snapshot.
func (g *bufferGauges) Set(st buffer.Stats) {
	g.mu.Lock()
	g.stats = st
	g.ok = true
	g.mu.Unlock()
}

// itoa renders a small non-negative int without importing strconv at the call
// sites.
func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	neg := v < 0
	if neg {
		v = -v
	}
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// StartBufferSampler registers the buffer gauges on reg and samples buf every
// interval (DefaultBufferSampleInterval when <= 0). The first sample is taken
// synchronously so /metrics is meaningful immediately. It returns a stop
// function; sampling errors are logged at debug level and keep the last values.
func StartBufferSampler(ctx context.Context, reg *Registry, buf buffer.Buffer, interval time.Duration, logger *slog.Logger) (func(), error) {
	if buf == nil {
		return nil, errString("obs: nil buffer")
	}
	if interval <= 0 {
		interval = DefaultBufferSampleInterval
	}
	if logger == nil {
		logger = slog.Default()
	}
	gauges := newBufferGauges()
	if reg != nil {
		if err := reg.Register(gauges); err != nil {
			return nil, err
		}
	}
	sample := func() {
		if err := ctx.Err(); err != nil {
			return
		}
		stats, err := buf.Stats(ctx)
		if err != nil {
			logger.Debug("obs: buffer stats sampling failed", "err", err.Error())
			return
		}
		gauges.Set(stats)
	}
	sample()

	samplerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-samplerCtx.Done():
				return
			case <-t.C:
				sample()
			}
		}
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
	return stop, nil
}

// ---- F1 footer load path ------------------------------------------------

// FooterObserver adapts *Metrics to the footer cache's observer interface
// (segread.Observer, matched structurally so obs does not import segread).
type FooterObserver struct{ m *Metrics }

// Footers returns the observer of the footer load path. Wire it with
// segread.FooterCache.SetObserver.
func (m *Metrics) Footers() *FooterObserver { return &FooterObserver{m: m} }

// OnLoad observes one underlying footer load: gets range GETs, nbytes requested
// bytes, elapsed wall time and shared=true when the load was joined by another
// caller (singleflight).
func (f *FooterObserver) OnLoad(gets int, nbytes int64, elapsed time.Duration, shared bool) {
	if f == nil || f.m == nil {
		return
	}
	if f.m.footerLoad != nil {
		f.m.footerLoad.Observe(elapsed.Seconds())
	}
	if f.m.footerGets != nil {
		f.m.footerGets.Observe(float64(gets))
	}
	if shared && f.m.footerShared != nil {
		f.m.footerShared.Inc()
	}
}

// OnNegativeHit observes one footer read answered from the negative cache.
func (f *FooterObserver) OnNegativeHit() {
	if f == nil || f.m == nil || f.m.footerNegativeHits == nil {
		return
	}
	f.m.footerNegativeHits.Inc()
}

// ---- Q1 cold block-read pipeline -----------------------------------------

// ColdPipelineMetrics adapts *Metrics to segread.PipelineObserver (matched
// structurally so obs does not import segread): the ordered block pipeline of the
// cold log/span readers reports the blocks its early cancel avoided, its final
// window and the hedged GETs (docs/perf-design.md §3 Q1).
type ColdPipelineMetrics struct{ m *Metrics }

// ColdPipeline returns the block-pipeline observer of the cold readers.
func (m *Metrics) ColdPipeline() *ColdPipelineMetrics { return &ColdPipelineMetrics{m: m} }

// OnPipelineCancelled implements segread.PipelineObserver.
func (c *ColdPipelineMetrics) OnPipelineCancelled(blocks int) {
	if c == nil || c.m == nil || c.m.coldBlocksCancelled == nil || blocks <= 0 {
		return
	}
	c.m.coldBlocksCancelled.Add(float64(blocks))
}

// OnPipelineWindow implements segread.PipelineObserver.
func (c *ColdPipelineMetrics) OnPipelineWindow(n int) {
	if c == nil || c.m == nil || c.m.coldPipelineWindow == nil || n <= 0 {
		return
	}
	c.m.coldPipelineWindow.Observe(float64(n))
}

// OnHedge implements segread.PipelineObserver.
func (c *ColdPipelineMetrics) OnHedge(outcome string) {
	if c == nil || c.m == nil || c.m.coldHedged == nil {
		return
	}
	if outcome == "" {
		outcome = "lost"
	}
	c.m.coldHedged.WithLabelValues(outcome).Inc()
}

// ---- F2 layered footer cache (perf/f2-footer-tier) -----------------------

// footerTier normalises a tier label to the two documented values.
func footerTier(tier string) string {
	if tier == "index" {
		return "index"
	}
	return "summary"
}

// FooterTierObserver adapts *Metrics to segread.TierObserver (matched
// structurally so obs does not import segread): the tier-qualified footer cache
// hits/misses and the lazy index-tier loads (docs/perf-design.md §2 F2).
type FooterTierObserver struct{ m *Metrics }

// FooterTiers returns the tier-qualified footer cache observer. Wire it with
// segread.FooterCache.SetTierObserver.
func (m *Metrics) FooterTiers() *FooterTierObserver { return &FooterTierObserver{m: m} }

// OnTierHit implements segread.TierObserver.
func (f *FooterTierObserver) OnTierHit(tier string) {
	if f == nil || f.m == nil || f.m.footerCacheHits == nil {
		return
	}
	f.m.footerCacheHits.WithLabelValues(footerTier(tier)).Inc()
}

// OnTierMiss implements segread.TierObserver.
func (f *FooterTierObserver) OnTierMiss(tier string) {
	if f == nil || f.m == nil || f.m.footerCacheMisses == nil {
		return
	}
	f.m.footerCacheMisses.WithLabelValues(footerTier(tier)).Inc()
}

// OnIndexLazyLoad implements segread.TierObserver.
func (f *FooterTierObserver) OnIndexLazyLoad() {
	if f == nil || f.m == nil || f.m.footerIndexLazyLoads == nil {
		return
	}
	f.m.footerIndexLazyLoads.Inc()
}

// FooterDiskObserver adapts *Metrics to segread.DiskObserver (the optional
// on-disk L2).
type FooterDiskObserver struct{ m *Metrics }

// FooterDisk returns the disk L2 observer. Wire it with
// segread.OpenDiskCache(DiskCacheConfig{Observer: ...}).
func (m *Metrics) FooterDisk() *FooterDiskObserver { return &FooterDiskObserver{m: m} }

// OnDiskHit implements segread.DiskObserver.
func (f *FooterDiskObserver) OnDiskHit() {
	if f == nil || f.m == nil || f.m.footerDiskHits == nil {
		return
	}
	f.m.footerDiskHits.Inc()
}

// OnDiskMiss implements segread.DiskObserver.
func (f *FooterDiskObserver) OnDiskMiss() {
	if f == nil || f.m == nil || f.m.footerDiskMisses == nil {
		return
	}
	f.m.footerDiskMisses.Inc()
}

// OnDiskError implements segread.DiskObserver.
func (f *FooterDiskObserver) OnDiskError() {
	if f == nil || f.m == nil || f.m.footerDiskErrors == nil {
		return
	}
	f.m.footerDiskErrors.Inc()
}

// FooterPrewarmObserver adapts *Metrics to cold.PrewarmObserver (matched
// structurally so obs does not import the cold package): the background footer
// prewarmer's counters and lag (docs/perf-design.md §2 F2).
type FooterPrewarmObserver struct{ m *Metrics }

// FooterPrewarm returns the prewarmer observer. Wire it with
// cold.PrewarmConfig{Observer: ...}.
func (m *Metrics) FooterPrewarm() *FooterPrewarmObserver { return &FooterPrewarmObserver{m: m} }

// OnPrewarmLoaded implements cold.PrewarmObserver.
func (f *FooterPrewarmObserver) OnPrewarmLoaded(n int) {
	if f == nil || f.m == nil || f.m.footerPrewarmLoaded == nil || n <= 0 {
		return
	}
	f.m.footerPrewarmLoaded.Add(float64(n))
}

// OnPrewarmError implements cold.PrewarmObserver.
func (f *FooterPrewarmObserver) OnPrewarmError() {
	if f == nil || f.m == nil || f.m.footerPrewarmErrors == nil {
		return
	}
	f.m.footerPrewarmErrors.Inc()
}

// OnPrewarmLag implements cold.PrewarmObserver.
func (f *FooterPrewarmObserver) OnPrewarmLag(d time.Duration) {
	if f == nil || f.m == nil || f.m.footerPrewarmLag == nil {
		return
	}
	secs := d.Seconds()
	if secs < 0 {
		secs = 0
	}
	f.m.footerPrewarmLag.Set(secs)
}

// footerCacheGaugeCollector publishes the per-tier size gauges at scrape time, so
// the cache does not have to push a gauge on every eviction.
type footerCacheGaugeCollector struct {
	sample  func(tier string) (bytes int64, entries int)
	bytes   *prometheus.Desc
	entries *prometheus.Desc
}

// NewFooterCacheGauges returns the tier-qualified cache gauges
// (golog_footer_cache_bytes{tier}, golog_footer_cache_entries{tier}). sample is
// read on every scrape; register the collector on the process registry.
func NewFooterCacheGauges(sample func(tier string) (bytes int64, entries int)) prometheus.Collector {
	return &footerCacheGaugeCollector{
		sample: sample,
		bytes: prometheus.NewDesc(MetricFooterCacheBytes,
			"Estimated heap held by one footer cache tier.", []string{"tier"}, nil),
		entries: prometheus.NewDesc(MetricFooterCacheEntries,
			"Number of entries in one footer cache tier.", []string{"tier"}, nil),
	}
}

// Describe implements prometheus.Collector.
func (c *footerCacheGaugeCollector) Describe(ch chan<- *prometheus.Desc) {
	if c == nil {
		return
	}
	ch <- c.bytes
	ch <- c.entries
}

// Collect implements prometheus.Collector. A nil collector is a no-op.
func (c *footerCacheGaugeCollector) Collect(ch chan<- prometheus.Metric) {
	if c == nil {
		return
	}
	for _, tier := range FooterCacheTiers {
		var bytes int64
		var entries int
		if c.sample != nil {
			bytes, entries = c.sample(tier)
		}
		ch <- prometheus.MustNewConstMetric(c.bytes, prometheus.GaugeValue, float64(bytes), tier)
		ch <- prometheus.MustNewConstMetric(c.entries, prometheus.GaugeValue, float64(entries), tier)
	}
}
