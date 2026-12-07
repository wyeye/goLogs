// Package cold implements the cold log path of the Logging context: it searches
// the immutable glseg segments stored in S3 and performs point lookups by record
// id (docs/api.md §2, §3.1, §3.3; docs/architecture.md §4 "SearchPlanner";
// docs/glseg.md).
//
// A search runs in four stages:
//
//  1. manifest pruning: committed segments of the queried services whose event
//     time overlaps the window (docs/storage.md §3.2), plus a scan-budget
//     pre-check;
//  2. footer pruning: the footer of every candidate is read (concurrently,
//     cached) and the trace Bloom, the token Bloom and the block time ranges
//     discard segments and blocks (docs/glseg.md §5);
//  3. planning: the surviving segments are grouped by time overlap so the
//     groups can be merged independently, newest first for OrderDesc;
//  4. block reads: selected blocks are read with bounded concurrency,
//     CRC-checked and decoded, the exact filters of the query are applied and
//     the rows are merged into pages, stopping as soon as the page (plus the
//     "there is more" marker) is full (docs/architecture.md §4).
//
// Records duplicated by crash replays are collapsed by record id while merging
// (docs/glseg.md §7, docs/decisions.md D-05).
package cold

import (
	"errors"
	"log/slog"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const (
	// DefaultConcurrency is the default number of in-flight footer and block
	// range reads of one query (docs/storage.md §5).
	DefaultConcurrency = 32
	// DefaultFooterCacheSize is the default number of cached segment footers.
	DefaultFooterCacheSize = segread.DefaultFooterCacheSize
	// maxFooterReadsPerBudgetSegment bounds the speculative footer reads of a
	// query whose pruning needs footers: at most this many footers per segment of
	// budget.MaxSegments.
	maxFooterReadsPerBudgetSegment = 4
	// lookupPastWindowUS widens a point lookup before tsUS so that segments whose
	// receive hour is up to ~24h after the record's event time (ts_past_skew,
	// docs/decisions.md D-07) are still found by the manifest bucket pre-filter.
	lookupPastWindowUS = int64(25 * 3600 * 1_000_000)
	// lookupFutureWindowUS widens a point lookup after tsUS (ts_future_skew plus
	// the receiving hour).
	lookupFutureWindowUS = int64(2 * 3600 * 1_000_000)
	// hourUSUnit is one hour in microseconds (the segment bucket width).
	hourUSUnit = int64(3600 * 1_000_000)
	// lookupRecvPastSlackUS and lookupRecvFutureSlackUS bound the distance between
	// the event time of a record and the receive time embedded in its snowflake
	// id: the collector corrects ts_us into [recv-24h, recv+5min]
	// (docs/decisions.md D-07), so the id time is plausible when it lies in
	// [ts-5min, ts+24h+1h].
	lookupRecvPastSlackUS   = int64(5 * 60 * 1_000_000)
	lookupRecvFutureSlackUS = int64(25 * 3600 * 1_000_000)
	// lookupBucketSlackUS is the margin around the receive hour of the id the
	// point lookup accepts (R1-024): the record lives in the segment bucketed by
	// its receive hour, ±1 hour covers skew and bucket rounding.
	lookupBucketSlackUS = int64(3600 * 1_000_000)
	// DefaultMaxLookupFooterReads bounds the footers a point lookup reads when
	// the receive-hour window still holds many segments (un-compacted hours).
	DefaultMaxLookupFooterReads = 32
)

// Metrics receives the cold reader's self-monitoring signals
// (docs/architecture.md §7: golog_query_scanned_bytes,
// golog_query_duration_seconds). Implementations must be safe for concurrent
// use.
type Metrics interface {
	// QueryFinished reports one finished cold query. op is "search", "lookup" or
	// "trace"; stats carries the scan accounting; err is the error the caller
	// gets (nil for a truncated-but-served page).
	QueryFinished(op string, stats kernel.ScanStats, elapsed time.Duration, err error)
}

// NoopMetrics is the default Metrics implementation. It does nothing and is safe
// to share.
type NoopMetrics struct{}

// QueryFinished implements Metrics.
func (NoopMetrics) QueryFinished(string, kernel.ScanStats, time.Duration, error) {}

// Config configures a cold log Reader. Manifest and Store are required.
type Config struct {
	// Manifest finds candidate segments (required).
	Manifest logdomain.ChunkManifestRepository
	// Store reads the segment objects (required).
	Store objstore.Store
	// Concurrency bounds the in-flight footer/block reads of one query
	// (default DefaultConcurrency).
	Concurrency int
	// FooterCacheSize is the number of parsed footers kept in memory (default
	// DefaultFooterCacheSize).
	FooterCacheSize int
	// FooterCache lets several readers share one footer cache; when nil the
	// reader creates its own of FooterCacheSize entries.
	FooterCache *FooterCache
	// BlockCache is an optional pure in-memory SLRU cache of compressed glseg
	// blocks shared across cold queries (nil = disabled).
	BlockCache *segread.BlockCache
	// Gate is the process-wide read concurrency gate shared with the cold span
	// reader (docs/perf-design.md §3 Q2). Nil means "no global gate", today's
	// behaviour: the query is only bounded by Concurrency.
	Gate *segread.Gate
	// Clock supplies timestamps for metrics (default kernel.SystemClock).
	Clock kernel.Clock
	// MaxLookupFooterReads bounds the candidate footers a point lookup reads
	// (default DefaultMaxLookupFooterReads); beyond it the lookup fails with
	// *kernel.BudgetExceededError instead of reading every segment of the hour.
	MaxLookupFooterReads int
	// DecodeConcurrency bounds the concurrent block decodes of one query. Decoding
	// runs in its own pool and holds no I/O slot, so a slow decode never blocks
	// the range GETs (query.decode_concurrency; 0 = GOMAXPROCS).
	DecodeConcurrency int
	// InitialWindow is the slow-start window of the ordered block pipeline
	// (query.initial_window; 0 = segread.DefaultInitialWindow). The window grows
	// by one per completed fetch up to Concurrency.
	InitialWindow int
	// CoalesceGap is the largest unused gap between two adjacent blocks of one
	// segment that are still fetched with ONE ranged GET
	// (query.coalesce_gap_bytes; 0 = glseg.CoalesceGapBytes).
	CoalesceGap int64
	// HedgeAfter starts one duplicate range GET for a block unit that has not
	// returned after that delay (query.hedge_after; 0 = off). At most 5% of the
	// units of a query are hedged (segread.HedgeSharePercent).
	HedgeAfter time.Duration
	// Pipeline receives the block pipeline's counters
	// (golog_cold_blocks_cancelled_total, golog_cold_pipeline_window,
	// golog_cold_hedged_total). Nil disables them.
	Pipeline segread.PipelineObserver
	// OnSegmentError is called once per segment a query had to skip because it
	// could not be read (R1-009); reason is one of the segread.Reason* labels
	// ("corrupt", "not_glseg", "unsupported_version", "not_found", "read") and
	// maps to the golog_cold_segment_error_total{reason} counter.
	OnSegmentError func(reason string)
	// Logger receives diagnostics (default slog.Default).
	Logger *slog.Logger
	// Metrics receives counters; nil means NoopMetrics.
	Metrics Metrics
}

// withDefaults validates cfg and fills in the defaults.
func (c Config) withDefaults() (Config, error) {
	if c.Manifest == nil {
		return c, errors.New("cold: Manifest is required")
	}
	if c.Store == nil {
		return c, errors.New("cold: Store is required")
	}
	if c.Concurrency == 0 {
		c.Concurrency = DefaultConcurrency
	}
	if c.Concurrency < 0 {
		return c, errors.New("cold: negative Concurrency")
	}
	if c.FooterCacheSize == 0 {
		c.FooterCacheSize = DefaultFooterCacheSize
	}
	if c.FooterCacheSize < 0 {
		return c, errors.New("cold: negative FooterCacheSize")
	}
	if c.FooterCache == nil {
		c.FooterCache = segread.NewFooterCache(c.FooterCacheSize)
	}
	if c.Clock == nil {
		c.Clock = kernel.SystemClock{}
	}
	if c.MaxLookupFooterReads == 0 {
		c.MaxLookupFooterReads = DefaultMaxLookupFooterReads
	}
	if c.MaxLookupFooterReads < 0 {
		return c, errors.New("cold: negative MaxLookupFooterReads")
	}
	if c.DecodeConcurrency < 0 {
		return c, errors.New("cold: negative DecodeConcurrency")
	}
	if c.InitialWindow < 0 {
		return c, errors.New("cold: negative InitialWindow")
	}
	if c.CoalesceGap < 0 {
		return c, errors.New("cold: negative CoalesceGap")
	}
	if c.HedgeAfter < 0 {
		return c, errors.New("cold: negative HedgeAfter")
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = NoopMetrics{}
	}
	return c, nil
}

// FooterCache is the footer cache shared with the other cold readers. It is an
// alias of segread.FooterCache so a query layer can hand one cache to the log
// and the span reader.
type FooterCache = segread.FooterCache

// Reader implements logdomain.ColdLogReader over glseg segments in an object
// store. It is safe for concurrent use.
type Reader struct {
	cfg   Config
	cache *FooterCache
}

var _ logdomain.ColdLogReader = (*Reader)(nil)

// New validates cfg and returns a Reader. It performs no I/O.
func New(cfg Config) (*Reader, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Reader{cfg: cfg, cache: cfg.FooterCache}, nil
}

// NewFooterCache returns a footer cache holding at most size footers. The same
// cache can be handed to the cold span reader (tracing/infrastructure/cold),
// which uses the identical type.
func NewFooterCache(size int) *FooterCache { return segread.NewFooterCache(size) }

// NewObjectReader adapts one object of st to glseg.RangeReader. size is the
// object size in bytes (the manifest row's StoredBytes).
func NewObjectReader(st objstore.Store, key string, size int64) glseg.RangeReader {
	return segread.NewObjectReader(st, key, size)
}

// Cache returns the footer cache of the reader (never nil).
func (r *Reader) Cache() *FooterCache { return r.cache }

// checkEstimate returns a *kernel.BudgetExceededError when the estimate exceeds
// the budget, nil otherwise. A zero budget field means "no limit".
func checkEstimate(estBytes int64, estSegments int, budget kernel.ScanBudget) *kernel.BudgetExceededError {
	if budget.MaxBytes > 0 && estBytes > budget.MaxBytes {
		return &kernel.BudgetExceededError{EstimatedBytes: estBytes, EstimatedSegments: estSegments, Budget: budget}
	}
	if budget.MaxSegments > 0 && estSegments > budget.MaxSegments {
		return &kernel.BudgetExceededError{EstimatedBytes: estBytes, EstimatedSegments: estSegments, Budget: budget}
	}
	return nil
}
