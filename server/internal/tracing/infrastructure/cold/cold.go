// Package cold implements the Tracing cold path: it reads the spans of one
// trace from the glseg span segments in S3 (docs/api.md §4.2,
// docs/architecture.md §4 "链路详情", docs/glseg.md §3.3 "Span 分段").
//
// Span segments carry no token Bloom (the full-text index only covers logs), so
// a trace lookup is pruned by the segment-level trace Bloom, the block-level
// trace Bloom and the start-time range. The segment mechanics (footer cache,
// bounded concurrency, time-overlap groups) are shared with the log reader
// through internal/platform/segread.
package cold

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const (
	// DefaultConcurrency is the default number of in-flight footer and block
	// range reads of one trace query (docs/storage.md §5).
	DefaultConcurrency = 32
	// DefaultFooterCacheSize is the default number of cached segment footers.
	DefaultFooterCacheSize = segread.DefaultFooterCacheSize
	// maxFooterReadsPerBudgetSegment bounds the speculative footer reads of a
	// trace query relative to budget.MaxSegments.
	maxFooterReadsPerBudgetSegment = 4
	// DefaultMaxSpans bounds the spans one trace lookup collects (R1-015): a
	// client that forgot to reset its trace id must not be able to make a detail
	// request walk hundreds of thousands of spans. The query layer applies the
	// same cap to the merged hot+cold result.
	DefaultMaxSpans = 50_000
)

// errScanStopped reports that the scan budget ended the scan; the caller gets
// the partial result with Stats.Truncated=true and no error.
var errScanStopped = errors.New("tracing/cold: scan stopped by the scan budget")

// errSpanCap reports that one trace lookup reached MaxSpans; the caller gets the
// partial result with Stats.Truncated=true and no error (R1-015).
var errSpanCap = errors.New("tracing/cold: span cap reached")

// Metrics receives the cold span reader's self-monitoring signals
// (docs/architecture.md §7). Implementations must be safe for concurrent use.
type Metrics interface {
	// TraceFinished reports one finished trace lookup.
	TraceFinished(stats kernel.ScanStats, elapsed time.Duration, err error)
}

// NoopMetrics is the default Metrics implementation.
type NoopMetrics struct{}

// TraceFinished implements Metrics.
func (NoopMetrics) TraceFinished(kernel.ScanStats, time.Duration, error) {}

// Config configures the cold span reader. Manifest and Store are required.
type Config struct {
	// Manifest finds candidate span segments (required).
	Manifest logdomain.ChunkManifestRepository
	// Store reads the segment objects (required).
	Store objstore.Store
	// Concurrency bounds the in-flight footer/block reads of one query.
	Concurrency int
	// FooterCacheSize is the number of parsed footers kept in memory.
	FooterCacheSize int
	// FooterCache lets several readers share one footer cache; when nil the
	// reader creates its own of FooterCacheSize entries.
	FooterCache *segread.FooterCache
	// BlockCache is an optional pure in-memory SLRU cache of compressed glseg
	// blocks shared across cold queries (nil = disabled).
	BlockCache *segread.BlockCache
	// Gate is the process-wide read concurrency gate shared with the cold log
	// reader (docs/perf-design.md §3 Q2). Nil means "no global gate".
	Gate *segread.Gate
	// MaxSpans bounds the spans one trace lookup collects (default
	// DefaultMaxSpans). A negative value means "no limit".
	MaxSpans int
	// DecodeConcurrency bounds the concurrent block decodes of one lookup
	// (query.decode_concurrency; 0 = GOMAXPROCS). Decoding runs in its own pool
	// and holds no I/O slot.
	DecodeConcurrency int
	// InitialWindow is the slow-start window of the ordered block pipeline
	// (query.initial_window; 0 = segread.DefaultInitialWindow).
	InitialWindow int
	// CoalesceGap is the largest unused gap between two adjacent blocks of one
	// segment that are still fetched with ONE ranged GET
	// (query.coalesce_gap_bytes; 0 = glseg.CoalesceGapBytes).
	CoalesceGap int64
	// HedgeAfter starts one duplicate range GET for a block unit that has not
	// returned after that delay (query.hedge_after; 0 = off).
	HedgeAfter time.Duration
	// Pipeline receives the block pipeline's counters
	// (golog_cold_blocks_cancelled_total, golog_cold_pipeline_window,
	// golog_cold_hedged_total). Nil disables them.
	Pipeline segread.PipelineObserver
	// OnSegmentError is called once per segment the lookup had to skip because it
	// could not be read (R1-009); reason is one of the segread.Reason* labels.
	OnSegmentError func(reason string)
	// Clock supplies timestamps for metrics (default kernel.SystemClock).
	Clock kernel.Clock
	// Logger receives diagnostics (default slog.Default).
	Logger *slog.Logger
	// Metrics receives counters; nil means NoopMetrics.
	Metrics Metrics
}

// withDefaults validates cfg and fills in the defaults.
func (c Config) withDefaults() (Config, error) {
	if c.Manifest == nil {
		return c, errors.New("tracing/cold: Manifest is required")
	}
	if c.Store == nil {
		return c, errors.New("tracing/cold: Store is required")
	}
	if c.Concurrency == 0 {
		c.Concurrency = DefaultConcurrency
	}
	if c.Concurrency < 0 {
		return c, errors.New("tracing/cold: negative Concurrency")
	}
	if c.FooterCacheSize == 0 {
		c.FooterCacheSize = DefaultFooterCacheSize
	}
	if c.FooterCacheSize < 0 {
		return c, errors.New("tracing/cold: negative FooterCacheSize")
	}
	if c.FooterCache == nil {
		c.FooterCache = segread.NewFooterCache(c.FooterCacheSize)
	}
	if c.MaxSpans == 0 {
		c.MaxSpans = DefaultMaxSpans
	}
	if c.DecodeConcurrency < 0 {
		return c, errors.New("tracing/cold: negative DecodeConcurrency")
	}
	if c.InitialWindow < 0 {
		return c, errors.New("tracing/cold: negative InitialWindow")
	}
	if c.CoalesceGap < 0 {
		return c, errors.New("tracing/cold: negative CoalesceGap")
	}
	if c.HedgeAfter < 0 {
		return c, errors.New("tracing/cold: negative HedgeAfter")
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
	return c, nil
}

// FooterCache is the footer cache shared with the cold log reader. It is an
// alias of segread.FooterCache, so a query layer can hand one cache to both.
type FooterCache = segread.FooterCache

// NewFooterCache returns a footer cache holding at most size footers.
func NewFooterCache(size int) *FooterCache { return segread.NewFooterCache(size) }

// Reader implements tracingdomain.ColdSpanReader over glseg span segments. It is
// safe for concurrent use.
type Reader struct {
	cfg   Config
	cache *segread.FooterCache
}

var _ tracingdomain.ColdSpanReader = (*Reader)(nil)

// New validates cfg and returns a Reader. It performs no I/O.
func New(cfg Config) (*Reader, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Reader{cfg: cfg, cache: cfg.FooterCache}, nil
}

// Cache returns the footer cache of the reader (never nil).
func (r *Reader) Cache() *segread.FooterCache { return r.cache }

// ByTrace implements tracingdomain.ColdSpanReader: it returns every span of
// traceID whose start time lies in rng, de-duplicated by (trace_id, span_id) and
// ordered by (start_us, span_id).
func (r *Reader) ByTrace(ctx context.Context, traceID kernel.TraceID, rng kernel.TimeRange, budget kernel.ScanBudget) ([]tracingdomain.Span, kernel.ScanStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	spans, stats, err := r.byTrace(ctx, traceID, rng, budget)
	r.cfg.Metrics.TraceFinished(stats, time.Since(start), err)
	var budgetErr *kernel.BudgetExceededError
	if err != nil && !errors.As(err, &budgetErr) && ctx.Err() == nil {
		r.cfg.Logger.Warn("cold trace lookup failed", "trace_id", string(traceID), "error", err)
	}
	return spans, stats, err
}

func (r *Reader) byTrace(ctx context.Context, traceID kernel.TraceID, rng kernel.TimeRange, budget kernel.ScanBudget) ([]tracingdomain.Span, kernel.ScanStats, error) {
	spans := []tracingdomain.Span{}
	var stats kernel.ScanStats
	if !traceID.Valid() {
		return spans, stats, fmt.Errorf("%w: trace_id %q", tracingdomain.ErrInvalidQuery, string(traceID))
	}
	if rng.IsZero() {
		return spans, stats, kernel.ErrTimeRangeRequired
	}
	if err := ctx.Err(); err != nil {
		stats.Truncated = true
		return spans, stats, err
	}

	// The candidate listing gets an explicit limit one above the footer-read
	// guard: a limit of 0 is clipped by the repository at its default (20000
	// rows, min_ts_us ascending), silently dropping the NEWEST segments (HI-11).
	limit, guard := candidateLimit(budget)
	rows, err := r.cfg.Manifest.Find(ctx, logdomain.ManifestQuery{
		Kind: logdomain.SegmentSpan, Range: rng, Limit: limit,
	})
	if err != nil {
		return spans, stats, fmt.Errorf("tracing/cold: find span segments: %w", err)
	}
	stats.CandidateSegments = len(rows)
	if len(rows) == 0 {
		return spans, stats, nil
	}
	if len(rows) > guard {
		stats.Truncated = true
		return spans, stats, &kernel.BudgetExceededError{
			EstimatedBytes:    storedBytes(rows),
			EstimatedSegments: len(rows),
			Budget:            budget,
		}
	}

	lim := segread.NewGatedLimiter(r.cfg.Concurrency, r.cfg.Gate, segread.PriorityHigh)
	footLim := segread.NewLimiter(r.cfg.Concurrency)
	skips := segread.NewSkipTracker(r.cfg.OnSegmentError)
	segs, err := r.pruneFooters(ctx, rows, rng, traceID, footLim, lim.AcquireFunc(), skips)
	if err != nil {
		if ctx.Err() != nil {
			stats.Truncated = true
		}
		return spans, stats, err
	}
	stats.SkippedSegments = skips.Count()
	if err := skips.Fatal(len(rows)); err != nil {
		// Nothing could be read: report the failure instead of an empty trace.
		return spans, stats, err
	}
	stats.PrunedSegments = len(rows) - len(segs) - skips.Count()
	if len(segs) == 0 {
		return spans, stats, nil
	}
	if budget.MaxBytes > 0 {
		var est int64
		for _, s := range segs {
			est += s.Manifest.StoredBytes
		}
		if est > budget.MaxBytes {
			return spans, stats, &kernel.BudgetExceededError{
				EstimatedBytes:    est,
				EstimatedSegments: len(segs),
				Budget:            budget,
			}
		}
	}

	// Newest time group first so a budget stop still returns the most recent
	// spans of the trace.
	groups := segread.GroupSegments(segs)
	for i, j := 0, len(groups)-1; i < j; i, j = i+1, j-1 {
		groups[i], groups[j] = groups[j], groups[i]
	}
	seen := make(map[spanKey]struct{}, 32)
	scanned := make(map[string]struct{}, len(segs))
	// golog_cold_pipeline_window is a per-query distribution: the pipeline reports
	// one window per group, the observer keeps the widest and reports it once.
	obs := segread.NewMaxWindowObserver(r.cfg.Pipeline)
	defer obs.Finish()
	for _, g := range groups {
		err := r.runGroup(ctx, g, lim, traceID, rng, budget, &stats, scanned, seen, &spans, skips, obs)
		switch {
		case err == nil:
		case errors.Is(err, errScanStopped), errors.Is(err, errSpanCap):
			stats.Truncated = true
			stats.SkippedSegments = skips.Count()
			sortSpans(spans)
			return spans, stats, nil
		case ctx.Err() != nil:
			stats.Truncated = true
			sortSpans(spans)
			return spans, stats, ctx.Err()
		default:
			return spans, stats, err
		}
	}
	stats.SkippedSegments = skips.Count()
	// Only the segments that survived footer pruning were attempted at block
	// level; compare against those, not against every manifest candidate.
	if err := skips.Fatal(len(segs)); err != nil {
		return spans, stats, err
	}
	sortSpans(spans)
	return spans, stats, nil
}

// pruneFooters reads the footers of all candidates and applies the trace Bloom
// and start-time pruning (docs/glseg.md §3.4 step 3). A segment whose footer
// cannot be read is recorded in skips and excluded (R1-009).
//
// lim bounds the per-query goroutine fan-out only; acq is the gate admission the
// footer cache takes on the leader of a real footer GET (D4: followers and cache
// hits hold no process-wide slot).
//
// A trace lookup prunes with the per-block trace Blooms, so it asks the cache for
// the INDEX tier of every footer (LoadOpts.NeedIndex): the Blooms arrive with the
// footer GET that is already paid for and the pruning itself runs concurrently, so
// a footer cached summary-only (prewarm, time-only query) costs one ranged Bloom
// GET without serialising thousands of segments (docs/perf-design.md §2 F2).
func (r *Reader) pruneFooters(ctx context.Context, rows []logdomain.ChunkManifest, rng kernel.TimeRange, traceID kernel.TraceID, lim *segread.Limiter, acq segread.Acquirer, skips *segread.SkipTracker) ([]*segread.Segment, error) {
	footers := make([]*glseg.Footer, len(rows))
	errs := make([]error, len(rows))
	loadOpts := segread.LoadOpts{Acquire: acq, NeedIndex: true}
	err := segread.ForEach(ctx, lim, len(rows), func(ctx context.Context, i int) error {
		m := &rows[i]
		f, _, ferr := r.cache.Load(ctx, r.cfg.Store, m.S3Key, m.SegmentID, m.StoredBytes, m.FooterLen, loadOpts)
		if ferr != nil {
			errs[i] = ferr
			return nil
		}
		if f.Meta.SegmentID != m.SegmentID {
			errs[i] = fmt.Errorf("tracing/cold: segment %q: footer id %q disagrees with the manifest: %w",
				m.SegmentID, f.Meta.SegmentID, glseg.ErrCorrupt)
			return nil
		}
		if f.Meta.Kind != glseg.KindSpan {
			errs[i] = fmt.Errorf("tracing/cold: segment %q: footer kind %q is not a span segment: %w",
				m.SegmentID, f.Meta.Kind, glseg.ErrCorrupt)
			return nil
		}
		footers[i] = f
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Pruning runs concurrently as well; a failed lazy Bloom load is a per-segment
	// read failure (R1-009), never a reason to prune with an unknown Bloom.
	type pruneResult struct {
		blocks []glseg.BlockRef
		err    error
	}
	pruned := make([]pruneResult, len(rows))
	pruneCtx := segread.WithLoadOpts(ctx, loadOpts)
	err = segread.ForEach(ctx, lim, len(rows), func(_ context.Context, i int) error {
		f := footers[i]
		if f == nil {
			return nil
		}
		if !f.MayContainTrace(traceID) {
			return nil
		}
		blocks, berr := f.SelectBlocksCtx(pruneCtx, rng, traceID)
		if berr != nil {
			pruned[i].err = berr
			return nil
		}
		pruned[i].blocks = blocks
		return nil
	})
	if err != nil {
		return nil, err
	}

	out := make([]*segread.Segment, 0, len(rows))
	for i := range rows {
		m, f := rows[i], footers[i]
		if ferr := errs[i]; ferr != nil {
			if skips.Skip(m.SegmentID, ferr) {
				return nil, ferr
			}
			r.cfg.Logger.Warn("cold trace lookup skipped an unreadable segment",
				"segment_id", m.SegmentID, "s3_key", m.S3Key,
				"reason", segread.SegmentErrorReason(ferr), "error", ferr)
			continue
		}
		if ferr := pruned[i].err; ferr != nil {
			if skips.Skip(m.SegmentID, ferr) {
				return nil, ferr
			}
			r.cfg.Logger.Warn("cold trace lookup skipped an unreadable segment bloom",
				"segment_id", m.SegmentID, "s3_key", m.S3Key,
				"reason", segread.SegmentErrorReason(ferr), "error", ferr)
			continue
		}
		if len(pruned[i].blocks) == 0 {
			continue
		}
		out = append(out, &segread.Segment{Manifest: m, Footer: f, Blocks: pruned[i].blocks})
	}
	return out, nil
}

// runGroup reads the selected blocks of one time-overlap group and collects the
// spans of the trace.
//
// It uses the same ordered sliding-window pipeline as the cold log reader
// (segread.RunPipeline, docs/perf-design.md §3 Q1): the blocks are issued in
// query order, I/O and decode run in separate pools, and this goroutine consumes
// the spans in task order. A trace lookup has no page cut-off, but it stops as
// soon as MaxSpans is exceeded (R1-015), which the pipeline turns into an early
// cancel of the outstanding reads.
func (r *Reader) runGroup(ctx context.Context, g segread.Group, lim *segread.Limiter, traceID kernel.TraceID,
	rng kernel.TimeRange, budget kernel.ScanBudget, stats *kernel.ScanStats,
	scanned map[string]struct{}, seen map[spanKey]struct{}, out *[]tracingdomain.Span,
	skips *segread.SkipTracker, obs segread.PipelineObserver) error {
	tasks := g.Tasks(true)
	if len(tasks) == 0 {
		return nil
	}
	// The producer (Issue/Relevant) and the consumer (Accept) run concurrently and
	// share the budget accounting: reserved is the compressed size of the blocks
	// that were issued but not accepted yet, pending holds the segments those
	// blocks would add to the scan.
	var (
		mu       sync.Mutex
		reserved int64
		pending  = make(map[string]struct{}, 4)
		failed   = make(map[string]struct{}, 4) // segments excluded by a read failure
		fatal    error
		capHit   bool
	)
	unitBytes := func(bt segread.BlockTask) int64 {
		var n int64
		for _, b := range bt.Blocks {
			n += b.CompLen
		}
		return n
	}
	issue := func(bt segread.BlockTask) error {
		mu.Lock()
		defer mu.Unlock()
		id := bt.Segment.SegmentID()
		_, isScanned := scanned[id]
		_, isPending := pending[id]
		if budget.MaxBytes > 0 && stats.ScannedBytes+reserved+unitBytes(bt) > budget.MaxBytes {
			return errScanStopped
		}
		if budget.MaxSegments > 0 && !isScanned && !isPending && len(scanned)+len(pending)+1 > budget.MaxSegments {
			return errScanStopped
		}
		reserved += unitBytes(bt)
		pending[id] = struct{}{}
		return nil
	}
	accept := func(t segread.Task, rows []tracingdomain.Span, rerr error) bool {
		id := t.Segment.SegmentID()
		mu.Lock()
		if rerr != nil {
			if skips.Skip(id, rerr) {
				fatal = rerr
				mu.Unlock()
				return true // a context error or a busy gate always ends the lookup
			}
			failed[id] = struct{}{}
			delete(pending, id)
			reserved -= t.Block.CompLen
			scanned[id] = struct{}{}
			stats.SkippedSegments = skips.Count()
			stats.ScannedSegments = len(scanned)
			mu.Unlock()
			r.cfg.Logger.Warn("cold trace lookup skipped an unreadable segment block",
				"segment_id", id, "s3_key", t.Segment.Manifest.S3Key,
				"block", t.Block.Index, "reason", segread.SegmentErrorReason(rerr), "error", rerr)
			return false
		}
		delete(pending, id)
		reserved -= t.Block.CompLen
		scanned[id] = struct{}{}
		stats.ScannedBytes += t.Bytes()
		stats.ScannedSegments = len(scanned)
		mu.Unlock()
		for k := range rows {
			span := rows[k]
			if span.TraceID != traceID || !rng.Contains(span.StartUS) {
				continue
			}
			key := spanKey{trace: span.TraceID, span: span.SpanID}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			*out = append(*out, span)
		}
		if r.cfg.MaxSpans > 0 && len(*out) > r.cfg.MaxSpans {
			capHit = true
			return true
		}
		return false
	}
	relevant := func(t segread.Task) bool {
		mu.Lock()
		defer mu.Unlock()
		_, bad := failed[t.Segment.SegmentID()]
		return !bad
	}
	fetch := func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
		m := bt.Segment.Manifest
		return r.cfg.BlockCache.FetchBlocks(ctx, r.cfg.Store, m.SegmentID, m.S3Key, m.StoredBytes,
			bt.Blocks, glseg.WithCoalesceGap(r.cfg.CoalesceGap))
	}
	spanFilter := glseg.SpanRowFilter{HasRange: true, Range: rng, TraceID: traceID}
	decode := func(_ context.Context, raw *glseg.RawBlocks) ([]glseg.DecodedBlock[tracingdomain.Span], error) {
		return glseg.DecodeSpanBlocksFiltered(raw, spanFilter)
	}
	err := segread.RunPipeline(ctx, segread.PipelineConfig[tracingdomain.Span]{
		Tasks:             tasks,
		CoalesceGap:       r.cfg.CoalesceGap,
		InitialWindow:     r.cfg.InitialWindow,
		MaxWindow:         r.cfg.Concurrency,
		DecodeConcurrency: r.cfg.DecodeConcurrency,
		IO:                lim,
		Fetch:             fetch,
		Decode:            decode,
		Accept:            accept,
		Relevant:          relevant,
		Issue:             issue,
		HedgeAfter:        r.cfg.HedgeAfter,
		Observer:          obs,
	})
	if fatal != nil {
		return fatal
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	if capHit {
		return errSpanCap
	}
	return nil
}

// spanKey identifies a span for de-duplication (crash replays store the same span
// in two segments, docs/glseg.md §7).
type spanKey struct {
	trace kernel.TraceID
	span  kernel.SpanID
}

// sortSpans orders spans by (start_us, span_id) (docs/api.md §4.2).
func sortSpans(spans []tracingdomain.Span) {
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].StartUS != spans[j].StartUS {
			return spans[i].StartUS < spans[j].StartUS
		}
		return spans[i].SpanID < spans[j].SpanID
	})
}

// candidateLimit returns the explicit row limit of the candidate listing and
// the number of rows that may be inspected without violating the segment
// budget. A zero MaxSegments has no segment budget, but the manifest repository
// still clips an unbounded listing; treat that default as the guard so a
// truncated candidate set is always reported instead of silently dropping the
// newest segments (HI-11).
func candidateLimit(budget kernel.ScanBudget) (limit, guard int) {
	guard = budget.MaxSegments * maxFooterReadsPerBudgetSegment
	if guard <= 0 {
		guard = logdomain.DefaultQueryLimit
	}
	return guard + 1, guard
}

func storedBytes(rows []logdomain.ChunkManifest) int64 {
	var n int64
	for i := range rows {
		n += rows[i].StoredBytes
	}
	return n
}
