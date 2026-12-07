package cold

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// errScanStopped is returned internally when the scan budget ran out while
// blocks were being read: the partial page is returned with
// Stats.Truncated=true and no error (docs/api.md §3.1).
var errScanStopped = errors.New("cold: scan stopped by the scan budget")

// Search implements logdomain.ColdLogReader: it plans and runs a cold search
// over the committed segments of the query's time window (docs/api.md §3.1,
// docs/architecture.md §4).
func (r *Reader) Search(ctx context.Context, q logdomain.LogQuery, budget kernel.ScanBudget) (logdomain.LogPage, kernel.ScanStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	page, stats, err := r.search(ctx, q, budget)
	elapsed := time.Since(start)
	r.cfg.Metrics.QueryFinished("search", stats, elapsed, err)
	var budgetErr *kernel.BudgetExceededError
	if err != nil && ctx.Err() == nil && !errors.As(err, &budgetErr) {
		r.cfg.Logger.Warn("cold search failed",
			"services", q.Services, "from_us", q.Range.FromUS(), "to_us", q.Range.ToUS(),
			"error", err)
	}
	return page, stats, err
}

// search is the planner of docs/architecture.md §4: manifest pruning, budget
// pre-check, footer pruning, time-overlap grouping and the ordered block scan.
func (r *Reader) search(ctx context.Context, q logdomain.LogQuery, budget kernel.ScanBudget) (logdomain.LogPage, kernel.ScanStats, error) {
	var stats kernel.ScanStats
	page := logdomain.LogPage{Items: []logdomain.LogRecord{}}
	if err := q.Validate(); err != nil {
		return page, stats, err
	}
	q = q.WithDefaults()
	if err := ctx.Err(); err != nil {
		stats.Truncated = true
		return page, stats, err
	}

	// Stage 1: manifest pruning (docs/storage.md §3.2). The candidate listing
	// gets an explicit row limit one above the footer-read guard: a limit of 0
	// lets the repository silently clip the listing at its default (20000 rows,
	// min_ts_us ascending), which drops the NEWEST candidates, so the budget
	// guard below could never fire (HI-11).
	limit, guard := candidateLimit(budget)
	rows, err := r.cfg.Manifest.Find(ctx, logdomain.ManifestQuery{
		Kind:     logdomain.SegmentLog,
		Services: q.Services,
		Range:    q.Range,
		Limit:    limit,
	})
	if err != nil {
		return page, stats, fmt.Errorf("cold: find candidate segments: %w", err)
	}
	stats.CandidateSegments = len(rows)
	if len(rows) == 0 {
		return page, stats, nil
	}
	if len(rows) > guard {
		// Never serve a silently truncated candidate set: more candidates than
		// the query is allowed to inspect means the scan budget is exceeded.
		stats.Truncated = true
		return page, stats, &kernel.BudgetExceededError{
			EstimatedBytes:    storedBytes(rows),
			EstimatedSegments: len(rows),
			Budget:            budget,
		}
	}

	pruneTokens := q.Keywords.PruneTokens()
	canPrune := !q.TraceID.IsZero() || len(pruneTokens) > 0

	estBytes := storedBytes(rows)
	if !canPrune {
		// Nothing but the time range can prune these segments, so the estimate is
		// exact and can be rejected before any footer is read.
		if err := checkEstimate(estBytes, len(rows), budget); err != nil {
			return page, stats, err
		}
	}

	// Stage 2: footer reads and footer-level pruning. A segment that cannot be
	// read is skipped with a warning instead of failing the whole query (R1-009).
	// The per-query fan-out is bounded by a per-query-ONLY limiter: a process-wide
	// gate slot is taken later, inside FooterCache.Load, and only by the leader of
	// one in-flight footer GET, so followers of the same segment and cache hits
	// never hold one (D4, docs/perf-design.md §3 Q2). A search is PriorityNormal:
	// its footer GETs can never take the slots reserved for point lookups and
	// trace details.
	lim := segread.NewGatedLimiter(r.cfg.Concurrency, r.cfg.Gate, segread.PriorityNormal)
	footLim := segread.NewLimiter(r.cfg.Concurrency)
	skips := segread.NewSkipTracker(r.cfg.OnSegmentError)
	segs, err := r.pruneFooters(ctx, rows, q, pruneTokens, footLim, lim.AcquireFunc(), skips)
	if err != nil {
		if ctx.Err() != nil {
			stats.Truncated = true
		}
		return page, stats, err
	}
	stats.SkippedSegments = skips.Count()
	if err := skips.Fatal(len(rows)); err != nil {
		// Nothing at all could be read: never pretend the window is empty.
		return page, stats, err
	}
	stats.PrunedSegments = len(rows) - len(segs) - skips.Count()
	if len(segs) == 0 {
		return page, stats, nil
	}
	if canPrune {
		// The surviving segments are the real scan; re-check the byte budget with
		// the pruned estimate (docs/api.md §2). The segment count was already
		// bounded by the MaxSegments*4 footer cap above.
		if est := survivingStoredBytes(segs); budget.MaxBytes > 0 && est > budget.MaxBytes {
			return page, stats, &kernel.BudgetExceededError{
				EstimatedBytes:    est,
				EstimatedSegments: len(segs),
				Budget:            budget,
			}
		}
	}

	// Stage 3 + 4: group by time overlap, then merge group by group in query
	// order so the scan can stop as soon as the page is full.
	groups := segread.GroupSegments(segs)
	if q.Order == logdomain.OrderDesc {
		reverse(groups)
	}
	acc := &searchAcc{q: q, desc: q.Order == logdomain.OrderDesc, limit: q.Limit, recs: make([]logdomain.LogRecord, 0, q.Limit+1)}
	// golog_cold_pipeline_window is a per-query distribution: the pipeline reports
	// one window per group, the observer keeps the widest and reports it once.
	obs := segread.NewMaxWindowObserver(r.cfg.Pipeline)
	defer obs.Finish()
	scanned := make(map[string]struct{}, len(segs))
	for _, g := range groups {
		if err := ctx.Err(); err != nil {
			stats.Truncated = true
			return acc.page(), stats, err
		}
		err := r.runGroup(ctx, g, lim, acc, budget, &stats, scanned, skips, obs)
		switch {
		case err == nil:
		case errors.Is(err, errScanStopped):
			stats.Truncated = true
			stats.SkippedSegments = skips.Count()
			page = acc.page()
			return page, stats, nil
		case ctx.Err() != nil:
			stats.Truncated = true
			return acc.page(), stats, ctx.Err()
		default:
			return acc.page(), stats, err
		}
		if acc.full() {
			break
		}
	}
	stats.SkippedSegments = skips.Count()
	// Only the segments that survived footer pruning were attempted at block
	// level; compare against those, not against every manifest candidate.
	if err := skips.Fatal(len(segs)); err != nil {
		return acc.page(), stats, err
	}
	return acc.page(), stats, nil
}

// pruneFooters reads and caches the footer of every candidate and applies the
// footer-level pruning of docs/glseg.md §3.4 step 3: segment trace Bloom, token
// Bloom (skipped when absent or saturated) and the block time ranges. Segments
// whose footer cannot be read or does not describe the manifest row are recorded
// in skips and excluded (R1-009); only a context error aborts the stage.
//
// lim bounds the per-query goroutine fan-out only; acq is the gate admission the
// footer cache takes on the leader of a real footer GET (D4).
//
// The pruning itself runs concurrently as well: a keyword or trace query may need
// the INDEX tier of a footer that is cached summary-only (the prewarmer and every
// time-only query load the summary tier), and one ranged Bloom GET per segment
// must not be serialised (docs/perf-design.md §2 F2). Those GETs are admitted
// through the same per-query share and gate slot as the footer GETs
// (segread.WithLoadOpts), so the second stage is bounded exactly like the first.
func (r *Reader) pruneFooters(ctx context.Context, rows []logdomain.ChunkManifest, q logdomain.LogQuery, pruneTokens [][]byte, lim *segread.Limiter, acq segread.Acquirer, skips *segread.SkipTracker) ([]*segread.Segment, error) {
	footers := make([]*glseg.Footer, len(rows))
	errs := make([]error, len(rows))
	// A keyword or trace query prunes with the index tier; asking for it up front
	// keeps the Blooms from the footer GET that is already paid for, so the lazy
	// per-Bloom GET never happens for a cold query (LoadOpts.NeedIndex).
	loadOpts := segread.LoadOpts{Acquire: acq, NeedIndex: !q.TraceID.IsZero() || len(pruneTokens) > 0}
	err := segread.ForEach(ctx, lim, len(rows), func(ctx context.Context, i int) error {
		m := &rows[i]
		f, _, ferr := r.cache.Load(ctx, r.cfg.Store, m.S3Key, m.SegmentID, m.StoredBytes, m.FooterLen, loadOpts)
		if ferr != nil {
			errs[i] = ferr
			return nil
		}
		if f.Meta.SegmentID != m.SegmentID {
			errs[i] = fmt.Errorf("cold: segment %q: footer id %q disagrees with the manifest: %w",
				m.SegmentID, f.Meta.SegmentID, glseg.ErrCorrupt)
			return nil
		}
		if f.Meta.Kind != glseg.KindLog {
			errs[i] = fmt.Errorf("cold: segment %q: footer kind %q is not a log segment: %w",
				m.SegmentID, f.Meta.Kind, glseg.ErrCorrupt)
			return nil
		}
		footers[i] = f
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Stage 2b: footer-level pruning, concurrently and in row order (each worker
	// writes only its own slot). A lazy Bloom load failure is a per-segment read
	// failure (R1-009): the segment is skipped, never pruned with an unknown Bloom.
	type pruneResult struct {
		blocks []glseg.BlockRef
		err    error
	}
	pruned := make([]pruneResult, len(rows))
	pruneCtx := segread.WithLoadOpts(ctx, loadOpts)
	blkFilter := glseg.BlockFilter{
		Range:    q.Range,
		TraceID:  q.TraceID,
		Tokens:   pruneTokens,
		LevelMin: q.LevelMin,
		Instance: q.Instance,
	}
	err = segread.ForEach(ctx, lim, len(rows), func(_ context.Context, i int) error {
		f := footers[i]
		if f == nil {
			return nil
		}
		blocks, berr := f.SelectBlocksForQueryCtx(pruneCtx, blkFilter)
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

	// skip records one unreadable segment and reports whether the query must stop
	// instead (a context error or a busy gate).
	skip := func(m logdomain.ChunkManifest, ferr error, what string) (bool, error) {
		if skips.Skip(m.SegmentID, ferr) {
			return true, ferr // a context error always ends the query (R1-009)
		}
		r.cfg.Logger.Warn("cold search skipped an unreadable segment"+what,
			"segment_id", m.SegmentID, "s3_key", m.S3Key, "reason", segread.SegmentErrorReason(ferr), "error", ferr)
		return false, nil
	}
	out := make([]*segread.Segment, 0, len(rows))
	for i := range rows {
		m, f := rows[i], footers[i]
		if ferr := errs[i]; ferr != nil {
			if stop, err := skip(m, ferr, ""); stop {
				return nil, err
			}
			continue
		}
		if ferr := pruned[i].err; ferr != nil {
			if stop, err := skip(m, ferr, " bloom"); stop {
				return nil, err
			}
			continue
		}
		if len(pruned[i].blocks) == 0 {
			continue
		}
		out = append(out, &segread.Segment{Manifest: m, Footer: f, Blocks: pruned[i].blocks})
	}
	return out, nil
}

// runGroup reads the selected blocks of one time-overlap group newest first
// (oldest first for OrderAsc) and merges their rows into acc. It returns
// errScanStopped when the budget ended the scan, ctx.Err() when the caller
// cancelled, and any fatal read error unchanged. A block that cannot be read
// only excludes its segment from the rest of the query (R1-009).
//
// The blocks are read by one ordered sliding-window pipeline
// (segread.RunPipeline, docs/perf-design.md §3 Q1): the producer issues the
// blocks of the group in query order, I/O and decode run in separate pools, and
// this goroutine consumes the rows strictly in query order. The page cut-off is
// re-evaluated before every fetch (accept publishes it through the searchAcc
// mutex), so tasks the page no longer needs are never issued, and the scan is
// cancelled as soon as the cut-off excludes every remaining block.
func (r *Reader) runGroup(ctx context.Context, g segread.Group, lim *segread.Limiter, acc *searchAcc, budget kernel.ScanBudget, stats *kernel.ScanStats, scanned map[string]struct{}, skips *segread.SkipTracker, obs segread.PipelineObserver) error {
	tasks := g.Tasks(acc.desc)
	if len(tasks) == 0 {
		return nil
	}
	// The producer (Issue/Relevant) and the consumer (Accept) run concurrently and
	// share the budget accounting: reserved is the compressed size of the blocks
	// that were issued but not accepted yet (the batch scan compared a batch's
	// bytes), pending holds the segments those blocks would add to the scan.
	var (
		mu       sync.Mutex
		reserved int64
		pending  = make(map[string]struct{}, 4)
		failed   = make(map[string]struct{}, 4) // segments excluded by a read failure
		fatal    error
	)
	unitBytes := func(bt segread.BlockTask) int64 {
		var n int64
		for _, b := range bt.Blocks {
			n += b.CompLen
		}
		return n
	}
	// issue is the scan-budget admission of one fetch unit: MaxBytes/MaxSegments
	// are checked exactly like the batch scan checked them when it formed a batch.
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
	// release gives the budget reservation of one issued block back. The caller
	// holds mu.
	release := func(t segread.Task) {
		id := t.Segment.SegmentID()
		delete(pending, id)
		reserved -= t.Block.CompLen
	}
	// accept merges one block's rows (or records its read failure) in query order.
	accept := func(t segread.Task, rows []logdomain.LogRecord, rerr error) bool {
		id := t.Segment.SegmentID()
		mu.Lock()
		_, bad := failed[id]
		if rerr != nil {
			if skips.Skip(id, rerr) {
				fatal = rerr
				mu.Unlock()
				return true // a context error or a busy gate always ends the query
			}
			if bad {
				release(t)
				mu.Unlock()
				return false // already excluded by an earlier block of the segment
			}
			failed[id] = struct{}{}
			release(t)
			scanned[id] = struct{}{}
			stats.SkippedSegments = skips.Count()
			stats.ScannedSegments = len(scanned)
			mu.Unlock()
			r.cfg.Logger.Warn("cold search skipped an unreadable segment block",
				"segment_id", id, "s3_key", t.Segment.Manifest.S3Key,
				"block", t.Block.Index, "reason", segread.SegmentErrorReason(rerr), "error", rerr)
			return false
		}
		if bad {
			release(t)
			mu.Unlock()
			return false
		}
		mu.Unlock()
		acc.addFilteredBlock(rows)
		mu.Lock()
		release(t)
		scanned[id] = struct{}{}
		stats.ScannedBytes += t.Bytes()
		stats.ScannedSegments = len(scanned)
		mu.Unlock()
		return false
	}
	relevant := func(t segread.Task) bool {
		mu.Lock()
		_, bad := failed[t.Segment.SegmentID()]
		mu.Unlock()
		if bad {
			return false
		}
		return acc.blockRelevant(t.Block)
	}
	fetch := func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
		m := bt.Segment.Manifest
		return r.cfg.BlockCache.FetchBlocks(ctx, r.cfg.Store, m.SegmentID, m.S3Key, m.StoredBytes,
			bt.Blocks, glseg.WithCoalesceGap(r.cfg.CoalesceGap))
	}
	rowFilter := glseg.LogRowFilter{
		HasRange: true,
		Range:    acc.q.Range,
		Services: acc.q.Services,
		Instance: acc.q.Instance,
		LevelMin: acc.q.LevelMin,
		TraceID:  acc.q.TraceID,
		SpanID:   acc.q.SpanID,
		Desc:     acc.desc,
		Keywords: acc.q.Keywords,
		MaxRows:  acc.limit + 1,
	}
	if acc.q.After != nil {
		rowFilter.HasAfter = true
		rowFilter.AfterTsUS = acc.q.After.TsUS
		rowFilter.AfterID = acc.q.After.ID
	}
	decode := func(_ context.Context, raw *glseg.RawBlocks) ([]glseg.DecodedBlock[logdomain.LogRecord], error) {
		return glseg.DecodeLogBlocksFiltered(raw, rowFilter)
	}
	err := segread.RunPipeline(ctx, segread.PipelineConfig[logdomain.LogRecord]{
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
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	default:
		return err
	}
}

// searchAcc accumulates the matching rows of one search in query order. It is
// sorted, de-duplicated by record id and trimmed to Limit+1 rows after every
// block, which keeps memory bounded and provides the cut-off used to skip older
// blocks (docs/glseg.md §7: duplicates are dropped by adjacent id).
type searchAcc struct {
	// mu guards recs: the block pipeline evaluates the page cut-off from its
	// producer goroutine (blockRelevant) while this goroutine merges rows
	// (addBlock), so both must take it (docs/perf-design.md §3 Q1).
	mu    sync.Mutex
	q     logdomain.LogQuery
	desc  bool
	limit int
	recs  []logdomain.LogRecord
}

// addFilteredBlock merges rows that have already been filtered by columnar
// predicate pushdown (glseg.DecodeLogBlocksFiltered).
func (a *searchAcc) addFilteredBlock(recs []logdomain.LogRecord) {
	if len(recs) == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.recs = append(a.recs, recs...)
	a.normalize()
}

// addBlock filters one decoded block and merges it into the accumulator.
func (a *searchAcc) addBlock(recs []logdomain.LogRecord) {
	a.mu.Lock()
	defer a.mu.Unlock()
	added := false
	for i := range recs {
		if !a.matches(&recs[i]) {
			continue
		}
		a.recs = append(a.recs, recs[i])
		added = true
	}
	if added {
		a.normalize()
	}
}

// matches applies the exact filters of the query (docs/api.md §3.1, §3.2).
func (a *searchAcc) matches(rec *logdomain.LogRecord) bool {
	if !a.q.Range.Contains(rec.TsUS) {
		return false
	}
	if len(a.q.Services) > 0 && !containsString(a.q.Services, rec.Service) {
		return false
	}
	if a.q.Instance != "" && rec.Instance != a.q.Instance {
		return false
	}
	if a.q.LevelMin != 0 && rec.Level < a.q.LevelMin {
		return false
	}
	if a.q.TraceID != "" && rec.TraceID != a.q.TraceID {
		return false
	}
	if a.q.SpanID != "" && rec.SpanID != a.q.SpanID {
		return false
	}
	if a.q.After != nil && !afterPosition(rec, a.q.After, a.desc) {
		return false
	}
	if a.q.Keywords != nil {
		errType, errMsg := "", ""
		if rec.Error != nil {
			errType, errMsg = rec.Error.Type, rec.Error.Message
		}
		if !a.q.Keywords.Match(rec.Msg, errType, errMsg) {
			return false
		}
	}
	return true
}

// normalize sorts the accumulator in query order, drops adjacent duplicates and
// trims it to Limit+1 rows.
func (a *searchAcc) normalize() {
	recs := a.recs
	desc := a.desc
	sort.Slice(recs, func(i, j int) bool {
		if recs[i].TsUS != recs[j].TsUS {
			if desc {
				return recs[i].TsUS > recs[j].TsUS
			}
			return recs[i].TsUS < recs[j].TsUS
		}
		if desc {
			return recs[i].ID > recs[j].ID
		}
		return recs[i].ID < recs[j].ID
	})
	out := recs[:0]
	first := true
	var last kernel.RecordID
	for i := range recs {
		if !first && recs[i].ID == last {
			continue
		}
		first = false
		last = recs[i].ID
		out = append(out, recs[i])
	}
	a.recs = out
	if max := a.limit + 1; len(a.recs) > max {
		a.recs = a.recs[:max]
	}
}

// full reports whether Limit+1 rows are collected, i.e. the page and its
// HasMore flag are decided.
func (a *searchAcc) full() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.recs) > a.limit
}

// cutoffTs returns the event time of the (Limit+1)-th row once the page is
// complete. Blocks entirely older (OrderDesc) or newer (OrderAsc) than it cannot
// change the page any more.
func (a *searchAcc) cutoffTs() (int64, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.recs) <= a.limit {
		return 0, false
	}
	return a.recs[a.limit].TsUS, true
}

// blockRelevant reports whether b can still contribute a row to the page.
func (a *searchAcc) blockRelevant(b glseg.BlockRef) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.q.After != nil {
		// Rows of the next page lie strictly after the cursor: newer rows are
		// already returned, so blocks beyond the cursor cannot contribute.
		if a.desc && b.MinTsUS > a.q.After.TsUS {
			return false
		}
		if !a.desc && b.MaxTsUS < a.q.After.TsUS {
			return false
		}
	}
	if len(a.recs) <= a.limit {
		return true
	}
	ts := a.recs[a.limit].TsUS
	if a.desc {
		return b.MaxTsUS >= ts
	}
	return b.MinTsUS <= ts
}

// page returns the accumulated page. Items is never nil.
func (a *searchAcc) page() logdomain.LogPage {
	a.mu.Lock()
	defer a.mu.Unlock()
	items := make([]logdomain.LogRecord, 0, a.limit)
	hasMore := len(a.recs) > a.limit
	for i, rec := range a.recs {
		if i >= a.limit {
			break
		}
		items = append(items, rec)
	}
	return logdomain.LogPage{Items: items, HasMore: hasMore}
}

// afterPosition reports whether rec comes strictly after pos in query order.
func afterPosition(rec *logdomain.LogRecord, pos *logdomain.LogPosition, desc bool) bool {
	if rec.TsUS != pos.TsUS {
		if desc {
			return rec.TsUS < pos.TsUS
		}
		return rec.TsUS > pos.TsUS
	}
	if desc {
		return rec.ID < pos.ID
	}
	return rec.ID > pos.ID
}

func containsString(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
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

// survivingStoredBytes is the compressed size of the segments that survived
// footer pruning.
func survivingStoredBytes(segs []*segread.Segment) int64 {
	var n int64
	for _, s := range segs {
		n += s.Manifest.StoredBytes
	}
	return n
}

func reverse(groups []segread.Group) {
	for i, j := 0, len(groups)-1; i < j; i, j = i+1, j-1 {
		groups[i], groups[j] = groups[j], groups[i]
	}
}
