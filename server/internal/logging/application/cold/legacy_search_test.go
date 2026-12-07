package cold

// The pre-Q1 block scan, kept ONLY as the oracle of the pipeline equivalence
// property test (docs/perf-design.md §3 Q1, §6.3 "Q1 增加流水线与旧实现在随机数据
// 上逐页相同的属性测试"). It is a verbatim copy of search/runGroup/readBatch as
// they were before the sliding-window pipeline replaced them.

import (
	"context"
	"errors"
	"fmt"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// legacySearch is the pre-Q1 cold search: the planner of docs/architecture.md §4
// with the BATCH block scan (runGroup waits for a whole batch, the first block
// alone as a probe). It is the oracle of TestPipelineMatchesLegacyBatchScan; it
// is a verbatim copy of the implementation as of the parent of perf/q1-pipeline
// and must not be "improved" — its only job is to freeze the old behaviour.
func (r *Reader) legacySearch(ctx context.Context, q logdomain.LogQuery, budget kernel.ScanBudget) (logdomain.LogPage, kernel.ScanStats, error) {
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
	scanned := make(map[string]struct{}, len(segs))
	for _, g := range groups {
		if err := ctx.Err(); err != nil {
			stats.Truncated = true
			return acc.page(), stats, err
		}
		err := r.legacyRunGroup(ctx, g, lim, acc, budget, &stats, scanned, skips)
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

// legacyRunGroup reads the selected blocks of one time-overlap group newest first
// (oldest first for OrderAsc) and merges their rows into acc. It returns
// errScanStopped when the budget ended the scan, ctx.Err() when the caller
// cancelled, and any fatal read error unchanged. A block that cannot be read
// only excludes its segment from the rest of the query (R1-009).
func (r *Reader) legacyRunGroup(ctx context.Context, g segread.Group, lim *segread.Limiter, acc *searchAcc, budget kernel.ScanBudget, stats *kernel.ScanStats, scanned map[string]struct{}, skips *segread.SkipTracker) error {
	tasks := g.Tasks(acc.desc)
	failed := make(map[string]struct{}, 4) // segments excluded by a read failure
	probe := true                          // read the first block alone to learn the page cut-off early
	for i := 0; i < len(tasks); {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch := make([]segread.Task, 0, r.cfg.Concurrency)
		var batchBytes int64
		newSegs := make(map[string]struct{}, 4)
		stop := false
		for ; i < len(tasks); i++ {
			t := tasks[i]
			if _, bad := failed[t.Segment.SegmentID()]; bad {
				continue
			}
			if !acc.blockRelevant(t.Block) {
				continue
			}
			batchLimit := r.cfg.Concurrency
			if probe {
				batchLimit = 1
			}
			if len(batch) >= batchLimit {
				break
			}
			if budget.MaxBytes > 0 && stats.ScannedBytes+batchBytes+t.Block.CompLen > budget.MaxBytes {
				stop = true
				break
			}
			if budget.MaxSegments > 0 {
				id := t.Segment.SegmentID()
				_, seen := scanned[id]
				_, pending := newSegs[id]
				if !seen && !pending && len(scanned)+len(newSegs)+1 > budget.MaxSegments {
					stop = true
					break
				}
			}
			batch = append(batch, t)
			batchBytes += t.Block.CompLen
			newSegs[t.Segment.SegmentID()] = struct{}{}
		}
		if len(batch) == 0 {
			if stop {
				return errScanStopped
			}
			break // everything left is irrelevant
		}
		rows, readErrs, err := r.legacyReadBatch(ctx, lim, batch)
		if err != nil {
			return err
		}
		for j := range batch {
			if _, bad := failed[batch[j].Segment.SegmentID()]; bad && readErrs[j] == nil {
				continue // another block of the same segment failed in this batch
			}
			if rerr := readErrs[j]; rerr != nil {
				id := batch[j].Segment.SegmentID()
				if skips.Skip(id, rerr) {
					return rerr // a context error always ends the query
				}
				failed[id] = struct{}{}
				r.cfg.Logger.Warn("cold search skipped an unreadable segment block",
					"segment_id", id, "s3_key", batch[j].Segment.Manifest.S3Key,
					"block", batch[j].Block.Index, "reason", segread.SegmentErrorReason(rerr), "error", rerr)
				stats.SkippedSegments = skips.Count()
				continue
			}
			acc.addBlock(rows[j])
			stats.ScannedBytes += batch[j].Bytes()
		}
		for id := range newSegs {
			scanned[id] = struct{}{}
		}
		stats.ScannedSegments = len(scanned)
		probe = false
		if stop {
			return errScanStopped
		}
	}
	return nil
}

// legacyReadBatch reads the blocks of one batch with bounded concurrency and
// returns the decoded rows plus the per-task failure (R1-009).
func (r *Reader) legacyReadBatch(ctx context.Context, lim *segread.Limiter, batch []segread.Task) ([][]logdomain.LogRecord, []error, error) {
	rows := make([][]logdomain.LogRecord, len(batch))
	errs := make([]error, len(batch))
	bySegment := make(map[string][]int, len(batch))
	order := make([]string, 0, len(batch))
	for i, t := range batch {
		id := t.Segment.SegmentID()
		if _, ok := bySegment[id]; !ok {
			order = append(order, id)
		}
		bySegment[id] = append(bySegment[id], i)
	}
	err := segread.ForEach(ctx, lim, len(order), func(ctx context.Context, g int) error {
		idx := bySegment[order[g]]
		first := batch[idx[0]]
		blocks := make([]glseg.BlockRef, len(idx))
		for k, i := range idx {
			blocks[k] = batch[i].Block
		}
		recs, rerr := glseg.ReadLogBlocks(ctx,
			segread.NewObjectReader(r.cfg.Store, first.Segment.Manifest.S3Key, first.Segment.Manifest.StoredBytes),
			blocks)
		if rerr != nil {
			if ctx.Err() != nil {
				return rerr // the query is over; do not record a segment failure
			}
			errs[idx[0]] = rerr
			return nil
		}
		rows[idx[0]] = recs
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return rows, errs, nil
}
