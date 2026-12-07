package cold

import (
	"context"
	"fmt"
	"sort"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Lookup implements logdomain.ColdLogReader: it fetches one record by id using
// the service and event-time hints of docs/api.md §3.3 and reads a single block.
//
// The snowflake id embeds the receive time, which locates the receive-hour
// bucket; tsUS locates the block inside the segment (docs/glseg.md §3.2:
// segments and blocks are time ordered). A missing or empty hint can never find
// a cold record and yields logdomain.ErrNotFound; the API layer turns that into
// INVALID_PARAM before calling the cold path.
func (r *Reader) Lookup(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (*logdomain.LogRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	rec, stats, err := r.lookup(ctx, id, service, tsUS)
	r.cfg.Metrics.QueryFinished("lookup", stats, time.Since(start), err)
	return rec, err
}

func (r *Reader) lookup(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (*logdomain.LogRecord, kernel.ScanStats, error) {
	var stats kernel.ScanStats
	if id <= 0 || service == "" || tsUS <= 0 {
		return nil, stats, logdomain.ErrNotFound
	}
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}
	// The id embeds the receive time; together with the event-time hint it bounds
	// the receive-hour buckets the segment may live in (docs/api.md §3.3).
	recvUS := id.Time().UnixMicro()
	lo := min(tsUS, recvUS) - lookupPastWindowUS
	hi := max(tsUS, recvUS) + lookupFutureWindowUS
	from, err := kernel.NewTimeRange(lo, hi)
	if err != nil {
		return nil, stats, fmt.Errorf("cold: lookup window: %w", err)
	}
	rows, err := r.cfg.Manifest.Find(ctx, logdomain.ManifestQuery{
		Kind:     logdomain.SegmentLog,
		Services: []string{service},
		Range:    from,
	})
	if err != nil {
		return nil, stats, fmt.Errorf("cold: find segments of %q: %w", service, err)
	}
	stats.CandidateSegments = len(rows)

	// R1-024: the snowflake id embeds the receive time, and every record is
	// stored in the segment bucketed by its receive hour. When that hour is
	// plausible with respect to the event-time hint, only the three surrounding
	// buckets can hold the record, so the remaining candidates are dropped before
	// a single footer is read.
	recvHour, narrow := lookupRecvHour(id, tsUS)
	order := lookupOrder(rows, recvHour, narrow)

	// A point lookup is PriorityHigh: it reads a handful of footers and one block
	// and may use the gate slots reserved for it, so a saturated broad-search gate
	// cannot make the by-id endpoint wait (docs/perf-design.md §3 Q2). The footer
	// read takes its slot from inside FooterCache.Load (leader only), so a cache
	// hit costs no slot at all (D4).
	lim := segread.NewGatedLimiter(r.cfg.Concurrency, r.cfg.Gate, segread.PriorityHigh)
	footerOpts := segread.LoadOpts{Acquire: lim.AcquireFunc()}
	window, err := kernel.NewTimeRange(tsUS, tsUS+1)
	if err != nil {
		return nil, stats, fmt.Errorf("cold: lookup block window: %w", err)
	}
	skips := segread.NewSkipTracker(r.cfg.OnSegmentError)
	footerReads := 0
	attempted := 0
	for _, i := range order {
		m := rows[i]
		if narrow && (m.BucketStartUS < recvHour-lookupBucketSlackUS || m.BucketStartUS > recvHour+lookupBucketSlackUS) {
			continue
		}
		// The record's event time must fall inside the segment (a segment whose
		// event range does not contain tsUS cannot hold the record).
		if tsUS < m.MinTsUS || tsUS > m.MaxTsUS {
			continue
		}
		if r.cfg.MaxLookupFooterReads > 0 && footerReads >= r.cfg.MaxLookupFooterReads {
			// A pathological receive hour (hundreds of un-compacted segments): stop
			// instead of reading every footer (R1-024).
			return nil, stats, &kernel.BudgetExceededError{
				EstimatedSegments: len(rows),
				Budget:            kernel.ScanBudget{MaxSegments: r.cfg.MaxLookupFooterReads},
			}
		}
		footerReads++
		attempted++
		// The footer admission (the point lookup's reserved share and the process-wide
		// gate) is taken by the cache's flight leader around the real footer GETs
		// (docs/perf-design.md §3 Q2, D4). A busy gate aborts the lookup with
		// ErrGateBusy, it is never a skipped segment.
		footer, _, ferr := r.cache.Load(ctx, r.cfg.Store, m.S3Key, m.SegmentID, m.StoredBytes, m.FooterLen, footerOpts)
		if ferr != nil {
			if skips.Skip(m.SegmentID, ferr) {
				return nil, stats, ferr
			}
			r.cfg.Logger.Warn("cold lookup skipped an unreadable segment",
				"segment_id", m.SegmentID, "reason", segread.SegmentErrorReason(ferr), "error", ferr)
			continue
		}
		blocks, berr := footer.SelectBlocksCtx(ctx, window, "")
		if berr != nil {
			if skips.Skip(m.SegmentID, berr) {
				return nil, stats, berr
			}
			r.cfg.Logger.Warn("cold lookup skipped an unreadable segment bloom",
				"segment_id", m.SegmentID, "reason", segread.SegmentErrorReason(berr), "error", berr)
			continue
		}
		if len(blocks) == 0 {
			stats.PrunedSegments++
			continue
		}
		stats.ScannedSegments++
		for _, b := range blocks {
			stats.ScannedBytes += b.CompLen
		}
		recs, rerr := readBlocksForID(ctx, lim, r.cfg.BlockCache, r.cfg.Store, m, blocks, id)
		if rerr != nil {
			if skips.Skip(m.SegmentID, rerr) {
				return nil, stats, rerr
			}
			r.cfg.Logger.Warn("cold lookup skipped an unreadable segment block",
				"segment_id", m.SegmentID, "reason", segread.SegmentErrorReason(rerr), "error", rerr)
			continue
		}
		for j := range recs {
			if recs[j].ID != id {
				continue
			}
			rec := recs[j]
			stats.SkippedSegments = skips.Count()
			return &rec, stats, nil
		}
	}
	stats.SkippedSegments = skips.Count()
	// Only the segments whose footer was actually attempted count: candidates
	// dropped by the receive-hour/event-time filters were never touched, so one
	// failed footer must be fatal instead of "all candidates failed".
	if fatal := skips.Fatal(attempted); fatal != nil {
		return nil, stats, fatal
	}
	return nil, stats, logdomain.ErrNotFound
}

// lookupRecvHour returns the receive-hour bucket of the record from the time
// embedded in its snowflake id, and whether that hour is plausible with respect
// to the event-time hint (the collector corrects ts_us into [recv-24h, recv+5min],
// docs/decisions.md D-07). A zero or implausible id time yields ok=false and the
// lookup then keeps every candidate (it cannot narrow).
func lookupRecvHour(id kernel.RecordID, tsUS int64) (hourStartUS int64, ok bool) {
	recvUS := id.Time().UnixMicro()
	if recvUS <= 0 {
		return 0, false
	}
	if recvUS < tsUS-lookupRecvPastSlackUS || recvUS > tsUS+lookupRecvFutureSlackUS {
		return 0, false
	}
	return recvUS - recvUS%hourUSUnit, true
}

// lookupOrder returns the indices of rows ordered so that the segments closest
// to the receive hour are tried first: with a narrow window the candidates of the
// exact hour come before its neighbours, so the common single-segment lookup
// reads one footer.
func lookupOrder(rows []logdomain.ChunkManifest, recvHourUS int64, narrow bool) []int {
	idx := make([]int, len(rows))
	for i := range idx {
		idx[i] = i
	}
	distance := func(m logdomain.ChunkManifest) int64 {
		d := m.BucketStartUS - recvHourUS
		if d < 0 {
			return -d
		}
		return d
	}
	sort.SliceStable(idx, func(a, b int) bool {
		if narrow {
			if da, db := distance(rows[idx[a]]), distance(rows[idx[b]]); da != db {
				return da < db
			}
		}
		if rows[idx[a]].MinTsUS != rows[idx[b]].MinTsUS {
			return rows[idx[a]].MinTsUS < rows[idx[b]].MinTsUS
		}
		return rows[idx[a]].SegmentID < rows[idx[b]].SegmentID
	})
	return idx
}

// readBlocksForID reads the given blocks of one segment with bounded
// concurrency, pushing the target RecordID down into the columnar decoder so
// only the matching row is materialized.
func readBlocksForID(ctx context.Context, lim *segread.Limiter, bc *segread.BlockCache, store objstore.Store, m logdomain.ChunkManifest, blocks []glseg.BlockRef, id kernel.RecordID) ([]logdomain.LogRecord, error) {
	tasks := make([]segread.Task, len(blocks))
	for i, b := range blocks {
		tasks[i] = segread.Task{Segment: &segread.Segment{Manifest: m}, Block: b}
	}
	flt := glseg.LogRowFilter{RecordID: id, MaxRows: 1}
	results, err := segread.ReadConcurrently(ctx, lim, tasks, func(ctx context.Context, t segread.Task) ([]logdomain.LogRecord, error) {
		raw, ferr := bc.FetchBlocks(ctx, store, m.SegmentID, m.S3Key, m.StoredBytes, []glseg.BlockRef{t.Block})
		if ferr != nil {
			return nil, ferr
		}
		decoded, derr := glseg.DecodeLogBlocksFiltered(raw, flt)
		if derr != nil {
			return nil, derr
		}
		var rows []logdomain.LogRecord
		for _, d := range decoded {
			rows = append(rows, d.Rows...)
		}
		return rows, nil
	})
	if err != nil {
		return nil, err
	}
	var out []logdomain.LogRecord
	for _, rows := range results {
		out = append(out, rows...)
	}
	return out, nil
}
