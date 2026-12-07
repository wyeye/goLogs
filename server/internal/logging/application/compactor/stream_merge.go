package compactor

// Streaming k-way merge (docs/perf-design.md §4, C2).
//
// The legacy merge path feeds every decoded source row into a glseg builder: it
// holds the whole merged segment (≤ max_merged_raw_bytes of NDJSON), a
// map[RecordID] seen-set and the token/trace key sets in memory, sorts and then
// encodes. The streaming path below replaces the data path with a k-way merge:
//
//   - every source is opened (footer) and its block batches are read ahead by one
//     goroutine per source, delivering decoded batches in block order (the C1
//     whole-object read for small sources is kept, bounded by a resident cap);
//   - the merge picks the smallest head row across the sources with the
//     segment's sort key, de-duplicates by ADJACENT equal id (duplicates have the
//     same timestamp, so they are adjacent) instead of a seen map, and writes the
//     row straight into a glseg.StreamEncoder that compresses and spools blocks as
//     they fill;
//   - if a source turns out not to be sorted (a record sorts before the previous
//     one of the same source) the stream path cannot produce the right segment
//     (the builder would sort it): it aborts, the caller falls back to the legacy
//     builder path for that merge and increments
//     golog_compaction_stream_fallback_total.
//
// Peak memory is therefore ≈ (resident whole-read source bodies) + 2 batches per
// source (≈ one block each) + the distinct-key hash pairs of the encoder, instead
// of the merged raw size plus a per-row seen map.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
)

// errStreamOutOfOrder reports that a source segment is not sorted by its
// documented key, so the streaming merge cannot reproduce the builder's sorted
// output. The caller falls back to the legacy path for that merge.
var errStreamOutOfOrder = errors.New("compactor: source segment rows are not in segment order")

// Streaming read limits. One decoded batch per source is resident (plus the one
// being read), so a batch is bounded by roughly one block.
const (
	// streamBatchMaxBlocks bounds the blocks of one batch read of a source.
	streamBatchMaxBlocks = 8
	// streamBatchMinRawBytes is the smallest uncompressed batch the streaming
	// merge reads. The batch is otherwise one block_raw_bytes (C1's target block
	// size), so a ranged source needs one GET per block_raw_bytes of rows instead
	// of one per block.
	streamBatchMinRawBytes = int64(256) << 10
	// streamBatchResidentFactor converts the raw NDJSON size of one decoded batch
	// into its resident size: a decoded log row (struct + Fields map) is about
	// 2~3× its NDJSON line, so the memory estimate counts three times the raw
	// batch bytes. Measured on the merge benchmarks in docs/perf-baseline.md
	// ("After C2").
	streamBatchResidentFactor = 3
)

// streamBatch is one decoded batch of one source, in block order. Rows stay in
// glseg's columnar RawLogRow/RawSpanRow form so Fields/Attrs JSON is passed
// straight through without unmarshaling or re-marshaling.
type streamBatch struct {
	logs  []glseg.RawLogRow
	spans []glseg.RawSpanRow
	err   error
}

// streamCursor is one source of the k-way merge.
type streamCursor struct {
	idx int
	m   logdomain.ChunkManifest
	// rows of the current batch (only the field of the merge kind is used)
	logs  []glseg.RawLogRow
	spans []glseg.RawSpanRow
	pos   int
	done  bool
	// checked is set once the current head row passed the order check, so the
	// (string) key comparisons are done once per row and not once per heap step.
	checked bool
	// prev is the key of the last row taken from this source, used to detect an
	// unsorted source.
	havePrev  bool
	prevTs    int64
	prevID    int64
	prevTrace string
	prevSpan  string
}

// head returns the current row of the cursor and whether it has one.
func (c *streamCursor) head() bool {
	return c.pos < len(c.logs) || c.pos < len(c.spans)
}

// logRow returns the current log row.
func (c *streamCursor) logRow() glseg.RawLogRow { return c.logs[c.pos] }

// spanRow returns the current span row.
func (c *streamCursor) spanRow() glseg.RawSpanRow { return c.spans[c.pos] }

// orderKey returns the sort key of the current row (ts, id for logs; start,
// trace, span for spans).
func (c *streamCursor) orderKey() (ts int64, id int64, trace, span string) {
	if len(c.logs) > 0 && c.pos < len(c.logs) {
		rec := c.logs[c.pos]
		return rec.TsUS, int64(rec.ID), "", ""
	}
	if c.pos < len(c.spans) {
		sp := c.spans[c.pos]
		return sp.StartUS, 0, string(sp.TraceID), string(sp.SpanID)
	}
	return 0, 0, "", ""
}

// before reports whether a sorts before b in segment order, with the source
// index as the final tie-break (deterministic; equal keys are duplicates with
// identical bytes, so the choice cannot change the output).
func before(a, b *streamCursor) bool {
	ats, aid, atr, asp := a.orderKey()
	bts, bid, btr, bsp := b.orderKey()
	if ats != bts {
		return ats < bts
	}
	if aid != bid {
		return aid < bid
	}
	if atr != btr {
		return atr < btr
	}
	if asp != bsp {
		return asp < bsp
	}
	return a.idx < b.idx
}

// dedupKey returns the de-duplication key of the current row: the record id for
// logs, (trace_id, span_id) for spans.
func (c *streamCursor) dedupKey() (id int64, trace, span string) {
	if len(c.logs) > 0 && c.pos < len(c.logs) {
		return int64(c.logs[c.pos].ID), "", ""
	}
	if c.pos < len(c.spans) {
		sp := c.spans[c.pos]
		return 0, string(sp.TraceID), string(sp.SpanID)
	}
	return 0, "", ""
}

// checkOrder verifies that the current row does not sort before the previous row
// of the same source, recording the new key.
func (c *streamCursor) checkOrder() error {
	ts, id, trace, span := c.orderKey()
	if c.havePrev {
		out := ts < c.prevTs
		if !out && ts == c.prevTs {
			if len(c.logs) > 0 {
				out = id < c.prevID
			} else {
				out = trace < c.prevTrace || (trace == c.prevTrace && span < c.prevSpan)
			}
		}
		if out {
			return fmt.Errorf("%w: source %q row (%d,%d,%s,%s) after (%d,%d,%s,%s)",
				errStreamOutOfOrder, c.m.SegmentID, ts, id, trace, span,
				c.prevTs, c.prevID, c.prevTrace, c.prevSpan)
		}
	}
	c.havePrev, c.prevTs, c.prevID, c.prevTrace, c.prevSpan = true, ts, id, trace, span
	return nil
}

// streamBlockBatches cuts a source's blocks into read batches: at most
// streamBatchMaxBlocks blocks and ~maxRaw (block_raw_bytes) uncompressed bytes,
// so a merge of k sources holds ~k batches. Adjacent blocks coalesce into one GET
// (glseg.CoalesceGapBytes), which is what keeps the ranged path cheap.
func streamBlockBatches(blocks []glseg.BlockRef, maxRaw int64) [][]glseg.BlockRef {
	if maxRaw <= 0 {
		maxRaw = streamBatchMinRawBytes
	}
	var out [][]glseg.BlockRef
	var cur []glseg.BlockRef
	var raw int64
	for _, b := range blocks {
		if len(cur) > 0 && (len(cur) >= streamBatchMaxBlocks || raw+b.RawLen > maxRaw) {
			out = append(out, cur)
			cur, raw = nil, 0
		}
		cur = append(cur, b)
		raw += b.RawLen
	}
	if len(cur) > 0 {
		out = append(out, cur)
	}
	return out
}

// streamBatchRawBytes is the uncompressed size of one read batch of a streaming
// merge: block_raw_bytes (at least streamBatchMinRawBytes).
func (c *Compactor) streamBatchRawBytes() int64 {
	n := int64(c.cfg.BlockRawBytes)
	if n < streamBatchMinRawBytes {
		n = streamBatchMinRawBytes
	}
	return n
}

// startBatchReader reads the block batches of one source in order and delivers
// them through a one-element channel, so at most one decoded batch plus the batch
// being read are resident per source. It returns the channel (closed when the
// source is exhausted or ctx is done) and a function that waits for the reader.
func (c *Compactor) startBatchReader(ctx context.Context, stages *stageClock, lim *segread.Limiter,
	kind logdomain.SegmentKind, src *sourceOpen) (<-chan streamBatch, func()) {
	ch := make(chan streamBatch, 1)
	batches := streamBlockBatches(src.footer.AllBlocks(), c.streamBatchRawBytes())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(ch)
		for _, batch := range batches {
			var out streamBatch
			err := func() error {
				if err := lim.Acquire(ctx); err != nil {
					return err
				}
				defer lim.Release()
				return stages.measure(ctx, func(mctx context.Context) error {
					if kind == logdomain.SegmentLog {
						recs, rerr := glseg.ReadRawLogBlocks(mctx, src.reader, batch)
						out.logs = recs
						return rerr
					}
					spans, rerr := glseg.ReadRawSpanBlocks(mctx, src.reader, batch)
					out.spans = spans
					return rerr
				})
			}()
			if err != nil {
				out = streamBatch{err: err}
				select {
				case ch <- out:
				case <-ctx.Done():
				}
				return
			}
			select {
			case ch <- out:
			case <-ctx.Done():
				return
			}
		}
	}()
	return ch, wg.Wait
}

// advance loads batches until the cursor has a current row or the source is
// exhausted.
func (cur *streamCursor) advance(ctx context.Context, ch <-chan streamBatch) error {
	for {
		if cur.head() {
			return nil
		}
		if cur.done {
			return nil
		}
		select {
		case batch, ok := <-ch:
			if !ok {
				cur.done = true
				return nil
			}
			if batch.err != nil {
				return batch.err
			}
			cur.logs, cur.spans = batch.logs, batch.spans
			cur.pos = 0
			cur.checked = false
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// cursorHeap is a min-heap of the sources of a streaming merge, ordered by
// before (the segment sort key, source index as the final tie-break). It keeps
// the k-way merge at O(log k) comparisons per row.
type cursorHeap []*streamCursor

// push inserts cur and returns the new heap.
func (h cursorHeap) push(cur *streamCursor) cursorHeap {
	h = append(h, cur)
	for i := len(h) - 1; i > 0; {
		parent := (i - 1) / 2
		if !before(h[i], h[parent]) {
			break
		}
		h[i], h[parent] = h[parent], h[i]
		i = parent
	}
	return h
}

// fixRoot restores the heap order after the key of the root changed (its source
// advanced to the next row).
func (h cursorHeap) fixRoot() {
	for i := 0; ; {
		left, right, smallest := 2*i+1, 2*i+2, i
		if left < len(h) && before(h[left], h[smallest]) {
			smallest = left
		}
		if right < len(h) && before(h[right], h[smallest]) {
			smallest = right
		}
		if smallest == i {
			return
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
}

// popRoot removes the root by moving the last element to the top and sifting it
// down.
func (h cursorHeap) popRoot() cursorHeap {
	last := len(h) - 1
	h[0] = h[last]
	h[last] = nil
	h = h[:last]
	if len(h) > 0 {
		h.fixRoot()
	}
	return h
}

// mergeStreaming runs the streaming merge of one split and spools the result to a
// temp file. It returns errStreamOutOfOrder (wrapped) when a source is not
// sorted, so the caller can fall back to the legacy builder path.
func (c *Compactor) mergeStreaming(ctx context.Context, kind logdomain.SegmentKind, stages *stageClock,
	counted objstore.Store, sources []logdomain.ChunkManifest, opts glseg.Options) (string, *glseg.Meta, int64, error) {
	mergeCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Open every source first (bounded by read_concurrency, so the k footer or
	// whole-object GETs of the merge never exceed the read limit). The C1
	// whole-object read is kept for small sources, but only while the resident
	// bodies stay inside the merge's memory budget share: the k-way merge needs
	// all sources at once, unlike the sequential builder path.
	limiter := segread.NewLimiter(c.cfg.ReadConcurrency)
	opened := make([]*sourceOpen, len(sources))
	wholeRead := c.wholeReadPlan(sources)
	openErr := segread.ForEach(mergeCtx, limiter, len(sources), func(octx context.Context, i int) error {
		src, err := c.openSource(octx, counted, stages, kind, sources[i], wholeRead[i])
		if err != nil {
			return err
		}
		opened[i] = src
		return nil
	})
	if openErr != nil {
		return "", nil, 0, &stageError{stage: stageRead, err: openErr}
	}

	f, err := os.CreateTemp(c.cfg.TempDir, "golog-merge-*.glseg")
	if err != nil {
		return "", nil, 0, &stageError{stage: stageEncode, err: fmt.Errorf("create temp segment: %w", err)}
	}
	path := f.Name()
	cleanup := func() {
		cancel()
		_ = f.Close()
		_ = os.Remove(path)
	}

	var enc *glseg.StreamEncoder
	switch kind {
	case logdomain.SegmentLog:
		enc, err = glseg.NewLogStreamEncoder(opts, f)
	case logdomain.SegmentSpan:
		enc, err = glseg.NewSpanStreamEncoder(opts, f)
	default:
		cleanup()
		return "", nil, 0, &stageError{stage: stageEncode, err: fmt.Errorf("compactor: unknown segment kind %d", kind)}
	}
	if err != nil {
		cleanup()
		return "", nil, 0, &stageError{stage: stageEncode, err: fmt.Errorf("encode merged segment: %w", err)}
	}

	// One batch reader per source; cancelling mergeCtx stops all of them.
	cursors := make([]*streamCursor, len(sources))
	chans := make([]<-chan streamBatch, len(sources))
	waits := make([]func(), len(sources))
	for i := range sources {
		cursors[i] = &streamCursor{idx: i, m: sources[i]}
		chans[i], waits[i] = c.startBatchReader(mergeCtx, stages, limiter, kind, opened[i])
	}
	waitReaders := func() {
		for _, w := range waits {
			w()
		}
	}
	defer func() {
		cancel()
		waitReaders()
	}()

	// The k-way merge itself: a min-heap of the sources' current rows. Every
	// source stays in the heap while it has rows; the smallest head is written (or
	// skipped as an adjacent duplicate) and its source re-enters with its next row.
	h := make(cursorHeap, 0, len(cursors))
	for i := range cursors {
		cur := cursors[i]
		if err := cur.advance(mergeCtx, chans[i]); err != nil {
			cleanup()
			return "", nil, 0, &stageError{stage: stageRead, err: fmt.Errorf("source %q: %w", sources[i].SegmentID, err)}
		}
		if cur.head() {
			h = h.push(cur)
		}
	}

	var lastID int64
	var lastTrace, lastSpan string
	haveLast := false
	for len(h) > 0 {
		cur := h[0]
		if !cur.checked {
			if err := cur.checkOrder(); err != nil {
				cleanup()
				return "", nil, 0, &stageError{stage: stageRead, err: err}
			}
			cur.checked = true
		}
		id, trace, span := cur.dedupKey()
		dup := haveLast && id == lastID && trace == lastTrace && span == lastSpan
		if !dup {
			writeStart := time.Now()
			var werr error
			if kind == logdomain.SegmentLog {
				werr = enc.WriteRawLog(cur.logRow())
			} else {
				werr = enc.WriteRawSpan(cur.spanRow())
			}
			stages.add(stageEncode, time.Since(writeStart))
			if werr != nil {
				cleanup()
				if errors.Is(werr, glseg.ErrOutOfOrder) {
					// The merge order disagrees with the encoder's sort key: the
					// sources are not sorted the way the format requires.
					return "", nil, 0, &stageError{stage: stageEncode, err: fmt.Errorf("%w: %w", errStreamOutOfOrder, werr)}
				}
				return "", nil, 0, &stageError{stage: stageEncode, err: fmt.Errorf("encode merged segment: %w", werr)}
			}
			haveLast, lastID, lastTrace, lastSpan = true, id, trace, span
		}
		cur.pos++
		cur.checked = false
		if !cur.head() {
			if err := cur.advance(mergeCtx, chans[cur.idx]); err != nil {
				cleanup()
				return "", nil, 0, &stageError{stage: stageRead, err: fmt.Errorf("source %q: %w", sources[cur.idx].SegmentID, err)}
			}
		}
		if cur.head() {
			h.fixRoot()
		} else {
			h = h.popRoot()
		}
	}

	closeStart := time.Now()
	meta, size, err := enc.Close()
	stages.add(stageEncode, time.Since(closeStart))
	if err != nil {
		cleanup()
		return "", nil, 0, &stageError{stage: stageEncode, err: fmt.Errorf("encode merged segment: %w", err)}
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return "", nil, 0, &stageError{stage: stageEncode, err: fmt.Errorf("encode merged segment: %w", err)}
	}
	return path, meta, size, nil
}

// wholeReadPlan decides per source whether the streaming merge fetches it with
// one whole-object GET. Sources below whole_read_max_bytes qualify, but only
// while the resident whole bodies stay within the merge's budget share
// (compactor.max_inflight_raw_bytes, the same number the memory budget uses), so
// a k-way merge of many "small" sources cannot hold hundreds of MiB of bodies.
// Sources that do not qualify keep the ranged read (footer + block batches).
func (c *Compactor) wholeReadPlan(sources []logdomain.ChunkManifest) []bool {
	plan := make([]bool, len(sources))
	max := c.cfg.WholeReadMaxBytes
	if max <= 0 {
		return plan
	}
	cap := c.wholeReadResidentCap()
	var resident int64
	for i := range sources {
		s := sources[i]
		if s.StoredBytes <= 0 || s.StoredBytes > max {
			continue
		}
		if cap > 0 && resident+s.StoredBytes > cap {
			continue
		}
		resident += s.StoredBytes
		plan[i] = true
	}
	return plan
}

// wholeReadResidentCap is the largest sum of whole-object source bodies the
// streaming merge keeps resident. It is the merge memory budget, but never below
// compactor.whole_read_max_bytes: a split bigger than the budget runs alone
// anyway (memBudget.reserve), so a small budget must not push every source onto
// the ranged read.
func (c *Compactor) wholeReadResidentCap() int64 {
	cap := c.cfg.MaxInflightRawBytes
	if cap < c.cfg.WholeReadMaxBytes {
		cap = c.cfg.WholeReadMaxBytes
	}
	return cap
}

// streamReserve estimates the peak memory of a streaming merge of sources and is
// what the split reserves from the memory budget (the pre-C2 path reserved the
// whole uncompressed size, which the builder needed).
//
// Estimate:
//   - every source the whole-read plan accepts holds its stored body
//     (wholeReadPlan caps the sum at max_inflight_raw_bytes);
//   - every other source holds two decoded batches: 2 × block_raw_bytes (at
//     least streamBatchMinRawBytes) of NDJSON, times streamBatchResidentFactor
//     because the decoded rows are Go structs (~3× the NDJSON line);
//   - the encoder's distinct-key hash pairs grow with the rows, roughly one
//     pair per 40 raw bytes of NDJSON (~22 bytes per 40 bytes ≈ raw/2 worst case,
//     raw/8 measured on log data) and are additionally bounded by the token
//     Bloom saturation limit, so raw/8 capped at 64MiB.
func (c *Compactor) streamReserve(sources []logdomain.ChunkManifest) int64 {
	whole := c.wholeReadPlan(sources)
	var n int64
	for i := range sources {
		if whole[i] {
			n += sources[i].StoredBytes
			continue
		}
		n += streamBatchResidentFactor * 2 * c.streamBatchRawBytes()
	}
	var raw int64
	for i := range sources {
		if sources[i].RawBytes > 0 {
			raw += sources[i].RawBytes
		}
	}
	bloom := raw / 8
	if bloom > 64<<20 {
		bloom = 64 << 20
	}
	return n + bloom
}
