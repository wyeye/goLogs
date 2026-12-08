package compactor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// groupKey identifies the merge group of a segment: one kind, one service and one
// receive hour (docs/glseg.md §7, docs/storage.md §5).
type groupKey struct {
	kind     logdomain.SegmentKind
	service  string
	bucketUS int64
}

// groupRows groups the manifest rows by (kind, service, bucket). The members of
// every group are ordered by event time so splits are time-contiguous.
// mergeZstdLevel is the zstd level of merged segments. Merging runs in the
// background, off the ingest path, so it trades CPU for a better ratio than the
// level used when a segment is first sealed (glseg.DefaultZstdLevel). 7 maps to
// klauspost's SpeedBetterCompression tier.
const mergeZstdLevel = 7

func groupRows(rows []logdomain.ChunkManifest) map[groupKey][]logdomain.ChunkManifest {
	groups := make(map[groupKey][]logdomain.ChunkManifest)
	for _, m := range rows {
		k := groupKey{kind: m.Kind, service: m.Service, bucketUS: m.BucketStartUS}
		groups[k] = append(groups[k], m)
	}
	for k := range groups {
		members := groups[k]
		sort.SliceStable(members, func(i, j int) bool {
			if members[i].MinTsUS != members[j].MinTsUS {
				return members[i].MinTsUS < members[j].MinTsUS
			}
			if members[i].CreatedUS != members[j].CreatedUS {
				return members[i].CreatedUS < members[j].CreatedUS
			}
			return members[i].SegmentID < members[j].SegmentID
		})
	}
	return groups
}

// planSplits cuts a time-ordered group into time-contiguous splits whose
// uncompressed size stays below maxRaw (docs/storage.md §5: a merged segment
// targets 128~256MiB). A single oversized source forms a split of its own.
func planSplits(members []logdomain.ChunkManifest, maxRaw int64) [][]logdomain.ChunkManifest {
	if len(members) == 0 {
		return nil
	}
	var splits [][]logdomain.ChunkManifest
	cur := make([]logdomain.ChunkManifest, 0, len(members))
	var curBytes int64
	for _, m := range members {
		if len(cur) > 0 && maxRaw > 0 && curBytes+m.RawBytes > maxRaw {
			splits = append(splits, cur)
			cur = make([]logdomain.ChunkManifest, 0, len(members))
			curBytes = 0
		}
		cur = append(cur, m)
		curBytes += m.RawBytes
	}
	if len(cur) > 0 {
		splits = append(splits, cur)
	}
	return splits
}

// blockBatches splits the block table into read batches bounded by
// maxReadBatchBlocks and maxReadBatchBytes so a merge never holds a whole segment
// in memory.
func blockBatches(blocks []glseg.BlockRef) [][]glseg.BlockRef {
	var out [][]glseg.BlockRef
	var cur []glseg.BlockRef
	var curBytes int64
	for _, b := range blocks {
		if len(cur) > 0 && (len(cur) >= maxReadBatchBlocks || curBytes+b.CompLen > maxReadBatchBytes) {
			out = append(out, cur)
			cur = nil
			curBytes = 0
		}
		cur = append(cur, b)
		curBytes += b.CompLen
	}
	if len(cur) > 0 {
		out = append(out, cur)
	}
	return out
}

// mergeSplit merges the given time-ordered source segments into one new segment
// and commits it atomically with the COMPACTED marks of the sources. Sources are
// not deleted (the retention Janitor does that after the grace period,
// docs/glseg.md §7).
//
// The read side of the merge is a pipeline (docs/perf-design.md §4, C1): the
// sources are opened ahead of the consumer (whole-object read for small ones),
// the block batches of the current source are fetched and decoded concurrently,
// and the decoded rows still reach the builder strictly in source order and then
// block order, so the produced segment is byte-for-byte the one the serial read
// produced. The merge reserves its uncompressed size from the memory budget of
// the pool, so parallel merges cannot hold more builders than
// compactor.max_inflight_raw_bytes allows.
// mergeSplit merges the given time-ordered source segments into one new segment
// and commits it atomically with the COMPACTED marks of the sources. level is the
// manifest level of the produced segment (0 fresh, 1 early/open-hour merge, 2
// final merge).
func (c *Compactor) mergeSplit(ctx context.Context, kind logdomain.SegmentKind, sources []logdomain.ChunkManifest, level int) (logdomain.ChunkManifest, error) {
	start := time.Now()
	var zero logdomain.ChunkManifest
	if len(sources) == 0 {
		return zero, errors.New("compactor: empty source set")
	}
	if ctx == nil {
		return zero, errors.New("compactor: nil context")
	}
	c.setWorkersBusy(1)
	defer c.setWorkersBusy(-1)

	// Memory budget of the merge pool: the estimated peak memory of the streaming
	// merge is reserved before the first read, so parallel merges cannot hold more
	// than compactor.max_inflight_raw_bytes (C2 changed the estimate: the k-way
	// merge holds one block per source plus the distinct-key sets instead of the
	// whole merged raw size and the builder's seen map).
	reserved := c.streamReserve(sources)
	if err := c.budget.reserve(ctx, reserved); err != nil {
		return zero, err
	}
	defer c.budget.release(reserved)

	// Stage instrumentation (docs/perf-design.md §6.1): all reads go through a
	// counting store, so the merge can report how many object-store GETs it made
	// and how much of the wall time was network (read) versus decompression,
	// JSON decoding and Builder.Add (decode). A failed merge reports the stages
	// it reached.
	fetch := &fetchClock{inner: c.cfg.Store}
	counted := objstore.NewCounting(fetch)
	stages := newStageClock()
	defer func() {
		for _, stage := range mergeStages {
			if d, ok := stages.get(stage); ok {
				c.cfg.Metrics.StageDone(kind, stage, d)
			}
		}
		c.cfg.Metrics.GetsDone(kind, counted.GetRanges())
	}()

	sourceIDs := make([]string, len(sources))
	for i := range sources {
		sourceIDs[i] = sources[i].SegmentID
	}
	first := sources[0]
	for i := range sources {
		m := sources[i]
		if m.Service != first.Service || m.BucketStartUS != first.BucketStartUS || m.Kind != kind {
			return zero, fmt.Errorf("compactor: source %q does not belong to the group", m.SegmentID)
		}
	}
	opts := glseg.Options{
		Service:       first.Service,
		BucketStartUS: first.BucketStartUS,
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: c.cfg.BlockRawBytes,
		ZstdLevel:     mergeZstdLevel,
		CreatedUS:     c.cfg.Clock.Now().UTC().UnixMicro(),
		MergedFrom:    sourceIDs,
	}

	// Read and encode. The streaming k-way merge (C2) writes the sorted rows
	// straight into the segment encoder; when a source turns out not to be sorted
	// it cannot reproduce the builder's output, so this merge falls back to the
	// legacy path (which sorts, and therefore reads the sources again). The
	// fallback is counted and logged: it should never happen for segments written
	// by the Chunker/Compactor.
	path, meta, size, err := c.mergeStreaming(ctx, kind, stages, counted, sources, opts)
	if err != nil && errors.Is(err, errStreamOutOfOrder) {
		c.cfg.Metrics.StreamFallback(kind)
		c.cfg.Logger.Warn("source segments are not sorted: falling back to the builder merge path",
			"kind", kind.String(), "service", first.Service,
			"bucket_start_us", first.BucketStartUS, "sources", len(sources), "error", err)
		path, meta, size, err = c.mergeLegacy(ctx, kind, stages, counted, sources, opts)
	}
	if err != nil {
		return zero, err
	}
	defer func() { _ = os.Remove(path) }()

	key := glseg.ObjectKey(glsegKind(kind), meta.Service,
		kernel.TimeFromMicro(meta.BucketStartUS), c.cfg.BucketLocation, meta.SegmentID)
	putStart := time.Now()
	err = c.upload(ctx, key, path, size, meta)
	stages.set(stagePut, time.Since(putStart))
	if err != nil {
		return zero, &stageError{stage: stagePut, err: err}
	}
	verifyStart := time.Now()
	err = c.verify(ctx, counted, key, size, meta)
	stages.set(stageVerify, time.Since(verifyStart))
	if err != nil {
		return zero, &stageError{stage: stageVerify, err: err}
	}

	merged := logdomain.ChunkManifest{
		SegmentID:     meta.SegmentID,
		Kind:          kind,
		Service:       meta.Service,
		BucketStartUS: meta.BucketStartUS,
		MinTsUS:       meta.MinTsUS,
		MaxTsUS:       meta.MaxTsUS,
		MinRecvUS:     meta.MinRecvUS,
		MaxRecvUS:     meta.MaxRecvUS,
		RowCount:      meta.Rows,
		RawBytes:      meta.RawBytes,
		StoredBytes:   size,
		FooterLen:     meta.FooterLen,
		S3Key:         key,
		FormatVersion: int(meta.FormatVersion),
		State:         logdomain.ChunkCommitted,
		CreatedUS:     meta.CreatedUS,
		Level:         level,
	}
	manifestStart := time.Now()
	err = c.cfg.Manifest.CommitCompaction(ctx, merged, sourceIDs)
	stages.set(stageManifest, time.Since(manifestStart))
	if err != nil {
		// Nothing is visible yet. When the sources expired between the read and
		// the commit (R1-026) the merge must not re-publish them, and the object
		// we already uploaded has to go: it would otherwise linger as an orphan
		// until the GC's age rule (2h) collects it. Other failures leave the
		// object behind on purpose — the manifest transaction may still have
		// half-committed on a client timeout, and the GC is the safe cleaner.
		if errors.Is(err, logdomain.ErrSourcesChanged) {
			if delErr := c.cfg.Store.Delete(ctx, key); delErr != nil && !errors.Is(delErr, objstore.ErrNotFound) {
				c.cfg.Logger.Warn("delete merged segment of a rejected compaction",
					"key", key, "error", delErr)
			}
		}
		return zero, &stageError{stage: stageManifest, err: err}
	}
	c.cfg.Metrics.GroupMerged(kind, level, len(sources), meta.Rows, meta.RawBytes, size, time.Since(start))
	return merged, nil
}

// mergeLegacy is the pre-C2 merge path, kept as the fallback for a split whose
// sources are not sorted: the decoded rows of every source (source order, then
// block order) go into a glseg builder, which de-duplicates by record id /
// (trace_id, span_id), sorts and encodes the whole segment. Its output is
// exactly what the Compactor produced before C2 (byte for byte), so the fallback
// cannot change a segment's content.
func (c *Compactor) mergeLegacy(ctx context.Context, kind logdomain.SegmentKind, stages *stageClock,
	counted objstore.Store, sources []logdomain.ChunkManifest, opts glseg.Options) (string, *glseg.Meta, int64, error) {
	var (
		logBuilder  *glseg.LogBuilder
		spanBuilder *glseg.SpanBuilder
	)
	switch kind {
	case logdomain.SegmentLog:
		logBuilder = glseg.NewLogBuilder(opts)
	case logdomain.SegmentSpan:
		spanBuilder = glseg.NewSpanBuilder(opts)
	default:
		return "", nil, 0, &stageError{stage: stageEncode, err: fmt.Errorf("compactor: unknown segment kind %d", kind)}
	}

	// Source read-ahead: the following sources are opened while the current one
	// is decoded; the tokens bound how many opened sources (which for a
	// whole-object read are whole source bodies) are held at once.
	pre := newSourcePrefetcher(ctx, len(sources), c.cfg.ReadAhead, func(pctx context.Context, i int) (*sourceOpen, error) {
		return c.openSource(pctx, counted, stages, kind, sources[i], c.shouldWholeRead(sources[i]))
	})
	defer pre.close()
	readLimiter := segread.NewLimiter(c.cfg.ReadConcurrency)
	for i := range sources {
		res, err := pre.next(i)
		if err != nil {
			return "", nil, 0, &stageError{stage: stageRead, err: err}
		}
		if res.err != nil {
			return "", nil, 0, &stageError{stage: stageRead, err: fmt.Errorf("source %q: %w", sources[i].SegmentID, res.err)}
		}
		addErr := c.addSource(ctx, stages, readLimiter, kind, res.src, logBuilder, spanBuilder)
		pre.release()
		if addErr != nil {
			return "", nil, 0, &stageError{stage: stageRead, err: fmt.Errorf("source %q: %w", sources[i].SegmentID, addErr)}
		}
	}

	encStart := time.Now()
	path, meta, size, err := c.encodeMerged(kind, logBuilder, spanBuilder)
	stages.set(stageEncode, time.Since(encStart))
	if err != nil {
		return "", nil, 0, &stageError{stage: stageEncode, err: err}
	}
	return path, meta, size, nil
}

// encodeMerged spools the merged builder into a temp file.
func (c *Compactor) encodeMerged(kind logdomain.SegmentKind, logBuilder *glseg.LogBuilder, spanBuilder *glseg.SpanBuilder) (path string, meta *glseg.Meta, size int64, err error) {
	f, err := os.CreateTemp(c.cfg.TempDir, "golog-merge-*.glseg")
	if err != nil {
		return "", nil, 0, fmt.Errorf("create temp segment: %w", err)
	}
	path = f.Name()
	if kind == logdomain.SegmentLog {
		meta, size, err = logBuilder.Encode(f)
	} else {
		meta, size, err = spanBuilder.Encode(f)
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(path)
		return "", nil, 0, fmt.Errorf("encode merged segment: %w", err)
	}
	return path, meta, size, nil
}

// upload PUTs the spooled merged segment.
func (c *Compactor) upload(ctx context.Context, key, path string, size int64, meta *glseg.Meta) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open spooled segment: %w", err)
	}
	defer func() { _ = f.Close() }()
	return c.cfg.Store.Put(ctx, key, f, size, objectMeta(meta))
}

// verify checks the uploaded object: the stored size matches the local file and
// the footer parses and agrees with the encoded metadata (docs/glseg.md §7).
// st is the instrumented store of the merge, so the footer read of the
// verification is counted and timed with the other reads.
func (c *Compactor) verify(ctx context.Context, st objstore.Store, key string, size int64, meta *glseg.Meta) error {
	info, err := st.Head(ctx, key)
	if err != nil {
		return fmt.Errorf("head %q: %w", key, err)
	}
	if info.Size != size {
		return fmt.Errorf("object %q size %d != local size %d", key, info.Size, size)
	}
	footer, err := glseg.ReadFooter(ctx, segread.NewObjectReader(st, key, size), glseg.WithFooterLen(meta.FooterLen))
	if err != nil {
		return fmt.Errorf("read footer of %q: %w", key, err)
	}
	if footer.FooterLen() != meta.FooterLen {
		return fmt.Errorf("object %q footer length %d != encoded %d", key, footer.FooterLen(), meta.FooterLen)
	}
	if footer.Meta.SegmentID != meta.SegmentID || footer.Meta.Rows != meta.Rows || footer.Meta.RawBytes != meta.RawBytes {
		return fmt.Errorf("object %q footer (id=%q rows=%d raw=%d) disagrees with the encoded metadata (id=%q rows=%d raw=%d)",
			key, footer.Meta.SegmentID, footer.Meta.Rows, footer.Meta.RawBytes, meta.SegmentID, meta.Rows, meta.RawBytes)
	}
	if len(footer.Meta.MergedFrom) != len(meta.MergedFrom) {
		return fmt.Errorf("object %q footer merged_from %v != %v", key, footer.Meta.MergedFrom, meta.MergedFrom)
	}
	return nil
}
