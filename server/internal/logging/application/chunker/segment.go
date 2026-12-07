package chunker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// builderKey identifies one open segment builder: all records of one kind, one
// service and one receive hour coming from one partition. Builders are
// deliberately not merged across partitions: each partition worker owns its
// own, and the Compactor merges small segments later (docs/glseg.md §7).
type builderKey struct {
	partition     int
	kind          domain.SegmentKind
	service       string
	bucketStartUS int64
}

// acker acknowledges buffer entries. It is resolved from the current consumer of
// the partition at commit time, never captured in a builder (HI-07/N-04).
type acker func(ctx context.Context, ids ...string) error

// preparedSegment is the encoded segment spooled to a local file. It is built
// once per seal (so the segment id survives every retry, docs/glseg.md §7) and
// removed after the commit succeeded.
type preparedSegment struct {
	path string
	size int64
	meta *glseg.Meta
}

// segmentBuilder accumulates the rows of one (kind, service, bucket) group. It
// is mutated under mu, which makes sealing safe from any goroutine: an adder
// either gets its rows in before the seal starts or is redirected to a fresh
// builder, never dropped.
type segmentBuilder struct {
	key builderKey
	// mu guards the fields below.
	mu      sync.Mutex
	log     *glseg.LogBuilder
	span    *glseg.SpanBuilder
	entries []string
	seen    map[string]struct{}
	// oldestRecvUS is the receive time of the oldest buffered entry; it drives
	// the SegmentMaxAge seal.
	oldestRecvUS int64
	// rows is the number of rows added; glseg de-duplicates record ids, so it
	// can be smaller than the number of records decoded for this builder.
	rows int
	// createdUS is when the builder was opened; it orders the builders for the
	// MaxOpenBuilders pressure valve (R1-029).
	createdUS int64
	// dropped is set once the rows were spooled to the segment file and taken out
	// of the memory accounting, so a failed commit costs one temp file instead of
	// a temp file plus an in-memory copy of the rows (R1-003).
	dropped bool
	// sealing is set once the seal started; no further rows are accepted.
	sealing bool
	// prepared is the spooled segment, kept across upload retries.
	prepared *preparedSegment
	// source is the DurableBuffer position recorded in the segment footer. It is
	// allocated once and filled in as entries arrive (glseg.Options.Source is a
	// pointer, so the footer sees the final value at encode time).
	source *glseg.Source
}

func newSegmentBuilder(key builderKey, cfg Config, nowUS int64) *segmentBuilder {
	opts := glseg.Options{
		Service:       key.service,
		BucketStartUS: key.bucketStartUS,
		// The segment id is generated when the builder is opened (one builder is
		// sealed into exactly one segment) so that it survives every retry.
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: cfg.BlockRawBytes,
		CreatedUS:     nowUS,
	}
	source := &glseg.Source{Partition: key.partition}
	opts.Source = source
	b := &segmentBuilder{
		key:       key,
		seen:      make(map[string]struct{}, 8),
		source:    source,
		createdUS: nowUS,
	}
	switch key.kind {
	case domain.SegmentLog:
		b.log = glseg.NewLogBuilder(opts)
	case domain.SegmentSpan:
		b.span = glseg.NewSpanBuilder(opts)
	}
	return b
}

// glsegKind maps the manifest kind onto the glseg kind.
func glsegKind(k domain.SegmentKind) glseg.Kind {
	if k == domain.SegmentSpan {
		return glseg.KindSpan
	}
	return glseg.KindLog
}

// addLogRecords adds log records; the caller must hold b.mu.
func (b *segmentBuilder) addLogRecords(recs []domain.LogRecord) {
	if b.log == nil {
		return
	}
	for i := range recs {
		before := b.log.Len()
		b.log.Add(recs[i])
		b.rows += b.log.Len() - before
	}
}

// addSpans adds spans; the caller must hold b.mu.
func (b *segmentBuilder) addSpans(spans []tracingdomain.Span) {
	if b.span == nil {
		return
	}
	for i := range spans {
		before := b.span.Len()
		b.span.Add(spans[i])
		b.rows += b.span.Len() - before
	}
}

// rawBytes returns the current NDJSON size of the builder.
func (b *segmentBuilder) rawBytes() int {
	if b.log != nil {
		return b.log.RawBytes()
	}
	if b.span != nil {
		return b.span.RawBytes()
	}
	return 0
}

// addEntry records that the buffer entry id fed this builder and reports whether
// it was new for this builder. An entry that carried records for several services
// is recorded in every builder it fed and therefore acknowledged only by the last
// of them (see Chunker ackCommitted, R1-006).
func (b *segmentBuilder) addEntry(id string, recvUS int64) bool {
	if _, ok := b.seen[id]; ok {
		return false
	}
	b.seen[id] = struct{}{}
	b.entries = append(b.entries, id)
	if b.source.EntryFrom == "" {
		b.source.EntryFrom = id
	}
	b.source.EntryTo = id
	if b.oldestRecvUS == 0 || recvUS < b.oldestRecvUS {
		b.oldestRecvUS = recvUS
	}
	return true
}

// dropRows frees the in-memory rows of a spooled builder and returns the number
// of NDJSON bytes that have to leave the open-bytes accounting. The caller must
// hold b.mu. The rows still exist in the spool file, so the commit can be retried
// from there (R1-003).
func (b *segmentBuilder) dropRows() int64 {
	raw := int64(b.rawBytes())
	if b.log != nil {
		b.log.Reset()
	}
	if b.span != nil {
		b.span.Reset()
	}
	b.dropped = true
	return raw
}

// reset drops the buffered rows once the segment is committed.
func (b *segmentBuilder) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.entries = nil
	b.seen = make(map[string]struct{}, 8)
	b.rows = 0
	b.oldestRecvUS = 0
	b.prepared = nil
	b.dropped = false
	if b.log != nil {
		b.log.Reset()
	}
	if b.span != nil {
		b.span.Reset()
	}
}

// encode spools the sealed builder into a temporary file. The segment id and
// creation time were fixed when the builder was opened.
func (b *segmentBuilder) encode(dir string) (*preparedSegment, error) {
	f, err := os.CreateTemp(dir, spoolFilePrefix+"*"+spoolFileSuffix)
	if err != nil {
		return nil, fmt.Errorf("chunker: create temp segment: %w", err)
	}
	path := f.Name()
	var meta *glseg.Meta
	var size int64
	if b.log != nil {
		meta, size, err = b.log.Encode(f)
	} else {
		meta, size, err = b.span.Encode(f)
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(path)
		return nil, fmt.Errorf("chunker: encode segment: %w", err)
	}
	return &preparedSegment{path: path, size: size, meta: meta}, nil
}

// commitError tags a commit failure with the stage that failed.
type commitError struct {
	stage string
	err   error
}

func (e *commitError) Error() string { return "chunker: " + e.stage + ": " + e.err.Error() }

func (e *commitError) Unwrap() error { return e.err }

// stageOf returns the commit stage of err ("seal" for untagged errors).
func stageOf(err error) string {
	var ce *commitError
	if errors.As(err, &ce) {
		return ce.stage
	}
	return "seal"
}

// objectRangeReader adapts an objstore.Store object to glseg.RangeReader so the
// commit protocol can verify the uploaded footer (docs/glseg.md §7).
type objectRangeReader struct {
	store objstore.Store
	key   string
	size  int64
}

// Size implements glseg.RangeReader.
func (r *objectRangeReader) Size() int64 { return r.size }

// ReadRange implements glseg.RangeReader.
func (r *objectRangeReader) ReadRange(ctx context.Context, off, length int64) ([]byte, error) {
	if length < 0 {
		length = r.size - off
	}
	if off < 0 || length < 0 || off+length > r.size {
		return nil, fmt.Errorf("chunker: range [%d,%d) outside object of %d bytes", off, off+length, r.size)
	}
	data, err := objstore.ReadRangeBytes(ctx, r.store, r.key, off, length)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != length {
		return nil, fmt.Errorf("chunker: short range read: got %d of %d bytes", len(data), length)
	}
	return data, nil
}

// commitWithRetries runs the commit protocol of docs/glseg.md §7 for one sealed
// builder: encode to a temp file, PUT, VERIFY, INSERT the manifest row, ACK the
// entries, remove the temp file. Upload/verify/manifest failures are retried
// with the same segment id; the caller keeps the builder (and therefore the
// entries) when every attempt failed.
func (c *Chunker) commitWithRetries(ctx context.Context, b *segmentBuilder) error {
	start := time.Now()
	kind := b.key.kind

	b.mu.Lock()
	if b.rows == 0 && b.prepared == nil {
		// Defensive: a builder without rows (all records were duplicates) has
		// nothing to store; its entries can be acknowledged right away.
		ids := append([]string(nil), b.entries...)
		partition := b.key.partition
		b.mu.Unlock()
		ac, owned := c.ackerFor(partition)
		if !owned && len(ids) > 0 {
			return &commitError{stage: stageAck, err: errPartitionLost}
		}
		if err := c.ackCommitted(ctx, partition, ac, ids); err != nil {
			return &commitError{stage: stageAck, err: err}
		}
		return nil
	}
	// A builder of a partition that is no longer owned must not upload anything:
	// its entries stay pending and the new owner re-reads them (HI-07/N-04).
	if len(b.entries) > 0 && !c.ownsPartition(b.key.partition) {
		b.mu.Unlock()
		return &commitError{stage: stageAck, err: errPartitionLost}
	}
	var dropped int64
	if b.prepared == nil {
		prepared, err := b.encode(c.spoolDirPath())
		if err != nil {
			b.mu.Unlock()
			return &commitError{stage: stageEncode, err: err}
		}
		b.prepared = prepared
		// The spool file is now the only copy of the rows. Dropping the in-memory
		// builder makes a failed commit cost one temp file instead of two copies
		// and takes its bytes out of the pressure gauges (R1-003).
		dropped = b.dropRows()
	}
	prepared := b.prepared
	meta := prepared.meta
	rows, raw := meta.Rows, meta.RawBytes
	first, last := "", ""
	if len(b.entries) > 0 {
		first, last = b.entries[0], b.entries[len(b.entries)-1]
	}
	ids := append([]string(nil), b.entries...)
	partition := b.key.partition
	b.mu.Unlock()
	if dropped != 0 {
		c.rawAdd(kind, -dropped)
	}

	key := glseg.ObjectKey(glsegKind(kind), b.key.service,
		kernel.TimeFromMicro(b.key.bucketStartUS), c.loc, meta.SegmentID)
	// A freshly sealed segment is compaction level 0 (C2 tiered compaction, the
	// early and final merges write level 1 and 2: docs/storage.md §3.2.1).
	m := domain.ChunkManifest{
		SegmentID:       meta.SegmentID,
		Kind:            kind,
		Service:         meta.Service,
		BucketStartUS:   meta.BucketStartUS,
		MinTsUS:         meta.MinTsUS,
		MaxTsUS:         meta.MaxTsUS,
		MinRecvUS:       meta.MinRecvUS,
		MaxRecvUS:       meta.MaxRecvUS,
		RowCount:        meta.Rows,
		RawBytes:        meta.RawBytes,
		StoredBytes:     prepared.size,
		FooterLen:       meta.FooterLen,
		S3Key:           key,
		FormatVersion:   int(meta.FormatVersion),
		State:           domain.ChunkCommitted,
		Level:           0,
		SourcePartition: &partition,
		SourceEntryFrom: first,
		SourceEntryTo:   last,
		CreatedUS:       meta.CreatedUS,
	}

	attempts := max(c.cfg.UploadRetries, 1)
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			if err := sleepCtx(ctx, c.uploadBackoff(attempt), maxUploadBackoff); err != nil {
				return &commitError{stage: stageOf(lastErr), err: errors.Join(lastErr, err)}
			}
		}
		err := c.uploadCommitAck(ctx, key, prepared, m, partition, ids)
		if err == nil {
			c.metrics.SegmentCommitted(kind, rows, raw, prepared.size, time.Since(start))
			c.log.Debug("segment committed",
				"segment_id", meta.SegmentID, "kind", kind.String(),
				"service", b.key.service, "rows", rows, "raw_bytes", raw,
				"stored_bytes", prepared.size, "attempt", attempt+1,
				"duration", time.Since(start))
			return nil
		}
		lastErr = err
		c.metrics.SegmentFailed(kind, stageOf(err))
		c.log.Warn("segment commit attempt failed",
			"segment_id", meta.SegmentID, "kind", kind.String(),
			"service", b.key.service, "attempt", attempt+1, "error", err)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return &commitError{stage: stageOf(err), err: errors.Join(err, ctxErr)}
		}
		if !c.ownsPartition(partition) {
			return &commitError{stage: stageOf(err), err: errors.Join(err, errPartitionLost)}
		}
	}
	return lastErr
}

// uploadCommitAck performs steps 3-7 of the commit protocol (PUT, VERIFY,
// manifest insert, ack, temp file removal). The ack only covers the entries whose
// last builder committed (R1-006); its acker comes from the partition's current
// consumer, so a lease takeover between the seal and the ack cannot pin refs
// through a closed consumer (HI-07/N-04).
func (c *Chunker) uploadCommitAck(ctx context.Context, key string, p *preparedSegment, m domain.ChunkManifest, partition int, ids []string) error {
	if err := c.putSegment(ctx, key, p); err != nil {
		return &commitError{stage: stagePut, err: err}
	}
	if err := c.verifySegment(ctx, key, p); err != nil {
		return &commitError{stage: stageVerify, err: err}
	}
	if err := c.cfg.Manifest.Insert(ctx, m); err != nil {
		// The row already carries the state; the repository forces COMMITTED.
		return &commitError{stage: stageManifest, err: err}
	}
	ac, owned := c.ackerFor(partition)
	if !owned && len(ids) > 0 {
		return &commitError{stage: stageAck, err: errPartitionLost}
	}
	if err := c.ackCommitted(ctx, partition, ac, ids); err != nil {
		return &commitError{stage: stageAck, err: err}
	}
	if err := os.Remove(p.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		c.log.Warn("remove temp segment", "path", p.path, "error", err)
	}
	return nil
}

// putSegment uploads the spooled file (step 3).
func (c *Chunker) putSegment(ctx context.Context, key string, p *preparedSegment) error {
	f, err := os.Open(p.path)
	if err != nil {
		return fmt.Errorf("open spooled segment: %w", err)
	}
	defer func() { _ = f.Close() }()
	meta := map[string]string{
		"golog-format": strconv.Itoa(int(p.meta.FormatVersion)),
		"golog-kind":   string(p.meta.Kind),
		"golog-rows":   strconv.FormatInt(p.meta.Rows, 10),
	}
	return c.cfg.Store.Put(ctx, key, f, p.size, meta)
}

// verifySegment checks the uploaded object (step 4): the stored size matches the
// local file, the footer parses and its metadata agrees with the file we
// encoded.
func (c *Chunker) verifySegment(ctx context.Context, key string, p *preparedSegment) error {
	info, err := c.cfg.Store.Head(ctx, key)
	if err != nil {
		return fmt.Errorf("head %q: %w", key, err)
	}
	if info.Size != p.size {
		return fmt.Errorf("object %q size %d != local size %d", key, info.Size, p.size)
	}
	if v, ok := info.Meta["golog-kind"]; ok && v != string(p.meta.Kind) {
		return fmt.Errorf("object %q kind %q != %q", key, v, p.meta.Kind)
	}
	reader := &objectRangeReader{store: c.cfg.Store, key: key, size: info.Size}
	footer, err := glseg.ReadFooter(ctx, reader, glseg.WithFooterLen(p.meta.FooterLen))
	if err != nil {
		return fmt.Errorf("read footer of %q: %w", key, err)
	}
	if footer.FooterLen() != p.meta.FooterLen {
		return fmt.Errorf("object %q footer length %d != encoded %d", key, footer.FooterLen(), p.meta.FooterLen)
	}
	if footer.Meta.SegmentID != p.meta.SegmentID {
		return fmt.Errorf("object %q segment_id %q != %q", key, footer.Meta.SegmentID, p.meta.SegmentID)
	}
	if footer.Meta.Rows != p.meta.Rows {
		return fmt.Errorf("object %q rows %d != %d", key, footer.Meta.Rows, p.meta.Rows)
	}
	return nil
}

// uploadBackoff returns the delay before retry attempt (1-based).
func (c *Chunker) uploadBackoff(attempt int) time.Duration {
	d := c.cfg.UploadBackoff
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= maxUploadBackoff {
			return maxUploadBackoff
		}
	}
	if d > maxUploadBackoff {
		return maxUploadBackoff
	}
	return d
}

// sleepCtx waits d (clamped to max) or until ctx is done.
func sleepCtx(ctx context.Context, d, max time.Duration) error {
	if d <= 0 {
		d = time.Millisecond
	}
	if d > max {
		d = max
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
