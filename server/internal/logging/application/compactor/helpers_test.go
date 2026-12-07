package compactor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const (
	svc       = "order-svc"
	otherSvc  = "pay-svc"
	secUS     = int64(1_000_000)
	blockSize = 4 << 10
)

var bucketUS = time.Date(2025, 1, 1, 3, 0, 0, 0, time.UTC).UnixMicro()

var traceA = kernel.TraceID("0af7651916cd43dd8448eb211c80319c")

// countingStore wraps objstore.Memory and counts reads and deletes so tests can
// check what the compactor and the GC touched.
type countingStore struct {
	inner *objstore.Memory

	mu      sync.Mutex
	reads   map[string]int
	deletes []string
}

func newCountingStore() *countingStore {
	return &countingStore{inner: objstore.NewMemory(), reads: map[string]int{}}
}

var _ objstore.Store = (*countingStore)(nil)

func (s *countingStore) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	return s.inner.Put(ctx, key, body, size, meta)
}

func (s *countingStore) Head(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	return s.inner.Head(ctx, key)
}

func (s *countingStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	s.mu.Lock()
	s.reads[key]++
	s.mu.Unlock()
	return s.inner.GetRange(ctx, key, off, length)
}

func (s *countingStore) Delete(ctx context.Context, key string) error {
	s.mu.Lock()
	s.deletes = append(s.deletes, key)
	s.mu.Unlock()
	return s.inner.Delete(ctx, key)
}

func (s *countingStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectInfo) error) error {
	return s.inner.List(ctx, prefix, fn)
}

func (s *countingStore) deletedKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.deletes...)
}

func (s *countingStore) readCount(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads[key]
}

// hasObject reports whether key exists in the store.
func (s *countingStore) hasObject(t *testing.T, key string) bool {
	t.Helper()
	_, err := s.inner.Head(context.Background(), key)
	if err == nil {
		return true
	}
	return false
}

// fixture is a compactor over an in-memory store plus manifest.
type fixture struct {
	t        *testing.T
	store    *countingStore
	manifest *memory.Manifest
	clock    *kernel.FakeClock
	c        *Compactor
	totalID  int
	// partition, when set, is stored as the source_partition of the next
	// inserted segment (addLogSegmentFrom).
	partition *int
	// createdUS, when set, overrides the creation (seal) time of the next
	// inserted segment (addLogSegmentSealedAt).
	createdUS *int64
}

func newFixture(t *testing.T, mutate ...func(*Config)) *fixture {
	t.Helper()
	f := &fixture{
		t:     t,
		store: newCountingStore(),
		// The default clock is 90 minutes after the bucket hour ended, i.e. well
		// past SettleAfter.
		clock: kernel.NewFakeClock(time.Date(2025, 1, 1, 4, 30, 0, 0, time.UTC)),
	}
	// ModTimes follow the fake clock so the GC's age rule is deterministic.
	f.store.inner.SetClock(func() time.Time { return f.clock.Now() })
	f.manifest = memory.NewManifest(func() int64 { return f.clock.Now().UnixMicro() })
	cfg := Config{
		Manifest:       f.manifest,
		Store:          f.store,
		BucketLocation: time.UTC,
		Clock:          f.clock,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		TempDir:        t.TempDir(),
	}
	for _, m := range mutate {
		if m != nil {
			m(&cfg)
		}
	}
	c, err := New(cfg)
	require.NoError(t, err)
	f.c = c
	return f
}

// logRec builds a log record with a fresh id.
func (f *fixture) logRec(tsUS int64, level kernel.Level, service, msg string) logdomain.LogRecord {
	f.totalID++
	return logdomain.LogRecord{
		ID:       kernel.RecordID(900000 + f.totalID),
		TsUS:     tsUS,
		RecvUS:   tsUS + secUS,
		Level:    level,
		Service:  service,
		Instance: "pod-1",
		Msg:      msg,
	}
}

// addLogSegment encodes and stores one log segment and inserts its manifest row.
func (f *fixture) addLogSegment(service string, bucket int64, recs []logdomain.LogRecord) logdomain.ChunkManifest {
	f.t.Helper()
	b := glseg.NewLogBuilder(glseg.Options{
		Service:       service,
		BucketStartUS: bucket,
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: blockSize,
		CreatedUS:     bucket,
	})
	for _, rec := range recs {
		b.Add(rec)
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(f.t, err)
	return f.commitSegment(logdomain.SegmentLog, meta, size, buf.Bytes())
}

// addLogSegmentFrom stores one log segment that came from the given buffer
// partition, so tests can pin that compaction groups are not keyed by partition.
func (f *fixture) addLogSegmentFrom(partition int, service string, bucket int64, recs []logdomain.LogRecord) logdomain.ChunkManifest {
	f.t.Helper()
	f.partition = &partition
	defer func() { f.partition = nil }()
	return f.addLogSegment(service, bucket, recs)
}

// addLogSegmentSealedAt stores one log segment with an explicit seal time and
// source partition, so a test can model the per-rollover segments the Chunker
// produces for one (service, receive hour) group.
func (f *fixture) addLogSegmentSealedAt(service string, bucket, createdUS int64, partition int, recs []logdomain.LogRecord) logdomain.ChunkManifest {
	f.t.Helper()
	f.createdUS = &createdUS
	f.partition = &partition
	defer func() {
		f.createdUS = nil
		f.partition = nil
	}()
	return f.addLogSegment(service, bucket, recs)
}

// addSpanSegment encodes and stores one span segment and inserts its manifest row.
func (f *fixture) addSpanSegment(service string, bucket int64, spans []tracingdomain.Span) logdomain.ChunkManifest {
	f.t.Helper()
	b := glseg.NewSpanBuilder(glseg.Options{
		Service:       service,
		BucketStartUS: bucket,
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: blockSize,
		CreatedUS:     bucket,
	})
	for _, s := range spans {
		b.Add(s)
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(f.t, err)
	return f.commitSegment(logdomain.SegmentSpan, meta, size, buf.Bytes())
}

// commitSegment uploads the encoded segment and inserts its manifest row.
func (f *fixture) commitSegment(kind logdomain.SegmentKind, meta *glseg.Meta, size int64, body []byte) logdomain.ChunkManifest {
	f.t.Helper()
	key := glseg.ObjectKey(glsegKind(kind), meta.Service, kernel.TimeFromMicro(meta.BucketStartUS), time.UTC, meta.SegmentID)
	require.NoError(f.t, f.store.Put(context.Background(), key, bytes.NewReader(body), size, objectMeta(meta)))
	row := logdomain.ChunkManifest{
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
		StoredBytes:     size,
		S3Key:           key,
		FormatVersion:   int(meta.FormatVersion),
		CreatedUS:       meta.CreatedUS,
		SourcePartition: f.partition,
	}
	require.NoError(f.t, f.manifest.Insert(context.Background(), row))
	stored, err := f.manifest.Get(context.Background(), row.SegmentID)
	require.NoError(f.t, err)
	return *stored
}

// readLogSegment returns every log record of a segment object.
func (f *fixture) readLogSegment(row logdomain.ChunkManifest) []logdomain.LogRecord {
	f.t.Helper()
	rb := newTestReader(f.t, f.store, row.S3Key, row.StoredBytes)
	footer, err := glseg.ReadFooter(context.Background(), rb)
	require.NoError(f.t, err)
	recs, err := glseg.ReadLogBlocks(context.Background(), rb, footer.AllBlocks())
	require.NoError(f.t, err)
	return recs
}

// readSpanSegment returns every span of a segment object.
func (f *fixture) readSpanSegment(row logdomain.ChunkManifest) []tracingdomain.Span {
	f.t.Helper()
	rb := newTestReader(f.t, f.store, row.S3Key, row.StoredBytes)
	footer, err := glseg.ReadFooter(context.Background(), rb)
	require.NoError(f.t, err)
	spans, err := glseg.ReadSpanBlocks(context.Background(), rb, footer.AllBlocks())
	require.NoError(f.t, err)
	return spans
}

// visible returns the COMMITTED manifest rows of a kind.
func (f *fixture) visible(t *testing.T, kind logdomain.SegmentKind) []logdomain.ChunkManifest {
	t.Helper()
	rows, err := f.manifest.Find(context.Background(), logdomain.ManifestQuery{
		Kind:  kind,
		Range: mustRange(t, bucketUS-48*hourUS, bucketUS+48*hourUS),
	})
	require.NoError(t, err)
	return rows
}

// stateOf returns the state and superseded_by of a segment row.
func (f *fixture) stateOf(t *testing.T, id string) (logdomain.ChunkState, string) {
	t.Helper()
	row, err := f.manifest.Get(context.Background(), id)
	require.NoError(t, err)
	return row.State, row.SupersededBy
}

// mustRange builds a time range.
func mustRange(t *testing.T, fromUS, toUS int64) kernel.TimeRange {
	t.Helper()
	r, err := kernel.NewTimeRange(fromUS, toUS)
	require.NoError(t, err)
	return r
}

// newTestReader adapts a stored object to glseg.RangeReader.
func newTestReader(t *testing.T, st objstore.Store, key string, size int64) glseg.RangeReader {
	t.Helper()
	return &testReader{st: st, key: key, size: size}
}

// testReader is a glseg.RangeReader over an objstore object; it mirrors
// segread.NewObjectReader so the compactor tests read with the same bounds
// checks.
type testReader struct {
	st   objstore.Store
	key  string
	size int64
}

func (r *testReader) Size() int64 { return r.size }

func (r *testReader) ReadRange(ctx context.Context, off, length int64) ([]byte, error) {
	if length < 0 {
		length = r.size - off
	}
	if off < 0 || length < 0 || off+length > r.size {
		return nil, fmt.Errorf("range [%d,%d) outside object of %d bytes", off, off+length, r.size)
	}
	data, err := objstore.ReadRangeBytes(ctx, r.st, r.key, off, length)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != length {
		return nil, fmt.Errorf("short read: got %d of %d bytes", len(data), length)
	}
	return data, nil
}

// failingManifest wraps a manifest repository and fails CommitCompaction a
// configurable number of times (crash simulation).
type failingManifest struct {
	logdomain.ChunkManifestRepository
	mu       sync.Mutex
	failures int
	commits  int
}

func (m *failingManifest) CommitCompaction(ctx context.Context, merged logdomain.ChunkManifest, sourceIDs []string) error {
	m.mu.Lock()
	if m.failures > 0 {
		m.failures--
		m.mu.Unlock()
		return fmt.Errorf("injected commit failure")
	}
	m.commits++
	m.mu.Unlock()
	return m.ChunkManifestRepository.CommitCompaction(ctx, merged, sourceIDs)
}

// span builds a span.
func span(trace kernel.TraceID, n int, service string, startUS int64) tracingdomain.Span {
	return tracingdomain.Span{
		TraceID:    trace,
		SpanID:     kernel.SpanID(fmt.Sprintf("%016x", n)),
		Service:    service,
		Instance:   "pod-1",
		Name:       "operation",
		Kind:       tracingdomain.KindServer,
		StartUS:    startUS,
		DurationUS: 1000,
		RecvUS:     startUS + 10,
	}
}
