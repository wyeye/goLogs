package chunker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testTZ is the bucket_tz the chunker tests use.
var testTZ = mustLoadLocation("Asia/Shanghai")

func mustLoadLocation(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return loc
}

// testLogger returns a logger that discards everything; tests do not assert on
// log output.
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// wideRange covers every fixture record (guarded so the bucket pre-filter
// arithmetic cannot overflow).
var wideRange = kernel.MustTimeRange(-4_000_000_000_000_000_000, 4_000_000_000_000_000_000)

// testEnv bundles the in-memory fakes a chunker test drives.
type testEnv struct {
	t       *testing.T
	buf     buffer.Buffer
	store   objstore.Store
	realSt  *objstore.Memory
	man     domain.ChunkManifestRepository
	realMan *memory.Manifest
	clock   *kernel.FakeClock
	metrics *metricsRec
	dir     string
	logger  *slog.Logger
}

// newTestEnv builds the fakes with a clock fixed at start.
func newTestEnv(t *testing.T, partitions int, start time.Time) *testEnv {
	t.Helper()
	realStore := objstore.NewMemory()
	clock := kernel.NewFakeClock(start)
	// The manifest fake fills updated_us from the chunker clock.
	realMan := memory.NewManifest(func() int64 { return clock.Now().UnixMicro() })
	return &testEnv{
		t:       t,
		buf:     buffer.NewMemory(partitions),
		store:   realStore,
		realSt:  realStore,
		man:     realMan,
		realMan: realMan,
		clock:   clock,
		metrics: &metricsRec{},
		dir:     t.TempDir(),
		logger:  testLogger(),
	}
}

// config returns a Config with test-friendly defaults.
func (e *testEnv) config() Config {
	return Config{
		Buffer:                e.buf,
		Store:                 e.store,
		Manifest:              e.man,
		NodeID:                "node-a",
		BucketLocation:        testTZ,
		SegmentTargetRawBytes: 1 << 20,
		SegmentMaxAge:         time.Hour,
		BlockRawBytes:         32 << 10,
		MaxOpenRawBytes:       8 << 20,
		// A tiny per-builder overhead keeps the raw-byte pressure rule the one
		// the existing tests exercise; the overhead accounting has its own test
		// (TestBuilderOverheadCountsTowardsPressure, R1-029).
		BuilderOverheadBytes: 1,
		MaxOpenBuilders:      DefaultMaxOpenBuilders,
		MaxPendingBuilders:   DefaultMaxPendingBuilders,
		MaxPendingSpoolBytes: DefaultMaxPendingSpoolBytes,
		ReadBatch:            64,
		ReadBlock:            5 * time.Millisecond,
		LeaseTTL:             time.Second,
		TempDir:              e.dir,
		UploadRetries:        3,
		UploadBackoff:        time.Millisecond,
		Clock:                e.clock,
		Logger:               e.logger,
		Metrics:              e.metrics,
	}
}

// configWithDeadLetter returns a config whose poison entries go to sink.
func (e *testEnv) configWithDeadLetter(sink DeadLetterSink) Config {
	cfg := e.config()
	cfg.DeadLetter = sink
	return cfg
}

// startNew creates a chunker from cfg and starts it.
func (e *testEnv) startNew(cfg Config) (*Chunker, func() error) {
	e.t.Helper()
	c, err := New(cfg)
	require.NoError(e.t, err)
	return e.startExisting(c)
}

// startExisting starts Run in a goroutine.
func (e *testEnv) startExisting(c *Chunker) (*Chunker, func() error) {
	e.t.Helper()
	return runChunker(e.t, c)
}

// runChunker starts Run in a goroutine. stop cancels the run and returns Run's
// error (it is idempotent and always called in the test cleanup).
func runChunker(t *testing.T, c *Chunker) (*Chunker, func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	var (
		once   sync.Once
		result error
	)
	stop := func() error {
		once.Do(func() {
			cancel()
			select {
			case result = <-done:
			case <-time.After(15 * time.Second):
				t.Error("chunker Run did not return after cancel")
			}
		})
		return result
	}
	t.Cleanup(func() { _ = stop() })
	return c, stop
}

// appendLogs appends one log entry.
func (e *testEnv) appendLogs(partition int, service string, recvUS int64, recs ...domain.LogRecord) string {
	e.t.Helper()
	payload := marshalNDJSON(e.t, recs)
	id, err := e.buf.Append(context.Background(), partition, buffer.Entry{
		Kind: buffer.KindLog, Service: service, RecvUS: recvUS, Count: len(recs), Payload: payload,
	})
	require.NoError(e.t, err)
	return id
}

// appendSpans appends one span entry.
func (e *testEnv) appendSpans(partition int, service string, recvUS int64, spans ...tracingdomain.Span) string {
	e.t.Helper()
	payload := marshalNDJSON(e.t, spans)
	id, err := e.buf.Append(context.Background(), partition, buffer.Entry{
		Kind: buffer.KindSpan, Service: service, RecvUS: recvUS, Count: len(spans), Payload: payload,
	})
	require.NoError(e.t, err)
	return id
}

// appendRaw appends an entry with a raw payload.
func (e *testEnv) appendRaw(partition int, kind buffer.Kind, service string, recvUS int64, payload []byte, count int) string {
	e.t.Helper()
	id, err := e.buf.Append(context.Background(), partition, buffer.Entry{
		Kind: kind, Service: service, RecvUS: recvUS, Count: count, Payload: payload,
	})
	require.NoError(e.t, err)
	return id
}

// marshalNDJSON renders one record per line.
func marshalNDJSON[T any](t *testing.T, rows []T) []byte {
	t.Helper()
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	for i := range rows {
		require.NoError(t, enc.Encode(&rows[i]))
	}
	return b.Bytes()
}

// pendingEntries returns the number of read-but-unacked chunker entries.
func (e *testEnv) pendingEntries() int64 {
	st, err := e.buf.Stats(context.Background())
	require.NoError(e.t, err)
	var n int64
	for _, p := range st.Partitions {
		if g, ok := p.Groups[GroupName]; ok {
			n += g.Pending
		}
	}
	return n
}

// manifests returns every COMMITTED segment of both kinds.
func (e *testEnv) manifests() []domain.ChunkManifest {
	e.t.Helper()
	var out []domain.ChunkManifest
	for _, kind := range []domain.SegmentKind{domain.SegmentLog, domain.SegmentSpan} {
		rows, err := e.man.Find(context.Background(), domain.ManifestQuery{Kind: kind, Range: wideRange})
		require.NoError(e.t, err)
		out = append(out, rows...)
	}
	return out
}

// readLogs reads every committed log segment back through glseg and checks the
// manifest row against the segment footer.
func (e *testEnv) readLogs() []domain.LogRecord {
	e.t.Helper()
	var out []domain.LogRecord
	for _, m := range e.manifests() {
		if m.Kind != domain.SegmentLog {
			continue
		}
		f := e.footer(m)
		recs, err := glseg.ReadLogBlocks(context.Background(), e.reader(m), f.AllBlocks())
		require.NoError(e.t, err)
		out = append(out, recs...)
	}
	return out
}

// readSpans reads every committed span segment back through glseg.
func (e *testEnv) readSpans() []tracingdomain.Span {
	e.t.Helper()
	var out []tracingdomain.Span
	for _, m := range e.manifests() {
		if m.Kind != domain.SegmentSpan {
			continue
		}
		f := e.footer(m)
		spans, err := glseg.ReadSpanBlocks(context.Background(), e.reader(m), f.AllBlocks())
		require.NoError(e.t, err)
		out = append(out, spans...)
	}
	return out
}

// reader wraps a manifest row as a glseg RangeReader.
func (e *testEnv) reader(m domain.ChunkManifest) glseg.RangeReader {
	return &objectRangeReader{store: e.store, key: m.S3Key, size: m.StoredBytes}
}

// footer reads and validates the footer of a committed segment and asserts it
// agrees with the manifest row.
func (e *testEnv) footer(m domain.ChunkManifest) *glseg.Footer {
	e.t.Helper()
	info, err := e.store.Head(context.Background(), m.S3Key)
	require.NoError(e.t, err)
	require.Equal(e.t, m.StoredBytes, info.Size, "manifest stored_bytes must equal the object size")
	require.Equal(e.t, strconv.Itoa(int(glseg.FormatVersion)), info.Meta["golog-format"])
	require.Equal(e.t, m.Kind.String(), info.Meta["golog-kind"])

	f, err := glseg.ReadFooter(context.Background(), e.reader(m))
	require.NoError(e.t, err)
	require.Equal(e.t, m.SegmentID, f.Meta.SegmentID)
	require.Equal(e.t, glsegKind(m.Kind), f.Meta.Kind)
	require.Equal(e.t, m.Service, f.Meta.Service)
	require.Equal(e.t, m.BucketStartUS, f.Meta.BucketStartUS)
	require.Equal(e.t, m.RowCount, f.Meta.Rows)
	require.Equal(e.t, m.RawBytes, f.Meta.RawBytes)
	require.Equal(e.t, m.MinTsUS, f.Meta.MinTsUS)
	require.Equal(e.t, m.MaxTsUS, f.Meta.MaxTsUS)
	require.Equal(e.t, m.MinRecvUS, f.Meta.MinRecvUS)
	require.Equal(e.t, m.MaxRecvUS, f.Meta.MaxRecvUS)
	require.Equal(e.t, int(m.FormatVersion), int(f.Meta.FormatVersion))
	require.Equal(e.t, m.CreatedUS, f.Meta.CreatedUS)
	if m.SourcePartition == nil {
		require.Nil(e.t, f.Meta.Source, "a merged segment carries merged_from instead of source")
	} else {
		require.NotNil(e.t, f.Meta.Source)
		require.Equal(e.t, *m.SourcePartition, f.Meta.Source.Partition)
		require.Equal(e.t, m.SourceEntryFrom, f.Meta.Source.EntryFrom)
		require.Equal(e.t, m.SourceEntryTo, f.Meta.Source.EntryTo)
	}
	return f
}

// waitFor polls cond until it is true or fails the test (10s timeout).
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	waitForWithin(t, 10*time.Second, what, cond)
}

// waitForWithin polls cond until it is true or the timeout expires.
func waitForWithin(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// flushUntilQuiet flushes repeatedly until no builder is open and every entry is
// acknowledged. A partition worker may add rows to a fresh builder while
// FlushAll snapshots the open set, so one flush is not enough in general.
func (e *testEnv) flushUntilQuiet(c *Chunker, timeout time.Duration) {
	e.t.Helper()
	waitForWithin(e.t, timeout, "the flush to commit everything", func() bool {
		if err := c.FlushAll(context.Background()); err != nil {
			e.t.Fatalf("FlushAll: %v", err)
		}
		return c.OpenBuilders() == 0 && e.pendingEntries() == 0
	})
}

// waitQuiet waits until every builder is committed and every entry is acked.
func (e *testEnv) waitQuiet(c *Chunker, wantSegments int) {
	e.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if c.OpenBuilders() == 0 && c.OpenRawBytes() == 0 &&
			e.pendingEntries() == 0 && len(e.manifests()) >= wantSegments {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	e.t.Fatalf("timed out: openBuilders=%d openRaw=%d pending=%d segments=%d (want >= %d)",
		c.OpenBuilders(), c.OpenRawBytes(), e.pendingEntries(), len(e.manifests()), wantSegments)
}

// mkLog builds a log record of roughly 110 NDJSON bytes.
func mkLog(id int64, service string, tsUS, recvUS int64) domain.LogRecord {
	return domain.LogRecord{
		ID:      kernel.RecordID(id),
		TsUS:    tsUS,
		RecvUS:  recvUS,
		Level:   kernel.LevelInfo,
		Service: service,
		Msg:     "request handled successfully with a reasonably long message payload",
		Logger:  "c.a.OrderService",
		Thread:  "worker-1",
	}
}

// mkSpan builds a span of roughly 130 NDJSON bytes.
func mkSpan(trace kernel.TraceID, span kernel.SpanID, service string, startUS, recvUS int64) tracingdomain.Span {
	return tracingdomain.Span{
		TraceID:    trace,
		SpanID:     span,
		Service:    service,
		Name:       "POST /orders",
		Kind:       tracingdomain.KindServer,
		StartUS:    startUS,
		DurationUS: 1200,
		Status:     tracingdomain.StatusOK,
		RecvUS:     recvUS,
	}
}

// metricsRec records the chunker metrics.
type metricsRec struct {
	mu        sync.Mutex
	commits   []committedSegment
	failures  []failedSegment
	opens     map[domain.SegmentKind]int64
	lag       map[buffer.Kind]int
	entries   int
	reads     int
	malformed int
}

type committedSegment struct {
	kind          domain.SegmentKind
	rows, raw     int64
	stored        int64
	durationNanos time.Duration
}

type failedSegment struct {
	kind  domain.SegmentKind
	stage string
}

func (m *metricsRec) EntriesRead(_ buffer.Kind, entries, records, malformed int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reads += entries
	m.entries += records
	m.malformed += malformed
}

// readCount returns the number of entries read so far.
func (m *metricsRec) readCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reads
}

// malformedCount returns the number of undecodable lines reported so far.
func (m *metricsRec) malformedCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.malformed
}

func (m *metricsRec) SegmentCommitted(kind domain.SegmentKind, rows, rawBytes, storedBytes int64, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commits = append(m.commits, committedSegment{kind: kind, rows: rows, raw: rawBytes, stored: storedBytes, durationNanos: d})
}

func (m *metricsRec) SegmentFailed(kind domain.SegmentKind, stage string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failures = append(m.failures, failedSegment{kind: kind, stage: stage})
}

func (m *metricsRec) OpenBytes(kind domain.SegmentKind, bytes int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.opens == nil {
		m.opens = map[domain.SegmentKind]int64{}
	}
	m.opens[kind] = bytes
}

func (m *metricsRec) AckLag(kind buffer.Kind, entries int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lag == nil {
		m.lag = map[buffer.Kind]int{}
	}
	m.lag[kind] = entries
}

// commitCount returns the number of SegmentCommitted calls.
func (m *metricsRec) commitCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.commits)
}

// failureStages returns the recorded failed stages.
func (m *metricsRec) failureStages() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, len(m.failures))
	for i, f := range m.failures {
		out[i] = f.stage
	}
	return out
}

// eventLog records the ordering of side effects.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(e string) {
	l.mu.Lock()
	l.events = append(l.events, e)
	l.mu.Unlock()
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

// first returns the index of the first event starting with prefix (-1 if none).
func (l *eventLog) first(prefix string) int {
	for i, e := range l.snapshot() {
		if len(e) >= len(prefix) && e[:len(prefix)] == prefix {
			return i
		}
	}
	return -1
}

// hookStore wraps an objstore.Store to inject failures and record the protocol
// order.
type hookStore struct {
	inner objstore.Store
	log   *eventLog

	mu        sync.Mutex
	puts      int
	failPuts  int // the first failPuts Puts fail
	heads     int
	bumpHeads int // the first bumpHeads Heads report size+bumpBy
	bumpBy    int64
}

var errInjectedStore = errors.New("chunker test: injected store failure")

func newHookStore(inner objstore.Store, log *eventLog) *hookStore {
	return &hookStore{inner: inner, log: log}
}

func (s *hookStore) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	s.mu.Lock()
	s.puts++
	fail := s.puts <= s.failPuts
	s.mu.Unlock()
	s.log.add("put:" + key)
	if fail {
		return errInjectedStore
	}
	return s.inner.Put(ctx, key, body, size, meta)
}

func (s *hookStore) Head(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	s.mu.Lock()
	s.heads++
	bump := s.heads <= s.bumpHeads
	bumpBy := s.bumpBy
	s.mu.Unlock()
	s.log.add("head:" + key)
	info, err := s.inner.Head(ctx, key)
	if err != nil {
		return info, err
	}
	if bump && info.Size > 0 {
		info.Size += bumpBy
	}
	return info, nil
}

func (s *hookStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	s.log.add("get:" + key)
	return s.inner.GetRange(ctx, key, off, length)
}

func (s *hookStore) Delete(ctx context.Context, key string) error { return s.inner.Delete(ctx, key) }

func (s *hookStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectInfo) error) error {
	return s.inner.List(ctx, prefix, fn)
}

// hookManifest wraps a manifest repository to record inserts and to fail after
// a successful insert (simulating a crash between "manifest inserted" and
// "entries acknowledged").
type hookManifest struct {
	inner     domain.ChunkManifestRepository
	log       *eventLog
	mu        sync.Mutex
	inserts   int
	failAfter int // the first failAfter Insert calls return an error after inserting
}

func newHookManifest(inner domain.ChunkManifestRepository, log *eventLog) *hookManifest {
	return &hookManifest{inner: inner, log: log}
}

func (m *hookManifest) Insert(ctx context.Context, c domain.ChunkManifest) error {
	m.log.add("insert:" + c.SegmentID)
	err := m.inner.Insert(ctx, c)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.inserts++
	fail := m.inserts <= m.failAfter
	m.mu.Unlock()
	if fail {
		return errInjectedStore
	}
	return nil
}

func (m *hookManifest) Get(ctx context.Context, id string) (*domain.ChunkManifest, error) {
	return m.inner.Get(ctx, id)
}

func (m *hookManifest) Find(ctx context.Context, q domain.ManifestQuery) ([]domain.ChunkManifest, error) {
	return m.inner.Find(ctx, q)
}

func (m *hookManifest) ListCompactable(ctx context.Context, kind domain.SegmentKind, before int64, limit int) ([]domain.ChunkManifest, error) {
	return m.inner.ListCompactable(ctx, kind, before, limit)
}

func (m *hookManifest) CommitCompaction(ctx context.Context, merged domain.ChunkManifest, sources []string) error {
	return m.inner.CommitCompaction(ctx, merged, sources)
}

func (m *hookManifest) ListExpired(ctx context.Context, kind domain.SegmentKind, before int64, limit int) ([]domain.ChunkManifest, error) {
	return m.inner.ListExpired(ctx, kind, before, limit)
}

func (m *hookManifest) MarkExpired(ctx context.Context, ids []string) error {
	return m.inner.MarkExpired(ctx, ids)
}

func (m *hookManifest) ClaimExpired(ctx context.Context, listed domain.ChunkManifest, graceCutoffUS, claimedUS int64) (domain.ExpireClaim, bool, error) {
	return m.inner.ClaimExpired(ctx, listed, graceCutoffUS, claimedUS)
}

func (m *hookManifest) RevertExpired(ctx context.Context, claim domain.ExpireClaim) error {
	return m.inner.RevertExpired(ctx, claim)
}

func (m *hookManifest) ListCompactedBefore(ctx context.Context, updatedBeforeUS int64, limit int) ([]domain.ChunkManifest, error) {
	return m.inner.ListCompactedBefore(ctx, updatedBeforeUS, limit)
}

// hookBuffer wraps a Buffer so the ack calls are recorded.
type hookBuffer struct {
	buffer.Buffer
	log *eventLog
}

func newHookBuffer(inner buffer.Buffer, log *eventLog) *hookBuffer {
	return &hookBuffer{Buffer: inner, log: log}
}

func (b *hookBuffer) NewConsumer(group string, partition int, name string) (buffer.Consumer, error) {
	c, err := b.Buffer.NewConsumer(group, partition, name)
	if err != nil {
		return nil, err
	}
	return &hookConsumer{Consumer: c, log: b.log}, nil
}

type hookConsumer struct {
	buffer.Consumer
	log *eventLog
}

func (c *hookConsumer) Ack(ctx context.Context, ids ...string) error {
	c.log.add("ack")
	return c.Consumer.Ack(ctx, ids...)
}

// idsOf returns the record ids of recs.
func idsOf(recs []domain.LogRecord) []int64 {
	out := make([]int64, len(recs))
	for i := range recs {
		out[i] = int64(recs[i].ID)
	}
	return out
}

// uniqueSorted returns the sorted distinct values of ids.
func uniqueSorted(ids []int64) []int64 {
	seen := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		seen[id] = struct{}{}
	}
	out := make([]int64, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sortInt64(out)
	return out
}

// sortInt64 sorts v ascending.
func sortInt64(v []int64) {
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
}
