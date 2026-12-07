package cold

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// baseUS is the event time the fixtures hang off (2025-01-01T03:00:00Z, an
// exact hour boundary).
var baseUS = time.Date(2025, 1, 1, 3, 0, 0, 0, time.UTC).UnixMicro()

const (
	hourUS = int64(3600) * 1_000_000
	secUS  = int64(1_000_000)
	// smallBlockBytes keeps test segments small on purpose: COMMON.md §2b warns
	// that this host may corrupt large contiguous copies.
	smallBlockBytes = 8 << 10
)

// countingStore wraps an objstore.Memory and records the reads a query performs.
// It is how the tests prove early termination (a pruned group is read for its
// footer only) and the concurrency bound (max in-flight GetRange calls).
type countingStore struct {
	inner *objstore.Memory

	mu          sync.Mutex
	reads       int
	perKey      map[string]int
	inflight    int
	maxInflight int
	// delay slows every GetRange down so overlapping reads are observable.
	delay time.Duration
	// hook runs before every GetRange (after the counters were updated).
	hook func(ctx context.Context, key string, off, length int64) error
}

func newCountingStore() *countingStore {
	return &countingStore{inner: objstore.NewMemory(), perKey: map[string]int{}}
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
	s.reads++
	s.perKey[key]++
	s.inflight++
	if s.inflight > s.maxInflight {
		s.maxInflight = s.inflight
	}
	delay := s.delay
	hook := s.hook
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.inflight--
		s.mu.Unlock()
	}()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if hook != nil {
		if err := hook(ctx, key, off, length); err != nil {
			return nil, err
		}
	}
	return s.inner.GetRange(ctx, key, off, length)
}

func (s *countingStore) Delete(ctx context.Context, key string) error {
	return s.inner.Delete(ctx, key)
}

func (s *countingStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectInfo) error) error {
	return s.inner.List(ctx, prefix, fn)
}

// resetReads clears the read counters (the stored objects are kept).
func (s *countingStore) resetReads() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads = 0
	s.perKey = map[string]int{}
	s.maxInflight = 0
}

func (s *countingStore) readsOf(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.perKey[key]
}

func (s *countingStore) totalReads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

func (s *countingStore) peakConcurrency() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxInflight
}

// segSpec describes one segment of the fixture.
type segSpec struct {
	service  string
	bucketUS int64 // receive-hour bucket start
	records  []logdomain.LogRecord
	// blockRawBytes targets the block size; 0 means smallBlockBytes.
	blockRawBytes int
	// footerLen overrides the manifest footer_len hint (0 keeps the encoded
	// value); unknownFooterLen writes 0 ("unknown") instead.
	footerLen        int64
	unknownFooterLen bool
}

// fixture is a set of committed segments in an in-memory store plus the manifest
// rows describing them, mimicking the chunker commit protocol
// (docs/glseg.md §7).
type fixture struct {
	t        testing.TB
	store    *countingStore
	manifest *memory.Manifest
	clock    *kernel.FakeClock
	reader   *Reader
	bucket   *time.Location
	// all is every record written, including crash-replay duplicates, in
	// insertion order.
	all []logdomain.LogRecord
	// segs are the segment ids in write order with their object key.
	keys map[string]string // segment id -> object key
}

// newFixture builds the segments and returns a reader over them.
func newFixture(t testing.TB, specs []segSpec, mutate ...func(*Config)) *fixture {
	t.Helper()
	f := &fixture{
		t:        t,
		store:    newCountingStore(),
		manifest: memory.NewManifest(nil),
		clock:    kernel.NewFakeClock(time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)),
		bucket:   time.UTC,
		keys:     map[string]string{},
	}
	for _, spec := range specs {
		f.addSegment(spec)
	}
	cfg := Config{
		Manifest:        f.manifest,
		Store:           f.store,
		Concurrency:     8,
		FooterCacheSize: 64,
		Clock:           f.clock,
		Logger:          testLogger(t),
	}
	for _, m := range mutate {
		if m != nil {
			m(&cfg)
		}
	}
	r, err := New(cfg)
	require.NoError(t, err)
	f.reader = r
	return f
}

// addSegment encodes and uploads one segment and inserts its manifest row.
func (f *fixture) addSegment(spec segSpec) string {
	f.t.Helper()
	blockRaw := spec.blockRawBytes
	if blockRaw == 0 {
		blockRaw = smallBlockBytes
	}
	opts := glseg.Options{
		Service:       spec.service,
		BucketStartUS: spec.bucketUS,
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: blockRaw,
		CreatedUS:     spec.bucketUS,
	}
	b := glseg.NewLogBuilder(opts)
	for _, rec := range spec.records {
		b.Add(rec)
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(f.t, err)
	require.Equal(f.t, int64(buf.Len()), size)

	key := glseg.ObjectKey(glseg.KindLog, spec.service, kernel.TimeFromMicro(spec.bucketUS), f.bucket, meta.SegmentID)
	require.NoError(f.t, f.store.Put(context.Background(), key, bytes.NewReader(buf.Bytes()), size, map[string]string{
		"golog-format": "1",
		"golog-kind":   string(meta.Kind),
	}))
	// The manifest hint is the encoded footer length (F1) unless the spec asks for
	// an unknown or deliberately wrong one.
	footerLen := meta.FooterLen
	if spec.unknownFooterLen {
		footerLen = 0
	} else if spec.footerLen != 0 {
		footerLen = spec.footerLen
	}
	require.NoError(f.t, f.manifest.Insert(context.Background(), logdomain.ChunkManifest{
		SegmentID:     meta.SegmentID,
		Kind:          logdomain.SegmentLog,
		Service:       meta.Service,
		BucketStartUS: meta.BucketStartUS,
		MinTsUS:       meta.MinTsUS,
		MaxTsUS:       meta.MaxTsUS,
		MinRecvUS:     meta.MinRecvUS,
		MaxRecvUS:     meta.MaxRecvUS,
		RowCount:      meta.Rows,
		RawBytes:      meta.RawBytes,
		StoredBytes:   size,
		FooterLen:     footerLen,
		S3Key:         key,
		FormatVersion: int(meta.FormatVersion),
		CreatedUS:     meta.CreatedUS,
	}))
	f.all = append(f.all, spec.records...)
	f.keys[meta.SegmentID] = key
	return meta.SegmentID
}

// keyOf returns the object key of the segment id.
func (f *fixture) keyOf(segID string) string { return f.keys[segID] }

// logRec builds a log record. id must be positive (it is a snowflake id).
func logRec(id int64, tsUS int64, level kernel.Level, service, instance, msg string) logdomain.LogRecord {
	return logdomain.LogRecord{
		ID:       kernel.RecordID(id),
		TsUS:     tsUS,
		RecvUS:   tsUS + secUS,
		Level:    level,
		Service:  service,
		Instance: instance,
		Msg:      msg,
	}
}

// withTrace sets the trace/span ids of a record.
func withTrace(rec logdomain.LogRecord, trace kernel.TraceID, span kernel.SpanID) logdomain.LogRecord {
	rec.TraceID, rec.SpanID = trace, span
	return rec
}

// withError sets the structured error of a record.
func withError(rec logdomain.LogRecord, typ, msg string) logdomain.LogRecord {
	rec.Error = &logdomain.ErrorInfo{Type: typ, Message: msg}
	return rec
}

// oracle applies q to all records of the fixture without any segment mechanics:
// it is the reference implementation the planned reader is compared against.
func oracle(recs []logdomain.LogRecord, q logdomain.LogQuery) []logdomain.LogRecord {
	q = q.WithDefaults()
	desc := q.Order == logdomain.OrderDesc
	seen := make(map[kernel.RecordID]struct{}, len(recs))
	out := make([]logdomain.LogRecord, 0, len(recs))
	for _, rec := range recs {
		if _, ok := seen[rec.ID]; ok {
			continue
		}
		if !oracleMatches(rec, q, desc) {
			continue
		}
		seen[rec.ID] = struct{}{}
		out = append(out, rec)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].TsUS != out[j].TsUS {
			if desc {
				return out[i].TsUS > out[j].TsUS
			}
			return out[i].TsUS < out[j].TsUS
		}
		if desc {
			return out[i].ID > out[j].ID
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func oracleMatches(rec logdomain.LogRecord, q logdomain.LogQuery, desc bool) bool {
	if rec.TsUS < q.Range.FromUS() || rec.TsUS >= q.Range.ToUS() {
		return false
	}
	if len(q.Services) > 0 {
		ok := false
		for _, s := range q.Services {
			if s == rec.Service {
				ok = true
			}
		}
		if !ok {
			return false
		}
	}
	if q.Instance != "" && rec.Instance != q.Instance {
		return false
	}
	if q.LevelMin != 0 && rec.Level < q.LevelMin {
		return false
	}
	if q.TraceID != "" && rec.TraceID != q.TraceID {
		return false
	}
	if q.SpanID != "" && rec.SpanID != q.SpanID {
		return false
	}
	if q.After != nil {
		if rec.TsUS == q.After.TsUS {
			if desc && rec.ID >= q.After.ID {
				return false
			}
			if !desc && rec.ID <= q.After.ID {
				return false
			}
		} else if desc && rec.TsUS > q.After.TsUS {
			return false
		} else if !desc && rec.TsUS < q.After.TsUS {
			return false
		}
	}
	if q.Keywords != nil {
		var typ, msg string
		if rec.Error != nil {
			typ, msg = rec.Error.Type, rec.Error.Message
		}
		if !q.Keywords.Match(rec.Msg, typ, msg) {
			return false
		}
	}
	return true
}

// searchAll pages through the whole result set with the given page size and
// returns every item in order.
func searchAll(t *testing.T, r *Reader, q logdomain.LogQuery, limit int, budget kernel.ScanBudget) []logdomain.LogRecord {
	t.Helper()
	q.Limit = limit
	var out []logdomain.LogRecord
	var after *logdomain.LogPosition
	for page := 0; ; page++ {
		require.Less(t, page, 100, "pagination did not terminate")
		q.After = after
		res, stats, err := r.Search(t.Context(), q, budget)
		require.NoError(t, err)
		require.False(t, stats.Truncated)
		out = append(out, res.Items...)
		if !res.HasMore {
			return out
		}
		require.NotEmpty(t, res.Items, "HasMore without items")
		last := res.Items[len(res.Items)-1]
		after = &logdomain.LogPosition{TsUS: last.TsUS, ID: last.ID}
	}
}

// mustKeywords parses a keyword expression.
func mustKeywords(t testing.TB, q string) *textindex.KeywordQuery {
	t.Helper()
	kq, err := textindex.ParseKeywords(q)
	require.NoError(t, err)
	return kq
}

// mustRange builds a time range.
func mustRange(t testing.TB, fromUS, toUS int64) kernel.TimeRange {
	t.Helper()
	r, err := kernel.NewTimeRange(fromUS, toUS)
	require.NoError(t, err)
	return r
}

// testLogger returns a logger that swallows everything (tests assert on results,
// not on logs).
func testLogger(tb testing.TB) *slog.Logger {
	tb.Helper()
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// segIDsOf returns the segment ids of a spec list, for readability of assertions.
func (f *fixture) segIDList() []string {
	ids := make([]string, 0, len(f.keys))
	for id := range f.keys {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// newestSegment returns the segment id with the latest event time.
func (f *fixture) newestSegment(t *testing.T) string {
	t.Helper()
	rows, err := f.manifest.Find(context.Background(), logdomain.ManifestQuery{
		Kind:  logdomain.SegmentLog,
		Range: mustRange(t, baseUS, baseUS+48*hourUS),
	})
	require.NoError(t, err)
	require.NotEmpty(t, rows)
	newest := rows[0]
	for _, m := range rows {
		if m.MinTsUS > newest.MinTsUS {
			newest = m
		}
	}
	return newest.SegmentID
}

// describe renders a record for failure messages.
func describe(rec logdomain.LogRecord) string {
	return fmt.Sprintf("{%s ts=%d lvl=%s svc=%s msg=%q}", rec.ID, rec.TsUS, rec.Level, rec.Service, rec.Msg)
}

func describeAll(recs []logdomain.LogRecord) string {
	var b bytes.Buffer
	for _, rec := range recs {
		fmt.Fprintln(&b, describe(rec))
	}
	return b.String()
}

// recordingFindManifest records the manifest query and can return a forced
// candidate page, so the cold reader's candidate limit can be tested without
// building 20k segments.
type recordingFindManifest struct {
	*memory.Manifest
	mu     sync.Mutex
	last   logdomain.ManifestQuery
	forced []logdomain.ChunkManifest
}

func (m *recordingFindManifest) Find(ctx context.Context, q logdomain.ManifestQuery) ([]logdomain.ChunkManifest, error) {
	m.mu.Lock()
	m.last = q
	forced := m.forced
	m.mu.Unlock()
	if forced != nil {
		return append([]logdomain.ChunkManifest(nil), forced...), nil
	}
	return m.Manifest.Find(ctx, q)
}

func (m *recordingFindManifest) lastQuery() logdomain.ManifestQuery {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.last
}

// HI-11: the candidate Find gets an explicit Limit = guard+1, and a repository
// page larger than the guard is reported as BudgetExceededError instead of being
// silently clipped at the repository's default (which drops the newest rows).
func TestSearchCandidateLimitIsExplicitAndTruncationIsReported(t *testing.T) {
	f, rng := standardFixture(t, nil)
	rec := &recordingFindManifest{Manifest: f.manifest}
	f.reader.cfg.Manifest = rec
	q := logdomain.LogQuery{Range: rng, Keywords: mustKeywords(t, "payment")}
	setForced := func(n int) {
		forced := make([]logdomain.ChunkManifest, n)
		for i := range forced {
			forced[i] = logdomain.ChunkManifest{SegmentID: fmt.Sprintf("f%05d", i), Kind: logdomain.SegmentLog}
		}
		rec.mu.Lock()
		rec.forced = forced
		rec.mu.Unlock()
	}

	// MaxSegments=1 allows MaxSegments*4 = 4 footers; a page of 5 candidates is
	// more than the guard and must be rejected before any object is read.
	setForced(5)
	_, _, err := f.reader.Search(t.Context(), q, kernel.ScanBudget{MaxSegments: 1})
	var budgetErr *kernel.BudgetExceededError
	require.ErrorAs(t, err, &budgetErr)
	require.Equal(t, 5, rec.lastQuery().Limit, "Limit must be MaxSegments*4 + 1")
	require.Equal(t, 5, budgetErr.EstimatedSegments)

	// Without a segment budget the repository still clips at its default; the
	// reader must turn that implicit truncation into an error, never a page that
	// silently lost the newest candidates.
	setForced(logdomain.DefaultQueryLimit + 1)
	_, _, err = f.reader.Search(t.Context(), q, kernel.ScanBudget{})
	require.ErrorAs(t, err, &budgetErr)
	require.Equal(t, logdomain.DefaultQueryLimit+1, budgetErr.EstimatedSegments)
	require.Equal(t, logdomain.DefaultQueryLimit+1, rec.lastQuery().Limit)
}

// setHook installs the GetRange hook under the store lock (the hook runs from
// concurrent footer and block reads).
func (s *countingStore) setHook(hook func(ctx context.Context, key string, off, length int64) error) {
	s.mu.Lock()
	s.hook = hook
	s.mu.Unlock()
}
