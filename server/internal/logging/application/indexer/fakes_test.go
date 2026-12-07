package indexer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// recorder records an ordered event log shared by the fake repositories and the
// fake consumer, so tests can assert ordering (e.g. "insert before ack").
type recorder struct {
	mu     sync.Mutex
	events []string
}

func (r *recorder) add(e string) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *recorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

// fakeLogRepo is an in-memory domain.HotLogRepository.
type fakeLogRepo struct {
	rec *recorder

	mu       sync.Mutex
	inserted []domain.LogRecord
	batches  [][]domain.LogRecord
	errs     []error
	calls    int
	// tableOf resolves the day table of a record and missing names the day tables
	// that do not exist (R1-027): InsertBatch then writes the rows of the existing
	// tables and reports the first missing one, like the MySQL repository.
	tableOf func(rec domain.LogRecord) string
	missing map[string]bool
}

var _ domain.HotLogRepository = (*fakeLogRepo)(nil)

func (f *fakeLogRepo) InsertBatch(ctx context.Context, recs []domain.LogRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	f.calls++
	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		f.mu.Unlock()
		f.addEvent("insert-logs-error")
		return err
	}
	if f.tableOf != nil {
		// Mimic the MySQL repository: tables in order of first appearance, the
		// first missing table aborts the call and the rows of the *later* tables
		// are not written.
		tables := make([]string, 0, 4)
		byTable := make(map[string][]domain.LogRecord, 4)
		for i := range recs {
			table := f.tableOf(recs[i])
			if _, ok := byTable[table]; !ok {
				tables = append(tables, table)
			}
			byTable[table] = append(byTable[table], recs[i])
		}
		written := 0
		var missing string
		for _, table := range tables {
			if f.missing[table] {
				missing = table
				break
			}
			f.inserted = f.dedupe(byTable[table])
			written += len(byTable[table])
		}
		f.batches = append(f.batches, append([]domain.LogRecord(nil), recs...))
		f.mu.Unlock()
		f.addEvent(fmt.Sprintf("insert-logs:%d", written))
		if missing != "" {
			return &domain.TableMissingError{Table: missing}
		}
		return nil
	}
	f.inserted = append(f.inserted, recs...)
	f.batches = append(f.batches, append([]domain.LogRecord(nil), recs...))
	n := len(recs)
	f.mu.Unlock()
	f.addEvent(fmt.Sprintf("insert-logs:%d", n))
	return nil
}

// dedupe appends the rows that are not stored yet, mimicking INSERT IGNORE
// (docs/decisions.md D-05). The caller holds f.mu.
func (f *fakeLogRepo) dedupe(recs []domain.LogRecord) []domain.LogRecord {
	seen := make(map[kernel.RecordID]struct{}, len(f.inserted))
	for i := range f.inserted {
		seen[f.inserted[i].ID] = struct{}{}
	}
	for i := range recs {
		if _, dup := seen[recs[i].ID]; dup {
			continue
		}
		seen[recs[i].ID] = struct{}{}
		f.inserted = append(f.inserted, recs[i])
	}
	return f.inserted
}

// createTable makes a day table exist (the DBA created it).
func (f *fakeLogRepo) createTable(table string) {
	f.mu.Lock()
	delete(f.missing, table)
	f.mu.Unlock()
}

// missingSnapshot returns the still-missing day tables.
func (f *fakeLogRepo) missingSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.missing))
	for t := range f.missing {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

func (f *fakeLogRepo) Query(context.Context, domain.LogQuery) (domain.LogPage, error) {
	return domain.LogPage{}, fmt.Errorf("fakeLogRepo: Query is not supported")
}

func (f *fakeLogRepo) GetByID(context.Context, kernel.RecordID) (*domain.LogRecord, error) {
	return nil, domain.ErrNotFound
}

func (f *fakeLogRepo) addEvent(e string) {
	if f.rec != nil {
		f.rec.add(e)
	}
}

func (f *fakeLogRepo) snapshot() []domain.LogRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]domain.LogRecord(nil), f.inserted...)
}

func (f *fakeLogRepo) batchSnapshot() [][]domain.LogRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]domain.LogRecord, len(f.batches))
	copy(out, f.batches)
	return out
}

func (f *fakeLogRepo) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// fakeSpanRepo is an in-memory tracingdomain.HotSpanRepository.
type fakeSpanRepo struct {
	rec *recorder

	mu       sync.Mutex
	inserted []tracingdomain.Span
	batches  [][]tracingdomain.Span
	errs     []error
	calls    int
	// tableOf and missing behave like fakeLogRepo's (R1-027).
	tableOf func(span tracingdomain.Span) string
	missing map[string]bool
}

var _ tracingdomain.HotSpanRepository = (*fakeSpanRepo)(nil)

func (f *fakeSpanRepo) InsertBatch(ctx context.Context, spans []tracingdomain.Span) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	f.calls++
	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		f.mu.Unlock()
		f.addEvent("insert-spans-error")
		return err
	}
	if f.tableOf != nil {
		tables := make([]string, 0, 4)
		byTable := make(map[string][]tracingdomain.Span, 4)
		for i := range spans {
			table := f.tableOf(spans[i])
			if _, ok := byTable[table]; !ok {
				tables = append(tables, table)
			}
			byTable[table] = append(byTable[table], spans[i])
		}
		written := 0
		var missing string
		for _, table := range tables {
			if f.missing[table] {
				missing = table
				break
			}
			f.inserted = append(f.inserted, byTable[table]...)
			written += len(byTable[table])
		}
		f.batches = append(f.batches, append([]tracingdomain.Span(nil), spans...))
		f.mu.Unlock()
		f.addEvent(fmt.Sprintf("insert-spans:%d", written))
		if missing != "" {
			return &tracingdomain.TableMissingError{Table: missing}
		}
		return nil
	}
	f.inserted = append(f.inserted, spans...)
	f.batches = append(f.batches, append([]tracingdomain.Span(nil), spans...))
	n := len(spans)
	f.mu.Unlock()
	f.addEvent(fmt.Sprintf("insert-spans:%d", n))
	return nil
}

func (f *fakeSpanRepo) ByTrace(context.Context, kernel.TraceID, kernel.TimeRange) ([]tracingdomain.Span, error) {
	return nil, fmt.Errorf("fakeSpanRepo: ByTrace is not supported")
}

func (f *fakeSpanRepo) ListRoots(context.Context, tracingdomain.SpanQuery) (tracingdomain.RootPage, error) {
	return tracingdomain.RootPage{}, fmt.Errorf("fakeSpanRepo: ListRoots is not supported")
}

func (f *fakeSpanRepo) addEvent(e string) {
	if f.rec != nil {
		f.rec.add(e)
	}
}

func (f *fakeSpanRepo) snapshot() []tracingdomain.Span {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]tracingdomain.Span(nil), f.inserted...)
}

func (f *fakeSpanRepo) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// recordingConsumer wraps a real consumer and records Ack calls.
type recordingConsumer struct {
	buffer.Consumer
	rec   *recorder
	acked []string
}

func (c *recordingConsumer) Ack(ctx context.Context, ids ...string) error {
	for _, id := range ids {
		c.acked = append(c.acked, id)
		if c.rec != nil {
			c.rec.add("ack:" + id)
		}
	}
	return c.Consumer.Ack(ctx, ids...)
}

// recordingBuffer wraps buffer.Memory so every consumer records its Acks.
type recordingBuffer struct {
	*buffer.Memory
	rec *recorder
}

func (b *recordingBuffer) NewConsumer(group string, partition int, name string) (buffer.Consumer, error) {
	c, err := b.Memory.NewConsumer(group, partition, name)
	if err != nil {
		return nil, err
	}
	return &recordingConsumer{Consumer: c, rec: b.rec}, nil
}

// fakeMetrics records the Metrics calls.
type fakeMetrics struct {
	mu            sync.Mutex
	entriesRead   int
	recordsRead   int
	malformed     int
	logRows       int
	spanRows      int
	insertFail    int
	poisonEntries int
}

func (m *fakeMetrics) EntriesRead(_ buffer.Kind, entries, records, malformed int) {
	m.mu.Lock()
	m.entriesRead += entries
	m.recordsRead += records
	m.malformed += malformed
	m.mu.Unlock()
}

func (m *fakeMetrics) RowsInserted(kind buffer.Kind, rows int) {
	m.mu.Lock()
	if kind == buffer.KindSpan {
		m.spanRows += rows
	} else {
		m.logRows += rows
	}
	m.mu.Unlock()
}

func (m *fakeMetrics) InsertFailed(buffer.Kind) {
	m.mu.Lock()
	m.insertFail++
	m.mu.Unlock()
}

func (m *fakeMetrics) PoisonEntry(buffer.Kind) {
	m.mu.Lock()
	m.poisonEntries++
	m.mu.Unlock()
}

func (m *fakeMetrics) snapshot() fakeMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	return fakeMetrics{
		entriesRead: m.entriesRead, recordsRead: m.recordsRead, malformed: m.malformed,
		logRows: m.logRows, spanRows: m.spanRows, insertFail: m.insertFail,
		poisonEntries: m.poisonEntries,
	}
}

// countingLevelProvider counts per-service lookups and serves a table.
type countingLevelProvider struct {
	mu     sync.Mutex
	levels map[string]kernel.Level
	calls  map[string]int
}

func newCountingLevelProvider(defaults map[string]kernel.Level) *countingLevelProvider {
	return &countingLevelProvider{levels: defaults, calls: map[string]int{}}
}

func (p *countingLevelProvider) HotMinLevel(_ context.Context, service string) kernel.Level {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls[service]++
	if l, ok := p.levels[service]; ok {
		return l
	}
	return kernel.LevelWarn
}

func (p *countingLevelProvider) callCount(service string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls[service]
}

// testClockStart is the fake clock of every harness (deterministic batch timing).
var testClockStart = time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)

// harness bundles an Indexer with its fakes.
type harness struct {
	t       *testing.T
	cfg     Config
	buf     *recordingBuffer
	logs    *fakeLogRepo
	spans   *fakeSpanRepo
	rec     *recorder
	metrics *fakeMetrics
	clock   *kernel.FakeClock
	missing *missingRecorder
	ix      *Indexer

	runMu  sync.Mutex
	runErr error
}

func newHarness(t *testing.T, mutate func(*Config)) *harness {
	t.Helper()
	rec := &recorder{}
	mem := buffer.NewMemory(1, GroupName)
	clock := kernel.NewFakeClock(testClockStart)
	h := &harness{
		t:       t,
		buf:     &recordingBuffer{Memory: mem, rec: rec},
		logs:    &fakeLogRepo{rec: rec},
		spans:   &fakeSpanRepo{rec: rec},
		rec:     rec,
		metrics: &fakeMetrics{},
		clock:   clock,
		missing: &missingRecorder{},
	}
	cfg := Config{
		Buffer:         h.buf,
		Logs:           h.logs,
		Spans:          h.spans,
		NodeID:         "test-node",
		BatchRows:      2000,
		BatchWait:      time.Hour, // never expires unless a test says so
		ReadBatch:      16,
		ReadBlock:      10 * time.Millisecond,
		InitialBackoff: 5 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
		Clock:          clock,
		Metrics:        h.metrics,
		OnMissingTable: h.missing.add,
		Logger:         slogDiscard(),
	}
	if mutate != nil {
		mutate(&cfg)
	}
	ix, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.cfg = cfg
	h.ix = ix
	return h
}

// run starts the Indexer and returns a stop function that cancels it and waits
// for the exit error.
func (h *harness) run() (stop func() error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.ix.Run(ctx) }()
	var once sync.Once
	var err error
	return func() error {
		once.Do(func() {
			cancel()
			select {
			case err = <-done:
			case <-time.After(10 * time.Second):
				h.t.Fatal("indexer did not stop")
			}
			h.runMu.Lock()
			h.runErr = err
			h.runMu.Unlock()
		})
		return err
	}
}

// appendLogs appends one log entry with NDJSON records.
func (h *harness) appendLogs(service string, recs ...domain.LogRecord) string {
	h.t.Helper()
	payload := ndjson(h.t, recs)
	id, err := h.buf.Memory.Append(context.Background(), 0, buffer.Entry{
		Kind: buffer.KindLog, Service: service, RecvUS: testClockStart.UnixMicro(),
		Count: len(recs), Payload: payload,
	})
	if err != nil {
		h.t.Fatalf("append: %v", err)
	}
	return id
}

// appendSpans appends one span entry with NDJSON records.
func (h *harness) appendSpans(service string, spans ...tracingdomain.Span) string {
	h.t.Helper()
	payload := ndjson(h.t, spans)
	id, err := h.buf.Memory.Append(context.Background(), 0, buffer.Entry{
		Kind: buffer.KindSpan, Service: service, RecvUS: testClockStart.UnixMicro(),
		Count: len(spans), Payload: payload,
	})
	if err != nil {
		h.t.Fatalf("append: %v", err)
	}
	return id
}

// appendRaw appends an entry with an arbitrary payload/kind.
func (h *harness) appendRaw(kind buffer.Kind, service string, payload []byte) string {
	h.t.Helper()
	id, err := h.buf.Memory.Append(context.Background(), 0, buffer.Entry{
		Kind: kind, Service: service, RecvUS: testClockStart.UnixMicro(),
		Count: 1, Payload: payload,
	})
	if err != nil {
		h.t.Fatalf("append: %v", err)
	}
	return id
}

// pending returns the number of delivered-but-unacked entries of the indexer
// group.
func (h *harness) pending() int64 {
	h.t.Helper()
	st, err := h.buf.Memory.Stats(context.Background())
	if err != nil {
		h.t.Fatalf("stats: %v", err)
	}
	return st.Partitions[0].Groups[GroupName].Pending
}

// missingRecorder collects the OnMissingTable callbacks (called from worker
// goroutines).
type missingRecorder struct {
	mu     sync.Mutex
	tables []string
}

func (m *missingRecorder) add(table string) {
	m.mu.Lock()
	m.tables = append(m.tables, table)
	m.mu.Unlock()
}

func (m *missingRecorder) snapshot() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.tables...)
}

// ndjson encodes vals as NDJSON (one JSON object per line).
func ndjson[T any](t *testing.T, vals []T) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for i := range vals {
		if err := enc.Encode(&vals[i]); err != nil {
			t.Fatalf("encode NDJSON: %v", err)
		}
	}
	return buf.Bytes()
}

// slogDiscard returns a logger that drops everything.
func slogDiscard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// error returns the error Run returned (nil while it is running).
func (h *harness) error() error {
	h.runMu.Lock()
	defer h.runMu.Unlock()
	return h.runErr
}

// waitFor polls cond for up to 3s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
