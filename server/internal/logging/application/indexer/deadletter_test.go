package indexer

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// fakeDeadLetter records the entries a worker quarantined.
type fakeDeadLetter struct {
	mu      sync.Mutex
	entries []buffer.Entry
	reasons []string
	err     error
}

func (f *fakeDeadLetter) WriteDeadLetter(_ context.Context, e buffer.Entry, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.entries = append(f.entries, e)
	f.reasons = append(f.reasons, reason)
	return nil
}

func (f *fakeDeadLetter) setErr(err error) {
	f.mu.Lock()
	f.err = err
	f.mu.Unlock()
}

func (f *fakeDeadLetter) snapshot() ([]buffer.Entry, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]buffer.Entry(nil), f.entries...), append([]string(nil), f.reasons...)
}

// TestDeadLetterIsRetriedOnShutdown pins WARNING 1: runPartition only flushed
// its batch on shutdown, so a job left in dlqRetry (its sink failed during the
// run) was never retried and the entry stayed pending even though the sink
// recovered before the process stopped. The shutdown path must retry it (with a
// bound of its own).
func TestDeadLetterIsRetriedOnShutdown(t *testing.T) {
	t.Parallel()
	sink := &fakeDeadLetter{err: io.ErrClosedPipe}
	h := newHarness(t, func(c *Config) {
		c.BatchRows = 1
		c.DeadLetter = sink
		// Park the run loop in the insert backoff once the hot insert fails, so
		// it cannot consume the retry itself after the sink recovers: only the
		// shutdown path can.
		c.InitialBackoff = time.Hour
		c.MaxBackoff = time.Hour
	})
	// The first (and only) hot insert fails, so the loop backs off for an hour.
	h.logs.errs = []error{io.ErrClosedPipe}
	stop := h.run()

	poisonID := h.appendRaw(buffer.KindLog, "svc", []byte("this is not json\n"))
	waitFor(t, "the poison entry delivered and left pending", func() bool {
		return h.pending() == 1 && h.metrics.snapshot().poisonEntries == 1
	})

	h.appendLogs("svc", logRec(kernel.LevelError, "svc", "hot"))
	waitFor(t, "the hot insert to fail and the loop to back off", func() bool {
		return h.logs.callCount() >= 1
	})

	// The sink recovers, then the worker is stopped: the queued job is not touched
	// by the run loop (it is asleep in the backoff), only by the shutdown retry.
	sink.setErr(nil)
	err := stop()
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, h.pending(), "the shutdown dead-letter retry must acknowledge the quarantined entry")
	entries, reasons := sink.snapshot()
	require.Len(t, entries, 1)
	require.Equal(t, poisonID, entries[0].ID)
	require.Equal(t, []string{DeadLetterMalformed}, reasons)
}

// blockingDeadLetter is a dead-letter sink that fails failNext calls immediately
// and then blocks until its context is done, like a hung (ctx-unaware or very
// slow) sink the worker must cut off.
type blockingDeadLetter struct {
	mu       sync.Mutex
	block    bool
	failNext int
	calls    int
}

func (b *blockingDeadLetter) WriteDeadLetter(ctx context.Context, _ buffer.Entry, _ string) error {
	b.mu.Lock()
	b.calls++
	block := b.block
	fail := b.failNext > 0
	if fail {
		b.failNext--
	}
	b.mu.Unlock()
	if fail {
		return io.ErrClosedPipe
	}
	if block {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (b *blockingDeadLetter) setBlock(v bool) {
	b.mu.Lock()
	b.block = v
	b.mu.Unlock()
}

func (b *blockingDeadLetter) callCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls
}

// TestStuckDeadLetterSinkDoesNotStallReads pins the per-pass deadline of the
// dead-letter retry: a sink that blocks until ctx is done may only hold one retry
// pass (dlqRetryBudget, shortened here), not the whole partition. New entries
// must still be read and flushed while the queue is stuck.
func TestStuckDeadLetterSinkDoesNotStallReads(t *testing.T) {
	t.Parallel()
	sink := &blockingDeadLetter{block: true, failNext: 1}
	h := newHarness(t, func(c *Config) { c.BatchRows = 1; c.DeadLetter = sink })
	h.ix.dlqRetryBudgetOverride = 50 * time.Millisecond // one bounded retry pass
	stop := h.run()
	defer func() {
		sink.setBlock(false) // let the shutdown retry finish promptly
		_ = stop()
	}()

	h.appendRaw(buffer.KindLog, "svc", []byte("this is not json\n"))
	waitFor(t, "the poison entry queued and its retry stuck in the sink", func() bool {
		// Call 1 failed immediately (the initial quarantine); call 2 is the
		// bounded retry pass now blocking on the sink.
		return h.metrics.snapshot().poisonEntries == 1 && sink.callCount() >= 2
	})

	// The retry pass is stuck in the sink; a normal entry appended now must still
	// be read and inserted because the pass is cut off at its deadline.
	h.appendLogs("svc", logRec(kernel.LevelError, "svc", "ok"))
	waitFor(t, "the normal entry inserted and acknowledged while the dead-letter queue is stuck", func() bool {
		return len(h.logs.snapshot()) == 1 && h.pending() == 1
	})
	require.EqualValues(t, 1, h.pending(), "only the poisoned entry still waits for the sink")
	require.GreaterOrEqual(t, sink.callCount(), 1, "the sink was actually blocking the retry pass")
}

// TestPoisonEntryIsDeadLettered is the R1-016 regression test for the indexer:
// before the fix an entry whose NDJSON could not be decoded was acknowledged and
// dropped without a trace; now the raw payload is quarantined and only then
// acknowledged.
func TestPoisonEntryIsDeadLettered(t *testing.T) {
	t.Parallel()
	sink := &fakeDeadLetter{}
	h := newHarness(t, func(c *Config) { c.DeadLetter = sink })
	defer h.run()()

	payload := []byte("this is not json\n")
	id := h.appendRaw(buffer.KindLog, "svc", payload)
	waitForAck(t, h, id)

	entries, reasons := sink.snapshot()
	require.Len(t, entries, 1)
	require.Equal(t, id, entries[0].ID)
	require.Equal(t, payload, entries[0].Payload)
	require.Equal(t, []string{DeadLetterMalformed}, reasons)
	require.Equal(t, 1, h.metrics.snapshot().poisonEntries)
}

// TestPoisonEntryStaysPendingWhenDeadLetterFails: nothing may be acknowledged
// before the payload is safe (R1-016).
func TestPoisonEntryStaysPendingWhenDeadLetterFails(t *testing.T) {
	t.Parallel()
	sink := &fakeDeadLetter{err: io.ErrClosedPipe}
	h := newHarness(t, func(c *Config) { c.DeadLetter = sink })
	defer h.run()()

	h.appendRaw(buffer.KindLog, "svc", []byte("this is not json\n"))
	waitFor(t, "the entry is delivered and left pending", func() bool { return h.pending() == 1 })
	require.EqualValues(t, 1, h.pending(), "an unquarantinable poison entry must stay pending")
	require.Empty(t, h.logs.snapshot())
}

// TestDeadLetterIsRetriedWithoutRestart: a failed quarantine is retried by the
// running worker, so the entry is acknowledged as soon as the sink recovers
// instead of staying pending (and pinning the buffer's trim floor) until the
// next restart.
func TestDeadLetterIsRetriedWithoutRestart(t *testing.T) {
	t.Parallel()
	sink := &fakeDeadLetter{err: io.ErrClosedPipe}
	h := newHarness(t, func(c *Config) { c.DeadLetter = sink })
	defer h.run()()

	id := h.appendRaw(buffer.KindLog, "svc", []byte("this is not json\n"))
	waitFor(t, "the entry is delivered and left pending", func() bool { return h.pending() == 1 })

	sink.setErr(nil)
	waitForAck(t, h, id)
	entries, _ := sink.snapshot()
	require.Len(t, entries, 1)
}

// TestPartiallyMalformedEntryDeadLetterRetried: an entry that produced rows but
// could not be quarantined is acknowledged by the retry once the sink recovers.
func TestPartiallyMalformedEntryDeadLetterRetried(t *testing.T) {
	t.Parallel()
	sink := &fakeDeadLetter{err: io.ErrClosedPipe}
	h := newHarness(t, func(c *Config) { c.BatchRows = 1; c.DeadLetter = sink })
	defer h.run()()

	good := ndjson(t, []domain.LogRecord{logRec(kernel.LevelError, "svc", "good")})
	id := h.appendRaw(buffer.KindLog, "svc", append([]byte("broken line\n"), good...))
	waitFor(t, "good line inserted", func() bool { return len(h.logs.snapshot()) == 1 })
	require.EqualValues(t, 1, h.pending(), "not acknowledged while the payload is not quarantined")

	sink.setErr(nil)
	waitForAck(t, h, id)
	entries, _ := sink.snapshot()
	require.Len(t, entries, 1)
}

// TestUnknownKindEntryIsDeadLettered: an entry of a kind the indexer does not know
// must not be dropped silently either.
func TestUnknownKindEntryIsDeadLettered(t *testing.T) {
	t.Parallel()
	sink := &fakeDeadLetter{}
	h := newHarness(t, func(c *Config) { c.DeadLetter = sink })
	defer h.run()()

	id := h.appendRaw(buffer.Kind(9), "svc", []byte("{}"))
	waitForAck(t, h, id)
	_, reasons := sink.snapshot()
	require.Equal(t, []string{DeadLetterUnknownKind}, reasons)
}

// TestPartiallyMalformedEntryIsQuarantined: a batch with one bad line still
// indexes the good lines, and the raw payload is preserved.
func TestPartiallyMalformedEntryIsQuarantined(t *testing.T) {
	t.Parallel()
	sink := &fakeDeadLetter{}
	h := newHarness(t, func(c *Config) { c.BatchRows = 1; c.DeadLetter = sink })
	defer h.run()()

	good := ndjson(t, []domain.LogRecord{logRec(kernel.LevelError, "svc", "good")})
	h.appendRaw(buffer.KindLog, "svc", append([]byte("broken line\n"), good...))

	waitFor(t, "good line inserted", func() bool { return len(h.logs.snapshot()) == 1 })
	entries, reasons := sink.snapshot()
	require.Len(t, entries, 1)
	require.Equal(t, []string{DeadLetterMalformed}, reasons)
	require.Zero(t, h.metrics.snapshot().poisonEntries, "the entry produced rows, so it is not a poison entry")
}

// TestBatchSpanningTwoDaysInsertsExistingTable is the R1-027 regression test: a
// batch that spans two receive days and hits a missing "tomorrow" table used to
// fail as a whole. The rows of the existing table must become durable, and only
// the tail is retried.
func TestBatchSpanningTwoDaysInsertsExistingTable(t *testing.T) {
	t.Parallel()
	today := logRec(kernel.LevelError, "svc", "today")
	tomorrow := logRec(kernel.LevelError, "svc", "tomorrow")
	tomorrow.RecvUS += 24 * 3600 * 1_000_000
	tomorrow.ID = 987654321

	h := newHarness(t, func(c *Config) { c.BatchRows = 1 })
	h.logs.tableOf = logDayTable
	h.logs.missing = map[string]bool{logDayTable(tomorrow): true}
	// The row of the missing table comes FIRST, like the MySQL repository's
	// table order: without the per-table split the existing table is never
	// written (R1-027).
	h.appendLogs("svc", tomorrow, today)
	defer h.run()()

	waitFor(t, "today's row inserted", func() bool { return len(h.logs.snapshot()) == 1 })
	require.Equal(t, "today", h.logs.snapshot()[0].Msg)
	require.NotEqual(t, "tomorrow", h.logs.snapshot()[0].Msg)
	waitFor(t, "missing table reported", func() bool { return len(h.missing.snapshot()) >= 1 })
	require.Equal(t, []string{logDayTable(tomorrow)}, h.missing.snapshot())
	require.EqualValues(t, 1, h.pending(), "the entry carries a row of the missing table, so it stays pending")

	// The DBA creates the table: only the tail is inserted and the entry is acked.
	h.logs.createTable(logDayTable(tomorrow))
	waitFor(t, "tomorrow's row inserted", func() bool { return len(h.logs.snapshot()) == 2 })
	waitFor(t, "entry acknowledged", func() bool { return h.pending() == 0 })
	require.Equal(t, "tomorrow", h.logs.snapshot()[1].Msg)
}

// TestObjectDeadLetterWritesQuarantineObject covers the production sink: the raw
// payload lands in the object store under the dlq prefix with recovery metadata.
func TestObjectDeadLetterWritesQuarantineObject(t *testing.T) {
	t.Parallel()
	store := objstore.NewMemory()
	sink, err := NewObjectDeadLetter(store, "")
	require.NoError(t, err)

	entry := buffer.Entry{
		ID: "1735689600000-0", Partition: 3, Kind: buffer.KindLog,
		Service: "order-svc", RecvUS: 1735689600000000, Count: 1,
		Payload: []byte("bad\n"),
	}
	require.NoError(t, sink.WriteDeadLetter(context.Background(), entry, DeadLetterMalformed))

	var keys []string
	require.NoError(t, store.List(context.Background(), "dlq/", func(info objstore.ObjectInfo) error {
		keys = append(keys, info.Key)
		return nil
	}))
	require.Len(t, keys, 1)
	// The unified layout of platform/dlq: stage/kind/date/partition, so the
	// Chunker and the HotIndexer quarantines are told apart by one segment.
	require.Equal(t, "dlq/indexer/log/dt=20250101/p3/1735689600000-0-malformed_ndjson.ndjson", keys[0])

	info, err := store.Head(context.Background(), keys[0])
	require.NoError(t, err)
	require.Equal(t, int64(len(entry.Payload)), info.Size)
	require.Equal(t, DeadLetterMalformed, info.Meta["golog-dlq-reason"])
	require.Equal(t, entry.ID, info.Meta["golog-entry-id"])

	body, err := store.GetRange(context.Background(), keys[0], 0, -1)
	require.NoError(t, err)
	defer func() { _ = body.Close() }()
	got, err := io.ReadAll(body)
	require.NoError(t, err)
	require.Equal(t, entry.Payload, got)

	// A replay of the same entry overwrites the same key (the key is derived from
	// the entry, not from the wall clock), so a crash cannot multiply quarantines.
	require.NoError(t, sink.WriteDeadLetter(context.Background(), entry, DeadLetterMalformed))
	count := 0
	require.NoError(t, store.List(context.Background(), "dlq/", func(objstore.ObjectInfo) error {
		count++
		return nil
	}))
	require.Equal(t, 1, count)
}

// recordingReporter is a DeadLetterReporter capturing the reported quarantines.
type recordingReporter struct {
	mu      sync.Mutex
	reasons []string
	bytes   int64
}

func (r *recordingReporter) DeadLettered(_ buffer.Kind, reason string, bytes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reasons = append(r.reasons, reason)
	r.bytes += bytes
}

func (r *recordingReporter) snapshot() ([]string, int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.reasons...), r.bytes
}

// TestObservingDeadLetterSinkCountsSuccessfulWrites covers the golog_deadletter_total
// hook of the indexer: a quarantine is counted once it is durable, and never when
// the write failed.
func TestObservingDeadLetterSinkCountsSuccessfulWrites(t *testing.T) {
	t.Parallel()
	rep := &recordingReporter{}
	next := &fakeDeadLetter{}
	sink := NewObservingDeadLetterSink(next, rep)
	entry := buffer.Entry{ID: "1-0", Kind: buffer.KindSpan, Payload: []byte("bad\n")}
	require.NoError(t, sink.WriteDeadLetter(context.Background(), entry, DeadLetterMalformed))

	reasons, bytes := rep.snapshot()
	require.Equal(t, []string{DeadLetterMalformed}, reasons)
	require.Equal(t, int64(len(entry.Payload)), bytes)

	// A failing sink reports nothing.
	sink = NewObservingDeadLetterSink(&fakeDeadLetter{err: io.ErrClosedPipe}, rep)
	require.Error(t, sink.WriteDeadLetter(context.Background(), entry, DeadLetterMalformed))
	reasons, _ = rep.snapshot()
	require.Len(t, reasons, 1)

	// No reporter: the sink is returned unchanged.
	require.Nil(t, NewObservingDeadLetterSink(nil, rep))
	require.Equal(t, next, NewObservingDeadLetterSink(next, nil))
}

// TestBelowHotLevelMalformedEntryDeadLetterRetried is the BUG 1 regression test:
// an entry whose records are all below the service's hot level produced no rows,
// so it never entered w.pending; when its dead-letter write failed, keepPending
// recorded an id that flush never visited, so the entry stayed pending (pinning
// the buffer's trim floor) until the next restart. The failed quarantine must be
// queued for the loop's dead-letter retry instead, which acknowledges the entry
// as soon as the sink recovers.
func TestBelowHotLevelMalformedEntryDeadLetterRetried(t *testing.T) {
	t.Parallel()
	sink := &fakeDeadLetter{err: io.ErrClosedPipe}
	h := newHarness(t, func(c *Config) {
		c.HotLevel = FixedHotLevel(kernel.LevelError) // every record below the hot level
		c.DeadLetter = sink
	})
	defer h.run()()

	below := ndjson(t, []domain.LogRecord{logRec(kernel.LevelInfo, "svc", "info")})
	id := h.appendRaw(buffer.KindLog, "svc", append([]byte("broken line\n"), below...))
	waitFor(t, "the entry to be delivered and left pending", func() bool { return h.pending() == 1 })
	require.Empty(t, h.logs.snapshot(), "records below the hot level are not indexed")

	sink.setErr(nil)
	waitForAck(t, h, id)
	require.Zero(t, h.pending(), "the entry must be acknowledged, not left pending")
	require.Empty(t, h.logs.snapshot())
	entries, reasons := sink.snapshot()
	require.Len(t, entries, 1)
	require.Equal(t, id, entries[0].ID)
	require.Equal(t, []string{DeadLetterMalformed}, reasons)
}

// TestDeadLetterRetriedWhileInsertFails is the BUG 2 regression test: the
// dead-letter retry used to sit AFTER the flush branch, and while the hot insert
// keeps failing (missing day table, DB down) that branch continues on every
// iteration, so the retry never ran and a queued quarantine stayed pending until
// the next restart. The retry must run at the top of the loop instead.
func TestDeadLetterRetriedWhileInsertFails(t *testing.T) {
	t.Parallel()
	sink := &fakeDeadLetter{err: io.ErrClosedPipe}
	h := newHarness(t, func(c *Config) {
		c.BatchRows = 1 // flush the (failing) hot batch on every iteration
		c.DeadLetter = sink
	})
	hot := logRec(kernel.LevelError, "svc", "hot")
	h.logs.tableOf = logDayTable
	h.logs.missing = map[string]bool{logDayTable(hot): true} // the insert fails forever
	defer h.run()()

	// The poison entry comes first: its failed quarantine is queued for retry.
	poisonID := h.appendRaw(buffer.KindLog, "svc", []byte("this is not json\n"))
	waitFor(t, "the poison entry to be delivered and left pending", func() bool { return h.pending() == 1 })

	// The hot row then keeps the loop in the failing flush forever: from here on
	// no new entry is read, so only the top-of-loop retry can ack the poison one.
	hotID := h.appendLogs("svc", hot)
	waitFor(t, "the hot insert to fail at least once", func() bool { return h.logs.callCount() >= 2 })

	sink.setErr(nil)
	waitForAck(t, h, poisonID)
	require.EqualValues(t, 1, h.pending(), "only the hot entry of the failing insert stays pending")
	require.NotEmpty(t, h.logs.missingSnapshot(), "the hot day table is still missing: the insert still fails")
	require.Empty(t, h.logs.snapshot(), "no hot row became durable")
	for _, e := range h.rec.snapshot() {
		require.NotEqual(t, "ack:"+hotID, e, "the hot entry must not be acknowledged before its insert succeeded")
	}
	entries, _ := sink.snapshot()
	require.Len(t, entries, 1)
	require.Equal(t, poisonID, entries[0].ID)
}
