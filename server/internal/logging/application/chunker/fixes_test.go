package chunker

// Regression tests of the R1 review findings owned by this package:
//
//	R1-003  unbounded growth while commits fail (backpressure, spool accounting)
//	R1-006  an entry that fed several builders is acknowledged by the first commit
//	R1-016  poison entries are acknowledged and dropped
//	R1-029  unbounded builder count / unaccounted per-builder overhead

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// flakyManifest is a manifest repository whose Insert fails while failing is set
// (optionally only for one service), so a test can simulate an S3/metadata outage
// and its recovery.
type flakyManifest struct {
	domain.ChunkManifestRepository

	mu          sync.Mutex
	failing     bool
	failService string // "" = every service
	inserts     int
}

func (m *flakyManifest) Insert(ctx context.Context, c domain.ChunkManifest) error {
	m.mu.Lock()
	bad := m.failing && (m.failService == "" || m.failService == c.Service)
	if !bad {
		m.inserts++
	}
	m.mu.Unlock()
	if bad {
		return errInjectedStore
	}
	return m.ChunkManifestRepository.Insert(ctx, c)
}

func (m *flakyManifest) setFailing(v bool) {
	m.mu.Lock()
	m.failing = v
	m.mu.Unlock()
}

func (m *flakyManifest) insertCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.inserts
}

// recordingDeadLetter is a DeadLetterSink that keeps the quarantined entries and
// can be made to fail.
type recordingDeadLetter struct {
	mu    sync.Mutex
	items []Quarantine
	err   error
}

func (d *recordingDeadLetter) Put(_ context.Context, q Quarantine) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return d.err
	}
	d.items = append(d.items, q)
	return nil
}

func (d *recordingDeadLetter) setErr(err error) {
	d.mu.Lock()
	d.err = err
	d.mu.Unlock()
}

func (d *recordingDeadLetter) snapshot() []Quarantine {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]Quarantine(nil), d.items...)
}

// pendingBuilders returns the number of builders waiting for a retry.
func (c *Chunker) pendingBuilders() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending)
}

// TestEntryIsAckedOnlyByItsLastBuilderCommit pins R1-006: one buffer entry can
// carry records of several services and therefore feed several builders. The
// entry may only be acknowledged once the last of them committed — otherwise a
// crash between the two commits loses the records of the builder that did not
// commit yet (the entry is no longer pending, so it is never re-read).
func TestEntryIsAckedOnlyByItsLastBuilderCommit(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	manifest := &flakyManifest{ChunkManifestRepository: env.realMan, failing: true, failService: "svc-z"}
	env.man = manifest
	cfg := env.config()
	recv := testStart.UnixMicro()

	// One entry, two services.
	payload := marshalNDJSON(t, []domain.LogRecord{
		mkLog(1, "svc-a", recv, recv),
		mkLog(2, "svc-z", recv, recv),
	})
	env.appendRaw(0, buffer.KindLog, "svc-a", recv, payload, 2)

	c, _ := env.startNew(cfg)
	waitFor(t, "the two builders of the mixed entry", func() bool {
		return c.OpenBuilders() == 2 && c.EntryRefs() == 1
	})
	require.Error(t, c.FlushAll(context.Background()), "the svc-z commit fails")
	require.Len(t, env.manifests(), 1, "only the svc-a segment is committed")
	require.Equal(t, int64(1), env.pendingEntries(),
		"the entry must stay pending: its svc-z builder has not committed yet")
	require.Equal(t, 1, c.EntryRefs(), "one reference is still held")

	// The outage ends: the pending builder commits and only now acknowledges the
	// entry.
	manifest.setFailing(false)
	env.flushUntilQuiet(c, 10*time.Second)
	require.Zero(t, env.pendingEntries())
	require.Zero(t, c.EntryRefs())
	require.Len(t, env.manifests(), 2)
	require.Len(t, uniqueSorted(idsOf(env.readLogs())), 2, "no record was lost")
}

// TestFailedCommitDropsInMemoryRows pins the memory half of R1-003: the encoded
// segment is spooled to a temp file *before* the upload, so a failed commit must
// release the in-memory rows (and its bytes must leave the open-bytes gauge) —
// otherwise every failed builder holds two copies of the same data.
func TestFailedCommitDropsInMemoryRows(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	manifest := &flakyManifest{ChunkManifestRepository: env.realMan, failing: true}
	env.man = manifest
	cfg := env.config()
	cfg.UploadRetries = 1
	cfg.UploadBackoff = time.Millisecond
	recv := testStart.UnixMicro()

	for i := 0; i < 3; i++ {
		env.appendLogs(0, "svc-spool", recv, mkLog(int64(i+1), "svc-spool", recv+int64(i), recv))
	}
	c, _ := env.startNew(cfg)
	waitFor(t, "the builder to hold three entries", func() bool {
		return c.OpenBuilders() == 1 && env.metrics.readCount() == 3
	})
	require.Error(t, c.FlushAll(context.Background()))

	require.Equal(t, int64(0), c.OpenRawBytes(),
		"the spooled rows are released from memory (the temp file holds them)")
	// The tick may be retrying the pending builder at this very moment (it is
	// off the pending list while the retry runs), so poll.
	waitFor(t, "the spool file to be accounted", func() bool {
		return c.PendingSpoolBytes() > 0 && c.pendingBuilders() == 1
	})
	require.Equal(t, int64(3), env.pendingEntries(), "nothing was acknowledged")

	manifest.setFailing(false)
	env.flushUntilQuiet(c, 10*time.Second)
	require.Zero(t, c.PendingSpoolBytes(), "the spool file is removed after the commit")
	require.Len(t, uniqueSorted(idsOf(env.readLogs())), 3)
}

// TestBackpressureStopsReadingWhileCommitsFail pins R1-003: while the commits
// fail, the partition worker must stop reading new entries instead of
// accumulating builders (memory) and spool files (disk) without bound.
func TestBackpressureStopsReadingWhileCommitsFail(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	manifest := &flakyManifest{ChunkManifestRepository: env.realMan, failing: true}
	env.man = manifest
	cfg := env.config()
	cfg.Manifest = manifest
	cfg.SegmentTargetRawBytes = 1 // seal every entry
	cfg.UploadRetries = 1
	cfg.UploadBackoff = time.Millisecond
	cfg.MaxPendingBuilders = 3
	recv := testStart.UnixMicro()

	const n = 20
	for i := 0; i < n; i++ {
		svc := fmt.Sprintf("svc-%02d", i)
		env.appendLogs(0, svc, recv, mkLog(int64(100+i), svc, recv+int64(i), recv))
	}
	c, _ := env.startNew(cfg)
	waitFor(t, "the pending cap to be reached", func() bool {
		return c.pendingBuilders() >= cfg.MaxPendingBuilders
	})
	// Give the worker time to over-read if it did not apply backpressure.
	time.Sleep(150 * time.Millisecond)

	read := env.metrics.readCount()
	require.LessOrEqual(t, read, cfg.MaxPendingBuilders+1,
		"no new entries are read while the pending set is full")
	require.Equal(t, int64(read), env.pendingEntries(), "every read entry is still unacknowledged")
	require.Equal(t, int64(0), c.OpenRawBytes())
	require.Equal(t, 0, manifest.insertCount(), "no insert succeeded")

	// The outage ends: the backlog is drained and every record is stored.
	manifest.setFailing(false)
	waitFor(t, "the backlog to be read again", func() bool { return env.metrics.readCount() == n })
	env.flushUntilQuiet(c, 20*time.Second)
	require.Zero(t, env.pendingEntries())
	require.Zero(t, c.pendingBuilders())
	require.Len(t, uniqueSorted(idsOf(env.readLogs())), n)
}

// TestQuarantineBeforeAck pins R1-016: a payload that yields no record at all is
// quarantined in the dead-letter sink *before* the entry is acknowledged, so a
// decoder regression or a corrupted batch is recoverable.
func TestQuarantineBeforeAck(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	sink := &recordingDeadLetter{}
	cfg := env.config()
	cfg.DeadLetter = sink
	recv := testStart.UnixMicro()

	payload := []byte("this is not ndjson\nneither is this\n")
	entryID := env.appendRaw(0, buffer.KindLog, "svc-poison", recv, payload, 2)

	c, _ := env.startNew(cfg)
	waitFor(t, "the entry to be quarantined", func() bool { return env.metrics.readCount() == 1 })
	env.waitQuiet(c, 0)

	require.Zero(t, env.pendingEntries(), "the entry is acknowledged after the quarantine")
	require.Empty(t, env.manifests(), "a fully undecodable payload produces no segment")
	items := sink.snapshot()
	require.Len(t, items, 1)
	require.Equal(t, entryID, items[0].Entry.ID)
	require.Equal(t, payload, items[0].Entry.Payload)
	require.Equal(t, "undecodable_lines", items[0].Reason)
	require.Equal(t, 0, items[0].Partition)
	require.Equal(t, BucketStart(recv, testTZ), items[0].BucketStartUS)
	require.Equal(t, 2, env.metrics.malformedCount(), "the bad lines are counted")
}

// TestQuarantineFailureKeepsEntryPending pins the other half of R1-016: when the
// quarantine write itself fails, the entry must not be acknowledged (no silent
// loss), and it is acknowledged once the sink recovers.
func TestQuarantineFailureKeepsEntryPending(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	sink := &recordingDeadLetter{err: errInjectedStore}
	cfg := env.config()
	cfg.DeadLetter = sink
	recv := testStart.UnixMicro()

	env.appendRaw(0, buffer.KindLog, "svc-poison", recv, []byte("garbage\n"), 1)
	_, stopCrashed := env.startNew(cfg)
	waitFor(t, "the entry to be read", func() bool { return env.metrics.readCount() >= 1 })
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, int64(1), env.pendingEntries(), "the entry stays pending while it is not quarantined")
	require.Empty(t, sink.snapshot())
	require.ErrorIs(t, stopCrashed(), context.Canceled)

	// A new owner of the partition recovers the unacknowledged entry and
	// quarantines it; only then is it acknowledged (no silent loss).
	sink.setErr(nil)
	healthy, _ := env.startNew(env.configWithDeadLetter(sink))
	waitFor(t, "the take-over to quarantine and acknowledge the entry", func() bool {
		return env.pendingEntries() == 0
	})
	require.NoError(t, healthy.FlushAll(context.Background()))
	require.Len(t, sink.snapshot(), 1)
	require.Equal(t, "garbage\n", string(sink.snapshot()[0].Entry.Payload))
}

// TestDefaultDeadLetterSinkWritesToObjectStore checks the default sink that the
// production wiring uses: quarantined payloads land as objects under the
// configured prefix (the Compactor's orphan GC never scans that prefix).
func TestDefaultDeadLetterSinkWritesToObjectStore(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	cfg := env.config() // DeadLetter == nil ⇒ ObjectDeadLetter over cfg.Store
	recv := testStart.UnixMicro()
	env.appendRaw(0, buffer.KindSpan, "svc-poison", recv, []byte("[]\n42\n"), 1)

	c, _ := env.startNew(cfg)
	waitFor(t, "the entry to be read", func() bool { return env.metrics.readCount() == 1 })
	env.waitQuiet(c, 0)
	require.Zero(t, env.pendingEntries())

	var keys []string
	require.NoError(t, env.store.List(context.Background(), DefaultDeadLetterPrefix, func(info objstore.ObjectInfo) error {
		keys = append(keys, info.Key)
		return nil
	}))
	require.Len(t, keys, 1)
	require.Contains(t, keys[0], "/span/")
	require.Contains(t, keys[0], ".ndjson")
	info, err := env.store.Head(context.Background(), keys[0])
	require.NoError(t, err)
	require.Equal(t, int64(len("[]\n42\n")), info.Size)
	require.Equal(t, "undecodable_lines", info.Meta["golog-dlq-reason"])
}

// TestBuilderCountIsCapped pins R1-029: service-name churn creates one builder per
// (service, bucket); the number of open builders must stay bounded (each one costs
// fixed memory that the raw-byte valve does not see).
func TestBuilderCountIsCapped(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	cfg := env.config()
	cfg.MaxOpenBuilders = 5
	cfg.ReadBatch = 1 // one entry per Read, so the cap is enforced between entries
	cfg.SegmentMaxAge = time.Hour
	recv := testStart.UnixMicro()

	const n = 40
	for i := 0; i < n; i++ {
		svc := fmt.Sprintf("svc-churn-%03d", i)
		env.appendLogs(0, svc, recv, mkLog(int64(500+i), svc, recv+int64(i), recv))
	}
	c, _ := env.startNew(cfg)

	maxOpen := 0
	waitForWithin(t, 20*time.Second, "the builder cap to spill the oldest builders", func() bool {
		if open := c.openBuilderCount(0); open > maxOpen {
			maxOpen = open
		}
		return len(env.manifests()) >= 30
	})
	require.LessOrEqual(t, maxOpen, cfg.MaxOpenBuilders+cfg.ReadBatch,
		"the open builder count is bounded by the cap (plus one read batch)")
	waitForWithin(t, 10*time.Second, "the tick to reduce the count back to the cap", func() bool {
		return c.openBuilderCount(0) <= cfg.MaxOpenBuilders
	})

	env.flushUntilQuiet(c, 20*time.Second)
	require.Zero(t, env.pendingEntries())
	require.Len(t, uniqueSorted(idsOf(env.readLogs())), n, "no record was lost by the early seals")
}

// TestBuilderOverheadCountsTowardsPressure pins the accounting half of R1-029:
// the memory valve must see the ~64KiB fixed cost of every builder, not only the
// NDJSON bytes (thousands of builders with tiny rows would otherwise pass it).
func TestBuilderOverheadCountsTowardsPressure(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	cfg := env.config()
	cfg.MaxOpenBuilders = 1000
	cfg.SegmentTargetRawBytes = 1 << 20
	cfg.SegmentMaxAge = time.Hour
	cfg.BuilderOverheadBytes = 900
	cfg.MaxOpenRawBytes = 2000
	recv := testStart.UnixMicro()

	for i := 0; i < 3; i++ {
		svc := fmt.Sprintf("svc-ovh-%d", i)
		env.appendLogs(0, svc, recv, mkLog(int64(800+i), svc, recv+int64(i), recv))
	}
	c, _ := env.startNew(cfg)
	waitFor(t, "the overhead to trigger the pressure valve", func() bool {
		return len(env.manifests()) >= 2
	})
	waitFor(t, "the footprint to settle below the cap", func() bool {
		return c.OpenFootprintBytes() <= cfg.MaxOpenRawBytes
	})
	require.Greater(t, c.OpenFootprintBytes(), c.OpenRawBytes(),
		"the footprint includes the per-builder overhead")

	env.flushUntilQuiet(c, 10*time.Second)
	require.Len(t, uniqueSorted(idsOf(env.readLogs())), 3)
}

// recordingAcker records the ids passed to every Ack call and can fail the first
// one. It pins the ack bookkeeping of ackCommitted without a full commit.
type recordingAcker struct {
	mu        sync.Mutex
	failFirst bool
	calls     [][]string
}

func (a *recordingAcker) ack(_ context.Context, ids ...string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, append([]string(nil), ids...))
	if a.failFirst {
		a.failFirst = false
		return errInjectedStore
	}
	return nil
}

func (a *recordingAcker) snapshot() [][]string {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([][]string, len(a.calls))
	copy(out, a.calls)
	return out
}

// ackFailConsumer wraps a consumer and can fail the first ack calls, simulating
// a commit whose upload+manifest succeeded but whose ack did not.
type ackFailConsumer struct {
	buffer.Consumer

	mu   sync.Mutex
	fail bool
}

func (c *ackFailConsumer) Ack(ctx context.Context, ids ...string) error {
	c.mu.Lock()
	fail := c.fail
	c.mu.Unlock()
	if fail {
		return errInjectedStore
	}
	return c.Consumer.Ack(ctx, ids...)
}

func (c *ackFailConsumer) setFail(v bool) {
	c.mu.Lock()
	c.fail = v
	c.mu.Unlock()
}

// spoolFiles returns the segment spool files in dir.
func spoolFiles(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, spoolFilePrefix+"*"+spoolFileSuffix))
	require.NoError(t, err)
	return files
}

// TestEntryRoutedToSeveralGroupsIsNotAckedByFirstCommit pins CR-01: the first
// group's builder commits (and seals synchronously) before the next group is
// added. Without the routing guard reference the entry would be acknowledged by
// that first commit, so a crash would lose the rows of the group that was not
// added yet.
func TestEntryRoutedToSeveralGroupsIsNotAckedByFirstCommit(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	events := &eventLog{}
	env.man = newHookManifest(env.realMan, events)
	cfg := env.config()
	cfg.Buffer = newHookBuffer(env.buf, events)
	cfg.SegmentTargetRawBytes = 1 // the first group's builder seals during routing
	recv := testStart.UnixMicro()

	// svc-a is first-seen, so its group is routed (and committed) first.
	env.appendLogs(0, "svc-a", recv,
		mkLog(1, "svc-a", recv, recv),
		mkLog(2, "svc-z", recv, recv))

	c, _ := env.startNew(cfg)
	env.waitQuiet(c, 2)
	require.Zero(t, env.pendingEntries())
	require.Zero(t, c.EntryRefs())

	ev := events.snapshot()
	var inserts []int
	for i, e := range ev {
		if len(e) >= len("insert:") && e[:len("insert:")] == "insert:" {
			inserts = append(inserts, i)
		}
	}
	require.Len(t, inserts, 2)
	ackIdx := events.first("ack")
	require.NotEqual(t, -1, ackIdx)
	require.Greater(t, ackIdx, inserts[0])
	require.Greater(t, ackIdx, inserts[1],
		"the entry is acknowledged only after both group builders committed")
	require.Len(t, uniqueSorted(idsOf(env.readLogs())), 2)
}

// TestAckFailureRestoresEveryReleasedRef pins CR-02: when an ack fails, the ids
// that were merely decremented (because another uncommitted builder still holds
// them) must be restored too. Otherwise the retry decrements them again and
// acknowledges an entry whose second builder has not committed.
func TestAckFailureRestoresEveryReleasedRef(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	c, err := New(env.config())
	require.NoError(t, err)

	// Builder b1 holds E1 and E2, builder b2 holds E2.
	c.refAdd(0, "E1")
	c.refAdd(0, "E2")
	c.refAdd(0, "E2")

	ack := &recordingAcker{failFirst: true}
	require.ErrorIs(t, c.ackCommitted(context.Background(), 0, ack.ack, []string{"E1", "E2"}),
		errInjectedStore)
	require.Equal(t, 2, c.EntryRefs(), "E1 and E2 still hold references")

	// The retry commits b1 again: E1 may be acknowledged, E2 may not (b2 has not
	// committed yet).
	require.NoError(t, c.ackCommitted(context.Background(), 0, ack.ack, []string{"E1", "E2"}))
	require.Equal(t, [][]string{{"E1"}, {"E1"}}, ack.snapshot(),
		"the retry must not acknowledge the shared entry")
	require.Equal(t, 1, c.EntryRefs(), "E2 is still held by b2")

	// Only b2's commit acknowledges E2.
	require.NoError(t, c.ackCommitted(context.Background(), 0, ack.ack, []string{"E2"}))
	require.Equal(t, [][]string{{"E1"}, {"E1"}, {"E2"}}, ack.snapshot())
	require.Zero(t, c.EntryRefs())
}

// TestLostPartitionDiscardsPendingBuilderAndNewOwnerCommits pins HI-07/N-04: a
// builder whose commit failed at the ack stage cannot retry through the closed
// consumer of a lost lease forever. It is discarded (its entries stay pending,
// its spool file is removed), and the new owner of the partition commits and
// acknowledges the entry.
func TestLostPartitionDiscardsPendingBuilderAndNewOwnerCommits(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	cfg := env.config()
	cfg.UploadRetries = 1
	cfg.UploadBackoff = time.Millisecond
	recv := testStart.UnixMicro()

	env.appendLogs(0, "svc-lease", recv, mkLog(1, "svc-lease", recv, recv))
	c, err := New(cfg)
	require.NoError(t, err)
	ctx := context.Background()

	old, err := env.buf.NewConsumer(GroupName, 0, "old-owner")
	require.NoError(t, err)
	failing := &ackFailConsumer{Consumer: old, fail: true}
	c.setConsumer(0, failing)

	entries, err := old.Read(ctx, 1, time.Millisecond)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	c.handleEntry(ctx, 0, failing, entries[0])
	require.Equal(t, 1, c.OpenBuilders())
	require.Equal(t, 1, c.EntryRefs())

	// The lease is lost: the flush uploads and inserts the manifest row, but its
	// ack fails, so the builder stays pending.
	require.Error(t, c.flushPartition(ctx, 0))
	require.Equal(t, 1, c.pendingBuilders())
	require.NotZero(t, c.PendingSpoolBytes())
	require.NotEmpty(t, spoolFiles(t, env.dir))

	// Losing the consumer discards the builder without acknowledging anything.
	c.closeConsumer(0)
	require.Zero(t, c.pendingBuilders())
	require.Zero(t, c.EntryRefs(), "the discard releases the refs without acking")
	require.Zero(t, c.PendingSpoolBytes())
	require.Empty(t, spoolFiles(t, env.dir), "the discarded builder's spool file is removed")
	require.Equal(t, int64(1), env.pendingEntries(), "the entry is still pending for the new owner")

	// The new owner recovers the entry, commits it and acks it.
	fresh, err := env.buf.NewConsumer(GroupName, 0, "new-owner")
	require.NoError(t, err)
	c.setConsumer(0, fresh)
	entries, err = fresh.Read(ctx, 1, time.Millisecond)
	require.NoError(t, err)
	require.Len(t, entries, 1, "the new consumer claims the pending entry")
	c.handleEntry(ctx, 0, fresh, entries[0])
	require.NoError(t, c.FlushAll(ctx))

	require.Zero(t, c.pendingBuilders())
	require.Zero(t, c.EntryRefs())
	require.Zero(t, env.pendingEntries())
	require.Len(t, env.manifests(), 2,
		"the failed-ack commit and the replayed commit (duplicates are de-duplicated by record id)")
	require.Len(t, uniqueSorted(idsOf(env.readLogs())), 1)
}

// TestRetryPendingIsolatesPartitions pins the per-partition retry of HI-07: a
// pending builder of one partition must not block the retry of another one.
func TestRetryPendingIsolatesPartitions(t *testing.T) {
	env := newTestEnv(t, 2, testStart)
	manifest := &flakyManifest{ChunkManifestRepository: env.realMan, failing: true}
	env.man = manifest
	cfg := env.config()
	cfg.UploadRetries = 1
	cfg.UploadBackoff = time.Millisecond
	recv := testStart.UnixMicro()

	env.appendLogs(0, "svc-p0", recv, mkLog(1, "svc-p0", recv, recv))
	env.appendLogs(1, "svc-p1", recv, mkLog(2, "svc-p1", recv, recv))
	c, err := New(cfg)
	require.NoError(t, err)
	ctx := context.Background()
	for p := 0; p < 2; p++ {
		cons, err := env.buf.NewConsumer(GroupName, p, fmt.Sprintf("node-%d", p))
		require.NoError(t, err)
		c.setConsumer(p, cons)
		entries, err := cons.Read(ctx, 1, time.Millisecond)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		c.handleEntry(ctx, p, cons, entries[0])
	}

	// Both commits fail at the manifest stage and become pending.
	require.Error(t, c.FlushAll(ctx))
	require.Equal(t, 2, c.pendingBuilders())

	// The outage ends; retrying partition 1 must not touch (or be blocked by)
	// partition 0's pending builder.
	manifest.setFailing(false)
	c.retryPending(ctx, 1)
	require.Equal(t, 1, c.pendingBuilders())
	c.mu.Lock()
	pendingPartition := c.pending[0].key.partition
	c.mu.Unlock()
	require.Equal(t, 0, pendingPartition, "only partition 0 is still pending")

	c.retryPending(ctx, 0)
	require.Zero(t, c.pendingBuilders())
	require.Zero(t, env.pendingEntries())
}

// TestFlushWaitsForInFlightSealsWithoutOpenBuilders pins the flushWhere half of
// HI-07: FlushAll must wait for a seal that another goroutine is running even
// when it found no open or pending builder to seal itself.
func TestFlushWaitsForInFlightSealsWithoutOpenBuilders(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	c, err := New(env.config())
	require.NoError(t, err)
	require.Zero(t, c.OpenBuilders())

	c.sealing.Add(1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.FlushAll(ctx) }()

	select {
	case err := <-done:
		t.Fatalf("FlushAll returned (%v) while a seal was still in flight", err)
	case <-time.After(20 * time.Millisecond):
	}
	c.sealing.Add(-1)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("FlushAll did not return after the in-flight seal finished")
	}
}

// TestUnusableDecodedRowsAreNotStored pins N-03: `null`, `{}` and records
// without a usable id/level (or span without valid ids) are malformed and never
// reach the glseg writer, so they cannot make a segment unreadable.
func TestUnusableDecodedRowsAreNotStored(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	recv := testStart.UnixMicro()
	trace := kernel.NewTraceID()
	spanID := kernel.NewSpanID()

	logPayload := append(marshalNDJSON(t, []domain.LogRecord{
		mkLog(1, "svc-n3", recv, recv),
	}), []byte("null\n{}\n{\"id\":0,\"level\":\"INFO\"}\n{\"id\":7}\n")...)
	spanPayload := append(marshalNDJSON(t, []tracingdomain.Span{
		mkSpan(trace, spanID, "svc-n3", recv, recv),
	}), []byte("null\n{}\n")...)
	noSpanID, err := json.Marshal(tracingdomain.Span{TraceID: trace, Service: "svc-n3"})
	require.NoError(t, err)
	noTraceID, err := json.Marshal(tracingdomain.Span{SpanID: spanID, Service: "svc-n3"})
	require.NoError(t, err)
	spanPayload = append(spanPayload, noSpanID...)
	spanPayload = append(spanPayload, '\n')
	spanPayload = append(spanPayload, noTraceID...)
	spanPayload = append(spanPayload, '\n')

	env.appendRaw(0, buffer.KindLog, "svc-n3", recv, logPayload, 5)
	env.appendRaw(0, buffer.KindSpan, "svc-n3", recv, spanPayload, 5)

	cfg := env.config()
	cfg.SegmentTargetRawBytes = 1 // seal each entry
	c, _ := env.startNew(cfg)
	env.waitQuiet(c, 2)

	require.Equal(t, 8, env.metrics.malformedCount(),
		"four unusable log lines and four unusable span lines")
	require.Len(t, env.readLogs(), 1)
	require.Len(t, env.readSpans(), 1)
	require.Zero(t, env.pendingEntries())
}

// TestQuarantineRetriedWithoutRestart: a dead-letter write that failed is retried
// by the running worker, so the entry does not stay pending (pinning the
// buffer's trim floor) until the process restarts.
func TestQuarantineRetriedWithoutRestart(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	sink := &recordingDeadLetter{err: errInjectedStore}
	cfg := env.config()
	cfg.DeadLetter = sink

	env.appendRaw(0, buffer.KindLog, "svc-poison", testStart.UnixMicro(), []byte("garbage\n"), 1)
	_, stop := env.startNew(cfg)
	defer func() { _ = stop() }()
	waitFor(t, "the entry to be read", func() bool { return env.metrics.readCount() >= 1 })
	require.Equal(t, int64(1), env.pendingEntries())

	sink.setErr(nil)
	waitFor(t, "the running worker to quarantine and acknowledge the entry", func() bool {
		return env.pendingEntries() == 0
	})
	require.Len(t, sink.snapshot(), 1)
}
