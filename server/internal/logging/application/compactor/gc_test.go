package compactor

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// TestGCOrphans deletes only objects that are old AND have no manifest row in
// any state (docs/glseg.md §7).
func TestGCOrphans(t *testing.T) {
	f := newFixture(t)
	// Two sources that the compactor turns into one COMPACTED-group + merged row.
	f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{f.logRec(bucketUS, kernel.LevelInfo, svc, "a")})
	f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{f.logRec(bucketUS+secUS, kernel.LevelInfo, svc, "b")})
	_, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	compacted, err := f.manifest.ListCompactedBefore(t.Context(), f.clock.Now().UnixMicro()+1, 10)
	require.NoError(t, err)
	require.Len(t, compacted, 2)
	merged := f.visible(t, logdomain.SegmentLog)[0]

	// A COMMITTED segment that no compactor has touched (single member group).
	committed := f.addLogSegment(otherSvc, bucketUS, []logdomain.LogRecord{
		f.logRec(bucketUS, kernel.LevelInfo, otherSvc, "c"),
	})

	// A row the Janitor claimed (or failed to revert): its object is no longer
	// referenced and the GC must collect it.
	expired := f.addLogSegment(otherSvc, bucketUS, []logdomain.LogRecord{
		f.logRec(bucketUS+secUS, kernel.LevelInfo, otherSvc, "d"),
	})
	require.NoError(t, f.manifest.MarkExpired(t.Context(), []string{expired.SegmentID}))

	// Old orphans under both prefixes.
	logOrphanKey := orphanKey("logs", svc, "0123456789abcdef0123456789abcdef")
	spanOrphanKey := orphanKey("spans", svc, "fedcba9876543210fedcba9876543210")
	require.NoError(t, f.store.Put(t.Context(), logOrphanKey, bytes.NewReader([]byte("orphan")), 6, nil))
	require.NoError(t, f.store.Put(t.Context(), spanOrphanKey, bytes.NewReader([]byte("orphan")), 6, nil))
	// A foreign object under logs/ is not a segment and must be kept.
	notesKey := "logs/" + svc + "/dt=2025-01-01/hh=03/notes.txt"
	require.NoError(t, f.store.Put(t.Context(), notesKey, bytes.NewReader([]byte("notes")), 5, nil))

	// Everything uploaded so far becomes 3h old, then a fresh orphan appears.
	f.clock.Advance(3 * time.Hour)
	freshKey := orphanKey("logs", svc, "00112233445566778899aabbccddeeff")
	require.NoError(t, f.store.Put(t.Context(), freshKey, bytes.NewReader([]byte("fresh")), 5, nil))

	deleted, err := f.c.GCOrphans(t.Context())
	require.NoError(t, err)
	require.Equal(t, 3, deleted)
	require.ElementsMatch(t, []string{logOrphanKey, spanOrphanKey, expired.S3Key}, f.store.deletedKeys())

	require.False(t, f.store.hasObject(t, logOrphanKey))
	require.False(t, f.store.hasObject(t, spanOrphanKey))
	require.True(t, f.store.hasObject(t, freshKey), "a fresh object may still be mid-commit")
	require.True(t, f.store.hasObject(t, notesKey), "non-segment objects are never deleted")
	require.True(t, f.store.hasObject(t, committed.S3Key), "COMMITTED objects are kept")
	require.False(t, f.store.hasObject(t, expired.S3Key), "an EXPIRED row no longer references its object")
	require.True(t, f.store.hasObject(t, merged.S3Key), "the merged object is kept")
	for _, c := range compacted {
		require.True(t, f.store.hasObject(t, c.S3Key), "COMPACTED objects are kept until retention")
	}
}

// TestGCOrphansSecondPass checks the GC is idempotent.
func TestGCOrphansSecondPass(t *testing.T) {
	f := newFixture(t)
	key := orphanKey("logs", svc, "0123456789abcdef0123456789abcdef")
	require.NoError(t, f.store.Put(t.Context(), key, bytes.NewReader([]byte("orphan")), 6, nil))
	f.clock.Advance(3 * time.Hour)
	deleted, err := f.c.GCOrphans(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, deleted)
	deleted, err = f.c.GCOrphans(t.Context())
	require.NoError(t, err)
	require.Zero(t, deleted)
}

// TestGCOrphansCancelled stops the GC from the context.
func TestGCOrphansCancelled(t *testing.T) {
	f := newFixture(t)
	key := orphanKey("logs", svc, "0123456789abcdef0123456789abcdef")
	require.NoError(t, f.store.Put(t.Context(), key, bytes.NewReader([]byte("orphan")), 6, nil))
	f.clock.Advance(3 * time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := f.c.GCOrphans(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, f.store.hasObject(t, key))
}

// TestGCOrphansMetrics checks the metrics hook of the GC.
func TestGCOrphansMetrics(t *testing.T) {
	m := &recordingMetrics{}
	f := newFixture(t, func(c *Config) { c.Metrics = m })
	key := orphanKey("logs", svc, "0123456789abcdef0123456789abcdef")
	require.NoError(t, f.store.Put(t.Context(), key, bytes.NewReader([]byte("orphan")), 6, nil))
	f.clock.Advance(3 * time.Hour)
	_, err := f.c.GCOrphans(t.Context())
	require.NoError(t, err)
	scanned, deleted := m.gcStats()
	require.Equal(t, 1, scanned)
	require.Equal(t, 1, deleted)
}

// TestRateLimiter checks the GC lookups are rate limited but bursty.
func TestRateLimiter(t *testing.T) {
	l := newRateLimiter(1000)
	ctx := t.Context()
	start := time.Now()
	for i := 0; i < 1200; i++ {
		require.NoError(t, l.wait(ctx))
		if i == 50 {
			require.Less(t, time.Since(start), time.Second, "the burst must be free")
		}
	}
	require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond, "beyond the burst the limiter waits")
	require.Less(t, time.Since(start), 5*time.Second)
}

// orphanKey builds a segment object key for id under prefix/service.
func orphanKey(prefix, service, id string) string {
	return prefix + "/" + service + "/dt=2025-01-01/hh=03/" + id + ".glseg"
}

// recordingMetrics records the metrics callbacks.
type recordingMetrics struct {
	mu      sync.Mutex
	merged  []logdomain.SegmentKind
	failed  []string
	gc      [2]int
	gcCalls int
}

func (m *recordingMetrics) GroupMerged(kind logdomain.SegmentKind, level, sources int, rows, rawBytes, storedBytes int64, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.merged = append(m.merged, kind)
}

func (m *recordingMetrics) StreamFallback(kind logdomain.SegmentKind) {}

func (m *recordingMetrics) GroupFailed(kind logdomain.SegmentKind, stage string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed = append(m.failed, stage)
}

func (m *recordingMetrics) StageDone(kind logdomain.SegmentKind, stage string, elapsed time.Duration) {
}

func (m *recordingMetrics) GetsDone(kind logdomain.SegmentKind, gets int64) {}

func (m *recordingMetrics) InflightBytes(n int64) {}

func (m *recordingMetrics) WorkersBusy(n int) {}

func (m *recordingMetrics) OrphansCollected(scanned, deleted int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gc = [2]int{scanned, deleted}
	m.gcCalls++
}

func (m *recordingMetrics) gcStats() (int, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.gc[0], m.gc[1]
}

// TestObjectMeta checks the object metadata of merged segments.
func TestObjectMeta(t *testing.T) {
	meta := &glseg.Meta{FormatVersion: 1, Kind: glseg.KindLog, Rows: 42}
	got := objectMeta(meta)
	require.Equal(t, "1", got["golog-format"])
	require.Equal(t, "log", got["golog-kind"])
	require.Equal(t, "42", got["golog-rows"])
}

// TestSegmentIDFromKeyPrefix keeps the prefix list of the GC explicit.
func TestSegmentIDFromKeyPrefix(t *testing.T) {
	for _, prefix := range []string{"logs/", "spans/"} {
		id := strings.Repeat("ab", 16)
		require.Equal(t, id, segmentIDFromKey(prefix+"svc/dt=2025-01-01/hh=03/"+id+".glseg"))
	}
}

// countingChecker counts the manifest lookups of GCOrphans.
type countingChecker struct {
	logdomain.ChunkManifestRepository
	batchCalls int
	getCalls   int
	maxBatch   int
}

func (c *countingChecker) Get(ctx context.Context, id string) (*logdomain.ChunkManifest, error) {
	c.getCalls++
	return c.ChunkManifestRepository.Get(ctx, id)
}

func (c *countingChecker) ExistingSegmentIDs(ctx context.Context, ids []string) (map[string]struct{}, error) {
	c.batchCalls++
	if len(ids) > c.maxBatch {
		c.maxBatch = len(ids)
	}
	return c.ChunkManifestRepository.(logdomain.SegmentExistenceChecker).ExistingSegmentIDs(ctx, ids)
}

// TestGCOrphansBatchesManifestLookups: 1100 orphan candidates cost 3 queries
// (500 per batch), not 1100 single-row SELECTs.
func TestGCOrphansBatchesManifestLookups(t *testing.T) {
	f := newFixture(t)
	counter := &countingChecker{ChunkManifestRepository: f.c.cfg.Manifest}
	f.c.cfg.Manifest = counter
	const n = 1100
	for i := 0; i < n; i++ {
		id := strings.Repeat("0", 24) + fmt.Sprintf("%08x", i)
		require.NoError(t, f.store.Put(t.Context(), orphanKey("logs", svc, id), bytes.NewReader([]byte("x")), 1, nil))
	}
	f.clock.Advance(3 * time.Hour)
	f.c.cfg.Clock = f.clock

	deleted, err := f.c.GCOrphans(t.Context())
	require.NoError(t, err)
	require.Equal(t, n, deleted)
	require.Zero(t, counter.getCalls, "no per-object SELECT")
	require.Equal(t, 3, counter.batchCalls)
	require.LessOrEqual(t, counter.maxBatch, gcBatchSize)
}

// HI-11: the orphan age is configurable (compactor.orphan_age); it must not be
// hard-coded to DefaultOrphanAge.
func TestGCOrphansUsesConfiguredOrphanAge(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.OrphanAge = 10 * time.Minute })
	oldKey := orphanKey("logs", svc, "0123456789abcdef0123456789abcdef")
	require.NoError(t, f.store.Put(t.Context(), oldKey, bytes.NewReader([]byte("old")), 3, nil))
	f.clock.Advance(20 * time.Minute)
	freshKey := orphanKey("logs", svc, "00112233445566778899aabbccddeeff")
	require.NoError(t, f.store.Put(t.Context(), freshKey, bytes.NewReader([]byte("new")), 3, nil))

	deleted, err := f.c.GCOrphans(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, deleted)
	require.False(t, f.store.hasObject(t, oldKey))
	require.True(t, f.store.hasObject(t, freshKey), "an object younger than OrphanAge is kept")

	// The default remains 2h.
	require.Equal(t, DefaultOrphanAge, newFixture(t).c.Config().OrphanAge)
}
