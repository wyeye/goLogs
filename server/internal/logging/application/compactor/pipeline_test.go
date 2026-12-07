package compactor

// Tests of the C1 merge pipeline mechanics (docs/perf-design.md §4): the
// whole-object read GET count, the failure paths (source GET error, corrupt
// source, cancellation, rejected manifest commit), the worker pool bounds and the
// memory budget.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// poolMetrics records the C1 pool gauges and the merge outcomes.
type poolMetrics struct {
	NoopMetrics

	mu           sync.Mutex
	busy         int
	maxBusy      int
	inflight     int64
	maxInflight  int64
	merged       int
	failedStages []string
}

func (m *poolMetrics) WorkersBusy(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.busy = n
	if n > m.maxBusy {
		m.maxBusy = n
	}
}

func (m *poolMetrics) InflightBytes(n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inflight = n
	if n > m.maxInflight {
		m.maxInflight = n
	}
}

func (m *poolMetrics) GroupMerged(logdomain.SegmentKind, int, int, int64, int64, int64, time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.merged++
}

func (m *poolMetrics) GroupFailed(_ logdomain.SegmentKind, stage string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failedStages = append(m.failedStages, stage)
}

func (m *poolMetrics) snapshot() (busy, maxBusy int, inflight, maxInflight int64, merged int, failed []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.busy, m.maxBusy, m.inflight, m.maxInflight, m.merged, append([]string(nil), m.failedStages...)
}

// failKeysStore fails the GETs of the keys selected by fail and counts the
// attempts per failing key.
type failKeysStore struct {
	objstore.Store
	fail func(key string) bool
	err  error

	mu       sync.Mutex
	attempts map[string]int
}

func (s *failKeysStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	if s.fail(key) {
		s.mu.Lock()
		if s.attempts == nil {
			s.attempts = make(map[string]int)
		}
		s.attempts[key]++
		s.mu.Unlock()
		return nil, s.err
	}
	return s.Store.GetRange(ctx, key, off, length)
}

// attemptCounts returns a copy of the failed GET counts per key.
func (s *failKeysStore) attemptCounts() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int, len(s.attempts))
	for k, v := range s.attempts {
		out[k] = v
	}
	return out
}

// cancellingStore cancels the merge's context once after GETs reads were issued.
type cancellingStore struct {
	objstore.Store
	after  int64
	n      atomic.Int64
	cancel context.CancelFunc
}

func (s *cancellingStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	if s.n.Add(1) >= s.after {
		s.cancel()
		return nil, context.Canceled
	}
	return s.Store.GetRange(ctx, key, off, length)
}

// requireEmptyDir requires that dir holds no file (no spool file was left behind).
func requireEmptyDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	require.Empty(t, names, "the merge must remove its spool file")
}

// smallLogSources stores n three-row log segments of one receive hour.
func smallLogSources(t *testing.T, f *fixture, n int) []logdomain.ChunkManifest {
	t.Helper()
	sources := make([]logdomain.ChunkManifest, 0, n)
	for s := 0; s < n; s++ {
		recs := make([]logdomain.LogRecord, 0, 3)
		for i := 0; i < 3; i++ {
			recs = append(recs, f.logRec(bucketUS+int64(s*3+i)*secUS, kernel.LevelInfo, svc,
				fmt.Sprintf("record %d-%d", s, i)))
		}
		sources = append(sources, f.addLogSegment(svc, bucketUS, recs))
	}
	return sources
}

// TestMergeSplitSmallSourcesUseOneGetEach pins item 1 of C1: a source below
// whole_read_max_bytes is fetched with exactly ONE whole-object GET, so K small
// sources make K source GETs (plus the verification read of the merged object)
// instead of the 3~5 ranged GETs each.
func TestMergeSplitSmallSourcesUseOneGetEach(t *testing.T) {
	f := newFixture(t)
	sources := smallLogSources(t, f, 6)
	counting := objstore.NewCounting(f.store)
	f.withConfig(t, func(c *Config) { c.Store = counting })

	before := runtime.NumGoroutine()
	merged, err := f.c.mergeSplit(t.Context(), logdomain.SegmentLog, sources, 2)
	require.NoError(t, err)
	requireNoGoroutineLeak(t, before)

	const k = 6
	// Every source is below 16MiB, so it is one whole-object GET. The merged
	// object stays below the 256KiB speculative tail window, so the verification
	// footer read is one more GET (HEAD is not a GET), and the merge PUTs once.
	snap := counting.Snapshot()
	require.Equal(t, int64(k+1), snap.Gets, "K whole-object source GETs plus one verification GET")
	require.Equal(t, int64(1), snap.Puts)
	require.Equal(t, int64(1), snap.Heads, "the verification HEADs the merged object once")
	for _, src := range sources {
		require.Equal(t, 1, f.store.readCount(src.S3Key), "one whole-object GET per small source")
	}
	require.Equal(t, int64(k*3), merged.RowCount)
}

// TestMergeSplitRangedPathKeepsFooterAndBlockGets pins the other half of item 1:
// a source above whole_read_max_bytes keeps the ranged path (footer read, then
// the block batches).
func TestMergeSplitRangedPathKeepsFooterAndBlockGets(t *testing.T) {
	f := newFixture(t)
	sources := smallLogSources(t, f, 4)
	counting := objstore.NewCounting(f.store)
	f.withConfig(t, func(c *Config) {
		c.Store = counting
		c.WholeReadMaxBytes = 1 // every source is "too big": ranged reads only
	})
	merged, err := f.c.mergeSplit(t.Context(), logdomain.SegmentLog, sources, 2)
	require.NoError(t, err)
	require.Equal(t, int64(12), merged.RowCount)
	// Per source: the speculative tail read (a tiny object fits the tail window,
	// so it also covers the header) plus one block batch. Plus the verification
	// footer GET of the merged object.
	snap := counting.Snapshot()
	require.Equal(t, int64(2*len(sources)+1), snap.Gets)
	for _, src := range sources {
		require.Equal(t, 2, f.store.readCount(src.S3Key),
			"a ranged source needs the footer and the block read")
	}
}

// TestMergeSplitSourceGetFailure checks the failure path: a failed source GET
// aborts the merge with the read stage classification, removes the spool file
// (none was written yet) and leaves no goroutine behind.
func TestMergeSplitSourceGetFailure(t *testing.T) {
	f := newFixture(t)
	sources := smallLogSources(t, f, 4)
	injected := errors.New("injected object-store failure")
	badKey := sources[2].S3Key
	f.withConfig(t, func(c *Config) {
		c.Store = &failKeysStore{Store: c.Store, err: injected,
			fail: func(key string) bool { return key == badKey }}
	})

	before := runtime.NumGoroutine()
	_, err := f.c.mergeSplit(t.Context(), logdomain.SegmentLog, sources, 2)
	require.Error(t, err)
	require.ErrorIs(t, err, injected)
	var se *stageError
	require.ErrorAs(t, err, &se)
	require.Equal(t, stageRead, se.stage)
	requireNoGoroutineLeak(t, before)
	requireEmptyDir(t, f.c.cfg.TempDir)
	require.Len(t, f.visible(t, logdomain.SegmentLog), 4, "nothing was committed")
}

// TestMergeSplitCorruptSource checks that a corrupt source block is still
// rejected with the read stage classification and glseg.ErrCorrupt.
func TestMergeSplitCorruptSource(t *testing.T) {
	f := newFixture(t)
	sources := smallLogSources(t, f, 3)
	ctx := t.Context()
	data, err := objstore.ReadRangeBytes(ctx, f.store, sources[1].S3Key, 0, -1)
	require.NoError(t, err)
	footer, err := glseg.ReadFooter(ctx, glseg.NewBytesReader(data), glseg.WithFooterLen(sources[1].FooterLen))
	require.NoError(t, err)
	blocks := footer.AllBlocks()
	require.NotEmpty(t, blocks)
	// Flip one byte of the compressed frame: the CRC-32C check of the block
	// header must catch it.
	off := blocks[0].Offset + glseg.BlockHeaderSize + 1
	require.Less(t, off, int64(len(data)))
	data[off] ^= 0xff
	require.NoError(t, f.store.Put(ctx, sources[1].S3Key, bytes.NewReader(data), int64(len(data)), nil))

	before := runtime.NumGoroutine()
	_, err = f.c.mergeSplit(ctx, logdomain.SegmentLog, sources, 2)
	require.Error(t, err)
	require.ErrorIs(t, err, glseg.ErrCorrupt)
	var se *stageError
	require.ErrorAs(t, err, &se)
	require.Equal(t, stageRead, se.stage)
	requireNoGoroutineLeak(t, before)
	requireEmptyDir(t, f.c.cfg.TempDir)
}

// TestMergeSplitCancelledMidRead checks that a cancelled context aborts the
// merge in the read stage, leaves no prefetch goroutine and no spool file.
func TestMergeSplitCancelledMidRead(t *testing.T) {
	f := newFixture(t)
	sources := smallLogSources(t, f, 5)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.withConfig(t, func(c *Config) {
		c.Store = &cancellingStore{Store: c.Store, after: 2, cancel: cancel}
	})

	before := runtime.NumGoroutine()
	_, err := f.c.mergeSplit(ctx, logdomain.SegmentLog, sources, 2)
	require.Error(t, err)
	require.ErrorIs(t, err, context.Canceled)
	var se *stageError
	require.ErrorAs(t, err, &se)
	require.Equal(t, stageRead, se.stage)
	requireNoGoroutineLeak(t, before)
	requireEmptyDir(t, f.c.cfg.TempDir)
}

// TestMergeSplitRejectedCommitKeepsOrphanHandling pins the manifest failure path
// of R1-026 on the pipeline: the upload orphan is deleted again, the failure is
// classified as the manifest stage and the spool file is removed.
func TestMergeSplitRejectedCommitKeepsOrphanHandling(t *testing.T) {
	f := newFixture(t)
	sources := smallLogSources(t, f, 3)
	expiring := &expiringManifest{ChunkManifestRepository: f.manifest, id: sources[2].SegmentID}
	f.withConfig(t, func(c *Config) { c.Manifest = expiring })

	before := runtime.NumGoroutine()
	_, err := f.c.mergeSplit(t.Context(), logdomain.SegmentLog, sources, 2)
	require.Error(t, err)
	require.ErrorIs(t, err, logdomain.ErrSourcesChanged)
	var se *stageError
	require.ErrorAs(t, err, &se)
	require.Equal(t, stageManifest, se.stage)
	requireNoGoroutineLeak(t, before)
	requireEmptyDir(t, f.c.cfg.TempDir)
	require.Len(t, f.store.deletedKeys(), 1, "the uploaded orphan is deleted again")
}

// manyGroupFixture stores groups sources of services at one receive hour.
func manyGroupFixture(t *testing.T, services []string, perGroup int) *fixture {
	t.Helper()
	f := newFixture(t)
	for _, service := range services {
		for s := 0; s < perGroup; s++ {
			recs := make([]logdomain.LogRecord, 0, 4)
			for i := 0; i < 4; i++ {
				recs = append(recs, f.logRec(bucketUS+int64(s*4+i)*secUS, kernel.LevelInfo, service,
					fmt.Sprintf("record %s-%d-%d", service, s, i)))
			}
			f.addLogSegment(service, bucketUS, recs)
		}
	}
	return f
}

// TestCompactKindWorkerPoolBounds pins item 4: the pool never runs more merges
// than compactor.workers, the memory budget is respected and the gauge falls back
// to zero.
func TestCompactKindWorkerPoolBounds(t *testing.T) {
	services := []string{"svc-a", "svc-b", "svc-c", "svc-d", "svc-e", "svc-f"}
	f := manyGroupFixture(t, services, 3)
	m := &poolMetrics{}
	f.withConfig(t, func(c *Config) {
		c.Metrics = m
		c.Workers = 2
		// A latency floor makes the merges overlap instead of racing through the
		// small sources one after the other.
		c.Store = objstore.NewLatency(c.Store, objstore.LatencyConfig{Base: 3 * time.Millisecond, Seed: 7})
	})

	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, len(services), stats.Merged)
	require.Zero(t, stats.Errors)

	busy, maxBusy, inflight, maxInflight, merged, failed := m.snapshot()
	require.Equal(t, 2, maxBusy, "two workers must overlap on six independent groups")
	require.LessOrEqual(t, maxBusy, 2, "the pool never exceeds compactor.workers")
	require.Zero(t, busy, "every worker is idle again")
	require.Zero(t, inflight, "the memory budget is released")
	require.Positive(t, maxInflight)
	require.LessOrEqual(t, maxInflight, f.c.cfg.MaxInflightRawBytes)
	require.Equal(t, len(services), merged)
	require.Empty(t, failed)
	require.Len(t, f.visible(t, logdomain.SegmentSpan), 0)
}

// TestCompactKindMemoryBudgetSerializesOversizedSplits pins the budget rule: a
// split larger than the whole budget runs alone, so the reserved bytes never
// reach the sum of two splits.
func TestCompactKindMemoryBudgetSerializesOversizedSplits(t *testing.T) {
	services := []string{"svc-a", "svc-b", "svc-c"}
	f := manyGroupFixture(t, services, 3)
	// One split per group: the merged-segment cap is huge, the inflight budget is
	// smaller than any split, so the merges must be serialized. Since C2 the
	// reservation is the streaming merge's estimated peak memory
	// (Compactor.streamReserve), not the sum of raw_bytes.
	var wantMax int64
	rows, err := f.manifest.ListCompactable(t.Context(), logdomain.SegmentLog, bucketUS+hourUS, 0)
	require.NoError(t, err)
	perService := map[string][]logdomain.ChunkManifest{}
	for _, row := range rows {
		perService[row.Service] = append(perService[row.Service], row)
	}
	require.Len(t, perService, len(services))
	for _, members := range perService {
		if r := f.c.streamReserve(members); r > wantMax {
			wantMax = r
		}
	}
	require.Positive(t, wantMax)

	m := &poolMetrics{}
	f.withConfig(t, func(c *Config) {
		c.Metrics = m
		c.Workers = 4
		c.MaxInflightRawBytes = 1 // smaller than any split
	})

	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, len(services), stats.Merged)
	_, maxBusy, inflight, maxInflight, _, _ := m.snapshot()
	require.Zero(t, inflight, "the budget is released at the end")
	require.Equal(t, wantMax, maxInflight,
		"an oversized split runs alone: the reservation never adds two splits up")
	require.LessOrEqual(t, maxBusy, 3)
}

// TestRunOnceStatsIndependentOfWorkers compares the run statistics of the serial
// pool (workers=1) with the parallel one (workers=4) on the same input.
func TestRunOnceStatsIndependentOfWorkers(t *testing.T) {
	services := []string{"svc-a", "svc-b", "svc-c"}
	run := func(workers int) (Stats, int64) {
		f := manyGroupFixture(t, services, 3)
		f.withConfig(t, func(c *Config) { c.Workers = workers })
		stats, err := f.c.RunOnce(t.Context())
		require.NoError(t, err)
		var rows int64
		for _, m := range f.visible(t, logdomain.SegmentLog) {
			rows += m.RowCount
		}
		return stats, rows
	}
	serial, serialRows := run(1)
	parallel, parallelRows := run(4)
	require.Equal(t, serial, parallel)
	require.Equal(t, serialRows, parallelRows)
	require.Equal(t, len(services), serial.Merged)
	require.Equal(t, 3*len(services), serial.SegmentsIn)
}

// TestWorkerPoolIsolatesPersistentFailure pins the unchanged failure isolation:
// one group whose sources cannot be read is counted once and does not stop or
// retry the other group in the same run.
func TestWorkerPoolIsolatesPersistentFailure(t *testing.T) {
	f := newFixture(t)
	// "bad-svc" sorts first, so the pool starts it before the healthy group.
	var badKeys []string
	for s := 0; s < 4; s++ {
		m := f.addLogSegment("bad-svc", bucketUS, []logdomain.LogRecord{
			f.logRec(bucketUS+int64(s)*secUS, kernel.LevelInfo, "bad-svc", "unreadable"),
		})
		badKeys = append(badKeys, m.S3Key)
	}
	good := make([]logdomain.ChunkManifest, 0, 4)
	for s := 0; s < 4; s++ {
		good = append(good, f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{
			f.logRec(bucketUS+int64(s)*secUS, kernel.LevelInfo, svc, "readable"),
		}))
	}
	injected := errors.New("injected object-store failure")
	bad := make(map[string]struct{}, len(badKeys))
	for _, key := range badKeys {
		bad[key] = struct{}{}
	}
	m := &poolMetrics{}
	failing := &failKeysStore{Store: f.store, err: injected,
		fail: func(key string) bool { _, ok := bad[key]; return ok }}
	f.withConfig(t, func(c *Config) {
		c.Metrics = m
		c.Workers = 4
		c.Store = failing
	})

	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, stats.Errors)
	require.Equal(t, 1, stats.Merged)
	require.Equal(t, 4, stats.SegmentsIn)

	_, _, _, _, merged, failed := m.snapshot()
	require.Equal(t, 1, merged)
	require.Equal(t, []string{stageRead}, failed, "the failure is classified as a read stage failure")

	// The failing group was attempted once: with a read-ahead of 3 at most three
	// of its sources were opened, and no source was read twice.
	attempts := failing.attemptCounts()
	reads := 0
	for _, key := range badKeys {
		require.LessOrEqual(t, attempts[key], 1, "a failed group is not retried within the run")
		reads += attempts[key]
	}
	require.Positive(t, reads)
	// The healthy group was merged; the failed group's sources stay COMMITTED.
	visible := f.visible(t, logdomain.SegmentLog)
	var goodVisible, badVisible int
	for _, row := range visible {
		switch row.Service {
		case svc:
			goodVisible++
			require.Equal(t, int64(4), row.RowCount)
		case "bad-svc":
			badVisible++
		}
	}
	require.Equal(t, 1, goodVisible)
	require.Equal(t, 4, badVisible, "a failed group's sources are not touched")

	// A second run retries the failed group (a new run, not the same one).
	stats, err = f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Zero(t, stats.Merged)
	require.Equal(t, 1, stats.Errors)
}

// TestRunOnceCancelStopsDispatch checks that a cancelled context stops the pool,
// returns the context error and leaves no goroutine behind.
func TestRunOnceCancelStopsDispatch(t *testing.T) {
	services := []string{"svc-a", "svc-b", "svc-c", "svc-d"}
	f := manyGroupFixture(t, services, 3)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.withConfig(t, func(c *Config) {
		c.Workers = 2
		c.Store = &cancellingStore{Store: c.Store, after: 3, cancel: cancel}
	})

	before := runtime.NumGoroutine()
	_, err := f.c.RunOnce(ctx)
	require.Error(t, err)
	require.ErrorIs(t, err, context.Canceled)
	requireNoGoroutineLeak(t, before)
	requireEmptyDir(t, f.c.cfg.TempDir)
}
