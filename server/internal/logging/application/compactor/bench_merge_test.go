package compactor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// The compaction benchmark of docs/perf-design.md §6.1: merge K small sources
// into one segment with an injected S3 round-trip, reporting the wall time, the
// object-store GETs/PUTs, the per-stage time (Metrics.StageDone), the allocations
// and the live-heap delta. It is the baseline for C1 (whole-object reads,
// prefetch, worker pool); the "before C1" numbers of docs/perf-baseline.md §2.3
// were taken with the same fixture.
//
// Each source is 1500 rows (~267 KiB raw, ~12 KiB stored) and the merged segment
// is ~185 KiB stored, so every contiguous buffer stays below the 256 KiB limit
// of COMMON.md §2b.

// benchMergeSources is the number of source segments one merge processes.
const benchMergeSources = 20

// benchMergeRowsPerSource is the number of records of one source segment
// (~267 KiB of NDJSON, ~12 KiB stored).
const benchMergeRowsPerSource = 1500

// benchCompactorRTT mirrors the simulated S3 round-trip: 30ms ± 15ms.
// GOLOG_BENCH_RTT_MS overrides the base latency.
func benchCompactorRTT(tb testing.TB) objstore.LatencyConfig {
	tb.Helper()
	base := 30 * time.Millisecond
	if v := os.Getenv("GOLOG_BENCH_RTT_MS"); v != "" {
		ms, err := strconv.Atoi(v)
		if err != nil || ms < 0 {
			tb.Fatalf("invalid GOLOG_BENCH_RTT_MS %q", v)
		}
		base = time.Duration(ms) * time.Millisecond
	}
	return objstore.LatencyConfig{Base: base, Jitter: base / 2, PerMiB: base / 10, Seed: 1}
}

// mergeBench is one merge fixture: K committed log segments plus a compactor
// whose store counts requests and simulates S3 latency.
type mergeBench struct {
	c        *Compactor
	counting *objstore.CountingStore
	metrics  *stageMetrics
	sources  []logdomain.ChunkManifest
}

// newMergeBench builds and uploads K source segments of one receive hour.
func newMergeBench(tb testing.TB, k int) *mergeBench {
	tb.Helper()
	ctx := context.Background()
	mem := objstore.NewMemory()
	counting := objstore.NewCounting(mem)
	manifest := memory.NewManifest(nil)
	metrics := newStageMetrics()
	c, err := New(Config{
		Manifest:       manifest,
		Store:          objstore.NewLatency(counting, benchCompactorRTT(tb)),
		BucketLocation: time.UTC,
		Clock:          kernel.NewFakeClock(time.UnixMicro(bucketUS).Add(90 * time.Minute)),
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		TempDir:        tb.TempDir(),
		BlockRawBytes:  32 << 10,
		Metrics:        metrics,
	})
	require.NoError(tb, err)
	mb := &mergeBench{c: c, counting: counting, metrics: metrics}
	for s := 0; s < k; s++ {
		b := glseg.NewLogBuilder(glseg.Options{
			Service:       svc,
			BucketStartUS: bucketUS,
			SegmentID:     kernel.NewSegmentID(),
			BlockRawBytes: 32 << 10,
			CreatedUS:     bucketUS,
		})
		for i := 0; i < benchMergeRowsPerSource; i++ {
			ts := bucketUS + int64(s*benchMergeRowsPerSource+i)*secUS/10
			b.Add(logdomain.LogRecord{
				ID:       kernel.RecordID(int64(700_000 + s*benchMergeRowsPerSource + i)),
				TsUS:     ts,
				RecvUS:   ts + 1000,
				Level:    kernel.LevelInfo,
				Service:  svc,
				Instance: "pod-1",
				Msg:      fmt.Sprintf("payment timeout while calling gateway seq=%d", i),
			})
		}
		var buf bytes.Buffer
		meta, size, err := b.Encode(&buf)
		require.NoError(tb, err)
		require.LessOrEqual(tb, size, int64(200<<10), "source objects stay small (COMMON.md §2b)")
		key := glseg.ObjectKey(glseg.KindLog, meta.Service, kernel.TimeFromMicro(meta.BucketStartUS), time.UTC, meta.SegmentID)
		require.NoError(tb, mem.Put(ctx, key, bytes.NewReader(buf.Bytes()), size, objectMeta(meta)))
		row := logdomain.ChunkManifest{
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
			S3Key:         key,
			FormatVersion: int(meta.FormatVersion),
			CreatedUS:     meta.CreatedUS,
		}
		require.NoError(tb, manifest.Insert(ctx, row))
		stored, err := manifest.Get(ctx, row.SegmentID)
		require.NoError(tb, err)
		mb.sources = append(mb.sources, *stored)
	}
	return mb
}

// BenchmarkMergeSplit measures one merge of K sources into one segment.
func BenchmarkMergeSplit(b *testing.B) {
	ctx := context.Background()
	var (
		gets, puts, readBytes int64
		heapDelta             int64
		wall                  time.Duration
	)
	stages := map[string]time.Duration{}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		// The merge marks its sources COMPACTED and uploads a new object, so
		// every iteration starts from a fresh fixture (outside the timed part).
		b.StopTimer()
		mb := newMergeBench(b, benchMergeSources)
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		mb.counting.Reset()
		b.StartTimer()

		mergeStart := time.Now()
		merged, err := mb.c.mergeSplit(ctx, logdomain.SegmentLog, mb.sources, 2)
		wall += time.Since(mergeStart)

		b.StopTimer()
		require.NoError(b, err)
		require.Equal(b, int64(benchMergeSources*benchMergeRowsPerSource), merged.RowCount)
		runtime.ReadMemStats(&after)
		if delta := int64(after.HeapAlloc) - int64(before.HeapAlloc); delta > 0 {
			heapDelta += delta
		}
		snap := mb.counting.Snapshot()
		gets += snap.Gets
		puts += snap.Puts
		readBytes += snap.GetBytes
		st, _, _, _ := mb.metrics.snapshot()
		for stage, d := range st {
			stages[stage] += d
		}
	}
	b.StopTimer()

	ops := float64(b.N)
	b.ReportMetric(float64(wall.Milliseconds())/ops, "wall_ms")
	b.ReportMetric(float64(gets)/ops, "gets/op")
	b.ReportMetric(float64(puts)/ops, "puts/op")
	b.ReportMetric(float64(readBytes)/ops, "getbytes/op")
	b.ReportMetric(float64(heapDelta)/ops, "heap_delta_B")
	for _, stage := range mergeStages {
		b.ReportMetric(float64(stages[stage].Milliseconds())/ops, stage+"_ms")
	}
}
