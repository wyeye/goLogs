package compactor

// Multi-group compaction benchmark (docs/perf-design.md §4 item 4): the same
// workload run with workers=1, 2 and 4, reporting the wall time, the object-store
// GETs/PUTs and the per-stage time of one RunOnce.

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// benchGroupServices and benchGroupSources shape the multi-group benchmark: one
// group per service, each with the given number of sources.
const (
	benchGroupServices = 6
	benchGroupSources  = 5
)

// newMergeGroupBench stores benchGroupServices groups of benchGroupSources log
// segments of one receive hour and returns a compactor with the given pool size.
func newMergeGroupBench(tb testing.TB, workers int) (*Compactor, *objstore.CountingStore, *stageMetrics) {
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
		Workers:        workers,
		Metrics:        metrics,
	})
	require.NoError(tb, err)
	for s := 0; s < benchGroupServices; s++ {
		service := fmt.Sprintf("bench-svc-%d", s)
		for n := 0; n < benchGroupSources; n++ {
			b := glseg.NewLogBuilder(glseg.Options{
				Service:       service,
				BucketStartUS: bucketUS,
				SegmentID:     kernel.NewSegmentID(),
				BlockRawBytes: 32 << 10,
				CreatedUS:     bucketUS,
			})
			for i := 0; i < benchMergeRowsPerSource; i++ {
				ts := bucketUS + int64(n*benchMergeRowsPerSource+i)*secUS/10
				b.Add(logdomain.LogRecord{
					ID:       kernel.RecordID(int64(800_000 + s*1_000_000 + n*benchMergeRowsPerSource + i)),
					TsUS:     ts,
					RecvUS:   ts + 1000,
					Level:    kernel.LevelInfo,
					Service:  service,
					Instance: "pod-1",
					Msg:      fmt.Sprintf("payment timeout while calling gateway seq=%d", i),
				})
			}
			var buf bytes.Buffer
			meta, size, err := b.Encode(&buf)
			require.NoError(tb, err)
			key := glseg.ObjectKey(glseg.KindLog, meta.Service, kernel.TimeFromMicro(meta.BucketStartUS), time.UTC, meta.SegmentID)
			require.NoError(tb, mem.Put(ctx, key, bytes.NewReader(buf.Bytes()), size, objectMeta(meta)))
			require.NoError(tb, manifest.Insert(ctx, logdomain.ChunkManifest{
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
				FooterLen:     meta.FooterLen,
				S3Key:         key,
				FormatVersion: int(meta.FormatVersion),
				CreatedUS:     meta.CreatedUS,
			}))
		}
	}
	return c, counting, metrics
}

// BenchmarkMergeGroups measures one RunOnce over benchGroupServices independent
// groups with workers=1, 2 and 4. It is the before/after of docs/perf-baseline.md
// "After C1" for the worker pool.
func BenchmarkMergeGroups(b *testing.B) {
	for _, workers := range []int{1, 2, 4} {
		workers := workers
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			ctx := context.Background()
			var (
				wall                  time.Duration
				gets, puts, readBytes int64
				merged                int64
			)
			stages := map[string]time.Duration{}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				c, counting, metrics := newMergeGroupBench(b, workers)
				counting.Reset()
				b.StartTimer()

				start := time.Now()
				stats, err := c.RunOnce(ctx)
				wall += time.Since(start)

				b.StopTimer()
				require.NoError(b, err)
				require.Equal(b, benchGroupServices, stats.Merged)
				merged += int64(stats.Merged)
				snap := counting.Snapshot()
				gets += snap.Gets
				puts += snap.Puts
				readBytes += snap.GetBytes
				st, _, _, _ := metrics.snapshot()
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
			b.ReportMetric(float64(merged)/ops, "merges/op")
			for _, stage := range mergeStages {
				b.ReportMetric(float64(stages[stage].Milliseconds())/ops, stage+"_ms")
			}
		})
	}
}
