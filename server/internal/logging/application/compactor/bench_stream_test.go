package compactor

// Benchmarks of the C2 streaming merge (docs/perf-baseline.md "After C2"):
// the same fixture as BenchmarkMergeSplit (K small sources, simulated S3
// round-trips) through the streaming k-way merge and through the legacy builder
// path, so the wall time and the peak heap of the two data paths can be compared
// directly. Every buffer stays below the 256 KiB limit of COMMON.md §2b.

import (
	"context"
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

// peakHeapTB is peakHeap for benchmarks.
func peakHeapTB(tb testing.TB, fn func()) int64 {
	tb.Helper()
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	stop := make(chan struct{})
	var peak atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var ms runtime.MemStats
		for {
			select {
			case <-stop:
				return
			default:
			}
			runtime.ReadMemStats(&ms)
			if v := int64(ms.HeapAlloc); v > peak.Load() {
				peak.Store(v)
			}
			time.Sleep(100 * time.Microsecond)
		}
	}()
	fn()
	close(stop)
	wg.Wait()
	return peak.Load() - int64(base.HeapAlloc)
}

// BenchmarkMergeStreamVsLegacy merges K sources with both data paths.
func BenchmarkMergeStreamVsLegacy(b *testing.B) {
	ctx := context.Background()
	for _, sources := range []int{6, benchMergeSources} {
		sources := sources
		for _, shape := range []string{"stream", "legacy"} {
			shape := shape
			b.Run("shape="+shape+"/sources="+itoa(sources), func(b *testing.B) {
				var (
					wall      time.Duration
					peak      int64
					gets      int64
					rowsIn    int64
					segmentBs int64
				)
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					mb := newMergeBench(b, sources)
					stages := newStageClock()
					counted := objstore.NewCounting(mb.c.cfg.Store)
					first := mb.sources[0]
					ids := make([]string, len(mb.sources))
					var raw int64
					for j := range mb.sources {
						ids[j] = mb.sources[j].SegmentID
						raw += mb.sources[j].RawBytes
					}
					rowsIn = first.RowCount
					opts := glseg.Options{
						Service:       first.Service,
						BucketStartUS: first.BucketStartUS,
						SegmentID:     kernel.NewSegmentID(),
						BlockRawBytes: mb.c.cfg.BlockRawBytes,
						CreatedUS:     mb.c.cfg.Clock.Now().UTC().UnixMicro(),
						MergedFrom:    ids,
					}
					b.StartTimer()

					start := time.Now()
					var (
						path string
						err  error
						size int64
					)
					peak = peakHeapTB(b, func() {
						if shape == "stream" {
							path, _, size, err = mb.c.mergeStreaming(ctx, logdomain.SegmentLog, stages, counted, mb.sources, opts)
						} else {
							path, _, size, err = mb.c.mergeLegacy(ctx, logdomain.SegmentLog, stages, counted, mb.sources, opts)
						}
					})
					wall += time.Since(start)
					b.StopTimer()
					require.NoError(b, err)
					_ = os.Remove(path)
					gets = counted.Snapshot().Gets
					segmentBs = size
					_ = raw
				}
				ops := float64(b.N)
				b.ReportMetric(float64(wall.Milliseconds())/ops, "wall_ms")
				b.ReportMetric(float64(peak)/ops, "peak_heap_B")
				b.ReportMetric(float64(gets)/ops, "gets/op")
				b.ReportMetric(float64(segmentBs), "segment_B")
				b.ReportMetric(float64(rowsIn), "rows/src")
			})
		}
	}
}

// itoa renders n without importing strconv twice in this file.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
