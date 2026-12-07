package segread

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// benchmarkSegment encodes a log segment for the F2 benchmarks.
func benchmarkSegment(tb testing.TB, id string, rows, blockRawBytes int) (body []byte, footerLen int64) {
	tb.Helper()
	const bucketUS = int64(1_700_000_000_000_000)
	opts := glseg.Options{
		Service:       "svc-f2bench",
		BucketStartUS: bucketUS,
		SegmentID:     id,
		BlockRawBytes: blockRawBytes,
	}
	b := glseg.NewLogBuilder(opts)
	for i := 0; i < rows; i++ {
		b.Add(logRecordForBench(i, bucketUS, opts.Service))
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	if err != nil {
		tb.Fatalf("encode: %v", err)
	}
	if int64(buf.Len()) != size {
		tb.Fatalf("size mismatch")
	}
	return buf.Bytes(), meta.FooterLen
}

// BenchmarkFooterTierBudget reports the two tier sizes of a realistic footer and
// the resulting number of segments per 256MiB budget. `shape=merged` uses the
// documented merged-segment shape (256 blocks, large token Bloom) and is skipped
// unless GOLOG_TEST_LARGE=1, because building it needs buffers > 256KiB
// (COMMON §2b).
//
// Metrics: summary_B, index_B (per footer), segments_summary (256MiB / summary),
// segments_before (256MiB / whole footer, the pre-F2 accounting) and
// segments_merged_saturated, the same arithmetic for a merged footer whose token
// Bloom is saturated at the documented 2MiB cap (docs/glseg.md §5).
func BenchmarkFooterTierBudget(b *testing.B) {
	shapes := []struct {
		name  string
		rows  int
		block int
		large bool
	}{
		{name: "small", rows: 300, block: 8 << 10},
		{name: "merged_large", rows: 20000, block: 64 << 10, large: true},
	}
	for _, sh := range shapes {
		b.Run("shape="+sh.name, func(b *testing.B) {
			if sh.large && os.Getenv("GOLOG_TEST_LARGE") != "1" {
				b.Skip("set GOLOG_TEST_LARGE=1 to build a merged-size footer (>256KiB buffers)")
			}
			body, footerLen := benchmarkSegment(b, "abcdef0123456789abcdef0123456789", sh.rows, sh.block)
			st := objstore.NewMemory()
			key := "logs/svc-f2bench/x.glseg"
			if err := st.Put(context.Background(), key, bytes.NewReader(body), int64(len(body)), nil); err != nil {
				b.Fatalf("put: %v", err)
			}
			c := NewFooterCacheConfig(FooterCacheConfig{Capacity: 8})
			f, _, err := c.Load(context.Background(), st, key, "seg", int64(len(body)), footerLen, LoadOpts{NeedIndex: true})
			if err != nil {
				b.Fatalf("load: %v", err)
			}
			summary := f.SummaryBytes()
			index := c.IndexBytes()
			// The pre-F2 cache accounted the whole footer (blooms included) against
			// one 256MiB budget. F2 splits it into a 256MiB summary budget and a
			// 128MiB index budget.
			const summaryBudget = int64(256 << 20)
			const indexBudget = int64(128 << 20)
			whole := summary + index
			// A merged footer whose token Bloom is saturated at the documented 2MiB
			// cap (docs/glseg.md §5): the shape the F2 split is about.
			saturatedWhole := summary + (2 << 20) + index
			b.ReportMetric(float64(summary), "summary_B")
			b.ReportMetric(float64(index), "index_B")
			b.ReportMetric(float64(whole), "whole_B")
			b.ReportMetric(float64(footerLen), "footer_B")
			b.ReportMetric(float64(len(f.Meta.Blocks)), "blocks")
			b.ReportMetric(float64(summaryBudget/max64(summary, 1)), "segments_now")
			b.ReportMetric(float64(summaryBudget/max64(whole, 1)), "segments_before")
			b.ReportMetric(float64(summaryBudget/max64(saturatedWhole, 1)), "segments_saturated_before")
			b.ReportMetric(float64(indexBudget/max64(saturatedWhole-summary, 1)), "segments_saturated_index")
		})
	}
}

// BenchmarkFooterSLRUScan compares the hit rate of the pre-F2 plain LRU with the
// SLRU of F2 on the documented trace-detail scan: a hot set is queried, a 2.4k
// segment scan follows, then the hot set is queried again.
//
// Metrics: slru_hit_rate, lru_hit_rate (share of the re-query that hits) and
// slru_evictions.
func BenchmarkFooterSLRUScan(b *testing.B) {
	const capacity = 2048 // the default entry cap of the summary tier
	const hot = 200
	const scan = 2400
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		c := NewSLRU[int](capacity, 0)
		lru := newPlainLRU(capacity)
		for k := 0; k < hot; k++ {
			key := fmt.Sprintf("hot-%04d", k)
			c.Put(key, k, 1)
			c.Get(key) // promoted: this is the "second access" of 2Q
			lru.put(key)
			lru.get(key)
		}
		for k := 0; k < scan; k++ {
			key := fmt.Sprintf("scan-%04d", k)
			c.Put(key, k, 1)
			lru.put(key)
		}
		lru.hits = 0 // only the re-query counts
		hits := 0
		for k := 0; k < hot; k++ {
			key := fmt.Sprintf("hot-%04d", k)
			if _, ok := c.Get(key); ok {
				hits++
			}
			lru.get(key)
		}
		_, _, evictions, _ := c.Stats()
		b.ReportMetric(float64(hits)/float64(hot), "slru_hit_rate")
		b.ReportMetric(float64(lru.hits)/float64(hot), "lru_hit_rate")
		b.ReportMetric(float64(evictions), "slru_evictions")
	}
}

// BenchmarkFooterLoadDiskL2 measures the effect of the optional on-disk L2 on a
// restart-cold footer load: `mode=cold` reads the object every time (a fresh
// in-memory cache, no disk), `mode=disk` starts from an empty in-memory cache
// over a warm directory.
//
// Metrics: gets/op (object-store range GETs per load) and wall_ms/op.
func BenchmarkFooterLoadDiskL2(b *testing.B) {
	body, footerLen := benchmarkSegment(b, "abcdef0123456789abcdef0123456789", 300, 8<<10)
	for _, mode := range []string{"cold", "disk"} {
		b.Run("mode="+mode, func(b *testing.B) {
			// One raw in-memory store (range counting) behind the baseline S3 latency
			// emulation (docs/perf-baseline.md §0): 30ms ± 15ms first byte, 3ms/MiB.
			st := newRangeLogStore()
			lat := objstore.NewLatency(st, objstore.LatencyConfig{Base: 30 * time.Millisecond, Jitter: 15 * time.Millisecond, PerMiB: 3 * time.Millisecond})
			key := "logs/svc-f2bench/disk.glseg"
			if err := st.Put(context.Background(), key, bytes.NewReader(body), int64(len(body)), nil); err != nil {
				b.Fatalf("put: %v", err)
			}
			var disk *DiskCache
			if mode == "disk" {
				d, err := OpenDiskCache(DiskCacheConfig{Dir: b.TempDir(), MaxBytes: 1 << 20})
				if err != nil {
					b.Fatalf("disk cache: %v", err)
				}
				disk = d
				// Warm the directory (a previous process persisted the footer).
				warm := NewFooterCacheConfig(FooterCacheConfig{Capacity: 4, Disk: disk})
				if _, _, err := warm.Load(context.Background(), lat, key, "seg", int64(len(body)), footerLen); err != nil {
					b.Fatalf("warm: %v", err)
				}
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// A fresh in-memory cache: every iteration is a restart.
				c := NewFooterCacheConfig(FooterCacheConfig{Capacity: 4, Disk: disk})
				st.resetRanges()
				if _, _, err := c.Load(context.Background(), lat, key, "seg", int64(len(body)), footerLen); err != nil {
					b.Fatalf("load: %v", err)
				}
				b.ReportMetric(float64(st.count()), "gets/op")
			}
		})
	}
}

// logRecordForBench builds one benchmark record with an indexable message and a
// valid trace id.
func logRecordForBench(i int, bucketUS int64, service string) logdomain.LogRecord {
	ts := bucketUS + int64(i)*1000
	return logdomain.LogRecord{
		ID:       kernel.RecordID(int64(3_000_000 + i)),
		TsUS:     ts,
		RecvUS:   ts + 10,
		Level:    kernel.LevelInfo,
		Service:  service,
		Instance: "pod-1",
		TraceID:  kernel.TraceID(fmt.Sprintf("%032x", i+1)),
		Msg:      fmt.Sprintf("create order failed id=%d service=%s", i, service),
	}
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
