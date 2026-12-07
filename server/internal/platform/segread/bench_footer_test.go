package segread

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// The footer benchmarks measure the cold-path footer load of
// docs/perf-design.md §6.1: how many object-store GETs and bytes one footer
// load costs, and how long it takes with an injected S3-like round-trip.
//
// Every scenario runs twice on the same fixture: hint=0 is the legacy
// speculative read (one tail GET, plus follow-up footer and header GETs when the
// object is bigger than the 256 KiB tail window) and hint=exact passes
// glseg.Meta.FooterLen as chunk_manifest.footer_len, the F1 one-GET footer read
// with the 16-byte header fetched concurrently. The concurrent16 case shows the
// singleflight effect (16 callers, one underlying load).
//
// Default sizes are small on purpose (COMMON.md §2b: this host may corrupt
// large contiguous copies). The large-footer cases need objects bigger than the
// 256 KiB speculative tail read (the only ones where the hint changes anything),
// so they only run with GOLOG_TEST_LARGE=1.

// benchFooterRTT mirrors the simulated S3 round-trip: 30ms ± 15ms plus a small
// transfer term. GOLOG_BENCH_RTT_MS overrides the base latency (e.g. "5") so the
// benchmarks stay quick on slow or heavily loaded machines.
func benchFooterRTT(tb testing.TB) objstore.LatencyConfig {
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

// benchFooterSegments is the number of segments one cold footer-load iteration
// visits (the size of a merged hour of one service).
const benchFooterSegments = 64

// footerCase is one benchmark fixture: N stored segments plus the instrumented
// store and an empty footer cache.
type footerCase struct {
	store    objstore.Store
	counting *objstore.CountingStore
	cache    *FooterCache
	ids      []string
	keys     []string
	sizes    []int64
	// footerBytes is the encoded footer length of the first segment (from its
	// trailer), reported so the numbers can be read as "footer size / GETs".
	footerBytes int64
	// footerLen is the exact footer_len hint of the first segment
	// (glseg.Meta.FooterLen == the trailer value): the F1 manifest hint.
	footerLen int64
	// footerLens holds the exact FooterLen of EVERY segment. Footers of
	// different segments are not byte-identical (Bloom sizing), so a cold load
	// must use the hint of its own manifest row; a wrong hint only falls back to
	// the speculative read (extra GETs), it never fails.
	footerLens []int64
}

// newFooterCase builds n segments with nBlocks blocks of blockRaw bytes each.
// Every record has its own trace id and message tokens so the block-level and
// segment-level Bloom filters are populated (they dominate a real footer).
func newFooterCase(tb testing.TB, n, nBlocks, blockRaw int) *footerCase {
	tb.Helper()
	ctx := context.Background()
	mem := objstore.NewMemory()
	fc := &footerCase{
		counting: objstore.NewCounting(mem),
		cache:    NewFooterCache(n + 1),
	}
	fc.store = objstore.NewLatency(fc.counting, benchFooterRTT(tb))
	rows := nBlocks // one row per block: the block table dominates the footer
	bucket := time.Date(2025, 1, 1, 3, 0, 0, 0, time.UTC).UnixMicro()
	for s := 0; s < n; s++ {
		b := glseg.NewLogBuilder(glseg.Options{
			Service:       "order-svc",
			BucketStartUS: bucket,
			BlockRawBytes: blockRaw,
		})
		for i := 0; i < rows; i++ {
			id := int64(1_000_000 + s*rows + i)
			b.Add(logdomain.LogRecord{
				ID:       kernel.RecordID(id),
				TsUS:     bucket + int64(s*1_000_000+i)*1000,
				RecvUS:   bucket + int64(s*1_000_000+i)*1000 + 1000,
				Level:    kernel.LevelInfo,
				Service:  "order-svc",
				Instance: "pod-1",
				Msg:      fmt.Sprintf("payment timeout while calling gateway attempt=%d", id),
				TraceID:  kernel.TraceID(fmt.Sprintf("%032x", id)),
			})
		}
		var buf bytes.Buffer
		meta, size, err := b.Encode(&buf)
		if err != nil {
			tb.Fatalf("encode segment: %v", err)
		}
		key := glseg.ObjectKey(glseg.KindLog, meta.Service, kernel.TimeFromMicro(meta.BucketStartUS), time.UTC, meta.SegmentID)
		if err := mem.Put(ctx, key, bytes.NewReader(buf.Bytes()), size, nil); err != nil {
			tb.Fatalf("put segment: %v", err)
		}
		fc.ids = append(fc.ids, meta.SegmentID)
		fc.keys = append(fc.keys, key)
		fc.sizes = append(fc.sizes, size)
		fc.footerLens = append(fc.footerLens, meta.FooterLen)
		if s == 0 {
			body := buf.Bytes()
			fc.footerBytes = int64(binary.LittleEndian.Uint32(body[len(body)-glseg.TrailerSize:][0:4]))
			fc.footerLen = meta.FooterLen
			if fc.footerLen != fc.footerBytes {
				tb.Fatalf("Meta.FooterLen %d disagrees with the trailer %d", fc.footerLen, fc.footerBytes)
			}
			tb.Logf("footer size %d bytes, object size %d bytes", fc.footerBytes, size)
		}
	}
	return fc
}

// hintAt returns the footer_len hint to pass for segment j: 0 for the legacy
// sub-benchmark, the segment's own glseg.Meta.FooterLen for hint=exact.
func (fc *footerCase) hintAt(hint int64, j int) int64 {
	if hint == 0 {
		return 0
	}
	return fc.footerLens[j]
}

// benchLoadObserver counts the underlying footer loads of one benchmark run.
// Unlike the caller-visible Load calls it tells singleflight apart: 16 callers
// that race for one cold segment produce 16 calls but ONE load (shared=true).
type benchLoadObserver struct {
	mu      sync.Mutex
	loads   int64
	shared  int64
	elapsed time.Duration
}

func (o *benchLoadObserver) OnLoad(gets int, nbytes int64, elapsed time.Duration, shared bool) {
	o.mu.Lock()
	o.loads++
	if shared {
		o.shared++
	}
	o.elapsed += elapsed
	o.mu.Unlock()
}

func (o *benchLoadObserver) OnNegativeHit() {}

func (o *benchLoadObserver) reset() {
	o.mu.Lock()
	o.loads, o.shared, o.elapsed = 0, 0, 0
	o.mu.Unlock()
}

type benchLoadStats struct {
	loads   int64
	shared  int64
	elapsed time.Duration
}

func (o *benchLoadObserver) snapshot() benchLoadStats {
	o.mu.Lock()
	defer o.mu.Unlock()
	return benchLoadStats{loads: o.loads, shared: o.shared, elapsed: o.elapsed}
}

// reportFooterMetrics publishes the custom metrics of one footer benchmark run.
// gets/readBytes are the object-store counters, calls is the number of
// FooterCache.Load calls of one iteration and obs the underlying loads (fewer
// than calls when singleflight shared a load).
func reportFooterMetrics(b *testing.B, gets, readBytes int64, calls int64, elapsed time.Duration, obs benchLoadStats) {
	b.Helper()
	ops := float64(b.N)
	b.ReportMetric(float64(gets)/ops, "gets/op")
	b.ReportMetric(float64(readBytes)/ops, "getbytes/op")
	b.ReportMetric(float64(elapsed.Nanoseconds())/ops/1e6, "wall_ms/op")
	b.ReportMetric(float64(calls)/ops, "calls/op")
	b.ReportMetric(float64(obs.loads)/ops, "loads/op")
	if calls > 0 {
		b.ReportMetric(float64(elapsed.Nanoseconds())/float64(calls)/1e3, "wall_us/call")
	}
	if obs.loads > 0 {
		b.ReportMetric(float64(obs.shared)/ops, "shared_loads/op")
		b.ReportMetric(float64(gets)/float64(obs.loads), "gets/load")
		b.ReportMetric(float64(readBytes)/float64(obs.loads), "bytes/load")
		b.ReportMetric(float64(obs.elapsed.Nanoseconds())/float64(obs.loads)/1e3, "wall_us/load")
	}
}

// footerCaseSpec describes one fixture of BenchmarkFooterLoad.
type footerCaseSpec struct {
	name     string
	segments int // number of stored segments the cold case loads
	nBlocks  int // records, i.e. roughly one block per record in the large cases
	blockRaw int // target uncompressed block size
}

func BenchmarkFooterLoad(b *testing.B) {
	specs := []footerCaseSpec{
		// ~11 KiB object, ~1.5 KiB footer: fits the speculative tail read.
		{name: "small", segments: benchFooterSegments, nBlocks: 300, blockRaw: 4 << 10},
	}
	// A merged segment is far bigger than the 256 KiB tail read, so its footer
	// load costs two (small footer) or three (footer beyond the tail) serial
	// RTTs. Reaching that state needs objects above the 256 KiB test-buffer
	// limit of COMMON.md §2b, hence the flag. Fewer segments: one cold iteration
	// already costs several serial RTTs per load and the object bytes dominate
	// the memory of the run.
	if os.Getenv("GOLOG_TEST_LARGE") == "1" {
		specs = append(specs,
			// Object > 256 KiB, footer < 256 KiB: hint=0 costs 2 GETs
			// (tail + concurrent 16-byte header), hint=exact 2 GETs (footer +
			// concurrent header) but reads only the footer instead of 256 KiB.
			footerCaseSpec{name: "medium_object_small_footer", segments: 8, nBlocks: 20000, blockRaw: 32 << 10},
			// Object > 256 KiB and footer > 256 KiB: hint=0 costs 3 GETs
			// (tail, footer, header), hint=exact 2 GETs (footer + header).
			footerCaseSpec{name: "large_footer", segments: 8, nBlocks: 2400, blockRaw: 256},
		)
	}
	for _, spec := range specs {
		spec := spec
		b.Run(spec.name, func(b *testing.B) {
			fc := newFooterCase(b, spec.segments, spec.nBlocks, spec.blockRaw)
			// Both F1 hint states of the SAME fixture: hint=0 is the legacy
			// speculative read, hint=exact is chunk_manifest.footer_len from
			// glseg.Meta.FooterLen. Segments smaller than the 256 KiB tail window
			// ignore the hint (the whole object already fits one GET), so for
			// those the two sub-benchmarks measure the same thing on purpose.
			for _, h := range []struct {
				name string
				hint int64
			}{
				{name: "hint=0", hint: 0},
				{name: "hint=exact", hint: fc.footerLen},
			} {
				h := h
				b.Run(h.name, func(b *testing.B) {
					b.Run("cold", func(b *testing.B) { benchmarkFooterCold(b, fc, h.hint) })
					b.Run("warm", func(b *testing.B) { benchmarkFooterWarm(b, fc, h.hint) })
					b.Run("concurrent16", func(b *testing.B) { benchmarkFooterConcurrent(b, fc, h.hint, 16) })
				})
			}
		})
	}
}

// benchmarkFooterCold loads every segment of the fixture with an empty footer
// cache: one load = one manifest row of a cold query.
func benchmarkFooterCold(b *testing.B, fc *footerCase, hint int64) {
	ctx := context.Background()
	obs := &benchLoadObserver{}
	fc.cache.SetObserver(obs)
	var gets, readBytes int64
	var elapsed time.Duration
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fc.cache.Reset()
		fc.counting.Reset()
		obs.reset()
		start := time.Now()
		for j := range fc.ids {
			if _, cached, err := fc.cache.Load(ctx, fc.store, fc.keys[j], fc.ids[j], fc.sizes[j], fc.hintAt(hint, j)); err != nil {
				b.Fatalf("load footer: %v", err)
			} else if cached {
				b.Fatal("cold load served from the cache")
			}
		}
		elapsed += time.Since(start)
		gets += fc.counting.GetRanges()
		readBytes += fc.counting.GetBytes()
	}
	b.StopTimer()
	reportFooterMetrics(b, gets, readBytes, int64(len(fc.ids))*int64(b.N), elapsed, obs.snapshot())
}

// benchmarkFooterWarm loads the same segments again once their footers are
// cached: the F1 target state (0 GETs per load).
func benchmarkFooterWarm(b *testing.B, fc *footerCase, hint int64) {
	ctx := context.Background()
	obs := &benchLoadObserver{}
	fc.cache.SetObserver(obs)
	fc.cache.Reset()
	for j := range fc.ids {
		if _, _, err := fc.cache.Load(ctx, fc.store, fc.keys[j], fc.ids[j], fc.sizes[j], fc.hintAt(hint, j)); err != nil {
			b.Fatalf("warm up footer: %v", err)
		}
	}
	var gets, readBytes int64
	var elapsed time.Duration
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fc.counting.Reset()
		obs.reset()
		start := time.Now()
		for j := range fc.ids {
			if _, cached, err := fc.cache.Load(ctx, fc.store, fc.keys[j], fc.ids[j], fc.sizes[j], fc.hintAt(hint, j)); err != nil {
				b.Fatalf("load footer: %v", err)
			} else if !cached {
				b.Fatal("warm load missed the cache")
			}
		}
		elapsed += time.Since(start)
		gets += fc.counting.GetRanges()
		readBytes += fc.counting.GetBytes()
	}
	b.StopTimer()
	reportFooterMetrics(b, gets, readBytes, int64(len(fc.ids))*int64(b.N), elapsed, obs.snapshot())
}

// benchmarkFooterConcurrent starts n goroutines that load the SAME segment with
// an empty cache (docs/perf-design.md §2: F1 singleflight turns n GETs into one
// load). calls/op is n, loads/op is the number of real footer reads: 1 when the
// singleflight collapsed them. gets/op is the GETs of that one load (1 for the
// legacy small-object read, 2 for an exact footer + concurrent header read).
func benchmarkFooterConcurrent(b *testing.B, fc *footerCase, hint int64, n int) {
	ctx := context.Background()
	obs := &benchLoadObserver{}
	fc.cache.SetObserver(obs)
	id, key, size := fc.ids[0], fc.keys[0], fc.sizes[0]
	hint = fc.hintAt(hint, 0)
	var gets, readBytes int64
	var elapsed time.Duration
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fc.cache.Reset()
		fc.counting.Reset()
		obs.reset()
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(n)
		t0 := time.Now()
		for g := 0; g < n; g++ {
			go func() {
				defer wg.Done()
				<-start
				if _, _, err := fc.cache.Load(ctx, fc.store, key, id, size, hint); err != nil {
					b.Error(err)
				}
			}()
		}
		close(start)
		wg.Wait()
		elapsed += time.Since(t0)
		gets += fc.counting.GetRanges()
		readBytes += fc.counting.GetBytes()
	}
	b.StopTimer()
	reportFooterMetrics(b, gets, readBytes, int64(n)*int64(b.N), elapsed, obs.snapshot())
}
