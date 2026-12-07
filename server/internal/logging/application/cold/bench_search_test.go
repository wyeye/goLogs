package cold

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// The cold-search benchmark matrix of docs/perf-design.md §6.1: a search over M
// segments with an injected S3 round-trip, for a one-segment and a
// whole-window time range, at 1, 8 and 32 simultaneous queries.
//
// Every shape runs twice: hint=0 leaves ChunkManifest.FooterLen unset (the
// legacy speculative footer read), hint=exact stores glseg.Meta.FooterLen in the
// manifest row (the F1 exact footer read). BenchmarkSearchColdGate contrasts a
// process-wide gate off/on when the number of simultaneous queries (32) is
// larger than the gate capacity (8) and reports the peak in-flight range GETs.
//
// Everything here is small on purpose (COMMON.md §2b): 32 segments of ~60 KiB
// objects, 8 KiB blocks. The merged-segment shape (objects >256 KiB, the only
// place where the footer_len hint changes the GET count) only runs with
// GOLOG_TEST_LARGE=1.

// benchSearchRTT mirrors the simulated S3 round-trip: 30ms ± 15ms plus a small
// transfer term. GOLOG_BENCH_RTT_MS overrides the base latency so the
// benchmarks stay quick on slow or heavily loaded machines.
func benchSearchRTT(tb testing.TB) objstore.LatencyConfig {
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

// benchSearchSegments is the number of segments a whole-window cold search
// visits in the default (small) shape.
const benchSearchSegments = 32

// benchGateQueries is the number of simultaneous queries of
// BenchmarkSearchColdGate; it is deliberately larger than the gate capacity.
const benchGateQueries = 32

// benchGateSlots is the process-wide gate capacity of BenchmarkSearchColdGate
// (query.global_concurrency in production).
const benchGateSlots = 8

// benchSearchLimit is the page limit of the benchmark matrix, and
// benchEarlyStopLimit the aggressive limit of the Q1 early-stop variant: the query
// still TOUCHES every segment (footers + the newest block of each) but the page is
// decided after a few rows, so the sliding-window pipeline cancels the rest.
const (
	benchSearchLimit    = 100
	benchEarlyStopLimit = 10
)

// benchInflightStore counts the GetRange calls that are in flight at the same
// time (from the call until the store returns the range reader, i.e. until the
// simulated S3 round-trip finished). The peak is the number of concurrent GETs
// a process would put on the object store, the quantity Q2's gate bounds.
type benchInflightStore struct {
	inner    objstore.Store
	inflight atomic.Int64
	peak     atomic.Int64
}

var _ objstore.Store = (*benchInflightStore)(nil)

func newBenchInflightStore(inner objstore.Store) *benchInflightStore {
	return &benchInflightStore{inner: inner}
}

func (s *benchInflightStore) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	return s.inner.Put(ctx, key, body, size, meta)
}

func (s *benchInflightStore) Head(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	return s.inner.Head(ctx, key)
}

func (s *benchInflightStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	n := s.inflight.Add(1)
	for {
		old := s.peak.Load()
		if n <= old || s.peak.CompareAndSwap(old, n) {
			break
		}
	}
	rc, err := s.inner.GetRange(ctx, key, off, length)
	s.inflight.Add(-1)
	return rc, err
}

func (s *benchInflightStore) Delete(ctx context.Context, key string) error {
	return s.inner.Delete(ctx, key)
}

func (s *benchInflightStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectInfo) error) error {
	return s.inner.List(ctx, prefix, fn)
}

// reset zeroes the peak (and the current count, which is back to 0 between
// iterations).
func (s *benchInflightStore) reset() {
	s.inflight.Store(0)
	s.peak.Store(0)
}

// max returns the observed peak number of concurrent GetRange calls.
func (s *benchInflightStore) max() int64 { return s.peak.Load() }

// searchBenchShape is one segment/window shape of the benchmark matrix.
type searchBenchShape struct {
	name          string
	segments      int
	recordsPerSeg int
	blockRawBytes int
}

// benchSmallShape is the default shape: objects far below the 256 KiB tail
// window, so the footer_len hint is a no-op there and only the gate/singleflight
// dimensions change.
var benchSmallShape = searchBenchShape{
	name:          "small",
	segments:      benchSearchSegments,
	recordsPerSeg: 500,
	blockRawBytes: 8 << 10,
}

// benchMergedShape is the merged-hour shape: objects above the 256 KiB tail
// read and footers above it too (like the `large_footer` case of
// BenchmarkFooterLoad). Only then does hint=exact turn the 3 GETs of the legacy
// footer read (tail, footer, header) into 2 (exact footer + concurrent header).
// It is behind GOLOG_TEST_LARGE=1 (COMMON.md §2b).
var benchMergedShape = searchBenchShape{
	name:          "merged_large_footer",
	segments:      4,
	recordsPerSeg: 2400,
	blockRawBytes: 256,
}

// searchBenchOptions configures one fixture build.
type searchBenchOptions struct {
	shape searchBenchShape
	// footerHint stores glseg.Meta.FooterLen in every ChunkManifest row
	// (hint=exact) instead of leaving it 0 (legacy speculative read).
	footerHint bool
	// gate is the process-wide read gate (nil = no gate).
	gate *segread.Gate
	// concurrency is the per-query read bound (query.concurrency).
	concurrency int
}

// searchBenchFixture is a cold reader over the shape's segments plus the
// instrumented store underneath it.
type searchBenchFixture struct {
	reader   *Reader
	counting *objstore.CountingStore
	inflight *benchInflightStore
	gate     *segread.Gate
	// concurrency is the per-query read bound of the reader.
	concurrency int
	// window covers every segment; oneSegment covers only the newest one.
	window     kernel.TimeRange
	oneSegment kernel.TimeRange
}

// newSearchBenchFixture builds the segments of one receive hour, one minute
// apart, and a reader whose store counts requests, tracks concurrent GETs and
// simulates S3 latency.
func newSearchBenchFixture(tb testing.TB, opts searchBenchOptions) *searchBenchFixture {
	tb.Helper()
	if opts.concurrency == 0 {
		opts.concurrency = 8
	}
	ctx := context.Background()
	mem := objstore.NewMemory()
	counting := objstore.NewCounting(mem)
	inflight := newBenchInflightStore(objstore.NewLatency(counting, benchSearchRTT(tb)))
	manifest := memory.NewManifest(nil)
	for s := 0; s < opts.shape.segments; s++ {
		bucket := baseUS + int64(s)*60*secUS
		b := glseg.NewLogBuilder(glseg.Options{
			Service:       orderSvc,
			BucketStartUS: bucket,
			SegmentID:     kernel.NewSegmentID(),
			BlockRawBytes: opts.shape.blockRawBytes,
			CreatedUS:     bucket,
		})
		for i := 0; i < opts.shape.recordsPerSeg; i++ {
			ts := bucket + int64(i)*1000 // 1 ms apart
			b.Add(logRec(int64(1_000_000+s*opts.shape.recordsPerSeg+i), ts,
				kernel.LevelInfo, orderSvc, "pod-1", fmt.Sprintf("payment timeout while calling gateway seq=%d", i)))
		}
		var buf bytes.Buffer
		meta, size, err := b.Encode(&buf)
		require.NoError(tb, err)
		key := glseg.ObjectKey(glseg.KindLog, meta.Service, kernel.TimeFromMicro(meta.BucketStartUS), nil, meta.SegmentID)
		require.NoError(tb, mem.Put(ctx, key, bytes.NewReader(buf.Bytes()), size, nil))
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
		if opts.footerHint {
			row.FooterLen = meta.FooterLen
		}
		require.NoError(tb, manifest.Insert(ctx, row))
		if s == 0 {
			tb.Logf("shape %s: object %d bytes, footer %d bytes, footer_len hint %v",
				opts.shape.name, size, meta.FooterLen, opts.footerHint)
		}
	}
	r, err := New(Config{
		Manifest:    manifest,
		Store:       inflight,
		Concurrency: opts.concurrency,
		Gate:        opts.gate,
		Clock:       kernel.NewFakeClock(kernel.TimeFromMicro(baseUS)),
		Logger:      testLogger(tb),
	})
	require.NoError(tb, err)
	lastMinute := baseUS + int64(opts.shape.segments-1)*60*secUS
	window, err := kernel.NewTimeRange(baseUS, baseUS+hourUS)
	require.NoError(tb, err)
	oneSegment, err := kernel.NewTimeRange(lastMinute, baseUS+hourUS)
	require.NoError(tb, err)
	return &searchBenchFixture{
		reader:      r,
		counting:    counting,
		inflight:    inflight,
		gate:        opts.gate,
		concurrency: opts.concurrency,
		window:      window,
		oneSegment:  oneSegment,
	}
}

// BenchmarkSearchColdWindowed measures the cold search of one page
// (Limit=100, OrderDesc, no filter) over the window, with `concurrency`
// simultaneous queries sharing one reader and one footer cache — the shape of a
// production query process. hint=0 reproduces the pre-F1 read, hint=exact the
// manifest footer_len of F1.
func BenchmarkSearchColdWindowed(b *testing.B) {
	shapes := []searchBenchShape{benchSmallShape}
	if os.Getenv("GOLOG_TEST_LARGE") == "1" {
		shapes = append(shapes, benchMergedShape)
	}
	for _, shape := range shapes {
		shape := shape
		for _, hint := range []struct {
			name string
			on   bool
		}{
			{name: "hint=0", on: false},
			{name: "hint=exact", on: true},
		} {
			hint := hint
			b.Run(fmt.Sprintf("shape=%s/%s", shape.name, hint.name), func(b *testing.B) {
				f := newSearchBenchFixture(b, searchBenchOptions{shape: shape, footerHint: hint.on})
				for _, w := range []struct {
					name string
					rng  kernel.TimeRange
				}{
					{name: "1seg", rng: f.oneSegment},
					{name: "all", rng: f.window},
				} {
					w := w
					for _, conc := range []int{1, 8, 32} {
						conc := conc
						b.Run(fmt.Sprintf("window=%s/concurrency=%d", w.name, conc), func(b *testing.B) {
							benchmarkSearchWindowed(b, f, w.rng, conc, benchSearchLimit, pipelineSearch(f))
						})
					}
				}
				// Q1 early stop (docs/perf-design.md §3 Q1): the query touches every
				// segment (footer + the newest block of each) but the page is decided
				// after benchEarlyStopLimit rows, so the pipeline cancels the blocks
				// the cut-off excluded. This is the case the p95 target of the design
				// is about; compare it with window=all/limit=100 above.
				for _, conc := range []int{1, 8} {
					conc := conc
					b.Run(fmt.Sprintf("window=all/early_stop/concurrency=%d", conc), func(b *testing.B) {
						benchmarkSearchWindowed(b, f, f.window, conc, benchEarlyStopLimit, pipelineSearch(f))
					})
				}
			})
		}
	}
}

// BenchmarkSearchColdGate is the Q2 case: 32 simultaneous cold queries over the
// whole window while the per-query bound is 8, with the process-wide gate off
// (32×8 = up to 256 in-flight loads) and on (query.global_concurrency=8). The
// max_inflight_gets metric is the peak number of concurrent range GETs the
// object store saw.
func BenchmarkSearchColdGate(b *testing.B) {
	for _, g := range []struct {
		name string
		gate *segread.Gate
	}{
		{name: "gate=off", gate: nil},
		{name: fmt.Sprintf("gate=%d", benchGateSlots), gate: segread.NewGate(segread.GateConfig{Capacity: benchGateSlots})},
	} {
		g := g
		b.Run(g.name, func(b *testing.B) {
			f := newSearchBenchFixture(b, searchBenchOptions{
				shape:       benchSmallShape,
				footerHint:  true,
				gate:        g.gate,
				concurrency: benchGateSlots,
			})
			benchmarkSearchWindowed(b, f, f.window, benchGateQueries, benchSearchLimit, pipelineSearch(f))
		})
	}
}

// benchSearchFn is one cold search implementation under measurement.
type benchSearchFn func(ctx context.Context, q logdomain.LogQuery, budget kernel.ScanBudget) (logdomain.LogPage, kernel.ScanStats, error)

// pipelineSearch is the Q1 implementation (Reader.Search).
func pipelineSearch(f *searchBenchFixture) benchSearchFn { return f.reader.Search }

// legacySearchFn is the pre-Q1 batch scan (the equivalence oracle), so the Q1
// before/after numbers come from one process and one fixture.
func legacySearchFn(f *searchBenchFixture) benchSearchFn { return f.reader.legacySearch }

func benchmarkSearchWindowed(b *testing.B, f *searchBenchFixture, rng kernel.TimeRange, concurrency, limit int, search benchSearchFn) {
	ctx := context.Background()
	q := logdomain.LogQuery{Range: rng, Limit: limit}
	var (
		gets, readBytes int64
		maxInflight     int64
		durations       = make([]time.Duration, 0, 1024)
	)
	run := make([]time.Duration, concurrency)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// A cold page: the footer cache and the counters start empty every
		// iteration, like the first query of a new window in a fresh process.
		f.reader.Cache().Reset()
		f.counting.Reset()
		f.inflight.reset()
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(concurrency)
		for g := 0; g < concurrency; g++ {
			go func(g int) {
				defer wg.Done()
				<-start
				t0 := time.Now()
				page, _, err := search(ctx, q, kernel.ScanBudget{})
				run[g] = time.Since(t0)
				if err != nil {
					b.Errorf("query %d: %v", g, err)
					return
				}
				if len(page.Items) == 0 {
					b.Errorf("query %d: empty page", g)
				}
			}(g)
		}
		close(start)
		wg.Wait()
		gets += f.counting.GetRanges()
		readBytes += f.counting.GetBytes()
		if peak := f.inflight.max(); peak > maxInflight {
			maxInflight = peak
		}
		durations = append(durations, run...)
	}
	b.StopTimer()
	total := int64(b.N) * int64(concurrency)
	b.ReportMetric(float64(gets)/float64(total), "gets/op")
	b.ReportMetric(float64(readBytes)/float64(total), "getbytes/op")
	b.ReportMetric(float64(concurrency), "queries/op")
	b.ReportMetric(float64(maxInflight), "max_inflight_gets")
	b.ReportMetric(float64(f.concurrency), "query_slots")
	gateSlots := 0
	if f.gate != nil {
		gateSlots = f.gate.Capacity()
	}
	b.ReportMetric(float64(gateSlots), "gate_slots")
	if len(durations) > 0 {
		sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
		b.ReportMetric(float64(percentile(durations, 50).Nanoseconds())/1e6, "p50_ms")
		b.ReportMetric(float64(percentile(durations, 95).Nanoseconds())/1e6, "p95_ms")
	}
}

// percentile returns the p-th percentile (nearest rank) of an ascending slice.
func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := (len(sorted)*p + 99) / 100 // ceil(len*p/100), 1-based rank
	if idx < 1 {
		idx = 1
	}
	if idx > len(sorted) {
		idx = len(sorted)
	}
	return sorted[idx-1]
}

// BenchmarkSearchColdLegacyWindowed runs the Q1 matrix with the PRE-Q1 batch scan
// (the equivalence oracle) on the same fixture, so docs/perf-baseline.md §7
// ("After Q1") compares the two implementations in one process on one machine.
// Only the small shape and the concurrency {1,8} columns are measured: the batch
// scan is what the pipeline replaced, so per-column differences are what matter.
func BenchmarkSearchColdLegacyWindowed(b *testing.B) {
	shapes := []searchBenchShape{benchSmallShape}
	if os.Getenv("GOLOG_TEST_LARGE") == "1" {
		shapes = append(shapes, benchMergedShape)
	}
	for _, shape := range shapes {
		shape := shape
		b.Run(fmt.Sprintf("shape=%s", shape.name), func(b *testing.B) {
			f := newSearchBenchFixture(b, searchBenchOptions{shape: shape, footerHint: true})
			for _, w := range []struct {
				name  string
				rng   kernel.TimeRange
				limit int
			}{
				{name: "all", rng: f.window, limit: benchSearchLimit},
				{name: "all/early_stop", rng: f.window, limit: benchEarlyStopLimit},
			} {
				w := w
				for _, conc := range []int{1, 8} {
					conc := conc
					b.Run(fmt.Sprintf("window=%s/concurrency=%d", w.name, conc), func(b *testing.B) {
						benchmarkSearchWindowed(b, f, w.rng, conc, w.limit, legacySearchFn(f))
					})
				}
			}
		})
	}
}
