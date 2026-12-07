package compactor

// Tests of the C2 streaming k-way merge and of the tiered (open-hour)
// compaction (docs/perf-design.md §4).

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"math/rand"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// mergeLevelMetrics records the levels of the produced segments and the stream
// fallbacks of a run.
type mergeLevelMetrics struct {
	NoopMetrics
	mu        sync.Mutex
	levels    []int
	fallbacks int
	merged    int
}

func (m *mergeLevelMetrics) GroupMerged(_ logdomain.SegmentKind, level, sources int, rows, rawBytes, storedBytes int64, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.levels = append(m.levels, level)
	m.merged++
}

func (m *mergeLevelMetrics) StreamFallback(logdomain.SegmentKind) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fallbacks++
}

func (m *mergeLevelMetrics) snapshot() (levels []int, fallbacks, merged int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]int(nil), m.levels...), m.fallbacks, m.merged
}

// mergeOnce runs one streaming merge of sources into a spool file and returns
// its bytes and metadata.
func mergeOnce(t *testing.T, f *fixture, kind logdomain.SegmentKind, sources []logdomain.ChunkManifest) ([]byte, *glseg.Meta) {
	t.Helper()
	stages := newStageClock()
	counted := objstore.NewCounting(f.store)
	first := sources[0]
	ids := make([]string, len(sources))
	for i := range sources {
		ids[i] = sources[i].SegmentID
	}
	opts := glseg.Options{
		Service:       first.Service,
		BucketStartUS: first.BucketStartUS,
		SegmentID:     "0123456789abcdef0123456789abcdef",
		BlockRawBytes: f.c.cfg.BlockRawBytes,
		CreatedUS:     first.CreatedUS,
		MergedFrom:    ids,
	}
	path, meta, size, err := f.c.mergeStreaming(t.Context(), kind, stages, counted, sources, opts)
	require.NoError(t, err)
	defer func() { _ = os.Remove(path) }()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, size, int64(len(data)))
	return data, meta
}

// mergeLegacyOnce is mergeOnce for the legacy builder path.
func mergeLegacyOnce(t *testing.T, f *fixture, kind logdomain.SegmentKind, sources []logdomain.ChunkManifest) ([]byte, *glseg.Meta) {
	t.Helper()
	stages := newStageClock()
	counted := objstore.NewCounting(f.store)
	first := sources[0]
	ids := make([]string, len(sources))
	for i := range sources {
		ids[i] = sources[i].SegmentID
	}
	opts := glseg.Options{
		Service:       first.Service,
		BucketStartUS: first.BucketStartUS,
		SegmentID:     "0123456789abcdef0123456789abcdef",
		BlockRawBytes: f.c.cfg.BlockRawBytes,
		CreatedUS:     first.CreatedUS,
		MergedFrom:    ids,
	}
	path, meta, size, err := f.c.mergeLegacy(t.Context(), kind, stages, counted, sources, opts)
	require.NoError(t, err)
	defer func() { _ = os.Remove(path) }()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, size, int64(len(data)))
	return data, meta
}

// TestMergeStreamingMatchesLegacy is the output-equivalence test of C2: the
// streaming k-way merge must spool exactly the bytes the legacy builder path
// produces for the same sources (same rows, same order, same blocks, same
// footer), for randomized source sets of both kinds with duplicates across
// sources and overlapping ranges.
func TestMergeStreamingMatchesLegacy(t *testing.T) {
	for seed := int64(0); seed < 4; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(seed))
			f := newFixture(t)
			logs := randomLogSources(t, f, rnd, 6)
			gotData, gotMeta := mergeOnce(t, f, logdomain.SegmentLog, logs)
			wantData, wantMeta := mergeLegacyOnce(t, f, logdomain.SegmentLog, logs)
			require.Equal(t, wantMeta, gotMeta, "meta must match the builder path")
			require.Equal(t, wantData, gotData, "the streamed segment must be byte-identical to the builder's")

			f2 := newFixture(t)
			spans := randomSpanSources(t, f2, rnd, 6)
			gotData, gotMeta = mergeOnce(t, f2, logdomain.SegmentSpan, spans)
			wantData, wantMeta = mergeLegacyOnce(t, f2, logdomain.SegmentSpan, spans)
			require.Equal(t, wantMeta, gotMeta)
			require.Equal(t, wantData, gotData)
		})
	}
}

// unsortedLogSegment stores a segment whose rows are written in the given order,
// bypassing the builder's sort: it is the "hand-written / corrupt producer" case
// that makes the streaming merge fall back (docs/perf-design.md §4 C2 item 2).
// The footer is a valid glseg footer (header magic, trailer CRC, block CRC), so
// the reader accepts the object; only the row order is wrong.
func (f *fixture) unsortedLogSegment(service string, bucket int64, recs []logdomain.LogRecord) logdomain.ChunkManifest {
	f.t.Helper()
	minTs, maxTs := recs[0].TsUS, recs[0].TsUS
	minRecv, maxRecv := recs[0].RecvUS, recs[0].RecvUS
	for i := range recs {
		if recs[i].TsUS < minTs {
			minTs = recs[i].TsUS
		}
		if recs[i].TsUS > maxTs {
			maxTs = recs[i].TsUS
		}
		if recs[i].RecvUS < minRecv {
			minRecv = recs[i].RecvUS
		}
		if recs[i].RecvUS > maxRecv {
			maxRecv = recs[i].RecvUS
		}
	}
	comp, rawLen, err := glseg.EncodeLogBlockPayload(recs, glseg.DefaultZstdLevel)
	require.NoError(f.t, err)
	require.NotEmpty(f.t, comp)

	var out []byte
	var hdr [glseg.HeaderSize]byte
	copy(hdr[0:4], glseg.Magic)
	binary.LittleEndian.PutUint16(hdr[4:6], glseg.FormatVersion)
	out = append(out, hdr[:]...)

	var blockHdr [glseg.BlockHeaderSize]byte
	binary.LittleEndian.PutUint32(blockHdr[0:4], uint32(rawLen))
	binary.LittleEndian.PutUint32(blockHdr[4:8], uint32(len(comp)))
	binary.LittleEndian.PutUint32(blockHdr[8:12], uint32(len(recs)))
	binary.LittleEndian.PutUint32(blockHdr[12:16], crc32.Checksum(comp, crc32.MakeTable(crc32.Castagnoli)))
	blockOff := int64(len(out))
	out = append(out, blockHdr[:]...)
	out = append(out, comp...)

	segID := kernel.NewSegmentID()
	levels := map[string]int64{"DEBUG": 0, "INFO": 0, "WARN": 0, "ERROR": 0, "FATAL": 0}
	for i := range recs {
		levels[recs[i].Level.String()]++
	}
	traceBloom := textindex.NewBloom(0, 14.4)
	meta := glseg.Meta{
		FormatVersion: glseg.FormatVersion,
		Kind:          glseg.KindLog,
		SegmentID:     segID,
		Service:       service,
		BucketStartUS: bucket,
		CreatedUS:     bucket,
		Rows:          int64(len(recs)),
		RawBytes:      rawLen,
		Codec:         glseg.CodecZstd,
		Tokenizer:     textindex.TokenizerVersion,
		MinTsUS:       minTs,
		MaxTsUS:       maxTs,
		MinRecvUS:     minRecv,
		MaxRecvUS:     maxRecv,
		LevelCounts:   levels,
		Blocks: []glseg.BlockMeta{{
			Off: blockOff, Len: int64(len(comp)), Raw: rawLen, Rows: int64(len(recs)),
			MinTsUS: minTs, MaxTsUS: maxTs,
			TraceBloom: &glseg.BloomRef{Off: 0, Len: 0, K: 7},
		}},
		Blooms: glseg.BloomMeta{
			Trace: &glseg.BloomRef{Off: 0, Len: int64(traceBloom.Len()), K: traceBloom.K()},
			Token: &glseg.BloomRef{Off: int64(traceBloom.Len()), K: 0, Saturated: true},
		},
	}
	area := append([]byte(nil), traceBloom.Bytes()...)
	metaJSON, err := json.Marshal(&meta)
	require.NoError(f.t, err)
	var metaLen [4]byte
	binary.LittleEndian.PutUint32(metaLen[:], uint32(len(metaJSON)))
	footer := append(append(append([]byte(nil), metaLen[:]...), metaJSON...), area...)

	var trailer [glseg.TrailerSize]byte
	binary.LittleEndian.PutUint32(trailer[0:4], uint32(len(footer)))
	crc := crc32.Checksum(footer, crc32.MakeTable(crc32.Castagnoli))
	binary.LittleEndian.PutUint32(trailer[4:8], crc)
	binary.LittleEndian.PutUint16(trailer[8:10], glseg.FormatVersion)
	copy(trailer[12:16], glseg.Magic)
	data := append(append(out, footer...), trailer[:]...)

	key := glseg.ObjectKey(glseg.KindLog, service, kernel.TimeFromMicro(bucket), time.UTC, segID)
	require.NoError(f.t, f.store.Put(context.Background(), key, bytes.NewReader(data), int64(len(data)), nil))
	row := logdomain.ChunkManifest{
		SegmentID: segID, Kind: logdomain.SegmentLog, Service: service, BucketStartUS: bucket,
		MinTsUS: minTs, MaxTsUS: maxTs, MinRecvUS: minRecv, MaxRecvUS: maxRecv,
		RowCount: int64(len(recs)), RawBytes: rawLen, StoredBytes: int64(len(data)),
		FooterLen: int64(len(footer)), S3Key: key, FormatVersion: int(glseg.FormatVersion), CreatedUS: bucket,
	}
	require.NoError(f.t, f.manifest.Insert(context.Background(), row))
	stored, err := f.manifest.Get(context.Background(), segID)
	require.NoError(f.t, err)
	return *stored
}

// TestMergeSplitFallsBackOnUnsortedSource pins the fallback of C2 item 2: a
// source whose rows are not sorted makes the streaming merge abort
// (errStreamOutOfOrder) and the merge re-runs the legacy builder path, so the
// produced segment still equals the builder's output (sorted, de-duplicated) and
// the fallback counter moves.
func TestMergeSplitFallsBackOnUnsortedSource(t *testing.T) {
	f := newFixture(t)
	m := &mergeLevelMetrics{}
	f.withConfig(t, func(c *Config) { c.Metrics = m })

	// Two sorted sources ...
	var pool []logdomain.LogRecord
	var sorted []logdomain.ChunkManifest
	for i := 0; i < 3; i++ {
		recs := []logdomain.LogRecord{
			f.logRec(bucketUS+int64(i*3+0)*secUS, kernel.LevelInfo, svc, "first"),
			f.logRec(bucketUS+int64(i*3+1)*secUS, kernel.LevelInfo, svc, "second"),
			f.logRec(bucketUS+int64(i*3+2)*secUS, kernel.LevelInfo, svc, "third"),
		}
		pool = append(pool, recs...)
		sorted = append(sorted, f.addLogSegment(svc, bucketUS, recs))
	}
	// ... and one hand-written source with two swapped rows.
	unsortedRecs := []logdomain.LogRecord{
		f.logRec(bucketUS+20*secUS, kernel.LevelInfo, svc, "late"),
		f.logRec(bucketUS+10*secUS, kernel.LevelInfo, svc, "early"),
	}
	pool = append(pool, unsortedRecs...)
	bad := f.unsortedLogSegment(svc, bucketUS, unsortedRecs)
	sources := append(append([]logdomain.ChunkManifest{}, sorted...), bad)

	// The stream path itself reports the out-of-order source.
	stages := newStageClock()
	counted := objstore.NewCounting(f.store)
	_, _, _, err := f.c.mergeStreaming(t.Context(), logdomain.SegmentLog, stages, counted, sources, glseg.Options{
		Service: svc, BucketStartUS: bucketUS, BlockRawBytes: f.c.cfg.BlockRawBytes, CreatedUS: bucketUS,
	})
	require.ErrorIs(t, err, errStreamOutOfOrder)

	before := runtime.NumGoroutine()
	merged, err := f.c.mergeSplit(t.Context(), logdomain.SegmentLog, sources, 2)
	require.NoError(t, err)
	requireNoGoroutineLeak(t, before)
	requireEmptyDir(t, f.c.cfg.TempDir)

	levels, fallbacks, merges := m.snapshot()
	require.Equal(t, []int{2}, levels)
	require.Equal(t, 1, fallbacks, "the illegal source must be counted as a stream fallback")
	require.Equal(t, 1, merges)

	// The output is the builder's: every row once, in (ts_us, id) order.
	got := f.readLogSegment(merged)
	require.Len(t, got, len(pool))
	want := append([]logdomain.LogRecord(nil), pool...)
	gotByID := map[kernel.RecordID]logdomain.LogRecord{}
	var prevTs int64 = -1 << 62
	for _, r := range got {
		require.GreaterOrEqual(t, r.TsUS, prevTs, "rows must be sorted")
		prevTs = r.TsUS
		gotByID[r.ID] = r
	}
	require.Len(t, gotByID, len(want), "no duplicates, no missing rows")
	for _, r := range want {
		require.Equal(t, r, gotByID[r.ID])
	}
}

// TestMergeStreamingSourceReadErrorMidStream pins the failure path of the batch
// reader: a block read failure (after the footer was read, so the failure happens
// while the merge is already streaming) is classified as a read failure, removes
// the spool file and leaks no goroutine.
func TestMergeStreamingSourceReadErrorMidStream(t *testing.T) {
	f := newFixture(t)
	// A source above whole_read_max_bytes so opening it only reads the footer; the
	// blocks are fetched later, while the merge runs.
	var sources []logdomain.ChunkManifest
	for s := 0; s < 3; s++ {
		recs := make([]logdomain.LogRecord, 0, 64)
		for i := 0; i < 64; i++ {
			recs = append(recs, f.logRec(bucketUS+int64(s*64+i)*secInt, kernel.LevelInfo, svc, "row"))
		}
		sources = append(sources, f.addLogSegment(svc, bucketUS, recs))
	}
	injected := fmt.Errorf("injected block read failure")
	badKey := sources[1].S3Key
	f.withConfig(t, func(c *Config) {
		c.WholeReadMaxBytes = 1 // ranged reads: the footer is read first
		c.Store = &failBlockStore{Store: c.Store, key: badKey, err: injected, direct: f.store}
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
}

// failBlockStore fails every GetRange of key whose offset is inside the block
// area (i.e. everything but the footer read) and forwards the rest to direct (the
// fixture's own counting store, so its read counters stay meaningful).
type failBlockStore struct {
	objstore.Store
	key    string
	err    error
	direct objstore.Store
}

func (s *failBlockStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	if key == s.key && off != 0 {
		// The speculative footer tail read starts at a non-zero offset as well; only
		// fails reads that are not a footer read of the object end.
		if length <= 64<<10 {
			return nil, s.err
		}
	}
	if s.direct != nil {
		return s.direct.GetRange(ctx, key, off, length)
	}
	return s.Store.GetRange(ctx, key, off, length)
}

// secInt is one second in UTC µs, for the mid-stream failure fixture.
const secInt = int64(1_000_000)

// peakHeap runs fn and reports the highest HeapAlloc observed while it runs
// (sampled) minus the heap before the call.
//
// HeapAlloc includes garbage that has not been collected yet, so with the
// default GOGC the peak mostly measures GC timing (and varies a lot between
// runs and machines). A low GC percent keeps HeapAlloc close to the live set
// for the duration of the measurement.
func peakHeap(t *testing.T, fn func()) int64 {
	t.Helper()
	defer debug.SetGCPercent(debug.SetGCPercent(5))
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

// memoryFixture stores n sources of rows rows each, ~1KiB per row so a modest
// number of records produces a few MiB of raw data.
func memoryFixture(t *testing.T, n, rows int) (*fixture, []logdomain.ChunkManifest) {
	t.Helper()
	f := newFixture(t)
	f.withConfig(t, func(c *Config) {
		// Ranged reads for every source: the whole-object path would hold the
		// (compressed) bodies, which is a different memory story.
		c.WholeReadMaxBytes = 1
		c.BlockRawBytes = 4 << 10
	})
	msg := strings.Repeat("x", 900)
	sources := make([]logdomain.ChunkManifest, 0, n)
	for s := 0; s < n; s++ {
		recs := make([]logdomain.LogRecord, 0, rows)
		for i := 0; i < rows; i++ {
			recs = append(recs, f.logRec(bucketUS+int64(s*rows+i)*1000, kernel.LevelInfo, svc,
				fmt.Sprintf("%s %d-%d", msg, s, i)))
		}
		sources = append(sources, f.addLogSegment(svc, bucketUS, recs))
	}
	return f, sources
}

// TestMergeStreamingMemoryIsBounded pins the memory half of C2: for K sources the
// streaming merge's peak heap is bounded by the reservation estimate (≈ 2 batches
// per source plus the distinct-key sets), while the legacy builder path holds the
// whole merged segment plus its seen map, so its peak grows with the merged size.
func TestMergeStreamingMemoryIsBounded(t *testing.T) {
	const (
		sources = 6
		small   = 400
		large   = 1600 // 4× the raw size
	)

	measure := func(rows int) (stream, legacy, rawBytes int64) {
		f, srcs := memoryFixture(t, sources, rows)
		stream = peakHeap(t, func() {
			_, meta := mergeOnce(t, f, logdomain.SegmentLog, srcs)
			require.Equal(t, int64(sources*rows), meta.Rows)
		})
		legacy = peakHeap(t, func() {
			_, meta := mergeLegacyOnce(t, f, logdomain.SegmentLog, srcs)
			require.Equal(t, int64(sources*rows), meta.Rows)
		})
		// The reservation the memory budget uses follows the same estimate.
		reserve := f.c.streamReserve(srcs)
		var raw int64
		for i := range srcs {
			raw += srcs[i].RawBytes
		}
		// The estimate is a bound, not a fraction of the size: ~2 batches per
		// source plus the distinct-key sets.
		bound := int64(sources)*streamBatchResidentFactor*2*f.c.streamBatchRawBytes() + raw/8
		require.Equal(t, bound, reserve, "the reservation must follow the documented estimate")
		t.Logf("rows/source=%d: stream=%d KiB legacy=%d KiB reserve=%d KiB raw=%d KiB",
			rows, stream>>10, legacy>>10, reserve>>10, raw>>10)
		return stream, legacy, raw
	}

	streamSmall, legacySmall, rawSmall := measure(small)
	streamLarge, legacyLarge, rawLarge := measure(large)

	// The legacy path grows with the merged segment (its builder holds every row).
	// Compare the growth with the growth of the data instead of a ratio of two
	// peaks: both peaks include a fixed, run-to-run varying overhead (codec pools,
	// runtime), which made "legacyLarge > 2*legacySmall" flaky.
	require.Greater(t, legacyLarge-legacySmall, (rawLarge-rawSmall)/2,
		"the builder's peak must scale with the merged size (%d → %d, raw %d → %d)",
		legacySmall, legacyLarge, rawSmall, rawLarge)
	// The streaming path is bounded by ~2 batches per source plus the key sets:
	// the 4× bigger merge must not quadruple its peak.
	require.Less(t, streamLarge, streamSmall*3+int64(8<<20),
		"the streaming peak must stay bounded (%d → %d)", streamSmall, streamLarge)
	require.Less(t, streamLarge, legacyLarge,
		"the streaming merge must use less memory than the builder path (%d vs %d)", streamLarge, legacyLarge)
}

// TestLargeMergeStreamingMemoryScale is the large-volume variant of
// TestMergeStreamingMemoryIsBounded: with 6 sources of ~8 MiB of NDJSON each
// (48 MiB merged) the streaming peak must stay near the reservation while the
// builder path holds the whole merged segment. It is behind GOLOG_TEST_LARGE=1
// because the source objects and the builder exceed the 256 KiB buffer rule of
// COMMON.md §2b.
func TestLargeMergeStreamingMemoryScale(t *testing.T) {
	if os.Getenv("GOLOG_TEST_LARGE") != "1" {
		t.Skip("set GOLOG_TEST_LARGE=1 to run the large-volume merge memory test")
	}
	// ~8 MiB of NDJSON per source: 8000 rows × ~1 KiB.
	f, srcs := memoryFixture(t, 6, 8000)
	var raw, stored int64
	for i := range srcs {
		raw += srcs[i].RawBytes
		stored += srcs[i].StoredBytes
	}
	reserve := f.c.streamReserve(srcs)
	stream := peakHeap(t, func() {
		_, meta := mergeOnce(t, f, logdomain.SegmentLog, srcs)
		require.Equal(t, int64(6*8000), meta.Rows)
	})
	legacy := peakHeap(t, func() {
		_, meta := mergeLegacyOnce(t, f, logdomain.SegmentLog, srcs)
		require.Equal(t, int64(6*8000), meta.Rows)
	})
	t.Logf("merged raw=%d MiB stored=%d MiB: stream=%d MiB legacy=%d MiB reserve=%d MiB",
		raw>>20, stored>>20, stream>>20, legacy>>20, reserve>>20)
	require.Less(t, stream, legacy, "the streaming merge must use less memory")
	require.Less(t, stream, raw, "the streaming peak must be below the merged raw size")
	// peakHeap is a sampled HeapAlloc, which includes the garbage the runtime has
	// not collected yet (≈ up to 2× the live set under the default GOGC), so the
	// reservation (the live estimate) bounds it within a factor of two.
	require.LessOrEqual(t, stream, 2*reserve, "the reservation must bound the streaming peak")
}

// TestEarlyMergeSegmentsPerHour simulates one receive hour: the Chunker seals a
// segment every 5 minutes (12 per hour) and the Compactor runs after each seal.
// It reports how many COMMITTED segments of the hour a cold query has to read
// while the hour is open, with and without compactor.early_merge — the number
// docs/perf-baseline.md "After C2" quotes.
func TestEarlyMergeSegmentsPerHour(t *testing.T) {
	run := func(early bool) (peak, atClose int) {
		f := &fixture{
			t:     t,
			store: newCountingStore(),
			clock: kernel.NewFakeClock(time.Date(2025, 1, 1, 3, 1, 0, 0, time.UTC)),
		}
		f.store.inner.SetClock(func() time.Time { return f.clock.Now() })
		f.manifest = memory.NewManifest(func() int64 { return f.clock.Now().UnixMicro() })
		c, err := New(Config{
			Manifest: f.manifest, Store: f.store, BucketLocation: time.UTC, Clock: f.clock,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), TempDir: t.TempDir(),
			MinSegments: 2, EarlyMerge: early, EarlyMinSegments: 6, EarlyAge: 20 * time.Minute,
		})
		require.NoError(t, err)
		f.c = c
		for i := 0; i < 12; i++ {
			f.clock.Set(time.Date(2025, 1, 1, 3, 1+5*i, 0, 0, time.UTC))
			recs := []logdomain.LogRecord{
				f.logRec(bucketUS+int64(i)*secUS, kernel.LevelInfo, svc, fmt.Sprintf("rollover %d", i)),
			}
			f.addLogSegmentSealedAt(svc, bucketUS, f.clock.Now().UnixMicro(), 0, recs)
			_, err := f.c.RunOnce(t.Context())
			require.NoError(t, err)
			if n := len(f.visible(t, logdomain.SegmentLog)); n > peak {
				peak = n
			}
		}
		// The hour closes and the final merge runs.
		f.clock.Set(time.Date(2025, 1, 1, 5, 0, 0, 0, time.UTC))
		_, err = f.c.RunOnce(t.Context())
		require.NoError(t, err)
		atClose = len(f.visible(t, logdomain.SegmentLog))
		return peak, atClose
	}

	offPeak, offClose := run(false)
	onPeak, onClose := run(true)
	t.Logf("segments of one service-hour: early_merge=off peak=%d after-close=%d; early_merge=on peak=%d after-close=%d",
		offPeak, offClose, onPeak, onClose)
	require.Equal(t, 12, offPeak, "without early_merge the open hour keeps all 12 rollover segments")
	require.Equal(t, 1, offClose, "the final merge still runs")
	require.Less(t, onPeak, offPeak, "early_merge must reduce the open-hour segment count")
	require.Equal(t, 1, onClose, "the final merge still produces one level-2 segment")
}

// TestEarlyMergeTiering pins the tiered compaction of C2 item 7: with
// compactor.early_merge the open hour is merged early into a level-1 segment, and
// the final pass of the closed hour merges the level-1 plus the remaining level-0
// segments into one level-2 segment. With the flag off nothing happens to an open
// hour (identical behaviour to before).
func TestEarlyMergeTiering(t *testing.T) {
	// The clock is 03:40: the 03:00 bucket is still open (03:00 >= 03:40-1h-10m).
	newTieredFixture := func(t *testing.T, early bool) *fixture {
		t.Helper()
		f := &fixture{
			t:     t,
			store: newCountingStore(),
			clock: kernel.NewFakeClock(time.Date(2025, 1, 1, 3, 40, 0, 0, time.UTC)),
		}
		f.store.inner.SetClock(func() time.Time { return f.clock.Now() })
		f.manifest = memory.NewManifest(func() int64 { return f.clock.Now().UnixMicro() })
		cfg := Config{
			Manifest:         f.manifest,
			Store:            f.store,
			BucketLocation:   time.UTC,
			Clock:            f.clock,
			Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
			TempDir:          t.TempDir(),
			MinSegments:      2,
			EarlyMerge:       early,
			EarlyMinSegments: 3,
			EarlyAge:         20 * time.Minute,
		}
		c, err := New(cfg)
		require.NoError(t, err)
		f.c = c
		return f
	}

	// addHour stores n segments of the open hour, one per rollover, each sealed
	// 60s apart starting at bucket+1m.
	addHour := func(f *fixture, n int, from int) []logdomain.ChunkManifest {
		out := make([]logdomain.ChunkManifest, 0, n)
		for i := 0; i < n; i++ {
			recs := []logdomain.LogRecord{
				f.logRec(bucketUS+int64(from+i)*secUS, kernel.LevelInfo, svc, fmt.Sprintf("row %d", from+i)),
			}
			out = append(out, f.addLogSegmentSealedAt(svc, bucketUS, bucketUS+int64(from+i)*60*secUS, 0, recs))
		}
		return out
	}

	t.Run("disabled is the old behaviour", func(t *testing.T) {
		f := newTieredFixture(t, false)
		addHour(f, 4, 1)
		stats, err := f.c.RunOnce(t.Context())
		require.NoError(t, err)
		require.Zero(t, stats.Merged, "an open hour is not merged when early_merge is off")
		require.Zero(t, stats.EarlyMerged)
		require.Len(t, f.visible(t, logdomain.SegmentLog), 4)
		for _, row := range f.visible(t, logdomain.SegmentLog) {
			require.Equal(t, 0, row.Level)
		}
	})

	t.Run("early merge then final merge", func(t *testing.T) {
		f := newTieredFixture(t, true)
		m := &mergeLevelMetrics{}
		f.withConfig(t, func(c *Config) { c.Metrics = m })
		addHour(f, 4, 1)

		stats, err := f.c.RunOnce(t.Context())
		require.NoError(t, err)
		require.Equal(t, 1, stats.EarlyMerged)
		require.Equal(t, 1, stats.Merged)
		require.Equal(t, 4, stats.SegmentsIn)

		rows := f.visible(t, logdomain.SegmentLog)
		require.Len(t, rows, 1, "the four level-0 segments became one level-1 segment")
		require.Equal(t, 1, rows[0].Level)
		require.Equal(t, int64(4), rows[0].RowCount)
		require.Equal(t, bucketUS, rows[0].BucketStartUS, "the bucket/time metadata is unchanged")
		levels, fallbacks, _ := m.snapshot()
		require.Equal(t, []int{1}, levels)
		require.Zero(t, fallbacks)

		// A second run in the same open hour must not re-merge the level-1 output
		// (the early pass only lists level-0 segments).
		stats, err = f.c.RunOnce(t.Context())
		require.NoError(t, err)
		require.Zero(t, stats.Merged)

		// More level-0 segments arrive in the same hour: a second early merge.
		addHour(f, 3, 100)
		stats, err = f.c.RunOnce(t.Context())
		require.NoError(t, err)
		require.Equal(t, 1, stats.EarlyMerged, "the three new level-0 segments are merged early")
		rows = f.visible(t, logdomain.SegmentLog)
		require.Len(t, rows, 2, "one level-1 of the first batch plus one of the second")

		// Close the hour: the final pass merges the two level-1 segments into a
		// level-2 segment.
		f.clock.Set(time.Date(2025, 1, 1, 5, 30, 0, 0, time.UTC))
		stats, err = f.c.RunOnce(t.Context())
		require.NoError(t, err)
		require.Zero(t, stats.EarlyMerged, "no open hour is left")
		require.Equal(t, 1, stats.Merged)
		rows = f.visible(t, logdomain.SegmentLog)
		require.Len(t, rows, 1)
		require.Equal(t, 2, rows[0].Level, "the final merge produces the level-2 segment")
		require.Equal(t, int64(7), rows[0].RowCount)
	})

	t.Run("cold search sees every row exactly once", func(t *testing.T) {
		f := newTieredFixture(t, true)
		all := addHour(f, 6, 1)

		check := func(stage string) {
			t.Helper()
			rows, err := f.manifest.Find(t.Context(), logdomain.ManifestQuery{
				Kind:  logdomain.SegmentLog,
				Range: mustRange(t, bucketUS-1, bucketUS+hourUS+1),
			})
			require.NoError(t, err)
			seen := map[kernel.RecordID]int{}
			for _, row := range rows {
				for _, rec := range f.readLogSegment(row) {
					seen[rec.ID]++
				}
			}
			require.Len(t, seen, len(all), "%s: every row must be visible", stage)
			for id, n := range seen {
				require.Equal(t, 1, n, "%s: row %d is visible %d times", stage, id, n)
			}
		}

		check("level-0")
		_, err := f.c.RunOnce(t.Context())
		require.NoError(t, err)
		check("level-1")
		f.clock.Set(time.Date(2025, 1, 1, 5, 30, 0, 0, time.UTC))
		_, err = f.c.RunOnce(t.Context())
		require.NoError(t, err)
		check("level-2")
	})
}
