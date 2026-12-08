package compactor

// Output-equivalence tests of the C1 merge pipeline (docs/perf-design.md §4).
//
// The oracle below is the pre-C1 serial read path of mergeSplit: every source is
// read with its footer and its block batches, in source order and block order,
// and the rows are added to a glseg builder. The C1 pipeline (whole-object
// reads, source read-ahead, parallel block fetch) must produce exactly the rows
// of that oracle, in the same order, for the same data.

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// serialMergeOracle is the pre-C1 read path of mergeSplit, kept as a test
// oracle: ranged footer read with the manifest hint, then the block batches one
// after the other, in source order and block order. It returns the encoded
// segment (the merged object) and its metadata.
func serialMergeOracle(t *testing.T, st objstore.Store, kind logdomain.SegmentKind, sources []logdomain.ChunkManifest, blockRawBytes int) (*glseg.Meta, []byte) {
	t.Helper()
	ctx := context.Background()
	ids := make([]string, len(sources))
	for i := range sources {
		ids[i] = sources[i].SegmentID
	}
	first := sources[0]
	opts := glseg.Options{
		Service:       first.Service,
		BucketStartUS: first.BucketStartUS,
		SegmentID:     kernel.NewSegmentID(),
		BlockRawBytes: blockRawBytes,
		ZstdLevel:     mergeZstdLevel,
		CreatedUS:     first.CreatedUS,
		MergedFrom:    ids,
	}
	var (
		logBuilder  *glseg.LogBuilder
		spanBuilder *glseg.SpanBuilder
	)
	switch kind {
	case logdomain.SegmentLog:
		logBuilder = glseg.NewLogBuilder(opts)
	case logdomain.SegmentSpan:
		spanBuilder = glseg.NewSpanBuilder(opts)
	default:
		t.Fatalf("unknown kind %d", kind)
	}
	for i := range sources {
		m := sources[i]
		rb := segread.NewObjectReader(st, m.S3Key, m.StoredBytes)
		footer, err := glseg.ReadFooter(ctx, rb, glseg.WithFooterLen(m.FooterLen))
		require.NoError(t, err)
		require.Equal(t, m.SegmentID, footer.Meta.SegmentID)
		for _, batch := range blockBatches(footer.AllBlocks()) {
			if kind == logdomain.SegmentLog {
				recs, err := glseg.ReadLogBlocks(ctx, rb, batch)
				require.NoError(t, err)
				for j := range recs {
					logBuilder.Add(recs[j])
				}
				continue
			}
			spans, err := glseg.ReadSpanBlocks(ctx, rb, batch)
			require.NoError(t, err)
			for j := range spans {
				spanBuilder.Add(spans[j])
			}
		}
	}
	var buf bytes.Buffer
	var (
		meta *glseg.Meta
		err  error
	)
	if kind == logdomain.SegmentLog {
		meta, _, err = logBuilder.Encode(&buf)
	} else {
		meta, _, err = spanBuilder.Encode(&buf)
	}
	require.NoError(t, err)
	return meta, buf.Bytes()
}

// decodeLogSegment decodes every row of an encoded log segment.
func decodeLogSegment(t *testing.T, data []byte) []logdomain.LogRecord {
	t.Helper()
	ctx := context.Background()
	footer, err := glseg.ReadFooter(ctx, glseg.NewBytesReader(data))
	require.NoError(t, err)
	rows, err := glseg.ReadLogBlocks(ctx, glseg.NewBytesReader(data), footer.AllBlocks())
	require.NoError(t, err)
	return rows
}

// decodeSpanSegment decodes every row of an encoded span segment.
func decodeSpanSegment(t *testing.T, data []byte) []tracingdomain.Span {
	t.Helper()
	ctx := context.Background()
	footer, err := glseg.ReadFooter(ctx, glseg.NewBytesReader(data))
	require.NoError(t, err)
	rows, err := glseg.ReadSpanBlocks(ctx, glseg.NewBytesReader(data), footer.AllBlocks())
	require.NoError(t, err)
	return rows
}

// withConfig rebuilds the fixture's compactor with a mutated configuration.
func (f *fixture) withConfig(t *testing.T, mutate func(*Config)) {
	t.Helper()
	cfg := f.c.cfg
	mutate(&cfg)
	c, err := New(cfg)
	require.NoError(t, err)
	f.c = c
}

// requireNoGoroutineLeak waits for the goroutine count to fall back to before.
// It polls in the calling goroutine: testify's Eventually would count the
// goroutine it runs the condition in and never see the baseline.
func requireNoGoroutineLeak(t *testing.T, before int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := runtime.NumGoroutine()
		if n <= before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak: %d goroutines running, %d before the merge", n, before)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// randomLogSources stores n log segments of one receive hour with random sizes,
// overlapping time ranges and records duplicated across sources (the crash
// replay case the merge de-duplicates).
func randomLogSources(t *testing.T, f *fixture, rnd *rand.Rand, n int) []logdomain.ChunkManifest {
	t.Helper()
	var (
		pool    []logdomain.LogRecord
		sources []logdomain.ChunkManifest
	)
	for s := 0; s < n; s++ {
		k := 1 + rnd.Intn(9)
		if s == n-1 {
			// One multi-block, multi-batch source: 2000 rows of ~90 bytes do not
			// fit the 4KiB test block size, and the block table exceeds the 32
			// blocks of one read batch.
			k = 2000
		}
		recs := make([]logdomain.LogRecord, 0, k)
		for i := 0; i < k; i++ {
			switch {
			case len(pool) > 0 && rnd.Intn(4) == 0:
				recs = append(recs, pool[rnd.Intn(len(pool))]) // duplicate across sources
			default:
				ts := bucketUS + int64(rnd.Intn(3600))*secUS
				rec := f.logRec(ts, kernel.LevelInfo, svc, fmt.Sprintf("record %d-%d of a randomized merge source", s, i))
				pool = append(pool, rec)
				recs = append(recs, rec)
			}
		}
		sources = append(sources, f.addLogSegment(svc, bucketUS, recs))
	}
	return sources
}

// randomSpanSources is the span counterpart of randomLogSources.
//
// Fresh spans get a unique (trace_id, span_id) — that is what the Chunker
// produces, because the span id is the primary key of a span. Duplicates are
// therefore byte-identical copies of a pooled span, which is the replay case the
// merge de-duplicates (docs/perf-design.md §4 C2: the streaming merge
// de-duplicates by ADJACENT equal id, so identical copies, which share their
// timestamp, are adjacent in the merged order).
func randomSpanSources(t *testing.T, f *fixture, rnd *rand.Rand, n int) []logdomain.ChunkManifest {
	t.Helper()
	var (
		pool    []tracingdomain.Span
		sources []logdomain.ChunkManifest
		seq     int
	)
	for s := 0; s < n; s++ {
		k := 1 + rnd.Intn(6)
		spans := make([]tracingdomain.Span, 0, k)
		for i := 0; i < k; i++ {
			switch {
			case len(pool) > 0 && rnd.Intn(4) == 0:
				spans = append(spans, pool[rnd.Intn(len(pool))]) // duplicate (trace_id, span_id)
			default:
				seq++
				sp := span(traceA, seq, svc, bucketUS+int64(rnd.Intn(3600))*secUS)
				pool = append(pool, sp)
				spans = append(spans, sp)
			}
		}
		sources = append(sources, f.addSpanSegment(svc, bucketUS, spans))
	}
	return sources
}

// wholeReadThreshold returns a whole_read_max_bytes that splits the sources into
// a whole-object half and a ranged half, so one merge exercises both read paths.
func wholeReadThreshold(sources []logdomain.ChunkManifest) int64 {
	var minStored, maxStored int64
	for i := range sources {
		if i == 0 || sources[i].StoredBytes < minStored {
			minStored = sources[i].StoredBytes
		}
		if sources[i].StoredBytes > maxStored {
			maxStored = sources[i].StoredBytes
		}
	}
	if minStored == maxStored {
		return maxStored // everything on the whole-object path
	}
	return (minStored+maxStored)/2 + 1
}

// assertMergedMatchesOracle compares the merged segment with the oracle output:
// the decoded rows in order and the manifest fields.
func assertMergedMatchesOracle(t *testing.T, f *fixture, kind logdomain.SegmentKind, sources []logdomain.ChunkManifest,
	merged logdomain.ChunkManifest, wantMeta *glseg.Meta, wantData []byte) {
	t.Helper()
	require.Equal(t, logdomain.ChunkCommitted, merged.State)
	require.Equal(t, kind, merged.Kind)
	require.Equal(t, wantMeta.Service, merged.Service)
	require.Equal(t, wantMeta.BucketStartUS, merged.BucketStartUS)
	require.Equal(t, wantMeta.MinTsUS, merged.MinTsUS)
	require.Equal(t, wantMeta.MaxTsUS, merged.MaxTsUS)
	require.Equal(t, wantMeta.MinRecvUS, merged.MinRecvUS)
	require.Equal(t, wantMeta.MaxRecvUS, merged.MaxRecvUS)
	require.Equal(t, wantMeta.Rows, merged.RowCount)
	require.Equal(t, wantMeta.RawBytes, merged.RawBytes)
	require.Equal(t, int(wantMeta.FormatVersion), merged.FormatVersion)
	require.Equal(t, int64(wantMeta.FooterLen), merged.FooterLen)

	// The footer of the uploaded object parses, verifies (R1-028) and records the
	// same sources in the same order.
	rb := newTestReader(t, f.store, merged.S3Key, merged.StoredBytes)
	footer, err := glseg.ReadFooter(t.Context(), rb, glseg.WithFooterLen(merged.FooterLen))
	require.NoError(t, err, "the merged object's footer must verify")
	require.Equal(t, merged.SegmentID, footer.Meta.SegmentID)
	wantFrom := make([]string, len(sources))
	for i := range sources {
		wantFrom[i] = sources[i].SegmentID
	}
	require.Equal(t, wantFrom, footer.Meta.MergedFrom)

	// Rows: identical rows in identical order.
	switch kind {
	case logdomain.SegmentLog:
		got, err := glseg.ReadLogBlocks(t.Context(), rb, footer.AllBlocks())
		require.NoError(t, err)
		want := decodeLogSegment(t, wantData)
		require.Len(t, got, len(want))
		require.Equal(t, want, got, "the merged rows must equal the serial oracle's rows in order")
	case logdomain.SegmentSpan:
		got, err := glseg.ReadSpanBlocks(t.Context(), rb, footer.AllBlocks())
		require.NoError(t, err)
		want := decodeSpanSegment(t, wantData)
		require.Len(t, got, len(want))
		require.Equal(t, want, got, "the merged rows must equal the serial oracle's rows in order")
	}
}

// TestMergeSplitMatchesSerialOracle is the output-equivalence test of C1: for
// randomized source sets (duplicates across sources, overlapping ranges, log and
// span kinds, tiny and multi-block sources, sources below and above
// whole_read_max_bytes) the merged segment has exactly the rows of the pre-C1
// serial read path, in the same order, and the same manifest fields.
func TestMergeSplitMatchesSerialOracle(t *testing.T) {
	for seed := int64(0); seed < 6; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			for _, kind := range []logdomain.SegmentKind{logdomain.SegmentLog, logdomain.SegmentSpan} {
				kind := kind
				t.Run(kind.String(), func(t *testing.T) {
					rnd := rand.New(rand.NewSource(seed))
					f := newFixture(t)
					var sources []logdomain.ChunkManifest
					if kind == logdomain.SegmentLog {
						sources = randomLogSources(t, f, rnd, 6)
					} else {
						sources = randomSpanSources(t, f, rnd, 6)
					}
					threshold := wholeReadThreshold(sources)
					f.withConfig(t, func(c *Config) { c.WholeReadMaxBytes = threshold })

					before := runtime.NumGoroutine()
					merged, err := f.c.mergeSplit(t.Context(), kind, sources, 2)
					require.NoError(t, err)
					requireNoGoroutineLeak(t, before)

					// Both read paths ran: a whole-object source is read with
					// exactly one GET, a ranged source with at least a footer and a
					// header GET. Counted before the oracle reads the sources too.
					var whole, ranged int
					for _, src := range sources {
						if src.StoredBytes <= threshold {
							whole++
							require.Equal(t, 1, f.store.readCount(src.S3Key),
								"source %q below whole_read_max_bytes must be fetched with one GET", src.SegmentID)
							continue
						}
						ranged++
						require.GreaterOrEqual(t, f.store.readCount(src.S3Key), 2,
							"source %q above whole_read_max_bytes keeps the ranged read", src.SegmentID)
					}
					require.Positive(t, whole, "the source set must contain a whole-object read")
					require.Positive(t, ranged, "the source set must contain a ranged read")

					wantMeta, wantData := serialMergeOracle(t, f.store, kind, sources, f.c.cfg.BlockRawBytes)
					assertMergedMatchesOracle(t, f, kind, sources, merged, wantMeta, wantData)
				})
			}
		})
	}
}

// TestMergeSplitOrderDeterministicUnderLatency pins the ordering guarantee of the
// read-ahead and of the parallel block fetch: random per-GET delays must never
// reorder the rows, so every seed produces the oracle's rows.
func TestMergeSplitOrderDeterministicUnderLatency(t *testing.T) {
	for seed := int64(1); seed <= 10; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(seed))
			f := newFixture(t)
			sources := randomLogSources(t, f, rnd, 5)
			cfg := f.c.cfg
			cfg.Store = objstore.NewLatency(f.store, objstore.LatencyConfig{
				Base: 100 * time.Microsecond, Jitter: 4 * time.Millisecond, PerMiB: time.Millisecond, Seed: seed,
			})
			cfg.WholeReadMaxBytes = wholeReadThreshold(sources)
			c, err := New(cfg)
			require.NoError(t, err)

			merged, err := c.mergeSplit(t.Context(), logdomain.SegmentLog, sources, 2)
			require.NoError(t, err)
			wantMeta, wantData := serialMergeOracle(t, f.store, logdomain.SegmentLog, sources, c.cfg.BlockRawBytes)
			assertMergedMatchesOracle(t, f, logdomain.SegmentLog, sources, merged, wantMeta, wantData)
		})
	}
}
