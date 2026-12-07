package glseg

// Tests of the streaming segment encoder (docs/perf-design.md §4, C2): output
// equivalence with Builder.Encode, the writer limits and the bounded memory of
// the distinct-key sets.

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"runtime"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// streamLogsSorted returns n randomized log records sorted into segment order
// and with exact duplicates removed (the streaming encoder's input contract).
// Duplicates are injected into the returned rows' "extra" list for the builder.
func randomLogRows(rnd *rand.Rand, n int) (sorted, withDups []logdomain.LogRecord) {
	rows := make([]logdomain.LogRecord, 0, n)
	for i := 0; i < n; i++ {
		rec := logdomain.LogRecord{
			ID:       kernel.RecordID(testBaseID + int64(i)),
			TsUS:     testBaseTs + int64(rnd.Intn(1000))*1000,
			RecvUS:   testBaseTs + 500_000,
			Level:    testLevels[rnd.Intn(len(testLevels))],
			Service:  testService,
			Instance: fmt.Sprintf("pod-%d", i%3),
			Msg:      fmt.Sprintf("row %d %s", i, rndToken(rnd)),
			Logger:   "com.acme",
			Fields: map[string]any{
				"i":     float64(i),
				"retry": i%2 == 0,
			},
		}
		switch {
		case i%11 == 0:
			// no trace at all
		case i%7 == 0:
			// malformed trace id: counted by neither writer's Bloom
			rec.TraceID = "not-a-trace"
		default:
			rec.TraceID = testTraceID(rnd.Intn(20))
			rec.SpanID = testSpanID(rnd.Intn(50))
		}
		if i%5 == 0 {
			rec.Error = &logdomain.ErrorInfo{
				Type:    "java.lang.IllegalStateException",
				Message: fmt.Sprintf("boom %d", i%17),
				Stack:   "at foo.Bar(Bar.java:1)",
			}
		}
		rows = append(rows, rec)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].TsUS != rows[j].TsUS {
			return rows[i].TsUS < rows[j].TsUS
		}
		return rows[i].ID < rows[j].ID
	})
	withDups = append(withDups, rows...)
	// Duplicate a few whole rows (the crash-replay case): the builder keeps the
	// first occurrence, the streaming caller drops them upstream.
	for i := 0; i < n/5; i++ {
		withDups = append(withDups, rows[rnd.Intn(len(rows))])
	}
	return rows, withDups
}

// withTestID pins the segment id and seal time so a builder and a streaming
// encoder over the same rows produce comparable metadata.
func (o Options) withTestID() Options {
	o.SegmentID = "0123456789abcdef0123456789abcdef"
	if o.CreatedUS == 0 {
		o.CreatedUS = testBucketStart + 300_000_000
	}
	return o
}

// rndToken returns a short random token, so the token Bloom sees many distinct
// keys without inflating the segment.
func rndToken(rnd *rand.Rand) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyz"
	b := make([]byte, 6)
	for i := range b {
		b[i] = alphabet[rnd.Intn(len(alphabet))]
	}
	return string(b)
}

// randomSpanRows is randomLogRows for spans: sorted by (start_us, trace_id,
// span_id), duplicates removed.
func randomSpanRows(rnd *rand.Rand, n int) (sorted, withDups []tracingdomain.Span) {
	rows := make([]tracingdomain.Span, 0, n)
	for i := 0; i < n; i++ {
		sp := tracingdomain.Span{
			TraceID:       testTraceID(rnd.Intn(15)),
			SpanID:        testSpanID(i + 1),
			Service:       testService,
			Instance:      fmt.Sprintf("pod-%d", i%3),
			Name:          "op " + rndToken(rnd),
			Kind:          tracingdomain.KindServer,
			StartUS:       testBaseTs + int64(rnd.Intn(500))*1000,
			DurationUS:    int64(rnd.Intn(5000)),
			Status:        tracingdomain.SpanStatus(i % 3),
			StatusMessage: "ok",
			RecvUS:        testBaseTs + 900_000,
			Attrs:         map[string]any{"http.method": "POST"},
		}
		if i%13 == 0 {
			// Span without a trace id: neither writer indexes it (the builder keys
			// the row on trace id + span id and only counts a non-empty trace id).
			// The span id stays unique, because two rows that share the whole
			// de-duplication key ("", "") but differ otherwise would be collapsed by
			// the builder at an arbitrary position while the streaming encoder can
			// only de-duplicate adjacent rows (documented in stream.go).
			sp.TraceID = ""
		}
		rows = append(rows, sp)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].StartUS != rows[j].StartUS {
			return rows[i].StartUS < rows[j].StartUS
		}
		if rows[i].TraceID != rows[j].TraceID {
			return rows[i].TraceID < rows[j].TraceID
		}
		return rows[i].SpanID < rows[j].SpanID
	})
	withDups = append(withDups, rows...)
	for i := 0; i < n/5; i++ {
		withDups = append(withDups, rows[rnd.Intn(len(rows))])
	}
	return rows, withDups
}

// encodeStreamLogs encodes rows (already in segment order) with a streaming
// encoder into a chunked test buffer.
func encodeStreamLogs(t *testing.T, rows []logdomain.LogRecord, opts Options) (*segBuffer, *Meta) {
	t.Helper()
	seg := &segBuffer{}
	enc, err := NewLogStreamEncoder(opts.withTestService(), seg)
	require.NoError(t, err)
	for _, r := range rows {
		require.NoError(t, enc.WriteLog(r))
	}
	meta, n, err := enc.Close()
	require.NoError(t, err)
	require.Equal(t, seg.n, n)
	return seg, meta
}

// encodeStreamSpans is encodeStreamLogs for spans.
func encodeStreamSpans(t *testing.T, rows []tracingdomain.Span, opts Options) (*segBuffer, *Meta) {
	t.Helper()
	seg := &segBuffer{}
	enc, err := NewSpanStreamEncoder(opts.withTestService(), seg)
	require.NoError(t, err)
	for _, s := range rows {
		require.NoError(t, enc.WriteSpan(s))
	}
	meta, n, err := enc.Close()
	require.NoError(t, err)
	require.Equal(t, seg.n, n)
	return seg, meta
}

// flatSegment flattens a small encoded segment for byte comparison.
func flatSegment(t *testing.T, b *segBuffer) []byte {
	t.Helper()
	data, err := b.ReadRange(t.Context(), 0, b.Size())
	require.NoError(t, err)
	return data
}

// TestStreamEncoderMatchesBuilder is the core equivalence test of C2: for the
// same rows (deduplicated, in segment order) and the same Options, the streaming
// encoder must produce byte-identical output to Builder.Encode — same block
// boundaries, same compression, same Bloom sizing/bits and the same footer.
func TestStreamEncoderMatchesBuilder(t *testing.T) {
	cases := []struct {
		name  string
		rows  int
		block int
		seed  int64
	}{
		{name: "single-row", rows: 1, block: 1 << 20, seed: 1},
		{name: "few-rows-one-block", rows: 7, block: 1 << 20, seed: 2},
		{name: "multi-block-1k", rows: 1000, block: 4 << 10, seed: 3},
		{name: "multi-block-2k", rows: 2000, block: 1 << 10, seed: 4},
		{name: "default-block", rows: 500, block: 0, seed: 5},
		{name: "one-oversized-block", rows: 50, block: 64, seed: 6},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			rnd := rand.New(rand.NewSource(tc.seed))
			opts := Options{BlockRawBytes: tc.block}.withTestService().withTestID()

			logs, logDups := randomLogRows(rnd, tc.rows)
			logSeg, logMeta := encodeStreamLogs(t, logs, opts)
			b := NewLogBuilder(opts)
			for _, r := range logDups {
				b.Add(r)
			}
			wantSeg, wantMeta, wantN := encodeToBuffer(b)
			require.Equal(t, wantN, logSeg.n)
			require.Equal(t, flatSegment(t, wantSeg), flatSegment(t, logSeg), "log segment must be byte-identical")
			require.Equal(t, wantMeta, logMeta, "the metadata (footer_len included) must match")
			// The two writers agree on the Bloom filters too.
			wantFooter := mustReadFooter(t, wantSeg)
			gotFooter := mustReadFooter(t, logSeg)
			for _, tr := range []kernel.TraceID{testTraceID(1), testTraceID(2), "not-a-trace"} {
				require.Equal(t, wantFooter.MayContainTrace(tr), gotFooter.MayContainTrace(tr))
			}
			require.Equal(t, wantFooter.MayContainAllTokens([][]byte{[]byte("row"), []byte("boom")}),
				gotFooter.MayContainAllTokens([][]byte{[]byte("row"), []byte("boom")}))

			// Spans: no token Bloom, and rows without ids are not indexed.
			spans, spanDups := randomSpanRows(rnd, tc.rows)
			spanSeg, spanMeta := encodeStreamSpans(t, spans, opts)
			sb := NewSpanBuilder(opts)
			for _, s := range spanDups {
				sb.Add(s)
			}
			wantSpanSeg, wantSpanMeta, wantSpanN := encodeToBuffer(sb)
			require.Equal(t, wantSpanN, spanSeg.n)
			require.Equal(t, flatSegment(t, wantSpanSeg), flatSegment(t, spanSeg), "span segment must be byte-identical")
			require.Equal(t, wantSpanMeta, spanMeta)
		})
	}
}

// TestStreamEncoderEmptyTraceRows pins the "empty trace id" corner: a log
// without a trace id is still written (and counted in level_counts) but never
// indexed; a span with neither id is skipped by both Bloom filters but still
// written.
func TestStreamEncoderEmptyTraceRows(t *testing.T) {
	opts := Options{BlockRawBytes: 512}.withTestService().withTestID()
	recs := sortedTestLogs(20)
	for i := range recs {
		if i%2 == 0 {
			recs[i].TraceID, recs[i].SpanID = "", ""
		}
	}
	seg, meta := encodeStreamLogs(t, recs, opts)
	footer := mustReadFooter(t, seg)
	require.NotNil(t, footer.Meta.Blooms.Trace)
	require.Equal(t, int64(10), footer.Meta.Blooms.Trace.N)
	rows, err := ReadLogBlocks(t.Context(), seg, footer.AllBlocks())
	require.NoError(t, err)
	require.Len(t, rows, 20)
	require.Equal(t, int64(20), meta.Rows)

	spans := sortedTestSpans(10)
	for i := range spans {
		spans[i].TraceID = ""
	}
	sseg, smeta := encodeStreamSpans(t, spans, opts)
	sfooter := mustReadFooter(t, sseg)
	require.Equal(t, int64(0), sfooter.Meta.Blooms.Trace.N)
	require.Equal(t, int64(10), smeta.Rows)
}

// TestStreamEncoderTokenSaturation pins the saturation rule: past the token
// Bloom cap the builder writes no token Bloom and sets saturated; the streaming
// encoder stops tracking (bounding its memory) and reports the same saturated
// ref. The reported distinct count is the one observed when tracking stopped,
// so it is compared loosely (the Bloom is absent, so readers are unaffected).
func TestStreamEncoderTokenSaturation(t *testing.T) {
	old := tokenBloomCapBytes
	tokenBloomCapBytes = 32 // 32 bytes = 256 bits ⇒ saturates above 25 distinct tokens
	t.Cleanup(func() { tokenBloomCapBytes = old })

	rnd := rand.New(rand.NewSource(11))
	rows, dups := randomLogRows(rnd, 400)
	opts := Options{BlockRawBytes: 2 << 10}.withTestService().withTestID()
	seg, meta := encodeStreamLogs(t, rows, opts)

	b := NewLogBuilder(opts)
	for _, r := range dups {
		b.Add(r)
	}
	wantSeg, wantMeta, _ := encodeToBuffer(b)
	require.True(t, wantMeta.Blooms.Token.Saturated, "the fixture must saturate the builder")
	require.True(t, meta.Blooms.Token.Saturated)
	require.Zero(t, meta.Blooms.Token.Len, "a saturated token Bloom is not written")
	require.Zero(t, wantMeta.Blooms.Token.Len)

	// Rows are unaffected.
	gotRows, err := ReadLogBlocks(t.Context(), seg, mustReadFooter(t, seg).AllBlocks())
	require.NoError(t, err)
	wantRows, err := ReadLogBlocks(t.Context(), wantSeg, mustReadFooter(t, wantSeg).AllBlocks())
	require.NoError(t, err)
	require.Equal(t, wantRows, gotRows)

	// Everything except the reported distinct count (and therefore the footer
	// length, which contains that number) matches.
	wantMeta.Blooms.Token.N = meta.Blooms.Token.N
	wantMeta.FooterLen = meta.FooterLen
	require.Equal(t, wantMeta, meta)
	require.GreaterOrEqual(t, meta.Blooms.Token.N, int64(25), "the count observed when tracking stopped")

	// A saturated segment never prunes on tokens.
	f := mustReadFooter(t, seg)
	require.True(t, f.MayContainAllTokens([][]byte{[]byte("this-token-was-never-written")}))
}

// TestStreamEncoderMatchesBuilderAtRowLimit pins that the streaming encoder
// splits blocks at the same row limit as the builder.
func TestStreamEncoderMatchesBuilderAtRowLimit(t *testing.T) {
	old := maxBlockRows
	maxBlockRows = 4
	t.Cleanup(func() { maxBlockRows = old })

	rows, dups := randomLogRows(rand.New(rand.NewSource(12)), 33)
	opts := Options{BlockRawBytes: 1 << 20}.withTestService().withTestID()
	seg, meta := encodeStreamLogs(t, rows, opts)
	b := NewLogBuilder(opts)
	for _, r := range dups {
		b.Add(r)
	}
	wantSeg, wantMeta, _ := encodeToBuffer(b)
	require.Equal(t, flatSegment(t, wantSeg), flatSegment(t, seg))
	require.Equal(t, wantMeta, meta)
	require.Greater(t, meta.BlockCount(), 1)
	for i, blk := range meta.Blocks {
		require.LessOrEqual(t, blk.Rows, maxBlockRows, "block %d", i)
	}
}

// TestStreamEncoderLimits covers the writer failures and their error values.
func TestStreamEncoderLimits(t *testing.T) {
	opts := Options{}.withTestService()

	t.Run("nil writer", func(t *testing.T) {
		_, err := NewLogStreamEncoder(opts, nil)
		require.Error(t, err)
	})
	t.Run("invalid options", func(t *testing.T) {
		_, err := NewLogStreamEncoder(Options{BlockRawBytes: int(MaxBlockRawBytes) + 1}, io.Discard)
		require.Error(t, err)
	})
	t.Run("empty segment", func(t *testing.T) {
		seg := &segBuffer{}
		enc, err := NewLogStreamEncoder(opts, seg)
		require.NoError(t, err)
		meta, n, err := enc.Close()
		require.ErrorIs(t, err, ErrEmpty)
		require.Nil(t, meta)
		require.Zero(t, n)
		require.Zero(t, seg.Size(), "an empty encoder writes nothing")
		// Close is idempotent and keeps the verdict.
		_, _, err = enc.Close()
		require.ErrorIs(t, err, ErrEmpty)
	})
	t.Run("wrong kind", func(t *testing.T) {
		spanEnc, err := NewSpanStreamEncoder(opts, &segBuffer{})
		require.NoError(t, err)
		require.Error(t, spanEnc.WriteLog(testLogRecord(0)))
		logEnc, err := NewLogStreamEncoder(opts, &segBuffer{})
		require.NoError(t, err)
		require.Error(t, logEnc.WriteSpan(testSpan(0)))
		_, _, err = logEnc.Close()
		require.ErrorIs(t, err, ErrEmpty, "the rejected row was not stashed")
	})
	t.Run("write after close", func(t *testing.T) {
		seg := &segBuffer{}
		enc, err := NewLogStreamEncoder(opts, seg)
		require.NoError(t, err)
		require.NoError(t, enc.WriteLog(testLogRecord(0)))
		_, _, err = enc.Close()
		require.NoError(t, err)
		require.Error(t, enc.WriteLog(testLogRecord(1)))
	})
	t.Run("out of order logs", func(t *testing.T) {
		fresh := func() *StreamEncoder {
			enc, err := NewLogStreamEncoder(opts, &segBuffer{})
			require.NoError(t, err)
			return enc
		}
		enc := fresh()
		require.NoError(t, enc.WriteLog(testLogRecord(5)))
		require.ErrorIs(t, enc.WriteLog(testLogRecord(4)), ErrOutOfOrder, "smaller ts_us")
		// The error sticks: the caller must discard the encoder.
		require.ErrorIs(t, enc.WriteLog(testLogRecord(6)), ErrOutOfOrder)

		// The same timestamp with a smaller id is out of order too.
		enc = fresh()
		rec := testLogRecord(5)
		rec.ID = kernel.RecordID(testBaseID)
		require.NoError(t, enc.WriteLog(rec))
		rec.ID = kernel.RecordID(testBaseID - 1)
		require.ErrorIs(t, enc.WriteLog(rec), ErrOutOfOrder)

		// Equal keys (a duplicate) are accepted: adjacent de-duplication relies on it.
		enc = fresh()
		require.NoError(t, enc.WriteLog(rec))
		require.NoError(t, enc.WriteLog(rec))
	})
	t.Run("out of order spans", func(t *testing.T) {
		first := testSpan(2)
		enc, err := NewSpanStreamEncoder(opts, &segBuffer{})
		require.NoError(t, err)
		require.NoError(t, enc.WriteSpan(first))
		second := first
		second.SpanID = testSpanID(1)
		require.ErrorIs(t, enc.WriteSpan(second), ErrOutOfOrder, "same start and trace, smaller span id")

		other, err := NewSpanStreamEncoder(opts, &segBuffer{})
		require.NoError(t, err)
		require.NoError(t, other.WriteSpan(first))
		third := first
		third.StartUS--
		require.ErrorIs(t, other.WriteSpan(third), ErrOutOfOrder, "smaller start_us")
	})
	t.Run("raw size limit", func(t *testing.T) {
		old := maxStreamRawBytes
		maxStreamRawBytes = 16
		t.Cleanup(func() { maxStreamRawBytes = old })
		enc, err := NewLogStreamEncoder(opts, &segBuffer{})
		require.NoError(t, err)
		err = enc.WriteLog(testLogRecord(0))
		require.Error(t, err)
		require.Contains(t, err.Error(), "segment raw size exceeds 16 bytes")
		_, _, cerr := enc.Close()
		require.Error(t, cerr)
	})
	t.Run("failing writer", func(t *testing.T) {
		boom := errors.New("injected write failure")
		// The encoder writes through a 256KiB buffer, so a failing sink surfaces
		// either when a block fills the buffer or at Close.
		sink := &failingWriter{after: 1 << 30, err: boom}
		enc, err := NewLogStreamEncoder(opts, sink)
		require.NoError(t, err)
		require.NoError(t, enc.WriteLog(testLogRecord(0)))
		sink.err = boom
		sink.after = 0
		_, _, cerr := enc.Close()
		require.ErrorIs(t, cerr, boom)

		// A write error in the middle of the stream is reported by the Write that
		// triggered the flush and is kept for Close.
		sink = &failingWriter{after: 0, err: boom}
		enc, err = NewLogStreamEncoder(Options{BlockRawBytes: 1 << 10}.withTestService().withTestID(), sink)
		require.NoError(t, err)
		var werr error
		for i := 0; i < 5000 && werr == nil; i++ {
			werr = enc.WriteLog(testLogRecord(i))
		}
		require.ErrorIs(t, werr, boom)
		_, _, cerr = enc.Close()
		require.ErrorIs(t, cerr, boom)
	})
	t.Run("oversized row goes to the large suite", func(t *testing.T) {
		if testing.Short() || !largeEnabled() {
			t.Skip("needs GOLOG_TEST_LARGE=1 (a >64MiB row, COMMON §2b)")
		}
		big := testLogRecord(0)
		big.Msg = string(bytes.Repeat([]byte("x"), int(MaxBlockRawBytes)+1))
		enc, err := NewLogStreamEncoder(opts, io.Discard)
		require.NoError(t, err)
		err = enc.WriteLog(big)
		require.NoError(t, err, "the row itself is accepted")
		_, _, err = enc.Close()
		require.ErrorIs(t, err, ErrCorrupt, "the block flush rejects a block above MaxBlockRawBytes")
	})
}

// failingWriter fails the first N writes and then every write.
type failingWriter struct {
	after int
	n     int
	err   error
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.n >= w.after {
		return 0, w.err
	}
	w.n++
	return len(p), nil
}

// largeEnabled reports whether the large-volume tests are enabled (the same
// flag as largeTestEnabled, without a *testing.T).
func largeEnabled() bool { return os.Getenv("GOLOG_TEST_LARGE") == "1" }

// TestStreamEncoderRoundTrip reads back a streamed segment through the normal
// reader path (footer with the recorded length, block CRC, header check).
func TestStreamEncoderRoundTrip(t *testing.T) {
	rows, _ := randomLogRows(rand.New(rand.NewSource(13)), 900)
	seg := &segBuffer{}
	opts := Options{BlockRawBytes: 8 << 10}.withTestService().withTestID()
	enc, err := NewLogStreamEncoder(opts, seg)
	require.NoError(t, err)
	for _, r := range rows {
		require.NoError(t, enc.WriteLog(r))
	}
	meta, size, err := enc.Close()
	require.NoError(t, err)
	require.Equal(t, seg.Size(), size)
	require.Greater(t, meta.FooterLen, int64(0))

	footer, err := ReadFooter(t.Context(), seg, WithFooterLen(meta.FooterLen))
	require.NoError(t, err)
	require.Equal(t, meta.SegmentID, footer.Meta.SegmentID)
	require.Equal(t, meta.Rows, footer.Meta.Rows)
	require.Equal(t, meta.FooterLen, footer.FooterLen())

	got, err := ReadLogBlocks(t.Context(), seg, footer.AllBlocks())
	require.NoError(t, err)
	require.Equal(t, rows, got, "streamed rows read back unchanged and in order")

	// A flipped byte in the first block must be caught by the block CRC.
	data := append([]byte(nil), flatSegment(t, seg)...)
	data[HeaderSize+BlockHeaderSize+3] ^= 0xff
	_, err = ReadLogBlocks(t.Context(), NewBytesReader(data), footer.AllBlocks()[:1])
	require.ErrorIs(t, err, ErrCorrupt)
}

// TestStreamEncoderMemoryIsBounded pins the memory property of C2: the tracked
// distinct-key sets are bounded by the number of distinct keys (≈22 bytes each),
// the per-row text/trace scratch buffers do not grow with the input, and the row
// bytes themselves are not retained (the block buffer stays at the block size).
//
// The same input through a builder keeps every row plus the `seen` map; the heap
// comparison is measured in the compactor's merge test where the whole path runs.
func TestStreamEncoderMemoryIsBounded(t *testing.T) {
	const (
		rows     = 20_000
		blockRaw = 64 << 10
	)
	seg := &segBuffer{}
	opts := Options{BlockRawBytes: blockRaw}.withTestService().withTestID()
	enc, err := NewLogStreamEncoder(opts, seg)
	require.NoError(t, err)

	// Distinct trace ids and tokens per row, so both key sets actually grow.
	var peakBlock int64
	for i := 0; i < rows; i++ {
		rec := testLogRecord(i)
		rec.TraceID = kernel.TraceID(fmt.Sprintf("%032x", 1_000_000+i))
		rec.Msg = fmt.Sprintf("distinct-token-%d-%d", i, i*7)
		require.NoError(t, enc.WriteLog(rec))
		if n := enc.accRaw; n > peakBlock {
			peakBlock = n
		}
	}
	// The block buffer never holds much more than one block.
	require.LessOrEqual(t, peakBlock, int64(blockRaw+4<<10), "the block buffer must stay at the block size")

	// ≈22 bytes per distinct hash pair (16 bytes per slot at ≤3/4 load). Both the
	// segment trace set and the token set are tracked; the block set holds only
	// the traces of one block.
	distinct := int64(rows)
	bound := distinct * 22 * 2 // trace set + token set, 1MiB of slack below
	require.LessOrEqual(t, enc.MemoryBytes(), bound+1<<20,
		"tracked key sets must stay proportional to the distinct keys, not to the segment size")

	meta, _, err := enc.Close()
	require.NoError(t, err)
	require.Equal(t, int64(rows), meta.Rows)
	require.Zero(t, enc.MemoryBytes(), "Close releases the key sets")

	// A builder over the same rows holds far more: compare the retained heap.
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	b := NewLogBuilder(opts)
	for i := 0; i < rows; i++ {
		rec := testLogRecord(i)
		rec.TraceID = kernel.TraceID(fmt.Sprintf("%032x", 1_000_000+i))
		rec.Msg = fmt.Sprintf("distinct-token-%d-%d", i, i*7)
		b.Add(rec)
	}
	runtime.ReadMemStats(&after)
	builderBytes := after.HeapAlloc - before.HeapAlloc
	require.Greater(t, builderBytes, uint64(0), "the builder retains the whole segment")
	require.GreaterOrEqual(t, builderBytes, uint64(rows*10), "builder fixture sanity")
	_ = b.Len()
}
