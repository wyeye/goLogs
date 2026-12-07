package glseg

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

func TestLogBuilderRoundTrip(t *testing.T) {
	const n = logRoundTripRows
	recs := sortedTestLogs(n)
	seg, meta := encodeLogs(t, recs, Options{BlockRawBytes: roundTripBlockRaw})

	// Metadata document.
	require.Equal(t, FormatVersion, meta.FormatVersion)
	require.Equal(t, KindLog, meta.Kind)
	require.Equal(t, testService, meta.Service)
	require.Equal(t, testBucketStart, meta.BucketStartUS)
	require.Equal(t, int64(n), meta.Rows)
	require.Equal(t, CodecZstd, meta.Codec)
	require.Equal(t, textindex.TokenizerVersion, meta.Tokenizer)
	require.Equal(t, recs[0].TsUS, meta.MinTsUS)
	require.Equal(t, recs[n-1].TsUS, meta.MaxTsUS)
	require.Equal(t, recs[0].RecvUS, meta.MinRecvUS)
	require.Equal(t, recs[n-1].RecvUS, meta.MaxRecvUS)
	for _, lvl := range testLevels {
		require.Equal(t, int64(n/len(testLevels)), meta.LevelCounts[lvl.String()], "level %s", lvl)
	}
	require.Len(t, meta.SegmentID, 32)
	require.Greater(t, meta.RawBytes, int64(0))
	require.Greater(t, meta.BlockCount(), 2)

	f := mustReadFooter(t, seg)
	require.Equal(t, meta, &f.Meta)
	require.Equal(t, meta.BlockCount(), len(f.Meta.Blocks))
	require.Equal(t, seg.Size(), f.Size())

	// Block table: ordered, non-overlapping, multi-block.
	blocks := f.AllBlocks()
	var blockRows int
	var prevMax, prevEnd int64
	for i, b := range blocks {
		require.Equal(t, i, b.Index)
		require.Greater(t, b.Rows, 0)
		require.Greater(t, b.CompLen, int64(0))
		require.LessOrEqual(t, b.RawLen, int64(roundTripBlockRaw))
		if i > 0 {
			require.GreaterOrEqual(t, b.Offset, prevEnd, "block %d overlaps the previous block", i)
			require.GreaterOrEqual(t, b.MinTsUS, prevMax, "block %d is not time ordered", i)
		}
		prevMax = b.MaxTsUS
		prevEnd = b.Offset + BlockHeaderSize + b.CompLen
		blockRows += b.Rows
	}
	require.Equal(t, n, blockRows)

	// Full read: rows come back in segment order with the original content.
	// The segment is verified block group by block group so that no single
	// range read (and no test buffer) grows large.
	groups := readLogsGrouped(t, seg, blocks)
	idx := 0
	for g, rows := range groups {
		for i := range rows {
			require.Equal(t, recs[idx], rows[i], "group %d row %d differs after round trip", g, i)
			if i > 0 {
				require.False(t, rows[i].Less(&rows[i-1]), "rows not sorted at %d", idx)
			}
			idx++
		}
	}
	require.Equal(t, n, idx)

	// Reading a single block yields exactly that block's rows.
	firstBlock := blocks[0]
	part, err := ReadLogBlocks(context.Background(), seg, []BlockRef{firstBlock})
	require.NoError(t, err)
	require.Len(t, part, firstBlock.Rows)
	require.Equal(t, recs[0].ID, part[0].ID)
	require.Equal(t, recs[0].Msg, part[0].Msg)

	// RawBytes() is the exact NDJSON size of the held rows.
	b := NewLogBuilder(Options{})
	for _, r := range recs {
		b.Add(r)
	}
	require.Equal(t, n, b.Len())
	require.Equal(t, meta.RawBytes, int64(b.RawBytes()))
	require.NoError(t, b.err)
}

func TestSpanBuilderRoundTrip(t *testing.T) {
	const n = spanRoundTripRows
	spans := sortedTestSpans(n)
	seg, meta := encodeSpans(t, spans, Options{BlockRawBytes: roundTripBlockRaw})

	require.Equal(t, KindSpan, meta.Kind)
	require.Equal(t, int64(n), meta.Rows)
	require.Equal(t, spans[0].StartUS, meta.MinTsUS)
	require.Equal(t, spans[n-1].StartUS, meta.MaxTsUS)
	// Span segments carry no log-only indexes.
	require.Empty(t, meta.Tokenizer)
	require.Empty(t, meta.LevelCounts)
	require.Nil(t, meta.Blooms.Token)
	require.NotNil(t, meta.Blooms.Trace)
	require.Greater(t, meta.BlockCount(), 2)

	f := mustReadFooter(t, seg)
	require.Equal(t, meta, &f.Meta)

	groups := readSpansGrouped(t, seg, f.AllBlocks())
	idx := 0
	for g, rows := range groups {
		for i := range rows {
			require.Equal(t, spans[idx], rows[i], "group %d row %d differs after round trip", g, i)
			idx++
		}
	}
	require.Equal(t, n, idx)

	// Span segments never prune by token.
	require.True(t, f.MayContainAllTokens([][]byte{[]byte("anything")}))
}

func TestBuilderDedupKeepsFirst(t *testing.T) {
	a := testLogRecord(0)
	b := a
	b.Msg = "duplicate must be dropped"
	c := testLogRecord(1)

	lb := NewLogBuilder(Options{Service: testService, BucketStartUS: testBucketStart})
	lb.Add(a)
	lb.Add(b)
	lb.Add(c)
	require.Equal(t, 2, lb.Len())

	logData, meta, _ := encodeToBuffer(lb)
	require.NotNil(t, meta)
	require.Equal(t, int64(2), meta.Rows)
	f := mustReadFooter(t, logData)
	rows, err := ReadLogBlocks(context.Background(), logData, f.AllBlocks())
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, "create order failed id=0", rows[0].Msg)

	sa := testSpan(0)
	sb := sa
	sb.Name = "dropped"
	sc := testSpan(1)
	sbld := NewSpanBuilder(Options{Service: testService, BucketStartUS: testBucketStart})
	sbld.Add(sa)
	sbld.Add(sb)
	sbld.Add(sc)
	require.Equal(t, 2, sbld.Len())
	spanData, meta, _ := encodeToBuffer(sbld)
	require.NotNil(t, meta)
	require.Equal(t, int64(2), meta.Rows)
	f = mustReadFooter(t, spanData)
	got, err := ReadSpanBlocks(context.Background(), spanData, f.AllBlocks())
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, "POST /orders", got[0].Name)
}

func TestBuilderSortsInput(t *testing.T) {
	recs := []logdomain.LogRecord{testLogRecord(3), testLogRecord(1), testLogRecord(2), testLogRecord(0)}
	data, _ := encodeLogs(t, recs, Options{})
	f := mustReadFooter(t, data)
	rows, err := ReadLogBlocks(context.Background(), data, f.AllBlocks())
	require.NoError(t, err)
	require.Len(t, rows, 4)
	for i, r := range rows {
		require.Equal(t, testLogRecord(i).ID, r.ID)
	}

	spans := []tracingdomain.Span{testSpan(2), testSpan(0), testSpan(1)}
	data, _ = encodeSpans(t, spans, Options{})
	f = mustReadFooter(t, data)
	got, err := ReadSpanBlocks(context.Background(), data, f.AllBlocks())
	require.NoError(t, err)
	require.Len(t, got, 3)
	for i, s := range got {
		require.Equal(t, testSpan(i).SpanID, s.SpanID)
	}
}

func TestBuilderEmptyAndReset(t *testing.T) {
	lb := NewLogBuilder(Options{})
	require.Equal(t, 0, lb.Len())
	require.Equal(t, 0, lb.RawBytes())
	_, _, err := lb.Encode(io.Discard)
	require.ErrorIs(t, err, ErrEmpty)

	lb.Add(testLogRecord(0))
	require.Greater(t, lb.RawBytes(), 0)
	lb.Reset()
	require.Equal(t, 0, lb.Len())
	require.Equal(t, 0, lb.RawBytes())
	_, _, err = lb.Encode(io.Discard)
	require.ErrorIs(t, err, ErrEmpty)
	lb.Add(testLogRecord(0)) // still usable after Reset
	require.Equal(t, 1, lb.Len())

	sb := NewSpanBuilder(Options{})
	_, _, err = sb.Encode(io.Discard)
	require.ErrorIs(t, err, ErrEmpty)
	sb.Add(testSpan(0))
	require.Greater(t, sb.RawBytes(), 0)
	sb.Reset()
	require.Equal(t, 0, sb.Len())
	require.Equal(t, 0, sb.RawBytes())
	_, _, err = sb.Encode(io.Discard)
	require.ErrorIs(t, err, ErrEmpty)
}

func TestOversizedRowGetsOwnBlock(t *testing.T) {
	small := testLogRecord(0)
	small.Msg, small.Fields, small.Error = "small", nil, nil
	huge := testLogRecord(1)
	huge.Msg, huge.Fields, huge.Error = string(bytes.Repeat([]byte("x"), 4096)), nil, nil
	tiny := testLogRecord(2)
	tiny.Msg, tiny.Fields, tiny.Error = "tiny", nil, nil
	data, meta := encodeLogs(t, []logdomain.LogRecord{small, huge, tiny}, Options{BlockRawBytes: 512})
	require.Equal(t, 3, meta.BlockCount())
	f := mustReadFooter(t, data)
	blocks := f.AllBlocks()
	require.Greater(t, blocks[1].RawLen, int64(512))
	require.Equal(t, 1, blocks[1].Rows)
	// Every block respects the limit except the single oversize row.
	require.LessOrEqual(t, blocks[0].RawLen, int64(512))
	require.LessOrEqual(t, blocks[2].RawLen, int64(512))
}

func TestOptionsDefaultsAndErrors(t *testing.T) {
	lb := NewLogBuilder(Options{})
	lb.Add(testLogRecord(0))
	_, meta, _ := encodeToBuffer(lb)
	require.NotNil(t, meta)
	require.Len(t, meta.SegmentID, 32)
	require.Greater(t, meta.CreatedUS, int64(0))
	require.Equal(t, int64(1), meta.Rows)
	require.Greater(t, meta.Blocks[0].Raw, int64(0))

	// Explicit options are preserved.
	data, meta := encodeLogs(t, []logdomain.LogRecord{testLogRecord(0)}, Options{
		SegmentID:     "0123456789abcdef0123456789abcdef",
		BucketStartUS: testBucketStart,
		CreatedUS:     testBucketStart + 5,
		ZstdLevel:     1,
		Source:        &Source{Partition: 3, EntryFrom: "100-0", EntryTo: "200-12"},
		BlockRawBytes: 1024,
	})
	require.Equal(t, "0123456789abcdef0123456789abcdef", meta.SegmentID)
	require.Equal(t, testBucketStart+5, meta.CreatedUS)
	require.Equal(t, &Source{Partition: 3, EntryFrom: "100-0", EntryTo: "200-12"}, meta.Source)
	f := mustReadFooter(t, data)
	require.Equal(t, meta, &f.Meta)

	for _, opts := range []Options{
		{BlockRawBytes: -1},
		{BlockRawBytes: 1 << 30},
		{ZstdLevel: 100},
	} {
		b := NewLogBuilder(opts)
		b.Add(testLogRecord(0))
		_, _, err := b.Encode(&segBuffer{})
		require.Error(t, err, "options %+v", opts)
	}
}

func TestCompactedSegmentMetadata(t *testing.T) {
	recs := sortedTestLogs(100)
	data, meta := encodeLogs(t, recs, Options{MergedFrom: []string{"a", "b"}, Source: nil})
	require.Equal(t, []string{"a", "b"}, meta.MergedFrom)
	require.Nil(t, meta.Source)
	f := mustReadFooter(t, data)
	require.Equal(t, meta, &f.Meta)
	require.Equal(t, []string{"a", "b"}, f.Meta.MergedFrom)
}

func TestTokenBloom(t *testing.T) {
	recs := sortedTestLogs(2000)
	data, meta := encodeLogs(t, recs, Options{})
	require.NotNil(t, meta.Blooms.Token)
	require.False(t, meta.Blooms.Token.Saturated)
	require.Greater(t, meta.Blooms.Token.Len, int64(0))

	f := mustReadFooter(t, data)
	// Tokens of msg, error.type and error.message must never produce a false
	// negative.
	for _, text := range []string{
		recs[0].Msg, recs[0].Error.Type, recs[0].Error.Message,
		"create order failed", "java sql sqltimeoutexception query timed out",
	} {
		for _, tok := range textindex.Tokenize(text) {
			require.True(t, f.MayContainAllTokens([][]byte{[]byte(tok)}), "token %q", tok)
		}
	}
	require.False(t, f.MayContainAllTokens([][]byte{[]byte("zzzznotpresenttoken")}))
	require.False(t, f.MayContainAllTokens([][]byte{[]byte("create"), []byte("zzzznotpresenttoken")}))
	require.True(t, f.MayContainAllTokens(nil))
	require.True(t, f.MayContainAllTokens([][]byte{}))
}

func TestTokenBloomSaturated(t *testing.T) {
	old := tokenBloomCapBytes
	tokenBloomCapBytes = 64 // 512 bits: ~51 tokens at 10 bits/key
	defer func() { tokenBloomCapBytes = old }()

	recs := sortedTestLogs(1000)
	data, meta := encodeLogs(t, recs, Options{})
	require.NotNil(t, meta.Blooms.Token)
	require.True(t, meta.Blooms.Token.Saturated)
	require.Zero(t, meta.Blooms.Token.Len)

	f := mustReadFooter(t, data)
	require.True(t, f.IndexResident())
	require.True(t, f.tokenSaturated)
	require.Nil(t, f.tokenIndex())
	// Saturated token Blooms must never be used to prune.
	require.True(t, f.MayContainAllTokens([][]byte{[]byte("zzzznotpresenttoken")}))
	require.Equal(t, KindLog, f.Meta.Kind)
	// The segment stays readable.
	rows, err := ReadLogBlocks(context.Background(), data, f.AllBlocks())
	require.NoError(t, err)
	require.Len(t, rows, 1000)
}

func TestSegmentTraceBloom(t *testing.T) {
	recs := sortedTestLogs(5000)
	data, meta := encodeLogs(t, recs, Options{})
	require.Equal(t, uint32(10), meta.Blooms.Trace.K)
	require.Equal(t, int64(len(recs)), meta.Blooms.Trace.N)

	f := mustReadFooter(t, data)
	for _, r := range recs {
		require.True(t, f.MayContainTrace(r.TraceID), "false negative for %s", r.TraceID)
	}
	// Too short / empty / malformed ids are never pruned.
	require.True(t, f.MayContainTrace(""))
	require.True(t, f.MayContainTrace("abc"))
	require.True(t, f.MayContainTrace("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"))

	// False positive rate should stay near the theoretical 0.1%.
	const probes = 2000
	fp := 0
	for i := 0; i < probes; i++ {
		if f.MayContainTrace(testTraceID(10_000_000 + i)) {
			fp++
		}
	}
	rate := float64(fp) / probes
	require.LessOrEqual(t, rate, 0.01, "trace bloom false positive rate %.4f", rate)
}

func TestBlockTraceBloomPruning(t *testing.T) {
	recs := sortedTestLogs(2000)
	data, meta := encodeLogs(t, recs, Options{BlockRawBytes: 8 << 10})
	require.Greater(t, meta.BlockCount(), 2)
	f := mustReadFooter(t, data)

	// For a trace that exists, the selected blocks must cover the row.
	wanted := recs[1234]
	blocks := f.SelectBlocks(kernel.MustTimeRange(testBucketStart, testBucketStart+1000_000_000), wanted.TraceID)
	var found bool
	for _, b := range blocks {
		rows, err := ReadLogBlocks(context.Background(), data, []BlockRef{b})
		require.NoError(t, err)
		for _, r := range rows {
			if r.ID == wanted.ID {
				found = true
			}
		}
	}
	require.True(t, found, "block bloom pruned away the block holding the trace")

	// No false negatives: every (trace, block) pair with a matching row must be
	// selected.
	all := f.AllBlocks()
	for i, b := range all {
		rows, err := ReadLogBlocks(context.Background(), data, []BlockRef{b})
		require.NoError(t, err)
		for _, r := range rows {
			sel := f.SelectBlocks(kernel.MustTimeRange(r.TsUS, r.TsUS+1), r.TraceID)
			var selected bool
			for _, s := range sel {
				if s.Index == i {
					selected = true
				}
			}
			require.True(t, selected, "row %d in block %d pruned", r.ID, i)
		}
	}
}

func TestMetaJSONMatchesDocKeys(t *testing.T) {
	seg, _ := encodeLogs(t, sortedTestLogs(10), Options{
		Source: &Source{Partition: 3, EntryFrom: "1735689600100-0", EntryTo: "1735689900100-12"},
	})
	data := seg.bytes(t)
	keys := footerMetaKeys(t, data)
	require.ElementsMatch(t, []string{
		"format_version", "kind", "segment_id", "service", "bucket_start_us",
		"created_us", "rows", "raw_bytes", "codec", "tokenizer", "min_ts_us",
		"max_ts_us", "min_recv_us", "max_recv_us", "level_counts", "blocks",
		"blooms", "source",
	}, keys)

	block := footerMetaValue(t, data, func(m map[string]json.RawMessage) json.RawMessage { return m["blocks"] })
	var blocks []map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(block, &blocks))
	require.NotEmpty(t, blocks)
	require.ElementsMatch(t, []string{"off", "len", "raw", "rows", "min_ts_us", "max_ts_us", "level_mask", "instances", "trace_bloom"}, mapKeys(blocks[0]))
	var traceBloom map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(blocks[0]["trace_bloom"], &traceBloom))
	require.ElementsMatch(t, []string{"off", "len", "k", "n"}, mapKeys(traceBloom))

	blooms := footerMetaValue(t, data, func(m map[string]json.RawMessage) json.RawMessage { return m["blooms"] })
	var bloomsMap map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(blooms, &bloomsMap))
	require.ElementsMatch(t, []string{"trace", "token"}, mapKeys(bloomsMap))
	var traceRef map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(bloomsMap["trace"], &traceRef))
	require.ElementsMatch(t, []string{"off", "len", "k", "n"}, mapKeys(traceRef))
	var tokenRef map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(bloomsMap["token"], &tokenRef))
	require.ElementsMatch(t, []string{"off", "len", "k", "n"}, mapKeys(tokenRef))

	// Span segments omit the tokenizer, level_counts and the token Bloom.
	seg, _ = encodeSpans(t, []tracingdomain.Span{testSpan(0)}, Options{})
	spanData := seg.bytes(t)
	keys = footerMetaKeys(t, spanData)
	require.ElementsMatch(t, []string{
		"format_version", "kind", "segment_id", "service", "bucket_start_us",
		"created_us", "rows", "raw_bytes", "codec", "min_ts_us", "max_ts_us",
		"min_recv_us", "max_recv_us", "blocks", "blooms",
	}, keys)
	blooms = footerMetaValue(t, spanData, func(m map[string]json.RawMessage) json.RawMessage { return m["blooms"] })
	bloomsMap = nil
	require.NoError(t, json.Unmarshal(blooms, &bloomsMap))
	require.ElementsMatch(t, []string{"trace"}, mapKeys(bloomsMap))
}

func footerMetaKeys(t *testing.T, data []byte) []string {
	t.Helper()
	footerOff, _, metaLen, _ := footerOffsets(t, data)
	var m map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data[footerOff+4:footerOff+4+metaLen], &m))
	return mapKeys(m)
}

func footerMetaValue(t *testing.T, data []byte, pick func(map[string]json.RawMessage) json.RawMessage) json.RawMessage {
	t.Helper()
	footerOff, _, metaLen, _ := footerOffsets(t, data)
	var m map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data[footerOff+4:footerOff+4+metaLen], &m))
	return pick(m)
}

func mapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func TestEncodedRowsRoundTripAllFieldTypes(t *testing.T) {
	rec := logdomain.LogRecord{
		ID:       kernel.RecordID(testBaseID),
		TsUS:     testBaseTs,
		RecvUS:   testBaseTs + 1,
		Level:    kernel.LevelWarn,
		Service:  testService,
		Instance: "pod-x",
		TraceID:  testTraceID(1),
		SpanID:   testSpanID(1),
		Logger:   "logger",
		Thread:   "thread",
		Caller:   "f.go:1",
		Msg:      "msg",
		Fields: map[string]any{
			"str":    "s",
			"int":    float64(42),
			"neg":    float64(-7),
			"float":  1.5,
			"bool":   true,
			"null":   nil,
			"nested": map[string]any{"a": "b"},
			"array":  []any{float64(1), "two"},
		},
		Error: &logdomain.ErrorInfo{Type: "T", Message: "M", Stack: "S"},
		Flags: kernel.FlagTsSkewed | kernel.FlagTruncated,
	}
	data, _ := encodeLogs(t, []logdomain.LogRecord{rec}, Options{})
	f := mustReadFooter(t, data)
	rows, err := ReadLogBlocks(context.Background(), data, f.AllBlocks())
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, rec.ID, rows[0].ID)
	require.Equal(t, rec.TsUS, rows[0].TsUS)
	require.Equal(t, rec.RecvUS, rows[0].RecvUS)
	require.Equal(t, rec.Level, rows[0].Level)
	require.Equal(t, rec.Flags, rows[0].Flags)
	require.Equal(t, marshalLog(t, rec), marshalLog(t, rows[0]))
}

func TestSpanSegmentWithNoTraceIDs(t *testing.T) {
	// Defensive: spans normally always carry trace ids, but the encoder must
	// cope with rows that do not.
	s := testSpan(0)
	s.TraceID = ""
	s.SpanID = ""
	data, meta := encodeSpans(t, []tracingdomain.Span{s}, Options{})
	require.Equal(t, int64(0), meta.Blooms.Trace.N)
	f := mustReadFooter(t, data)
	require.NotNil(t, f.Meta.Blooms.Trace)
	require.Equal(t, int64(1), f.Meta.Blocks[0].Rows)
	// The empty segment-level trace Bloom reliably says "no trace here".
	require.False(t, f.MayContainTrace(testTraceID(9)))
	require.True(t, f.MayContainTrace(""))
}

// TestBuilderRawBytesCountsEstimated guards the contract the Chunker relies on:
// RawBytes is positive, deterministic and equals meta.RawBytes after Encode.
func TestBuilderRawBytesCountsNDJSON(t *testing.T) {
	recs := []logdomain.LogRecord{testLogRecord(0), testLogRecord(1)}
	recs[1].Msg = "订单创建失败 —— 超时"
	b := NewLogBuilder(Options{})
	for _, r := range recs {
		b.Add(r)
	}
	require.Greater(t, b.RawBytes(), 0)
	_, meta, _ := encodeToBuffer(b)
	require.Equal(t, int64(b.RawBytes()), meta.RawBytes)
}

// TestErrorsDoNotPanicOnNilWriter documents the defensive error paths.
func TestErrorsDoNotPanicOnNilWriter(t *testing.T) {
	b := NewLogBuilder(Options{})
	b.Add(testLogRecord(0))
	_, _, err := b.Encode(nil)
	require.Error(t, err)

	sb := NewSpanBuilder(Options{})
	sb.Add(testSpan(0))
	_, _, err = sb.Encode(nil)
	require.Error(t, err)
	var nilFooter *Footer
	require.True(t, nilFooter.MayContainTrace(testTraceID(1)))
	require.True(t, nilFooter.MayContainAllTokens([][]byte{[]byte("x")}))
	require.Nil(t, nilFooter.AllBlocks())
	require.Nil(t, nilFooter.SelectBlocks(kernel.MustTimeRange(1, 2), ""))
	_, err = ReadFooter(context.Background(), nil)
	require.Error(t, err)
	_, err = ReadLogBlocks(context.Background(), nil, nil)
	require.Error(t, err)
}
