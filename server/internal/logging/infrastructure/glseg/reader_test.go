package glseg

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// smallLogSegment builds a deterministic multi-block log segment.
func smallLogSegment(t *testing.T, n int) (*segBuffer, []logdomain.LogRecord, *Meta) {
	t.Helper()
	recs := sortedTestLogs(n)
	data, meta := encodeLogs(t, recs, Options{BlockRawBytes: 2 << 10})
	require.Greater(t, meta.BlockCount(), 2)
	return data, recs, meta
}

func TestSelectBlocksTimePruningExactness(t *testing.T) {
	data, recs, _ := smallLogSegment(t, 500)
	f := mustReadFooter(t, data)
	all := f.AllBlocks()

	firstTs := recs[0].TsUS
	lastTs := recs[len(recs)-1].TsUS
	ranges := []kernel.TimeRange{
		kernel.MustTimeRange(firstTs, firstTs+1),
		kernel.MustTimeRange(firstTs, firstTs+5000),
		kernel.MustTimeRange(firstTs+12345, firstTs+12346),
		kernel.MustTimeRange(firstTs+100, lastTs),
		kernel.MustTimeRange(firstTs, lastTs+1),
		kernel.MustTimeRange(firstTs-1_000_000, firstTs-1), // entirely before
		kernel.MustTimeRange(lastTs+1, lastTs+1_000_000),   // entirely after
	}

	for _, tr := range ranges {
		got := f.SelectBlocks(tr, "")
		wantIdx := make(map[int]bool)
		for _, b := range all {
			if tr.Overlaps(b.MinTsUS, b.MaxTsUS) {
				wantIdx[b.Index] = true
			}
		}
		require.Len(t, got, len(wantIdx), "range [%d,%d)", tr.FromUS(), tr.ToUS())
		seen := make(map[int]bool)
		var prevEnd, prevMax int64
		for i, b := range got {
			require.True(t, wantIdx[b.Index], "unexpected block %d", b.Index)
			require.False(t, seen[b.Index], "duplicate block %d", b.Index)
			seen[b.Index] = true
			if i > 0 {
				require.GreaterOrEqual(t, b.Offset, prevEnd, "blocks must stay ordered")
				require.GreaterOrEqual(t, b.MinTsUS, prevMax, "blocks must be time ordered")
			}
			prevEnd = b.Offset + BlockHeaderSize + b.CompLen
			prevMax = b.MaxTsUS
		}

		// No false negatives: every row inside tr must be readable from the
		// selected blocks (blocks may also contain out-of-range rows).
		rows, err := ReadLogBlocks(context.Background(), data, got)
		require.NoError(t, err)
		decoded := make(map[kernel.RecordID]struct{}, len(rows))
		for _, r := range rows {
			decoded[r.ID] = struct{}{}
		}
		for _, r := range recs {
			if tr.Contains(r.TsUS) {
				_, ok := decoded[r.ID]
				require.True(t, ok, "row %s at ts %d missing from selected blocks", r.ID, r.TsUS)
			}
		}
	}
}

func TestSelectBlocksTracePruningNoFalseNegatives(t *testing.T) {
	data, recs, _ := smallLogSegment(t, 800)
	f := mustReadFooter(t, data)
	tr := kernel.MustTimeRange(testBucketStart, testBucketStart+1_000_000_000_000)

	// Every (row, block) pair must survive the trace filter.
	for _, b := range f.AllBlocks() {
		rows, err := ReadLogBlocks(context.Background(), data, []BlockRef{b})
		require.NoError(t, err)
		for _, r := range rows {
			got := f.SelectBlocks(kernel.MustTimeRange(r.TsUS, r.TsUS+1), r.TraceID)
			var selected bool
			for _, sel := range got {
				if sel.Index == b.Index {
					selected = true
				}
			}
			require.True(t, selected, "trace %s in block %d was pruned", r.TraceID, b.Index)
		}
	}

	// Present traces always pass the segment bloom.
	for _, r := range recs {
		require.True(t, f.MayContainTrace(r.TraceID))
	}

	// Absent traces must prune most blocks (block bloom ~1% false positives).
	totalSelected, totalBlocks := 0, 0
	for i := 0; i < 100; i++ {
		blocks := f.SelectBlocks(tr, testTraceID(9_000_000+i))
		totalSelected += len(blocks)
		totalBlocks += len(f.AllBlocks())
	}
	require.Less(t, totalSelected, totalBlocks/4, "block trace bloom does not prune")
}

func TestReadBlocksCoalescesRangeReads(t *testing.T) {
	data, recs, meta := smallLogSegment(t, 500)
	require.Greater(t, meta.BlockCount(), 4)
	cr := newCountingReader(data)

	f, err := ReadFooter(context.Background(), cr)
	require.NoError(t, err)
	require.Equal(t, int64(1), cr.calls.Load(), "footer fits in one tail read")

	cr.reset()
	rows, err := ReadLogBlocks(context.Background(), cr, f.AllBlocks())
	require.NoError(t, err)
	require.Len(t, rows, len(recs))
	require.Equal(t, int64(1), cr.calls.Load(), "adjacent blocks are coalesced into one read")

	cr.reset()
	blocks := f.AllBlocks()
	_, err = ReadLogBlocks(context.Background(), cr, []BlockRef{blocks[0]})
	require.NoError(t, err)
	require.Equal(t, int64(1), cr.calls.Load())

	cr.reset()
	_, err = ReadLogBlocks(context.Background(), cr, []BlockRef{blocks[0], blocks[len(blocks)-1]}, WithCoalesceGap(0))
	require.NoError(t, err)
	require.Equal(t, int64(2), cr.calls.Load(), "distant blocks are read separately")

	// Empty block list performs no read at all.
	cr.reset()
	rows, err = ReadLogBlocks(context.Background(), cr, nil)
	require.NoError(t, err)
	require.Empty(t, rows)
	require.Zero(t, cr.calls.Load())
}

func TestFooterTailReadFallback(t *testing.T) {
	data, _, _ := smallLogSegment(t, 500)
	flat := data.bytes(t)
	_, _, metaLen, bloomArea := footerOffsets(t, flat)
	require.Greater(t, metaLen+len(bloomArea), 4096)

	oldTail := TailReadBytes
	defer func() { TailReadBytes = oldTail }()

	TailReadBytes = 4096
	cr := newCountingReader(data)
	f, err := ReadFooter(context.Background(), cr)
	require.NoError(t, err)
	require.Equal(t, int64(3), cr.calls.Load(),
		"tail read + footer read + the 16-byte header read of R1-028")
	require.Equal(t, data.Size(), f.Size())
	require.Equal(t, KindLog, f.Meta.Kind)

	// A smaller tail read than the object still verifies the header, but the
	// footer path stays one read when the footer fits in the tail.
	TailReadBytes = int64(len(flat)) - 1
	cr = newCountingReader(data)
	_, err = ReadFooter(context.Background(), cr)
	require.NoError(t, err)
	require.Equal(t, int64(2), cr.calls.Load(), "tail read + header read")

	TailReadBytes = oldTail
	cr = newCountingReader(data)
	_, err = ReadFooter(context.Background(), cr)
	require.NoError(t, err)
	require.Equal(t, int64(1), cr.calls.Load())
}

func TestSpanFooterAndRead(t *testing.T) {
	const n = 400
	spans := sortedTestSpans(n)
	data, meta := encodeSpans(t, spans, Options{BlockRawBytes: 2 << 10})
	require.Greater(t, meta.BlockCount(), 2)
	f := mustReadFooter(t, data)
	got, err := ReadSpanBlocks(context.Background(), data, f.AllBlocks())
	require.NoError(t, err)
	require.Len(t, got, n)
	for i := range got {
		require.Equal(t, spans[i].SpanID, got[i].SpanID)
		require.Equal(t, spans[i].StartUS, got[i].StartUS)
	}
	// Time pruning on span segments uses start_us.
	tr := kernel.MustTimeRange(spans[n/2].StartUS, spans[n/2].StartUS+1)
	blocks := f.SelectBlocks(tr, "")
	require.NotEmpty(t, blocks)
	rows, err := ReadSpanBlocks(context.Background(), data, blocks)
	require.NoError(t, err)
	var found bool
	for _, s := range rows {
		if s.SpanID == spans[n/2].SpanID {
			found = true
		}
	}
	require.True(t, found, "span at the requested instant must be readable")
}

func TestTokenBloomSegmentPruning(t *testing.T) {
	data, recs, meta := smallLogSegment(t, 300)
	f := mustReadFooter(t, data)
	require.NotNil(t, meta.Blooms.Token)
	for _, r := range recs {
		for _, text := range []string{r.Msg, r.Error.Type, r.Error.Message} {
			for _, tok := range textindex.Tokenize(text) {
				require.True(t, f.MayContainAllTokens([][]byte{[]byte(tok)}), "token %q", tok)
			}
		}
	}
	require.False(t, f.MayContainAllTokens([][]byte{[]byte("zzzznotpresenttoken")}))
}

func TestFooterTimeAndTraceDefaults(t *testing.T) {
	data, _, _ := smallLogSegment(t, 50)
	var nilFooter *Footer
	require.True(t, nilFooter.MayContainTrace(testTraceID(1)))
	require.True(t, nilFooter.MayContainAllTokens([][]byte{[]byte("x")}))
	require.Nil(t, nilFooter.AllBlocks())
	require.Nil(t, nilFooter.SelectBlocks(kernel.MustTimeRange(1, 2), ""))

	f := mustReadFooter(t, data)
	require.True(t, f.MayContainTrace("not-a-trace-id"))
	require.True(t, f.MayContainAllTokens(nil))
	require.NotNil(t, f.AllBlocks())
}

func TestFooterSizeMatchesObject(t *testing.T) {
	data, _, _ := smallLogSegment(t, 20)
	f := mustReadFooter(t, data)
	require.Equal(t, data.Size(), f.Size())
}

// TestReadBlocksFromCoalescedGroups exercises the range coalescing on a bigger
// segment without any single large range read (see COMMON §2b).
func TestReadBlocksFromCoalescedGroups(t *testing.T) {
	recs := sortedTestLogs(4000)
	data, meta := encodeLogs(t, recs, Options{BlockRawBytes: 16 << 10})
	require.Greater(t, meta.BlockCount(), 8)
	f := mustReadFooter(t, data)

	groups := groupBlocks(f.AllBlocks())
	require.Greater(t, len(groups), 1)
	var idx int
	for _, rows := range readLogsGrouped(t, data, f.AllBlocks()) {
		for i := range rows {
			require.Equal(t, recs[idx].ID, rows[i].ID, "row %d", idx)
			idx++
		}
	}
	require.Equal(t, len(recs), idx)

	// Same result when every block is read on its own; rows are compared per
	// block so no large row slice is ever allocated.
	idx = 0
	for _, b := range f.AllBlocks() {
		rows, err := ReadLogBlocks(context.Background(), data, []BlockRef{b})
		require.NoError(t, err)
		require.Len(t, rows, b.Rows)
		for i := range rows {
			require.Equal(t, recs[idx].ID, rows[i].ID, "row %d", idx)
			idx++
		}
	}
	require.Equal(t, len(recs), idx)
}

// HI-09: a parsed Footer must not retain the speculative 256 KiB tail read. The
// Bloom bit arrays are copied right-sized, so a cached footer pins only the
// memory MemoryBytes accounts for.
func TestFooterBloomsDoNotPinTheTailRead(t *testing.T) {
	data, _, _ := smallLogSegment(t, 500)
	f := mustReadFooter(t, data)
	require.NotNil(t, f.traceBloom)
	require.Equal(t, f.traceBloom.Len(), cap(f.traceBloom.Bytes()),
		"the trace Bloom bit array must be a right-sized copy")
	for i, bl := range f.blockBlooms() {
		if bl == nil {
			continue
		}
		require.Equal(t, bl.Len(), cap(bl.Bytes()), "block %d Bloom pins extra bytes", i)
	}
	if tok := f.tokenIndex(); tok != nil {
		require.Greater(t, tok.Len(), 0, "the token index must be parsed")
	}
	// The whole footer memory estimate must stay far below the speculative tail
	// read size; with the bug every cached footer pinned at least 256 KiB.
	require.Less(t, f.MemoryBytes(), defaultTailReadBytes/2)
}
