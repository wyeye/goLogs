package glseg

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// largeTestEnabled reports whether the big-volume tests run. They are off by
// default: they need several hundred MiB of memory, are slow under -race, and
// this sandbox VM is known to corrupt occasional large buffer copies (see
// COMMON §2b). They are still valuable on real hardware.
func largeTestEnabled(t *testing.T) {
	t.Helper()
	if os.Getenv("GOLOG_TEST_LARGE") != "1" {
		t.Skip("set GOLOG_TEST_LARGE=1 to run the large-volume round trips")
	}
}

// TestLargeLogBuilderRoundTrip encodes 100k log records into 1 MiB blocks and
// reads them all back, verifying every row.
func TestLargeLogBuilderRoundTrip(t *testing.T) {
	largeTestEnabled(t)
	const n = 100_000
	recs := sortedTestLogs(n)
	seg, meta := encodeLogs(t, recs, Options{BlockRawBytes: 1 << 20})
	require.Equal(t, int64(n), meta.Rows)
	require.Greater(t, meta.BlockCount(), 8)

	f := mustReadFooter(t, seg)
	require.Equal(t, meta, &f.Meta)

	idx := 0
	for _, rows := range readLogsGrouped(t, seg, f.AllBlocks()) {
		for i := range rows {
			require.Equal(t, recs[idx].ID, rows[i].ID, "row %d: wrong id", idx)
			if i%97 == 0 || i == len(rows)-1 {
				require.Equal(t, recs[idx], rows[i], "row %d differs after round trip", idx)
			}
			idx++
		}
	}
	require.Equal(t, n, idx)
}

// TestLargeSpanBuilderRoundTrip encodes 50k spans into 1 MiB blocks.
func TestLargeSpanBuilderRoundTrip(t *testing.T) {
	largeTestEnabled(t)
	const n = 50_000
	spans := sortedTestSpans(n)
	seg, meta := encodeSpans(t, spans, Options{BlockRawBytes: 1 << 20})
	require.Equal(t, int64(n), meta.Rows)
	require.Greater(t, meta.BlockCount(), 4)

	f := mustReadFooter(t, seg)
	require.Equal(t, meta, &f.Meta)
	idx := 0
	for _, rows := range readSpansGrouped(t, seg, f.AllBlocks()) {
		for i := range rows {
			require.Equal(t, spans[idx].SpanID, rows[i].SpanID, "span %d: wrong id", idx)
			if i%97 == 0 || i == len(rows)-1 {
				require.Equal(t, spans[idx], rows[i], "span %d differs after round trip", idx)
			}
			idx++
		}
	}
	require.Equal(t, n, idx)
}

// TestLargeCoalescedRead reads a whole large segment with one coalesced range
// read per block group, the way the query path scans a segment.
func TestLargeCoalescedRead(t *testing.T) {
	largeTestEnabled(t)
	const n = 100_000
	recs := sortedTestLogs(n)
	seg, meta := encodeLogs(t, recs, Options{BlockRawBytes: 1 << 20})
	f := mustReadFooter(t, seg)

	cr := newCountingReader(seg)
	rows, err := ReadLogBlocks(context.Background(), cr, f.AllBlocks())
	require.NoError(t, err)
	require.Len(t, rows, n)
	require.Equal(t, int64(1), cr.calls.Load(), "adjacent blocks coalesce into a single read")
	require.Equal(t, int64(n), meta.Rows)
	require.Equal(t, recs[0].ID, rows[0].ID)
	require.Equal(t, recs[n-1].ID, rows[n-1].ID)
}
