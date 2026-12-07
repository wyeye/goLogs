package glseg

import (
	"context"
	"encoding/binary"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestFooterRejectsOversizedBlock is the R1-020 regression test: a footer (from a
// hostile writer or a corrupted object) may not declare a block the reader would
// have to allocate more than MaxBlockRawBytes / MaxBlockCompBytes for. Before the
// fix the absolute limits were 256 MiB and such a footer was accepted, so one
// block read allocated up to 256 MiB (× 32 concurrent reads per query).
func TestFooterRejectsOversizedBlock(t *testing.T) {
	data, _ := smallCorruptSegment(t)
	cases := map[string]func(*Meta){
		"raw 256 MiB": func(m *Meta) { m.Blocks[0].Raw = 1 << 28 },
		"raw above limit": func(m *Meta) {
			m.Blocks[0].Raw = MaxBlockRawBytes + 1
			m.RawBytes = m.Blocks[0].Raw // keep the sum consistent, the per-block cap must fire first
		},
		"comp above limit":  func(m *Meta) { m.Blocks[0].Len = MaxBlockCompBytes + 1 },
		"rows above limit":  func(m *Meta) { m.Blocks[0].Rows = MaxBlockRows + 1 },
		"raw negative":      func(m *Meta) { m.Blocks[0].Raw = -1 },
		"comp zero for raw": func(m *Meta) { m.Blocks[0].Len = 0 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			patched := tamperMeta(t, data, mutate)
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			_, err := ReadFooter(context.Background(), NewBytesReader(patched))
			runtime.ReadMemStats(&after)
			require.ErrorIs(t, err, ErrCorrupt)
			// The rejection must happen before the huge allocation: allow the
			// footer parse itself plus test noise, not hundreds of MiB.
			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(8<<20),
				"ReadFooter must reject the block before allocating its raw length")
		})
	}
}

// tamperBigRawBlock returns a segment whose first block declares raw bytes of raw
// len *consistently*: the footer metadata and the on-disk BlockHeader agree, so
// only a reader limit can reject it (a writer or a corrupted object can produce
// exactly this). The compressed frame stays tiny.
func tamperBigRawBlock(t *testing.T, data []byte, raw int64) ([]byte, BlockRef) {
	t.Helper()
	f := mustReadFooter(t, NewBytesReader(data))
	block := f.AllBlocks()[0]
	patched := tamperMeta(t, data, func(m *Meta) {
		m.RawBytes += raw - m.Blocks[0].Raw
		m.Blocks[0].Raw = raw
	})
	binary.LittleEndian.PutUint32(patched[block.Offset:block.Offset+4], uint32(raw))
	return patched, block
}

// TestOversizedBlockRawIsRejectedBeforeAllocating is the allocation half of the
// R1-020 regression test: a consistent 128 MiB raw declaration must be rejected
// without allocating the claimed buffer. Before the fix ReadFooter accepted it and
// ReadLogBlocks allocated make([]byte, 0, 128 MiB) before noticing the corrupted
// frame.
func TestOversizedBlockRawIsRejectedBeforeAllocating(t *testing.T) {
	data, _ := smallCorruptSegment(t)
	patched, _ := tamperBigRawBlock(t, data, 128<<20)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f, err := ReadFooter(context.Background(), NewBytesReader(patched))
	if err == nil {
		// Old behaviour: the footer is accepted, the block read allocates first.
		_, blockErr := ReadLogBlocks(context.Background(), NewBytesReader(patched), f.AllBlocks())
		require.Error(t, blockErr)
		require.ErrorIs(t, blockErr, ErrCorrupt)
	}
	runtime.ReadMemStats(&after)
	require.ErrorIs(t, err, ErrCorrupt, "the footer must reject the oversized block")
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(8<<20),
		"the reader must reject the block before allocating its raw length")
}

// TestReadBlocksRejectsOversizedBlockRef covers the same limit on the block read
// path, where the BlockRef comes from a caller (or a footer parsed elsewhere)
// rather than from parseBlockTable.
func TestReadBlocksRejectsOversizedBlockRef(t *testing.T) {
	data, f := smallCorruptSegment(t)
	valid := f.AllBlocks()[0]
	cases := map[string]BlockRef{
		"raw 256 MiB":     {Index: 0, Offset: valid.Offset, CompLen: valid.CompLen, RawLen: 1 << 28, Rows: 1},
		"raw above limit": {Index: 0, Offset: valid.Offset, CompLen: valid.CompLen, RawLen: MaxBlockRawBytes + 1, Rows: 1},
		"comp above limit": {
			Index: 0, Offset: valid.Offset, CompLen: MaxBlockCompBytes + 1, RawLen: 1024, Rows: 1,
		},
		"rows above limit": {Index: 0, Offset: valid.Offset, CompLen: valid.CompLen, RawLen: 1024, Rows: int(MaxBlockRows) + 1},
		"raw zero":         {Index: 0, Offset: valid.Offset, CompLen: valid.CompLen, RawLen: 0, Rows: 1},
	}
	for name, ref := range cases {
		t.Run(name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			_, err := ReadLogBlocks(context.Background(), NewBytesReader(data), []BlockRef{ref})
			runtime.ReadMemStats(&after)
			require.ErrorIs(t, err, ErrCorrupt)
			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(8<<20))
		})
	}
}

// TestFooterVerifiesHeaderMagicOfLargeObjects is the R1-028 regression test: an
// object larger than the speculative tail read used to be accepted on the
// strength of its trailer alone. Before the fix ReadFooter never looked at the
// header of such an object.
func TestFooterVerifiesHeaderMagicOfLargeObjects(t *testing.T) {
	data, _, _ := smallLogSegment(t, 200)
	flat := data.bytes(t)
	require.Greater(t, len(flat), 4096, "the fixture must be larger than the reduced tail read")

	oldTail := TailReadBytes
	t.Cleanup(func() { TailReadBytes = oldTail })
	// Force the "header is outside the tail read" path.
	TailReadBytes = 4096

	// Control: the untouched segment is accepted.
	_, err := ReadFooter(context.Background(), NewBytesReader(flat))
	require.NoError(t, err)

	badMagic := cloneBytes(flat)
	copy(badMagic[0:4], "XXXX")
	_, err = ReadFooter(context.Background(), NewBytesReader(badMagic))
	require.ErrorIs(t, err, ErrNotGlseg, "a bad header magic must reject the object")

	badVersion := cloneBytes(flat)
	binary.LittleEndian.PutUint16(badVersion[4:6], FormatVersion+1)
	_, err = ReadFooter(context.Background(), NewBytesReader(badVersion))
	require.ErrorIs(t, err, ErrUnsupportedVersion, "an unknown header version must be rejected")

	// A garbage object with a valid trailer (magic + CRC) must not pass either.
	garbage := make([]byte, 8192)
	for i := range garbage {
		garbage[i] = byte(i * 7)
	}
	copy(garbage[len(garbage)-TrailerSize+12:], Magic)
	_, err = ReadFooter(context.Background(), NewBytesReader(garbage))
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrCorrupt) // it fails on the header, before parsing anything
}

// TestWriterSplitsBlocksAtMaxBlockRows pins item 7: the reader rejects a block
// declaring more than MaxBlockRows rows, so the writer must split a block by row
// count as well as by raw bytes. maxBlockRows is lowered for the test so it does
// not build a 2^20-row segment.
func TestWriterSplitsBlocksAtMaxBlockRows(t *testing.T) {
	old := maxBlockRows
	maxBlockRows = 3
	t.Cleanup(func() { maxBlockRows = old })

	recs := sortedTestLogs(10)
	seg, meta := encodeLogs(t, recs, Options{BlockRawBytes: 1 << 20})
	require.Equal(t, int64(10), meta.Rows)
	require.Greater(t, meta.BlockCount(), 1, "10 rows with a 3-row limit need several blocks")
	var rows int64
	for i, b := range meta.Blocks {
		require.LessOrEqual(t, b.Rows, maxBlockRows, "block %d exceeds the writer row limit", i)
		rows += b.Rows
	}
	require.Equal(t, int64(10), rows)

	f := mustReadFooter(t, seg)
	got, err := ReadLogBlocks(context.Background(), seg, f.AllBlocks())
	require.NoError(t, err)
	require.Len(t, got, 10)
}
