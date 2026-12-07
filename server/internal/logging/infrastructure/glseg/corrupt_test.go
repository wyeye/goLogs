package glseg

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// smallCorruptSegment returns a deterministic multi-block segment and its
// footer for corruption tests. Corruption tests work on the flattened bytes
// because they rewrite individual fields; the segment stays small on purpose.
func smallCorruptSegment(t *testing.T) ([]byte, *Footer) {
	t.Helper()
	seg, _, meta := smallLogSegment(t, 200)
	require.Greater(t, meta.BlockCount(), 2)
	flat := seg.bytes(t)
	return flat, mustReadFooter(t, seg)
}

func TestCorruptBlockFrameDetected(t *testing.T) {
	data, f := smallCorruptSegment(t)
	block := f.AllBlocks()[0]
	// Flip a byte inside the compressed frame (header is 16 bytes).
	corrupt := cloneBytes(data)
	corrupt[block.Offset+BlockHeaderSize+3] ^= 0xff
	_, err := ReadLogBlocks(context.Background(), NewBytesReader(corrupt), []BlockRef{block})
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestCorruptBlockHeaderDetected(t *testing.T) {
	data, f := smallCorruptSegment(t)
	block := f.AllBlocks()[1]
	corrupt := cloneBytes(data)
	// raw_len in the block header disagrees with the footer.
	binary.LittleEndian.PutUint32(corrupt[block.Offset:block.Offset+4], uint32(block.RawLen+1))
	_, err := ReadLogBlocks(context.Background(), NewBytesReader(corrupt), []BlockRef{block})
	require.ErrorIs(t, err, ErrCorrupt)

	// Row count in the block header disagrees with the footer.
	corrupt = cloneBytes(data)
	binary.LittleEndian.PutUint32(corrupt[block.Offset+8:block.Offset+12], uint32(block.Rows+1))
	_, err = ReadLogBlocks(context.Background(), NewBytesReader(corrupt), []BlockRef{block})
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestCorruptFooterCRCDetected(t *testing.T) {
	data, _ := smallCorruptSegment(t)
	footerOff, footerLen, metaLen, _ := footerOffsets(t, data)
	require.Greater(t, metaLen, 10)

	corrupt := cloneBytes(data)
	corrupt[footerOff+4+5] ^= 0xff // inside meta JSON
	_, err := ReadFooter(context.Background(), NewBytesReader(corrupt))
	require.ErrorIs(t, err, ErrCorrupt)
	require.Greater(t, footerLen, 4)
}

func TestCorruptTrailerCRCDetected(t *testing.T) {
	data, _ := smallCorruptSegment(t)
	corrupt := cloneBytes(data)
	corrupt[len(corrupt)-12] ^= 0xff // footer_crc field
	_, err := ReadFooter(context.Background(), NewBytesReader(corrupt))
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestTruncatedSegment(t *testing.T) {
	data, _ := smallCorruptSegment(t)
	for _, size := range []int{0, 1, 15, 31, 32, 40, len(data) / 2, len(data) - 1} {
		truncated := data[:size]
		_, err := ReadFooter(context.Background(), NewBytesReader(truncated))
		require.Error(t, err, "size %d", size)
		if len(truncated) >= 32 {
			// Footer reads must fail cleanly, never panic.
			require.NotErrorIs(t, err, ErrUnsupportedVersion)
		}
	}
}

func TestWrongMagic(t *testing.T) {
	data, _ := smallCorruptSegment(t)

	header := cloneBytes(data)
	copy(header[0:4], "XLSC")
	_, err := ReadFooter(context.Background(), NewBytesReader(header))
	require.ErrorIs(t, err, ErrNotGlseg)

	trailer := cloneBytes(data)
	copy(trailer[len(trailer)-4:], "XXXX")
	_, err = ReadFooter(context.Background(), NewBytesReader(trailer))
	require.ErrorIs(t, err, ErrNotGlseg)
}

func TestUnsupportedVersions(t *testing.T) {
	data, _ := smallCorruptSegment(t)

	trailer := cloneBytes(data)
	binary.LittleEndian.PutUint16(trailer[len(trailer)-8:], FormatVersion+1)
	_, err := ReadFooter(context.Background(), NewBytesReader(trailer))
	require.ErrorIs(t, err, ErrUnsupportedVersion)

	metaPatched := tamperMeta(t, data, func(m *Meta) { m.FormatVersion = FormatVersion + 1 })
	_, err = ReadFooter(context.Background(), NewBytesReader(metaPatched))
	require.ErrorIs(t, err, ErrUnsupportedVersion)
}

func TestTamperedMetaRejected(t *testing.T) {
	data, _ := smallCorruptSegment(t)
	cases := map[string]func(*Meta){
		"block off beyond footer": func(m *Meta) { m.Blocks[0].Off = int64(len(data)) },
		"block len huge":          func(m *Meta) { m.Blocks[0].Len = 1 << 30 },
		"block raw zero":          func(m *Meta) { m.Blocks[0].Raw = 0 },
		"block rows zero":         func(m *Meta) { m.Blocks[0].Rows = 0 },
		"block inverted time": func(m *Meta) {
			m.Blocks[0].MinTsUS, m.Blocks[0].MaxTsUS = m.Blocks[0].MaxTsUS, m.Blocks[0].MinTsUS
		},
		"block overlapping time": func(m *Meta) {
			m.Blocks[1].MinTsUS = m.Blocks[0].MinTsUS
		},
		"meta rows mismatch": func(m *Meta) { m.Rows++ },
		"trace bloom out of area": func(m *Meta) {
			m.Blooms.Trace.Off = 1 << 20
		},
		"trace bloom len beyond area": func(m *Meta) {
			m.Blooms.Trace.Len = 1 << 20
		},
		"token bloom out of area": func(m *Meta) {
			m.Blooms.Token.Off = 1 << 20
		},
		"block bloom out of area": func(m *Meta) {
			m.Blocks[0].TraceBloom.Off = 1 << 20
		},
		"bad bloom k": func(m *Meta) {
			m.Blooms.Trace.K = 0
		},
		"unknown kind":  func(m *Meta) { m.Kind = "metrics" },
		"bad codec":     func(m *Meta) { m.Codec = "snappy" },
		"no blocks":     func(m *Meta) { m.Blocks = nil },
		"raw bytes lie": func(m *Meta) { m.RawBytes = -1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			patched := tamperMeta(t, data, mutate)
			_, err := ReadFooter(context.Background(), NewBytesReader(patched))
			require.Error(t, err)
			require.True(t, errors.Is(err, ErrCorrupt) || errors.Is(err, ErrUnsupportedVersion),
				"unexpected error: %v", err)
		})
	}
}

func TestBadMetaLength(t *testing.T) {
	data, _ := smallCorruptSegment(t)
	footerOff, _, metaLen, bloomArea := footerOffsets(t, data)

	rewrite := func(metaLenValue uint32) []byte {
		// Rebuild the footer with a rewritten meta_len but a valid CRC.
		footer := make([]byte, 0, 4+metaLen+len(bloomArea))
		var buf [4]byte
		binary.LittleEndian.PutUint32(buf[:], metaLenValue)
		footer = append(footer, buf[:]...)
		footer = append(footer, data[footerOff+4:footerOff+4+metaLen]...)
		footer = append(footer, bloomArea...)
		out := make([]byte, 0, footerOff+len(footer)+TrailerSize)
		out = append(out, data[:footerOff]...)
		out = append(out, footer...)
		var trailer [TrailerSize]byte
		binary.LittleEndian.PutUint32(trailer[0:4], uint32(len(footer)))
		binary.LittleEndian.PutUint32(trailer[4:8], crc32c(footer))
		binary.LittleEndian.PutUint16(trailer[8:10], FormatVersion)
		copy(trailer[12:16], Magic)
		out = append(out, trailer[:]...)
		return out
	}

	for _, v := range []uint32{0, uint32(metaLen + 1), 1 << 30} {
		_, err := ReadFooter(context.Background(), NewBytesReader(rewrite(v)))
		require.ErrorIs(t, err, ErrCorrupt)
	}
}

func TestGarbageNeverPanics(t *testing.T) {
	rnd := rand.New(rand.NewSource(42))
	sizes := []int{0, 1, 2, 15, 16, 31, 32, 33, 64, 100, 255, 1024, 4096, 5000}
	for _, size := range sizes {
		for trial := 0; trial < 8; trial++ {
			buf := make([]byte, size)
			for i := range buf {
				buf[i] = byte(rnd.Intn(256))
			}
			// A random glseg magic is unlikely; force it sometimes so the
			// parser takes the deeper paths.
			if trial%2 == 1 && size >= TrailerSize {
				copy(buf[size-TrailerSize+12:], Magic)
			}
			f, err := ReadFooter(context.Background(), NewBytesReader(buf))
			if err != nil {
				require.Error(t, err)
				continue
			}
			// Even a "valid" random footer must not panic on further use.
			_ = f.Meta
			_ = f.AllBlocks()
			_ = f.SelectBlocks(kernel.MustTimeRange(1, 2), "0123456789abcdef0123456789abcdef")
			_ = f.MayContainTrace("0123456789abcdef0123456789abcdef")
			_ = f.MayContainAllTokens([][]byte{[]byte("x")})
			_, _ = ReadLogBlocks(context.Background(), NewBytesReader(buf), f.AllBlocks())
		}
	}
}

// stubRangeReader reports a large size but only serves the tail read, so a test
// can exercise trailer limits without allocating a huge object.
type stubRangeReader struct {
	size int64
	tail []byte
}

func (s *stubRangeReader) Size() int64 { return s.size }

func (s *stubRangeReader) ReadRange(_ context.Context, off, length int64) ([]byte, error) {
	if off == s.size-int64(len(s.tail)) && length == int64(len(s.tail)) {
		return s.tail, nil
	}
	return nil, fmt.Errorf("stub: unexpected range [%d,%d)", off, off+length)
}

// TestFooterLengthIsBoundedBeforeAllocation: a hostile trailer must not make the
// reader allocate or range-read up to 4 GiB of footer.
func TestFooterLengthIsBoundedBeforeAllocation(t *testing.T) {
	size := int64(maxFooterLen) * 2
	tail := make([]byte, TailReadBytes)
	var trailer [TrailerSize]byte
	binary.LittleEndian.PutUint32(trailer[0:4], uint32(maxFooterLen+1))
	binary.LittleEndian.PutUint16(trailer[8:10], FormatVersion)
	copy(trailer[12:16], Magic)
	copy(tail[len(tail)-TrailerSize:], trailer[:])

	_, err := ReadFooter(context.Background(), &stubRangeReader{size: size, tail: tail})
	require.ErrorIs(t, err, ErrCorrupt)
	require.Contains(t, err.Error(), "footer length")
}

// TestSmallSegmentHeaderVersionIsValidated: when the whole object fits into the
// speculative tail read, the header is still validated (not only its magic).
func TestSmallSegmentHeaderVersionIsValidated(t *testing.T) {
	data, _ := smallCorruptSegment(t)
	require.LessOrEqual(t, int64(len(data)), TailReadBytes, "this test needs a tail-resident segment")

	patched := cloneBytes(data)
	binary.LittleEndian.PutUint16(patched[4:6], FormatVersion+1)
	_, err := ReadFooter(context.Background(), NewBytesReader(patched))
	require.ErrorIs(t, err, ErrUnsupportedVersion)

	patched = cloneBytes(data)
	copy(patched[0:4], "XLSC")
	_, err = ReadFooter(context.Background(), NewBytesReader(patched))
	require.ErrorIs(t, err, ErrNotGlseg)
}

// TestBlockOffsetOverflowIsCorrupt: an offset near MaxInt64 must be rejected by
// a subtraction-based bounds check, not overflow into a passing comparison.
func TestBlockOffsetOverflowIsCorrupt(t *testing.T) {
	data, _ := smallCorruptSegment(t)
	for _, off := range []int64{-1, math.MaxInt64 - 8, math.MaxInt64} {
		patched := tamperMeta(t, data, func(m *Meta) { m.Blocks[0].Off = off })
		_, err := ReadFooter(context.Background(), NewBytesReader(patched))
		require.ErrorIs(t, err, ErrCorrupt, "off=%d", off)
	}

	// Hand-built BlockRefs (callers other than ReadFooter) are validated too.
	seg, _ := smallCorruptSegment(t)
	_, err := ReadLogBlocks(context.Background(), NewBytesReader(seg), []BlockRef{
		{Index: 0, Offset: math.MaxInt64 - 8, CompLen: 100, RawLen: 100, Rows: 1},
	})
	require.ErrorIs(t, err, ErrCorrupt)
}
