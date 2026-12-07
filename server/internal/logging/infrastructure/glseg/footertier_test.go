package glseg

import (
	"context"
	"errors"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// tierLoader is a test double of the lazy index-tier loader: it serves the Bloom
// bytes out of the whole object image, counting the ranged reads it performs and
// optionally failing them.
type tierLoader struct {
	data  []byte
	gets  int
	off   int64
	bytes int64
	fail  error
}

func (l *tierLoader) bloomAt(off, length int64) ([]byte, error) {
	l.gets++
	l.off, l.bytes = off, length
	if l.fail != nil {
		return nil, l.fail
	}
	if off < 0 || length <= 0 || off+length > int64(len(l.data)) {
		return nil, errors.New("tierLoader: out of range")
	}
	out := make([]byte, length)
	copy(out, l.data[off:off+length])
	return out, nil
}

// tierFooterLoader implements BloomLoader for one footer.
type tierFooterLoader struct {
	loader *tierLoader
	footer *Footer
	fail   error
}

func (t *tierFooterLoader) LoadTokenIndex(ctx context.Context) (*TokenIndex, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if t.fail != nil {
		return nil, t.fail
	}
	ref := t.footer.TokenBloomRef()
	if ref == nil || ref.Len <= 0 {
		return nil, nil
	}
	off, _ := t.footer.BloomArea()
	bits, err := t.loader.bloomAt(off+ref.Off, ref.Len)
	if err != nil {
		return nil, err
	}
	return ParseTokenIndex(*ref, bits, len(t.footer.Meta.Blocks))
}

func (t *tierFooterLoader) LoadBlockBloom(ctx context.Context, block int) (*textindex.Bloom, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if t.fail != nil {
		return nil, t.fail
	}
	ref := t.footer.BlockBloomRef(block)
	if ref == nil || ref.Len <= 0 {
		return nil, nil
	}
	off, _ := t.footer.BloomArea()
	bits, err := t.loader.bloomAt(off+ref.Off, ref.Len)
	if err != nil {
		return nil, err
	}
	return ParseBloom(*ref, bits)
}

// tierSegment encodes a multi-block log segment with trace ids and tokens.
func tierSegment(t *testing.T) []byte {
	t.Helper()
	recs := sortedTestLogs(400)
	seg, meta := encodeLogs(t, recs, Options{BlockRawBytes: 4 << 10})
	require.NotNil(t, meta.Blooms.Token, "the fixture needs a token bloom")
	require.Greater(t, len(meta.Blocks), 2, "the fixture needs several blocks")
	if meta.Blocks[0].TraceBloom == nil {
		t.Fatal("the fixture needs block trace blooms")
	}
	return seg.bytes(t)
}

// summaryOnlyFooter reads data with the summary tier only and installs a lazy
// loader over the same object image.
func summaryOnlyFooter(t *testing.T, data []byte) (*Footer, *tierLoader) {
	t.Helper()
	f, err := ReadFooter(context.Background(), NewBytesReader(data), WithFooterIndex(false))
	require.NoError(t, err)
	loader := &tierLoader{data: data}
	f.SetBloomLoader(&tierFooterLoader{loader: loader, footer: f})
	return f, loader
}

// TestFooterSummaryTierOnly pins the tier split of a summary-only read: no index
// bytes in memory, the bloom area position recorded, and the summary still serves
// segment-level trace pruning and block time pruning.
func TestFooterSummaryTierOnly(t *testing.T) {
	data := tierSegment(t)
	resident := mustReadFooter(t, NewBytesReader(data))
	require.True(t, resident.IndexResident())
	require.Positive(t, resident.IndexBytes())
	require.Equal(t, resident.MemoryBytes(), resident.SummaryBytes()+resident.IndexBytes())

	summary, loader := summaryOnlyFooter(t, data)
	require.False(t, summary.IndexResident())
	require.Zero(t, summary.IndexBytes())
	require.Equal(t, summary.SummaryBytes(), summary.MemoryBytes())
	require.Less(t, summary.MemoryBytes(), resident.MemoryBytes(),
		"the summary tier must be smaller than the whole footer")

	off, length := summary.BloomArea()
	require.Positive(t, length)
	require.Equal(t, summary.Size()-TrailerSize, off+length,
		"the bloom area ends at the end of the footer")
	require.Equal(t, resident.FooterLen(), summary.FooterLen())

	// The segment-level trace Bloom is part of the summary tier: a trace lookup
	// prunes without any lazy read.
	for _, i := range []int{0, 1, 200, 399} {
		require.True(t, summary.MayContainTrace(testTraceID(i)))
	}
	require.Equal(t, 0, loader.gets)
	require.False(t, summary.MayContainTrace(testTraceID(1_000_000)))

	// Time pruning never loads a block Bloom when no trace id is given.
	blocks, err := summary.SelectBlocksCtx(context.Background(), kernel.MustTimeRange(testBaseTs, testBaseTs+2000), "")
	require.NoError(t, err)
	require.NotEmpty(t, blocks)
	require.Equal(t, 0, loader.gets, "time pruning must not touch the index tier")
}

// TestFooterLazyIndexEquivalence: a summary-only footer with the lazy loader must
// answer exactly like the fully resident footer, for random tokens, traces and
// time ranges. It also pins the number of ranged reads: one per Bloom, none twice.
func TestFooterLazyIndexEquivalence(t *testing.T) {
	data := tierSegment(t)
	resident := mustReadFooter(t, NewBytesReader(data))
	summary, loader := summaryOnlyFooter(t, data)
	rnd := rand.New(rand.NewSource(7))

	timeRanges := []kernel.TimeRange{
		kernel.MustTimeRange(testBaseTs, testBaseTs+1_000_000),
		kernel.MustTimeRange(testBaseTs+1000, testBaseTs+50_000),
		kernel.MustTimeRange(testBaseTs+300_000, testBaseTs+400_000),
	}
	for i := 0; i < 30; i++ {
		lo := testBaseTs + int64(rnd.Intn(400_000))
		timeRanges = append(timeRanges, kernel.MustTimeRange(lo, lo+int64(rnd.Intn(50_000)+1)))
	}

	// Token pruning.
	for _, tok := range []string{"create", "order", "sql", "zzzznotpresenttoken", "java", "query"} {
		want := resident.MayContainAllTokens([][]byte{[]byte(tok)})
		got, err := summary.MayContainAllTokensCtx(context.Background(), [][]byte{[]byte(tok)})
		require.NoError(t, err)
		require.Equal(t, want, got, "token %q", tok)
	}

	// Block selection with and without a trace id.
	for _, tr := range timeRanges {
		wantBlocks := resident.SelectBlocks(tr, "")
		gotBlocks, err := summary.SelectBlocksCtx(context.Background(), tr, "")
		require.NoError(t, err)
		require.Equal(t, wantBlocks, gotBlocks, "time range %v", tr)
	}
	for i := 0; i < 40; i++ {
		trace := testTraceID(i * 7)
		if i%5 == 0 {
			trace = testTraceID(1_000_000 + i) // absent
		}
		for _, tr := range timeRanges {
			want := resident.SelectBlocks(tr, trace)
			got, err := summary.SelectBlocksCtx(context.Background(), tr, trace)
			require.NoError(t, err)
			require.Equal(t, want, got, "trace %s range %v", trace, tr)
		}
	}

	// One ranged read per block Bloom inside the time range, never per block of the
	// segment: the loader has no cache of its own (the footer cache owns it).
	full := kernel.MustTimeRange(testBaseTs, testBaseTs+1_000_000)
	wantGets := 0
	for i := range summary.Meta.Blocks {
		if summary.Meta.Blocks[i].TraceBloom != nil {
			wantGets++
		}
	}
	loader.gets, loader.bytes = 0, 0
	_, err := summary.SelectBlocksCtx(context.Background(), full, testTraceID(3))
	require.NoError(t, err)
	require.LessOrEqual(t, loader.gets, wantGets, "at most one read per block Bloom")
	require.Positive(t, loader.bytes)
}

// TestFooterLazyIndexErrors: a failed lazy load is reported and conservative (the
// segment/block is never pruned with an unknown Bloom); a cancelled context aborts.
func TestFooterLazyIndexErrors(t *testing.T) {
	data := tierSegment(t)
	summary, loader := summaryOnlyFooter(t, data)

	loader.fail = errors.New("s3: 503 slow down")
	ok, err := summary.MayContainAllTokensCtx(context.Background(), [][]byte{[]byte("create")})
	require.True(t, ok, "an unreadable token Bloom must never prune the segment")
	require.Error(t, err)

	loader.fail = nil
	blocks, err := summary.SelectBlocksCtx(context.Background(), kernel.MustTimeRange(testBaseTs, testBaseTs+1_000_000), testTraceID(3))
	require.NoError(t, err)
	require.NotEmpty(t, blocks)

	// A loader failure keeps the blocks (conservative) and reports the error.
	summary2, loader2 := summaryOnlyFooter(t, data)
	loader2.fail = errors.New("s3: timeout")
	_, err = summary2.SelectBlocksCtx(context.Background(), kernel.MustTimeRange(testBaseTs, testBaseTs+1_000_000), testTraceID(3))
	require.Error(t, err, "a failed block Bloom load is reported to the caller")

	// The context-free wrappers answer conservatively instead of failing.
	require.True(t, summary2.MayContainAllTokens([][]byte{[]byte("create")}))
	require.NotEmpty(t, summary2.SelectBlocks(kernel.MustTimeRange(testBaseTs, testBaseTs+1_000_000), testTraceID(3)))

	// A cancelled context aborts the load with the context error.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = summary.MayContainAllTokensCtx(ctx, [][]byte{[]byte("create")})
	require.ErrorIs(t, err, context.Canceled)
}

// TestParseFooterBytesRoundTrip: the bytes the disk L2 persists (footer+trailer)
// re-parse into the same footer, and every invalid shape is rejected.
func TestParseFooterBytesRoundTrip(t *testing.T) {
	data := tierSegment(t)
	resident := mustReadFooter(t, NewBytesReader(data))
	size := int64(len(data))
	raw := data[size-TrailerSize-resident.FooterLen():]

	parsed, err := ParseFooterBytes(size, raw)
	require.NoError(t, err)
	require.Equal(t, resident.Meta, parsed.Meta)
	require.Equal(t, resident.AllBlocks(), parsed.AllBlocks())
	require.True(t, parsed.IndexResident())

	summary, err := ParseFooterBytes(size, raw, WithFooterIndex(false))
	require.NoError(t, err)
	require.False(t, summary.IndexResident())
	require.Zero(t, summary.IndexBytes())
	require.True(t, summary.MayContainTrace(testTraceID(3)))

	// The raw-footer sink of ReadFooter hands over exactly the same bytes.
	var sink []byte
	_, err = ReadFooter(context.Background(), NewBytesReader(data), WithRawFooter(func(b []byte) { sink = b }))
	require.NoError(t, err)
	require.Equal(t, raw, sink)

	// Corrupt footer CRC.
	corrupt := append([]byte(nil), raw...)
	corrupt[0] ^= 0xff
	_, err = ParseFooterBytes(size, corrupt)
	require.ErrorIs(t, err, ErrCorrupt)

	// Trailer mismatch: one byte too many/few.
	_, err = ParseFooterBytes(size, raw[:len(raw)-1])
	require.Error(t, err, "a truncated file never parses")
	_, err = ParseFooterBytes(size, append(append([]byte(nil), raw...), 0))
	require.Error(t, err, "trailing garbage never parses")

	// The footer cannot exceed the object.
	_, err = ParseFooterBytes(int64(len(raw))-HeaderSize, raw)
	require.ErrorIs(t, err, ErrCorrupt)
	_, err = ParseFooterBytes(4, raw)
	require.ErrorIs(t, err, ErrNotGlseg)

	// ParseBloom validates the descriptor against the bytes (block trace bloom).
	ref := resident.BlockBloomRef(0)
	require.NotNil(t, ref)
	bits := make([]byte, ref.Len)
	_, err = ParseBloom(*ref, bits[:len(bits)-1])
	require.ErrorIs(t, err, ErrCorrupt)
	bl, err := ParseBloom(*ref, bits)
	require.NoError(t, err)
	require.NotNil(t, bl)

	// A mismatch between the descriptor and the bytes stays an error.
	bad := *ref
	bad.K = 0
	_, err = ParseBloom(bad, bits)
	require.ErrorIs(t, err, ErrCorrupt)

	// ParseTokenIndex validates length and payload integrity.
	tref := resident.TokenBloomRef()
	require.NotNil(t, tref)
	_, err = ParseTokenIndex(*tref, make([]byte, tref.Len-1), len(resident.Meta.Blocks))
	require.ErrorIs(t, err, ErrCorrupt)
	_, err = ParseTokenIndex(*tref, make([]byte, tref.Len), len(resident.Meta.Blocks))
	require.ErrorIs(t, err, ErrCorrupt)
}

// TestFooterSizeAccessors pins the byte split against the legacy accessor.
func TestFooterSizeAccessors(t *testing.T) {
	var nilFooter *Footer
	require.Zero(t, nilFooter.MemoryBytes())
	require.Zero(t, nilFooter.SummaryBytes())
	require.Zero(t, nilFooter.IndexBytes())
	require.False(t, nilFooter.IndexResident())
	off, length := nilFooter.BloomArea()
	require.Zero(t, off)
	require.Zero(t, length)
	require.Nil(t, nilFooter.DetachIndex())
	require.Nil(t, nilFooter.BloomLoader())
	require.Nil(t, nilFooter.TokenBloomRef())
	require.Nil(t, nilFooter.BlockBloomRef(0))
	nilFooter.SetBloomLoader(&tierFooterLoader{})
	ok, err := nilFooter.MayContainAllTokensCtx(context.Background(), nil)
	require.True(t, ok)
	require.NoError(t, err)

	f := &Footer{}
	require.True(t, f.MayContainAllTokens([][]byte{[]byte("x")}))
	require.True(t, f.MayContainTrace("abc"))
	require.Empty(t, f.AllBlocks())

	// A detach hands the resident index to the caller and leaves the footer lazy.
	data := tierSegment(t)
	full := mustReadFooter(t, NewBytesReader(data))
	idx := full.DetachIndex()
	require.NotNil(t, idx)
	require.Positive(t, idx.Bytes())
	require.False(t, full.IndexResident())
	require.Nil(t, full.DetachIndex())
	require.Equal(t, full.SummaryBytes(), full.MemoryBytes())
	// Without a loader the detached footer still answers, conservatively.
	require.True(t, full.MayContainAllTokens([][]byte{[]byte("create")}))

	// MaxFooterBytes is the reader's bound.
	require.Positive(t, MaxFooterBytes())
}
