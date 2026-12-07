package glseg

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

func TestV2BlockLevelTokenIndexPruning(t *testing.T) {
	// Build a multi-block segment (>20 blocks) where:
	// - "common" appears in every block
	// - "needle_only_block" appears in only ONE row
	// - "alpha_tok" appears in early rows and "beta_tok" appears in late rows,
	//   and BOTH appear together in only ONE row.
	const n = 2000
	recs := make([]logdomain.LogRecord, n)
	for i := 0; i < n; i++ {
		r := testLogRecord(i)
		r.Level = kernel.LevelInfo
		r.Instance = fmt.Sprintf("pod-%d", i%4)
		r.Msg = fmt.Sprintf("common steady info log payload padding line number %d", i)
		r.Error = nil
		if i == 1234 {
			r.Msg = "common needle_only_block alpha_tok beta_tok matched"
		} else if i < 200 {
			r.Msg = "common alpha_tok only in early block"
		} else if i > 1800 {
			r.Msg = "common beta_tok only in late block"
		}
		recs[i] = r
	}
	seg, meta := encodeLogs(t, recs, Options{BlockRawBytes: 8 << 10})
	require.Greater(t, meta.BlockCount(), 15)

	f := mustReadFooter(t, seg)
	fullRange := kernel.MustTimeRange(meta.MinTsUS, meta.MaxTsUS+1)

	// Single rare token prunes to exactly 1 block!
	blks, err := f.SelectBlocksForQueryCtx(context.Background(), BlockFilter{
		Range:  fullRange,
		Tokens: [][]byte{[]byte("needle_only_block")},
	})
	require.NoError(t, err)
	require.Len(t, blks, 1, "rare token must prune down to 1 exact block out of %d", meta.BlockCount())

	// Multi-token AND intersection prunes to the single block containing BOTH!
	blks, err = f.SelectBlocksForQueryCtx(context.Background(), BlockFilter{
		Range:  fullRange,
		Tokens: [][]byte{[]byte("alpha_tok"), []byte("beta_tok")},
	})
	require.NoError(t, err)
	require.Len(t, blks, 1, "multi-token intersection must prune down to 1 exact block")

	// Absent token prunes the entire segment (0 blocks).
	blks, err = f.SelectBlocksForQueryCtx(context.Background(), BlockFilter{
		Range:  fullRange,
		Tokens: [][]byte{[]byte("does_not_exist_anywhere")},
	})
	require.NoError(t, err)
	require.Empty(t, blks)
}

func TestV2BlockLevelMaskAndInstancePruning(t *testing.T) {
	const n = 2000
	recs := make([]logdomain.LogRecord, n)
	for i := 0; i < n; i++ {
		r := testLogRecord(i)
		r.Level = kernel.LevelInfo
		r.Instance = "pod-normal"
		r.Msg = fmt.Sprintf("steady info message %d with enough text to fill blocks", i)
		r.Error = nil
		if i == 777 {
			r.Level = kernel.LevelError
			r.Instance = "pod-rare"
		}
		recs[i] = r
	}
	seg, meta := encodeLogs(t, recs, Options{BlockRawBytes: 8 << 10})
	require.Greater(t, meta.BlockCount(), 15)

	f := mustReadFooter(t, seg)
	fullRange := kernel.MustTimeRange(meta.MinTsUS, meta.MaxTsUS+1)

	// LevelMin=ERROR prunes to the 1 block containing the ERROR row.
	blks, err := f.SelectBlocksForQueryCtx(context.Background(), BlockFilter{
		Range:    fullRange,
		LevelMin: kernel.LevelError,
	})
	require.NoError(t, err)
	require.Len(t, blks, 1)

	// LevelMin=FATAL prunes the entire segment via segment-level LevelCounts.
	blks, err = f.SelectBlocksForQueryCtx(context.Background(), BlockFilter{
		Range:    fullRange,
		LevelMin: kernel.LevelFatal,
	})
	require.NoError(t, err)
	require.Empty(t, blks)

	// Instance="pod-rare" prunes to 1 block.
	blks, err = f.SelectBlocksForQueryCtx(context.Background(), BlockFilter{
		Range:    fullRange,
		Instance: "pod-rare",
	})
	require.NoError(t, err)
	require.Len(t, blks, 1)

	// Absent instance prunes all blocks.
	blks, err = f.SelectBlocksForQueryCtx(context.Background(), BlockFilter{
		Range:    fullRange,
		Instance: "pod-absent",
	})
	require.NoError(t, err)
	require.Empty(t, blks)
}

func TestV2DecodeFilteredEquivalence(t *testing.T) {
	recs := sortedTestLogs(600)
	seg, _ := encodeLogs(t, recs, Options{BlockRawBytes: 8 << 10})
	f := mustReadFooter(t, seg)
	raw, err := FetchBlocks(context.Background(), seg, f.AllBlocks())
	require.NoError(t, err)

	kw, err := textindex.ParseKeywords("timeout")
	require.NoError(t, err)

	full, err := DecodeLogBlocks(raw)
	require.NoError(t, err)

	flt := LogRowFilter{
		HasRange: true,
		Range:    kernel.MustTimeRange(recs[50].TsUS, recs[550].TsUS),
		LevelMin: kernel.LevelWarn,
		Keywords: kw,
		Desc:     true,
	}
	filtered, err := DecodeLogBlocksFiltered(raw, flt)
	require.NoError(t, err)

	var got, want []logdomain.LogRecord
	for _, b := range filtered {
		got = append(got, b.Rows...)
	}
	for _, b := range full {
		for _, r := range b.Rows {
			if !flt.Range.Contains(r.TsUS) || r.Level < flt.LevelMin {
				continue
			}
			et, em := "", ""
			if r.Error != nil {
				et, em = r.Error.Type, r.Error.Message
			}
			if !kw.Match(r.Msg, et, em) {
				continue
			}
			want = append(want, r)
		}
	}
	require.Equal(t, want, got)
}

func TestV2DescMaxRowsWithKeywordOnly(t *testing.T) {
	// Guards the edge case where !hasHotFilter, Desc=true, MaxRows>0, Keywords!=nil:
	// must return the NEWEST MaxRows matches (not the oldest).
	recs := make([]logdomain.LogRecord, 20)
	for i := 0; i < 20; i++ {
		r := testLogRecord(i)
		r.Msg = fmt.Sprintf("common_needle row_%d", i)
		recs[i] = r
	}
	seg, _ := encodeLogs(t, recs, Options{BlockRawBytes: 1 << 20})
	f := mustReadFooter(t, seg)
	raw, err := FetchBlocks(context.Background(), seg, f.AllBlocks())
	require.NoError(t, err)

	kw, err := textindex.ParseKeywords("common_needle")
	require.NoError(t, err)
	decoded, err := DecodeLogBlocksFiltered(raw, LogRowFilter{
		Desc:     true,
		Keywords: kw,
		MaxRows:  3,
	})
	require.NoError(t, err)
	require.Len(t, decoded, 1)
	require.Len(t, decoded[0].Rows, 3)
	// Must be rows 17, 18, 19 (the 3 newest matches), returned in ascending file order.
	require.Equal(t, recs[17].ID, decoded[0].Rows[0].ID)
	require.Equal(t, recs[18].ID, decoded[0].Rows[1].ID)
	require.Equal(t, recs[19].ID, decoded[0].Rows[2].ID)
}

func TestV2HostileTokenIndexRejectedWithoutOOM(t *testing.T) {
	var raw []byte
	raw = append(raw, tokenIndexMagic...)
	raw = binary.AppendUvarint(raw, 50_000_000) // hostile nHashes
	raw = binary.AppendUvarint(raw, 50_000_000) // hostile nPostings
	comp, err := zstdEncodeAll(DefaultZstdLevel, raw, nil)
	require.NoError(t, err)
	_, err = ParseTokenIndex(BloomRef{Len: int64(len(comp))}, comp, 10)
	require.ErrorIs(t, err, ErrCorrupt)
}
