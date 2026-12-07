package glseg

import (
	"context"
	"fmt"
	"sort"

	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// Layered footer (docs/perf-design.md §2 F2 + glseg v2).
//
// A parsed footer is split into two tiers that are accounted and cached
// separately:
//
//   - the SUMMARY tier is what every query needs: the metadata document, the
//     block table (including per-block LevelMask and Instances) and the
//     segment-level trace Bloom;
//   - the INDEX tier is the bulky part: the block-level hashed inverted index
//     (TokenIndex) and the per-block trace Blooms. They are lazily loaded on
//     demand through BloomLoader (one ranged GET, singleflighted).

// FooterIndex is the index tier of one footer: the block-level hashed inverted
// token index and the per-block trace Blooms.
type FooterIndex struct {
	// TokenIdx is the block-level hashed inverted token index (nil: absent or
	// saturated).
	TokenIdx *TokenIndex
	// Saturated reports that the token index stopped indexing: readers must not
	// prune on tokens.
	Saturated bool
	// Blocks[i] is the trace Bloom of block i; nil means "no Bloom" or "not
	// loaded". It is parallel to the footer's block table.
	Blocks []*textindex.Bloom
}

// Bytes estimates the heap held by the index tier for cache accounting.
func (x *FooterIndex) Bytes() int64 {
	if x == nil {
		return 0
	}
	var n int64
	n += int64(len(x.Blocks)) * 8
	if x.TokenIdx != nil {
		n += x.TokenIdx.Bytes()
	}
	for _, b := range x.Blocks {
		if b != nil {
			n += int64(b.Len()) + 64
		}
	}
	return n
}

// BloomLoader resolves the index tier of a footer that was read without it.
// Implementations must be safe for concurrent use.
type BloomLoader interface {
	// LoadTokenIndex returns the block-level hashed inverted token index.
	LoadTokenIndex(ctx context.Context) (*TokenIndex, error)
	// LoadBlockBloom returns the trace Bloom of the given block index.
	LoadBlockBloom(ctx context.Context, block int) (*textindex.Bloom, error)
}

// IndexResident reports whether the index tier is parsed into this footer.
func (f *Footer) IndexResident() bool { return f != nil && f.index != nil }

// BloomArea returns the absolute object offset and length of the footer's index
// / bloom area.
func (f *Footer) BloomArea() (off, length int64) {
	if f == nil {
		return 0, 0
	}
	return f.bloomOff, f.bloomLen
}

// SetBloomLoader installs the lazy index-tier loader before f is shared.
func (f *Footer) SetBloomLoader(l BloomLoader) {
	if f == nil {
		return
	}
	f.loader = l
}

// BloomLoader returns the installed lazy loader.
func (f *Footer) BloomLoader() BloomLoader {
	if f == nil {
		return nil
	}
	return f.loader
}

// DetachIndex removes and returns the resident index tier so the footer cache
// can account it in the index SLRU without double-counting.
func (f *Footer) DetachIndex() *FooterIndex {
	if f == nil || f.index == nil {
		return nil
	}
	idx := f.index
	f.index = nil
	return idx
}

// TokenBloomRef returns the metadata reference of the segment's token index
// (nil when the segment has none, e.g. span segments).
func (f *Footer) TokenBloomRef() *BloomRef {
	if f == nil {
		return nil
	}
	return f.Meta.Blooms.Token
}

// BlockBloomRef returns the metadata reference of the trace Bloom of block i.
func (f *Footer) BlockBloomRef(i int) *BloomRef {
	if f == nil || i < 0 || i >= len(f.Meta.Blocks) {
		return nil
	}
	return f.Meta.Blocks[i].TraceBloom
}

func (f *Footer) tokenPrunable() bool {
	if f == nil || f.tokenSaturated {
		return false
	}
	ref := f.TokenBloomRef()
	return ref != nil && ref.Len > 0
}

func (f *Footer) resolveTokenIndex(ctx context.Context) (*TokenIndex, error) {
	if f == nil || !f.tokenPrunable() {
		return nil, nil
	}
	if f.index != nil {
		return f.index.TokenIdx, nil
	}
	loader := f.loader
	if loader == nil {
		return nil, nil
	}
	return loader.LoadTokenIndex(ctx)
}

// MayContainLevel reports whether the segment may contain any row with level >=
// min based on Meta.LevelCounts (always true when min == 0, non-log segments,
// or missing counts).
func (f *Footer) MayContainLevel(min kernel.Level) bool {
	if f == nil || min == 0 || f.Meta.Kind != KindLog || len(f.Meta.LevelCounts) == 0 {
		return true
	}
	var total int64
	for _, l := range [...]kernel.Level{
		kernel.LevelDebug, kernel.LevelInfo, kernel.LevelWarn, kernel.LevelError, kernel.LevelFatal,
	} {
		if l >= min {
			total += f.Meta.LevelCounts[l.String()]
		}
	}
	return total > 0
}

// MayContainAllTokensCtx reports whether at least one block in the segment may
// contain all tokens. A loader error is returned with a conservative true
// answer (R1-009).
func (f *Footer) MayContainAllTokensCtx(ctx context.Context, tokens [][]byte) (bool, error) {
	if f == nil || len(tokens) == 0 || !f.tokenPrunable() {
		return true, nil
	}
	idx, err := f.resolveTokenIndex(ctx)
	if err != nil {
		return true, err
	}
	if idx == nil {
		return true, nil
	}
	return idx.MayContainAll(tokens), nil
}

// MayContainAllTokens is the context-free wrapper of MayContainAllTokensCtx.
func (f *Footer) MayContainAllTokens(tokens [][]byte) bool {
	ok, _ := f.MayContainAllTokensCtx(context.Background(), tokens)
	return ok
}

func (f *Footer) blockBlooms() []*textindex.Bloom {
	if f == nil || f.index == nil {
		return nil
	}
	return f.index.Blocks
}

func (f *Footer) tokenIndex() *TokenIndex {
	if f == nil || f.index == nil {
		return nil
	}
	return f.index.TokenIdx
}

// BlockFilter describes all pruning predicates that SelectBlocksForQueryCtx can
// apply at segment and block granularity using the footer summary + index tier.
type BlockFilter struct {
	Range    kernel.TimeRange
	TraceID  kernel.TraceID
	Tokens   [][]byte
	LevelMin kernel.Level
	Instance string
}

// SelectBlocksForQueryCtx prunes blocks by segment-level LevelCounts &
// TraceBloom, block-level inverted TokenIndex, per-block TimeRange, LevelMask,
// Instances, and per-block TraceBloom.
func (f *Footer) SelectBlocksForQueryCtx(ctx context.Context, flt BlockFilter) ([]BlockRef, error) {
	if f == nil {
		return nil, nil
	}
	// 1. Segment-level summary checks (zero I/O).
	if !f.MayContainLevel(flt.LevelMin) {
		return nil, nil
	}
	if flt.TraceID != "" && !f.MayContainTrace(flt.TraceID) {
		return nil, nil
	}

	// 2. Block-level inverted token index pruning (index tier, lazy loaded).
	var candidateIDs []uint32
	restrictedByTokens := false
	if len(flt.Tokens) > 0 && f.tokenPrunable() {
		idx, err := f.resolveTokenIndex(ctx)
		if err != nil {
			return nil, err
		}
		if idx != nil {
			ids, ok := idx.MatchingBlocks(flt.Tokens)
			if !ok {
				return nil, nil
			}
			candidateIDs = ids
			restrictedByTokens = true
		}
	}

	var traceKeyBytes []byte
	if flt.TraceID != "" {
		if k, ok := traceKey(flt.TraceID); ok {
			traceKeyBytes = k
		}
	}
	wantLevels := levelMinMask(flt.LevelMin)

	checkBlock := func(i int) (BlockRef, bool, error) {
		b := f.blockRefs[i]
		if !flt.Range.Overlaps(b.MinTsUS, b.MaxTsUS) {
			return BlockRef{}, false, nil
		}
		if flt.LevelMin != 0 && b.LevelMask != 0 && b.LevelMask&wantLevels == 0 {
			return BlockRef{}, false, nil
		}
		if flt.Instance != "" && len(b.Instances) > 0 && !containsSortedString(b.Instances, flt.Instance) {
			return BlockRef{}, false, nil
		}
		if traceKeyBytes != nil {
			bl, err := f.blockBloom(ctx, i)
			if err != nil {
				return BlockRef{}, false, err
			}
			if bl != nil && !bl.MayContain(traceKeyBytes) {
				return BlockRef{}, false, nil
			}
		}
		return b, true, nil
	}

	if restrictedByTokens {
		out := make([]BlockRef, 0, len(candidateIDs))
		for _, id := range candidateIDs {
			i := int(id)
			if i < 0 || i >= len(f.blockRefs) {
				continue
			}
			b, ok, err := checkBlock(i)
			if err != nil {
				return out, err
			}
			if ok {
				out = append(out, b)
			}
		}
		return out, nil
	}

	out := make([]BlockRef, 0, len(f.blockRefs))
	for i := range f.blockRefs {
		b, ok, err := checkBlock(i)
		if err != nil {
			return out, err
		}
		if ok {
			out = append(out, b)
		}
	}
	return out, nil
}

func containsSortedString(sorted []string, target string) bool {
	i := sort.SearchStrings(sorted, target)
	return i < len(sorted) && sorted[i] == target
}

// SelectBlocksCtx selects blocks overlapping tr (and matching trace's block
// Bloom when set).
func (f *Footer) SelectBlocksCtx(ctx context.Context, tr kernel.TimeRange, trace kernel.TraceID) ([]BlockRef, error) {
	return f.SelectBlocksForQueryCtx(ctx, BlockFilter{Range: tr, TraceID: trace})
}

// SelectBlocks is the context-free wrapper of SelectBlocksCtx.
func (f *Footer) SelectBlocks(tr kernel.TimeRange, trace kernel.TraceID) []BlockRef {
	blocks, err := f.SelectBlocksCtx(context.Background(), tr, trace)
	if err == nil {
		return blocks
	}
	return f.timePrunedBlocks(tr)
}

func (f *Footer) timePrunedBlocks(tr kernel.TimeRange) []BlockRef {
	if f == nil {
		return nil
	}
	out := make([]BlockRef, 0, len(f.blockRefs))
	for _, b := range f.blockRefs {
		if tr.Overlaps(b.MinTsUS, b.MaxTsUS) {
			out = append(out, b)
		}
	}
	return out
}

func (f *Footer) blockBloom(ctx context.Context, i int) (*textindex.Bloom, error) {
	if f.index != nil {
		if i < 0 || i >= len(f.index.Blocks) {
			return nil, nil
		}
		return f.index.Blocks[i], nil
	}
	ref := f.BlockBloomRef(i)
	if ref == nil || ref.Len <= 0 {
		return nil, nil
	}
	if f.loader == nil {
		return nil, nil
	}
	return f.loader.LoadBlockBloom(ctx, i)
}

// ParseBloom validates a raw Bloom bit array against its footer descriptor.
func ParseBloom(ref BloomRef, bits []byte) (*textindex.Bloom, error) {
	if ref.Len < 0 || int64(len(bits)) != ref.Len {
		return nil, fmt.Errorf("%w: bloom length %d != descriptor %d", ErrCorrupt, len(bits), ref.Len)
	}
	if ref.Len == 0 {
		return nil, nil
	}
	bl, err := textindex.FromBytes(ref.K, bits)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	return bl, nil
}

// MaxFooterBytes is the reader's hard bound on one footer.
func MaxFooterBytes() int64 { return maxFooterLen }
