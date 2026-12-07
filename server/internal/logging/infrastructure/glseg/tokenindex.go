package glseg

import (
	"encoding/binary"
	"fmt"
	"math"
	"sort"

	"github.com/cespare/xxhash/v2"
)

// tokenIndexMagic identifies a v2 block-level hashed inverted index blob.
const tokenIndexMagic = "GTI2"

// tokenPairEstBytes estimates the serialized + memory budget per (token_hash,
// block_id) pair for saturation checks against tokenBloomCapBytes.
const tokenPairEstBytes = 4

// tokBlockPair records that a token with 64-bit hash occurred in block.
// Pointer-free (16 bytes) so GC never scans the slice during segment building.
type tokBlockPair struct {
	hash  uint64
	block uint32
}

// TokenIndex is a compact, read-only, block-level hashed inverted index stored
// in the footer's index tier. Every distinct token is keyed by its 64-bit
// xxHash (xxhash.Sum64), mapping to the sorted list of block indices that
// contain it.
//
// All slices are pointer-free so the GC never scans them, and Lookup /
// MatchingBlocks perform zero allocations on single-token queries.
type TokenIndex struct {
	Hashes  []uint64 // strictly ascending distinct token hashes
	Offsets []uint32 // len = len(Hashes)+1; postings for i are Blocks[Offsets[i]:Offsets[i+1]]
	Blocks  []uint32 // sorted ascending block indices per hash
}

// Len returns the number of distinct token hashes in the index.
func (idx *TokenIndex) Len() int {
	if idx == nil {
		return 0
	}
	return len(idx.Hashes)
}

// Bytes returns the estimated heap footprint of idx for cache accounting.
func (idx *TokenIndex) Bytes() int64 {
	if idx == nil {
		return 0
	}
	return int64(len(idx.Hashes))*8 + int64(len(idx.Offsets))*4 + int64(len(idx.Blocks))*4 + 96
}

// Lookup returns the sorted block indices containing tok, or nil if absent.
func (idx *TokenIndex) Lookup(tok []byte) []uint32 {
	if idx == nil || len(idx.Hashes) == 0 {
		return nil
	}
	return idx.LookupHash(xxhash.Sum64(tok))
}

// LookupHash returns the sorted block indices for a precomputed xxhash64 token hash.
func (idx *TokenIndex) LookupHash(h uint64) []uint32 {
	if idx == nil || len(idx.Hashes) == 0 {
		return nil
	}
	n := len(idx.Hashes)
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if idx.Hashes[mid] < h {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n || idx.Hashes[lo] != h {
		return nil
	}
	return idx.Blocks[idx.Offsets[lo]:idx.Offsets[lo+1]]
}

// MayContainAll reports whether at least one block contains all tokens.
// Because every query token must appear in the same log record (and thus the
// same block), an empty intersection guarantees zero matching rows in the
// segment.
func (idx *TokenIndex) MayContainAll(tokens [][]byte) bool {
	if idx == nil || len(tokens) == 0 {
		return true
	}
	if len(tokens) == 1 {
		return len(idx.Lookup(tokens[0])) > 0
	}
	_, ok := idx.MatchingBlocks(tokens)
	return ok
}

// MatchingBlocks returns the sorted block indices that contain ALL tokens.
// When tokens is empty it returns (nil, true) meaning "no token restriction".
// When no block contains all tokens it returns (nil, false).
func (idx *TokenIndex) MatchingBlocks(tokens [][]byte) ([]uint32, bool) {
	if idx == nil || len(tokens) == 0 {
		return nil, true
	}
	if len(tokens) == 1 {
		blks := idx.Lookup(tokens[0])
		if len(blks) == 0 {
			return nil, false
		}
		return blks, true
	}
	// Gather posting lists, shortest first for fast intersection.
	lists := make([][]uint32, len(tokens))
	for i, tok := range tokens {
		blks := idx.Lookup(tok)
		if len(blks) == 0 {
			return nil, false
		}
		lists[i] = blks
	}
	sort.Slice(lists, func(i, j int) bool { return len(lists[i]) < len(lists[j]) })

	cur := make([]uint32, len(lists[0]))
	copy(cur, lists[0])
	for _, next := range lists[1:] {
		cur = intersectSortedUint32(cur, next)
		if len(cur) == 0 {
			return nil, false
		}
	}
	return cur, true
}

func intersectSortedUint32(a, b []uint32) []uint32 {
	out := a[:0]
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if a[i] == b[j] {
			out = append(out, a[i])
			i++
			j++
		} else if a[i] < b[j] {
			i++
		} else {
			j++
		}
	}
	return out
}

// encodeTokenIndex sorts and deduplicates pairs and encodes them into a
// zstd-compressed inverted index blob. Returns the compressed blob and the
// distinct token count.
func encodeTokenIndex(pairs []tokBlockPair, zstdLevel int) ([]byte, int64, error) {
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].hash != pairs[j].hash {
			return pairs[i].hash < pairs[j].hash
		}
		return pairs[i].block < pairs[j].block
	})

	// Count distinct hashes and deduplicated pairs in one pass.
	distinctHashes := 0
	dedup := pairs[:0]
	var prev tokBlockPair
	for i, p := range pairs {
		if i > 0 && p == prev {
			continue
		}
		if len(dedup) == 0 || p.hash != prev.hash {
			distinctHashes++
		}
		dedup = append(dedup, p)
		prev = p
	}

	// Binary payload (before zstd):
	//   [4B magic "GTI2"]
	//   [uvarint distinctHashes]
	//   [uvarint totalPostings]
	//   [distinctHashes delta-uvarint uint64 hashes]
	//   [distinctHashes uvarint posting lengths]
	//   [totalPostings delta-uvarint block IDs (reset per hash)]
	raw := make([]byte, 0, 16+distinctHashes*10+len(dedup)*2)
	raw = append(raw, tokenIndexMagic...)
	raw = binary.AppendUvarint(raw, uint64(distinctHashes))
	raw = binary.AppendUvarint(raw, uint64(len(dedup)))

	// 1. Delta-encoded sorted hashes.
	var prevHash uint64
	firstHash := true
	for i := 0; i < len(dedup); {
		h := dedup[i].hash
		if firstHash {
			raw = binary.AppendUvarint(raw, h)
			firstHash = false
		} else {
			raw = binary.AppendUvarint(raw, h-prevHash)
		}
		prevHash = h
		j := i + 1
		for j < len(dedup) && dedup[j].hash == h {
			j++
		}
		i = j
	}

	// 2. Posting list lengths per hash.
	for i := 0; i < len(dedup); {
		h := dedup[i].hash
		j := i + 1
		for j < len(dedup) && dedup[j].hash == h {
			j++
		}
		raw = binary.AppendUvarint(raw, uint64(j-i))
		i = j
	}

	// 3. Delta-encoded sorted block IDs per hash.
	for i := 0; i < len(dedup); {
		h := dedup[i].hash
		var prevBlk uint32
		firstBlk := true
		for i < len(dedup) && dedup[i].hash == h {
			blk := dedup[i].block
			if firstBlk {
				raw = binary.AppendUvarint(raw, uint64(blk))
				firstBlk = false
			} else {
				raw = binary.AppendUvarint(raw, uint64(blk-prevBlk))
			}
			prevBlk = blk
			i++
		}
	}

	comp, err := zstdEncodeAll(zstdLevel, raw, nil)
	if err != nil {
		return nil, 0, err
	}
	return comp, int64(distinctHashes), nil
}

// ParseTokenIndex validates and decodes a compressed block-level token index
// from its footer descriptor and raw bytes. numBlocks is the block count of the
// segment, used to reject out-of-range block IDs.
func ParseTokenIndex(ref BloomRef, data []byte, numBlocks int) (*TokenIndex, error) {
	if ref.Len < 0 || int64(len(data)) != ref.Len {
		return nil, fmt.Errorf("%w: token index length %d != descriptor %d", ErrCorrupt, len(data), ref.Len)
	}
	if ref.Len == 0 {
		return nil, nil
	}
	raw, err := zstdDecodeAll(data, nil, maxFooterLen)
	if err != nil {
		return nil, fmt.Errorf("%w: token index: %v", ErrCorrupt, err)
	}
	if len(raw) < 4 || string(raw[:4]) != tokenIndexMagic {
		return nil, fmt.Errorf("%w: token index bad magic", ErrCorrupt)
	}
	pos := 4
	nHashes, n := binary.Uvarint(raw[pos:])
	if n <= 0 {
		return nil, fmt.Errorf("%w: token index bad hash count", ErrCorrupt)
	}
	pos += n
	nPostings, n := binary.Uvarint(raw[pos:])
	if n <= 0 {
		return nil, fmt.Errorf("%w: token index bad postings count", ErrCorrupt)
	}
	pos += n
	// Defensive allocation guard (R1-020): every hash requires >=1 byte for its
	// delta and >=1 byte for its posting length; every posting requires >=1 byte
	// and every hash has >=1 posting.
	rem := uint64(len(raw) - pos)
	if nHashes > nPostings || nHashes > rem/2 || nPostings > rem || nHashes > uint64(maxFooterLen/4) || nPostings > uint64(maxFooterLen/2) {
		return nil, fmt.Errorf("%w: token index counts (%d hashes, %d postings) exceed payload (%d bytes)", ErrCorrupt, nHashes, nPostings, rem)
	}

	hashes := make([]uint64, nHashes)
	var prevHash uint64
	for i := uint64(0); i < nHashes; i++ {
		delta, m := binary.Uvarint(raw[pos:])
		if m <= 0 {
			return nil, fmt.Errorf("%w: token index truncated hashes", ErrCorrupt)
		}
		pos += m
		if i == 0 {
			prevHash = delta
		} else {
			if delta == 0 || prevHash > math.MaxUint64-delta {
				return nil, fmt.Errorf("%w: token index non-increasing hash", ErrCorrupt)
			}
			prevHash += delta
		}
		hashes[i] = prevHash
	}

	offsets := make([]uint32, nHashes+1)
	var total uint64
	for i := uint64(0); i < nHashes; i++ {
		cnt, m := binary.Uvarint(raw[pos:])
		if m <= 0 || cnt == 0 || total+cnt > nPostings {
			return nil, fmt.Errorf("%w: token index bad posting length", ErrCorrupt)
		}
		pos += m
		offsets[i] = uint32(total)
		total += cnt
	}
	if total != nPostings {
		return nil, fmt.Errorf("%w: token index posting count mismatch (%d != %d)", ErrCorrupt, total, nPostings)
	}
	offsets[nHashes] = uint32(total)

	blocks := make([]uint32, nPostings)
	for i := uint64(0); i < nHashes; i++ {
		start, end := offsets[i], offsets[i+1]
		var prevBlk uint64
		for j := start; j < end; j++ {
			delta, m := binary.Uvarint(raw[pos:])
			if m <= 0 {
				return nil, fmt.Errorf("%w: token index truncated postings", ErrCorrupt)
			}
			pos += m
			if j == start {
				prevBlk = delta
			} else {
				if delta == 0 || prevBlk > math.MaxUint64-delta {
					return nil, fmt.Errorf("%w: token index non-increasing block id", ErrCorrupt)
				}
				prevBlk += delta
			}
			if numBlocks > 0 && prevBlk >= uint64(numBlocks) {
				return nil, fmt.Errorf("%w: token index block id %d >= %d", ErrCorrupt, prevBlk, numBlocks)
			}
			blocks[j] = uint32(prevBlk)
		}
	}
	if pos != len(raw) {
		return nil, fmt.Errorf("%w: token index trailing bytes (%d)", ErrCorrupt, len(raw)-pos)
	}
	return &TokenIndex{
		Hashes:  hashes,
		Offsets: offsets,
		Blocks:  blocks,
	}, nil
}

// blockPairSet tracks distinct 64-bit token hashes inside one block.
// Open-addressing uint64 set (0 is reserved via a separate flag) with zero
// pointer overhead and O(1) reset between blocks.
type u64Set struct {
	slots   []uint64
	hasZero bool
	n       int
}

func (s *u64Set) add(h uint64) bool {
	if h == 0 {
		if s.hasZero {
			return false
		}
		s.hasZero = true
		s.n++
		return true
	}
	if len(s.slots) == 0 {
		s.slots = make([]uint64, 64)
	} else if (s.n+1)*4 > len(s.slots)*3 {
		s.grow()
	}
	mask := uint64(len(s.slots) - 1)
	for i := h & mask; ; i = (i + 1) & mask {
		v := s.slots[i]
		if v == 0 {
			s.slots[i] = h
			s.n++
			return true
		}
		if v == h {
			return false
		}
	}
}

func (s *u64Set) grow() {
	old := s.slots
	s.slots = make([]uint64, len(old)*2)
	mask := uint64(len(s.slots) - 1)
	for _, h := range old {
		if h == 0 {
			continue
		}
		for i := h & mask; ; i = (i + 1) & mask {
			if s.slots[i] == 0 {
				s.slots[i] = h
				break
			}
		}
	}
}

func (s *u64Set) reset() {
	clear(s.slots)
	s.hasZero = false
	s.n = 0
}

func (s *u64Set) appendTo(dst []tokBlockPair, block uint32) []tokBlockPair {
	if s.hasZero {
		dst = append(dst, tokBlockPair{hash: 0, block: block})
	}
	for _, h := range s.slots {
		if h != 0 {
			dst = append(dst, tokBlockPair{hash: h, block: block})
		}
	}
	return dst
}
