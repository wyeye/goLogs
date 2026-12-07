package segread

import (
	"context"
	"sort"
	"strconv"
	"sync/atomic"

	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
)

const (
	// DefaultBlockCacheBytes is the default in-memory SLRU budget for cached
	// compressed glseg blocks (128 MiB, pure RAM, zero local disk, safe for
	// stateless K8s Deployments).
	DefaultBlockCacheBytes int64 = 128 << 20

	// DefaultBlockCacheEntries caps the entry count of the block cache.
	DefaultBlockCacheEntries = 1 << 18
)

// BlockCache is a scan-resistant, byte-bounded in-memory SLRU cache of
// compressed glseg blocks (each entry stores one verified [BlockHeader +
// compressed payload] byte slice).
//
// Storing compressed columnar blocks yields 5x-10x higher effective capacity
// than decoded structs, keeps values pointer-free (no GC scan overhead), and
// serves arbitrary filters/queries over the same block with zero S3 I/O.
// A nil *BlockCache disables caching and falls through directly to S3.
type BlockCache struct {
	slru   *SLRU[[]byte]
	hits   atomic.Int64
	misses atomic.Int64
}

// NewBlockCache creates an in-memory SLRU compressed block cache bounded by
// maxBytes. When maxBytes <= 0 it returns nil (cache disabled).
func NewBlockCache(maxBytes int64) *BlockCache {
	if maxBytes <= 0 {
		return nil
	}
	return &BlockCache{
		slru: NewSLRU[[]byte](DefaultBlockCacheEntries, maxBytes),
	}
}

func blockCacheKey(segID string, blockIdx int) string {
	return segID + "\x00" + strconv.Itoa(blockIdx)
}

// FetchBlocks returns the raw compressed bytes of blocks, serving hits from
// memory and fetching only misses from st (preserving Range GET coalescing for
// misses). Newly fetched blocks are right-sized copied and inserted into the
// SLRU so a single cached block never pins an entire coalesced read buffer.
func (c *BlockCache) FetchBlocks(
	ctx context.Context,
	st objstore.Store,
	segID, s3Key string,
	storedBytes int64,
	blocks []glseg.BlockRef,
	opts ...glseg.FetchOption,
) (*glseg.RawBlocks, error) {
	if len(blocks) == 0 {
		return &glseg.RawBlocks{}, nil
	}
	if c == nil {
		return glseg.FetchBlocks(ctx, NewObjectReader(st, s3Key, storedBytes), blocks, opts...)
	}

	var (
		hitGroups []glseg.RawBlockGroup
		missed    []glseg.BlockRef
		hitBytes  int64
	)
	for _, b := range blocks {
		wantLen := glseg.BlockHeaderSize + b.CompLen
		if data, ok := c.slru.Get(blockCacheKey(segID, b.Index)); ok && int64(len(data)) == wantLen {
			c.hits.Add(1)
			hitGroups = append(hitGroups, glseg.RawBlockGroup{
				Off:    b.Offset,
				Data:   data,
				Blocks: []glseg.BlockRef{b},
			})
			hitBytes += wantLen
			continue
		}
		c.misses.Add(1)
		missed = append(missed, b)
	}

	if len(missed) == 0 {
		sort.Slice(hitGroups, func(i, j int) bool { return hitGroups[i].Off < hitGroups[j].Off })
		ordered := make([]glseg.BlockRef, len(hitGroups))
		for i, g := range hitGroups {
			ordered[i] = g.Blocks[0]
		}
		return &glseg.RawBlocks{
			Groups: hitGroups,
			Blocks: ordered,
			Bytes:  hitBytes,
		}, nil
	}

	fetched, err := glseg.FetchBlocks(ctx, NewObjectReader(st, s3Key, storedBytes), missed, opts...)
	if err != nil {
		return nil, err
	}
	// Populate cache with right-sized copies of every newly fetched block that
	// passes header + CRC-32C verification (never cache transient corruption).
	for _, g := range fetched.Groups {
		for _, b := range g.Blocks {
			start := b.Offset - g.Off
			length := glseg.BlockHeaderSize + b.CompLen
			if start >= 0 && length > 0 && start+length <= int64(len(g.Data)) {
				slice := g.Data[start : start+length]
				if glseg.VerifyBlockBytes(b, slice) == nil {
					cp := make([]byte, length)
					copy(cp, slice)
					c.slru.Put(blockCacheKey(segID, b.Index), cp, length+64)
				}
			}
		}
	}

	if len(hitGroups) == 0 {
		return fetched, nil
	}

	groups := make([]glseg.RawBlockGroup, 0, len(hitGroups)+len(fetched.Groups))
	groups = append(groups, hitGroups...)
	groups = append(groups, fetched.Groups...)
	sort.Slice(groups, func(i, j int) bool { return groups[i].Off < groups[j].Off })

	ordered := make([]glseg.BlockRef, 0, len(blocks))
	for _, g := range groups {
		ordered = append(ordered, g.Blocks...)
	}
	return &glseg.RawBlocks{
		Groups: groups,
		Blocks: ordered,
		Bytes:  hitBytes + fetched.Bytes,
	}, nil
}

// Hits returns the cumulative block cache hit count.
func (c *BlockCache) Hits() int64 {
	if c == nil {
		return 0
	}
	return c.hits.Load()
}

// Misses returns the cumulative block cache miss count.
func (c *BlockCache) Misses() int64 {
	if c == nil {
		return 0
	}
	return c.misses.Load()
}

// Bytes returns the estimated heap currently held by the block cache.
func (c *BlockCache) Bytes() int64 {
	if c == nil {
		return 0
	}
	return c.slru.Bytes()
}

// Len returns the number of cached blocks.
func (c *BlockCache) Len() int {
	if c == nil {
		return 0
	}
	return c.slru.Len()
}

// Reset empties the cache.
func (c *BlockCache) Reset() {
	if c == nil {
		return
	}
	c.slru.Reset()
}
