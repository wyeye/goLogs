package segread

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func TestBlockCacheHitMissAndPartialFetch(t *testing.T) {
	b := glseg.NewLogBuilder(glseg.Options{
		Service:       "order-svc",
		BucketStartUS: 1_735_689_600_000_000,
		BlockRawBytes: 2 << 10,
	})
	for i := 0; i < 120; i++ {
		b.Add(logdomain.LogRecord{
			ID:      kernel.RecordID(1000 + i),
			TsUS:    1_735_689_600_000_000 + int64(i)*1_000_000,
			RecvUS:  1_735_689_600_000_000 + int64(i)*1_000_000,
			Level:   kernel.LevelInfo,
			Service: "order-svc",
			Msg:     fmt.Sprintf("block cache test log message %d payload-padding-for-multi-block", i),
		})
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(t, err)
	require.Greater(t, len(meta.Blocks), 3)

	mem := objstore.NewMemory()
	key := "logs/order-svc/test.glseg"
	require.NoError(t, mem.Put(context.Background(), key, bytes.NewReader(buf.Bytes()), size, nil))
	cs := objstore.NewCounting(mem)

	f, err := glseg.ReadFooter(context.Background(), NewObjectReader(cs, key, size))
	require.NoError(t, err)
	blocks := f.AllBlocks()
	cs.Reset()

	bc := NewBlockCache(16 << 20)
	require.NotNil(t, bc)

	// 1. Cold fetch of first two blocks hits the store.
	raw1, err := bc.FetchBlocks(context.Background(), cs, meta.SegmentID, key, size, blocks[:2])
	require.NoError(t, err)
	require.Equal(t, int64(1), cs.GetRanges(), "adjacent misses coalesce into 1 GET")
	require.Equal(t, int64(0), bc.Hits())
	require.Equal(t, int64(2), bc.Misses())
	dec1, err := glseg.DecodeLogBlocks(raw1)
	require.NoError(t, err)
	require.Len(t, dec1, 2)

	// 2. Warm fetch of same two blocks performs 0 store GETs!
	cs.Reset()
	raw2, err := bc.FetchBlocks(context.Background(), cs, meta.SegmentID, key, size, blocks[:2])
	require.NoError(t, err)
	require.Zero(t, cs.GetRanges(), "warm blocks must not hit object store")
	require.Equal(t, int64(2), bc.Hits())
	dec2, err := glseg.DecodeLogBlocks(raw2)
	require.NoError(t, err)
	require.Equal(t, dec1, dec2)

	// 3. Mixed hit + miss fetches ONLY the missing blocks and preserves block order.
	cs.Reset()
	raw3, err := bc.FetchBlocks(context.Background(), cs, meta.SegmentID, key, size, blocks[:4])
	require.NoError(t, err)
	require.Equal(t, int64(1), cs.GetRanges(), "only missed blocks fetched")
	dec3, err := glseg.DecodeLogBlocks(raw3)
	require.NoError(t, err)
	require.Len(t, dec3, 4)
	for i := 0; i < 4; i++ {
		require.Equal(t, i, dec3[i].Block.Index)
	}

	// 4. Subsequent full-segment fetch is 100% cache hit.
	cs.Reset()
	raw4, err := bc.FetchBlocks(context.Background(), cs, meta.SegmentID, key, size, blocks[:4])
	require.NoError(t, err)
	require.Zero(t, cs.GetRanges())
	dec4, err := glseg.DecodeLogBlocks(raw4)
	require.NoError(t, err)
	require.Equal(t, dec3, dec4)
}

func TestBlockCacheDoesNotCacheCorruptBlock(t *testing.T) {
	b := glseg.NewLogBuilder(glseg.Options{
		Service:       "order-svc",
		BucketStartUS: 1_735_689_600_000_000,
		BlockRawBytes: 2 << 10,
	})
	for i := 0; i < 30; i++ {
		b.Add(logdomain.LogRecord{
			ID:      kernel.RecordID(2000 + i),
			TsUS:    1_735_689_600_000_000 + int64(i)*1_000_000,
			RecvUS:  1_735_689_600_000_000 + int64(i)*1_000_000,
			Level:   kernel.LevelInfo,
			Service: "order-svc",
			Msg:     fmt.Sprintf("corrupt cache guard test message %d", i),
		})
	}
	var buf bytes.Buffer
	meta, size, err := b.Encode(&buf)
	require.NoError(t, err)

	corrupted := append([]byte(nil), buf.Bytes()...)
	// Flip a byte inside block 0's compressed payload (after header + block header).
	corrupted[glseg.HeaderSize+glseg.BlockHeaderSize] ^= 0xFF

	mem := objstore.NewMemory()
	key := "logs/order-svc/corrupt.glseg"
	require.NoError(t, mem.Put(context.Background(), key, bytes.NewReader(corrupted), size, nil))

	f, err := glseg.ReadFooter(context.Background(), NewObjectReader(mem, key, size))
	require.NoError(t, err)

	bc := NewBlockCache(16 << 20)
	raw, err := bc.FetchBlocks(context.Background(), mem, meta.SegmentID, key, size, f.AllBlocks()[:1])
	require.NoError(t, err)
	require.Zero(t, bc.Len(), "corrupt block bytes must never be cached")
	_, derr := glseg.DecodeLogBlocks(raw)
	require.ErrorIs(t, derr, glseg.ErrCorrupt)
}
