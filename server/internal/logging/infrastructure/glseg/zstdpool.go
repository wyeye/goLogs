package glseg

import (
	"fmt"
	"sync"

	"github.com/klauspost/compress/zstd"
)

var (
	zstdDecPool = sync.Pool{
		New: func() any {
			d, err := zstd.NewReader(nil,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderLowmem(true),
				zstd.WithDecoderMaxMemory(uint64(MaxBlockRawBytes)*2))
			if err != nil {
				return err
			}
			return d
		},
	}

	zstdEncPools sync.Map // zstd.EncoderLevel -> *sync.Pool
)

func getZstdDecoder() (*zstd.Decoder, error) {
	v := zstdDecPool.Get()
	if err, ok := v.(error); ok {
		return nil, fmt.Errorf("glseg: init zstd decoder: %w", err)
	}
	return v.(*zstd.Decoder), nil
}

func putZstdDecoder(d *zstd.Decoder) {
	if d != nil {
		zstdDecPool.Put(d)
	}
}

func getZstdEncoder(level int) (*zstd.Encoder, error) {
	lvl := zstd.EncoderLevelFromZstd(level)
	p, ok := zstdEncPools.Load(lvl)
	if !ok {
		np := &sync.Pool{
			New: func() any {
				e, err := zstd.NewWriter(nil,
					zstd.WithEncoderLevel(lvl),
					zstd.WithEncoderConcurrency(1))
				if err != nil {
					return err
				}
				return e
			},
		}
		p, _ = zstdEncPools.LoadOrStore(lvl, np)
	}
	v := p.(*sync.Pool).Get()
	if err, ok := v.(error); ok {
		return nil, fmt.Errorf("glseg: init zstd encoder: %w", err)
	}
	return v.(*zstd.Encoder), nil
}

func putZstdEncoder(level int, e *zstd.Encoder) {
	if e == nil {
		return
	}
	lvl := zstd.EncoderLevelFromZstd(level)
	if p, ok := zstdEncPools.Load(lvl); ok {
		p.(*sync.Pool).Put(e)
	}
}

// zstdEncodeAll compresses src using a pooled single-threaded zstd encoder.
func zstdEncodeAll(level int, src, dst []byte) ([]byte, error) {
	enc, err := getZstdEncoder(level)
	if err != nil {
		return nil, err
	}
	defer putZstdEncoder(level, enc)
	return enc.EncodeAll(src, dst), nil
}

// zstdDecodeAll decompresses src using a pooled single-threaded zstd decoder,
// enforcing a hard upper bound on the decoded size.
func zstdDecodeAll(src, dst []byte, maxRaw int64) ([]byte, error) {
	dec, err := getZstdDecoder()
	if err != nil {
		return nil, err
	}
	defer putZstdDecoder(dec)
	out, err := dec.DecodeAll(src, dst)
	if err != nil {
		return nil, fmt.Errorf("%w: zstd decode: %v", ErrCorrupt, err)
	}
	if maxRaw > 0 && int64(len(out)) > maxRaw {
		return nil, fmt.Errorf("%w: decompressed size %d exceeds limit %d", ErrCorrupt, len(out), maxRaw)
	}
	return out, nil
}
