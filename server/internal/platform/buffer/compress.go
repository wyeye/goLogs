package buffer

import (
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
)

// Payload compression (docs/perf-design.md §5 R1): Append may store the NDJSON
// payload as a zstd frame and the consumer decompresses it in decodeMessage, so
// Entry.Payload stays the raw NDJSON for every caller (Chunker, Indexer, DLQ,
// tail). Compression lives here, not in ingestion, because only the buffer owns
// the on-the-wire format.
const (
	// CompressionNone stores the raw NDJSON payload (the default). Consumers
	// always understand both codecs, so the writer can be switched before or
	// after an individual node is restarted.
	CompressionNone = "none"
	// CompressionZstd stores a zstd frame when that is smaller than the raw
	// payload.
	CompressionZstd = "zstd"

	// CodecRaw is the optional stream codec field value of an uncompressed
	// entry; entries without the field are raw as well.
	CodecRaw = "raw"
	// CodecZstd is the stream codec field value of a zstd-compressed entry.
	CodecZstd = "zstd"

	// MinZstdLevel is the fastest zstd level accepted (SpeedFastest).
	MinZstdLevel = 1
	// MaxZstdLevel is the slowest zstd level accepted (SpeedBestCompression).
	MaxZstdLevel = 9

	// PayloadStageRaw labels the NDJSON bytes produced by ingestion.
	PayloadStageRaw = "raw"
	// PayloadStageStored labels the bytes actually written to the stream.
	PayloadStageStored = "stored"
)

// PayloadMetrics receives the R1 payload compression counters. Implementations
// must be cheap and goroutine-safe; a nil value disables the instrumentation.
type PayloadMetrics interface {
	// PayloadBytes counts payload bytes per stage (PayloadStageRaw or
	// PayloadStageStored) once per Append, so raw/stored is the compression
	// ratio of the whole stream.
	PayloadBytes(stage string, n int)
	// Compressed reports the wall time of one payload compression.
	Compressed(d time.Duration)
	// DecompressFailed counts entries whose stored payload could not be decoded
	// (unknown codec, truncated frame, rawlen mismatch, bomb), per codec value.
	DecompressFailed(codec string)
}

// zstdLevel maps the documented 1..9 levels onto the klauspost encoder tiers.
// The three tiers are the ones that actually change speed/ratio materially;
// exposing every zstd numeric level would only add non-monotonic "tuning".
func zstdLevel(level int) zstd.EncoderLevel {
	switch {
	case level >= 8:
		return zstd.SpeedBestCompression
	case level >= 6:
		return zstd.SpeedBetterCompression
	case level >= 3:
		return zstd.SpeedDefault
	default:
		return zstd.SpeedFastest
	}
}

// payloadCodec compresses Append payloads and decompresses consumer payloads.
// Encoders and decoders are pooled because their initialization allocates a lot
// of scratch space, while each instance is only used by one goroutine at a time
// (EncodeAll/DecodeAll would be concurrency-safe, but pooling also parallelises
// the internal single block encoder).
type payloadCodec struct {
	enabled  bool
	minBytes int
	level    zstd.EncoderLevel
	metrics  PayloadMetrics

	encPool sync.Pool
	decPool sync.Pool
}

// newPayloadCodec builds the codec of one buffer. The decoder side is always
// enabled: a node that still writes raw entries must read zstd entries written
// by a node that was switched first (rolling compatibility).
func newPayloadCodec(cfg Config) *payloadCodec {
	return &payloadCodec{
		enabled:  cfg.Compression == CompressionZstd,
		minBytes: cfg.CompressMinBytes,
		level:    zstdLevel(cfg.ZstdLevel),
		metrics:  cfg.Metrics,
	}
}

// encoder returns a pooled encoder, creating one on demand.
func (c *payloadCodec) encoder() (*zstd.Encoder, error) {
	if v := c.encPool.Get(); v != nil {
		return v.(*zstd.Encoder), nil
	}
	return zstd.NewWriter(nil,
		zstd.WithEncoderLevel(c.level),
		zstd.WithEncoderConcurrency(1))
}

// decoder returns a pooled decoder, creating one on demand. The max-memory
// option bounds both the decoded size and the window size, which is the
// decompression-bomb guard (an entry may claim any rawlen; the decoder refuses
// to materialise more than MaxEntryBytes).
func (c *payloadCodec) decoder() (*zstd.Decoder, error) {
	if v := c.decPool.Get(); v != nil {
		return v.(*zstd.Decoder), nil
	}
	return zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxMemory(MaxEntryBytes))
}

// encode returns the bytes to store and the codec field value. codec is "" when
// the payload is stored raw (no field is written, which is the pre-R1 format).
// A compression that does not make the payload smaller is discarded: storing a
// larger frame would only cost CPU on both sides.
func (c *payloadCodec) encode(payload []byte) (stored []byte, codec string) {
	if !c.enabled || len(payload) < c.minBytes {
		return payload, ""
	}
	enc, err := c.encoder()
	if err != nil {
		return payload, ""
	}
	start := time.Now()
	out := enc.EncodeAll(payload, make([]byte, 0, len(payload)/2+64))
	c.encPool.Put(enc)
	c.observeCompress(time.Since(start))
	if len(out) >= len(payload) {
		return payload, ""
	}
	return out, CodecZstd
}

// decode returns the raw payload of a stored value. When codecErr is true the
// stored bytes could not be decoded or verified; the caller keeps them as
// Entry.Payload so the poison-entry path quarantines them instead of losing
// them. Unknown codec values are treated exactly like a decode failure, so a
// future codec never panics an old consumer.
func (c *payloadCodec) decode(stored []byte, codec string, rawLen int, hasRawLen bool) (payload []byte, codecErr bool) {
	switch codec {
	case "", CodecRaw:
		return stored, false
	case CodecZstd:
	default:
		c.failed(codec)
		return stored, true
	}
	if !hasRawLen || rawLen <= 0 || rawLen > MaxEntryBytes {
		c.failed(codec)
		return stored, true
	}
	dec, err := c.decoder()
	if err != nil {
		c.failed(codec)
		return stored, true
	}
	out, err := dec.DecodeAll(stored, make([]byte, 0, rawLen))
	c.decPool.Put(dec)
	if err != nil || len(out) != rawLen || len(out) > MaxEntryBytes {
		c.failed(codec)
		return stored, true
	}
	return out, false
}

func (c *payloadCodec) countBytes(stage string, n int) {
	if c.metrics == nil || n <= 0 {
		return
	}
	c.metrics.PayloadBytes(stage, n)
}

func (c *payloadCodec) observeCompress(d time.Duration) {
	if c.metrics == nil {
		return
	}
	c.metrics.Compressed(d)
}

func (c *payloadCodec) failed(codec string) {
	if c.metrics == nil {
		return
	}
	c.metrics.DecompressFailed(codec)
}
