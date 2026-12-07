// Package glseg implements the glseg v1 segment codec: the immutable,
// ranged-read friendly file format that stores all logs and spans in S3
// (docs/glseg.md).
//
// A segment is:
//
//	Header (16 B) | Block 0 | Block 1 | ... | Footer | Trailer (16 B)
//
// where each block is a 16-byte BlockHeader plus an independent zstd frame of
// NDJSON rows, and the footer holds a self-describing JSON metadata document
// (block offsets and time ranges, Bloom filter descriptors) followed by the
// Bloom bit arrays. The trailer carries the footer length, its CRC-32C and the
// format version.
//
// The package handles both log segments (kind="log", rows are
// logdomain.LogRecord, indexed text fields msg/error.type/error.message) and
// span segments (kind="span", rows are tracingdomain.Span, no token Bloom).
package glseg

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"path"
	"time"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Format constants. They are part of the on-disk format: never change them
// without bumping FormatVersion.
const (
	// FormatVersion is the glseg major version written into the header, the
	// trailer and the metadata document.
	//
	// Version 2 stores blocks in a columnar binary layout (independently
	// compressed hot/text/cold column groups) and replaces the segment-level
	// token Bloom with a block-level hashed inverted index, plus per-block
	// level masks and instance lists in BlockMeta.
	FormatVersion uint16 = 2
	// HeaderSize is the fixed header size in bytes.
	HeaderSize = 16
	// BlockHeaderSize is the fixed per-block header size in bytes.
	BlockHeaderSize = 16
	// TrailerSize is the fixed trailer size in bytes.
	TrailerSize = 16
	// Magic is the 4-byte file signature at the start and end of a segment.
	Magic = "GLSG"
	// CodecZstd is the only codec of format version 1.
	CodecZstd = "zstd"

	// DefaultBlockRawBytes is the default target raw size of one block.
	DefaultBlockRawBytes = 1 << 20
	// DefaultZstdLevel is the default zstd compression level.
	DefaultZstdLevel = 3
	// CoalesceGapBytes is how much unused space between two consecutive
	// blocks ReadLogBlocks/ReadSpanBlocks tolerate before splitting a range
	// read.
	CoalesceGapBytes int64 = 64 << 10

	// defaultTailReadBytes is the speculative tail read size used to fetch the
	// footer in a single Range GET for most segments.
	defaultTailReadBytes int64 = 256 << 10

	// MaxBlockRawBytes is the largest decompressed block a reader accepts (R1-020).
	// The writer targets DefaultBlockRawBytes (1 MiB) and lets one oversized line
	// own a block, so 64 MiB is orders of magnitude above any legitimate block,
	// while it bounds what a hostile or corrupted footer can make a reader
	// allocate: 32 concurrent reads at 64 MiB instead of 256 MiB each.
	MaxBlockRawBytes int64 = 64 << 20
	// MaxBlockCompBytes is the largest compressed block frame a reader accepts.
	// It leaves a margin over MaxBlockRawBytes because zstd of incompressible
	// input can be slightly larger than the input (frame overhead ≈ len/255).
	MaxBlockCompBytes int64 = 72 << 20
	// MaxBlockRows is the largest number of rows one block may declare. Records
	// are capped per field (msg/stack 32 KiB, docs/protocol.md), so a block below
	// MaxBlockRawBytes holds far fewer rows.
	MaxBlockRows int64 = 1 << 20

	// Defensive reader limits (all well above any real segment value).
	maxMetaLen int64 = 256 << 20
	// maxFooterLen bounds the footer length read from the trailer before any
	// allocation or range read happens. The metadata document is capped by
	// maxMetaLen and the Bloom area is a few MiB even for the largest segment, so
	// a larger footer is corruption (a hostile trailer must not make a reader
	// allocate/read up to 4 GiB).
	maxFooterLen  int64 = maxMetaLen
	maxBlockCount       = 1 << 20
)

// TailReadBytes is the number of bytes ReadFooter reads from the end of the
// object before parsing the trailer. It is a variable (not a constant) so
// tests can force the "footer larger than the tail read" fallback path; it
// must not be modified at runtime outside tests.
var TailReadBytes = defaultTailReadBytes

// maxBlockRows is the writer's row limit per block. It is a variable so tests
// can lower it instead of building a 2^20-row segment; it must never be raised
// above MaxBlockRows, which every reader enforces.
var maxBlockRows = MaxBlockRows

// Errors returned by the codec. Documented failures must be testable with
// errors.Is; they are always wrapped with context.
var (
	// ErrCorrupt means the bytes do not form a valid segment: bad offsets,
	// lengths, counts, CRC mismatch, malformed JSON, ...
	ErrCorrupt = errors.New("glseg: corrupt segment")
	// ErrUnsupportedVersion means the segment was written by an incompatible
	// (newer) format version.
	ErrUnsupportedVersion = errors.New("glseg: unsupported format version")
	// ErrNotGlseg means the object does not carry the glseg signature.
	ErrNotGlseg = errors.New("glseg: not a glseg object")
	// ErrEmpty is returned by a builder WriteTo call when no row was added.
	ErrEmpty = errors.New("glseg: empty segment builder")
)

// Kind identifies the row type of a segment.
type Kind string

const (
	// KindLog is a segment of log records.
	KindLog Kind = "log"
	// KindSpan is a segment of spans.
	KindSpan Kind = "span"
)

// Valid reports whether k is a defined kind.
func (k Kind) Valid() bool { return k == KindLog || k == KindSpan }

// prefix returns the object-key prefix of the kind.
func (k Kind) prefix() string {
	switch k {
	case KindSpan:
		return "spans"
	default:
		return "logs"
	}
}

// Source describes where the rows of a newly sealed segment came from
// (DurableBuffer position). Merged segments use Meta.MergedFrom instead.
type Source struct {
	Partition int    `json:"partition"`
	EntryFrom string `json:"entry_from"`
	EntryTo   string `json:"entry_to"`
}

// BloomRef describes one Bloom bit array inside the footer's bloom area. Off
// and Len are relative to the start of the bloom area; reader implementations
// must rely only on them, not on the physical order.
type BloomRef struct {
	Off       int64  `json:"off"`
	Len       int64  `json:"len"`
	K         uint32 `json:"k"`
	N         int64  `json:"n,omitempty"`
	Saturated bool   `json:"saturated,omitempty"`
}

// BlockMeta describes one block in the metadata document.
type BlockMeta struct {
	Off        int64     `json:"off"`  // offset of the BlockHeader
	Len        int64     `json:"len"`  // compressed block payload length
	Raw        int64     `json:"raw"`  // estimated uncompressed byte length
	Rows       int64     `json:"rows"` // number of rows in the block
	MinTsUS    int64     `json:"min_ts_us"`
	MaxTsUS    int64     `json:"max_ts_us"`
	LevelMask  uint8     `json:"level_mask,omitempty"`
	Instances  []string  `json:"instances,omitempty"`
	TraceBloom *BloomRef `json:"trace_bloom,omitempty"`
}

// BloomMeta groups the segment-level Bloom filters.
type BloomMeta struct {
	Trace *BloomRef `json:"trace"`
	Token *BloomRef `json:"token,omitempty"`
}

// Meta is the JSON metadata document stored in the footer (docs/glseg.md §3.3).
// Field names and JSON tags are part of the format; never rename them.
type Meta struct {
	FormatVersion uint16 `json:"format_version"`
	Kind          Kind   `json:"kind"`
	SegmentID     string `json:"segment_id"`
	Service       string `json:"service"`
	BucketStartUS int64  `json:"bucket_start_us"`
	CreatedUS     int64  `json:"created_us"`
	Rows          int64  `json:"rows"`
	RawBytes      int64  `json:"raw_bytes"`
	Codec         string `json:"codec"`
	Tokenizer     string `json:"tokenizer,omitempty"`
	MinTsUS       int64  `json:"min_ts_us"`
	MaxTsUS       int64  `json:"max_ts_us"`
	MinRecvUS     int64  `json:"min_recv_us"`
	MaxRecvUS     int64  `json:"max_recv_us"`
	// FooterLen is the length in bytes of the footer (the trailer's
	// footer_len field). It is deliberately not part of the serialized meta
	// document: json:"-" keeps the on-disk bytes byte-for-byte unchanged
	// (docs/glseg.md §3.3). The writer fills it from the encode result and
	// ReadFooter fills it from the trailer, so producers (Chunker, Compactor)
	// can record it in chunk_manifest.footer_len and readers can pass it back
	// with WithFooterLen. 0 means unknown.
	FooterLen   int64            `json:"-"`
	LevelCounts map[string]int64 `json:"level_counts,omitempty"`
	Blocks      []BlockMeta      `json:"blocks"`
	Blooms      BloomMeta        `json:"blooms"`
	Source      *Source          `json:"source,omitempty"`
	MergedFrom  []string         `json:"merged_from,omitempty"`
}

// BlockCount returns the number of blocks in the segment.
func (m *Meta) BlockCount() int { return len(m.Blocks) }

// Options configures segment encoding.
type Options struct {
	// Service is the service name the rows belong to (part of the object key).
	Service string
	// BucketStartUS is the receive-time bucket start (hour) in UTC µs.
	BucketStartUS int64
	// SegmentID is the 32-char lower-case hex id; generated when empty.
	SegmentID string
	// BlockRawBytes is the target uncompressed block size; 0 means
	// DefaultBlockRawBytes.
	BlockRawBytes int
	// ZstdLevel is the zstd level; 0 means DefaultZstdLevel.
	ZstdLevel int
	// CreatedUS is the seal time in UTC µs; 0 means time.Now.
	CreatedUS int64
	// Source records the DurableBuffer position (new segments only).
	Source *Source
	// MergedFrom lists the segments merged into this one (compaction only).
	MergedFrom []string
}

// withDefaults validates o and fills in defaults.
func (o Options) withDefaults() (Options, error) {
	if o.BlockRawBytes == 0 {
		o.BlockRawBytes = DefaultBlockRawBytes
	}
	if o.BlockRawBytes < 0 || int64(o.BlockRawBytes) > MaxBlockRawBytes {
		return o, fmt.Errorf("glseg: invalid block_raw_bytes %d", o.BlockRawBytes)
	}
	if o.ZstdLevel == 0 {
		o.ZstdLevel = DefaultZstdLevel
	}
	if o.ZstdLevel < -5 || o.ZstdLevel > 22 {
		return o, fmt.Errorf("glseg: invalid zstd level %d", o.ZstdLevel)
	}
	if o.SegmentID == "" {
		o.SegmentID = kernel.NewSegmentID()
	}
	if o.CreatedUS == 0 {
		o.CreatedUS = time.Now().UnixMicro()
	}
	if o.MergedFrom != nil {
		o.MergedFrom = append([]string(nil), o.MergedFrom...)
	}
	return o, nil
}

// ObjectKey builds the S3 object key of a segment (docs/glseg.md §2):
//
//	logs/{url.PathEscape(service)}/dt=YYYY-MM-DD/hh=HH/{segmentID}.glseg
//
// dt and hh are derived from bucketStart in loc; a nil loc falls back to UTC.
// The caller normally passes the configured bucket_tz (Asia/Shanghai by
// default).
func ObjectKey(kind Kind, service string, bucketStart time.Time, loc *time.Location, segmentID string) string {
	if loc == nil {
		loc = time.UTC
	}
	t := bucketStart.In(loc)
	return path.Join(
		kind.prefix(),
		url.PathEscape(service),
		"dt="+t.Format("2006-01-02"),
		"hh="+t.Format("15"),
		segmentID+".glseg",
	)
}

// traceKey decodes a trace id into the 16-byte Bloom key. ok is false for
// empty or malformed ids, which are simply not indexed.
func traceKey(id kernel.TraceID) ([]byte, bool) {
	s := string(id)
	if len(s) != 32 {
		return nil, false
	}
	var buf [16]byte
	if _, err := hex.Decode(buf[:], []byte(s)); err != nil {
		return nil, false
	}
	return buf[:], true
}
