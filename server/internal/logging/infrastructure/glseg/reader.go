package glseg

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"sort"
	"unsafe"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// maxRangeRead bounds the size of one coalesced range read (4 GiB).
const maxRangeRead int64 = 4 << 30

// RangeReader is a ranged source of segment bytes: an S3 object, a local file
// or an in-memory buffer (tests). Size is the total object size; ReadRange
// returns exactly length bytes starting at off.
//
// Implementations MUST be safe for concurrent ReadRange calls: ReadFooter
// issues the 16-byte header check of R1-028 CONCURRENTLY with the footer read,
// so two ReadRange calls of the same reader are in flight at the same time
// (docs/perf-design.md §2 F1). Every in-tree implementation complies:
// BytesReader, segread.ObjectReader, chunker's objectRangeReader and the
// counting wrappers are stateless apart from atomics, locks or immutable
// fields. A test double with mutable recording state needs its own lock.
type RangeReader interface {
	Size() int64
	ReadRange(ctx context.Context, off, length int64) ([]byte, error)
}

// BytesReader is an in-memory RangeReader. The returned byte slices alias the
// underlying buffer; callers must treat them as read-only.
type BytesReader struct {
	b []byte
}

// NewBytesReader wraps b as a RangeReader.
func NewBytesReader(b []byte) RangeReader { return &BytesReader{b: b} }

// Size returns the buffer length.
func (r *BytesReader) Size() int64 { return int64(len(r.b)) }

// ReadRange returns the requested slice.
func (r *BytesReader) ReadRange(_ context.Context, off, length int64) ([]byte, error) {
	if off < 0 || length < 0 || off > int64(len(r.b)) || length > int64(len(r.b))-off {
		return nil, fmt.Errorf("glseg: range [%d,%d) out of bounds (size %d): %w", off, off+length, len(r.b), io.ErrUnexpectedEOF)
	}
	return r.b[off : off+length], nil
}

// BlockRef describes one encoded block for range reads and summary-level pruning.
type BlockRef struct {
	Index     int
	Offset    int64 // offset of the BlockHeader
	CompLen   int64 // compressed block payload length
	RawLen    int64 // estimated uncompressed length
	Rows      int
	MinTsUS   int64
	MaxTsUS   int64
	LevelMask uint8
	Instances []string
}

// end returns the offset just past the block (header + frame).
func (b BlockRef) end() int64 { return b.Offset + BlockHeaderSize + b.CompLen }

// End returns the offset just past the block (its header plus its zstd frame).
// Readers that coalesce neighbouring blocks into one range GET use it.
func (b BlockRef) End() int64 { return b.end() }

// Footer is the parsed footer of a segment: metadata, block table and the
// segment-level Bloom filters. It is read-only after ReadFooter returns.
//
// The parsed state is split into two tiers (docs/perf-design.md §2 F2): the
// SUMMARY tier (Meta, block table, segment-level trace Bloom) always lives in
// the Footer, the INDEX tier (token Bloom, per-block trace Blooms) either lives
// in f.index or is lazily loaded through f.loader (see footertier.go).
type Footer struct {
	// Meta is the decoded metadata document.
	Meta Meta

	size      int64
	footerLen int64
	blockRefs []BlockRef
	// traceBloom is the segment-level trace Bloom (summary tier).
	traceBloom     *textindex.Bloom
	tokenSaturated bool
	// index is the resident index tier (nil = not resident).
	index *FooterIndex
	// bloomOff/bloomLen locate the bloom area inside the object, so a Bloom can
	// be lazy-loaded with one ranged GET (absolute offsets).
	bloomOff int64
	bloomLen int64
	// loader resolves the index tier lazily; nil means "blooms are resident or
	// absent" (today's behaviour). It is immutable once the footer is shared.
	loader BloomLoader
}

// SummaryBytes estimates the heap held by the summary tier: the metadata
// document, the block table and the segment-level trace Bloom (the bulk of a
// merged footer). Caches use it to bound the summary cache by bytes.
func (f *Footer) SummaryBytes() int64 {
	if f == nil {
		return 0
	}
	n := int64(1024) // Meta and struct overhead, a conservative constant
	n += int64(len(f.blockRefs)) * int64(unsafe.Sizeof(BlockRef{}))
	n += int64(len(f.Meta.Blocks)) * 32 // BloomRef descriptors (index tier metadata)
	if f.traceBloom != nil {
		n += int64(f.traceBloom.Len()) + 64
	}
	return n
}

// IndexBytes estimates the heap held by the resident index tier: the segment
// token Bloom plus every per-block trace Bloom (a saturated token Bloom alone can
// reach 2 MiB). It is 0 when the index tier is not resident.
func (f *Footer) IndexBytes() int64 {
	if f == nil {
		return 0
	}
	return f.index.Bytes()
}

// MemoryBytes estimates the heap held by the parsed footer: SummaryBytes plus the
// resident IndexBytes (a saturated token Bloom plus a trace Bloom can reach a few
// MiB per segment). Caches use it to bound their memory by bytes instead of by
// entry count.
func (f *Footer) MemoryBytes() int64 {
	if f == nil {
		return 0
	}
	return f.SummaryBytes() + f.IndexBytes()
}

// Size returns the size of the segment object the footer was read from.
func (f *Footer) Size() int64 { return f.size }

// FooterLen returns the footer length in bytes as recorded in the trailer (the
// same value the manifest stores in chunk_manifest.footer_len). It is the exact
// length a ReadFooter call with WithFooterLen(f.FooterLen()) reads in one range
// GET.
func (f *Footer) FooterLen() int64 {
	if f == nil {
		return 0
	}
	return f.footerLen
}

// AllBlocks returns all blocks of the segment in file (time) order.
func (f *Footer) AllBlocks() []BlockRef {
	if f == nil {
		return nil
	}
	out := make([]BlockRef, len(f.blockRefs))
	copy(out, f.blockRefs)
	return out
}

// MayContainTrace reports whether the segment may contain the given trace id.
// It is true when the segment has no usable segment-level trace Bloom or the
// id is malformed (never prune on uncertainty).
func (f *Footer) MayContainTrace(id kernel.TraceID) bool {
	if f == nil || f.traceBloom == nil || id == "" {
		return true
	}
	key, ok := traceKey(id)
	if !ok {
		return true
	}
	return f.traceBloom.MayContain(key)
}

// ReadOption adjusts one ReadFooter call (F1, docs/glseg.md §3.4; F2 tiers).
type ReadOption func(*readOptions)

// readOptions holds the optional hints of a ReadFooter call.
type readOptions struct {
	footerLen int64
	// keepIndex is false when the caller only needs the summary tier (F2).
	keepIndex bool
	// rawFooter receives the exact footer+trailer bytes that were read, for the
	// disk L2 (F2).
	rawFooter func([]byte)
}

// WithFooterIndex selects whether the INDEX tier of the footer (the segment token
// Bloom and the per-block trace Blooms) is parsed into memory (docs/perf-design.md
// §2 F2). The default is true, i.e. today's behaviour: ReadFooter returns a fully
// resident footer and MayContainAllTokens/SelectBlocks need no loader.
//
// With WithFooterIndex(false) only the SUMMARY tier is parsed (Meta, block table,
// segment-level trace Bloom), the blossom area offset is recorded
// (Footer.BloomArea) and the cache installs a BloomLoader, so a later keyword or
// trace query fetches exactly the Bloom it needs with one ranged GET. Skipping
// the parse also skips copying the bit arrays out of the footer.
func WithFooterIndex(keep bool) ReadOption {
	return func(o *readOptions) { o.keepIndex = keep }
}

// WithRawFooter hands the exact footer+trailer bytes (footer_len + 16 bytes, the
// range a hinted ReadFooter reads) to fn after the footer CRC was verified. The
// disk L2 persists them verbatim (docs/perf-design.md §2 F2).
func WithRawFooter(fn func([]byte)) ReadOption {
	return func(o *readOptions) { o.rawFooter = fn }
}

// WithFooterLen tells ReadFooter the exact footer length recorded in the
// manifest (chunk_manifest.footer_len, glseg.Meta.FooterLen). A positive hint
// that fits the object replaces the speculative TailReadBytes read and the
// follow-up read with ONE range GET of the footer plus trailer; the 16-byte
// header is checked by a concurrent range GET (R1-028), so the wall time is
// max(two GETs) instead of their sum.
//
// A stale or wrong hint never fails a read: when the trailer reports another
// footer length the reader transparently falls back to the speculative path.
// n <= 0, a hint that cannot fit the object, or a hint above maxFooterLen (the
// limit the speculative path enforces on the trailer) means "unknown": the hint
// is IGNORED, so a corrupt manifest row can never turn into a multi-GiB range
// GET or allocation (docs/perf-design.md §2 F1).
func WithFooterLen(n int64) ReadOption {
	return func(o *readOptions) { o.footerLen = n }
}

// tailReadWindow resolves TailReadBytes (0/negative means the default).
func tailReadWindow() int64 {
	if TailReadBytes <= 0 {
		return defaultTailReadBytes
	}
	return TailReadBytes
}

// ReadFooter reads and validates the footer of the segment behind r.
//
// Without a footer length hint it performs one speculative Range GET of the
// trailing TailReadBytes and a second one only when the footer does not fit in
// the first (docs/glseg.md §3.4). With WithFooterLen it reads exactly the footer
// and its trailer in one Range GET. The 16-byte header is verified (magic and
// format version) on every read (R1-028): when the footer read does not reach
// the beginning of the object, it is issued CONCURRENTLY with the footer read,
// and both must succeed. The cap only matters once per segment because callers
// cache parsed footers (see segread.FooterCache).
func ReadFooter(ctx context.Context, r RangeReader, opts ...ReadOption) (*Footer, error) {
	if r == nil {
		return nil, fmt.Errorf("glseg: nil RangeReader")
	}
	o := newReadOptions(opts)
	size := r.Size()
	if size < HeaderSize+TrailerSize {
		return nil, fmt.Errorf("%w: object too small (%d bytes)", ErrNotGlseg, size)
	}
	// The exact read only pays off for objects larger than the speculative
	// window; for smaller ones the whole object fits in one GET anyway, and a
	// hint read that starts after byte 0 would cost a second GET for the header.
	// The hint is bounded by maxFooterLen — the same limit parseTrailer enforces on
	// the footer length read from the trailer — so a corrupt/stale manifest hint
	// (e.g. 3 GiB) can never become a multi-GiB range GET/allocation. An
	// out-of-range hint is ignored (speculative path), never an error (D1).
	if n := o.footerLen; n > 0 && n <= maxFooterLen && n <= size-HeaderSize-TrailerSize && size > tailReadWindow() {
		return readFooterExact(ctx, r, size, n, o)
	}
	return readFooterSpeculative(ctx, r, size, nil, o)
}

// newReadOptions applies opts over the documented defaults (the index tier is
// kept unless a caller asks for the summary only).
func newReadOptions(opts []ReadOption) readOptions {
	o := readOptions{keepIndex: true}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

// headerCheck is one in-flight header verification (R1-028). Its result channel
// is buffered, so the goroutine always exits even when the caller stopped early
// (e.g. the footer read failed first): there is no goroutine leak.
type headerCheck struct{ result chan error }

// startHeaderCheck issues the 16-byte header Range GET for hdrCheck in the
// background so it overlaps the footer read.
func startHeaderCheck(ctx context.Context, r RangeReader) *headerCheck {
	h := &headerCheck{result: make(chan error, 1)}
	go func() { h.result <- verifyHeader(ctx, r) }()
	return h
}

// wait returns the header verification result (nil when no check was issued).
func (h *headerCheck) wait() error {
	if h == nil {
		return nil
	}
	return <-h.result
}

// readFooterSpeculative is the hint-less footer read: tail window first, one
// follow-up read when the footer does not fit. hdr is an already in-flight
// header check that a caller (the exact path falling back on a stale hint)
// started; nil means "start it when needed".
func readFooterSpeculative(ctx context.Context, r RangeReader, size int64, hdr *headerCheck, o readOptions) (*Footer, error) {
	tailLen := tailReadWindow()
	if tailLen > size {
		tailLen = size
	}
	tailOff := size - tailLen
	// R1-028: when the tail window does not reach the object start, the 16-byte
	// header GET is issued BEFORE the tail read so both are in flight together
	// (the wall time is max, not sum). The goroutine always exits through the
	// buffered result channel, even when a caller stops waiting below.
	if tailOff > 0 && hdr == nil {
		hdr = startHeaderCheck(ctx, r)
	}
	tail, err := r.ReadRange(ctx, tailOff, tailLen)
	if err != nil {
		return nil, fmt.Errorf("glseg: read tail: %w", err)
	}
	if int64(len(tail)) != tailLen {
		return nil, fmt.Errorf("%w: short tail read", ErrCorrupt)
	}
	if tailOff == 0 {
		// The tail read covers the whole header; no extra check is needed (a
		// check started by a caller that fell back from a stale hint is moot).
		hdr = nil
		if err := checkHeaderBytes(tail[0:HeaderSize]); err != nil {
			return nil, err
		}
	}

	trailer := tail[tailLen-TrailerSize:]
	footerLen, wantCRC, err := parseTrailer(trailer)
	if err != nil {
		return nil, err
	}
	if footerLen > size-HeaderSize-TrailerSize {
		return nil, fmt.Errorf("%w: footer length %d exceeds object size %d", ErrCorrupt, footerLen, size)
	}
	footerOff := size - TrailerSize - footerLen
	var footer []byte
	if footerOff >= tailOff {
		footer = tail[footerOff-tailOff : tailLen-TrailerSize]
	} else {
		footer, err = r.ReadRange(ctx, footerOff, footerLen)
		if err != nil {
			return nil, fmt.Errorf("glseg: read footer: %w", err)
		}
		if int64(len(footer)) != footerLen {
			return nil, fmt.Errorf("%w: short footer read", ErrCorrupt)
		}
	}
	// The tail read covers the header for small objects only; hdr (started above
	// when tailOff > 0) verifies it otherwise (R1-028: a garbage object with a
	// fabricated trailer must not be accepted just because it is bigger than the
	// tail read). finishFooter waits for it, so both reads must succeed.
	return finishFooter(size, footer, trailer, footerLen, wantCRC, footerOff, hdr, o)
}

// readFooterExact reads a hinted footer in ONE range GET of [size-16-n, size)
// (footer plus trailer) and verifies the header concurrently. A trailer that
// reports another footer length means the hint is stale, and the read falls back
// to the speculative path reusing the in-flight header check.
func readFooterExact(ctx context.Context, r RangeReader, size, n int64, o readOptions) (*Footer, error) {
	// ReadFooter only reaches this path with n <= size-HeaderSize-TrailerSize, so
	// off is at least HeaderSize and the header is never inside the range.
	off := size - TrailerSize - n
	hdr := startHeaderCheck(ctx, r)
	data, err := r.ReadRange(ctx, off, n+TrailerSize)
	if err != nil {
		return nil, fmt.Errorf("glseg: read footer: %w", err)
	}
	if int64(len(data)) != n+TrailerSize {
		return nil, fmt.Errorf("%w: short footer read", ErrCorrupt)
	}
	trailer := data[len(data)-TrailerSize:]
	footerLen, wantCRC, err := parseTrailer(trailer)
	if err != nil {
		return nil, err
	}
	if footerLen != n {
		// Stale hint (too small, too large, or a rewritten object): fall back to
		// the speculative path. The header check already in flight is reused, so
		// a wrong hint costs no extra header GET.
		return readFooterSpeculative(ctx, r, size, hdr, o)
	}
	return finishFooter(size, data[:len(data)-TrailerSize], trailer, footerLen, wantCRC, off, hdr, o)
}

// parseTrailer validates the fixed trailer fields that do not depend on the
// object size and returns the footer length and its expected CRC-32C.
func parseTrailer(trailer []byte) (footerLen int64, wantCRC uint32, err error) {
	if string(trailer[12:16]) != Magic {
		return 0, 0, fmt.Errorf("%w: bad trailer magic", ErrNotGlseg)
	}
	if version := binary.LittleEndian.Uint16(trailer[8:10]); version != FormatVersion {
		return 0, 0, fmt.Errorf("%w: trailer version %d", ErrUnsupportedVersion, version)
	}
	footerLen = int64(binary.LittleEndian.Uint32(trailer[0:4]))
	wantCRC = binary.LittleEndian.Uint32(trailer[4:8])
	if footerLen < 4 {
		return 0, 0, fmt.Errorf("%w: footer length %d", ErrCorrupt, footerLen)
	}
	if footerLen > maxFooterLen {
		return 0, 0, fmt.Errorf("%w: footer length %d exceeds the limit %d", ErrCorrupt, footerLen, maxFooterLen)
	}
	return footerLen, wantCRC, nil
}

// finishFooter validates the footer CRC, waits for the concurrent header check
// and parses the metadata document, the block table and the Bloom filters.
// footerLen is the length recorded in the trailer, footerOff is the footer's
// object offset and trailer is the 16-byte trailer that was read (it is handed to
// the optional raw-footer sink of the disk L2). o selects the tiers to parse.
func finishFooter(size int64, footer, trailer []byte, footerLen int64, wantCRC uint32, footerOff int64, hdr *headerCheck, o readOptions) (*Footer, error) {
	if got := crc32.Checksum(footer, castagnoli); got != wantCRC {
		return nil, fmt.Errorf("%w: footer crc mismatch (got %08x want %08x)", ErrCorrupt, got, wantCRC)
	}
	// Both reads must finish and succeed (R1-028). Waiting here keeps the wall
	// time at max(footer, header) instead of their sum. A footer parsed from the
	// disk L2 (ParseFooterBytes) was verified when it was read from the object.
	if err := hdr.wait(); err != nil {
		return nil, err
	}
	if o.rawFooter != nil {
		raw := make([]byte, 0, len(footer)+TrailerSize)
		raw = append(raw, footer...)
		raw = append(raw, trailer...)
		o.rawFooter(raw)
	}

	metaLen := int64(binary.LittleEndian.Uint32(footer[0:4]))
	if metaLen == 0 || metaLen > maxMetaLen || metaLen > footerLen-4 {
		return nil, fmt.Errorf("%w: meta length %d", ErrCorrupt, metaLen)
	}
	var meta Meta
	if err := json.Unmarshal(footer[4:4+metaLen], &meta); err != nil {
		return nil, fmt.Errorf("%w: meta json: %v", ErrCorrupt, err)
	}
	if meta.FormatVersion != FormatVersion {
		return nil, fmt.Errorf("%w: meta version %d", ErrUnsupportedVersion, meta.FormatVersion)
	}
	if !meta.Kind.Valid() {
		return nil, fmt.Errorf("%w: unknown kind %q", ErrCorrupt, meta.Kind)
	}
	if meta.Codec != CodecZstd {
		return nil, fmt.Errorf("%w: unsupported codec %q", ErrCorrupt, meta.Codec)
	}
	bloomArea := footer[4+metaLen:]

	meta.FooterLen = footerLen
	f := &Footer{
		Meta:      meta,
		size:      size,
		footerLen: footerLen,
		// The bloom area starts after the 4-byte meta length and the meta
		// document (docs/glseg.md §3.3). Storing its ABSOLUTE position lets a
		// later need fetch exactly one Bloom with one ranged GET (F2).
		bloomOff: footerOff + 4 + metaLen,
		bloomLen: int64(len(bloomArea)),
		loader:   nil,
	}
	var err error
	if f.blockRefs, err = parseBlockTable(&meta, footerOff, bloomArea); err != nil {
		return nil, err
	}
	// The segment-level trace Bloom is part of the summary tier: every trace
	// query needs it (docs/perf-design.md §2 F2).
	if f.traceBloom, err = parseBloomRef(bloomArea, meta.Blooms.Trace); err != nil {
		return nil, fmt.Errorf("glseg: trace bloom: %w", err)
	}
	if meta.Blooms.Token != nil {
		f.tokenSaturated = meta.Blooms.Token.Saturated || meta.Blooms.Token.Len == 0
	}
	if !o.keepIndex {
		// Summary-only read: the index tier is fetched on demand through the
		// BloomLoader the cache installs, so its bytes are neither copied nor
		// accounted here.
		return f, nil
	}
	idx := &FooterIndex{Saturated: f.tokenSaturated, Blocks: make([]*textindex.Bloom, len(meta.Blocks))}
	if meta.Blooms.Token != nil && meta.Blooms.Token.Len > 0 {
		if idx.TokenIdx, err = parseTokenIndexRef(bloomArea, meta.Blooms.Token, len(meta.Blocks)); err != nil {
			return nil, fmt.Errorf("glseg: token index: %w", err)
		}
	}
	for i := range meta.Blocks {
		ref := meta.Blocks[i].TraceBloom
		if ref == nil {
			continue
		}
		bl, err := parseBloomRef(bloomArea, ref)
		if err != nil {
			return nil, fmt.Errorf("glseg: block %d trace bloom: %w", i, err)
		}
		idx.Blocks[i] = bl
	}
	f.index = idx
	return f, nil
}

// ParseFooterBytes parses a footer that was already read from the object as the
// exact footer+trailer byte range [size-TrailerSize-footerLen, size). It is what
// ReadFooter does after the GET, exposed so the disk L2 can re-validate (trailer
// magic/version, footer length bound, footer CRC) and parse a persisted footer
// without touching the object store (docs/perf-design.md §2 F2).
//
// The 16-byte object header is NOT re-read here: it was verified when the bytes
// were first read (R1-028 covers the footer-cache MISS path) and the segment is
// immutable. opts select the tiers, exactly like ReadFooter.
func ParseFooterBytes(size int64, data []byte, opts ...ReadOption) (*Footer, error) {
	o := newReadOptions(opts)
	if size < HeaderSize+TrailerSize {
		return nil, fmt.Errorf("%w: object too small (%d bytes)", ErrNotGlseg, size)
	}
	if int64(len(data)) < TrailerSize+4 {
		return nil, fmt.Errorf("%w: footer bytes too short (%d)", ErrCorrupt, len(data))
	}
	trailer := data[len(data)-TrailerSize:]
	footerLen, wantCRC, err := parseTrailer(trailer)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != footerLen+TrailerSize {
		return nil, fmt.Errorf("%w: footer bytes %d != footer length %d + trailer", ErrCorrupt, len(data), footerLen)
	}
	if footerLen > size-HeaderSize-TrailerSize {
		return nil, fmt.Errorf("%w: footer length %d exceeds object size %d", ErrCorrupt, footerLen, size)
	}
	footerOff := size - TrailerSize - footerLen
	return finishFooter(size, data[:len(data)-TrailerSize], trailer, footerLen, wantCRC, footerOff, nil, o)
}

// verifyHeader reads and validates the fixed 16-byte segment header
// (magic "GLSG", format version, flags, reserved).
func verifyHeader(ctx context.Context, r RangeReader) error {
	head, err := r.ReadRange(ctx, 0, HeaderSize)
	if err != nil {
		return fmt.Errorf("glseg: read header: %w", err)
	}
	if int64(len(head)) != HeaderSize {
		return fmt.Errorf("%w: short header read", ErrCorrupt)
	}
	return checkHeaderBytes(head)
}

// checkHeaderBytes validates an already-read 16-byte header. It is shared by the
// speculative tail read (when the whole segment fits into it) and verifyHeader.
func checkHeaderBytes(head []byte) error {
	if len(head) < HeaderSize {
		return fmt.Errorf("%w: short header", ErrCorrupt)
	}
	if string(head[0:4]) != Magic {
		return fmt.Errorf("%w: bad header magic", ErrNotGlseg)
	}
	if version := binary.LittleEndian.Uint16(head[4:6]); version != FormatVersion {
		return fmt.Errorf("%w: header version %d", ErrUnsupportedVersion, version)
	}
	return nil
}

// parseBlockTable validates the block table against the footer position and
// converts it into BlockRefs.
func parseBlockTable(meta *Meta, footerOff int64, bloomArea []byte) ([]BlockRef, error) {
	n := len(meta.Blocks)
	if n == 0 || n > maxBlockCount {
		return nil, fmt.Errorf("%w: block count %d", ErrCorrupt, n)
	}
	refs := make([]BlockRef, 0, n)
	var rows int64
	var prevMax int64
	for i, b := range meta.Blocks {
		if b.Off < HeaderSize || b.Len <= 0 || b.Len > MaxBlockCompBytes || b.Raw <= 0 || b.Raw > MaxBlockRawBytes {
			return nil, fmt.Errorf("%w: block %d has invalid offsets (off=%d len=%d raw=%d)", ErrCorrupt, i, b.Off, b.Len, b.Raw)
		}
		// Subtraction-based check: b.Off+BlockHeaderSize+b.Len overflows int64
		// for a hostile b.Off and would then pass a naive comparison.
		if b.Off > footerOff-BlockHeaderSize || b.Len > footerOff-BlockHeaderSize-b.Off {
			return nil, fmt.Errorf("%w: block %d overlaps the footer", ErrCorrupt, i)
		}
		if b.Rows <= 0 || b.Rows > MaxBlockRows {
			return nil, fmt.Errorf("%w: block %d has invalid row count %d", ErrCorrupt, i, b.Rows)
		}
		if b.MinTsUS > b.MaxTsUS {
			return nil, fmt.Errorf("%w: block %d has inverted time range", ErrCorrupt, i)
		}
		if i > 0 && b.MinTsUS < prevMax {
			return nil, fmt.Errorf("%w: block %d overlaps the previous block in time", ErrCorrupt, i)
		}
		prevMax = b.MaxTsUS
		rows += b.Rows
		refs = append(refs, BlockRef{
			Index:     i,
			Offset:    b.Off,
			CompLen:   b.Len,
			RawLen:    b.Raw,
			Rows:      int(b.Rows),
			MinTsUS:   b.MinTsUS,
			MaxTsUS:   b.MaxTsUS,
			LevelMask: b.LevelMask,
			Instances: b.Instances,
		})
	}
	if meta.Rows != rows {
		return nil, fmt.Errorf("%w: meta rows %d != block rows %d", ErrCorrupt, meta.Rows, rows)
	}
	var rawBytes int64
	for i := range meta.Blocks {
		rawBytes += meta.Blocks[i].Raw
	}
	if meta.RawBytes != rawBytes {
		return nil, fmt.Errorf("%w: meta raw_bytes %d != block raw bytes %d", ErrCorrupt, meta.RawBytes, rawBytes)
	}
	if meta.MinTsUS > meta.MaxTsUS || meta.MinRecvUS > meta.MaxRecvUS {
		return nil, fmt.Errorf("%w: inverted time ranges", ErrCorrupt)
	}
	if meta.MinTsUS != refs[0].MinTsUS || meta.MaxTsUS != refs[len(refs)-1].MaxTsUS {
		return nil, fmt.Errorf("%w: meta time range does not match the block table", ErrCorrupt)
	}
	return refs, nil
}

// parseBloomRef validates ref and wraps the referenced bit array.
func parseBloomRef(area []byte, ref *BloomRef) (*textindex.Bloom, error) {
	if ref == nil {
		return nil, nil
	}
	if ref.Off < 0 || ref.Len < 0 || ref.Off > int64(len(area)) || ref.Len > int64(len(area))-ref.Off {
		return nil, fmt.Errorf("%w: bloom range [%d,%d) outside area of %d bytes", ErrCorrupt, ref.Off, ref.Off+ref.Len, len(area))
	}
	if ref.Len == 0 {
		// A zero-length bloom (saturated token bloom) carries no bits.
		return nil, nil
	}
	// Copy the bit array out of the footer (and therefore out of the speculative
	// tail read buffer). textindex.FromBytes does not copy, so a cached Footer
	// would otherwise pin the whole 256 KiB tail read for every segment, while
	// MemoryBytes only accounts for the Bloom sizes (HI-09). A right-sized copy
	// also makes the cache accounting exact.
	bits := make([]byte, ref.Len)
	copy(bits, area[ref.Off:ref.Off+ref.Len])
	bl, err := textindex.FromBytes(ref.K, bits)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	return bl, nil
}

func parseTokenIndexRef(area []byte, ref *BloomRef, numBlocks int) (*TokenIndex, error) {
	if ref == nil {
		return nil, nil
	}
	if ref.Off < 0 || ref.Len < 0 || ref.Off > int64(len(area)) || ref.Len > int64(len(area))-ref.Off {
		return nil, fmt.Errorf("%w: token index range [%d,%d) outside area of %d bytes", ErrCorrupt, ref.Off, ref.Off+ref.Len, len(area))
	}
	if ref.Len == 0 {
		return nil, nil
	}
	return ParseTokenIndex(*ref, area[ref.Off:ref.Off+ref.Len], numBlocks)
}

// FetchOption adjusts one block fetch (FetchBlocks, ReadLogBlocks and
// ReadSpanBlocks).
type FetchOption func(*fetchOptions)

// fetchOptions holds the optional knobs of one block fetch.
type fetchOptions struct {
	coalesceGap int64
}

// WithCoalesceGap overrides CoalesceGapBytes for one block fetch: adjacent
// blocks whose unused gap is at most n bytes are fetched with ONE ranged GET.
// A negative value is clamped to 0 (only touching blocks are coalesced). The
// global CoalesceGapBytes stays the default, so callers that pass no option are
// unaffected (docs/perf-design.md §3 Q1: query.coalesce_gap_bytes).
func WithCoalesceGap(n int64) FetchOption {
	if n < 0 {
		n = 0
	}
	return func(o *fetchOptions) { o.coalesceGap = n }
}

// resolveFetchOptions applies opts over the documented defaults.
func resolveFetchOptions(opts []FetchOption) fetchOptions {
	o := fetchOptions{coalesceGap: CoalesceGapBytes}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.coalesceGap < 0 {
		o.coalesceGap = 0
	}
	return o
}

// RawBlockGroup is one coalesced range read: the object bytes
// [Off, Off+len(Data)) and the blocks that live in them.
type RawBlockGroup struct {
	// Off is the object offset of Data[0].
	Off int64
	// Data is the fetched byte range (owned by the caller, never mutated).
	Data []byte
	// Blocks are the blocks whose frames lie in Data, in file order.
	Blocks []BlockRef
}

// RawBlocks is the I/O half of a block read (FetchBlocks): the bytes of one or
// more coalesced range GETs plus the blocks they contain, in file order.
//
// It separates the network phase from the CPU phase so a reader can hold an I/O
// slot only for the GET and decode in a separate pool (docs/perf-design.md §3
// Q1). DecodeLogBlocks / DecodeSpanBlocks consume it; a RawBlocks is read-only
// afterwards, so one value may be decoded once per goroutine.
type RawBlocks struct {
	// Groups are the range reads in file order.
	Groups []RawBlockGroup
	// Blocks is every block of the read in file order (the concatenation of the
	// group block lists); decoders use it to preallocate their result.
	Blocks []BlockRef
	// Bytes is the number of payload bytes the range reads returned.
	Bytes int64
}

// FetchBlocks performs the range GETs of the given blocks (I/O only). Adjacent
// blocks whose unused gap is at most the coalesce gap (CoalesceGapBytes unless
// WithCoalesceGap is given) are fetched with a single range read. Block
// references are validated against the reader limits before any read, so a
// hostile footer can never request a huge allocation (R1-020).
//
// A read failure is returned wrapped with "glseg: read blocks" and a short read
// yields ErrCorrupt; callers that need the decoded rows use ReadLogBlocks or
// ReadSpanBlocks, which compose FetchBlocks with the matching decoder.
func FetchBlocks(ctx context.Context, r RangeReader, blocks []BlockRef, opts ...FetchOption) (*RawBlocks, error) {
	if err := validateBlockRefs(blocks); err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("glseg: nil RangeReader")
	}
	out := &RawBlocks{Blocks: nil}
	if len(blocks) == 0 {
		return out, nil
	}
	if len(blocks) > maxBlockCount {
		return nil, fmt.Errorf("%w: too many blocks (%d)", ErrCorrupt, len(blocks))
	}
	o := resolveFetchOptions(opts)
	ordered := make([]BlockRef, len(blocks))
	copy(ordered, blocks)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Offset < ordered[j].Offset })
	out.Blocks = ordered

	size := r.Size()
	for i := 0; i < len(ordered); {
		groupOff := ordered[i].Offset
		groupEnd := ordered[i].end()
		j := i + 1
		for j < len(ordered) {
			b := ordered[j]
			if b.Offset <= groupEnd {
				// Overlapping/adjacent blocks: extend (defensive; writers never
				// overlap).
				if b.end() > groupEnd {
					groupEnd = b.end()
				}
				j++
				continue
			}
			if b.Offset-groupEnd > o.coalesceGap {
				break
			}
			groupEnd = b.end()
			j++
		}
		length := groupEnd - groupOff
		if length <= 0 || length > maxRangeRead {
			return nil, fmt.Errorf("%w: invalid range length %d", ErrCorrupt, length)
		}
		if groupOff < 0 || groupEnd > size {
			return nil, fmt.Errorf("%w: blocks [%d,%d) outside object of %d bytes", ErrCorrupt, groupOff, groupEnd, size)
		}
		data, err := r.ReadRange(ctx, groupOff, length)
		if err != nil {
			return nil, fmt.Errorf("glseg: read blocks: %w", err)
		}
		if int64(len(data)) != length {
			return nil, fmt.Errorf("%w: short block read", ErrCorrupt)
		}
		out.Groups = append(out.Groups, RawBlockGroup{Off: groupOff, Data: data, Blocks: ordered[i:j]})
		out.Bytes += length
		i = j
	}
	return out, nil
}

// DecodedBlock is the decoded rows of one block of a RawBlocks.
type DecodedBlock[T any] struct {
	// Block is the block the rows were decoded from.
	Block BlockRef
	// Rows are the decoded rows in file order.
	Rows []T
}

// DecodeLogBlocksFiltered verifies and decodes the log blocks in raw, pushing
// flt down into the columnar decoder so non-matching rows never decompress cold
// columns or allocate domain structs.
func DecodeLogBlocksFiltered(raw *RawBlocks, flt LogRowFilter) ([]DecodedBlock[logdomain.LogRecord], error) {
	if raw == nil {
		return nil, fmt.Errorf("glseg: nil RawBlocks")
	}
	out := make([]DecodedBlock[logdomain.LogRecord], 0, len(raw.Blocks))
	if len(raw.Blocks) == 0 {
		return out, nil
	}
	for _, g := range raw.Groups {
		for _, b := range g.Blocks {
			payload, rows, err := verifyBlockPayload(g.Data, g.Off, b)
			if err != nil {
				return nil, err
			}
			recs, err := decodeLogBlockFiltered(payload, rows, flt)
			if err != nil {
				return nil, fmt.Errorf("glseg: block %d: %w", b.Index, err)
			}
			out = append(out, DecodedBlock[logdomain.LogRecord]{Block: b, Rows: recs})
		}
	}
	return out, nil
}

// DecodeLogBlocks decodes all log rows of a fetched block read (CPU only).
func DecodeLogBlocks(raw *RawBlocks) ([]DecodedBlock[logdomain.LogRecord], error) {
	return DecodeLogBlocksFiltered(raw, LogRowFilter{})
}

// DecodeRawLogBlocks verifies and decodes all log rows in raw into RawLogRow
// (keeping Fields as raw JSON bytes) for zero-JSON Compactor streaming merges.
func DecodeRawLogBlocks(raw *RawBlocks) ([]DecodedBlock[RawLogRow], error) {
	if raw == nil {
		return nil, fmt.Errorf("glseg: nil RawBlocks")
	}
	out := make([]DecodedBlock[RawLogRow], 0, len(raw.Blocks))
	if len(raw.Blocks) == 0 {
		return out, nil
	}
	for _, g := range raw.Groups {
		for _, b := range g.Blocks {
			payload, rows, err := verifyBlockPayload(g.Data, g.Off, b)
			if err != nil {
				return nil, err
			}
			recs, err := decodeRawLogBlock(payload, rows)
			if err != nil {
				return nil, fmt.Errorf("glseg: block %d: %w", b.Index, err)
			}
			out = append(out, DecodedBlock[RawLogRow]{Block: b, Rows: recs})
		}
	}
	return out, nil
}

// DecodeSpanBlocksFiltered verifies and decodes the span blocks in raw with
// columnar predicate pushdown.
func DecodeSpanBlocksFiltered(raw *RawBlocks, flt SpanRowFilter) ([]DecodedBlock[tracingdomain.Span], error) {
	if raw == nil {
		return nil, fmt.Errorf("glseg: nil RawBlocks")
	}
	out := make([]DecodedBlock[tracingdomain.Span], 0, len(raw.Blocks))
	if len(raw.Blocks) == 0 {
		return out, nil
	}
	for _, g := range raw.Groups {
		for _, b := range g.Blocks {
			payload, rows, err := verifyBlockPayload(g.Data, g.Off, b)
			if err != nil {
				return nil, err
			}
			spans, err := decodeSpanBlockFiltered(payload, rows, flt)
			if err != nil {
				return nil, fmt.Errorf("glseg: block %d: %w", b.Index, err)
			}
			out = append(out, DecodedBlock[tracingdomain.Span]{Block: b, Rows: spans})
		}
	}
	return out, nil
}

// DecodeSpanBlocks decodes all span rows of a fetched block read (CPU only).
func DecodeSpanBlocks(raw *RawBlocks) ([]DecodedBlock[tracingdomain.Span], error) {
	return DecodeSpanBlocksFiltered(raw, SpanRowFilter{})
}

// DecodeRawSpanBlocks verifies and decodes all span rows in raw into RawSpanRow
// (keeping Attrs as raw JSON bytes) for zero-JSON Compactor streaming merges.
func DecodeRawSpanBlocks(raw *RawBlocks) ([]DecodedBlock[RawSpanRow], error) {
	if raw == nil {
		return nil, fmt.Errorf("glseg: nil RawBlocks")
	}
	out := make([]DecodedBlock[RawSpanRow], 0, len(raw.Blocks))
	if len(raw.Blocks) == 0 {
		return out, nil
	}
	for _, g := range raw.Groups {
		for _, b := range g.Blocks {
			payload, rows, err := verifyBlockPayload(g.Data, g.Off, b)
			if err != nil {
				return nil, err
			}
			spans, err := decodeRawSpanBlock(payload, rows)
			if err != nil {
				return nil, fmt.Errorf("glseg: block %d: %w", b.Index, err)
			}
			out = append(out, DecodedBlock[RawSpanRow]{Block: b, Rows: spans})
		}
	}
	return out, nil
}

// ReadLogBlocks reads and decodes the given log blocks.
func ReadLogBlocks(ctx context.Context, r RangeReader, blocks []BlockRef, opts ...FetchOption) ([]logdomain.LogRecord, error) {
	return ReadLogBlocksFiltered(ctx, r, blocks, LogRowFilter{}, opts...)
}

// ReadLogBlocksFiltered reads and decodes the given log blocks with columnar
// predicate pushdown and late materialization.
func ReadLogBlocksFiltered(ctx context.Context, r RangeReader, blocks []BlockRef, flt LogRowFilter, opts ...FetchOption) ([]logdomain.LogRecord, error) {
	raw, err := FetchBlocks(ctx, r, blocks, opts...)
	if err != nil {
		return nil, err
	}
	decoded, err := DecodeLogBlocksFiltered(raw, flt)
	if err != nil {
		return nil, err
	}
	var out []logdomain.LogRecord
	for _, d := range decoded {
		out = append(out, d.Rows...)
	}
	return out, nil
}

// ReadSpanBlocks reads and decodes the given span blocks.
func ReadSpanBlocks(ctx context.Context, r RangeReader, blocks []BlockRef, opts ...FetchOption) ([]tracingdomain.Span, error) {
	raw, err := FetchBlocks(ctx, r, blocks, opts...)
	if err != nil {
		return nil, err
	}
	decoded, err := DecodeSpanBlocks(raw)
	if err != nil {
		return nil, err
	}
	out := make([]tracingdomain.Span, 0, preallocRows(blocks))
	for _, d := range decoded {
		out = append(out, d.Rows...)
	}
	return out, nil
}

// ReadRawLogBlocks reads and decodes the given log blocks into RawLogRow.
func ReadRawLogBlocks(ctx context.Context, r RangeReader, blocks []BlockRef, opts ...FetchOption) ([]RawLogRow, error) {
	raw, err := FetchBlocks(ctx, r, blocks, opts...)
	if err != nil {
		return nil, err
	}
	decoded, err := DecodeRawLogBlocks(raw)
	if err != nil {
		return nil, err
	}
	out := make([]RawLogRow, 0, preallocRows(blocks))
	for _, d := range decoded {
		out = append(out, d.Rows...)
	}
	return out, nil
}

// ReadRawSpanBlocks reads and decodes the given span blocks into RawSpanRow.
func ReadRawSpanBlocks(ctx context.Context, r RangeReader, blocks []BlockRef, opts ...FetchOption) ([]RawSpanRow, error) {
	raw, err := FetchBlocks(ctx, r, blocks, opts...)
	if err != nil {
		return nil, err
	}
	decoded, err := DecodeRawSpanBlocks(raw)
	if err != nil {
		return nil, err
	}
	out := make([]RawSpanRow, 0, preallocRows(blocks))
	for _, d := range decoded {
		out = append(out, d.Rows...)
	}
	return out, nil
}

// preallocRows guesses the result size, capped to keep hostile metadata from
// forcing a huge allocation before any block is validated.
func preallocRows(blocks []BlockRef) int {
	const capPrealloc = 1 << 16
	n := 0
	for _, b := range blocks {
		if b.Rows <= 0 {
			continue
		}
		if n > capPrealloc-b.Rows {
			return capPrealloc
		}
		n += b.Rows
	}
	if n > capPrealloc {
		n = capPrealloc
	}
	return n
}

// validateBlockRef rejects block references that violate the reader limits
// before any allocation happens (R1-020).
func validateBlockRef(b BlockRef) error {
	if b.CompLen <= 0 || b.CompLen > MaxBlockCompBytes {
		return fmt.Errorf("%w: block %d has an invalid compressed length %d (max %d)",
			ErrCorrupt, b.Index, b.CompLen, MaxBlockCompBytes)
	}
	if b.Offset < 0 || b.Offset > math.MaxInt64-BlockHeaderSize-b.CompLen {
		return fmt.Errorf("%w: block %d has an invalid offset %d", ErrCorrupt, b.Index, b.Offset)
	}
	if b.RawLen <= 0 || b.RawLen > MaxBlockRawBytes {
		return fmt.Errorf("%w: block %d has an invalid raw length %d (max %d)",
			ErrCorrupt, b.Index, b.RawLen, MaxBlockRawBytes)
	}
	if b.Rows <= 0 || int64(b.Rows) > MaxBlockRows {
		return fmt.Errorf("%w: block %d has an invalid row count %d (max %d)",
			ErrCorrupt, b.Index, b.Rows, MaxBlockRows)
	}
	return nil
}

func validateBlockRefs(blocks []BlockRef) error {
	for _, b := range blocks {
		if err := validateBlockRef(b); err != nil {
			return err
		}
	}
	return nil
}

// VerifyBlockBytes validates one raw [BlockHeader + compressed payload] byte
// slice against b (header fields and CRC-32C). Caches call it before retaining
// fetched bytes so transient corruption never poisons an in-memory block cache.
func VerifyBlockBytes(b BlockRef, raw []byte) error {
	_, _, err := verifyBlockPayload(raw, b.Offset, b)
	return err
}

// verifyBlockPayload validates one block's 16-byte header and CRC-32C checksum
// against b and returns the verified compressed payload slice and row count.
func verifyBlockPayload(data []byte, dataOff int64, b BlockRef) ([]byte, int, error) {
	if err := validateBlockRef(b); err != nil {
		return nil, 0, err
	}
	start := b.Offset - dataOff
	if start < 0 || start > int64(len(data))-BlockHeaderSize || b.CompLen > int64(len(data))-BlockHeaderSize-start {
		return nil, 0, fmt.Errorf("%w: block %d outside its read range", ErrCorrupt, b.Index)
	}
	hdr := data[start : start+BlockHeaderSize]
	rawLen := int64(binary.LittleEndian.Uint32(hdr[0:4]))
	compLen := int64(binary.LittleEndian.Uint32(hdr[4:8]))
	rows := int64(binary.LittleEndian.Uint32(hdr[8:12]))
	wantCRC := binary.LittleEndian.Uint32(hdr[12:16])
	if rawLen != b.RawLen || compLen != b.CompLen || rows != int64(b.Rows) {
		return nil, 0, fmt.Errorf("%w: block %d header (raw=%d comp=%d rows=%d) disagrees with footer (raw=%d comp=%d rows=%d)",
			ErrCorrupt, b.Index, rawLen, compLen, rows, b.RawLen, b.CompLen, b.Rows)
	}
	payload := data[start+BlockHeaderSize : start+BlockHeaderSize+compLen]
	if got := crc32.Checksum(payload, castagnoli); got != wantCRC {
		return nil, 0, fmt.Errorf("%w: block %d crc mismatch (got %08x want %08x)", ErrCorrupt, b.Index, got, wantCRC)
	}
	return payload, int(rows), nil
}
