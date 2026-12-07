package glseg

// Streaming v2 columnar segment encoder (docs/perf-design.md §4, C2 + glseg v2).
//
// StreamEncoder serializes rows that are already in segment order — (ts_us, id)
// for logs and (start_us, trace_id, span_id) for spans — directly into
// independently compressed columnar blocks (hot/text/cold for logs, hot/cold
// for spans) and builds a block-level hashed inverted index (TokenIndex) plus
// per-block trace Blooms, level masks and instance lists.
//
// Both LogBuilder.Encode and SpanBuilder.Encode delegate to StreamEncoder after
// sorting, guaranteeing byte-for-byte identical output between batch and
// streaming paths.

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/cespare/xxhash/v2"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// ErrOutOfOrder is returned when a row passed to WriteLog/WriteSpan sorts
// before the previously written row. The streaming encoder appends blocks as it
// goes and cannot reorder them, so the caller must feed the final sort order.
var ErrOutOfOrder = errors.New("glseg: rows are not in segment order")

// maxStreamRawBytes bounds the estimated uncompressed size of one streamed
// segment (2 GiB). It is a variable so tests can exercise the limit without
// allocating 2 GiB.
var maxStreamRawBytes = maxInt32

// hashPair is the double-hashing pair of one Bloom key (used for trace Blooms).
type hashPair struct {
	h1 uint64
	h2 uint64
}

// pairSet is an open-addressing set of Bloom hash pairs (linear probing, grow
// at 3/4 load). Empty marker is h2 == 0 (textindex always sets low bit of h2).
type pairSet struct {
	slots []hashPair
	n     int
}

func (s *pairSet) len() int { return s.n }

func (s *pairSet) add(key []byte) {
	h1, h2 := textindex.BloomHashes(key)
	s.addHashed(hashPair{h1: h1, h2: h2})
}

func (s *pairSet) addHashed(h hashPair) bool {
	if h.h2 == 0 {
		h.h2 = 1
	}
	if len(s.slots) == 0 {
		s.slots = make([]hashPair, 16)
	} else if (s.n+1)*4 > len(s.slots)*3 {
		s.grow()
	}
	mask := uint64(len(s.slots) - 1)
	for i := h.h1 & mask; ; i = (i + 1) & mask {
		e := &s.slots[i]
		if e.h2 == 0 {
			*e = h
			s.n++
			return true
		}
		if *e == h {
			return false
		}
	}
}

func (s *pairSet) grow() {
	old := s.slots
	s.slots = make([]hashPair, len(old)*2)
	s.n = 0
	for _, e := range old {
		if e.h2 == 0 {
			continue
		}
		s.insert(e)
	}
}

func (s *pairSet) insert(h hashPair) {
	mask := uint64(len(s.slots) - 1)
	for i := h.h1 & mask; ; i = (i + 1) & mask {
		e := &s.slots[i]
		if e.h2 == 0 {
			*e = h
			s.n++
			return
		}
		if *e == h {
			return
		}
	}
}

func (s *pairSet) reset() {
	clear(s.slots)
	s.n = 0
}

func (s *pairSet) memoryBytes() int64 { return int64(len(s.slots)) * 16 }

func (s *pairSet) bloomAdd(b *textindex.Bloom) {
	for _, e := range s.slots {
		if e.h2 != 0 {
			b.AddHashed(e.h1, e.h2)
		}
	}
}

// StreamEncoder serializes already-sorted rows into one glseg v2 segment, block
// by block, with bounded memory.
type StreamEncoder struct {
	opts        Options
	kind        Kind
	w           *countingWriter
	meta        *Meta
	blooms      []*textindex.Bloom
	logScratch  logBlockScratch
	spanScratch spanBlockScratch
	tokScan     textindex.TokenScanner

	// Current block accumulator (only one of logRows/spanRows is used).
	logRows   []RawLogRow
	spanRows  []RawSpanRow
	accRaw    int64
	accMinTs  int64
	accMaxTs  int64
	accTraces pairSet
	accToks   u64Set // distinct token hashes of current block (logs only)

	// Segment-level index state.
	tokCapBytes    int64
	tokPairs       []tokBlockPair
	tokenSaturated bool
	tokenCount     int64
	segTraces      pairSet

	rows        int64
	rawTotal    int64
	first       bool
	wroteHeader bool
	closed      bool
	err         error
	closeMeta   *Meta
	closeSize   int64

	// Previous row key for order verification.
	havePrev  bool
	prevTs    int64
	prevID    int64
	prevTrace string
	prevSpan  string
}

// NewLogStreamEncoder returns a streaming encoder for a log segment.
func NewLogStreamEncoder(opts Options, w io.Writer) (*StreamEncoder, error) {
	return newStreamEncoder(KindLog, opts, w)
}

// NewSpanStreamEncoder returns a streaming encoder for a span segment.
func NewSpanStreamEncoder(opts Options, w io.Writer) (*StreamEncoder, error) {
	return newStreamEncoder(KindSpan, opts, w)
}

func newStreamEncoder(kind Kind, opts Options, w io.Writer) (*StreamEncoder, error) {
	if w == nil {
		return nil, fmt.Errorf("glseg: nil writer")
	}
	if !kind.Valid() {
		return nil, fmt.Errorf("glseg: invalid segment kind %q", string(kind))
	}
	o, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}
	meta := &Meta{
		FormatVersion: FormatVersion,
		Kind:          kind,
		SegmentID:     o.SegmentID,
		Service:       o.Service,
		BucketStartUS: o.BucketStartUS,
		CreatedUS:     o.CreatedUS,
		Codec:         CodecZstd,
		Source:        o.Source,
		MergedFrom:    o.MergedFrom,
	}
	if kind == KindLog {
		meta.Tokenizer = textindex.TokenizerVersion
		meta.LevelCounts = defaultLevelCounts()
	}
	return &StreamEncoder{
		opts:        o,
		kind:        kind,
		w:           &countingWriter{w: bufio.NewWriterSize(w, 256<<10)},
		meta:        meta,
		tokCapBytes: tokenBloomCapBytes,
		first:       true,
	}, nil
}

// WriteLog appends one log record in (ts_us, id) ascending order.
func (e *StreamEncoder) WriteLog(rec logdomain.LogRecord) error {
	if e.err != nil {
		return e.err
	}
	if e.closed {
		return fmt.Errorf("glseg: encoder already closed")
	}
	if e.kind != KindLog {
		return fmt.Errorf("glseg: WriteLog on a %q encoder", e.kind)
	}
	row, err := rawLogRowFromRecord(&rec)
	if err != nil {
		e.err = err
		return err
	}
	return e.WriteRawLog(row)
}

// WriteRawLog appends one RawLogRow directly (zero JSON encoding for Fields),
// in (ts_us, id) ascending order.
func (e *StreamEncoder) WriteRawLog(row RawLogRow) error {
	if e.err != nil {
		return e.err
	}
	if e.closed {
		return fmt.Errorf("glseg: encoder already closed")
	}
	if e.kind != KindLog {
		return fmt.Errorf("glseg: WriteRawLog on a %q encoder", e.kind)
	}
	if e.havePrev {
		if row.TsUS < e.prevTs || (row.TsUS == e.prevTs && int64(row.ID) < e.prevID) {
			return e.fail(fmt.Errorf("%w: log (%d,%d) before (%d,%d)",
				ErrOutOfOrder, row.TsUS, row.ID, e.prevTs, e.prevID))
		}
	}
	rowRaw := int64(estimateLogRowRawBytes(&row))
	if e.rawTotal+rowRaw > maxStreamRawBytes {
		return e.fail(fmt.Errorf("glseg: segment raw size exceeds %d bytes", maxStreamRawBytes))
	}

	if err := e.ensureHeader(); err != nil {
		return err
	}
	if len(e.logRows) > 0 && (e.accRaw+rowRaw > int64(e.opts.BlockRawBytes) || int64(len(e.logRows)) >= maxBlockRows) {
		if err := e.flushBlock(); err != nil {
			return err
		}
	}

	e.logRows = append(e.logRows, row)
	e.accRaw += rowRaw
	e.rawTotal += rowRaw
	e.rows++
	e.havePrev = true
	e.prevTs = row.TsUS
	e.prevID = int64(row.ID)

	e.updateTimeBounds(row.TsUS, row.RecvUS, len(e.logRows) == 1)
	if row.TraceID != "" {
		if k, ok := traceKey(row.TraceID); ok {
			e.segTraces.add(k)
			e.accTraces.add(k)
		}
	}
	e.meta.LevelCounts[row.Level.String()]++

	if !e.tokenSaturated {
		e.indexText(row.Msg)
		if row.HasError {
			e.indexText(row.ErrType)
			e.indexText(row.ErrMessage)
		}
	}
	return nil
}

// WriteSpan appends one span in (start_us, trace_id, span_id) ascending order.
func (e *StreamEncoder) WriteSpan(span tracingdomain.Span) error {
	if e.err != nil {
		return e.err
	}
	if e.closed {
		return fmt.Errorf("glseg: encoder already closed")
	}
	if e.kind != KindSpan {
		return fmt.Errorf("glseg: WriteSpan on a %q encoder", e.kind)
	}
	row, err := rawSpanRowFromSpan(&span)
	if err != nil {
		e.err = err
		return err
	}
	return e.WriteRawSpan(row)
}

// WriteRawSpan appends one RawSpanRow directly (zero JSON encoding for Attrs),
// in (start_us, trace_id, span_id) ascending order.
func (e *StreamEncoder) WriteRawSpan(row RawSpanRow) error {
	if e.err != nil {
		return e.err
	}
	if e.closed {
		return fmt.Errorf("glseg: encoder already closed")
	}
	if e.kind != KindSpan {
		return fmt.Errorf("glseg: WriteRawSpan on a %q encoder", e.kind)
	}
	tr, sp := string(row.TraceID), string(row.SpanID)
	if e.havePrev {
		if row.StartUS < e.prevTs ||
			(row.StartUS == e.prevTs && (tr < e.prevTrace || (tr == e.prevTrace && sp < e.prevSpan))) {
			return e.fail(fmt.Errorf("%w: span (%d,%s,%s) before (%d,%s,%s)",
				ErrOutOfOrder, row.StartUS, tr, sp, e.prevTs, e.prevTrace, e.prevSpan))
		}
	}
	rowRaw := int64(estimateSpanRowRawBytes(&row))
	if e.rawTotal+rowRaw > maxStreamRawBytes {
		return e.fail(fmt.Errorf("glseg: segment raw size exceeds %d bytes", maxStreamRawBytes))
	}

	if err := e.ensureHeader(); err != nil {
		return err
	}
	if len(e.spanRows) > 0 && (e.accRaw+rowRaw > int64(e.opts.BlockRawBytes) || int64(len(e.spanRows)) >= maxBlockRows) {
		if err := e.flushBlock(); err != nil {
			return err
		}
	}

	e.spanRows = append(e.spanRows, row)
	e.accRaw += rowRaw
	e.rawTotal += rowRaw
	e.rows++
	e.havePrev = true
	e.prevTs = row.StartUS
	e.prevTrace = tr
	e.prevSpan = sp

	e.updateTimeBounds(row.StartUS, row.RecvUS, len(e.spanRows) == 1)
	if row.TraceID != "" {
		if k, ok := traceKey(row.TraceID); ok {
			e.segTraces.add(k)
			e.accTraces.add(k)
		}
	}
	return nil
}

func (e *StreamEncoder) indexText(s string) {
	if s == "" {
		return
	}
	e.tokScan.ResetString(s)
	for {
		tok, ok := e.tokScan.Next()
		if !ok {
			return
		}
		e.accToks.add(xxhash.Sum64(tok))
	}
}

func (e *StreamEncoder) updateTimeBounds(ts, recv int64, firstInBlock bool) {
	if firstInBlock {
		e.accMinTs, e.accMaxTs = ts, ts
	} else {
		if ts < e.accMinTs {
			e.accMinTs = ts
		}
		if ts > e.accMaxTs {
			e.accMaxTs = ts
		}
	}
	if e.first {
		e.meta.MinTsUS, e.meta.MaxTsUS = ts, ts
		e.meta.MinRecvUS, e.meta.MaxRecvUS = recv, recv
		e.first = false
	} else {
		if ts < e.meta.MinTsUS {
			e.meta.MinTsUS = ts
		}
		if ts > e.meta.MaxTsUS {
			e.meta.MaxTsUS = ts
		}
		if recv < e.meta.MinRecvUS {
			e.meta.MinRecvUS = recv
		}
		if recv > e.meta.MaxRecvUS {
			e.meta.MaxRecvUS = recv
		}
	}
}

func (e *StreamEncoder) ensureHeader() error {
	if e.wroteHeader {
		return nil
	}
	if err := writeHeader(e.w); err != nil {
		return e.fail(err)
	}
	e.wroteHeader = true
	return nil
}

func (e *StreamEncoder) flushBlock() error {
	nRows := int64(len(e.logRows))
	if e.kind == KindSpan {
		nRows = int64(len(e.spanRows))
	}
	if nRows == 0 {
		return nil
	}
	if e.accRaw > MaxBlockRawBytes {
		return e.fail(fmt.Errorf("%w: block larger than %d bytes", ErrCorrupt, MaxBlockRawBytes))
	}

	var (
		payload   []byte
		levelMask uint8
		instances []string
		err       error
	)
	if e.kind == KindLog {
		payload, levelMask, instances, err = encodeLogBlock(e.logRows, e.opts.ZstdLevel, &e.logScratch)
	} else {
		payload, instances, err = encodeSpanBlock(e.spanRows, e.opts.ZstdLevel, &e.spanScratch)
	}
	if err != nil {
		return e.fail(err)
	}

	blkIdx := uint32(len(e.meta.Blocks))
	if e.kind == KindLog && !e.tokenSaturated && e.accToks.n > 0 {
		nextPairs := int64(len(e.tokPairs)) + int64(e.accToks.n)
		if nextPairs*tokenPairEstBytes > e.tokCapBytes {
			e.tokenSaturated = true
			e.tokenCount = nextPairs
			e.tokPairs = nil
		} else {
			e.tokPairs = e.accToks.appendTo(e.tokPairs, blkIdx)
		}
	}

	bl := textindex.NewBloom(e.accTraces.len(), blockTraceBloomBitsPerKey)
	e.accTraces.bloomAdd(bl)

	var hdr [BlockHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(e.accRaw))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(nRows))
	binary.LittleEndian.PutUint32(hdr[12:16], crc32.Checksum(payload, castagnoli))

	off := e.w.n
	if _, err := e.w.Write(hdr[:]); err != nil {
		return e.fail(fmt.Errorf("glseg: write block header: %w", err))
	}
	if _, err := e.w.Write(payload); err != nil {
		return e.fail(fmt.Errorf("glseg: write block: %w", err))
	}
	e.meta.Blocks = append(e.meta.Blocks, BlockMeta{
		Off:       off,
		Len:       int64(len(payload)),
		Raw:       e.accRaw,
		Rows:      nRows,
		MinTsUS:   e.accMinTs,
		MaxTsUS:   e.accMaxTs,
		LevelMask: levelMask,
		Instances: instances,
		TraceBloom: &BloomRef{
			K: bl.K(),
			N: int64(e.accTraces.len()),
		},
	})
	e.meta.RawBytes += e.accRaw
	e.blooms = append(e.blooms, bl)

	// Reset current block accumulator without releasing backing capacity.
	clear(e.logRows)
	e.logRows = e.logRows[:0]
	clear(e.spanRows)
	e.spanRows = e.spanRows[:0]
	e.accRaw = 0
	e.accMinTs = 0
	e.accMaxTs = 0
	e.accTraces.reset()
	e.accToks.reset()
	return nil
}

// Rows returns the number of rows written so far.
func (e *StreamEncoder) Rows() int64 { return e.rows }

// RawBytes returns the estimated uncompressed size written so far.
func (e *StreamEncoder) RawBytes() int64 { return e.rawTotal }

// MemoryBytes returns an estimate of the live heap retained by e.
func (e *StreamEncoder) MemoryBytes() int64 {
	var n int64
	n += e.accRaw
	n += e.segTraces.memoryBytes()
	n += e.accTraces.memoryBytes()
	n += int64(len(e.tokPairs)) * 16
	n += int64(len(e.accToks.slots)) * 8
	for _, b := range e.blooms {
		n += int64(b.Len()) + 64
	}
	return n
}

// Close flushes the final block, builds the segment trace Bloom and block-level
// token inverted index, writes the footer and trailer, and flushes w.
func (e *StreamEncoder) Close() (*Meta, int64, error) {
	if e.closed {
		return e.closeMeta, e.closeSize, e.err
	}
	e.closed = true
	if e.err != nil {
		return nil, 0, e.err
	}
	if e.rows == 0 {
		e.err = ErrEmpty
		return nil, 0, ErrEmpty
	}
	if err := e.flushBlock(); err != nil {
		return nil, 0, err
	}
	e.meta.Rows = e.rows

	// Segment-level trace Bloom.
	segTraceBloom := textindex.NewBloom(e.segTraces.len(), traceBloomBitsPerKey)
	e.segTraces.bloomAdd(segTraceBloom)

	// Block-level hashed token inverted index (logs only).
	var (
		tokBlob        []byte
		distinctTokens int64
	)
	if e.kind == KindLog && !e.tokenSaturated {
		var err error
		tokBlob, distinctTokens, err = encodeTokenIndex(e.tokPairs, e.opts.ZstdLevel)
		if err != nil {
			return nil, 0, e.fail(err)
		}
		if int64(len(tokBlob)) > e.tokCapBytes {
			e.tokenSaturated = true
			e.tokenCount = distinctTokens
			tokBlob = nil
		} else {
			e.tokenCount = distinctTokens
		}
	}

	var area []byte
	e.meta.Blooms.Trace = &BloomRef{
		Off: 0,
		Len: int64(segTraceBloom.Len()),
		K:   segTraceBloom.K(),
		N:   int64(e.segTraces.len()),
	}
	area = append(area, segTraceBloom.Bytes()...)

	if e.kind == KindLog {
		ref := &BloomRef{
			Off:       int64(len(area)),
			K:         0, // v2 block-level hashed inverted index
			N:         e.tokenCount,
			Saturated: e.tokenSaturated,
		}
		if !e.tokenSaturated && len(tokBlob) > 0 {
			ref.Len = int64(len(tokBlob))
			area = append(area, tokBlob...)
		}
		e.meta.Blooms.Token = ref
	}

	for i := range e.meta.Blocks {
		bl := e.blooms[i]
		e.meta.Blocks[i].TraceBloom.Off = int64(len(area))
		e.meta.Blocks[i].TraceBloom.Len = int64(bl.Len())
		e.meta.Blocks[i].TraceBloom.K = bl.K()
		area = append(area, bl.Bytes()...)
	}

	metaJSON, err := json.Marshal(e.meta)
	if err != nil {
		return nil, 0, e.fail(fmt.Errorf("glseg: encode meta: %w", err))
	}
	if int64(len(metaJSON)) > maxMetaLen {
		return nil, 0, e.fail(fmt.Errorf("%w: meta too large (%d bytes)", ErrCorrupt, len(metaJSON)))
	}
	var metaLen [4]byte
	binary.LittleEndian.PutUint32(metaLen[:], uint32(len(metaJSON)))
	footerStart := e.w.n
	if _, err := e.w.Write(metaLen[:]); err != nil {
		return nil, 0, e.fail(fmt.Errorf("glseg: write footer: %w", err))
	}
	if _, err := e.w.Write(metaJSON); err != nil {
		return nil, 0, e.fail(fmt.Errorf("glseg: write footer: %w", err))
	}
	if _, err := e.w.Write(area); err != nil {
		return nil, 0, e.fail(fmt.Errorf("glseg: write bloom area: %w", err))
	}
	footerLen := e.w.n - footerStart
	e.meta.FooterLen = footerLen

	var trailer [TrailerSize]byte
	binary.LittleEndian.PutUint32(trailer[0:4], uint32(footerLen))
	footerCRC := crc32.Update(0, castagnoli, metaLen[:])
	footerCRC = crc32.Update(footerCRC, castagnoli, metaJSON)
	footerCRC = crc32.Update(footerCRC, castagnoli, area)
	binary.LittleEndian.PutUint32(trailer[4:8], footerCRC)
	binary.LittleEndian.PutUint16(trailer[8:10], FormatVersion)
	binary.LittleEndian.PutUint16(trailer[10:12], 0)
	copy(trailer[12:16], Magic)
	if _, err := e.w.Write(trailer[:]); err != nil {
		return nil, 0, e.fail(fmt.Errorf("glseg: write trailer: %w", err))
	}
	if err := e.w.w.Flush(); err != nil {
		return nil, 0, e.fail(fmt.Errorf("glseg: flush: %w", err))
	}
	// Release retained key sets and block buffers so MemoryBytes drops to 0.
	e.segTraces = pairSet{}
	e.accTraces = pairSet{}
	e.tokPairs = nil
	e.accToks = u64Set{}
	e.blooms = nil
	e.logRows = nil
	e.spanRows = nil
	e.accRaw = 0

	e.closeMeta = e.meta
	e.closeSize = e.w.n
	return e.closeMeta, e.closeSize, nil
}

func (e *StreamEncoder) fail(err error) error {
	if e.err == nil {
		e.err = err
	}
	return e.err
}
