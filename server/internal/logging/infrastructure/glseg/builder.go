package glseg

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"sort"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// castagnoli is the CRC-32C (Castagnoli) table used for block and footer
// checksums.
var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// tokenBloomCapBytes is the size ceiling of the segment's token index (in
// glseg v2: block-level hashed inverted index). Beyond it the index is marked
// "saturated" and readers do not prune on tokens. It is a variable so tests can
// exercise the saturation path with small inputs.
var tokenBloomCapBytes int64 = 4 << 20

// traceBloomBitsPerKey are the trace Bloom sizing parameters of docs/glseg.md §5.
const (
	blockTraceBloomBitsPerKey = 10.0
	traceBloomBitsPerKey      = 14.4
)

// maxInt32 bounds the uncompressed size of one segment (2 GiB).
const maxInt32 = int64(1)<<31 - 1

func fitsInt32(base, add int) bool { return int64(base)+int64(add) <= maxInt32 }

// countingWriter counts bytes written through a buffered writer.
type countingWriter struct {
	w *bufio.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// LogBuilder accumulates log records and encodes them into one glseg v2
// segment. The zero value is not usable; call NewLogBuilder.
type LogBuilder struct {
	opts     Options
	rows     []RawLogRow
	rawBytes int
	seen     map[kernel.RecordID]struct{}
	err      error
}

// NewLogBuilder returns an empty builder for the given options.
func NewLogBuilder(opts Options) *LogBuilder {
	return &LogBuilder{opts: opts, seen: make(map[kernel.RecordID]struct{})}
}

// Add appends rec, keeping the first occurrence of every RecordID.
func (b *LogBuilder) Add(rec logdomain.LogRecord) {
	if b.err != nil {
		return
	}
	if _, dup := b.seen[rec.ID]; dup {
		return
	}
	row, err := rawLogRowFromRecord(&rec)
	if err != nil {
		b.err = err
		return
	}
	rowBytes := estimateLogRowRawBytes(&row)
	if !fitsInt32(b.rawBytes, rowBytes) {
		b.err = fmt.Errorf("glseg: segment raw size exceeds %d bytes", maxInt32)
		return
	}
	b.seen[rec.ID] = struct{}{}
	b.rows = append(b.rows, row)
	b.rawBytes += rowBytes
}

// Len returns the number of distinct records held.
func (b *LogBuilder) Len() int { return len(b.rows) }

// RawBytes returns the estimated uncompressed size of the held rows.
func (b *LogBuilder) RawBytes() int { return b.rawBytes }

// Reset drops all held rows, keeping the options.
func (b *LogBuilder) Reset() {
	clear(b.rows)
	b.rows = b.rows[:0]
	b.rawBytes = 0
	b.seen = make(map[kernel.RecordID]struct{})
	b.err = nil
}

// Encode sorts the records by (ts_us, id), encodes the whole segment into w via
// StreamEncoder and returns the segment metadata and bytes written.
func (b *LogBuilder) Encode(w io.Writer) (*Meta, int64, error) {
	if b.err != nil {
		return nil, 0, b.err
	}
	if len(b.rows) == 0 {
		return nil, 0, ErrEmpty
	}
	sort.Slice(b.rows, func(i, j int) bool {
		a, c := &b.rows[i], &b.rows[j]
		if a.TsUS != c.TsUS {
			return a.TsUS < c.TsUS
		}
		return a.ID < c.ID
	})
	enc, err := NewLogStreamEncoder(b.opts, w)
	if err != nil {
		return nil, 0, err
	}
	for i := range b.rows {
		if err := enc.WriteRawLog(b.rows[i]); err != nil {
			return nil, 0, err
		}
	}
	return enc.Close()
}

// SpanBuilder accumulates spans and encodes them into one glseg v2 segment.
type SpanBuilder struct {
	opts     Options
	rows     []RawSpanRow
	rawBytes int
	seen     map[spanKey]struct{}
	err      error
}

type spanKey struct {
	trace kernel.TraceID
	span  kernel.SpanID
}

// NewSpanBuilder returns an empty span builder.
func NewSpanBuilder(opts Options) *SpanBuilder {
	return &SpanBuilder{opts: opts, seen: make(map[spanKey]struct{})}
}

// Add appends span, keeping the first occurrence of every (trace_id, span_id).
func (b *SpanBuilder) Add(span tracingdomain.Span) {
	if b.err != nil {
		return
	}
	k := spanKey{trace: span.TraceID, span: span.SpanID}
	if _, dup := b.seen[k]; dup {
		return
	}
	row, err := rawSpanRowFromSpan(&span)
	if err != nil {
		b.err = err
		return
	}
	rowBytes := estimateSpanRowRawBytes(&row)
	if !fitsInt32(b.rawBytes, rowBytes) {
		b.err = fmt.Errorf("glseg: segment raw size exceeds %d bytes", maxInt32)
		return
	}
	b.seen[k] = struct{}{}
	b.rows = append(b.rows, row)
	b.rawBytes += rowBytes
}

// Len returns the number of distinct spans held.
func (b *SpanBuilder) Len() int { return len(b.rows) }

// RawBytes returns the estimated uncompressed size of the held spans.
func (b *SpanBuilder) RawBytes() int { return b.rawBytes }

// Reset drops all held spans, keeping the options.
func (b *SpanBuilder) Reset() {
	clear(b.rows)
	b.rows = b.rows[:0]
	b.rawBytes = 0
	b.seen = make(map[spanKey]struct{})
	b.err = nil
}

// Encode sorts the spans by (start_us, trace_id, span_id), encodes the whole
// segment into w via StreamEncoder and returns the metadata and bytes written.
func (b *SpanBuilder) Encode(w io.Writer) (*Meta, int64, error) {
	if b.err != nil {
		return nil, 0, b.err
	}
	if len(b.rows) == 0 {
		return nil, 0, ErrEmpty
	}
	sort.Slice(b.rows, func(i, j int) bool {
		a, c := &b.rows[i], &b.rows[j]
		if a.StartUS != c.StartUS {
			return a.StartUS < c.StartUS
		}
		if a.TraceID != c.TraceID {
			return a.TraceID < c.TraceID
		}
		return a.SpanID < c.SpanID
	})
	enc, err := NewSpanStreamEncoder(b.opts, w)
	if err != nil {
		return nil, 0, err
	}
	for i := range b.rows {
		if err := enc.WriteRawSpan(b.rows[i]); err != nil {
			return nil, 0, err
		}
	}
	return enc.Close()
}

// writeHeader writes the 16-byte segment header.
func writeHeader(w io.Writer) error {
	var hdr [HeaderSize]byte
	copy(hdr[0:4], Magic)
	binary.LittleEndian.PutUint16(hdr[4:6], FormatVersion)
	binary.LittleEndian.PutUint16(hdr[6:8], 0)
	if _, err := w.Write(hdr[:]); err != nil {
		return fmt.Errorf("glseg: write header: %w", err)
	}
	return nil
}

// defaultLevelCounts returns a level_counts map with all levels present.
func defaultLevelCounts() map[string]int64 {
	names := []string{
		kernel.LevelDebug.String(),
		kernel.LevelInfo.String(),
		kernel.LevelWarn.String(),
		kernel.LevelError.String(),
		kernel.LevelFatal.String(),
	}
	m := make(map[string]int64, len(names))
	for _, n := range names {
		m[n] = 0
	}
	return m
}
