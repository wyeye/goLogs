package glseg

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const (
	testService     = "order-svc"
	testBucketStart = int64(1735689600000000) // 2025-01-01T00:00:00Z
	testBaseTs      = testBucketStart + 1_000_000
	testBaseID      = int64(7_300_000_000_000_000)
)

// Round-trip test sizes. 20k log rows (~3 MiB of NDJSON) and 10k spans are
// enough to exercise multi-block segments, sorting, deduplication and the
// Bloom filters while keeping the tests fast. The 100k/50k variants live in
// large_test.go behind GOLOG_TEST_LARGE=1.
const (
	logRoundTripRows  = 20_000
	spanRoundTripRows = 10_000
	roundTripBlockRaw = 32 << 10
)

// Test buffers stay small on purpose: no test holds the whole encoded segment
// (or any other payload) in one large contiguous buffer. Segments are kept in
// the chunked segBuffer below and read back through its RangeReader, and big
// segments are verified block group by block group.
const (
	// testChunkSize is the chunk size of the in-memory segment store.
	testChunkSize = 32 << 10
	// testMaxSegment is the largest segment a test may flatten into one buffer.
	testMaxSegment = 256 << 10
	// testMaxReadGroup is the largest uncompressed group of blocks a test reads
	// with one coalesced range read, which bounds both the range read and the
	// decoded row slice (~3x smaller once compressed).
	testMaxReadGroup = 64 << 10
)

var testLevels = []kernel.Level{
	kernel.LevelDebug, kernel.LevelInfo, kernel.LevelWarn, kernel.LevelError, kernel.LevelFatal,
}

// testTraceID returns a valid deterministic trace id for i.
func testTraceID(i int) kernel.TraceID { return kernel.TraceID(fmt.Sprintf("%032x", i+1)) }

// testSpanID returns a valid deterministic span id for i.
func testSpanID(i int) kernel.SpanID { return kernel.SpanID(fmt.Sprintf("%016x", i+1)) }

// testLogRecord builds a deterministic log record. Consecutive records are
// ordered by (ts_us, id).
func testLogRecord(i int) logdomain.LogRecord {
	ts := testBaseTs + int64(i)*1000
	rec := logdomain.LogRecord{
		ID:       kernel.RecordID(testBaseID + int64(i)),
		TsUS:     ts,
		RecvUS:   ts + 150,
		Level:    testLevels[i%len(testLevels)],
		Service:  testService,
		Instance: fmt.Sprintf("pod-%d", i%7),
		TraceID:  testTraceID(i),
		SpanID:   testSpanID(i),
		Logger:   "com.acme.OrderService",
		Thread:   "http-nio-8080-exec-1",
		Caller:   "OrderService.java:42",
		Msg:      fmt.Sprintf("create order failed id=%d", i),
		Fields: map[string]any{
			"order_id": float64(i),
			"user":     fmt.Sprintf("u-%d", i%97),
			"retry":    i%3 == 0,
			"ratio":    0.25,
		},
		Error: &logdomain.ErrorInfo{
			Type:    "java.sql.SQLTimeoutException",
			Message: "query timed out",
			Stack:   "java.sql.SQLTimeoutException: query timed out\n\tat com.acme.OrderService.create(OrderService.java:42)",
		},
	}
	if i%13 == 0 {
		rec.Flags = kernel.FlagTsSkewed
	}
	return rec
}

// testSpan builds a deterministic span. Consecutive spans are ordered by
// (start_us, trace_id, span_id).
func testSpan(i int) tracingdomain.Span {
	start := testBaseTs + int64(i)*1000
	return tracingdomain.Span{
		TraceID:       testTraceID(i / 3),
		SpanID:        testSpanID(i),
		ParentSpanID:  parentSpanID(i),
		Service:       testService,
		Instance:      fmt.Sprintf("pod-%d", i%7),
		Name:          "POST /orders",
		Kind:          tracingdomain.KindServer,
		StartUS:       start,
		DurationUS:    int64(i % 5000),
		Status:        tracingdomain.SpanStatus(i % 3),
		StatusMessage: "SQLTimeoutException",
		Attrs: map[string]any{
			"http.method":      "POST",
			"http.status_code": float64(500),
			"retry":            i%2 == 0,
		},
		RecvUS: start + 400,
	}
}

// parentSpanID gives root spans (every third) no parent.
func parentSpanID(i int) kernel.SpanID {
	if i%3 == 0 {
		return ""
	}
	return testSpanID(i / 3)
}

// withTestService fills in the segment options used by the tests.
func (o Options) withTestService() Options {
	o.Service = testService
	if o.BucketStartUS == 0 {
		o.BucketStartUS = testBucketStart
	}
	if o.CreatedUS == 0 {
		o.CreatedUS = testBucketStart + 300_000_000
	}
	return o
}

// segBuffer is an in-memory segment store: the io.Writer a builder encodes
// into and the RangeReader the readers decode from. It keeps the bytes in
// fixed-size chunks, so a test never has to hold a whole multi-megabyte
// segment in one contiguous buffer.
type segBuffer struct {
	chunks [][]byte
	n      int64
}

// Write appends p to the chunk list, splitting it into testChunkSize pieces.
func (b *segBuffer) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		idx := len(b.chunks) - 1
		if idx < 0 || len(b.chunks[idx]) == cap(b.chunks[idx]) {
			b.chunks = append(b.chunks, make([]byte, 0, testChunkSize))
			idx = len(b.chunks) - 1
		}
		cur := b.chunks[idx]
		space := cap(cur) - len(cur)
		if space > len(p) {
			space = len(p)
		}
		b.chunks[idx] = append(cur, p[:space]...)
		p = p[space:]
		written += space
	}
	b.n += int64(written)
	return written, nil
}

// Size returns the number of bytes written, as required by RangeReader.
func (b *segBuffer) Size() int64 { return b.n }

// ReadRange returns a copy of the requested window, as required by
// RangeReader. Every chunk except the newest is exactly testChunkSize long, so
// chunk offsets are trivial to compute.
func (b *segBuffer) ReadRange(_ context.Context, off, length int64) ([]byte, error) {
	if off < 0 || length < 0 || off > b.n || length > b.n-off {
		return nil, fmt.Errorf("segBuffer: range [%d,%d) out of bounds (size %d)", off, off+length, b.n)
	}
	out := make([]byte, 0, length)
	for i, c := range b.chunks {
		start := int64(i) * testChunkSize
		end := start + int64(len(c))
		if end <= off || start >= off+length {
			continue
		}
		lo := off - start
		if lo < 0 {
			lo = 0
		}
		hi := off + length - start
		if hi > int64(len(c)) {
			hi = int64(len(c))
		}
		out = append(out, c[lo:hi]...)
	}
	return out, nil
}

// bytes flattens the segment into one buffer. Only small segments may be
// flattened; anything bigger is read block group by block group instead.
func (b *segBuffer) bytes(t *testing.T) []byte {
	t.Helper()
	require.LessOrEqual(t, b.n, int64(testMaxSegment),
		"segment of %d bytes is too large to flatten in a test", b.n)
	out, err := b.ReadRange(context.Background(), 0, b.n)
	require.NoError(t, err)
	return out
}

// countingReader wraps a RangeReader and counts calls (and bytes) so tests can
// assert on read coalescing and the tail-read fallback.
type countingReader struct {
	inner RangeReader
	calls atomic.Int64
	bytes atomic.Int64
}

func newCountingReader(r RangeReader) *countingReader {
	return &countingReader{inner: r}
}

func (c *countingReader) Size() int64 { return c.inner.Size() }

func (c *countingReader) ReadRange(ctx context.Context, off, length int64) ([]byte, error) {
	c.calls.Add(1)
	c.bytes.Add(length)
	return c.inner.ReadRange(ctx, off, length)
}

func (c *countingReader) reset() {
	c.calls.Store(0)
	c.bytes.Store(0)
}

// segmentEncoder is satisfied by both segment builders.
type segmentEncoder interface {
	Encode(w io.Writer) (*Meta, int64, error)
}

// encodeToBuffer encodes a builder into segmented memory and returns the
// store, its meta and the exact byte count.
func encodeToBuffer(b segmentEncoder) (*segBuffer, *Meta, int64) {
	seg := &segBuffer{}
	meta, n, err := b.Encode(seg)
	if err != nil {
		return seg, nil, 0
	}
	return seg, meta, n
}

// encodeLogs builds a log segment from recs and returns its bytes and meta.
func encodeLogs(t *testing.T, recs []logdomain.LogRecord, opts Options) (*segBuffer, *Meta) {
	t.Helper()
	b := NewLogBuilder(opts.withTestService())
	for _, r := range recs {
		b.Add(r)
	}
	seg, meta, n := encodeToBuffer(b)
	require.NotNil(t, meta)
	require.NoError(t, b.err)
	require.Equal(t, seg.n, n)
	return seg, meta
}

// encodeSpans builds a span segment from spans and returns its bytes and meta.
func encodeSpans(t *testing.T, spans []tracingdomain.Span, opts Options) (*segBuffer, *Meta) {
	t.Helper()
	b := NewSpanBuilder(opts.withTestService())
	for _, s := range spans {
		b.Add(s)
	}
	seg, meta, n := encodeToBuffer(b)
	require.NotNil(t, meta)
	require.NoError(t, b.err)
	require.Equal(t, seg.n, n)
	return seg, meta
}

// mustReadFooter reads and validates the footer of a segment.
func mustReadFooter(t *testing.T, r RangeReader) *Footer {
	t.Helper()
	f, err := ReadFooter(context.Background(), r)
	require.NoError(t, err)
	return f
}

// groupBlocks splits blocks into consecutive groups whose uncompressed size
// stays within testMaxReadGroup, so one coalesced range read stays small.
func groupBlocks(blocks []BlockRef) [][]BlockRef {
	var groups [][]BlockRef
	var cur []BlockRef
	var raw int64
	for _, b := range blocks {
		if len(cur) > 0 && raw+b.RawLen > testMaxReadGroup {
			groups = append(groups, cur)
			cur, raw = nil, 0
		}
		cur = append(cur, b)
		raw += b.RawLen
	}
	if len(cur) > 0 {
		groups = append(groups, cur)
	}
	return groups
}

// readLogsGrouped reads every block of blocks in small groups, so that no
// single range read allocates a large buffer.
func readLogsGrouped(t *testing.T, r RangeReader, blocks []BlockRef) [][]logdomain.LogRecord {
	t.Helper()
	var out [][]logdomain.LogRecord
	for _, g := range groupBlocks(blocks) {
		rows, err := ReadLogBlocks(context.Background(), r, g)
		require.NoError(t, err)
		out = append(out, rows)
	}
	return out
}

// readSpansGrouped is readLogsGrouped for span segments.
func readSpansGrouped(t *testing.T, r RangeReader, blocks []BlockRef) [][]tracingdomain.Span {
	t.Helper()
	var out [][]tracingdomain.Span
	for _, g := range groupBlocks(blocks) {
		rows, err := ReadSpanBlocks(context.Background(), r, g)
		require.NoError(t, err)
		out = append(out, rows)
	}
	return out
}

// sortedTestLogs returns n locally generated records in segment order.
func sortedTestLogs(n int) []logdomain.LogRecord {
	recs := make([]logdomain.LogRecord, n)
	for i := range recs {
		recs[i] = testLogRecord(i)
	}
	return recs
}

// sortedTestSpans returns n locally generated spans in segment order.
func sortedTestSpans(n int) []tracingdomain.Span {
	spans := make([]tracingdomain.Span, n)
	for i := range spans {
		spans[i] = testSpan(i)
	}
	return spans
}

// marshalLog renders a record the way it is stored on disk.
func marshalLog(t *testing.T, r logdomain.LogRecord) string {
	t.Helper()
	b, err := json.Marshal(&r)
	require.NoError(t, err)
	return string(b)
}

// marshalSpan renders a span the way it is stored on disk.
func marshalSpan(t *testing.T, s tracingdomain.Span) string {
	t.Helper()
	b, err := json.Marshal(&s)
	require.NoError(t, err)
	return string(b)
}

// footerOffsets locates the footer and bloom area of an encoded segment. The
// caller passes a flattened (small) segment.
func footerOffsets(t *testing.T, data []byte) (footerOff, footerLen, metaLen int, bloomArea []byte) {
	t.Helper()
	require.GreaterOrEqual(t, len(data), HeaderSize+TrailerSize)
	trailer := data[len(data)-TrailerSize:]
	footerLen = int(binary.LittleEndian.Uint32(trailer[0:4]))
	footerOff = len(data) - TrailerSize - footerLen
	require.GreaterOrEqual(t, footerOff, HeaderSize)
	metaLen = int(binary.LittleEndian.Uint32(data[footerOff : footerOff+4]))
	bloomArea = data[footerOff+4+metaLen : len(data)-TrailerSize]
	return footerOff, footerLen, metaLen, bloomArea
}

// tamperMeta rewrites the footer of data with mutate applied to the metadata
// document, recomputing meta_len, footer length and footer CRC. The block area
// is left untouched, so structural validation must reject inconsistencies.
func tamperMeta(t *testing.T, data []byte, mutate func(*Meta)) []byte {
	t.Helper()
	footerOff, _, metaLen, bloomArea := footerOffsets(t, data)
	var meta Meta
	require.NoError(t, json.Unmarshal(data[footerOff+4:footerOff+4+metaLen], &meta))
	mutate(&meta)
	metaJSON, err := json.Marshal(&meta)
	require.NoError(t, err)

	newData := make([]byte, 0, footerOff+4+len(metaJSON)+len(bloomArea)+TrailerSize)
	newData = append(newData, data[:footerOff]...)
	var metaLenBuf [4]byte
	binary.LittleEndian.PutUint32(metaLenBuf[:], uint32(len(metaJSON)))
	newData = append(newData, metaLenBuf[:]...)
	newData = append(newData, metaJSON...)
	newData = append(newData, bloomArea...)

	footerLen := int64(4 + len(metaJSON) + len(bloomArea))
	var trailer [TrailerSize]byte
	binary.LittleEndian.PutUint32(trailer[0:4], uint32(footerLen))
	crc := crc32c(newData[footerOff:])
	binary.LittleEndian.PutUint32(trailer[4:8], crc)
	binary.LittleEndian.PutUint16(trailer[8:10], FormatVersion)
	copy(trailer[12:16], Magic)
	newData = append(newData, trailer[:]...)
	return newData
}

// crc32c recomputes the Castagnoli checksum used by the footer.
func crc32c(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }

// cloneBytes returns an independent copy of a (small) test buffer.
func cloneBytes(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func TestObjectKey(t *testing.T) {
	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)

	// 2025-01-01T10:30:00Z is 18:30 in Asia/Shanghai.
	start := time.Date(2025, 1, 1, 10, 30, 0, 0, time.UTC)
	got := ObjectKey(KindLog, "order svc/a", start, loc, "0123456789abcdef0123456789abcdef")
	require.Equal(t, "logs/order%20svc%2Fa/dt=2025-01-01/hh=18/0123456789abcdef0123456789abcdef.glseg", got)

	// Hour bucket rollover at the local midnight boundary:
	// 2025-01-01T16:30:00Z is 2025-01-02 00:30 Asia/Shanghai.
	start = time.Date(2025, 1, 1, 16, 30, 0, 0, time.UTC)
	got = ObjectKey(KindSpan, "pay-svc", start, loc, "abc")
	require.Equal(t, "spans/pay-svc/dt=2025-01-02/hh=00/abc.glseg", got)

	// nil location means UTC.
	start = time.Date(2025, 6, 30, 23, 5, 0, 0, time.UTC)
	got = ObjectKey(KindLog, "a/b", start, nil, "seg")
	require.Equal(t, "logs/a%2Fb/dt=2025-06-30/hh=23/seg.glseg", got)

	// DST-free but late-evening UTC conversion stays on the same local day.
	start = time.Date(2025, 12, 31, 15, 59, 0, 0, time.UTC) // 23:59 Asia/Shanghai
	require.Equal(t, "logs/svc/dt=2025-12-31/hh=23/seg.glseg",
		ObjectKey(KindLog, "svc", start, loc, "seg"))
	start = time.Date(2025, 12, 31, 16, 0, 0, 0, time.UTC) // 2026-01-01 00:00 Asia/Shanghai
	require.Equal(t, "logs/svc/dt=2026-01-01/hh=00/seg.glseg",
		ObjectKey(KindLog, "svc", start, loc, "seg"))
}

func TestBytesReaderBounds(t *testing.T) {
	r := NewBytesReader([]byte("0123456789"))
	require.Equal(t, int64(10), r.Size())
	b, err := r.ReadRange(context.Background(), 2, 3)
	require.NoError(t, err)
	require.Equal(t, "234", string(b))
	_, err = r.ReadRange(context.Background(), 8, 3)
	require.Error(t, err)
	_, err = r.ReadRange(context.Background(), -1, 1)
	require.Error(t, err)
	_, err = r.ReadRange(context.Background(), 0, 11)
	require.Error(t, err)
}

func TestSegBufferChunkedRangeReader(t *testing.T) {
	// The test store must behave like any other RangeReader: byte exact across
	// chunk boundaries, no aliasing of caller-visible bytes.
	payload := make([]byte, 5*testChunkSize+123)
	for i := range payload {
		payload[i] = byte(i%251) + 1
	}
	var seg segBuffer
	n, err := seg.Write(payload)
	require.NoError(t, err)
	require.Equal(t, len(payload), n)
	require.Equal(t, int64(len(payload)), seg.Size())
	require.Greater(t, len(seg.chunks), 5)

	for _, tc := range []struct{ off, length int64 }{
		{0, 1}, {0, testChunkSize}, {testChunkSize - 1, 2}, {7, 3 * testChunkSize},
		{int64(len(payload)) - 1, 1}, {0, int64(len(payload))},
	} {
		got, err := seg.ReadRange(context.Background(), tc.off, tc.length)
		require.NoError(t, err)
		require.Equal(t, payload[tc.off:tc.off+tc.length], got)
	}
	_, err = seg.ReadRange(context.Background(), int64(len(payload)), 1)
	require.Error(t, err)
	require.Equal(t, payload, seg.bytes(t))
}
