package glseg

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// ctxRangeReader fails every read once the context is done, so the context
// propagation of the concurrent footer/header reads can be tested.
type ctxRangeReader struct{ RangeReader }

func (r ctxRangeReader) ReadRange(ctx context.Context, off, length int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.RangeReader.ReadRange(ctx, off, length)
}

// rangeRecorder wraps a RangeReader and records the requested ranges.
type rangeRecorder struct {
	inner  RangeReader
	mu     sync.Mutex
	ranges [][2]int64
}

func newRangeRecorder(r RangeReader) *rangeRecorder { return &rangeRecorder{inner: r} }

func (r *rangeRecorder) Size() int64 { return r.inner.Size() }

func (r *rangeRecorder) ReadRange(ctx context.Context, off, length int64) ([]byte, error) {
	r.mu.Lock()
	r.ranges = append(r.ranges, [2]int64{off, length})
	r.mu.Unlock()
	return r.inner.ReadRange(ctx, off, length)
}

func (r *rangeRecorder) take() [][2]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.ranges
	r.ranges = nil
	return out
}

// reduceTail makes an ordinary small test segment larger than the speculative
// tail window, so the hinted path is exercised without building a >256KiB
// object (COMMON.md §2b).
func reduceTail(t *testing.T, n int64) {
	t.Helper()
	old := TailReadBytes
	t.Cleanup(func() { TailReadBytes = old })
	TailReadBytes = n
}

// TestReadFooterWithFooterLenExactRange: a valid hint turns the footer read into
// ONE range GET of exactly [size-16-footerLen, size) plus the concurrent 16-byte
// header GET of R1-028 (2 GETs, never the speculative tail read).
func TestReadFooterWithFooterLenExactRange(t *testing.T) {
	data, _, meta := smallLogSegment(t, 500)
	require.Positive(t, meta.FooterLen, "Encode must report the footer length")
	require.Greater(t, data.Size(), int64(4096))
	reduceTail(t, 4096)

	rec := newRangeRecorder(data)
	f, err := ReadFooter(context.Background(), rec, WithFooterLen(meta.FooterLen))
	require.NoError(t, err)
	require.Equal(t, meta.FooterLen, f.FooterLen())
	require.Equal(t, meta.FooterLen, f.Meta.FooterLen)
	require.Equal(t, meta, &f.Meta)

	ranges := rec.take()
	require.Len(t, ranges, 2, "one footer GET + one 16-byte header GET: %v", ranges)
	wantFooter := meta.FooterLen + TrailerSize
	sawFooter, sawHeader := false, false
	for _, r := range ranges {
		switch {
		case r[1] == HeaderSize:
			require.Equal(t, int64(0), r[0], "the header GET must start at byte 0")
			sawHeader = true
		case r[1] == wantFooter:
			require.Equal(t, data.Size()-wantFooter, r[0], "the footer GET must read exactly footer+trailer")
			sawFooter = true
		}
	}
	require.True(t, sawFooter, "footer read missing: %v", ranges)
	require.True(t, sawHeader, "concurrent header read missing: %v", ranges)
}

// TestReadFooterWithFooterLenSmallObject: an object that fits the speculative
// window is still read in ONE GET (the whole object), hint or not.
func TestReadFooterWithFooterLenSmallObject(t *testing.T) {
	data, _, meta := smallLogSegment(t, 20)
	require.LessOrEqual(t, data.Size(), TailReadBytes, "this test needs a tail-resident object")

	cr := newCountingReader(data)
	f, err := ReadFooter(context.Background(), cr, WithFooterLen(meta.FooterLen))
	require.NoError(t, err)
	require.Equal(t, int64(1), cr.calls.Load(), "the whole object is one tail read")
	require.Equal(t, meta.FooterLen, f.FooterLen())
	require.Equal(t, meta, &f.Meta)

	// A hint of 0 (unknown) behaves identically.
	cr = newCountingReader(data)
	_, err = ReadFooter(context.Background(), cr, WithFooterLen(0))
	require.NoError(t, err)
	require.Equal(t, int64(1), cr.calls.Load())
}

// TestReadFooterWithFooterLenWrongHintFallsBack: a stale or nonsensical hint
// never fails the read and never changes the parsed footer; it falls back to the
// speculative path.
func TestReadFooterWithFooterLenWrongHintFallsBack(t *testing.T) {
	data, _, meta := smallLogSegment(t, 500)
	require.Greater(t, data.Size(), int64(4096))
	reduceTail(t, 4096)

	hints := []int64{
		0,                  // unknown: speculative path
		meta.FooterLen - 1, // too small
		meta.FooterLen + 1, // too large
		meta.FooterLen / 2, // much too small
		1,                  // minimum plausible hint
		data.Size(),        // bigger than the object: ignored
		data.Size() - 16,   // biggest hint that can fit
		-1,                 // negative: ignored
	}
	for _, hint := range hints {
		cr := newCountingReader(data)
		f, err := ReadFooter(context.Background(), cr, WithFooterLen(hint))
		require.NoErrorf(t, err, "hint %d", hint)
		require.Equal(t, meta.FooterLen, f.FooterLen(), "hint %d", hint)
		require.Equal(t, meta.FooterLen, f.Meta.FooterLen, "hint %d", hint)
		require.Equal(t, meta, &f.Meta, "hint %d", hint)
		require.Positive(t, cr.calls.Load(), "hint %d must still read the object", hint)
	}
}

// TestReadFooterWithFooterLenKeepsValidation: corruption is still rejected on
// the exact path (a matching hint must not weaken CRC/header/trailer checks).
func TestReadFooterWithFooterLenKeepsValidation(t *testing.T) {
	data, _, meta := smallLogSegment(t, 500)
	flat := data.bytes(t)
	reduceTail(t, 4096)
	footerOff, _, _, _ := footerOffsets(t, flat)
	require.Greater(t, footerOff, HeaderSize)

	// A flipped byte inside the meta JSON: the footer CRC catches it.
	corruptMeta := cloneBytes(flat)
	corruptMeta[footerOff+4+5] ^= 0xff
	_, err := ReadFooter(context.Background(), NewBytesReader(corruptMeta), WithFooterLen(meta.FooterLen))
	require.ErrorIs(t, err, ErrCorrupt)

	// Bad trailer magic and version are trailer errors, not "stale hint" ones.
	corruptMagic := cloneBytes(flat)
	copy(corruptMagic[len(flat)-4:], "XLSC")
	_, err = ReadFooter(context.Background(), NewBytesReader(corruptMagic), WithFooterLen(meta.FooterLen))
	require.ErrorIs(t, err, ErrNotGlseg)

	corruptVersion := cloneBytes(flat)
	binary.LittleEndian.PutUint16(corruptVersion[len(flat)-8:len(flat)-6], FormatVersion+1)
	_, err = ReadFooter(context.Background(), NewBytesReader(corruptVersion), WithFooterLen(meta.FooterLen))
	require.ErrorIs(t, err, ErrUnsupportedVersion)

	// A bad header magic fails the concurrent header check (R1-028) even though
	// the footer itself is intact.
	corruptHeader := cloneBytes(flat)
	copy(corruptHeader[0:4], "XLSC")
	_, err = ReadFooter(context.Background(), NewBytesReader(corruptHeader), WithFooterLen(meta.FooterLen))
	require.ErrorIs(t, err, ErrNotGlseg)

	corruptHeaderVersion := cloneBytes(flat)
	binary.LittleEndian.PutUint16(corruptHeaderVersion[4:6], FormatVersion+1)
	_, err = ReadFooter(context.Background(), NewBytesReader(corruptHeaderVersion), WithFooterLen(meta.FooterLen))
	require.ErrorIs(t, err, ErrUnsupportedVersion)
}

// TestReadFooterContextCancel: a cancelled context aborts both the hinted and
// the speculative read promptly and does not leak the header goroutine.
func TestReadFooterContextCancel(t *testing.T) {
	data, _, meta := smallLogSegment(t, 500)
	reduceTail(t, 4096)

	for name, opts := range map[string][]ReadOption{
		"hinted":      {WithFooterLen(meta.FooterLen)},
		"speculative": nil,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, err := ReadFooter(ctx, ctxRangeReader{data}, opts...)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

// TestReadFooterConcurrentHeaderAndFooter runs the hinted path from many
// goroutines so `-race` covers the concurrent header/footer reads.
func TestReadFooterConcurrentHeaderAndFooter(t *testing.T) {
	data, _, meta := smallLogSegment(t, 500)
	reduceTail(t, 4096)

	const workers = 32
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			hint := meta.FooterLen
			if i%3 == 0 {
				hint = 0 // some callers still use the speculative path
			}
			f, err := ReadFooter(context.Background(), data, WithFooterLen(hint))
			if err != nil {
				errs <- err
				return
			}
			if f.FooterLen() != meta.FooterLen {
				errs <- fmt.Errorf("footer len %d != %d", f.FooterLen(), meta.FooterLen)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

// hugeHintReader reports a huge object size and records the length of every
// ReadRange it receives: it is how the D1 regression test proves an out-of-range
// footer_len hint can never become a multi-GiB GET.
type hugeHintReader struct {
	size int64
	// fill is the number of (zero) bytes every in-range read returns.
	mu     sync.Mutex
	maxLen int64
	calls  int
	offs   []int64
}

func (r *hugeHintReader) Size() int64 { return r.size }

func (r *hugeHintReader) ReadRange(_ context.Context, off, length int64) ([]byte, error) {
	r.mu.Lock()
	r.calls++
	if length > r.maxLen {
		r.maxLen = length
	}
	r.offs = append(r.offs, off)
	r.mu.Unlock()
	if off < 0 || length < 0 || off > r.size || length > r.size-off {
		return nil, fmt.Errorf("hugeHintReader: range [%d,%d) out of bounds", off, off+length)
	}
	return make([]byte, length), nil
}

func (r *hugeHintReader) worst() (maxLen int64, calls int, offs []int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.maxLen, r.calls, append([]int64(nil), r.offs...)
}

// TestReadFooterHugeHintIgnored pins D1: a footer_len hint above maxFooterLen (the
// limit the speculative path enforces on the trailer) is IGNORED, never trusted.
// The reader must not receive a ReadRange larger than maxFooterLen+TrailerSize,
// let alone the hinted multi-GiB range, and the call must fall back to the
// speculative read (which then fails on the fabricated trailer of this reader, not
// on the hint).
func TestReadFooterHugeHintIgnored(t *testing.T) {
	reduceTail(t, 4096)
	const huge = int64(3) << 30 // e.g. a corrupt/stale manifest hint of 3 GiB
	hints := []int64{
		huge,
		maxFooterLen + 1,
		maxFooterLen + TrailerSize,
		maxFooterLen * 4,
	}
	for _, hint := range hints {
		r := &hugeHintReader{size: 4 << 30}
		_, err := ReadFooter(context.Background(), r, WithFooterLen(hint))
		require.Error(t, err, "the fabricated object cannot produce a footer")
		require.NotErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, context.DeadlineExceeded)

		maxLen, calls, offs := r.worst()
		require.LessOrEqual(t, maxLen, maxFooterLen+TrailerSize,
			"hint %d must not issue a GET above maxFooterLen+TrailerSize (got %d)", hint, maxLen)
		require.LessOrEqual(t, maxLen, tailReadWindow(),
			"hint %d must fall back to the speculative tail window (got %d)", hint, maxLen)
		// The tail GET always happens; the goroutine of the concurrent header GET may
		// not have run yet when the fabricated trailer fails the read.
		require.GreaterOrEqual(t, calls, 1, "hint %d", hint)
		require.LessOrEqual(t, calls, 2, "hint %d: at most the tail GET and the header GET", hint)
		require.Contains(t, offs, r.size-tailReadWindow(), "hint %d: the speculative tail GET is missing", hint)
		for _, off := range offs {
			require.Contains(t, []int64{0, r.size - tailReadWindow()}, off,
				"hint %d: unexpected read at offset %d (the exact hinted range was not read)", hint, off)
		}
	}
}

// TestReadFooterHintAtLimitStillAccepted: maxFooterLen itself is inside the limit
// and still takes the exact path (bounded by maxFooterLen+TrailerSize), so the
// guard does not disable the optimisation.
func TestReadFooterHintAtLimitStillAccepted(t *testing.T) {
	// A hint exactly at the limit is honoured. The fake reader reports an object
	// large enough to hold it and returns a fabricated trailer, so the read fails
	// on the trailer — but the requested range proves the exact path was taken.
	const want = maxFooterLen
	r := &hugeHintReader{size: HeaderSize + want + TrailerSize + 1}
	_, err := ReadFooter(context.Background(), r, WithFooterLen(want))
	require.Error(t, err)
	maxLen, _, _ := r.worst()
	require.Equal(t, want+TrailerSize, maxLen, "a hint at the limit still reads exactly hint+trailer")
}

// overlapReader is a concurrency-safe RangeReader that proves ReadFooter really
// issues the 16-byte header GET and the footer GET concurrently (D5): the header
// read blocks until a second read started, and the reader records the maximum
// number of simultaneous ReadRange calls.
type overlapReader struct {
	inner RangeReader

	mu          sync.Mutex
	seenHeader  bool
	seenOther   bool
	inFlight    int
	maxInFlight int
	both        chan struct{}
	once        sync.Once
}

func newOverlapReader(r RangeReader) *overlapReader {
	return &overlapReader{inner: r, both: make(chan struct{})}
}

func (r *overlapReader) Size() int64 { return r.inner.Size() }

func (r *overlapReader) ReadRange(ctx context.Context, off, length int64) ([]byte, error) {
	r.mu.Lock()
	r.inFlight++
	if r.inFlight > r.maxInFlight {
		r.maxInFlight = r.inFlight
	}
	header := off == 0 && length == HeaderSize
	wait := false
	if header {
		r.seenHeader = true
		wait = !r.seenOther
	} else {
		r.seenOther = true
		// The footer read waits for the header read as well: without it the
		// in-memory read below could finish before the header goroutine was
		// even scheduled, and the peak would be 1 by scheduling luck rather
		// than by a reader regression (the test was flaky under -count>1).
		wait = !r.seenHeader
	}
	if r.seenHeader && r.seenOther {
		r.once.Do(func() { close(r.both) })
	}
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.inFlight--
		r.mu.Unlock()
	}()
	if wait {
		select {
		case <-r.both:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
			return nil, fmt.Errorf("glseg: header GET did not overlap the footer GET")
		}
	}
	return r.inner.ReadRange(ctx, off, length)
}

func (r *overlapReader) peak() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.maxInFlight
}

// TestReadFooterConcurrentRangeReaderContract pins D5: ReadFooter calls the SAME
// RangeReader concurrently, so implementations must be concurrency-safe. The
// blocking reader makes the overlap deterministic (no sleep-based flakiness) and
// `-race` covers the reader state.
func TestReadFooterConcurrentRangeReaderContract(t *testing.T) {
	data, _, meta := smallLogSegment(t, 500)
	reduceTail(t, 4096)

	const workers = 8
	reader := newOverlapReader(data)
	var wg sync.WaitGroup
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			f, err := ReadFooter(context.Background(), reader, WithFooterLen(meta.FooterLen))
			if err == nil && f.FooterLen() != meta.FooterLen {
				err = fmt.Errorf("footer len %d != %d", f.FooterLen(), meta.FooterLen)
			}
			errs[i] = err
		}(i)
	}
	wg.Wait()
	for i := range errs {
		require.NoErrorf(t, errs[i], "caller %d", i)
	}
	require.GreaterOrEqual(t, reader.peak(), 2,
		"the header GET and the footer GET must be in flight together (D5/R1-028)")
}
