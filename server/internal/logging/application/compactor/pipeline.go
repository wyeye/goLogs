package compactor

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
)

// This file holds the C1 merge pipeline of docs/perf-design.md §4: whole-object
// reads for small sources, a source read-ahead, an ordered parallel block fetch
// and the memory budget of the merge pool. None of it changes the produced data:
// the decoded rows still reach the builder in source order and then block order.

// stageClock accumulates the per-stage durations of one merge.
//
// The C1 pipeline reads several sources concurrently and decodes the block
// batches of one source concurrently, so the stages of one merge are measured by
// several goroutines. The reported stage time is the SUM of the wall time the
// merge spent in that stage (concurrent reads add up: a merge that waits 30ms on
// four GETs in parallel reports 120ms of read), which is why read+decode can
// exceed the merge's own wall time.
type stageClock struct {
	mu     sync.Mutex
	stages map[string]time.Duration
}

// newStageClock returns an empty stage accumulator.
func newStageClock() *stageClock {
	return &stageClock{stages: make(map[string]time.Duration, len(mergeStages))}
}

// add records d as time spent in stage.
func (s *stageClock) add(stage string, d time.Duration) {
	s.mu.Lock()
	s.stages[stage] += d
	s.mu.Unlock()
}

// set overwrites the time spent in stage (the serial stages: encode, put,
// verify, manifest).
func (s *stageClock) set(stage string, d time.Duration) {
	s.mu.Lock()
	s.stages[stage] = d
	s.mu.Unlock()
}

// get returns the time spent in stage and whether the stage ran.
func (s *stageClock) get(stage string) (time.Duration, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.stages[stage]
	return d, ok
}

// readAccum accumulates the time a goroutine (and its sub-contexts) spent inside
// objstore.GetRange, so one measure call can attribute exactly its own I/O to
// the read stage even when other merges read concurrently.
type readAccum struct{ nanos atomic.Int64 }

// readAccumKey is the context key of the accumulator of one measure call.
type readAccumKey struct{}

// measure runs fn and attributes the time it spent inside GetRange to the read
// stage and the rest to the decode stage (decompression, JSON decoding and, for
// the callers that wrap them, Builder.Add). It is safe for concurrent use.
func (s *stageClock) measure(ctx context.Context, fn func(context.Context) error) error {
	acc := &readAccum{}
	ctx = context.WithValue(ctx, readAccumKey{}, acc)
	start := time.Now()
	err := fn(ctx)
	total := time.Since(start)
	read := time.Duration(acc.nanos.Load())
	if read > total {
		read = total
	}
	s.add(stageRead, read)
	s.add(stageDecode, total-read)
	return err
}

// fetchClock is an objstore.Store wrapper that measures the wall time spent
// inside GetRange calls and records it in the accumulator of the calling
// stageClock.measure (docs/perf-design.md §4, §6.1). It adds no locking: the
// pipeline reads several sources concurrently, so the reader time of one measure
// call is the sum of its own GETs only.
//
// GetRange is timed until the reader is returned, i.e. it measures the request
// latency plus the store's own first-byte work, not the body transfer that
// happens while the decoder reads the returned reader.
type fetchClock struct {
	inner objstore.Store
}

var _ objstore.Store = (*fetchClock)(nil)

// GetRange implements objstore.Store.
func (f *fetchClock) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	start := time.Now()
	rc, err := f.inner.GetRange(ctx, key, off, length)
	if acc, ok := ctx.Value(readAccumKey{}).(*readAccum); ok {
		acc.nanos.Add(int64(time.Since(start)))
	}
	return rc, err
}

// Put implements objstore.Store.
func (f *fetchClock) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	return f.inner.Put(ctx, key, body, size, meta)
}

// Head implements objstore.Store.
func (f *fetchClock) Head(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	return f.inner.Head(ctx, key)
}

// Delete implements objstore.Store.
func (f *fetchClock) Delete(ctx context.Context, key string) error {
	return f.inner.Delete(ctx, key)
}

// List implements objstore.Store.
func (f *fetchClock) List(ctx context.Context, prefix string, fn func(objstore.ObjectInfo) error) error {
	return f.inner.List(ctx, prefix, fn)
}

// sourceOpen is one source segment opened for a merge: its parsed footer, the
// reader its blocks are read from (an in-memory BytesReader after a whole-object
// read, the object range reader otherwise) and its block read batches.
type sourceOpen struct {
	footer  *glseg.Footer
	reader  glseg.RangeReader
	batches [][]glseg.BlockRef
}

// prefetchResult is the outcome of opening one source.
type prefetchResult struct {
	src *sourceOpen
	err error
}

// sourcePrefetcher opens the sources of one merge ahead of the consumer, in
// source order.
//
// It is the C1 source read-ahead (docs/perf-design.md §4 item 2): at most ahead
// sources are open (or being opened) at any time, and the consumer waits for
// source i only when it actually needs it, so the network round-trips of the
// following sources overlap the decoding of the current one. every goroutine
// delivers through a buffered channel, so close() always returns and never leaks
// a goroutine, even when the merge aborted half-way.
type sourcePrefetcher struct {
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	results []chan prefetchResult
	// tokens bounds the number of open (or opening) sources; a token is given
	// back when the consumer takes the source, so prefetched sources count
	// against the memory budget of the merge.
	tokens chan struct{}
}

// newSourcePrefetcher starts opening n sources with open, at most ahead of them
// concurrently. open is called with the prefetcher's context and must honour it.
func newSourcePrefetcher(ctx context.Context, n, ahead int, open func(context.Context, int) (*sourceOpen, error)) *sourcePrefetcher {
	if ahead < 1 {
		ahead = 1
	}
	pctx, cancel := context.WithCancel(ctx)
	p := &sourcePrefetcher{
		ctx:     pctx,
		cancel:  cancel,
		results: make([]chan prefetchResult, n),
		tokens:  make(chan struct{}, ahead),
	}
	for i := 0; i < n; i++ {
		p.results[i] = make(chan prefetchResult, 1)
	}
	// One dispatcher takes the tokens in SOURCE ORDER and starts one goroutine per
	// source. Taking them in order is what makes the pipeline deadlock free: the
	// source the consumer waits for always holds a token (or already has its
	// result), so it can never be starved by later sources that raced ahead.
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for i := 0; i < n; i++ {
			select {
			case p.tokens <- struct{}{}:
			case <-pctx.Done():
				return
			}
			p.wg.Add(1)
			go func(i int) {
				defer p.wg.Done()
				src, err := open(pctx, i)
				p.results[i] <- prefetchResult{src: src, err: err}
			}(i)
		}
	}()
	return p
}

// next waits for source i and returns its result. The source still holds its
// prefetch token; release the token (see release) once the source was consumed,
// so the dispatcher starts the following source only then.
func (p *sourcePrefetcher) next(i int) (prefetchResult, error) {
	select {
	case r := <-p.results[i]:
		return r, nil
	case <-p.ctx.Done():
		return prefetchResult{}, p.ctx.Err()
	}
}

// release gives back the token of the source the consumer just finished, which
// lets the dispatcher open the following source.
func (p *sourcePrefetcher) release() {
	select {
	case <-p.tokens:
	default:
	}
}

// close cancels the prefetchers and waits for them all to return.
func (p *sourcePrefetcher) close() {
	p.cancel()
	p.wg.Wait()
}

// shouldWholeRead reports whether a source is read with one whole-object GET: it
// must be small enough (compactor.whole_read_max_bytes) and the caller must have
// admitted it to the merge's resident set (the streaming k-way merge needs all
// sources at once, so it caps the whole-read body sum).
func (c *Compactor) shouldWholeRead(m logdomain.ChunkManifest) bool {
	max := c.cfg.WholeReadMaxBytes
	return max > 0 && m.StoredBytes > 0 && m.StoredBytes <= max
}

// openSource opens one source segment for a merge: the whole object in one GET
// when whole says so, otherwise the ranged footer read over an object reader.
// Both paths parse the footer with glseg.ReadFooter, so the trailer/CRC and
// R1-028 header checks are exactly the ones of the ranged path.
func (c *Compactor) openSource(ctx context.Context, st objstore.Store, stages *stageClock, kind logdomain.SegmentKind, m logdomain.ChunkManifest, whole bool) (*sourceOpen, error) {
	src := &sourceOpen{}
	if whole {
		var data []byte
		err := stages.measure(ctx, func(ctx context.Context) error {
			b, rerr := objstore.ReadRangeBytes(ctx, st, m.S3Key, 0, -1)
			if rerr != nil {
				return rerr
			}
			if int64(len(b)) != m.StoredBytes {
				return fmt.Errorf("%w: whole-object read returned %d of %d bytes",
					glseg.ErrCorrupt, len(b), m.StoredBytes)
			}
			data = b
			return nil
		})
		if err != nil {
			return nil, err
		}
		src.reader = glseg.NewBytesReader(data)
	} else {
		src.reader = segread.NewObjectReader(st, m.S3Key, m.StoredBytes)
	}
	err := stages.measure(ctx, func(ctx context.Context) error {
		var ferr error
		// The manifest hint turns the footer read into one range GET; a stale
		// hint (0 or wrong) falls back to the speculative read.
		src.footer, ferr = glseg.ReadFooter(ctx, src.reader, glseg.WithFooterLen(m.FooterLen))
		return ferr
	})
	if err != nil {
		return nil, err
	}
	if src.footer.Meta.SegmentID != m.SegmentID {
		return nil, fmt.Errorf("footer id %q: %w", src.footer.Meta.SegmentID, glseg.ErrCorrupt)
	}
	if glsegKind(kind) != src.footer.Meta.Kind {
		return nil, fmt.Errorf("footer kind %q: %w", src.footer.Meta.Kind, glseg.ErrCorrupt)
	}
	src.batches = blockBatches(src.footer.AllBlocks())
	return src, nil
}

// decodedBatch is one decoded block batch on its way from a decode worker to the
// ordered consumer of a source. Only the field matching the segment kind is set.
type decodedBatch struct {
	logs  []logdomain.LogRecord
	spans []tracingdomain.Span
}

// addSource feeds the rows of one opened source into the builder in source
// order and block order.
//
// The block batches are fetched and decoded concurrently (read_concurrency), but
// delivered strictly in block order through an unbuffered hand-off channel per
// batch: at most read_concurrency decoded batches exist at any time, and the
// builder only ever sees the rows in the order the serial read produced them, so
// the merged segment (and its de-duplication of "first occurrence wins") is
// unchanged.
func (c *Compactor) addSource(ctx context.Context, stages *stageClock, lim *segread.Limiter, kind logdomain.SegmentKind,
	src *sourceOpen, logBuilder *glseg.LogBuilder, spanBuilder *glseg.SpanBuilder) error {
	if len(src.batches) == 0 {
		return nil
	}
	slots := make([]chan decodedBatch, len(src.batches))
	for i := range slots {
		slots[i] = make(chan decodedBatch)
	}
	done := make(chan error, 1)
	go func() {
		done <- segread.ForEach(ctx, lim, len(slots), func(gctx context.Context, i int) error {
			var batch decodedBatch
			err := stages.measure(gctx, func(mctx context.Context) error {
				if kind == logdomain.SegmentLog {
					recs, rerr := glseg.ReadLogBlocks(mctx, src.reader, src.batches[i])
					batch.logs = recs
					return rerr
				}
				spans, rerr := glseg.ReadSpanBlocks(mctx, src.reader, src.batches[i])
				batch.spans = spans
				return rerr
			})
			if err != nil {
				return err
			}
			select {
			case slots[i] <- batch:
				return nil
			case <-gctx.Done():
				return gctx.Err()
			}
		})
	}()
	for i := range slots {
		select {
		case batch := <-slots[i]:
			stages.measure(ctx, func(context.Context) error {
				for j := range batch.logs {
					logBuilder.Add(batch.logs[j])
				}
				for j := range batch.spans {
					spanBuilder.Add(batch.spans[j])
				}
				return nil
			})
		case err := <-done:
			if err == nil {
				err = fmt.Errorf("compactor: block batch pipeline ended before block %d", i)
			}
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// segread.ForEach returns nil once every batch was delivered and nil after a
	// cancellation of ctx, so the deliverer's verdict is the merge's verdict.
	return <-done
}

// memBudget is the memory budget of the merges running concurrently
// (compactor.max_inflight_raw_bytes): every split reserves its uncompressed size
// before it starts reading and releases it when it finishes, so several small
// merges fit into the budget while a full-size one runs alone.
//
// A split larger than the whole budget is allowed to run alone (it waits for the
// budget to be empty). The zero value is not usable; see newMemBudget.
type memBudget struct {
	mu      sync.Mutex
	limit   int64 // <= 0 means unlimited
	used    int64
	changed chan struct{}
	observe func(int64)
}

// newMemBudget returns a budget of limit uncompressed bytes. observe, when not
// nil, is called with the reserved bytes after every change (it runs under the
// budget lock, so the gauges cannot be updated out of order).
func newMemBudget(limit int64, observe func(int64)) *memBudget {
	return &memBudget{limit: limit, changed: make(chan struct{}), observe: observe}
}

// reserve blocks until n bytes fit into the budget or ctx is done. A nil budget
// (a Compactor built without New) never blocks.
func (b *memBudget) reserve(ctx context.Context, n int64) error {
	if b == nil {
		return nil
	}
	if n < 0 {
		n = 0
	}
	b.mu.Lock()
	for {
		if b.fits(n) {
			b.used += n
			b.notify()
			b.mu.Unlock()
			return nil
		}
		changed := b.changed
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
		b.mu.Lock()
	}
}

// fits reports whether n more bytes fit into the budget (b.mu held).
func (b *memBudget) fits(n int64) bool {
	if b.limit <= 0 || b.used == 0 {
		return true
	}
	return n <= b.limit && b.used+n <= b.limit
}

// release returns n reserved bytes.
func (b *memBudget) release(n int64) {
	if b == nil {
		return
	}
	if n < 0 {
		n = 0
	}
	b.mu.Lock()
	b.used -= n
	if b.used < 0 {
		b.used = 0
	}
	b.notify()
	close(b.changed)
	b.changed = make(chan struct{})
	b.mu.Unlock()
}

// inflight returns the reserved bytes.
func (b *memBudget) inflight() int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

// notify publishes b.used to the gauge (b.mu held).
func (b *memBudget) notify() {
	if b.observe != nil {
		b.observe(b.used)
	}
}
