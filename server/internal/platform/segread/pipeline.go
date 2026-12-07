package segread

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
)

// The ordered sliding-window block pipeline of docs/perf-design.md §3 Q1. It
// replaces the batch-barrier block scan (which waited for ALL blocks of a batch,
// the first one alone as a probe) with:
//
//	producer: next relevant tasks  ->  window (slow start 2 -> max)
//	   |                                    |
//	   +--> fetch (I/O slot + gate, released when the bytes are in memory)
//	                                        |
//	                            decode (separate CPU pool)  ->  ordered exit queue
//	                                                             |
//	                       consumer: strict task order, page cut-off, early cancel
//
// The consumer is the caller's goroutine and merges the rows in query order, so
// the result is identical to the batch implementation; only the scheduling
// changes. Tasks of one segment that are adjacent within the coalesce gap are
// fetched as ONE unit (one ranged GET, then split into blocks), and the window
// counts in-flight GET units rather than blocks.

// Defaults of PipelineConfig.
const (
	// DefaultInitialWindow is the number of fetch units the pipeline starts with
	// (slow start, replaces the single-block probe of the batch scan).
	DefaultInitialWindow = 2
	// DefaultMaxUnitBlocks bounds the blocks of one fetch unit, so one ranged GET
	// of a long segment run stays modest (the batch scan coalesced at most
	// query.concurrency blocks per request).
	DefaultMaxUnitBlocks = 32
	// HedgeSharePercent is the maximum fraction (percent) of the fetch units of
	// one query that may be hedged (docs/perf-design.md §3 Q1 P3).
	HedgeSharePercent = 5
)

// Hedge outcomes reported through PipelineObserver.OnHedge.
const (
	// HedgeOutcomeWon: the duplicate GET produced the result.
	HedgeOutcomeWon = "won"
	// HedgeOutcomeLost: the duplicate lost (the original won, or it failed).
	HedgeOutcomeLost = "lost"
)

// PipelineObserver receives the block pipeline's self-monitoring signals. It is
// optional; a nil observer disables every callback. Implementations must be safe
// for concurrent use.
type PipelineObserver interface {
	// OnPipelineCancelled reports the fetch units (and the blocks they cover)
	// that were cancelled or skipped by the page cut-off, i.e. the reads the
	// early cancel avoided (golog_cold_blocks_cancelled_total).
	OnPipelineCancelled(blocks int)
	// OnPipelineWindow reports the final window size of one pipeline run
	// (golog_cold_pipeline_window).
	OnPipelineWindow(n int)
	// OnHedge reports one hedge that was issued and its outcome
	// (HedgeOutcomeWon or HedgeOutcomeLost, golog_cold_hedged_total{outcome}).
	OnHedge(outcome string)
}

// BlockTask is one fetch unit of the pipeline: the blocks of ONE segment that a
// single ranged GET covers, contiguous in query order.
type BlockTask struct {
	// Segment is the segment the blocks belong to.
	Segment *Segment
	// Blocks are the blocks of the unit in query order.
	Blocks []glseg.BlockRef
}

// Task returns the i-th task of the unit.
func (b BlockTask) Task(i int) Task { return Task{Segment: b.Segment, Block: b.Blocks[i]} }

// Bytes returns the compressed size of the unit's blocks.
func (b BlockTask) Bytes() int64 {
	var n int64
	for _, blk := range b.Blocks {
		n += blk.CompLen
	}
	return n
}

// PipelineConfig configures one RunPipeline call. Fetch, Decode and Accept are
// required.
type PipelineConfig[T any] struct {
	// Tasks are the block reads of one time-overlap group, in query order
	// (segread.Group.Tasks).
	Tasks []Task
	// CoalesceGap is the largest unused gap (bytes) between two consecutive
	// blocks that still share ONE ranged GET; 0 means glseg.CoalesceGapBytes
	// (query.coalesce_gap_bytes after benchmarking on real S3).
	CoalesceGap int64
	// MaxUnitBlocks bounds the blocks of one fetch unit (default
	// DefaultMaxUnitBlocks).
	MaxUnitBlocks int
	// InitialWindow is the number of fetch units in flight at the start
	// (default DefaultInitialWindow).
	InitialWindow int
	// MaxWindow is the widest window; the producer grows the window by one per
	// completed fetch up to it (query.concurrency). 0 means InitialWindow (no
	// slow start).
	MaxWindow int
	// DecodeConcurrency bounds the concurrent decodes (query.decode_concurrency;
	// 0 means GOMAXPROCS).
	DecodeConcurrency int
	// IO is the per-query I/O limiter: one slot (and one process-wide gate slot
	// when the limiter is gated) is held for the range GET only, never for the
	// decode.
	IO *Limiter
	// Fetch performs the ranged GET of one unit (I/O phase, I/O slot held).
	Fetch func(ctx context.Context, t BlockTask) (*glseg.RawBlocks, error)
	// Decode turns the fetched bytes into the rows of every block (CPU phase,
	// no I/O slot held).
	Decode func(ctx context.Context, raw *glseg.RawBlocks) ([]glseg.DecodedBlock[T], error)
	// Accept is called strictly in task order by the single consumer, with the
	// rows of one task or the error of its fetch/decode. It returns stop=true to
	// end the scan without error (the page is decided); a query-level failure is
	// remembered by the caller.
	Accept func(t Task, rows []T, err error) (stop bool)
	// Relevant is re-evaluated by the producer right before issuing each fetch,
	// so tasks made irrelevant by the page cut-off are skipped (it may run
	// concurrently with Accept: it must read only state Accept publishes).
	Relevant func(t Task) bool
	// Issue is called by the producer once per fetch unit before it is issued
	// (the scan-budget admission: MaxBytes/MaxSegments are checked exactly like
	// the batch scan checked them per batch). Returning an error stops the issue
	// phase and is returned by RunPipeline after the outstanding units were
	// consumed.
	Issue func(t BlockTask) error
	// HedgeAfter, when positive, starts ONE duplicate GET for a unit whose first
	// GET has not returned after that delay; the first success wins and the loser
	// is cancelled (query.hedge_after, default 0 = off).
	HedgeAfter time.Duration
	// MaxHedges overrides the hedge cap of one run (default
	// HedgeSharePercent of the tasks, at least 1).
	MaxHedges int
	// Observer receives the pipeline's counters; nil disables them.
	Observer PipelineObserver
}

// pipelineDefaults fills in the documented defaults.
func (c PipelineConfig[T]) pipelineDefaults() PipelineConfig[T] {
	if c.CoalesceGap <= 0 {
		c.CoalesceGap = glseg.CoalesceGapBytes
	}
	if c.MaxUnitBlocks <= 0 {
		c.MaxUnitBlocks = DefaultMaxUnitBlocks
	}
	if c.InitialWindow <= 0 {
		c.InitialWindow = DefaultInitialWindow
	}
	if c.MaxWindow <= 0 {
		c.MaxWindow = c.InitialWindow
	}
	if c.InitialWindow > c.MaxWindow {
		c.InitialWindow = c.MaxWindow
	}
	if c.DecodeConcurrency <= 0 {
		c.DecodeConcurrency = runtime.GOMAXPROCS(0)
	}
	if c.MaxHedges < 0 {
		c.MaxHedges = 0
	}
	return c
}

// validate reports the missing callbacks.
func (c PipelineConfig[T]) validate() error {
	switch {
	case c.Fetch == nil:
		return errors.New("segread: pipeline: nil Fetch")
	case c.Decode == nil:
		return errors.New("segread: pipeline: nil Decode")
	case c.Accept == nil:
		return errors.New("segread: pipeline: nil Accept")
	}
	return nil
}

// RunPipeline runs the ordered sliding-window block pipeline over cfg.Tasks with
// the calling goroutine as the single consumer.
//
// It returns nil once every relevant task was consumed or the page cut-off ended
// the scan, the error Issue returned when the scan budget ended the issue phase,
// ctx.Err() (or the fetch error) when the query was cancelled, and any error the
// decode stage produced (per-task errors reach Accept instead). Outstanding
// fetches are cancelled on every early return, so the waste is bounded by the
// current window and no goroutine survives the call.
func RunPipeline[T any](ctx context.Context, cfg PipelineConfig[T]) error {
	cfg = cfg.pipelineDefaults()
	if err := cfg.validate(); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	obs := cfg.Observer
	if obs == nil {
		obs = noopPipelineObserver{}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(cfg.Tasks) == 0 {
		obs.OnPipelineWindow(cfg.InitialWindow)
		return nil
	}

	gctx, cancel := context.WithCancel(ctx)
	run := &pipelineRun[T]{
		cfg:       cfg,
		gctx:      gctx,
		cancel:    cancel,
		obs:       obs,
		win:       &pipelineWindow{limit: cfg.InitialWindow, max: cfg.MaxWindow, wake: make(chan struct{}, 1)},
		decode:    make(chan struct{}, cfg.DecodeConcurrency),
		units:     make(chan *pipelineUnit[T], cfg.MaxWindow),
		maxHedges: hedgeBudget(len(cfg.Tasks), cfg.MaxHedges),
	}
	producerDone := make(chan error, 1)
	go func() { producerDone <- run.produce() }()

	natural := run.consume()
	cancel()
	issueErr := <-producerDone
	run.launched.Wait()
	err := issueErr
	if natural {
		// Nothing relevant was left when the consumer stopped: the issue phase
		// stopped on a task the page cut-off had already excluded, so the page is
		// complete and the scan was not cut short. The batch scan could report a
		// false positive here because it decided the stop flag at a batch boundary;
		// this decision is taken on the FINAL state, so it never depends on
		// scheduling.
		err = nil
	}
	if cerr := ctx.Err(); cerr != nil {
		// A cancelled query is always reported as such, even when the consumer
		// stopped first: the callers treat it as a query-level failure.
		err = cerr
	}
	// Report what the early cancel avoided: issued-but-unconsumed blocks plus the
	// tasks the producer skipped as irrelevant after the page was decided.
	if cancelled := int(run.issuedBlocks.Load()) - run.consumedBlocks + run.skippedBlocks; cancelled > 0 {
		obs.OnPipelineCancelled(cancelled)
	}
	obs.OnPipelineWindow(run.win.current())
	return err
}

// hedgeBudget returns the maximum number of hedged units of one run: the
// configured override, or HedgeSharePercent of the tasks with a minimum of one.
func hedgeBudget(tasks, override int) int {
	if override > 0 {
		return override
	}
	n := tasks * HedgeSharePercent / 100
	if n < 1 {
		n = 1
	}
	return n
}

// noopPipelineObserver is the observer of a run without one.
type noopPipelineObserver struct{}

func (noopPipelineObserver) OnPipelineCancelled(int) {}
func (noopPipelineObserver) OnPipelineWindow(int)    {}
func (noopPipelineObserver) OnHedge(string)          {}

// pipelineUnit is one fetch unit in flight.
type pipelineUnit[T any] struct {
	tasks []Task
	// first is the index of tasks[0] in the task list and next the index of the
	// first task after the unit.
	first int
	next  int
	// res receives exactly one result (buffered, so a producer-side cancel never
	// leaks a fetch goroutine).
	res chan pipelineResult[T]
}

// blockTask returns the unit as the Fetch/Issue argument.
func (u *pipelineUnit[T]) blockTask() BlockTask {
	blocks := make([]glseg.BlockRef, len(u.tasks))
	for i := range u.tasks {
		blocks[i] = u.tasks[i].Block
	}
	return BlockTask{Segment: u.tasks[0].Segment, Blocks: blocks}
}

// pipelineResult is the outcome of one unit: rows per task in query order, or
// the error of the fetch/decode.
type pipelineResult[T any] struct {
	rows [][]T
	err  error
}

// pipelineRun is the state of one RunPipeline call.
type pipelineRun[T any] struct {
	cfg    PipelineConfig[T]
	gctx   context.Context
	cancel context.CancelFunc
	obs    PipelineObserver
	win    *pipelineWindow
	decode chan struct{}
	units  chan *pipelineUnit[T]

	// launched tracks every fetch/decode goroutine.
	launched sync.WaitGroup
	// issuedBlocks counts the blocks of the units the producer issued.
	issuedBlocks atomic.Int64
	// consumedBlocks counts the blocks the consumer accepted.
	consumedBlocks int
	// skippedBlocks counts the tasks the producer skipped as irrelevant.
	skippedBlocks int
	// hedges counts the reserved hedges (never more than maxHedges).
	hedges    atomic.Int64
	maxHedges int
}

// produce builds the fetch units lazily, in query order, and issues them while
// the window has room. It closes run.units when it stops.
func (r *pipelineRun[T]) produce() error {
	defer close(r.units)
	cfg := r.cfg
	n := len(cfg.Tasks)
	i := 0
	for i < n {
		if r.gctx.Err() != nil {
			return nil // the consumer reports the cancellation
		}
		for i < n && !r.relevant(cfg.Tasks[i]) {
			r.skippedBlocks++
			i++
		}
		if i >= n {
			return nil
		}
		first := cfg.Tasks[i]
		u := &pipelineUnit[T]{tasks: []Task{first}, first: i}
		segID := first.Segment.SegmentID()
		// [lo, hi) is the file range the unit's blocks cover so far. Query order
		// and file order differ for OrderDesc, so the gap to the next block is
		// measured against that span, exactly like glseg.FetchBlocks coalesces.
		lo, hi := first.Block.Offset, first.Block.End()
		i++
		for i < n && len(u.tasks) < cfg.MaxUnitBlocks {
			t := cfg.Tasks[i]
			if t.Segment.SegmentID() != segID {
				break
			}
			if !r.relevant(t) {
				r.skippedBlocks++
				i++
				continue
			}
			off, end := t.Block.Offset, t.Block.End()
			gap := int64(0)
			switch {
			case off > hi:
				gap = off - hi
			case lo > end:
				gap = lo - end
			}
			if gap > cfg.CoalesceGap {
				break
			}
			u.tasks = append(u.tasks, t)
			if off < lo {
				lo = off
			}
			if end > hi {
				hi = end
			}
			i++
		}
		u.next = i
		u.res = make(chan pipelineResult[T], 1)
		if cfg.Issue != nil {
			if err := cfg.Issue(u.blockTask()); err != nil {
				return err
			}
		}
		if _, err := r.win.acquire(r.gctx); err != nil {
			return nil
		}
		r.issuedBlocks.Add(int64(len(u.tasks)))
		r.launched.Add(1)
		go r.fetchDecode(u, r.reserveHedge())
		select {
		case r.units <- u:
		case <-r.gctx.Done():
			return nil
		}
	}
	return nil
}

// reserveHedge reports whether the next unit may be hedged.
func (r *pipelineRun[T]) reserveHedge() bool {
	if r.cfg.HedgeAfter <= 0 || r.maxHedges <= 0 {
		return false
	}
	return int(r.hedges.Add(1)) <= r.maxHedges
}

// relevant evaluates the caller's cut-off predicate (always relevant without one).
func (r *pipelineRun[T]) relevant(t Task) bool {
	return r.cfg.Relevant == nil || r.cfg.Relevant(t)
}

// fetchDecode is the body of one unit: fetch (I/O slot), release the I/O and
// window slots, then decode in the CPU pool and publish the rows.
func (r *pipelineRun[T]) fetchDecode(u *pipelineUnit[T], hedge bool) {
	defer r.launched.Done()
	var res pipelineResult[T]
	raw, err := r.fetch(u.blockTask(), hedge)
	// The range GET is over: the window slot and the I/O (and gate) slot are
	// free again, so a slow decode never holds object-store capacity
	// (docs/perf-design.md §3 Q1).
	r.win.release()
	if err != nil {
		res.err = err
		u.res <- res
		return
	}
	select {
	case r.decode <- struct{}{}:
	case <-r.gctx.Done():
		res.err = r.gctx.Err()
		u.res <- res
		return
	}
	decoded, derr := r.cfg.Decode(r.gctx, raw)
	<-r.decode
	if derr != nil {
		res.err = derr
		u.res <- res
		return
	}
	res.rows, res.err = orderRows(u.tasks, decoded)
	u.res <- res
}

// fetch runs the I/O phase of one unit, optionally hedged.
func (r *pipelineRun[T]) fetch(bt BlockTask, hedge bool) (*glseg.RawBlocks, error) {
	get := func(ctx context.Context) (*glseg.RawBlocks, error) {
		if r.cfg.IO != nil {
			if err := r.cfg.IO.Acquire(ctx); err != nil {
				return nil, err
			}
			defer r.cfg.IO.Release()
		}
		return r.cfg.Fetch(ctx, bt)
	}
	if !hedge || r.cfg.HedgeAfter <= 0 {
		return get(r.gctx)
	}
	raw, outcome, err := Hedge(r.gctx, r.cfg.HedgeAfter, get)
	switch outcome {
	case HedgeWon:
		r.obs.OnHedge(HedgeOutcomeWon)
	case HedgeLost:
		r.obs.OnHedge(HedgeOutcomeLost)
	}
	return raw, err
}

// consume merges the rows of the units strictly in task order and stops early
// once the page cut-off excludes every remaining task. It reports whether the
// scan ended because nothing relevant remained (true) rather than because the
// caller's Accept stopped it (false).
func (r *pipelineRun[T]) consume() (natural bool) {
	sweep := 0
	n := len(r.cfg.Tasks)
	for u := range r.units {
		res := <-u.res
		for k, t := range u.tasks {
			var rows []T
			if res.err == nil && k < len(res.rows) {
				rows = res.rows[k]
			}
			if r.cfg.Accept(t, rows, res.err) {
				return false
			}
			if res.err == nil {
				r.consumedBlocks++
			}
			// Early cancel: once the page is decided and the cut-off excludes every
			// remaining task, nothing that is still in flight can change the page,
			// so the rest of this unit (and every issued unit) is dropped
			// (docs/perf-design.md §3 Q1). The sweep cursor only moves forward: a
			// task found irrelevant stays irrelevant because the cut-off only ever
			// moves towards exclusion.
			if idx := u.first + k + 1; idx > sweep {
				sweep = idx
			}
			for sweep < n && !r.relevant(r.cfg.Tasks[sweep]) {
				sweep++
			}
			if sweep >= n {
				return true
			}
		}
	}
	// The producer stopped issuing (budget stop, early stop or cancellation);
	// whether that truncated the scan is decided by the caller with the
	// consumer's last relevance sweep above.
	return false
}

// orderRows returns the decoded rows in task order (RawBlocks reports them in
// file order, which is the reverse of the query order for OrderDesc).
func orderRows[T any](tasks []Task, decoded []glseg.DecodedBlock[T]) ([][]T, error) {
	rows := make([][]T, len(tasks))
	if len(tasks) == 1 {
		// Fast path: one block per unit (no reordering possible).
		if len(decoded) != 1 || decoded[0].Block.Index != tasks[0].Block.Index {
			return nil, fmt.Errorf("segread: pipeline: decoded %d block(s) for one task", len(decoded))
		}
		rows[0] = decoded[0].Rows
		return rows, nil
	}
	byIndex := make(map[int][]T, len(decoded))
	for i := range decoded {
		byIndex[decoded[i].Block.Index] = decoded[i].Rows
	}
	for i, t := range tasks {
		got, ok := byIndex[t.Block.Index]
		if !ok {
			return nil, fmt.Errorf("segread: pipeline: block %d of segment %q was not decoded",
				t.Block.Index, t.Segment.SegmentID())
		}
		rows[i] = got
	}
	return rows, nil
}

// pipelineWindow is the slow-start window: it admits limit in-flight fetch units
// and grows the limit by one per completed fetch up to max.
type pipelineWindow struct {
	mu       sync.Mutex
	limit    int
	max      int
	inflight int
	// wake is signalled after a slot is freed (capacity one: only the producer
	// waits on it).
	wake chan struct{}
}

// acquire takes one in-flight slot, blocking until the window has room or ctx
// ends.
func (w *pipelineWindow) acquire(ctx context.Context) (int, error) {
	for {
		w.mu.Lock()
		if w.inflight < w.limit {
			w.inflight++
			limit := w.limit
			w.mu.Unlock()
			return limit, nil
		}
		w.mu.Unlock()
		select {
		case <-w.wake:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// release frees one in-flight slot and grows the window by one up to its maximum.
func (w *pipelineWindow) release() {
	w.mu.Lock()
	if w.inflight > 0 {
		w.inflight--
	}
	if w.limit < w.max {
		w.limit++
	}
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// current returns the current window limit.
func (w *pipelineWindow) current() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.limit
}

// Hedge runs get once and, when it has not returned after delay, starts ONE
// duplicate with an independent context: the first success wins and the loser is
// cancelled. Each attempt performs its own I/O admission (get is expected to
// take the limiter and the gate), so the duplicate can never exceed the
// configured capacity. Only idempotent range GETs may be hedged
// (docs/perf-design.md §3 Q1 P3).
//
// A delay <= 0 or a nil get disables the duplicate. The goroutines always exit
// through the buffered result channels, so no goroutine outlives the call.
func Hedge[T any](ctx context.Context, delay time.Duration, get func(context.Context) (T, error)) (T, HedgeOutcome, error) {
	var zero T
	if get == nil {
		return zero, HedgeNone, errors.New("segread: nil hedge function")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if delay <= 0 {
		v, err := get(ctx)
		return v, HedgeNone, err
	}
	type hedgeResult struct {
		v   T
		err error
	}
	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	first := make(chan hedgeResult, 1)
	go func() {
		v, err := get(firstCtx)
		first <- hedgeResult{v: v, err: err}
	}()
	if err := ctx.Err(); err != nil {
		return zero, HedgeNone, err
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	var firstRes hedgeResult
	select {
	case firstRes = <-first:
		return firstRes.v, HedgeNone, firstRes.err
	case <-timer.C:
	case <-ctx.Done():
		return zero, HedgeNone, ctx.Err()
	}

	secondCtx, cancelSecond := context.WithCancel(ctx)
	defer cancelSecond()
	second := make(chan hedgeResult, 1)
	go func() {
		v, err := get(secondCtx)
		second <- hedgeResult{v: v, err: err}
	}()
	select {
	case got := <-second:
		if got.err == nil {
			cancelFirst() // the duplicate won: release the loser
			return got.v, HedgeWon, nil
		}
		// The duplicate failed: fall back to the original.
		select {
		case orig := <-first:
			return orig.v, HedgeLost, orig.err
		case <-ctx.Done():
			return zero, HedgeLost, ctx.Err()
		}
	case orig := <-first:
		if orig.err == nil {
			cancelSecond()
			return orig.v, HedgeLost, nil
		}
		return orig.v, HedgeLost, orig.err
	case <-ctx.Done():
		return zero, HedgeLost, ctx.Err()
	}
}

// HedgeOutcome reports how one Hedge call ended.
type HedgeOutcome int

// Hedge outcomes.
const (
	// HedgeNone: the first attempt finished within the hedge delay.
	HedgeNone HedgeOutcome = iota
	// HedgeWon: the duplicate GET produced the result.
	HedgeWon
	// HedgeLost: the duplicate was cancelled or failed; the original was used.
	HedgeLost
)

// MaxWindowObserver adapts a PipelineObserver to a per-QUERY window
// distribution: the pipeline reports the final window of every run (= one
// time-overlap group), and this observer forwards the counters immediately while
// keeping the widest window until Finish (golog_cold_pipeline_window is a
// per-query histogram). It is safe for concurrent use.
type MaxWindowObserver struct {
	Inner PipelineObserver

	mu  sync.Mutex
	max int
}

// NewMaxWindowObserver returns an aggregator over inner (nil means "no
// observation": every method of the returned observer is a no-op).
func NewMaxWindowObserver(inner PipelineObserver) *MaxWindowObserver {
	return &MaxWindowObserver{Inner: inner}
}

// OnPipelineCancelled forwards the cancelled-block count.
func (o *MaxWindowObserver) OnPipelineCancelled(blocks int) {
	if o == nil || o.Inner == nil || blocks <= 0 {
		return
	}
	o.Inner.OnPipelineCancelled(blocks)
}

// OnPipelineWindow remembers the widest window of the query.
func (o *MaxWindowObserver) OnPipelineWindow(n int) {
	if o == nil {
		return
	}
	o.mu.Lock()
	if n > o.max {
		o.max = n
	}
	o.mu.Unlock()
}

// OnHedge forwards one hedge outcome.
func (o *MaxWindowObserver) OnHedge(outcome string) {
	if o == nil || o.Inner == nil {
		return
	}
	o.Inner.OnHedge(outcome)
}

// Finish reports the widest window of the query exactly once (no report when no
// pipeline ran, e.g. an empty window). It is idempotent.
func (o *MaxWindowObserver) Finish() {
	if o == nil {
		return
	}
	o.mu.Lock()
	n := o.max
	o.max = 0
	o.mu.Unlock()
	if n > 0 && o.Inner != nil {
		o.Inner.OnPipelineWindow(n)
	}
}
