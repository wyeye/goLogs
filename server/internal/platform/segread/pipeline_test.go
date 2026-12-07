package segread_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
)

// The pipeline tests of docs/perf-design.md §3 Q1: strict in-order delivery with
// out-of-order completion, slow start, early cancel, error ordering, the separate
// I/O and decode pools and hedged GETs. Every test uses fake Fetch/Decode
// callbacks, so no object store is involved and the timing is deterministic
// (channels instead of sleeps).

// pipelineTask builds one task with its own segment, so units never coalesce.
func pipelineTask(i int) segread.Task {
	return segread.Task{
		Segment: &segread.Segment{Manifest: logdomain.ChunkManifest{SegmentID: fmt.Sprintf("seg-%02d", i)}},
		Block:   glseg.BlockRef{Index: i, Offset: int64(i) * 100, CompLen: 10, RawLen: 20, Rows: 1},
	}
}

// pipelineTasks builds n single-block tasks, each in its own segment.
func pipelineTasks(n int) []segread.Task {
	tasks := make([]segread.Task, n)
	for i := range tasks {
		tasks[i] = pipelineTask(i)
	}
	return tasks
}

// fakeFetch returns RawBlocks that decode to the block index as the single row.
func fakeFetch(_ context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
	groups := make([]glseg.RawBlockGroup, 0, len(bt.Blocks))
	for _, b := range bt.Blocks {
		groups = append(groups, glseg.RawBlockGroup{Off: b.Offset, Blocks: []glseg.BlockRef{b}})
	}
	return &glseg.RawBlocks{Groups: groups, Blocks: bt.Blocks}, nil
}

// fakeDecode turns every fetched block into one row holding its block index.
func fakeDecode(_ context.Context, raw *glseg.RawBlocks) ([]glseg.DecodedBlock[int], error) {
	out := make([]glseg.DecodedBlock[int], 0, len(raw.Blocks))
	for _, b := range raw.Blocks {
		out = append(out, glseg.DecodedBlock[int]{Block: b, Rows: []int{b.Index}})
	}
	return out, nil
}

// recordingObserver records the pipeline's counters.
type recordingObserver struct {
	mu        sync.Mutex
	cancelled int
	windows   []int
	hedges    []string
}

func (o *recordingObserver) OnPipelineCancelled(blocks int) {
	o.mu.Lock()
	o.cancelled += blocks
	o.mu.Unlock()
}

func (o *recordingObserver) OnPipelineWindow(n int) {
	o.mu.Lock()
	o.windows = append(o.windows, n)
	o.mu.Unlock()
}

func (o *recordingObserver) OnHedge(outcome string) {
	o.mu.Lock()
	o.hedges = append(o.hedges, outcome)
	o.mu.Unlock()
}

func (o *recordingObserver) counts() (cancelled int, windows []int, hedges []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.cancelled, append([]int(nil), o.windows...), append([]string(nil), o.hedges...)
}

// TestPipelineAcceptsStrictlyInOrderWithOutOfOrderCompletion delivers the units
// out of order (the newest unit finishes first) and still calls Accept in task
// order.
func TestPipelineAcceptsStrictlyInOrderWithOutOfOrderCompletion(t *testing.T) {
	const n = 4
	started := make(chan int, n)
	fetched := make(chan int, n)
	finish := make([]chan struct{}, n)
	for i := range finish {
		finish[i] = make(chan struct{})
	}
	var (
		mu       sync.Mutex
		accepted []int
	)
	done := make(chan error, 1)
	go func() {
		done <- segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
			Tasks:         pipelineTasks(n),
			InitialWindow: n,
			MaxWindow:     n,
			Fetch: func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
				i := bt.Blocks[0].Index
				started <- i
				select {
				case <-finish[i]:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				fetched <- i
				return fakeFetch(ctx, bt)
			},
			Decode: fakeDecode,
			Accept: func(it segread.Task, rows []int, err error) bool {
				require.NoError(t, err)
				require.Len(t, rows, 1)
				mu.Lock()
				accepted = append(accepted, rows[0])
				mu.Unlock()
				return false
			},
		})
	}()
	// All units are in flight (window == n): make them complete newest first.
	seen := make(map[int]struct{}, n)
	for i := 0; i < n; i++ {
		seen[<-started] = struct{}{}
	}
	require.Len(t, seen, n, "every unit must be in flight at the start")
	for i := n - 1; i >= 0; i-- {
		close(finish[i])
		require.Equal(t, i, <-fetched, "unit %d must complete before unit %d", i, i-1)
	}
	require.NoError(t, <-done)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []int{0, 1, 2, 3}, accepted,
		"accept must see the tasks in query order even though they completed backwards")
}

// TestPipelineSlowStart pins the window growth: InitialWindow units in flight at
// the start, +1 per completed fetch up to MaxWindow.
func TestPipelineSlowStart(t *testing.T) {
	const n = 8
	// Deterministic growth: gate every fetch and observe how many are admitted
	// while the earlier ones are still blocked.
	obs := &recordingObserver{}
	var (
		started   atomic.Int64
		inFlight  atomic.Int64
		peak      atomic.Int64
		fetchDone = make(chan struct{})
		waiter    = make(chan struct{})
	)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
			Tasks:         pipelineTasks(n),
			InitialWindow: 2,
			MaxWindow:     4,
			Observer:      obs,
			Fetch: func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
				started.Add(1)
				cur := inFlight.Add(1)
				for {
					old := peak.Load()
					if cur <= old || peak.CompareAndSwap(old, cur) {
						break
					}
				}
				<-fetchDone
				inFlight.Add(-1)
				return fakeFetch(ctx, bt)
			},
			Decode: fakeDecode,
			Accept: func(_ segread.Task, _ []int, err error) bool {
				require.NoError(t, err)
				return false
			},
		})
		require.NoError(t, err)
		close(waiter)
	}()
	require.Eventually(t, func() bool { return started.Load() == 2 }, time.Second, time.Millisecond,
		"the window must start at initial_window (2)")
	close(fetchDone) // let them all through
	<-waiter
	wg.Wait()
	require.LessOrEqual(t, peak.Load(), int64(4), "the window must never exceed max_window")
	cancelled, windows, hedges := obs.counts()
	require.Equal(t, 4, windows[len(windows)-1], "the window must grow to max_window")
	require.Zero(t, cancelled)
	require.Empty(t, hedges)
}

// TestPipelineCancelOnStopLeavesNoGoroutine stops the consumer after the first
// task while ten more fetches are blocked: the pipeline must cancel them, return
// without error and leave no goroutine behind.
func TestPipelineCancelOnStopLeavesNoGoroutine(t *testing.T) {
	const n = 12
	before := runtime.NumGoroutine()
	obs := &recordingObserver{}
	cancelledCtx := make(chan struct{}, n)
	err := segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:         pipelineTasks(n),
		InitialWindow: 4,
		MaxWindow:     4,
		Observer:      obs,
		Fetch: func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
			if bt.Blocks[0].Index == 0 {
				return fakeFetch(ctx, bt) // the first unit must complete
			}
			<-ctx.Done() // blocked until the pipeline cancels
			cancelledCtx <- struct{}{}
			return nil, ctx.Err()
		},
		Decode: fakeDecode,
		Accept: func(_ segread.Task, _ []int, err error) bool {
			return true // the page is decided after the first task
		},
	})
	require.NoError(t, err, "a consumer stop is not an error")
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= before+1 }, time.Second, time.Millisecond,
		"goroutine leak: %d -> %d", before, runtime.NumGoroutine())
	require.Eventually(t, func() bool { return len(cancelledCtx) > 0 }, time.Second, time.Millisecond)
	cancelled, windows, _ := obs.counts()
	require.Positive(t, cancelled, "the blocks of the cancelled units must be counted")
	require.Equal(t, []int{4}, windows)
}

// TestPipelineErrorsAreDeliveredInOrder reports a fetch failure of one unit
// between successful ones and expects the failures in task order.
func TestPipelineErrorsAreDeliveredInOrder(t *testing.T) {
	const n = 6
	boom := errors.New("s3: 500")
	var seen []string
	err := segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:         pipelineTasks(n),
		InitialWindow: 3,
		MaxWindow:     3,
		Fetch: func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
			if bt.Blocks[0].Index == 2 {
				return nil, boom
			}
			return fakeFetch(ctx, bt)
		},
		Decode: fakeDecode,
		Accept: func(it segread.Task, rows []int, err error) bool {
			if err != nil {
				require.ErrorIs(t, err, boom)
				seen = append(seen, fmt.Sprintf("%d:err", it.Block.Index))
				return false
			}
			seen = append(seen, fmt.Sprintf("%d:%d", it.Block.Index, rows[0]))
			return false
		},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"0:0", "1:1", "2:err", "3:3", "4:4", "5:5"}, seen)
}

// TestPipelineContextCancel returns the caller's context error and cancels the
// in-flight fetches.
func TestPipelineContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var fetches atomic.Int64
	err := segread.RunPipeline(ctx, segread.PipelineConfig[int]{
		Tasks:         pipelineTasks(8),
		InitialWindow: 2,
		MaxWindow:     2,
		Fetch: func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
			if fetches.Add(1) == 1 {
				cancel()
				return nil, ctx.Err()
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
		Decode: fakeDecode,
		Accept: func(_ segread.Task, _ []int, err error) bool {
			return err != nil && errors.Is(err, context.Canceled)
		},
	})
	require.ErrorIs(t, err, context.Canceled)
}

// TestPipelineGateBusyAborts pins the Q2 contract on the block path: a busy
// process-wide gate reaches Accept as an error (which the callers treat as
// fatal) instead of being swallowed.
func TestPipelineGateBusyAborts(t *testing.T) {
	gate := segread.NewGate(segread.GateConfig{Capacity: 1, QueueTimeout: 10 * time.Millisecond})
	require.NotNil(t, gate)
	holder, err := gate.Acquire(context.Background(), segread.NewOwner(), segread.PriorityNormal)
	require.NoError(t, err)
	defer holder()

	lim := segread.NewGatedLimiter(2, gate, segread.PriorityNormal)
	var got error
	err = segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:         pipelineTasks(3),
		InitialWindow: 1,
		MaxWindow:     1,
		IO:            lim,
		Fetch:         fakeFetch,
		Decode:        fakeDecode,
		Accept: func(_ segread.Task, _ []int, err error) bool {
			got = err
			return true
		},
	})
	require.NoError(t, err)
	require.ErrorIs(t, got, segread.ErrGateBusy)
	require.Zero(t, gate.Waiting(), "a rejected acquire leaves no waiter behind")
}

// TestPipelineDecodePoolIsBounded checks decode_concurrency: no more decodes than
// configured run at the same time.
func TestPipelineDecodePoolIsBounded(t *testing.T) {
	const decodeConcurrency = 2
	var inflight, peak atomic.Int64
	err := segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:             pipelineTasks(16),
		InitialWindow:     8,
		MaxWindow:         8,
		DecodeConcurrency: decodeConcurrency,
		Fetch:             fakeFetch,
		Decode: func(ctx context.Context, raw *glseg.RawBlocks) ([]glseg.DecodedBlock[int], error) {
			cur := inflight.Add(1)
			for {
				old := peak.Load()
				if cur <= old || peak.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			inflight.Add(-1)
			return fakeDecode(ctx, raw)
		},
		Accept: func(_ segread.Task, _ []int, err error) bool {
			require.NoError(t, err)
			return false
		},
	})
	require.NoError(t, err)
	require.LessOrEqual(t, peak.Load(), int64(decodeConcurrency))
	require.Positive(t, peak.Load())
}

// TestPipelineReleasesIOSlotBeforeDecode proves the I/O slot (and the gate slot)
// is held for the range GET only: with an I/O limiter of ONE slot, a slow decode
// must not block the next fetch.
func TestPipelineReleasesIOSlotBeforeDecode(t *testing.T) {
	lim := segread.NewLimiter(1)
	require.Equal(t, 1, lim.Capacity())
	var fetchStarts atomic.Int64
	secondFetch := make(chan struct{})
	firstDecode := make(chan struct{})
	err := segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:         pipelineTasks(2),
		InitialWindow: 2,
		MaxWindow:     2,
		IO:            lim,
		Fetch: func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
			if fetchStarts.Add(1) == 2 {
				close(secondFetch)
			}
			return fakeFetch(ctx, bt)
		},
		Decode: func(ctx context.Context, raw *glseg.RawBlocks) ([]glseg.DecodedBlock[int], error) {
			if raw.Blocks[0].Index == 0 {
				close(firstDecode)
				select {
				case <-secondFetch:
				case <-time.After(2 * time.Second):
					return nil, errors.New("the second fetch never started: the I/O slot is held during the decode")
				}
			}
			return fakeDecode(ctx, raw)
		},
		Accept: func(_ segread.Task, _ []int, err error) bool {
			require.NoError(t, err)
			return false
		},
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), fetchStarts.Load())
	require.NotNil(t, firstDecode)
}

// TestPipelineSkipsIrrelevantTasks checks that Relevant is re-evaluated before
// every fetch: a task the consumer made irrelevant is never fetched, and the scan
// ends once every remaining task is irrelevant.
func TestPipelineSkipsIrrelevantTasks(t *testing.T) {
	const n = 10
	var (
		fetched  []int
		mu       sync.Mutex
		relevant atomic.Int64 // tasks considered relevant so far
	)
	relevant.Store(2) // only the first two tasks stay relevant
	err := segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:         pipelineTasks(n),
		InitialWindow: 1,
		MaxWindow:     1,
		Fetch: func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
			mu.Lock()
			fetched = append(fetched, bt.Blocks[0].Index)
			mu.Unlock()
			return fakeFetch(ctx, bt)
		},
		Decode:   fakeDecode,
		Relevant: func(it segread.Task) bool { return int64(it.Block.Index) < relevant.Load() },
		Accept: func(_ segread.Task, _ []int, err error) bool {
			require.NoError(t, err)
			return false
		},
	})
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, fetched, "tasks beyond the cut-off must never be fetched")
}

// TestPipelineIssueStopKeepsConsumedUnits pins the scan-budget path: when Issue
// stops the producer, the already issued units are still consumed and the
// caller's sentinel is returned.
func TestPipelineIssueStopKeepsConsumedUnits(t *testing.T) {
	stop := errors.New("budget")
	var accepted []int
	obs := &recordingObserver{}
	err := segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:         pipelineTasks(8),
		InitialWindow: 1,
		MaxWindow:     1,
		Observer:      obs,
		Issue: func(bt segread.BlockTask) error {
			if bt.Blocks[0].Index == 2 {
				return stop
			}
			return nil
		},
		Fetch:  fakeFetch,
		Decode: fakeDecode,
		Accept: func(it segread.Task, rows []int, err error) bool {
			require.NoError(t, err)
			accepted = append(accepted, rows[0])
			return false
		},
	})
	require.ErrorIs(t, err, stop)
	require.Equal(t, []int{0, 1}, accepted)
}

// TestPipelineCoalescesAdjacentBlocksOfOneSegment fetches the adjacent blocks of
// one segment with ONE unit (one ranged GET) and maps the decoded rows back to
// the task order, which is the reverse of the file order for OrderDesc.
func TestPipelineCoalescesAdjacentBlocksOfOneSegment(t *testing.T) {
	seg := &segread.Segment{Manifest: logdomain.ChunkManifest{SegmentID: "coalesced"}}
	blocks := make([]glseg.BlockRef, 5)
	for i := range blocks {
		blocks[i] = glseg.BlockRef{Index: i, Offset: int64(i) * 100, CompLen: 10, RawLen: 20, Rows: 1}
	}
	// Query order (OrderDesc): newest block first.
	tasks := make([]segread.Task, 0, len(blocks))
	for i := len(blocks) - 1; i >= 0; i-- {
		tasks = append(tasks, segread.Task{Segment: seg, Block: blocks[i]})
	}
	var fetches atomic.Int64
	var accepted []int
	err := segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:         tasks,
		InitialWindow: 1,
		MaxWindow:     1,
		Fetch: func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
			fetches.Add(1)
			return fakeFetch(ctx, bt)
		},
		Decode: fakeDecode,
		Accept: func(_ segread.Task, rows []int, err error) bool {
			require.NoError(t, err)
			accepted = append(accepted, rows[0])
			return false
		},
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), fetches.Load(), "adjacent blocks of one segment form ONE fetch unit")
	require.Equal(t, []int{4, 3, 2, 1, 0}, accepted, "rows must be delivered in query order")
}

// TestPipelineCoalesceGapSplitsDistantBlocks: blocks separated by more than the
// coalesce gap are separate units.
func TestPipelineCoalesceGapSplitsDistantBlocks(t *testing.T) {
	seg := &segread.Segment{Manifest: logdomain.ChunkManifest{SegmentID: "far"}}
	blocks := []glseg.BlockRef{
		{Index: 0, Offset: 100, CompLen: 10, RawLen: 20, Rows: 1},
		{Index: 1, Offset: 10_000, CompLen: 10, RawLen: 20, Rows: 1},
	}
	// OrderDesc: the newest (highest offset) block comes first, so the gap to the
	// next block is measured DOWNWARDS. Both query orders must split the unit.
	tasks := []segread.Task{{Segment: seg, Block: blocks[1]}, {Segment: seg, Block: blocks[0]}}
	var fetches atomic.Int64
	err := segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:         tasks,
		CoalesceGap:   1 << 10,
		InitialWindow: 1,
		MaxWindow:     1,
		Fetch: func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
			fetches.Add(1)
			return fakeFetch(ctx, bt)
		},
		Decode: fakeDecode,
		Accept: func(_ segread.Task, _ []int, err error) bool {
			require.NoError(t, err)
			return false
		},
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), fetches.Load())
}

// TestPipelineEmptyAndInvalidConfig covers the input validation.
func TestPipelineEmptyAndInvalidConfig(t *testing.T) {
	obs := &recordingObserver{}
	require.NoError(t, segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Observer: obs,
		Fetch:    fakeFetch,
		Decode:   fakeDecode,
		Accept:   func(segread.Task, []int, error) bool { return false },
	}))
	require.Equal(t, []int{segread.DefaultInitialWindow}, obs.windows[len(obs.windows)-1:])

	require.Error(t, segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:  pipelineTasks(1),
		Decode: fakeDecode,
		Accept: func(segread.Task, []int, error) bool { return false },
	}))
	require.Error(t, segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:  pipelineTasks(1),
		Fetch:  fakeFetch,
		Accept: func(segread.Task, []int, error) bool { return false },
	}))
	require.Error(t, segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:  pipelineTasks(1),
		Fetch:  fakeFetch,
		Decode: fakeDecode,
	}))
}

// TestPipelineTaskHelpers covers BlockTask's accessors.
func TestPipelineTaskHelpers(t *testing.T) {
	bt := segread.BlockTask{
		Segment: &segread.Segment{Manifest: logdomain.ChunkManifest{SegmentID: "s"}},
		Blocks: []glseg.BlockRef{
			{Index: 0, Offset: 10, CompLen: 7},
			{Index: 1, Offset: 20, CompLen: 5},
		},
	}
	require.Equal(t, int64(12), bt.Bytes())
	require.Equal(t, 1, bt.Task(1).Block.Index)
	require.Equal(t, "s", bt.Task(0).Segment.SegmentID())
}

// TestHedgeDisabledByDefault: HedgeAfter 0 (or a nil function) makes exactly one
// GET.
func TestHedgeDisabledByDefault(t *testing.T) {
	var calls atomic.Int64
	v, outcome, err := segread.Hedge(context.Background(), 0, func(context.Context) (int, error) {
		calls.Add(1)
		return 42, nil
	})
	require.NoError(t, err)
	require.Equal(t, 42, v)
	require.Equal(t, segread.HedgeNone, outcome)
	require.Equal(t, int64(1), calls.Load())

	_, _, err = segread.Hedge[int](context.Background(), time.Millisecond, nil)
	require.Error(t, err)
}

// TestHedgeWinsWhenTheFirstGetIsSlow: the duplicate GET returns first, the loser
// is cancelled and the outcome is HedgeWon.
func TestHedgeWinsWhenTheFirstGetIsSlow(t *testing.T) {
	var (
		calls     atomic.Int64
		loserDone = make(chan error, 1)
	)
	v, outcome, err := segread.Hedge(context.Background(), 20*time.Millisecond,
		func(ctx context.Context) (int, error) {
			if calls.Add(1) == 1 {
				<-ctx.Done() // the slow first GET waits for its cancellation
				loserDone <- ctx.Err()
				return 0, ctx.Err()
			}
			return 7, nil
		})
	require.NoError(t, err)
	require.Equal(t, 7, v)
	require.Equal(t, segread.HedgeWon, outcome)
	require.Equal(t, int64(2), calls.Load())
	select {
	case lerr := <-loserDone:
		require.ErrorIs(t, lerr, context.Canceled, "the loser must be cancelled, not left running")
	case <-time.After(time.Second):
		t.Fatal("the losing GET was not cancelled")
	}
}

// TestHedgeLosesWhenTheFirstGetWins: the original finishes first, the duplicate
// is cancelled and the outcome is HedgeLost.
func TestHedgeLosesWhenTheFirstGetWins(t *testing.T) {
	var calls atomic.Int64
	first := make(chan struct{})
	// Let the hedge be issued (delay 1ms) before the original completes (5ms).
	go func() {
		time.Sleep(5 * time.Millisecond)
		close(first)
	}()
	v, outcome, err := segread.Hedge(context.Background(), time.Millisecond,
		func(ctx context.Context) (int, error) {
			if calls.Add(1) == 1 {
				<-first
				return 1, nil
			}
			<-ctx.Done() // the hedge is cancelled when the original wins
			return 0, ctx.Err()
		})
	require.NoError(t, err)
	require.Equal(t, 1, v)
	require.Equal(t, segread.HedgeLost, outcome)
	require.Equal(t, int64(2), calls.Load())
}

// TestHedgeFallsBackWhenTheDuplicateFails: a failing duplicate returns the
// original's result.
func TestHedgeFallsBackWhenTheDuplicateFails(t *testing.T) {
	boom := errors.New("hedge failed")
	var calls atomic.Int64
	first := make(chan struct{})
	go func() {
		time.Sleep(5 * time.Millisecond)
		close(first)
	}()
	v, outcome, err := segread.Hedge(context.Background(), time.Millisecond,
		func(context.Context) (int, error) {
			if calls.Add(1) == 1 {
				<-first
				return 9, nil
			}
			return 0, boom
		})
	require.NoError(t, err)
	require.Equal(t, 9, v)
	require.Equal(t, segread.HedgeLost, outcome)
}

// TestPipelineHedgeCap: the pipeline hedges at most HedgeSharePercent of its
// units, only for slow GETs, and reports the outcome.
func TestPipelineHedgeCap(t *testing.T) {
	const n = 20 // 5% of 20 = 1 hedge
	obs := &recordingObserver{}
	var calls atomic.Int64
	err := segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:         pipelineTasks(n),
		InitialWindow: 1,
		MaxWindow:     1,
		HedgeAfter:    time.Millisecond,
		Observer:      obs,
		Fetch: func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
			// Every first attempt of a unit is slow; the duplicates are fast. The
			// pipeline may only start ONE duplicate for the whole query.
			if calls.Add(1)%2 == 1 {
				select {
				case <-time.After(20 * time.Millisecond):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return fakeFetch(ctx, bt)
		},
		Decode: fakeDecode,
		Accept: func(_ segread.Task, _ []int, err error) bool {
			require.NoError(t, err)
			return false
		},
	})
	require.NoError(t, err)
	_, _, hedges := obs.counts()
	require.Len(t, hedges, segread.HedgeSharePercent*n/100, "only 5%% of the units may be hedged")
	for _, h := range hedges {
		require.Equal(t, segread.HedgeOutcomeWon, h)
	}
}

// TestMaxWindowObserver reports only the widest window of a query.
func TestMaxWindowObserver(t *testing.T) {
	rec := &recordingObserver{}
	obs := segread.NewMaxWindowObserver(rec)
	obs.OnPipelineCancelled(3)
	obs.OnPipelineWindow(2)
	obs.OnPipelineWindow(5)
	obs.OnPipelineWindow(4)
	obs.OnHedge(segread.HedgeOutcomeLost)
	obs.Finish()
	obs.Finish() // idempotent
	cancelled, windows, hedges := rec.counts()
	require.Equal(t, 3, cancelled)
	require.Equal(t, []int{5}, windows)
	require.Equal(t, []string{segread.HedgeOutcomeLost}, hedges)

	// No pipeline ran: nothing is reported.
	empty := &recordingObserver{}
	e := segread.NewMaxWindowObserver(empty)
	e.Finish()
	_, windows, _ = empty.counts()
	require.Empty(t, windows)
}

// TestPipelineContextAlreadyCancelled: a caller whose context already ended gets
// the error without any fetch.
func TestPipelineContextAlreadyCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var fetched atomic.Int64
	err := segread.RunPipeline(ctx, segread.PipelineConfig[int]{
		Tasks: pipelineTasks(3),
		Fetch: func(ctx context.Context, bt segread.BlockTask) (*glseg.RawBlocks, error) {
			fetched.Add(1)
			return fakeFetch(ctx, bt)
		},
		Decode: fakeDecode,
		Accept: func(segread.Task, []int, error) bool { return false },
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, fetched.Load())
}

// TestPipelineDecodeErrorReachesAccept: a decode failure is delivered as the
// task's error (a segment-level failure for the callers), not as a query error.
func TestPipelineDecodeErrorReachesAccept(t *testing.T) {
	boom := fmt.Errorf("%w: block 1 crc mismatch", glseg.ErrCorrupt)
	var got []error
	err := segread.RunPipeline(context.Background(), segread.PipelineConfig[int]{
		Tasks:         pipelineTasks(3),
		InitialWindow: 2,
		MaxWindow:     2,
		Fetch:         fakeFetch,
		Decode: func(ctx context.Context, raw *glseg.RawBlocks) ([]glseg.DecodedBlock[int], error) {
			if raw.Blocks[0].Index == 1 {
				return nil, boom
			}
			return fakeDecode(ctx, raw)
		},
		Accept: func(_ segread.Task, rows []int, err error) bool {
			got = append(got, err)
			if err == nil {
				require.Len(t, rows, 1)
			}
			return false
		},
	})
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.NoError(t, got[0])
	require.ErrorIs(t, got[1], glseg.ErrCorrupt)
	require.NoError(t, got[2])
}
