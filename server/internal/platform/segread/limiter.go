package segread

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// Limiter bounds the number of concurrent segment reads (footer and block
// range GETs) of one query, so a single query can never flood the object store
// (docs/storage.md §5: bounded concurrent reads).
//
// A limiter can be two-level (NewGatedLimiter): every acquisition first takes
// one of the per-query slots and then one slot of the process-wide Gate, so K
// concurrent queries share the gate while each stays inside its own bound
// (docs/perf-design.md §3 Q2).
//
// The zero value is usable and means "no limit"; call NewLimiter for a bound.
type Limiter struct {
	slots chan struct{}
	gate  *Gate
	prio  Priority
	owner *Owner
	// held counts the acquisitions that hold a gate slot, so an unbalanced
	// Release can never take a slot that belongs to another acquisition.
	held atomic.Int64
}

// NewLimiter returns a limiter allowing at most n concurrent acquisitions. n < 1
// is clamped to 1.
func NewLimiter(n int) *Limiter {
	if n < 1 {
		n = 1
	}
	return &Limiter{slots: make(chan struct{}, n)}
}

// NewGatedLimiter returns a per-query limiter allowing at most n concurrent
// acquisitions that additionally take one slot of the process-wide gate with the
// given priority (docs/perf-design.md §3 Q2).
//
// The limiter owns one segread.Owner, so the gate serves this query's waiters
// round-robin against the other queries. A nil gate yields the same limit as
// NewLimiter(n). An acquisition that cannot get a gate slot fails with an error
// wrapping ErrGateBusy; the per-query slot is given back, so a busy gate never
// leaks capacity.
func NewGatedLimiter(n int, gate *Gate, prio Priority) *Limiter {
	l := NewLimiter(n)
	if gate == nil {
		return l
	}
	l.gate = gate
	l.prio = prio
	l.owner = NewOwner()
	return l
}

// Capacity returns the maximum number of concurrent acquisitions. An unlimited
// (zero value) limiter reports 0.
func (l *Limiter) Capacity() int {
	if l == nil || l.slots == nil {
		return 0
	}
	return cap(l.slots)
}

// Acquire takes one slot, blocking until a slot is free or ctx is done. A nil
// limiter never blocks. A gated limiter takes its per-query slot first and then a
// gate slot; a gate rejection returns an error wrapping ErrGateBusy and gives the
// per-query slot back.
func (l *Limiter) Acquire(ctx context.Context) error {
	if l == nil {
		return nil
	}
	if l.slots != nil {
		select {
		case l.slots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if l.gate == nil {
		return nil
	}
	release, err := l.gate.Acquire(ctx, l.owner, l.prio)
	if err != nil {
		l.releaseQuerySlot()
		if errors.Is(err, ErrGateBusy) {
			return fmt.Errorf("segread: acquire query share: %w", err)
		}
		return err
	}
	_ = release // released by Release, which pairs the gate slot with the query slot
	l.held.Add(1)
	return nil
}

// Release returns one slot. It must be called once per successful Acquire. An
// unbalanced Release is harmless: it never takes a slot that belongs to another
// acquisition.
func (l *Limiter) Release() {
	if l == nil {
		return
	}
	if l.gate != nil {
		if l.held.Add(-1) < 0 {
			l.held.Add(1) // unbalanced release: nothing to give back
			return
		}
		l.gate.Release()
	}
	l.releaseQuerySlot()
}

// releaseQuerySlot returns the per-query slot if one is held.
func (l *Limiter) releaseQuerySlot() {
	if l == nil || l.slots == nil {
		return
	}
	select {
	case <-l.slots:
	default:
		// Unbalanced release: nothing to give back.
	}
}

// AcquireFunc returns the I/O admission hook of the limiter for
// FooterCache.Load (LoadOpts.Acquire, D4): every call takes one per-query slot
// and, for a gated limiter, one slot of the process-wide gate, and returns the
// release function that returns both. The cache calls it from the flight leader
// only, immediately around the real footer/header GETs, so followers waiting on a
// flight and cache hits never hold a slot. A nil limiter yields a nil hook (no
// admission).
func (l *Limiter) AcquireFunc() Acquirer {
	if l == nil {
		return nil
	}
	return func(ctx context.Context) (func(), error) {
		if err := l.Acquire(ctx); err != nil {
			return nil, err
		}
		return l.Release, nil
	}
}

// ForEach calls fn for every index in [0,n) with at most lim.Capacity() calls in
// flight. The first error cancels the remaining work and is returned; a
// cancellation of ctx returns ctx.Err(). fn must only write to state owned by
// its index, so callers do not need locks.
func ForEach(ctx context.Context, lim *Limiter, n int, fn func(context.Context, int) error) error {
	if n <= 0 {
		return nil
	}
	if fn == nil {
		return errors.New("segread: nil ForEach function")
	}
	workers := lim.Capacity()
	if workers < 1 || workers > n {
		workers = n
	}
	gctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
		next     atomic.Int64
	)
	fail := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
		cancel()
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				if err := lim.Acquire(gctx); err != nil {
					// A gate rejection is a query-level failure (ErrGateBusy), not a
					// cancellation: record it so the caller sees it instead of a
					// silently short scan. A context error is already reflected by
					// the gctx.Err() the callers check.
					if gctx.Err() == nil {
						fail(err)
					}
					return
				}
				err := fn(gctx, i)
				lim.Release()
				if err != nil {
					if gctx.Err() == nil {
						fail(err)
					}
					return
				}
			}
		}()
	}
	wg.Wait()

	mu.Lock()
	err := firstErr
	mu.Unlock()
	if err != nil {
		return err
	}
	return ctx.Err()
}

// ReadConcurrently reads every task with at most lim.Capacity() reads in flight
// and returns the decoded rows in task order. See ForEach for the error and
// cancellation semantics.
func ReadConcurrently[T any](ctx context.Context, lim *Limiter, tasks []Task, read func(context.Context, Task) ([]T, error)) ([][]T, error) {
	if read == nil {
		return nil, errors.New("segread: nil read function")
	}
	results := make([][]T, len(tasks))
	err := ForEach(ctx, lim, len(tasks), func(ctx context.Context, i int) error {
		rows, err := read(ctx, tasks[i])
		if err != nil {
			return err
		}
		results[i] = rows
		return nil
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}
