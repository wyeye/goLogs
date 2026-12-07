package segread

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrGateBusy is returned by Gate.Acquire when a waiter could not get a slot
// within the configured queue timeout (docs/perf-design.md §3 Q2). It is a
// standalone sentinel: it wraps nothing, and errors.Is matches it through every
// wrapping the callers add.
var ErrGateBusy = errors.New("segread: query gate busy")

// Priority selects which capacity of a Gate an acquirer may use.
type Priority int

const (
	// PriorityNormal is a broad query (a cold search over many segments). Normal
	// acquirers may use at most Capacity-Reserved slots.
	PriorityNormal Priority = iota
	// PriorityHigh is a point lookup or a trace detail: a small, latency
	// sensitive read. High acquirers may use the whole Capacity, including the
	// Reserved slots normal acquirers can never take.
	PriorityHigh
)

// GateConfig configures a Gate.
type GateConfig struct {
	// Capacity is the total number of slots of the process. Capacity <= 0 means
	// "no gate": NewGate returns nil and every method of a nil *Gate is a no-op.
	Capacity int
	// Reserved is the number of slots only PriorityHigh acquirers may use.
	// Values outside [0,Capacity) are clamped.
	Reserved int
	// QueueTimeout bounds how long an acquirer waits for a slot. 0 means "wait
	// until the context ends". A wait that times out fails with ErrGateBusy.
	QueueTimeout time.Duration
	// Observer receives the gate's self-monitoring signals (optional).
	Observer GateObserver
}

// GateObserver receives the Gate's self-monitoring signals. It is optional; a
// nil observer (or a nil *Gate) disables every callback. Implementations must be
// safe for concurrent use and must not call back into the gate (OnInflight is
// normally a gauge Set, OnWait a histogram Observe).
type GateObserver interface {
	// OnWait reports one acquire that had to queue, with its wait time.
	OnWait(d time.Duration)
	// OnRejected reports one acquire that failed with ErrGateBusy.
	OnRejected()
	// OnInflight reports the number of gate slots in use after a change.
	OnInflight(n int)
}

// GateWaitingObserver is an optional extension of GateObserver: an observer that
// also implements it receives the number of queued waiters after every change.
// It is separate so a GateObserver stays the three-callback contract while the
// golog_query_gate_waiting gauge can still be published.
type GateWaitingObserver interface {
	OnWaiting(n int)
}

// noopRelease is the release function of an unlimited (nil) gate. Returning the
// same function keeps the fast path allocation free.
var noopRelease = func() {}

// nilOwner groups every Acquire called without an owner: they share one fairness
// queue, exactly like one query would.
var nilOwner = &Owner{}

// Owner identifies one query's share of the gate. Every Acquire made on behalf
// of the same query must pass the same *Owner; the gate then serves that owner's
// waiters round-robin against the waiters of every other owner, so one query
// with a thousand pending tasks cannot starve another query with one.
type Owner struct {
	// name is optional and only used by diagnostics/tests.
	name string
}

// NewOwner returns a fresh owner (one per query/limiter).
func NewOwner() *Owner { return &Owner{} }

// Name returns the owner's diagnostic name (empty unless it was set in-package).
func (o *Owner) Name() string {
	if o == nil {
		return ""
	}
	return o.name
}

// Gate is the process-wide read concurrency gate of the cold query paths
// (docs/perf-design.md §3 Q2). One Gate is shared by the log and the span reader,
// so K concurrent queries can not put K×query.concurrency range GETs in flight.
//
// The zero value is not usable; use NewGate. A nil *Gate is valid and means
// "no gate": Acquire never blocks, InFlight and Waiting are 0.
type Gate struct {
	capacity  int
	normalCap int
	reserved  int
	timeout   time.Duration

	obsMu sync.RWMutex
	obs   GateObserver

	mu       sync.Mutex
	inflight int
	waiting  int
	high     []*ownerQueue
	normal   []*ownerQueue
}

// ownerQueue is one owner's FIFO of waiters at one priority.
type ownerQueue struct {
	owner   *Owner
	prio    Priority
	waiters []*gateWaiter
}

// gateWaiter is one blocked Acquire. ch receives the grant; q is the owner queue
// it currently sits in (nil once granted or removed).
type gateWaiter struct {
	ch chan struct{}
	q  *ownerQueue
}

// NewGate returns a gate over Capacity slots, or nil when Capacity <= 0 (the
// gate is disabled and every method becomes a no-op).
func NewGate(cfg GateConfig) *Gate {
	if cfg.Capacity <= 0 {
		return nil
	}
	if cfg.Reserved < 0 {
		cfg.Reserved = 0
	}
	if cfg.Reserved >= cfg.Capacity {
		cfg.Reserved = cfg.Capacity - 1
	}
	if cfg.QueueTimeout < 0 {
		cfg.QueueTimeout = 0
	}
	return &Gate{
		capacity:  cfg.Capacity,
		normalCap: cfg.Capacity - cfg.Reserved,
		reserved:  cfg.Reserved,
		timeout:   cfg.QueueTimeout,
		obs:       cfg.Observer,
	}
}

// Capacity returns the total number of slots (0 for a nil gate).
func (g *Gate) Capacity() int {
	if g == nil {
		return 0
	}
	return g.capacity
}

// Reserved returns the number of slots only PriorityHigh acquirers may use.
func (g *Gate) Reserved() int {
	if g == nil {
		return 0
	}
	return g.reserved
}

// SetObserver installs (or clears) the observer. It is safe to call at any time.
func (g *Gate) SetObserver(o GateObserver) {
	if g == nil {
		return
	}
	g.obsMu.Lock()
	g.obs = o
	g.obsMu.Unlock()
}

// observer returns the current observer (nil when none is installed).
func (g *Gate) observer() GateObserver {
	if g == nil {
		return nil
	}
	g.obsMu.RLock()
	o := g.obs
	g.obsMu.RUnlock()
	return o
}

// InFlight returns the number of slots currently held (0 for a nil gate).
func (g *Gate) InFlight() int {
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.inflight
}

// Waiting returns the number of acquires currently queued (0 for a nil gate).
func (g *Gate) Waiting() int {
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.waiting
}

// Acquire takes one gate slot on behalf of owner, waiting in the fairness queue
// of prio when the gate is saturated. The returned release function must be
// called exactly once; it is safe to call twice (the second call is a no-op).
//
// A nil gate or a disabled (capacity 0) gate never blocks and returns a no-op
// release. Waiting is bounded by the configured QueueTimeout: an acquire that
// waited longer fails with ErrGateBusy (and leaves no slot behind). A cancelled
// ctx fails with ctx.Err() immediately and removes the waiter.
func (g *Gate) Acquire(ctx context.Context, owner *Owner, prio Priority) (release func(), err error) {
	if g == nil {
		return noopRelease, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if owner == nil {
		owner = nilOwner
	}
	start := time.Now()

	g.mu.Lock()
	if g.grantableLocked(prio) {
		g.inflight++
		inflight, waiting := g.inflight, g.waiting
		g.mu.Unlock()
		g.emit(inflight, waiting)
		return g.releaseFunc(), nil
	}
	w := &gateWaiter{ch: make(chan struct{}, 1)}
	g.enqueueLocked(owner, prio, w)
	g.waiting++
	inflight, waiting := g.inflight, g.waiting
	g.mu.Unlock()
	g.emit(inflight, waiting)

	var timeout <-chan time.Time
	if g.timeout > 0 {
		timer := time.NewTimer(g.timeout)
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-w.ch:
		// The slot was handed to us by a release (inflight already accounted).
		g.notifyWait(time.Since(start))
		return g.releaseFunc(), nil
	case <-ctx.Done():
		if g.cancelWaiter(w) {
			g.emitStats()
			return nil, ctx.Err()
		}
		// We were granted in the same instant the context ended: give the slot
		// back instead of leaking it.
		g.releaseOne()
		return nil, ctx.Err()
	case <-timeout:
		if g.cancelWaiter(w) {
			g.emitStats()
			g.notifyRejected()
			return nil, ErrGateBusy
		}
		g.releaseOne()
		g.notifyRejected()
		return nil, ErrGateBusy
	}
}

// grantableLocked reports whether one more slot of prio can be taken.
func (g *Gate) grantableLocked(prio Priority) bool {
	if prio == PriorityHigh {
		return g.inflight < g.capacity
	}
	return g.inflight < g.normalCap
}

// enqueueLocked appends w to the fairness queue of owner at prio, creating the
// owner's queue on first use. The gate mutex must be held.
func (g *Gate) enqueueLocked(owner *Owner, prio Priority, w *gateWaiter) {
	queues := g.queueFor(prio)
	for _, q := range *queues {
		if q.owner == owner {
			q.waiters = append(q.waiters, w)
			w.q = q
			return
		}
	}
	q := &ownerQueue{owner: owner, prio: prio, waiters: []*gateWaiter{w}}
	w.q = q
	*queues = append(*queues, q)
}

// queueFor returns the queue list of prio.
func (g *Gate) queueFor(prio Priority) *[]*ownerQueue {
	if prio == PriorityHigh {
		return &g.high
	}
	return &g.normal
}

// cancelWaiter removes a queued waiter. It reports whether the waiter was still
// queued (true) or had already been granted (false). The gate mutex is taken
// internally.
func (g *Gate) cancelWaiter(w *gateWaiter) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	q := w.q
	if q == nil {
		return false // already granted
	}
	idx := -1
	for i, x := range q.waiters {
		if x == w {
			idx = i
			break
		}
	}
	if idx < 0 {
		return false
	}
	q.waiters = append(q.waiters[:idx], q.waiters[idx+1:]...)
	w.q = nil
	if g.waiting > 0 {
		g.waiting--
	}
	if len(q.waiters) == 0 {
		queues := g.queueFor(q.prio)
		for i, x := range *queues {
			if x == q {
				copy(*queues, (*queues)[i+1:])
				*queues = (*queues)[:len(*queues)-1]
				break
			}
		}
	}
	return true
}

// releaseFunc returns a release that runs exactly once.
func (g *Gate) releaseFunc() func() {
	var once sync.Once
	return func() { once.Do(g.releaseOne) }
}

// Release returns one slot. It is the counterpart of Acquire for callers that do
// not keep the returned function (the two-level Limiter does that). Releasing a
// slot that is not held never pushes the counter below zero; callers that need
// per-acquisition bookkeeping keep their own counter (see Limiter.held).
func (g *Gate) Release() {
	if g == nil {
		return
	}
	g.releaseOne()
}

// releaseOne frees one slot and hands it to the next waiter, high priority
// first and round-robin per owner inside one priority.
func (g *Gate) releaseOne() {
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.inflight > 0 {
		g.inflight--
	}
	g.dispatchLocked()
	inflight, waiting := g.inflight, g.waiting
	g.mu.Unlock()
	g.emit(inflight, waiting)
}

// dispatchLocked grants every free slot to the queued waiters: high priority
// waiters first, then normal ones, each owner served once per round so a query
// with many pending tasks cannot starve another query. The gate mutex must be
// held.
func (g *Gate) dispatchLocked() {
	for {
		w := g.popWaiterLocked()
		if w == nil {
			return
		}
		g.inflight++
		w.ch <- struct{}{}
	}
}

// popWaiterLocked removes and returns the next waiter that may run now, or nil.
func (g *Gate) popWaiterLocked() *gateWaiter {
	if g.inflight < g.capacity && len(g.high) > 0 {
		return g.popFromLocked(&g.high)
	}
	if g.inflight < g.normalCap && len(g.normal) > 0 {
		return g.popFromLocked(&g.normal)
	}
	return nil
}

// popFromLocked takes the first waiter of the oldest owner queue and moves that
// owner to the back of the queue (round robin).
func (g *Gate) popFromLocked(queues *[]*ownerQueue) *gateWaiter {
	q := (*queues)[0]
	w := q.waiters[0]
	q.waiters = q.waiters[1:]
	w.q = nil
	if g.waiting > 0 {
		g.waiting--
	}
	if len(q.waiters) == 0 {
		copy(*queues, (*queues)[1:])
		*queues = (*queues)[:len(*queues)-1]
	} else {
		copy(*queues, (*queues)[1:])
		(*queues)[len(*queues)-1] = q
	}
	return w
}

// emitStats publishes the current counters through the observer.
func (g *Gate) emitStats() {
	if g == nil {
		return
	}
	g.mu.Lock()
	inflight, waiting := g.inflight, g.waiting
	g.mu.Unlock()
	g.emit(inflight, waiting)
}

// emit calls the observer outside the gate mutex.
func (g *Gate) emit(inflight, waiting int) {
	o := g.observer()
	if o == nil {
		return
	}
	o.OnInflight(inflight)
	if wo, ok := o.(GateWaitingObserver); ok {
		wo.OnWaiting(waiting)
	}
}

// notifyWait reports one completed wait.
func (g *Gate) notifyWait(d time.Duration) {
	if o := g.observer(); o != nil {
		o.OnWait(d)
	}
}

// notifyRejected reports one busy rejection.
func (g *Gate) notifyRejected() {
	if o := g.observer(); o != nil {
		o.OnRejected()
	}
}
