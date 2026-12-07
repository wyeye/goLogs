package golog

import (
	"log/slog"
	"sync"
)

// entryKind distinguishes log batches from span batches.
type entryKind uint8

const (
	entryLog entryKind = iota
	entrySpan
)

// entry is one encoded record waiting in the queue.
type entry struct {
	kind  entryKind
	level slog.Level
	data  []byte
}

// ring is a fixed-capacity FIFO queue of encoded records with a non-blocking
// push. WARN and above may use the extra reserve capacity.
type ring struct {
	mu      sync.Mutex
	buf     []entry
	head    int
	tail    int
	n       int
	limit   int
	reserve int
}

func newRing(limit int) *ring {
	reserve := (limit*QueueFullReservePct + 99) / 100
	if reserve < 1 {
		reserve = 1
	}
	return &ring{
		buf:     make([]entry, limit+reserve),
		limit:   limit,
		reserve: reserve,
	}
}

// push offers e to the queue without blocking. When allowReserve is false the
// queue is limited to its nominal capacity.
func (r *ring) push(e entry, allowReserve bool) bool {
	r.mu.Lock()
	max := r.limit
	if allowReserve {
		max = r.limit + r.reserve
	}
	if r.n >= max {
		r.mu.Unlock()
		return false
	}
	r.buf[r.tail] = e
	r.tail++
	if r.tail == len(r.buf) {
		r.tail = 0
	}
	r.n++
	r.mu.Unlock()
	return true
}

// pop removes the oldest entry.
func (r *ring) pop() (entry, bool) {
	r.mu.Lock()
	if r.n == 0 {
		r.mu.Unlock()
		return entry{}, false
	}
	e := r.buf[r.head]
	r.buf[r.head] = entry{} // release the payload
	r.head++
	if r.head == len(r.buf) {
		r.head = 0
	}
	r.n--
	r.mu.Unlock()
	return e, true
}

// length returns the current number of queued entries.
func (r *ring) length() int {
	r.mu.Lock()
	n := r.n
	r.mu.Unlock()
	return n
}
