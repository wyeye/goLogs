package application

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Group commit / micro-batching (ingest.group_commit_window, docs/perf-design.md
// §5 R2 item 2).
//
// With a non-zero window, concurrent Append calls of the same (partition, kind,
// service) are coalesced into ONE buffer entry of at most
// ingest.group_commit_max_bytes: fewer XADD/XREADGROUP/XACK commands for the same
// records. The 202 invariant is unchanged - every request still waits for the
// Append result of the merged entry, so a record is only acknowledged once it is
// durably in the buffer. The window is therefore the maximum latency the
// coalescing may add to a request; it is flushed early when the byte target is
// reached.
//
// Failure isolation: an Append error is delivered to every contributor of that
// merged entry (each caller then rolls back its own batch-part marker), and an
// ErrEntryTooLarge is never allowed to poison the siblings: the batch is retried
// entry by entry so only the offending entry is rejected. Cancelling one
// contributor's context never cancels the others: the flush runs on its own
// bounded context.
const (
	// groupCommitIdleTimeout is how long an idle coalescing group keeps its
	// goroutine before it exits (a new request starts a new group).
	groupCommitIdleTimeout = 5 * time.Second
	// groupCommitAppendTimeout bounds the Append of one merged entry. It is
	// independent of the contributors' contexts (one cancelled client must not
	// fail the others) but must still be bounded.
	groupCommitAppendTimeout = 30 * time.Second
)

// GroupCommitMetrics receives the group-commit histograms. It is an optional
// extension of Metrics: an implementation that does not satisfy it simply
// disables the instrumentation.
type GroupCommitMetrics interface {
	// GroupCommitFlushed reports one flushed merged entry: the number of
	// contributors merged into it (golog_ingest_group_commit_entries) and how
	// long the slowest contributor waited from arrival to the Append result
	// (golog_ingest_group_commit_wait_seconds).
	GroupCommitFlushed(entries int, wait time.Duration)
}

// groupCommitKey identifies the entries that may be merged: same partition, same
// kind and same service (a stream entry carries exactly one kind and one
// service, docs/architecture.md §3.1).
type groupCommitKey struct {
	partition int
	kind      buffer.Kind
	service   string
}

// groupCommitResult is the Append outcome handed to one contributor.
type groupCommitResult struct {
	id  string
	err error
}

// groupCommitRequest is one contributor waiting for the result of a merged
// entry.
type groupCommitRequest struct {
	entry   buffer.Entry
	arrived time.Time
	// result has capacity 1, so the flusher never blocks on a contributor that
	// already returned (its context was cancelled).
	result chan groupCommitResult
}

// groupCommit coalesces concurrent buffer Appends per (partition, kind, service).
// One goroutine per active group runs the coalescing window; idle groups exit.
// It is safe for concurrent use.
type groupCommit struct {
	window   time.Duration
	maxBytes int
	buf      buffer.Buffer
	clock    kernel.Clock
	metrics  GroupCommitMetrics
	log      *slog.Logger

	mu     sync.Mutex
	groups map[groupCommitKey]*groupCommitGroup
	// onQueued is an optional test hook invoked after a request was accepted
	// into a group (nil in production).
	onQueued func(*groupCommitRequest)
}

// newGroupCommit returns a coalescer for buf. window must be > 0 (validation
// guarantees it); maxBytes <= 0 means "no merge limit" (a single entry only).
func newGroupCommit(window time.Duration, maxBytes int, buf buffer.Buffer, clock kernel.Clock, metrics Metrics, log *slog.Logger) *groupCommit {
	if log == nil {
		log = slog.Default()
	}
	g := &groupCommit{
		window:   window,
		maxBytes: maxBytes,
		buf:      buf,
		clock:    clock,
		log:      log,
		groups:   make(map[groupCommitKey]*groupCommitGroup),
	}
	if m, ok := metrics.(GroupCommitMetrics); ok {
		g.metrics = m
	}
	return g
}

// append writes e through the coalescer and waits for the merged entry's Append
// result. A cancelled ctx stops the wait (the entry may still be written by the
// flush, exactly like a cancelled XADD today); the other contributors are not
// affected. It is kept for callers that only need the result; appendWithStatus
// is the variant that also reports whether an abandoned request was already
// accepted by a group and may still be written.
func (g *groupCommit) append(ctx context.Context, partition int, e buffer.Entry) (string, error) {
	id, _, err := g.appendWithStatus(ctx, partition, e, nil)
	return id, err
}

// appendWithStatus writes e through the coalescer. pending reports that the
// request was already queued in a group and may therefore still be flushed even
// though the caller stopped waiting because ctx was cancelled. In that case the
// caller must not roll back its batch-part dedupe marker: only when pending is
// false and err is non-nil is the entry guaranteed not to be written.
func (g *groupCommit) appendWithStatus(ctx context.Context, partition int, e buffer.Entry, onAbandoned func(groupCommitResult)) (id string, pending bool, err error) {
	key := groupCommitKey{partition: partition, kind: e.Kind, service: e.Service}
	req := &groupCommitRequest{entry: e, arrived: g.clock.Now(), result: make(chan groupCommitResult, 1)}
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", false, ctxErr
		}
		grp := g.groupFor(key)
		if grp.push(req) {
			break
		}
		// The group was closing: loop and use its successor.
	}
	select {
	case r := <-req.result:
		return r.id, false, r.err
	case <-ctx.Done():
		if onAbandoned != nil {
			// The flush always delivers to the buffered channel, so this
			// continuation is bounded by the group-commit Append timeout. It lets
			// the ingest layer complete or release the dedupe marker once the
			// abandoned entry's outcome is known.
			go func() {
				r := <-req.result
				onAbandoned(r)
			}()
		}
		return "", true, ctx.Err()
	}
}

// groupFor returns the live coalescing group of key, creating (and starting) it
// when it does not exist.
func (g *groupCommit) groupFor(key groupCommitKey) *groupCommitGroup {
	g.mu.Lock()
	defer g.mu.Unlock()
	grp, ok := g.groups[key]
	if !ok {
		grp = &groupCommitGroup{c: g, key: key, hint: make(chan struct{}, 1)}
		g.groups[key] = grp
		go grp.run()
	}
	return grp
}

// forget drops a closed group from the map.
func (g *groupCommit) forget(grp *groupCommitGroup) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.groups[grp.key] == grp {
		delete(g.groups, grp.key)
	}
}

// groupCommitGroup is the coalescing state of one (partition, kind, service).
type groupCommitGroup struct {
	c    *groupCommit
	key  groupCommitKey
	hint chan struct{} // capacity 1: "pending work" signal

	mu      sync.Mutex
	pending []*groupCommitRequest
	closed  bool
}

// push queues a request. It reports false when the group is shutting down, so the
// caller retries with a fresh group.
func (grp *groupCommitGroup) push(r *groupCommitRequest) bool {
	grp.mu.Lock()
	if grp.closed {
		grp.mu.Unlock()
		return false
	}
	grp.pending = append(grp.pending, r)
	grp.mu.Unlock()
	if hook := grp.c.onQueued; hook != nil {
		hook(r)
	}
	select {
	case grp.hint <- struct{}{}:
	default: // a signal is already pending: the flusher will see the request
	}
	return true
}

// take removes up to limit bytes worth of requests (always at least one when
// anything is pending, even if that one entry alone exceeds limit).
func (grp *groupCommitGroup) take(limit int) (batch []*groupCommitRequest, bytes int) {
	grp.mu.Lock()
	defer grp.mu.Unlock()
	for len(grp.pending) > 0 {
		nxt := grp.pending[0]
		size := groupCommitEntryBytes(nxt.entry)
		if len(batch) > 0 && bytes+size > limit {
			break
		}
		batch = append(batch, nxt)
		bytes += size
		grp.pending = grp.pending[1:]
	}
	return batch, bytes
}

// hasPending reports whether requests are queued.
func (grp *groupCommitGroup) hasPending() bool {
	grp.mu.Lock()
	defer grp.mu.Unlock()
	return len(grp.pending) > 0
}

// run is the coalescing loop of one group: wait for work, collect for the window
// (or until the byte target is reached), flush, repeat. It exits after
// groupCommitIdleTimeout without work.
func (grp *groupCommitGroup) run() {
	for {
		if !grp.waitForWork() {
			return
		}
		batch, bytes := grp.take(grp.c.maxBytes)
		if len(batch) == 0 {
			continue
		}
		deadline := grp.c.clock.Now().Add(grp.c.window)
	collect:
		for bytes < grp.c.maxBytes {
			remaining := deadline.Sub(grp.c.clock.Now())
			if remaining <= 0 {
				break
			}
			timer := time.NewTimer(remaining)
			select {
			case <-grp.hint:
				timer.Stop()
				more, n := grp.take(grp.c.maxBytes - bytes)
				if len(more) > 0 {
					batch = append(batch, more...)
					bytes += n
					continue
				}
				if grp.hasPending() {
					// The queued request does not fit next to what this batch already
					// holds: flush now instead of waiting for a window that cannot make
					// the batch bigger. The queued request starts the next batch
					// immediately (waitForWork sees it pending).
					break collect
				}
				// Nothing queued (a stale signal): keep waiting for the rest of the
				// window so arriving requests can still join this batch.
			case <-timer.C:
				break collect
			}
		}
		grp.flush(batch)
	}
}

// waitForWork blocks until a request is pending. It returns false when the group
// was closed (idle for groupCommitIdleTimeout with nothing pending).
func (grp *groupCommitGroup) waitForWork() bool {
	for {
		if grp.hasPending() {
			return true
		}
		select {
		case <-grp.hint:
			// Re-check the queue: the signal may have been consumed by a flush.
		case <-time.After(groupCommitIdleTimeout):
			grp.mu.Lock()
			empty := len(grp.pending) == 0
			if empty {
				grp.closed = true
			}
			grp.mu.Unlock()
			if empty {
				grp.c.forget(grp)
				return false
			}
		}
	}
}

// flush appends one merged entry and hands the result to every contributor.
func (grp *groupCommitGroup) flush(batch []*groupCommitRequest) {
	merged := mergeGroupCommitEntries(batch)
	ctx, cancel := context.WithTimeout(context.Background(), groupCommitAppendTimeout)
	id, err := grp.c.buf.Append(ctx, grp.key.partition, merged)
	cancel()
	if err != nil && errors.Is(err, buffer.ErrEntryTooLarge) && len(batch) > 1 {
		// Never poison the siblings: retry every contributor on its own so only the
		// offending entry is rejected (the others may fit on their own).
		grp.c.log.Warn("ingest: merged group-commit entry is too large; appending its contributors individually",
			"service", grp.key.service, "kind", grp.key.kind, "entries", len(batch), "err", err.Error())
		for _, req := range batch {
			grp.appendAlone(req)
		}
		return
	}
	grp.deliver(batch, id, err)
}

// appendAlone appends one contributor's entry without coalescing (used when a
// merged entry was rejected as too large).
func (grp *groupCommitGroup) appendAlone(req *groupCommitRequest) {
	ctx, cancel := context.WithTimeout(context.Background(), groupCommitAppendTimeout)
	id, err := grp.c.buf.Append(ctx, grp.key.partition, req.entry)
	cancel()
	grp.deliver([]*groupCommitRequest{req}, id, err)
}

// deliver records the flush metrics and sends the result to every contributor.
func (grp *groupCommitGroup) deliver(batch []*groupCommitRequest, id string, err error) {
	now := grp.c.clock.Now()
	var maxWait time.Duration
	for _, req := range batch {
		if wait := now.Sub(req.arrived); wait > maxWait {
			maxWait = wait
		}
	}
	if grp.c.metrics != nil {
		grp.c.metrics.GroupCommitFlushed(len(batch), maxWait)
	}
	for _, req := range batch {
		req.result <- groupCommitResult{id: id, err: err}
	}
}

// groupCommitEntryBytes is the size that counts against
// ingest.group_commit_max_bytes: the stored NDJSON of the entry plus its hot
// subset (both are written to Redis).
func groupCommitEntryBytes(e buffer.Entry) int {
	return len(e.Payload) + len(e.HotPayload)
}

// mergeGroupCommitEntries concatenates the payloads (and hot subsets) of batch,
// preserving request order: the records of each request stay in order and the
// requests are appended in arrival order. Count/HotCount are summed and the
// earliest receive time is kept, because a stream entry carries a single
// receive time (the per-record recv_us inside the payload is authoritative).
func mergeGroupCommitEntries(batch []*groupCommitRequest) buffer.Entry {
	if len(batch) == 1 {
		return batch[0].entry
	}
	merged := buffer.Entry{
		Kind:    batch[0].entry.Kind,
		Service: batch[0].entry.Service,
		RecvUS:  batch[0].entry.RecvUS,
	}
	total, totalHot := 0, 0
	for _, req := range batch {
		total += len(req.entry.Payload)
		totalHot += len(req.entry.HotPayload)
		if req.entry.RecvUS < merged.RecvUS {
			merged.RecvUS = req.entry.RecvUS
		}
	}
	payload := make([]byte, 0, total)
	hotPayload := make([]byte, 0, totalHot)
	for _, req := range batch {
		payload = appendNDJSONLines(payload, req.entry.Payload)
		if req.entry.HotCount > 0 {
			hotPayload = appendNDJSONLines(hotPayload, req.entry.HotPayload)
			merged.HotCount += req.entry.HotCount
		}
		merged.Count += req.entry.Count
	}
	merged.Payload = payload
	if merged.HotCount > 0 {
		merged.HotPayload = hotPayload
	}
	return merged
}

// appendNDJSONLines appends src to dst, terminating a fragment that does not end
// with a newline so the merged payload stays one record per line.
func appendNDJSONLines(dst, src []byte) []byte {
	dst = append(dst, src...)
	if len(src) > 0 && src[len(src)-1] != '\n' {
		dst = append(dst, '\n')
	}
	return dst
}
