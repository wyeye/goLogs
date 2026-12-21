package golog

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	gzipPool      = sync.Pool{New: func() any { return gzip.NewWriter(io.Discard) }}
	encodeBufPool = sync.Pool{New: func() any { return new([]byte) }}
	bodyPool      = sync.Pool{New: func() any { return new([]byte) }}
	payloadPool   = sync.Pool{New: func() any { return new([]byte) }}
)

// Pooled buffer limits. A payload is returned to the pool only when the request
// using it is completely done, and oversized buffers are left to the GC so the
// pool cannot pin a large batch for the lifetime of the process.
const (
	maxPooledPayload = 2 << 20 // 2 MiB
	maxResponseBody  = 1 << 16 // bytes of the response kept for error details
	maxResponseDrain = 1 << 20 // bytes of the response drained for keep-alive
)

// postResult is the outcome of one HTTP attempt.
type postResult struct {
	status     int
	ok         bool
	retryAfter time.Duration
	reason     string
	rejected   int
	err        error
}

func (r postResult) describe() string {
	switch {
	case r.err != nil:
		return r.err.Error()
	case r.reason != "":
		return "HTTP " + strconv.Itoa(r.status) + ": " + r.reason
	default:
		return "HTTP " + strconv.Itoa(r.status)
	}
}

// runSender is the single background sender goroutine: it batches queued
// records, sends them, and owns the bounded retry list.
func (c *Client) runSender() {
	defer close(c.done)
	var (
		cur      *batch
		carry    entry
		hasCarry bool
		drains   []*drainReq
	)
	for {
		now := c.h.now()
		closing := c.closed.Load()

		// 1. Collect pending drain (Flush) requests and forget the ones whose
		// caller gave up (a timed-out Flush must not keep forcing retries).
		drains = liveDrains(drains)
		for {
			select {
			case req := <-c.drains:
				if !req.cancelled() {
					c.registerDrain(req)
					drains = append(drains, req)
				}
				continue
			default:
			}
			break
		}

		progress := false

		// 2. Retries: attempts requested by a drain/close are forced (their
		// nextAt is ignored) so that Flush/Close actually try pending batches.
		// Each drain request forces at most one round: forcing on every loop
		// iteration would burn the whole retry budget in milliseconds during an
		// outage (N-02).
		if closing {
			if len(c.pending) > 0 {
				c.dispatchPendingRound()
				progress = true
			}
		} else {
			newDrain := false
			for _, req := range drains {
				if !req.forced {
					req.forced = true
					newDrain = true
				}
			}
			if newDrain && len(c.pending) > 0 {
				c.dispatchPendingRound()
				progress = true
			}
		}
		for len(c.pending) > 0 {
			b := c.pending[0]
			if b.nextAt.After(now) {
				break
			}
			c.dispatch(c.shiftPending())
			progress = true
			now = c.h.now()
		}

		// 3. Accumulate and send fresh batches. During shutdown the 401/403
		// pause is ignored so Close always makes progress.
		if closing || !now.Before(c.pausedUntil) {
			if cur == nil {
				if hasCarry {
					cur = c.newBatch(carry)
					hasCarry = false
					progress = true
				} else if e, ok := c.popForDrain(entryLog, drains); ok {
					cur = c.newBatch(e)
					progress = true
				} else if e, ok := c.popForDrain(entrySpan, drains); ok {
					cur = c.newBatch(e)
					progress = true
				}
			}
			if cur != nil {
				// A carried record already means "the next one does not fit".
				for len(cur.items) < c.cfg.BatchMaxRecords && !hasCarry {
					e, ok := c.popForDrain(cur.kind, drains)
					if !ok {
						break
					}
					// Keep batches within batch_max_bytes unless a single
					// record is already larger; the extra record seeds the
					// next batch.
					if cur.size+len(e.data) > c.cfg.BatchMaxBytes {
						carry = e
						hasCarry = true
						break
					}
					cur.add(e)
					progress = true
				}
				full := len(cur.items) >= c.cfg.BatchMaxRecords || cur.size >= c.cfg.BatchMaxBytes
				deadlineHit := c.h.now().Sub(cur.created) >= c.cfg.FlushInterval
				if full || deadlineHit || closing || len(drains) > 0 {
					done := cur
					cur = nil
					c.dispatch(done)
					progress = true
				}
			}
		}

		// 4. Answer drains once the backlog that was queued when they arrived
		// has been attempted; pending retries do not have to succeed.
		if cur == nil && !hasCarry && len(drains) > 0 {
			kept := drains[:0]
			for _, req := range drains {
				if req.remainingLog <= 0 && req.remainingSpan <= 0 {
					close(req.done)
					continue
				}
				kept = append(kept, req)
			}
			for i := len(kept); i < len(drains); i++ {
				drains[i] = nil
			}
			drains = kept
		}

		// 5. Shutdown: flush the remainders (failures are dropped, not
		// rescheduled, so this always terminates) and exit.
		if closing {
			idle := cur == nil && !hasCarry && c.logQ.length() == 0 && c.spanQ.length() == 0
			if idle && !c.pastDeadline() {
				for len(c.pending) > 0 && !c.pastDeadline() {
					if !c.dispatchPendingRound() {
						break
					}
				}
			}
			finished := idle && len(c.pending) == 0
			if finished {
				for _, req := range drains {
					close(req.done)
				}
				return
			}
			if c.pastDeadline() {
				if hasCarry {
					c.noteDroppedRetry(1)
					hasCarry = false
				}
				c.abandonQueued()
				for _, req := range drains {
					close(req.done)
				}
				return
			}
			continue
		}

		if progress {
			continue
		}

		// 6. Nothing to do: sleep until the next deadline, a new record, a
		// drain request or Close.
		var (
			next    time.Time
			hasNext bool
		)
		if cur != nil {
			next = cur.created.Add(c.cfg.FlushInterval)
			hasNext = true
		}
		if len(c.pending) > 0 {
			if !hasNext || c.pending[0].nextAt.Before(next) {
				next = c.pending[0].nextAt
				hasNext = true
			}
		}
		if now.Before(c.pausedUntil) && (!hasNext || c.pausedUntil.Before(next)) {
			next = c.pausedUntil
			hasNext = true
		}
		var (
			timer  *time.Timer
			timerC <-chan time.Time
		)
		if hasNext {
			d := next.Sub(c.h.now())
			if d < 0 {
				d = 0
			}
			timer = time.NewTimer(d)
			timerC = timer.C
		}
		select {
		case <-c.notify:
		case req := <-c.drains:
			if !req.cancelled() {
				c.registerDrain(req)
				drains = append(drains, req)
			}
		case <-c.closeCh:
		case <-timerC:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

// liveDrains drops drain requests whose caller gave up (Flush timed out), so
// they neither keep forcing retries nor prevent the sender from idling.
func liveDrains(drains []*drainReq) []*drainReq {
	live := drains[:0]
	for _, req := range drains {
		if !req.cancelled() {
			live = append(live, req)
		}
	}
	for i := len(live); i < len(drains); i++ {
		drains[i] = nil // keep cancelled requests out of the backing array
	}
	return live
}

// registerDrain snapshots the queued backlog, so the drain can complete once
// the records that were waiting when Flush was called have been attempted; it
// does not wait for records that arrive later (N-02).
func (c *Client) registerDrain(req *drainReq) {
	req.remainingLog = c.logQ.length()
	req.remainingSpan = c.spanQ.length()
}

// popForDrain removes the oldest entry of kind and accounts it against every
// waiting drain, so their remaining counters reach zero once the snapshot has
// been handed to a batch.
func (c *Client) popForDrain(kind entryKind, drains []*drainReq) (entry, bool) {
	e, ok := c.popEntry(kind)
	if !ok {
		return e, false
	}
	for _, req := range drains {
		if kind == entrySpan {
			req.remainingSpan--
		} else {
			req.remainingLog--
		}
	}
	return e, true
}

// abandonQueued counts everything still queued as dropped, used when Close
// runs out of time.
func (c *Client) abandonQueued() {
	for {
		if _, ok := c.logQ.pop(); !ok {
			break
		}
		c.noteDroppedRetry(1)
	}
	for {
		if _, ok := c.spanQ.pop(); !ok {
			break
		}
		c.noteDroppedRetry(1)
	}
	for _, b := range c.pending {
		c.noteDroppedRetry(uint64(len(b.items)))
	}
	c.pending = nil
	c.pendingBytes = 0
}

// shiftPending removes and returns the oldest pending retry batch.
func (c *Client) shiftPending() *batch {
	b := c.pending[0]
	c.pending[0] = nil // do not keep the batch reachable through the array
	c.pending = c.pending[1:]
	c.pendingBytes -= b.size
	return b
}

// removePending removes b by identity from the retry list. It is used by
// dispatchPendingRound so a batch re-queued or split during the round is not
// attempted a second time in that same round.
func (c *Client) removePending(b *batch) bool {
	for i, p := range c.pending {
		if p != b {
			continue
		}
		copy(c.pending[i:], c.pending[i+1:])
		c.pending[len(c.pending)-1] = nil
		c.pending = c.pending[:len(c.pending)-1]
		c.pendingBytes -= b.size
		return true
	}
	return false
}

// dispatchPendingRound takes a snapshot of the pending retry list and performs
// one delivery attempt for every batch in it. Batches created by 413 splits or
// retry scheduling during the round wait for a later round.
func (c *Client) dispatchPendingRound() bool {
	if len(c.pending) == 0 {
		return false
	}
	snapshot := append([]*batch(nil), c.pending...)
	progress := false
	for _, b := range snapshot {
		if !c.removePending(b) {
			continue
		}
		c.dispatch(b)
		progress = true
	}
	return progress
}

// pushPending adds a batch to the bounded retry list, keeping the list sorted
// by next attempt time so the sender always works on the earliest deadline.
func (c *Client) pushPending(b *batch) {
	var i int
	for i = len(c.pending); i > 0; i-- {
		if c.pending[i-1].nextAt.Before(b.nextAt) {
			break
		}
	}
	c.pending = append(c.pending, nil)
	copy(c.pending[i+1:], c.pending[i:])
	c.pending[i] = b
	c.pendingBytes += b.size
	perRec := float64(b.size) / float64(len(b.items))
	if c.avgRecBytes == 0 {
		c.avgRecBytes = perRec
	} else {
		c.avgRecBytes = c.avgRecBytes*0.8 + perRec*0.2
	}
	// Memory bound: queue_size × average record size × 2 (docs/sdk-design.md
	// §1.4). When exceeded the oldest retry batch is dropped.
	budget := int(2 * float64(c.cfg.QueueSize) * c.avgRecBytes)
	if budget < c.cfg.BatchMaxBytes {
		budget = c.cfg.BatchMaxBytes
	}
	for c.pendingBytes > budget && len(c.pending) > 1 {
		old := c.pending[0]
		c.pending[0] = nil
		c.pending = c.pending[1:]
		c.pendingBytes -= old.size
		c.noteDroppedRetry(uint64(len(old.items)))
	}
}

// dispatch performs one delivery attempt of b and applies the protocol's
// status handling (docs/protocol.md §4.2).
func (c *Client) dispatch(b *batch) {
	res := c.post(b)
	switch {
	case res.ok:
		c.sentBatches.Add(1)
		c.sentRecords.Add(uint64(len(b.items)))
		if res.rejected > 0 {
			c.noteDroppedRejected(uint64(res.rejected))
			c.setLastError("%d record(s) rejected by collector", res.rejected)
		}
	case res.status == http.StatusBadRequest:
		// Whole batch invalid: drop, never retry.
		c.noteDroppedRejected(uint64(len(b.items)))
		c.setLastError("batch dropped: %s", res.describe())
	case res.status == http.StatusUnauthorized || res.status == http.StatusForbidden:
		// Invalid/revoked key or disabled app: drop and slow the sender down.
		c.noteDroppedRejected(uint64(len(b.items)))
		c.pausedUntil = c.h.now().Add(c.h.authPause)
		c.setLastError("batch dropped and sender paused: %s", res.describe())
	case res.status == http.StatusRequestEntityTooLarge:
		c.splitTooLarge(b)
	case res.status == http.StatusTooManyRequests:
		delay := res.retryAfter
		if delay <= 0 {
			delay = c.h.retryAfterDefault
		}
		c.setLastError("rate limited (%s), retrying in %v", res.describe(), delay)
		c.scheduleRetry(b, delay)
	case res.status == http.StatusRequestTimeout || res.status >= 500 || res.err != nil:
		// 408, 5xx and network/timeout errors: exponential backoff.
		c.setLastError("retrying: %s", res.describe())
		c.scheduleRetry(b, 0)
	case res.status >= 400 && res.status < 500:
		// Any other 4xx (404, 405, 415, 422, …) is a caller error: retrying
		// cannot succeed, so the batch is dropped as rejected.
		c.noteDroppedRejected(uint64(len(b.items)))
		c.setLastError("batch rejected: %s", res.describe())
	default:
		// Unexpected status (for example an unfollowed redirect): retry.
		c.setLastError("retrying: %s", res.describe())
		c.scheduleRetry(b, 0)
	}
}

// splitTooLarge halves an oversized batch and retries both halves immediately;
// a single record that is still too large is dropped.
func (c *Client) splitTooLarge(b *batch) {
	if len(b.items) <= 1 {
		c.noteDroppedRejected(uint64(len(b.items)))
		c.setLastError("record dropped: too large for the collector")
		return
	}
	mid := len(b.items) / 2
	c.retries.Add(1)
	now := c.h.now()
	for _, half := range [2][][]byte{b.items[:mid], b.items[mid:]} {
		size := 0
		for _, it := range half {
			size += len(it)
		}
		part := &batch{
			kind:     b.kind,
			id:       newBatchID(),
			items:    half,
			size:     size,
			created:  b.created,
			attempts: b.attempts,
			nextAt:   now,
		}
		c.pushPending(part)
	}
}

// scheduleRetry re-queues b after delay (0 = exponential backoff) unless the
// retry budget is exhausted.
func (c *Client) scheduleRetry(b *batch, delay time.Duration) {
	if c.closed.Load() {
		// During shutdown a failed batch is given up immediately so that
		// Close cannot hang on a broken collector.
		c.noteDroppedRetry(uint64(len(b.items)))
		return
	}
	b.attempts++
	if b.attempts > c.cfg.MaxRetries {
		c.noteDroppedRetry(uint64(len(b.items)))
		c.setLastError("batch dropped after %d retries", c.cfg.MaxRetries)
		return
	}
	if delay <= 0 {
		delay = c.backoff(b.attempts)
	}
	// Retry-After is bounded by the maximum backoff (docs/protocol.md §4.2):
	// a collector must not be able to park a batch for hours.
	if max := c.h.maxRetryAfter; max > 0 && delay > max {
		delay = max
	}
	now := c.h.now()
	// A retry that would fall outside the batch's retry window is useless; the
	// check must include the delay, otherwise a huge Retry-After keeps an
	// already too old batch alive (N-09).
	if now.Sub(b.created) > c.cfg.MaxRetryAge || now.Add(delay).Sub(b.created) > c.cfg.MaxRetryAge {
		c.noteDroppedRetry(uint64(len(b.items)))
		c.setLastError("batch dropped: older than %v", c.cfg.MaxRetryAge)
		return
	}
	b.nextAt = now.Add(delay)
	c.retries.Add(1)
	c.pushPending(b)
}

// backoff returns 200ms × 2^(attempt-1) with ±20% jitter, capped at 30s.
func (c *Client) backoff(attempt int) time.Duration {
	base := c.h.backoffBase
	if base <= 0 {
		base = 200 * time.Millisecond
	}
	d := float64(base) * math.Pow(2, float64(attempt-1))
	jitter := 0.8 + 0.4*c.rnd.Float64()
	d *= jitter
	if max := float64(c.h.maxBackoff); max > 0 && d > max {
		d = max
	}
	if d < float64(time.Millisecond) {
		d = float64(time.Millisecond)
	}
	return time.Duration(d)
}

// post sends one batch and interprets the response.
func (c *Client) post(b *batch) postResult {
	bodyp := bodyPool.Get().(*[]byte)
	body := encodeBody((*bodyp)[:0], b.id, &c.res, b.kind, b.items)

	payloadp := payloadPool.Get().(*[]byte)
	var payload []byte
	if c.cfg.Compress == CompressGzip {
		payload = gzipBytes((*payloadp)[:0], body)
	} else {
		payload = append((*payloadp)[:0], body...)
	}
	// The body buffer is package-wide pooled too: it may only be returned once
	// nothing reads it any more, i.e. after the payload was derived from it
	// (gzip output or copy). Returning it earlier lets another Client's sender
	// overwrite it while it is still being compressed. Oversized buffers are
	// left to the GC like the payload buffers.
	if cap(body) <= maxPooledPayload {
		*bodyp = body
		bodyPool.Put(bodyp)
	}
	// The payload buffer must not go back to the package-wide pool until the
	// request and its response are completely done: another Client's sender
	// would otherwise be free to reuse and overwrite the in-flight body
	// (CR-05).
	defer func() {
		if cap(payload) <= maxPooledPayload {
			*payloadp = payload
			payloadPool.Put(payloadp)
		}
	}()

	path := logsPath
	if b.kind == entrySpan {
		path = spansPath
	}
	timeout := c.cfg.Timeout
	if c.closed.Load() {
		// Do not start a request that cannot finish within the Close budget.
		if ns := c.closeDeadline.Load(); ns != 0 {
			if d := time.Until(time.Unix(0, ns)); d < timeout {
				if d <= 0 {
					d = time.Millisecond
				}
				timeout = d
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint+path, bytes.NewReader(payload))
	if err != nil {
		return postResult{err: err}
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("User-Agent", sdkResourceValue)
	req.Header.Set("X-Golog-Batch-Id", b.id)
	if c.cfg.Compress == CompressGzip {
		req.Header.Set("Content-Encoding", "gzip")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return postResult{err: err}
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBody))
	// Drain the remainder so the connection can go back to the keep-alive pool
	// (a response larger than 64 KiB would otherwise be closed mid-body).
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseDrain))
	res := postResult{
		status: resp.StatusCode,
		reason: resp.Header.Get("X-Golog-Reason"),
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		res.ok = true
		var acc struct {
			Accepted int               `json:"accepted"`
			Dropped  int               `json:"dropped"`
			Rejected []json.RawMessage `json:"rejected"`
		}
		if len(raw) > 0 && json.Unmarshal(raw, &acc) == nil {
			res.rejected = len(acc.Rejected)
		}
		return res
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		res.retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
	}
	if res.reason == "" && len(raw) > 0 {
		var e struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(raw, &e) == nil {
			res.reason = strings.TrimSpace(e.Error.Code + " " + e.Error.Message)
		}
	}
	return res
}

// parseRetryAfter parses Retry-After as seconds (the only form the goLogs
// Collector emits); an unparseable or missing value yields 0.
func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if n, err := strconv.Atoi(v); err == nil && n >= 0 {
		return time.Duration(n) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		d := time.Until(t)
		if d < 0 {
			return 0
		}
		return d
	}
	return 0
}

// gzipBytes gzips body into dst (reused buffer) and returns the payload.
func gzipBytes(dst, body []byte) []byte {
	zw := gzipPool.Get().(*gzip.Writer)
	defer gzipPool.Put(zw)
	buf := bytes.NewBuffer(dst)
	zw.Reset(buf)
	if _, err := zw.Write(body); err != nil {
		return dst
	}
	if err := zw.Close(); err != nil {
		return dst
	}
	return buf.Bytes()
}
