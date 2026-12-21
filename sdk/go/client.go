package golog

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// hooks are the tunables the tests override to keep them fast.
type hooks struct {
	// backoffBase is the first retry backoff (doubles per attempt). 200ms.
	backoffBase time.Duration
	// maxBackoff caps the exponential backoff. 30s.
	maxBackoff time.Duration
	// maxRetryAfter caps a collector supplied Retry-After. 30s.
	maxRetryAfter time.Duration
	// authPause is how long the sender pauses after 401/403. 30s.
	authPause time.Duration
	// retryAfterDefault is used when a 429 has no Retry-After header. 1s.
	retryAfterDefault time.Duration
	// monitorInterval is the self-monitoring summary period. 60s.
	monitorInterval time.Duration
	// now returns the current time.
	now func() time.Time
}

func defaultHooks() hooks {
	return hooks{
		backoffBase:       200 * time.Millisecond,
		maxBackoff:        30 * time.Second,
		maxRetryAfter:     30 * time.Second,
		authPause:         30 * time.Second,
		retryAfterDefault: time.Second,
		monitorInterval:   60 * time.Second,
		now:               time.Now,
	}
}

// Client is a goLogs client: an slog.Handler, a Tracer and a batching
// transport. It is safe for concurrent use and never blocks callers.
type Client struct {
	cfg        Config
	res        resource
	httpClient *http.Client
	h          hooks
	minLevel   slog.Level
	ratio      float64
	alwaysErr  bool
	maskKeys   []string

	logQ  *ring
	spanQ *ring

	notify  chan struct{}
	drains  chan *drainReq
	closeCh chan struct{}
	done    chan struct{}

	closeOnce       sync.Once
	closed          atomic.Bool
	closeDeadline   atomic.Int64
	lastErr         atomic.Pointer[errHolder]
	enqueued        atomic.Uint64
	droppedQueue    atomic.Uint64
	droppedRetry    atomic.Uint64
	droppedRejected atomic.Uint64
	sentBatches     atomic.Uint64
	sentRecords     atomic.Uint64
	retries         atomic.Uint64
	internalErrors  atomic.Uint64
	pendingDropped  atomic.Uint64

	// Sender-goroutine-only state.
	pending      []*batch
	pendingBytes int
	avgRecBytes  float64
	pausedUntil  time.Time
	rnd          *rand.Rand
}

type errHolder struct{ s string }

// drainReq asks the sender to drain the queue; done is closed afterwards.
// forced and cancel are accessed by the sender and the Flush caller
// respectively, hence the distinction between a plain bool (sender-only) and an
// atomic flag.
type drainReq struct {
	done chan struct{}
	// forced records that the sender already gave this request its one forced
	// round of retry attempts.
	forced bool
	// remainingLog/remainingSpan count the records that were queued when the
	// request arrived and still have to be attempted. Sender-only state.
	remainingLog  int
	remainingSpan int
	// cancel is set by Flush when it gives up; the sender drops the request.
	cancel atomic.Bool
}

// cancelled reports whether the caller stopped waiting for this drain.
func (r *drainReq) cancelled() bool { return r.cancel.Load() }

// batch is a set of encoded records sent as one HTTP request.
type batch struct {
	kind     entryKind
	id       string
	items    [][]byte
	size     int
	created  time.Time
	attempts int
	nextAt   time.Time
}

// New builds a Client. It returns an error only for invalid configuration;
// runtime failures are reported through Stats() and the self-monitoring logger.
func New(cfg Config) (*Client, error) { return newClient(cfg, defaultHooks()) }

func newClient(cfg Config, h hooks) (*Client, error) {
	norm, err := normalize(cfg)
	if err != nil {
		return nil, err
	}
	cfg = norm
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: cfg.Timeout}
	} else if httpClient.Timeout == 0 {
		c := *httpClient
		c.Timeout = cfg.Timeout
		httpClient = &c
	}
	host, _ := os.Hostname()
	c := &Client{
		cfg: cfg,
		res: resource{
			service:  cfg.Service,
			instance: cfg.Instance,
			version:  cfg.Version,
			env:      cfg.Env,
			host:     host,
			lang:     langResource,
			sdk:      sdkResourceValue,
		},
		httpClient: httpClient,
		h:          h,
		minLevel:   cfg.MinLevel,
		ratio:      *cfg.TraceSampleRatio,
		alwaysErr:  *cfg.AlwaysReportErrorSpans,
		maskKeys:   cfg.MaskKeys,
		logQ:       newRing(cfg.QueueSize),
		spanQ:      newRing(cfg.QueueSize),
		notify:     make(chan struct{}, 1),
		drains:     make(chan *drainReq, 8),
		closeCh:    make(chan struct{}),
		done:       make(chan struct{}),
		rnd:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	go c.runSender()
	go c.runMonitor()
	return c, nil
}

// Enabled reports whether the client is switched on.
func (c *Client) Enabled() bool { return c != nil && c.accepting() }

// Service returns the configured service name.
func (c *Client) Service() string {
	if c == nil {
		return ""
	}
	return c.cfg.Service
}

func (c *Client) accepting() bool { return !c.closed.Load() && *c.cfg.Enabled }

func (c *Client) sampleRatio() float64 {
	if c == nil {
		return 0
	}
	return c.ratio
}

func (c *Client) reportErrorSpans() bool {
	if c == nil {
		return false
	}
	return c.alwaysErr
}

// Stats is a snapshot of the SDK counters (docs/sdk-design.md §1.8).
type Stats struct {
	// Enqueued counts records accepted into the queue.
	Enqueued uint64
	// DroppedQueue counts records dropped because the queue was full.
	DroppedQueue uint64
	// DroppedRetry counts records dropped after exhausting retries or age.
	DroppedRetry uint64
	// DroppedRejected counts records the Collector rejected (400/413/…).
	DroppedRejected uint64
	// SentBatches counts successfully delivered batches.
	SentBatches uint64
	// SentRecords counts successfully delivered records.
	SentRecords uint64
	// Retries counts scheduled retry attempts.
	Retries uint64
	// Queued is the number of records currently waiting in the queue.
	Queued int
	// InternalErrors counts SDK internal failures (for example a panicking
	// user value swallowed by the handler or span methods).
	InternalErrors uint64
	// LastError is the most recent transport error, or "".
	LastError string
}

// Stats returns the current counters.
func (c *Client) Stats() Stats {
	if c == nil {
		return Stats{}
	}
	s := Stats{
		Enqueued:        c.enqueued.Load(),
		DroppedQueue:    c.droppedQueue.Load(),
		DroppedRetry:    c.droppedRetry.Load(),
		DroppedRejected: c.droppedRejected.Load(),
		SentBatches:     c.sentBatches.Load(),
		SentRecords:     c.sentRecords.Load(),
		Retries:         c.retries.Load(),
		InternalErrors:  c.internalErrors.Load(),
		Queued:          c.logQ.length() + c.spanQ.length(),
	}
	if e := c.lastErr.Load(); e != nil {
		s.LastError = e.s
	}
	return s
}

// setLastError records the most recent error for Stats and self-monitoring.
func (c *Client) setLastError(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	c.lastErr.Store(&errHolder{s: msg})
}

// submitRecord encodes one record and offers it to the queue.
func (c *Client) submitRecord(kind entryKind, level slog.Level, encode func(dst []byte) []byte) bool {
	if c == nil || !c.accepting() {
		return false
	}
	bufp := encodeBufPool.Get().(*[]byte)
	b := encode((*bufp)[:0])
	data := make([]byte, len(b))
	copy(data, b)
	*bufp = b
	encodeBufPool.Put(bufp)
	return c.offer(entry{kind: kind, level: level, data: data})
}

func (c *Client) submitLog(r *logRecord, level slog.Level) bool {
	if c == nil || !c.accepting() {
		return false
	}
	return c.submitRecord(entryLog, level, func(dst []byte) []byte { return encodeLog(dst, r) })
}

// noteDroppedQueue/Retry/Rejected keep the per-category counters and the
// cross-goroutine pending marker (fields.dropped) in sync.
func (c *Client) noteDroppedQueue(n uint64) {
	if c == nil || n == 0 {
		return
	}
	c.droppedQueue.Add(n)
	c.pendingDropped.Add(n)
}

func (c *Client) noteDroppedRetry(n uint64) {
	if c == nil || n == 0 {
		return
	}
	c.droppedRetry.Add(n)
	c.pendingDropped.Add(n)
}

func (c *Client) noteDroppedRejected(n uint64) {
	if c == nil || n == 0 {
		return
	}
	c.droppedRejected.Add(n)
	c.pendingDropped.Add(n)
}

// takeDroppedMarker atomically consumes the pending drop count attached to
// the next WARN+ record.
func (c *Client) takeDroppedMarker() uint64 {
	if c == nil {
		return 0
	}
	return c.pendingDropped.Swap(0)
}

// restoreDroppedMarker returns a consumed marker when the WARN+ record could
// not be queued, so the next WARN+ record still reports those drops.
func (c *Client) restoreDroppedMarker(n uint64) {
	if c == nil || n == 0 {
		return
	}
	c.pendingDropped.Add(n)
}

// noteInternalError counts swallowed SDK internal failures.
func (c *Client) noteInternalError() {
	if c != nil {
		c.internalErrors.Add(1)
	}
}

// offer pushes an encoded entry without blocking.
func (c *Client) offer(e entry) bool {
	if !c.accepting() {
		return false
	}
	q := c.logQ
	if e.kind == entrySpan {
		q = c.spanQ
	}
	allowReserve := e.level >= slog.LevelWarn
	if !q.push(e, allowReserve) {
		c.noteDroppedQueue(1)
		return false
	}
	c.enqueued.Add(1)
	select {
	case c.notify <- struct{}{}:
	default:
	}
	return true
}

// popEntry removes the oldest entry of the given kind.
func (c *Client) popEntry(kind entryKind) (entry, bool) {
	if kind == entrySpan {
		return c.spanQ.pop()
	}
	return c.logQ.pop()
}

func (c *Client) newBatch(e entry) *batch {
	b := &batch{
		kind:    e.kind,
		id:      newBatchID(),
		items:   [][]byte{e.data},
		size:    len(e.data),
		created: c.h.now(),
	}
	return b
}

func (b *batch) add(e entry) {
	b.items = append(b.items, e.data)
	b.size += len(e.data)
}

// Flush waits until everything currently queued has been handed to the
// transport, or until ctx is done. A timed-out request is withdrawn so the
// sender stops forcing retries on its behalf.
func (c *Client) Flush(ctx context.Context) error {
	if c == nil || c.closed.Load() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	req := &drainReq{done: make(chan struct{})}
	select {
	case c.drains <- req:
	case <-c.done:
		return nil
	default:
		select {
		case c.drains <- req:
		case <-ctx.Done():
			return ctx.Err()
		case <-c.done:
			return nil
		}
	}
	select {
	case <-req.done:
		return nil
	case <-c.done:
		return nil
	case <-ctx.Done():
		req.cancel.Store(true)
		// Wake the sender so it can forget the request instead of forcing
		// another retry round for a caller that is already gone.
		select {
		case c.notify <- struct{}{}:
		default:
		}
		return ctx.Err()
	}
}

// Close stops accepting records, drains the queue best-effort and shuts the
// sender down. It is idempotent and safe to call concurrently. The first call
// sets the drain deadline; timeout <= 0 means "wait until the retry window
// expires".
func (c *Client) Close(timeout time.Duration) error {
	if c == nil {
		return nil
	}
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	c.closeOnce.Do(func() {
		// The first call sets the drain deadline (M20): a later Close must not
		// extend or shrink the sender's close budget.
		if !deadline.IsZero() {
			c.closeDeadline.Store(deadline.UnixNano())
		}
		c.closed.Store(true)
		close(c.closeCh)
	})
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		select {
		case <-c.done:
			return nil
		case <-timer.C:
			return fmt.Errorf("golog: Close: flush did not finish within %v", timeout)
		}
	}
	<-c.done
	return nil
}

// pastDeadline reports whether the Close deadline has passed.
func (c *Client) pastDeadline() bool {
	ns := c.closeDeadline.Load()
	if ns == 0 {
		return false
	}
	return c.h.now().UnixNano() >= ns
}

// runMonitor emits a rate-limited self-monitoring summary when something went
// wrong since the previous period.
func (c *Client) runMonitor() {
	interval := c.h.monitorInterval
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var last Stats
	haveLast := false
	for {
		select {
		case <-c.done:
			return
		case <-c.closeCh:
			return
		case <-ticker.C:
			s := c.Stats()
			dropped := s.DroppedQueue + s.DroppedRetry + s.DroppedRejected
			changed := !haveLast || dropped > last.DroppedQueue+last.DroppedRetry+last.DroppedRejected ||
				s.InternalErrors > last.InternalErrors || s.LastError != last.LastError
			last, haveLast = s, true
			if !changed || dropped == 0 && s.InternalErrors == 0 && s.LastError == "" {
				continue
			}
			c.cfg.Logger.Warn("golog: self-monitor",
				"enqueued", s.Enqueued,
				"dropped_queue", s.DroppedQueue,
				"dropped_retry", s.DroppedRetry,
				"dropped_rejected", s.DroppedRejected,
				"internal_errors", s.InternalErrors,
				"sent_batches", s.SentBatches,
				"sent_records", s.SentRecords,
				"retries", s.Retries,
				"last_error", s.LastError,
			)
		}
	}
}
