package golog

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTransportHeadersAndGzip(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	logOnce(c, slog.LevelInfo, "hello", "k", "v")
	flushLogs(t, c, fc)

	reqs := fc.requests()
	if len(reqs) != 1 {
		t.Fatalf("got %d requests", len(reqs))
	}
	r := reqs[0]
	if r.path != logsPath {
		t.Errorf("path = %q, want %q", r.path, logsPath)
	}
	want := map[string]string{
		"Authorization":    "Bearer gl_test_abc",
		"Content-Type":     "application/json; charset=utf-8",
		"Content-Encoding": "gzip",
		"User-Agent":       "golog-go/" + Version,
	}
	for k, v := range want {
		if got := r.header.Get(k); got != v {
			t.Errorf("header %s = %q, want %q", k, got, v)
		}
	}
	if r.header.Get("X-Golog-Batch-Id") == "" {
		t.Error("X-Golog-Batch-Id must be set")
	}
	if r.batchID(t) != r.header.Get("X-Golog-Batch-Id") {
		t.Errorf("body batch_id %q != header %q", r.batchID(t), r.header.Get("X-Golog-Batch-Id"))
	}
	if len(r.raw) == 0 || string(r.raw) == string(r.body) {
		t.Error("body does not look gzipped")
	}
}

func TestTransportNoCompression(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) { cfg.Compress = CompressNone })
	logOnce(c, slog.LevelInfo, "plain")
	flushLogs(t, c, fc)
	r := fc.requests()[0]
	if ce := r.header.Get("Content-Encoding"); ce != "" {
		t.Errorf("Content-Encoding = %q, want none", ce)
	}
	if string(r.raw) != string(r.body) {
		t.Error("body must not be compressed when compress=none")
	}
}

func TestBatchByCount(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) {
		cfg.BatchMaxRecords = 5
		cfg.FlushInterval = 150 * time.Millisecond
	})
	for i := 0; i < 12; i++ {
		logOnce(c, slog.LevelInfo, fmt.Sprintf("m%d", i))
	}
	flushLogs(t, c, fc)
	var sizes []int
	for _, r := range fc.requests() {
		sizes = append(sizes, len(r.logs(t)))
	}
	if fmt.Sprint(sizes) != fmt.Sprint([]int{5, 5, 2}) {
		t.Fatalf("batch sizes = %v, want [5 5 2]", sizes)
	}
	if got := c.Stats(); got.SentBatches != 3 || got.SentRecords != 12 {
		t.Errorf("stats = %+v", got)
	}
}

func TestBatchByBytes(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) {
		cfg.BatchMaxRecords = 500
		cfg.BatchMaxBytes = 900
		cfg.FlushInterval = 150 * time.Millisecond
	})
	payload := strings.Repeat("x", 200)
	for i := 0; i < 20; i++ {
		logOnce(c, slog.LevelInfo, "bytes", "payload", payload)
	}
	flushLogs(t, c, fc)
	total := 0
	for _, r := range fc.requests() {
		n := len(r.logs(t))
		total += n
		if n > 3 {
			t.Fatalf("batch has %d records, byte limit not applied", n)
		}
	}
	if total != 20 {
		t.Fatalf("delivered %d records, want 20 (stats %+v)", total, c.Stats())
	}
	if len(fc.requests()) < 7 {
		t.Fatalf("got %d batches, want >= 7 (byte limit not applied)", len(fc.requests()))
	}
}

func TestBatchByInterval(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) { cfg.FlushInterval = 60 * time.Millisecond })
	start := time.Now()
	logOnce(c, slog.LevelInfo, "solo")
	waitFor(t, 2*time.Second, "interval flush", func() bool { return fc.count() == 1 })
	if elapsed := time.Since(start); elapsed > 700*time.Millisecond {
		t.Fatalf("interval flush took %v", elapsed)
	}
	if got := len(fc.requests()[0].logs(t)); got != 1 {
		t.Fatalf("got %d records", got)
	}
}

func TestRetryOnServerErrorThenSuccess(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(call int, _ capturedRequest, w http.ResponseWriter) {
		if call <= 2 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, `{"accepted":1}`)
	})
	c := newTestClient(t, fc, func(cfg *Config) { cfg.MaxRetries = 5 })
	logOnce(c, slog.LevelInfo, "retry me")
	waitFor(t, 3*time.Second, "successful retry", func() bool { return c.Stats().SentBatches == 1 })
	stats := c.Stats()
	if stats.Retries != 2 {
		t.Errorf("retries = %d, want 2", stats.Retries)
	}
	if stats.DroppedRetry != 0 || stats.DroppedRejected != 0 {
		t.Errorf("nothing must be dropped: %+v", stats)
	}
	if stats.SentRecords != 1 {
		t.Errorf("sent records = %d", stats.SentRecords)
	}
	if fc.count() != 3 {
		t.Errorf("attempts = %d, want 3", fc.count())
	}
	if stats.LastError == "" {
		t.Error("LastError should describe the failure")
	}
}

func TestRateLimitHonoursRetryAfter(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(call int, _ capturedRequest, w http.ResponseWriter) {
		if call == 1 {
			w.Header().Set("Retry-After", "1")
			w.Header().Set("X-Golog-Reason", "quota")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, `{"accepted":1}`)
	})
	c := newTestClient(t, fc, nil)
	logOnce(c, slog.LevelInfo, "slow down")
	waitFor(t, 5*time.Second, "second attempt", func() bool { return fc.count() >= 2 })
	reqs := fc.requests()
	gap := reqs[1].at.Sub(reqs[0].at)
	if gap < 900*time.Millisecond {
		t.Fatalf("retried after %v, want >= 1s (Retry-After)", gap)
	}
	// The collector records the request before the sender processes the
	// response, so wait for the success to be counted instead of sampling the
	// counters at exactly the wrong moment.
	waitFor(t, 2*time.Second, "sent batch counted", func() bool {
		stats := c.Stats()
		return stats.Retries == 1 && stats.SentBatches == 1
	})
	if stats := c.Stats(); stats.Retries != 1 || stats.SentBatches != 1 {
		t.Errorf("stats = %+v", stats)
	}
	if !strings.Contains(c.Stats().LastError, "quota") {
		t.Errorf("LastError = %q, want the X-Golog-Reason", c.Stats().LastError)
	}
}

func TestDisableRetriesDropsAfterFirstFailure(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(_ int, _ capturedRequest, w http.ResponseWriter) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	c := newTestClient(t, fc, func(cfg *Config) { cfg.DisableRetries = true })
	logOnce(c, slog.LevelError, "no retries")
	waitFor(t, 2*time.Second, "dropped without retry", func() bool {
		return c.Stats().DroppedRetry == 1
	})
	if got := fc.count(); got != 1 {
		t.Fatalf("attempts = %d, want 1 (retries disabled)", got)
	}
	stats := c.Stats()
	if stats.Retries != 0 {
		t.Fatalf("Retries = %d, want 0", stats.Retries)
	}
}

func TestUnauthorizedDropsAndPauses(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(_ int, _ capturedRequest, w http.ResponseWriter) {
		w.WriteHeader(http.StatusUnauthorized)
	})
	c := newTestClient(t, fc, nil)
	logOnce(c, slog.LevelError, "rejected")
	waitFor(t, 2*time.Second, "first attempt", func() bool { return fc.count() == 1 })
	waitFor(t, time.Second, "drop counted", func() bool { return c.Stats().DroppedRejected == 1 })

	// The sender is paused after 401/403: new records must wait.
	logOnce(c, slog.LevelError, "while paused")
	time.Sleep(40 * time.Millisecond) // test hooks pause the sender for 80ms
	if got := fc.count(); got != 1 {
		t.Fatalf("sender was not paused: %d requests", got)
	}
	waitFor(t, 2*time.Second, "resumed sender", func() bool { return fc.count() >= 2 })
}

func TestPayloadTooLargeSplits(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(_ int, req capturedRequest, w http.ResponseWriter) {
		if len(req.logs(t)) > 2 {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, `{"accepted":%d}`, len(req.logs(t)))
	})
	c := newTestClient(t, fc, func(cfg *Config) {
		cfg.BatchMaxRecords = 8
		cfg.FlushInterval = 200 * time.Millisecond
	})
	for i := 0; i < 8; i++ {
		logOnce(c, slog.LevelInfo, "split me")
	}
	waitFor(t, 3*time.Second, "all halves accepted", func() bool { return c.Stats().SentRecords == 8 })
	stats := c.Stats()
	if stats.SentBatches != 4 {
		t.Errorf("sent batches = %d, want 4", stats.SentBatches)
	}
	if stats.DroppedRejected != 0 || stats.DroppedRetry != 0 {
		t.Errorf("split must not drop records: %+v", stats)
	}
}

func TestPayloadTooLargeSingleRecordDropped(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(_ int, _ capturedRequest, w http.ResponseWriter) {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
	})
	c := newTestClient(t, fc, nil)
	logOnce(c, slog.LevelInfo, "huge")
	waitFor(t, 2*time.Second, "record dropped", func() bool { return c.Stats().DroppedRejected == 1 })
	if got := fc.count(); got != 1 {
		t.Errorf("a single oversized record must not be retried: %d attempts", got)
	}
}

func TestBadRequestDropped(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(_ int, _ capturedRequest, w http.ResponseWriter) {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":{"code":"INVALID_JSON","message":"bad"}}`)
	})
	c := newTestClient(t, fc, nil)
	logOnce(c, slog.LevelInfo, "invalid")
	waitFor(t, 2*time.Second, "drop", func() bool { return c.Stats().DroppedRejected == 1 })
	if got := fc.count(); got != 1 {
		t.Errorf("400 must not be retried: %d attempts", got)
	}
	if !strings.Contains(c.Stats().LastError, "INVALID_JSON") {
		t.Errorf("LastError = %q", c.Stats().LastError)
	}
}

func TestDropAfterMaxRetries(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(_ int, _ capturedRequest, w http.ResponseWriter) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	c := newTestClient(t, fc, func(cfg *Config) { cfg.MaxRetries = 2 })
	logOnce(c, slog.LevelInfo, "doomed")
	waitFor(t, 3*time.Second, "retries exhausted", func() bool { return c.Stats().DroppedRetry == 1 })
	if got := fc.count(); got != 3 {
		t.Errorf("attempts = %d, want 3 (1 + 2 retries)", got)
	}
	if stats := c.Stats(); stats.SentBatches != 0 || stats.Retries != 2 {
		t.Errorf("stats = %+v", stats)
	}
}

func TestDropAfterMaxRetryAge(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(_ int, _ capturedRequest, w http.ResponseWriter) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	c := newTestClient(t, fc, func(cfg *Config) {
		cfg.MaxRetries = 100
		cfg.MaxRetryAge = 20 * time.Millisecond
	})
	logOnce(c, slog.LevelInfo, "too old")
	waitFor(t, 3*time.Second, "aged out", func() bool { return c.Stats().DroppedRetry == 1 })
	if got := fc.count(); got > 5 {
		t.Errorf("batch was retried %d times past its max age", got)
	}
}

func TestRejectedEntriesAreCountedOnly(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(_ int, _ capturedRequest, w http.ResponseWriter) {
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, `{"accepted":0,"dropped":0,"rejected":[{"index":0,"reason":"invalid_level"}]}`)
	})
	c := newTestClient(t, fc, nil)
	logOnce(c, slog.LevelInfo, "rejected")
	waitFor(t, 2*time.Second, "counted", func() bool { return c.Stats().DroppedRejected == 1 })
	stats := c.Stats()
	if stats.SentBatches != 1 || stats.Retries != 0 {
		t.Errorf("rejected entries must not be retried: %+v", stats)
	}
	if got := fc.count(); got != 1 {
		t.Errorf("attempts = %d, want 1", got)
	}
}

func TestQueueFullDropPolicy(t *testing.T) {
	fc := newFakeCollector(t)
	const queueSize = 10
	c := newTestClient(t, fc, func(cfg *Config) {
		cfg.QueueSize = queueSize
		cfg.BatchMaxRecords = 1
		cfg.FlushInterval = time.Hour
		cfg.Timeout = 30 * time.Second
	})
	release := make(chan struct{})
	fc.respondWith(func(int, capturedRequest, http.ResponseWriter) { <-release })
	t.Cleanup(func() { close(release) }) // runs before the client's Close

	// Park the sender on an in-flight request so the queue actually fills.
	logOnce(c, slog.LevelError, "park the sender")
	waitFor(t, 2*time.Second, "in-flight request", func() bool { return fc.count() == 1 })

	for i := 0; i < 30; i++ {
		logOnce(c, slog.LevelInfo, "dropped info")
	}
	waitFor(t, time.Second, "info drops", func() bool { return c.Stats().DroppedQueue == 30-queueSize })

	// WARN and above may use the 10% reserve (1 extra slot here).
	logOnce(c, slog.LevelWarn, "warn reserve")
	logOnce(c, slog.LevelWarn, "warn dropped")
	waitFor(t, time.Second, "reserve used", func() bool { return c.Stats().Enqueued == 1+queueSize+1 })

	stats := c.Stats()
	if stats.DroppedQueue != 20+1 {
		t.Errorf("dropped queue = %d, want 21", stats.DroppedQueue)
	}
	if stats.Queued > queueSize+1 {
		t.Errorf("queued = %d, want <= %d", stats.Queued, queueSize+1)
	}
}

func TestEnqueueNeverBlocks(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) {
		cfg.QueueSize = 10000
		cfg.BatchMaxRecords = 1
		cfg.FlushInterval = time.Hour
		cfg.Timeout = 30 * time.Second
	})
	release := make(chan struct{})
	fc.respondWith(func(int, capturedRequest, http.ResponseWriter) { <-release })
	t.Cleanup(func() { close(release) })

	logOnce(c, slog.LevelError, "park the sender")
	waitFor(t, 2*time.Second, "in-flight request", func() bool { return fc.count() == 1 })

	h := c.Handler()
	logger := slog.New(h)
	worst := time.Duration(0)
	start := time.Now()
	for i := 0; i < 2000; i++ {
		t0 := time.Now()
		logger.Info("flood", "i", i)
		if d := time.Since(t0); d > worst {
			worst = d
		}
	}
	total := time.Since(start)
	if worst > 50*time.Millisecond {
		t.Fatalf("worst enqueue latency %v with a hanging collector", worst)
	}
	if total > 2*time.Second {
		t.Fatalf("2000 enqueues took %v", total)
	}
	if got := c.Stats().Enqueued; got != 2001 {
		t.Errorf("enqueued = %d, want 2001", got)
	}
}

func TestCloseDrains(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) {
		cfg.BatchMaxRecords = 10
		cfg.FlushInterval = 5 * time.Second // Close must not wait for it
	})
	for i := 0; i < 95; i++ {
		logOnce(c, slog.LevelInfo, "drain me")
	}
	if err := c.Close(3 * time.Second); err != nil {
		t.Fatalf("Close: %v", err)
	}
	total := 0
	for _, r := range fc.requests() {
		total += len(r.logs(t))
	}
	if total != 95 {
		t.Fatalf("delivered %d records on close, want 95", total)
	}
	if stats := c.Stats(); stats.SentRecords != 95 {
		t.Errorf("stats = %+v", stats)
	}
	// Close is idempotent and a closed client rejects new records.
	if err := c.Close(time.Second); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	logOnce(c, slog.LevelError, "after close")
	if got := c.Stats().Enqueued; got != 95 {
		t.Errorf("closed client accepted %d records", got)
	}
}

func TestCloseTimeoutWithHangingCollector(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) {
		cfg.Timeout = 30 * time.Second
	})
	release := make(chan struct{})
	fc.respondWith(func(int, capturedRequest, http.ResponseWriter) { <-release })
	t.Cleanup(func() { close(release) })

	logOnce(c, slog.LevelError, "hang")
	waitFor(t, 2*time.Second, "in-flight request", func() bool { return fc.count() == 1 })
	start := time.Now()
	err := c.Close(120 * time.Millisecond)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("Close must report a timeout when the collector hangs")
	}
	if elapsed < 100*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("Close returned after %v", elapsed)
	}
}

func TestCloseWithUnreachableCollector(t *testing.T) {
	// Nothing listens on port 1: every attempt fails immediately.
	c, err := newClient(Config{
		Endpoint:      "http://127.0.0.1:1",
		APIKey:        "k",
		Service:       "svc",
		Instance:      "i",
		Timeout:       200 * time.Millisecond,
		FlushInterval: 5 * time.Millisecond,
		Logger:        discardLogger(),
	}, testHooks())
	if err != nil {
		t.Fatalf("newClient: %v", err)
	}
	logOnce(c, slog.LevelError, "no collector here")
	start := time.Now()
	if err := c.Close(2 * time.Second); err != nil {
		t.Fatalf("Close against an unreachable collector: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Close took %v", elapsed)
	}
	if stats := c.Stats(); stats.LastError == "" {
		t.Error("LastError should describe the connection failure")
	}
}

func TestConcurrentClose(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.Close(time.Second); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
	}
	wg.Wait()
}

func TestConcurrentLogging(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) {
		cfg.QueueSize = 20000
		cfg.BatchMaxRecords = 100
	})
	const goroutines, perGoroutine = 64, 50
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			logger := slog.New(c.Handler()).With("goroutine", g)
			for i := 0; i < perGoroutine; i++ {
				logger.Info("concurrent", "i", i)
			}
		}(g)
	}
	wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	stats := c.Stats()
	if stats.Enqueued != goroutines*perGoroutine {
		t.Errorf("enqueued = %d, want %d", stats.Enqueued, goroutines*perGoroutine)
	}
	if stats.SentRecords != goroutines*perGoroutine || stats.DroppedQueue != 0 {
		t.Errorf("stats = %+v", stats)
	}
}

func TestFlushIdleIsFast(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
		t.Fatalf("idle Flush took %v", elapsed)
	}
}

func TestBatchIDsAreUnique(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) { cfg.BatchMaxRecords = 1 })
	for i := 0; i < 10; i++ {
		logOnce(c, slog.LevelInfo, "one")
	}
	flushLogs(t, c, fc)
	seen := map[string]bool{}
	for _, r := range fc.requests() {
		id := r.header.Get("X-Golog-Batch-Id")
		if id == "" {
			t.Fatal("missing batch id")
		}
		if seen[id] {
			t.Fatalf("duplicate batch id %q", id)
		}
		seen[id] = true
		if r.batchID(t) != id {
			t.Errorf("body batch_id %q != header %q", r.batchID(t), id)
		}
	}
	if len(seen) != 10 {
		t.Fatalf("got %d batches, want 10", len(seen))
	}
}

// TestTransportEndpointPathPrefix pins the SDK side of a sub-path deployment
// (server http.base_path, docs/operations.md §2.4): the path of Endpoint is
// kept, so `Endpoint: https://xxx/gologs` posts to
// /gologs/api/v1/ingest/{logs,spans}.
func TestTransportEndpointPathPrefix(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) { cfg.Endpoint = fc.url() + "/gologs" })

	logOnce(c, slog.LevelInfo, "prefixed")
	_, span := c.StartSpan(context.Background(), "op")
	span.End()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	seen := map[string]bool{}
	for _, r := range fc.requests() {
		seen[r.path] = true
	}
	for _, want := range []string{"/gologs" + logsPath, "/gologs" + spansPath} {
		if !seen[want] {
			t.Errorf("no request to %q (got %v)", want, seen)
		}
	}
}
