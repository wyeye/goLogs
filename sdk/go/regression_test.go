package golog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

// newClientWithHooks builds a client with explicit hooks (before the sender
// goroutine starts) and a cleanup that closes it.
func newClientWithHooks(t *testing.T, cfg Config, h hooks) *Client {
	t.Helper()
	if cfg.Logger == nil {
		cfg.Logger = discardLogger()
	}
	c, err := newClient(cfg, h)
	if err != nil {
		t.Fatalf("newClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close(2 * time.Second) })
	return c
}

func basicConfig(endpoint string) Config {
	return Config{
		Endpoint:      endpoint,
		APIKey:        "gl_test_abc",
		Service:       "test-svc",
		Instance:      "test-instance",
		FlushInterval: 5 * time.Millisecond,
		Timeout:       5 * time.Second,
		Logger:        discardLogger(),
	}
}

// CR-05: the payload buffer must stay private to an in-flight request. The
// package-wide payloadPool is shared by every Client, so returning the buffer
// before http.Client.Do finished lets another Client's sender overwrite the body
// that is still being sent.
func TestPostKeepsPayloadUntilRequestCompletes(t *testing.T) {
	// Force all goroutines onto one P so sync.Pool definitely hands the first
	// client's buffer to the second client (the original bug's precondition).
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)

	var (
		firstSeen   = make(chan struct{})
		secondDone  = make(chan struct{})
		gotMsg      = make(chan string, 1)
		firstOnce   sync.Once
		secondOnce  sync.Once
		accepted202 = func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusAccepted,
				Header:     http.Header{},
				Body:       io.NopCloser(strings.NewReader(`{"accepted":1}`)),
				Request:    r,
			}, nil
		}
	)
	// The first transport does not read its request body until the second
	// client completed a full post: with the bug, the pooled buffer now holds
	// the second client's body.
	firstRT := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		firstOnce.Do(func() { close(firstSeen) })
		<-secondDone
		body, _ := io.ReadAll(r.Body)
		msg := ""
		var m struct {
			Logs []struct {
				Msg string `json:"msg"`
			} `json:"logs"`
		}
		if json.Unmarshal(body, &m) == nil && len(m.Logs) == 1 {
			msg = m.Logs[0].Msg
		}
		gotMsg <- msg
		return accepted202(r)
	})
	secondRT := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		_, _ = io.Copy(io.Discard, r.Body)
		secondOnce.Do(func() { close(secondDone) })
		return accepted202(r)
	})

	mk := func(rt http.RoundTripper) *Client {
		cfg := basicConfig("http://collector.invalid")
		cfg.Compress = CompressNone // payload aliases the pool buffer exactly
		cfg.BatchMaxRecords = 1
		cfg.HTTPClient = &http.Client{Transport: rt}
		return newClientWithHooks(t, cfg, testHooks())
	}
	a := mk(firstRT)
	logOnce(a, slog.LevelInfo, "msg-aaaa")
	select {
	case <-firstSeen:
	case <-time.After(5 * time.Second):
		t.Fatal("first request never reached the transport")
	}

	b := mk(secondRT)
	logOnce(b, slog.LevelInfo, "msg-bbbb")
	select {
	case <-secondDone:
	case <-time.After(5 * time.Second):
		t.Fatal("second request never completed")
	}

	select {
	case msg := <-gotMsg:
		if msg != "msg-aaaa" {
			t.Fatalf("in-flight body was overwritten by the second sender: msg = %q, want %q", msg, "msg-aaaa")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first request body was never read")
	}
}

// panickyJSON panics from MarshalJSON while being a plain value (not a
// LogValuer), so slog's own panic guard does not protect the SDK.
type panickyJSON struct{}

func (panickyJSON) MarshalJSON() ([]byte, error) { panic("marshal") }

// HI-20: WithAttrs must never return a nil slog.Handler when resolving a user
// value panics; the host application would panic on its next log call.
func TestWithAttrsPanickingValueKeepsUsableHandler(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)

	h := c.Handler().WithAttrs([]slog.Attr{{Key: "bad", Value: slog.AnyValue(panickyJSON{})}})
	if h == nil {
		t.Fatal("WithAttrs returned a nil handler after a panicking attribute")
	}
	logger := slog.New(h)
	logger.Info("after panicking WithAttrs")
	// With also routes through WithAttrs.
	logger.With("bad2", panickyJSON{}).Info("after panicking With")

	recs := flushLogs(t, c, fc)
	msgs := map[string]bool{}
	for _, r := range recs {
		msgs[r["msg"].(string)] = true
	}
	for _, want := range []string{"after panicking WithAttrs", "after panicking With"} {
		if !msgs[want] {
			t.Fatalf("record %q lost: %v", want, msgs)
		}
	}
}

type frozenClock struct{ at time.Time }

func (f *frozenClock) now() time.Time { return f.at }

// slowStatusTransport is a fake collector transport: every attempt is slow and
// returns a fixed error status. It never touches the network.
type slowStatusTransport struct {
	delay  time.Duration
	status int

	mu    sync.Mutex
	calls int
}

func (s *slowStatusTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	_, _ = io.Copy(io.Discard, r.Body)
	time.Sleep(s.delay)
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	return &http.Response{
		StatusCode: s.status,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(`{"error":{"code":"UNAVAILABLE"}}`)),
		Request:    r,
	}, nil
}

func (s *slowStatusTransport) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// A normal Flush during an outage must attempt each pending batch exactly
// once; the forced round uses a snapshot so retries scheduled inside the round
// are not dispatched again until the next round.
func TestFlushForcedRoundAttemptsEachPendingBatchOnce(t *testing.T) {
	h := testHooks()
	h.backoffBase = time.Hour
	h.maxBackoff = time.Hour
	h.maxRetryAfter = time.Hour
	h.authPause = time.Hour
	rt := &slowStatusTransport{delay: 0, status: http.StatusServiceUnavailable}
	cfg := basicConfig("http://collector.invalid")
	cfg.BatchMaxRecords = 1
	cfg.FlushInterval = time.Hour
	cfg.MaxRetries = 10
	cfg.MaxRetryAge = 24 * time.Hour
	cfg.HTTPClient = &http.Client{Transport: rt}
	c := newClientWithHooks(t, cfg, h)

	for i := 0; i < 4; i++ {
		logOnce(c, slog.LevelInfo, fmt.Sprintf("pending %d", i))
	}
	waitFor(t, 5*time.Second, "initial attempts", func() bool { return rt.count() == 4 })

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := rt.count(); got != 8 {
		t.Fatalf("attempts after Flush = %d, want 8 (each pending batch once)", got)
	}
	if stats := c.Stats(); stats.DroppedRetry != 0 {
		t.Fatalf("Flush burned the retry budget: %+v", stats)
	}
}

// N-02: a Flush that times out must withdraw its drain. Otherwise the sender
// keeps force-dispatching every pending retry on every loop iteration and burns
// the whole retry budget within milliseconds during an outage. The frozen clock
// makes sure only a drain (never the retry timer) can dispatch a pending batch;
// the concurrent writer keeps the queue non-empty so the drain cannot complete
// while the flush is still waiting.
func TestTimedOutFlushDoesNotBurnRetries(t *testing.T) {
	clock := &frozenClock{at: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)}
	h := testHooks()
	h.now = clock.now
	rt := &slowStatusTransport{delay: 2 * time.Millisecond, status: http.StatusServiceUnavailable}

	cfg := basicConfig("http://collector.invalid")
	cfg.BatchMaxRecords = 10
	cfg.FlushInterval = time.Hour
	cfg.MaxRetries = 2
	cfg.MaxRetryAge = time.Hour
	cfg.HTTPClient = &http.Client{Transport: rt}
	c := newClientWithHooks(t, cfg, h)

	const records = 40
	for i := 0; i < records; i++ {
		logOnce(c, slog.LevelInfo, fmt.Sprintf("outage %d", i))
	}
	initialBatches := records / cfg.BatchMaxRecords
	waitFor(t, 10*time.Second, "initial attempts", func() bool { return rt.count() >= initialBatches })

	// A burst larger than the Flush budget keeps the drain pending long enough
	// for the caller to give up (the condition that leaked the drain).
	const burst = 300
	for i := 0; i < burst; i++ {
		logOnce(c, slog.LevelInfo, fmt.Sprintf("burst %d", i))
	}

	// Sustained traffic keeps new records arriving meanwhile.
	stop := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for {
			select {
			case <-stop:
				return
			default:
			}
			logOnce(c, slog.LevelInfo, "flood")
			time.Sleep(50 * time.Microsecond)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := c.Flush(ctx)
	close(stop)
	<-writerDone
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Flush = %v, want context.DeadlineExceeded", err)
	}

	waitFor(t, 15*time.Second, "sender to settle", func() bool {
		n := rt.count()
		time.Sleep(20 * time.Millisecond)
		return rt.count() == n && c.Stats().Queued == 0
	})
	stats := c.Stats()
	if stats.DroppedRetry != 0 {
		t.Fatalf("a single timed-out Flush burned retries: dropped_retry = %d (calls = %d)", stats.DroppedRetry, rt.count())
	}
}

// N-02: a drain completes once the backlog that was queued when Flush was
// called has been attempted, even if new records keep arriving afterwards.
func TestFlushCompletesWithSustainedTraffic(t *testing.T) {
	clock := &frozenClock{at: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)}
	h := testHooks()
	h.now = clock.now
	rt := &slowStatusTransport{delay: 2 * time.Millisecond, status: http.StatusServiceUnavailable}

	cfg := basicConfig("http://collector.invalid")
	cfg.BatchMaxRecords = 10
	cfg.FlushInterval = time.Hour
	cfg.MaxRetries = 5
	cfg.MaxRetryAge = time.Hour
	cfg.HTTPClient = &http.Client{Transport: rt}
	c := newClientWithHooks(t, cfg, h)

	stop := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for {
			select {
			case <-stop:
				return
			default:
			}
			logOnce(c, slog.LevelInfo, "flood")
			time.Sleep(50 * time.Microsecond)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := c.Flush(ctx)
	close(stop)
	<-writerDone
	if err != nil {
		t.Fatalf("Flush = %v, want nil once the queued backlog was attempted", err)
	}
}

// HI-21: if the sender exits between Flush's closed check and the drain
// enqueue, a Background Flush used to block forever on a request nobody serves.
func TestFlushAfterSenderExitDoesNotBlock(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	if err := c.Close(time.Second); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Simulate the race window: the sender is gone but closed is not yet seen.
	c.closed.Store(false)
	done := make(chan error, 1)
	go func() { done <- c.Flush(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Flush after sender exit: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Flush blocked forever after the sender exited")
	}
}

// N-09: a huge Retry-After must be capped at the maximum backoff.
func TestRetryAfterIsCapped(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(call int, _ capturedRequest, w http.ResponseWriter) {
		if call == 1 {
			w.Header().Set("Retry-After", "3600")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, `{"accepted":1}`)
	})
	h := testHooks()
	h.maxRetryAfter = 50 * time.Millisecond
	c := newClientWithHooks(t, basicConfig(fc.url()), h)
	logOnce(c, slog.LevelInfo, "capped retry-after")

	waitFor(t, 3*time.Second, "second attempt", func() bool { return fc.count() >= 2 })
	reqs := fc.requests()
	gap := reqs[1].at.Sub(reqs[0].at)
	if gap < 30*time.Millisecond {
		t.Fatalf("retried after %v, want about %v (the cap)", gap, h.maxRetryAfter)
	}
	if gap > time.Second {
		t.Fatalf("Retry-After was not capped: retried after %v", gap)
	}
}

// N-09: a retry that would fall outside max_retry_age is dropped immediately
// instead of waiting (possibly for hours) for a pointless attempt.
func TestRetryBeyondMaxRetryAgeDropsImmediately(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(_ int, _ capturedRequest, w http.ResponseWriter) {
		w.Header().Set("Retry-After", "3600")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	cfg := basicConfig(fc.url())
	cfg.MaxRetries = 10
	cfg.MaxRetryAge = 20 * time.Millisecond
	c := newClientWithHooks(t, cfg, testHooks())
	logOnce(c, slog.LevelInfo, "too old to retry")

	waitFor(t, 2*time.Second, "batch dropped", func() bool { return c.Stats().DroppedRetry == 1 })
	if got := fc.count(); got != 1 {
		t.Fatalf("batch was retried %d times despite max_retry_age", got)
	}
	if stats := c.Stats(); stats.Retries != 0 {
		t.Errorf("a retry was scheduled outside the retry window: %+v", stats)
	}
}

// errorTypeWithAVeryLongName... exceeds the 255 byte error.type limit.
type errorTypeWithAVeryLongNameThatMustBeTruncatedByTheProtocolLimit_000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000 struct{}

func (errorTypeWithAVeryLongNameThatMustBeTruncatedByTheProtocolLimit_000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000) Error() string {
	return strings.Repeat("中", 20000) // 60 KiB of multi-byte UTF-8
}

// N-08: error.message and error.type obey the protocol limits, like msg/stack.
func TestErrorMessageAndTypeAreTruncated(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	logOnce(c, slog.LevelError, "truncate error", "err", errorTypeWithAVeryLongNameThatMustBeTruncatedByTheProtocolLimit_000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000{})

	recs := flushLogs(t, c, fc)
	if len(recs) != 1 {
		t.Fatalf("got %d records", len(recs))
	}
	errObj, ok := recs[0]["error"].(map[string]any)
	if !ok {
		t.Fatalf("record has no error object: %v", recs[0])
	}
	msg := errObj["message"].(string)
	if len(msg) > MaxMsgBytes {
		t.Errorf("error.message is %d bytes, want <= %d", len(msg), MaxMsgBytes)
	}
	if !utf8.ValidString(msg) {
		t.Error("truncated error.message is not valid UTF-8")
	}
	typ := errObj["type"].(string)
	if len(typ) > MaxErrorTypeBytes {
		t.Errorf("error.type is %d bytes, want <= %d", len(typ), MaxErrorTypeBytes)
	}
}

// M18: only 408/429/5xx/network errors are retried; other 4xx are rejected.
func TestNonRetryable4xxIsNotRetried(t *testing.T) {
	for _, status := range []int{
		http.StatusNotFound,
		http.StatusMethodNotAllowed,
		http.StatusUnsupportedMediaType,
		http.StatusUnprocessableEntity,
	} {
		status := status
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			fc := newFakeCollector(t)
			fc.respondWith(func(_ int, _ capturedRequest, w http.ResponseWriter) {
				w.WriteHeader(status)
			})
			c := newTestClient(t, fc, nil)
			logOnce(c, slog.LevelInfo, "rejected")
			waitFor(t, 2*time.Second, "rejected batch counted", func() bool {
				return c.Stats().DroppedRejected == 1
			})
			if got := fc.count(); got != 1 {
				t.Fatalf("HTTP %d was retried: %d attempts", status, got)
			}
			if stats := c.Stats(); stats.Retries != 0 || stats.SentBatches != 0 {
				t.Errorf("stats = %+v", stats)
			}
		})
	}
}

func TestRequestTimeoutIsRetried(t *testing.T) {
	fc := newFakeCollector(t)
	fc.respondWith(func(call int, _ capturedRequest, w http.ResponseWriter) {
		if call == 1 {
			w.WriteHeader(http.StatusRequestTimeout)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, `{"accepted":1}`)
	})
	c := newTestClient(t, fc, nil)
	logOnce(c, slog.LevelInfo, "408 is retryable")
	waitFor(t, 3*time.Second, "sent after retry", func() bool { return c.Stats().SentBatches == 1 })
	if got := fc.count(); got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
}

// M19: tracestate is propagated opaquely alongside traceparent.
func TestTracestatePropagation(t *testing.T) {
	const header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	const state = "congo=t61rcWkgMzE,rojo=00f067aa0ba902b7"

	in := http.Header{}
	in.Set(TraceparentHeader, header)
	in.Set(TracestateHeader, state)
	tc := Extract(in)
	if tc.TraceID == "" || tc.Tracestate != state {
		t.Fatalf("Extract = %+v, want tracestate %q", tc, state)
	}

	out := http.Header{}
	Inject(ContextWithTraceContext(context.Background(), tc), out)
	if got := out.Get(TraceparentHeader); got != header {
		t.Errorf("traceparent = %q, want %q", got, header)
	}
	if got := out.Get(TracestateHeader); got != state {
		t.Errorf("tracestate = %q, want %q", got, state)
	}

	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	parentCtx := ContextWithTraceContext(context.Background(), tc)
	ctx, span := c.StartSpan(parentCtx, "child")
	if got, ok := TraceContextFromContext(ctx); !ok || got.Tracestate != state {
		t.Errorf("child context tracestate = %q, %v", got.Tracestate, ok)
	}
	if got, ok := TraceContextFromContext(span.Context()); !ok || got.Tracestate != state {
		t.Errorf("span context tracestate = %q, %v", got.Tracestate, ok)
	}

	rt := &recordingRoundTripper{}
	req, err := http.NewRequest(http.MethodGet, "http://downstream.test/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := WrapTransport(c, rt).RoundTrip(req.WithContext(parentCtx))
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	resp.Body.Close()
	if got := rt.lastHeader.Get(TracestateHeader); got != state {
		t.Errorf("WrapTransport tracestate = %q, want %q", got, state)
	}
	span.End()
}

// M20: the first Close call sets the drain deadline; later calls must not
// overwrite it.
func TestCloseFirstCallWinsDeadline(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)

	first := make(chan error, 1)
	go func() { first <- c.Close(400 * time.Millisecond) }()
	waitFor(t, 2*time.Second, "first close deadline", func() bool {
		return c.closeDeadline.Load() != 0
	})
	stored := c.closeDeadline.Load()

	if err := c.Close(5 * time.Second); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if got := c.closeDeadline.Load(); got != stored {
		t.Fatalf("second Close overwrote the close deadline: %d -> %d", stored, got)
	}
	if err := <-first; err != nil {
		t.Fatalf("first Close: %v", err)
	}
}

// M20: a request that starts during Close must not outlive the close budget.
func TestCloseShrinksRequestTimeout(t *testing.T) {
	var (
		observed atomic.Int64 // milliseconds of remaining request budget
		called   atomic.Bool
	)
	rt := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		called.Store(true)
		if dl, ok := r.Context().Deadline(); ok {
			observed.Store(int64(time.Until(dl) / time.Millisecond))
		}
		return nil, errors.New("fake transport failure")
	})
	c := newClientWithHooks(t, Config{
		Endpoint:        "http://collector.invalid",
		APIKey:          "k",
		Service:         "svc",
		Instance:        "i",
		Timeout:         30 * time.Second,
		FlushInterval:   time.Hour,
		BatchMaxRecords: 500,
		HTTPClient:      &http.Client{Transport: rt},
	}, testHooks())

	logOnce(c, slog.LevelError, "queued before close")
	start := time.Now()
	if err := c.Close(300 * time.Millisecond); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Close took %v", elapsed)
	}
	if !called.Load() {
		t.Fatal("the request was never dispatched")
	}
	if remaining := time.Duration(observed.Load()) * time.Millisecond; remaining <= 0 || remaining > 500*time.Millisecond {
		t.Fatalf("request timeout was not shrunk to the close budget: %v", remaining)
	}
}

// M20: BatchMaxBytes is honoured while closing (the old code sent one huge
// batch and relied on 413 splits).
func TestCloseHonoursBatchMaxBytes(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) {
		cfg.BatchMaxBytes = 900
		cfg.BatchMaxRecords = 500
		cfg.FlushInterval = 5 * time.Second
	})
	payload := strings.Repeat("x", 200)
	for i := 0; i < 20; i++ {
		logOnce(c, slog.LevelInfo, "bytes", "payload", payload)
	}
	if err := c.Close(3 * time.Second); err != nil {
		t.Fatalf("Close: %v", err)
	}
	total := 0
	for _, r := range fc.requests() {
		n := len(r.logs(t))
		total += n
		if n > 3 {
			t.Fatalf("close sent %d records in one batch, BatchMaxBytes was bypassed", n)
		}
	}
	if total != 20 {
		t.Fatalf("delivered %d records on close, want 20 (stats %+v)", total, c.Stats())
	}
	if len(fc.requests()) < 7 {
		t.Fatalf("got %d batches, want >= 7", len(fc.requests()))
	}
}

// LOW: a response larger than the 64 KiB kept for error details must be
// drained before Close so the connection can be reused (keep-alive). The body
// is larger than the Go client's own 256 KiB auto-drain-on-Close limit, so
// without an explicit drain the connection cannot be reused.
func TestLargeResponseIsDrainedForKeepAlive(t *testing.T) {
	var (
		conns int32
		reqs  int32
	)
	big := strings.Repeat("x", 600<<10)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		atomic.AddInt32(&reqs, 1)
		w.Header().Set("Content-Length", strconv.Itoa(len(big)))
		w.WriteHeader(http.StatusAccepted)
		io.WriteString(w, big)
	})
	srv := httptest.NewUnstartedServer(handler)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			atomic.AddInt32(&conns, 1)
		}
	}
	srv.Start()
	defer srv.Close()

	cfg := basicConfig(srv.URL)
	cfg.BatchMaxRecords = 1
	c := newClientWithHooks(t, cfg, testHooks())
	logOnce(c, slog.LevelInfo, "one")
	logOnce(c, slog.LevelInfo, "two")
	waitFor(t, 5*time.Second, "two requests", func() bool { return atomic.LoadInt32(&reqs) >= 2 })
	if got := atomic.LoadInt32(&conns); got != 1 {
		t.Fatalf("server saw %d connections, want 1: the large response was not drained", got)
	}
}

// LOW: an API key with CR/LF would inject a header on the wire.
func TestAPIKeyWithCRLFRejected(t *testing.T) {
	for _, key := range []string{"gl_a\r\nX-Evil: 1", "gl_a\nX-Evil: 1", "gl_a\rX-Evil: 1"} {
		cfg := Config{Endpoint: "https://logs.example.com", APIKey: key, Service: "svc"}
		if _, err := New(cfg); err == nil {
			t.Fatalf("APIKey %q was accepted", key)
		}
	}
}

// LOW: the 16 KiB fields budget includes the object braces and commas.
func TestFieldBudgetIncludesObjectOverhead(t *testing.T) {
	exact := strings.Repeat("a", MaxFieldsBytes-len(`{"k":""}`))
	got := finalizeFields([]field{{key: "k", val: exact}}, nil)
	if len(got) != 1 {
		t.Fatalf("field that exactly fills the budget was dropped")
	}
	serialized := append([]byte{'{'}, appendKeyValue(nil, "k", got[0].val)...)
	serialized = append(serialized, '}')
	if len(serialized) != MaxFieldsBytes {
		t.Fatalf("serialized size = %d, want %d", len(serialized), MaxFieldsBytes)
	}
	over := finalizeFields([]field{{key: "k", val: exact + "a"}}, nil)
	if len(over) != 0 {
		t.Fatalf("field exceeding the budget was kept")
	}
}

// LOW: shiftPending must not keep the removed batch reachable.
func TestShiftPendingClearsRemovedSlot(t *testing.T) {
	c := &Client{cfg: Config{QueueSize: 1000, BatchMaxBytes: DefaultBatchMaxBytes}}
	t0 := time.Now()
	b1 := &batch{items: [][]byte{[]byte("a")}, size: 1, nextAt: t0}
	b2 := &batch{items: [][]byte{[]byte("b")}, size: 1, nextAt: t0.Add(time.Second)}
	c.pushPending(b1)
	c.pushPending(b2)
	backing := c.pending
	if got := c.shiftPending(); got != b1 {
		t.Fatalf("shiftPending returned the wrong batch: %v", got)
	}
	if backing[0] != nil {
		t.Fatal("shiftPending kept the removed batch reachable through the slice")
	}
}

// HI-19: SetAttr/SetStatus/RecordError after End are no-ops, and End hands the
// attribute slice off so finalizeFields never aliases it.
func TestSpanMutatorsAfterEndAreNoOps(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	_, span := c.StartSpan(context.Background(), "ended")
	span.SetAttr("before", 1)
	span.End()

	span.mu.Lock()
	attrs, status, statusMessage := span.attrs, span.status, span.statusMessage
	span.mu.Unlock()
	if attrs != nil {
		t.Fatal("End must clear the span's attribute slice after handing it off")
	}

	span.SetAttr("after", 2)
	span.SetStatus(StatusError, "late")
	span.RecordError(errors.New("late"))

	span.mu.Lock()
	defer span.mu.Unlock()
	if span.attrs != nil || span.status != status || span.statusMessage != statusMessage {
		t.Fatalf("span mutated after End: attrs=%v status=%v msg=%q", span.attrs, span.status, span.statusMessage)
	}
}

// roundTripperFunc adapts a function to http.RoundTripper.
type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
