package httpapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// plainWriter hides the Flush method of a ResponseWriter.
type plainWriter struct{ http.ResponseWriter }

// newStreamHandler builds a handler whose TailAPI is tail (everything else is
// a permissive fake).
func newStreamHandler(t *testing.T, tail *fakeTailAPI) *Handler {
	t.Helper()
	h, err := New(Config{Clock: kernel.NewFakeClock(fixedNow)}, Deps{
		Logs:    &fakeLogsAPI{},
		Traces:  &fakeTracesAPI{},
		Catalog: &fakeCatalogAPI{},
		Tail:    tail,
	})
	require.NoError(t, err)
	return h
}

// streamEvent is one parsed SSE event.
type streamEvent struct {
	Kind string
	Data string
}

// parseSSE parses the SSE wire format used by docs/api.md §3.5: blank-line
// separated blocks of `event:`/`data:` lines. Comment lines are returned as a
// block with an empty Kind.
func parseSSE(t *testing.T, body string) []streamEvent {
	t.Helper()
	var out []streamEvent
	for _, block := range strings.Split(body, "\n\n") {
		if strings.TrimSpace(block) == "" {
			continue
		}
		var ev streamEvent
		for _, line := range strings.Split(block, "\n") {
			field, value, ok := strings.Cut(line, ":")
			if !ok {
				continue
			}
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "event":
				ev.Kind = value
			case "data":
				ev.Data = value
			}
		}
		out = append(out, ev)
	}
	return out
}

// representativeTailLog mirrors web/src/api/types.ts LogRecord as the mock's
// live stream emits it.
func representativeTailLog() *queryapp.LogRecordDTO {
	return &queryapp.LogRecordDTO{
		ID: "live-1", TsUS: 1796443908049000, Level: "DEBUG", Service: "order-svc",
		Instance: "order-svc-1", TraceID: "e5d42a0f9434a4b9a72748c5036fab5d",
		SpanID: "81be3dcb0628beab", Logger: "com.acme.order", Caller: "Handler.java:88",
		Msg: "cache lookup", Fields: map[string]any{"env": "prod"}, Flags: 0,
	}
}

func TestStreamLogsEvents(t *testing.T) {
	tail := &fakeTailAPI{}
	h := newStreamHandler(t, tail)

	tail.subscribeFn = func(_ context.Context, services []string, levelMin kernel.Level, q string) (<-chan queryapp.TailEvent, func(), error) {
		events := make(chan queryapp.TailEvent, 3)
		events <- queryapp.TailEvent{Kind: queryapp.TailEventLog, Log: representativeTailLog()}
		events <- queryapp.TailEvent{Kind: queryapp.TailEventLagged, Dropped: 3}
		events <- queryapp.TailEvent{Kind: queryapp.TailEventHeartbeat, NowUS: fixedNow.UnixMicro()}
		close(events)
		return events, func() {}, nil
	}

	rec := serve(h, http.MethodGet, "/api/v1/logs/stream?service=order-svc&service=pay-svc&level_min=warn&q=timeout")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "text/event-stream; charset=utf-8", rec.Header().Get("Content-Type"))
	require.Equal(t, "no-cache", rec.Header().Get("Cache-Control"))
	require.Equal(t, "no", rec.Header().Get("X-Accel-Buffering"))

	require.Equal(t, []string{"order-svc", "pay-svc"}, tail.lastServices)
	require.Equal(t, kernel.LevelWarn, tail.lastLevel)
	require.Equal(t, "timeout", tail.lastQ)

	body := rec.Body.String()
	require.True(t, strings.HasPrefix(body, ": golog live tail\nretry: 3000\n\n"),
		"the first lines are an SSE comment and the reconnect hint, got %q", body[:min(60, len(body))])
	require.Contains(t, body, "retry: 3000")

	events := parseSSE(t, body)
	require.Len(t, events, 4, "one comment block + three events: %q", body)
	require.Equal(t, "", events[0].Kind, "the preamble is a comment block")
	require.Equal(t, "log", events[1].Kind)
	require.Equal(t, "lagged", events[2].Kind)
	require.Equal(t, "heartbeat", events[3].Kind)

	var logPayload map[string]any
	require.NoError(t, json.Unmarshal([]byte(events[1].Data), &logPayload))
	require.Equal(t, "live-1", logPayload["id"])
	require.Equal(t, "{\"dropped\":3}", events[2].Data)
	require.JSONEq(t, fmt.Sprintf(`{"now_us":%d}`, fixedNow.UnixMicro()), events[3].Data)
}

func TestStreamLogsDefaults(t *testing.T) {
	tail := &fakeTailAPI{}
	h := newStreamHandler(t, tail)
	tail.subscribeFn = func(context.Context, []string, kernel.Level, string) (<-chan queryapp.TailEvent, func(), error) {
		events := make(chan queryapp.TailEvent)
		close(events)
		return events, func() {}, nil
	}
	rec := serve(h, http.MethodGet, "/api/v1/logs/stream?service=s1&service=s1&service=s2")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, []string{"s1", "s2"}, tail.lastServices)
	require.Equal(t, kernel.Level(0), tail.lastLevel, "unset level_min is left to the INFO default")
	require.Equal(t, "", tail.lastQ)
}

func TestStreamLogsAcceptsFifteenServices(t *testing.T) {
	tail := &fakeTailAPI{}
	h := newStreamHandler(t, tail)
	tail.subscribeFn = func(context.Context, []string, kernel.Level, string) (<-chan queryapp.TailEvent, func(), error) {
		events := make(chan queryapp.TailEvent)
		close(events)
		return events, func() {}, nil
	}
	rec := serve(h, http.MethodGet, PathLogStream+"?"+strings.TrimPrefix(manyServices(StreamServicesLimit), "&"))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Len(t, tail.lastServices, StreamServicesLimit)
}

func TestStreamLogsRejectsMoreThanFifteenServices(t *testing.T) {
	tail := &fakeTailAPI{}
	h := newStreamHandler(t, tail)
	rec := serve(h, http.MethodGet, PathLogStream+"?"+strings.TrimPrefix(manyServices(StreamServicesLimit+1), "&"))
	body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
	require.Equal(t, "service", body.Error.Details["param"])
	require.Zero(t, tail.calls, "an over-limit request must not subscribe")
}

func TestStreamLogsByApplication(t *testing.T) {
	tail := &fakeTailAPI{}
	h := newStreamHandler(t, tail)
	h.deps.Apps = fakeApps{byApp: map[int64][]string{7: {"a", "b", "c", "d", "e", "f", "g"}}}
	tail.subscribeFn = func(context.Context, []string, kernel.Level, string) (<-chan queryapp.TailEvent, func(), error) {
		events := make(chan queryapp.TailEvent)
		close(events)
		return events, func() {}, nil
	}
	rec := serve(h, http.MethodGet, PathLogStream+"?app_id=7")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, []string{"a", "b", "c", "d", "e", "f", "g"}, tail.lastServices,
		"app_id alone expands to every service of the application")
}

func TestStreamLogsByApplicationTooManyServices(t *testing.T) {
	tail := &fakeTailAPI{}
	h := newStreamHandler(t, tail)
	many := make([]string, StreamServicesLimit+1)
	for i := range many {
		many[i] = fmt.Sprintf("svc-%d", i)
	}
	h.deps.Apps = fakeApps{byApp: map[int64][]string{9: many}}
	rec := serve(h, http.MethodGet, PathLogStream+"?app_id=9")
	body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
	require.Equal(t, "app_id", body.Error.Details["param"])
	require.Zero(t, tail.calls, "an over-limit application must be narrowed with service")
}

func TestStreamLogsByApplicationWithoutServices(t *testing.T) {
	tail := &fakeTailAPI{}
	h := newStreamHandler(t, tail)
	h.deps.Apps = fakeApps{byApp: map[int64][]string{8: {}}}
	rec := serve(h, http.MethodGet, PathLogStream+"?app_id=8")
	body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
	require.Equal(t, "app_id", body.Error.Details["param"])
	require.Zero(t, tail.calls, "an application without services must not subscribe")
}

func TestStreamLogsParameterErrors(t *testing.T) {
	tail := &fakeTailAPI{}
	h := newStreamHandler(t, tail)

	t.Run("service required", func(t *testing.T) {
		rec := serve(h, http.MethodGet, "/api/v1/logs/stream")
		body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
		require.Equal(t, "service", body.Error.Details["param"])
	})

	t.Run("invalid level", func(t *testing.T) {
		rec := serve(h, http.MethodGet, "/api/v1/logs/stream?service=s1&level_min=TRACEY")
		body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
		require.Equal(t, "level_min", body.Error.Details["param"])
	})

	t.Run("contains is rejected by the application", func(t *testing.T) {
		tail.subscribeFn = func(context.Context, []string, kernel.Level, string) (<-chan queryapp.TailEvent, func(), error) {
			return nil, nil, fmt.Errorf("%w: contains: is not supported in live tail", queryapp.ErrInvalidRequest)
		}
		rec := serve(h, http.MethodGet, "/api/v1/logs/stream?service=s1&q=contains:foo")
		requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeInvalidParam)
	})

	t.Run("backend failure is a 503", func(t *testing.T) {
		tail.subscribeFn = func(context.Context, []string, kernel.Level, string) (<-chan queryapp.TailEvent, func(), error) {
			return nil, nil, fmt.Errorf("%w: redis is down", queryapp.ErrUnavailable)
		}
		rec := serve(h, http.MethodGet, "/api/v1/logs/stream?service=s1")
		requireAPIError(t, rec, http.StatusServiceUnavailable, httpx.CodeBackendUnavailable)
	})
}

func TestStreamLogsRequiresFlusher(t *testing.T) {
	tail := &fakeTailAPI{}
	tail.subscribeFn = func(context.Context, []string, kernel.Level, string) (<-chan queryapp.TailEvent, func(), error) {
		return nil, nil, fmt.Errorf("must not be called")
	}
	h := newStreamHandler(t, tail)

	mux := http.NewServeMux()
	h.Routes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(plainWriter{ResponseWriter: rec}, httptest.NewRequest(http.MethodGet, "/api/v1/logs/stream?service=s1", nil))
	require.Equal(t, http.StatusInternalServerError, rec.Code)
	require.Contains(t, rec.Body.String(), httpx.CodeInternal)
	require.Zero(t, tail.calls, "no subscription is created without a flushing transport")
}

// stalledWriter is a ResponseWriter that honours SetWriteDeadline: Write blocks
// until the deadline and then fails, like a TCP socket whose peer stopped
// reading.
type stalledWriter struct {
	header   http.Header
	mu       sync.Mutex
	deadline time.Time
}

func newStalledWriter() *stalledWriter {
	return &stalledWriter{header: make(http.Header)}
}

func (w *stalledWriter) Header() http.Header { return w.header }
func (w *stalledWriter) WriteHeader(int)     {}
func (w *stalledWriter) Flush()              {}

func (w *stalledWriter) SetWriteDeadline(t time.Time) error {
	w.mu.Lock()
	w.deadline = t
	w.mu.Unlock()
	return nil
}

func (w *stalledWriter) Write([]byte) (int, error) {
	w.mu.Lock()
	deadline := w.deadline
	w.mu.Unlock()
	if deadline.IsZero() {
		return 0, errors.New("write without a deadline")
	}
	time.Sleep(time.Until(deadline))
	return 0, errors.New("write deadline exceeded")
}

// TestStreamLogsStalledWriterTimesOut verifies that a lying peer (one that
// never drains the socket) fails the per-write deadline and that the handler
// then releases the subscription slot and calls cancel.
func TestStreamLogsStalledWriterTimesOut(t *testing.T) {
	tail := &fakeTailAPI{}
	cancelCalled := make(chan struct{})
	var once sync.Once
	tail.subscribeFn = func(context.Context, []string, kernel.Level, string) (<-chan queryapp.TailEvent, func(), error) {
		return make(chan queryapp.TailEvent), func() { once.Do(func() { close(cancelCalled) }) }, nil
	}
	h, err := New(Config{
		Clock:              kernel.NewFakeClock(fixedNow),
		StreamWriteTimeout: 30 * time.Millisecond,
	}, Deps{Logs: &fakeLogsAPI{}, Traces: &fakeTracesAPI{}, Catalog: &fakeCatalogAPI{}, Tail: tail})
	require.NoError(t, err)

	mux := http.NewServeMux()
	h.Routes(mux)
	done := make(chan struct{})
	go func() {
		mux.ServeHTTP(newStalledWriter(),
			httptest.NewRequest(http.MethodGet, PathLogStream+"?service=s1", nil))
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the stalled stream did not time out")
	}
	select {
	case <-cancelCalled:
	case <-time.After(time.Second):
		t.Fatal("the subscription was not cancelled after the write timeout")
	}
	require.Zero(t, h.streams.Load(), "the stream slot must be released")
}

func TestStreamLogsMaxStreams(t *testing.T) {
	tail := &fakeTailAPI{}
	started := make(chan struct{})
	release := make(chan struct{})
	var startedOnce sync.Once
	tail.subscribeFn = func(context.Context, []string, kernel.Level, string) (<-chan queryapp.TailEvent, func(), error) {
		startedOnce.Do(func() { close(started) })
		events := make(chan queryapp.TailEvent)
		go func() {
			<-release
			close(events)
		}()
		return events, func() {}, nil
	}
	h, err := New(Config{Clock: kernel.NewFakeClock(fixedNow), MaxStreams: 1}, Deps{
		Logs: &fakeLogsAPI{}, Traces: &fakeTracesAPI{}, Catalog: &fakeCatalogAPI{}, Tail: tail,
	})
	require.NoError(t, err)

	mux := http.NewServeMux()
	h.Routes(mux)
	firstDone := make(chan struct{})
	go func() {
		mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, PathLogStream+"?service=s1", nil))
		close(firstDone)
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("the first stream did not subscribe")
	}

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, PathLogStream+"?service=s2", nil))
	body := requireAPIError(t, rec, http.StatusServiceUnavailable, CodeTooManyStreams)
	require.Equal(t, "5", rec.Header().Get("Retry-After"))
	require.EqualValues(t, 1, body.Error.Details["max_streams"])
	require.Equal(t, 1, tail.calls, "the rejected stream must not subscribe")
	require.EqualValues(t, 1, h.streams.Load())

	close(release)
	select {
	case <-firstDone:
	case <-time.After(3 * time.Second):
		t.Fatal("the first stream did not finish")
	}
	require.Zero(t, h.streams.Load(), "a disconnect must release the slot")

	// The freed slot admits the next stream again.
	tail.subscribeFn = func(context.Context, []string, kernel.Level, string) (<-chan queryapp.TailEvent, func(), error) {
		events := make(chan queryapp.TailEvent)
		close(events)
		return events, func() {}, nil
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, PathLogStream+"?service=s3", nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
}

// TestStreamLogsDisconnectsCleanup verifies over a real HTTP connection that a
// client disconnect cancels the subscription context and calls the cleanup
// function exactly once.
func TestStreamLogsDisconnectsCleanup(t *testing.T) {
	tail := &fakeTailAPI{}
	cancelCalled := make(chan struct{})
	var cancelOnce sync.Once
	ctxDone := make(chan struct{})
	tail.subscribeFn = func(ctx context.Context, _ []string, _ kernel.Level, _ string) (<-chan queryapp.TailEvent, func(), error) {
		go func() {
			<-ctx.Done()
			close(ctxDone)
		}()
		events := make(chan queryapp.TailEvent)
		return events, func() { cancelOnce.Do(func() { close(cancelCalled) }) }, nil
	}
	h := newStreamHandler(t, tail)

	logger := slog.New(slog.DiscardHandler)
	mux := http.NewServeMux()
	h.Routes(mux)
	srv := httptest.NewServer(httpx.Chain(mux,
		httpx.ConsoleAuth([]string{"console-token"}, httpx.AllowQueryToken(PathLogStream)),
		httpx.RequestLog(logger),
	))
	defer srv.Close()

	// No Authorization header: the EventSource-style ?token= is accepted on the
	// stream path only.
	resp, err := http.Get(srv.URL + PathLogStream + "?service=s1&token=console-token")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "text/event-stream; charset=utf-8", resp.Header.Get("Content-Type"))
	require.Equal(t, "no", resp.Header.Get("X-Accel-Buffering"))

	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	require.NoError(t, err)
	require.Contains(t, line, "golog live tail")

	require.NoError(t, resp.Body.Close())
	select {
	case <-cancelCalled:
	case <-time.After(3 * time.Second):
		t.Fatal("the subscription was not cleaned up after the client disconnected")
	}
	select {
	case <-ctxDone:
	case <-time.After(3 * time.Second):
		t.Fatal("the subscription context was not cancelled")
	}

	// Without the token the same endpoint answers 401.
	resp, err = http.Get(srv.URL + PathLogStream + "?service=s1")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	_, _ = io.Copy(io.Discard, resp.Body)
}
