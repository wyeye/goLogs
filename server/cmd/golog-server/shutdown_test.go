package main

// Tests of the HI-05 shutdown ordering: a SIGINT/SIGTERM must not cancel the
// request base context before the HTTP drain, otherwise every in-flight request
// is aborted and the 5s drain window of shutdownHTTP is dead code. They need no
// infrastructure: a bare HTTP server and the composition root's context wiring
// are enough.

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// loggerForTests is a throw-away logger for the bare App values these tests
// build.
func loggerForTests() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// TestNewAppContextsDetachedFromSignal pins the wiring: the app and stream
// contexts inherit values from the process context but not its cancellation.
func TestNewAppContextsDetachedFromSignal(t *testing.T) {
	type ctxKey struct{}
	signalCtx, stop := context.WithCancel(context.WithValue(context.Background(), ctxKey{}, "trace"))
	defer stop()

	appCtx, cancel, streamBase, streamCancel := newAppContexts(signalCtx)
	defer cancel()
	defer streamCancel()

	require.Equal(t, "trace", appCtx.Value(ctxKey{}), "values must still be inherited")
	require.Equal(t, "trace", streamBase.Value(ctxKey{}))

	stop() // SIGTERM
	require.NoError(t, appCtx.Err(), "the signal must not cancel the background loops directly")
	require.NoError(t, streamBase.Err(), "the signal must not cancel the request base context directly")

	// Shutdown cancels the request base context (closing SSE streams) and the
	// background loops itself.
	streamCancel()
	require.ErrorIs(t, streamBase.Err(), context.Canceled)
	require.NoError(t, appCtx.Err())
}

// TestProcessSignalLetsInflightRequestFinish is the HI-05 regression test: a
// request that is already running when SIGTERM arrives completes with 200 (its
// request context is not cancelled), and the process then shuts down cleanly.
func TestProcessSignalLetsInflightRequestFinish(t *testing.T) {
	signalCtx, signal := context.WithCancel(context.Background())
	defer signal()

	appCtx, cancel, streamBase, streamCancel := newAppContexts(signalCtx)
	cfg := config.Default()
	cfg.HTTP.ShutdownTimeout = config.Duration(10 * time.Second)
	app := &App{
		cfg:          &cfg,
		log:          loggerForTests(),
		ctx:          appCtx,
		cancel:       cancel,
		streamBase:   streamBase,
		streamCancel: streamCancel,
		streamGrace:  2 * time.Second,
		stopped:      make(chan struct{}),
	}

	started := make(chan struct{})
	var (
		mu     sync.Mutex
		reqErr error
	)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-time.After(300 * time.Millisecond): // a normal, slow request
			mu.Lock()
			reqErr = r.Context().Err()
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "done")
		case <-r.Context().Done():
			mu.Lock()
			reqErr = r.Context().Err()
			mu.Unlock()
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := &http.Server{
		Handler:     handler,
		BaseContext: func(net.Listener) context.Context { return app.streamBase },
	}
	app.srv = srv
	app.ln = ln
	go func() { _ = srv.Serve(ln) }()

	// The production wiring: the process context (signal) triggers Shutdown.
	go app.watchProcess(signalCtx)

	type response struct {
		status int
		body   string
		err    error
	}
	done := make(chan response, 1)
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String() + "/api/v1/apps")
		if err != nil {
			done <- response{err: err}
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		done <- response{status: resp.StatusCode, body: string(body)}
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the request never reached the handler")
	}
	signal() // SIGTERM while the request is in flight

	select {
	case resp := <-done:
		require.NoError(t, resp.err)
		require.Equal(t, http.StatusOK, resp.status, "the in-flight request must be drained, not aborted")
		require.Equal(t, "done", resp.body)
	case <-time.After(5 * time.Second):
		t.Fatal("the in-flight request was aborted by the signal")
	}
	mu.Lock()
	require.NoError(t, reqErr, "the request context must outlive the signal")
	mu.Unlock()

	require.NoError(t, app.Wait(), "a drained shutdown is clean")
}

// TestGeneratorIsNilSafeBeforeClaim guards the M7 fix: the lease renewer's
// onLost callback reads the snowflake generator through the atomic pointer while
// claimNodeID may not have installed it yet, so the read must never be a data
// race on a plain field (and must tolerate nil).
func TestGeneratorIsNilSafeBeforeClaim(t *testing.T) {
	var nilApp *App
	require.Nil(t, nilApp.generator())

	app := &App{}
	require.Nil(t, app.generator(), "not claimed yet")

	ids, err := kernel.NewSnowflake(3)
	require.NoError(t, err)
	app.ids.Store(ids)
	require.Same(t, ids, app.generator())
}
