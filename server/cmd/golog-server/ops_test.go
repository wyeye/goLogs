package main

// Tests of the operational surface of the composition root: the /metrics and
// /readyz protection (R1-021), the S3 readiness probe (R1-023) and the shutdown
// behaviour with a long-lived SSE stream open (R1-013). They need no
// infrastructure: the file system, a fake object store and a bare HTTP server
// are enough.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/obs"
)

// countingStore wraps an objstore.Store and counts Head/List calls.
type countingStore struct {
	objstore.Store
	heads atomic.Int64
	lists atomic.Int64
}

func (s *countingStore) Head(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	s.heads.Add(1)
	return s.Store.Head(ctx, key)
}

func (s *countingStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectInfo) error) error {
	s.lists.Add(1)
	return s.Store.List(ctx, prefix, fn)
}

// TestStoreReadinessProbeUsesHead is the R1-023 regression test: a readiness
// probe must not issue a LIST on every interval.
func TestStoreReadinessProbeUsesHead(t *testing.T) {
	store := &countingStore{Store: objstore.NewMemory()}
	check := storeProbeCheck(store)
	require.Equal(t, "store", check.Name)
	require.NoError(t, check.Fn(context.Background()))
	// A missing probe object still proves reachability.
	require.EqualValues(t, 1, store.heads.Load())
	require.Zero(t, store.lists.Load(), "the readiness probe must not LIST the bucket")

	// A store error is reported, not swallowed.
	failing := &countingStore{Store: objstore.NewMemory()}
	check = storeProbeCheck(failing)
	broken := errStore{Store: objstore.NewMemory()}
	check = storeProbeCheck(broken)
	err := check.Fn(context.Background())
	require.Error(t, err)
}

// errStore fails every Head with a network-like error.
type errStore struct {
	objstore.Store
}

func (s errStore) Head(context.Context, string) (objstore.ObjectInfo, error) {
	return objstore.ObjectInfo{}, errors.New("connection refused")
}

// newOpsApp builds the operational HTTP surface of a collector-only process.
func newOpsApp(t *testing.T, token string) *App {
	t.Helper()
	return newOpsAppWith(t, func(cfg *config.Config) { cfg.HTTP.MetricsToken = token })
}

// newOpsAppWith builds the same surface with the given configuration tweaks.
func newOpsAppWith(t *testing.T, tweak func(*config.Config)) *App {
	t.Helper()
	cfg := config.Default()
	cfg.Roles = config.Roles{config.RoleCollector}
	if tweak != nil {
		tweak(&cfg)
	}
	app := &App{
		cfg:   &cfg,
		opts:  Options{},
		log:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		reg:   obs.NewRegistry(),
		ready: obs.NewReadiness(obs.ReadinessConfig{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}),
	}
	metrics, err := obs.NewMetrics(app.reg)
	require.NoError(t, err)
	app.metrics = metrics
	require.NoError(t, app.ready.Add(obs.Check{
		Name: "mysql", Critical: true,
		Fn: func(context.Context) error { return nil },
	}))
	require.NoError(t, app.buildHTTP())
	return app
}

func doGet(t *testing.T, h http.Handler, path, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// TestOpsEndpointsTokenProtected is the R1-021 regression test.
func TestOpsEndpointsTokenProtected(t *testing.T) {
	const token = "metrics-token-0123456789"
	app := newOpsApp(t, token)

	// /healthz stays open (orchestrators must always be able to probe).
	rec := doGet(t, app.handler, "/healthz", "")
	require.Equal(t, http.StatusOK, rec.Code)

	// /metrics leaks tenant labels: 401 without the token, 200 with it.
	rec = doGet(t, app.handler, "/metrics", "")
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	require.NotContains(t, rec.Body.String(), "golog_", "an unauthorised scrape must not return the registry")
	rec = doGet(t, app.handler, "/metrics", "wrong-token-0123456789")
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	rec = doGet(t, app.handler, "/metrics", token)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), "golog_compaction_backlog")

	// /readyz: anonymous callers get the bare aggregate status, token holders the
	// per-check detail.
	rec = doGet(t, app.handler, "/readyz", "")
	require.Equal(t, http.StatusOK, rec.Code)
	var bare map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &bare))
	require.Equal(t, obs.StatusOK, bare["status"])
	require.NotContains(t, bare, "checks")

	rec = doGet(t, app.handler, "/readyz", token)
	require.Equal(t, http.StatusOK, rec.Code)
	var full obs.Report
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &full))
	require.Len(t, full.Checks, 1)
	require.Equal(t, "mysql", full.Checks[0].Name)
}

// TestOpsEndpointsOpenWithoutToken keeps the development behaviour: no token
// configured means no protection (and a detailed readiness report).
func TestOpsEndpointsOpenWithoutToken(t *testing.T) {
	app := newOpsApp(t, "")
	rec := doGet(t, app.handler, "/metrics", "")
	require.Equal(t, http.StatusOK, rec.Code)
	rec = doGet(t, app.handler, "/readyz", "")
	require.Equal(t, http.StatusOK, rec.Code)
	var rep obs.Report
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &rep))
	require.Len(t, rep.Checks, 1)
}

// TestShutdownClosesOpenStreams is the R1-013 regression test: a clean shutdown
// with an open Live Tail (SSE) stream must finish quickly and return no error,
// so a routine restart does not exit with status 1.
func TestShutdownClosesOpenStreams(t *testing.T) {
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	app := &App{
		log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		streamBase:   base,
		streamCancel: cancel,
		streamGrace:  100 * time.Millisecond,
		cancel:       cancel,
		stopped:      make(chan struct{}),
	}
	streamStarted := make(chan struct{}, 1)
	streamEnded := make(chan struct{}, 1)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/stream" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		streamStarted <- struct{}{}
		<-r.Context().Done() // the SSE loop of the query API behaves like this
		streamEnded <- struct{}{}
	})
	app.handler = handler

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := &http.Server{
		Handler:     handler,
		BaseContext: func(net.Listener) context.Context { return base },
	}
	app.srv = srv
	app.ln = ln
	go func() { _ = srv.Serve(ln) }()

	// Open the long-lived stream.
	resp, err := http.Get("http://" + ln.Addr().String() + "/stream")
	require.NoError(t, err)
	defer resp.Body.Close()
	select {
	case <-streamStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the SSE stream never started")
	}

	start := time.Now()
	ctx, shCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shCancel()
	require.NoError(t, app.shutdownHTTP(ctx), "a stream must not turn the shutdown into an error")
	elapsed := time.Since(start)
	require.Less(t, elapsed, 3*time.Second, "the shutdown must not wait for the whole deadline")
	select {
	case <-streamEnded:
	case <-time.After(3 * time.Second):
		t.Fatal("the request context was not cancelled, the stream is still open")
	}

	// The whole Shutdown (including the resource teardown) returns nil.
	require.NoError(t, app.Shutdown(context.Background()))
	require.NoError(t, app.Wait())
}

// TestShutdownWithoutStreamsIsFast guards the ordinary path.
func TestShutdownWithoutStreamsIsFast(t *testing.T) {
	app := &App{
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		cancel:  func() {},
		stopped: make(chan struct{}),
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})}
	app.srv = srv
	app.ln = ln
	go func() { _ = srv.Serve(ln) }()

	// One ordinary in-flight request that finishes immediately.
	resp, err := http.Get("http://" + ln.Addr().String() + "/")
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, app.shutdownHTTP(ctx))
	require.NoError(t, app.Shutdown(context.Background()))
	require.NoError(t, app.Wait())
}

// TestConfigMetricsTokenValidated checks the new configuration knob.
func TestConfigMetricsTokenValidated(t *testing.T) {
	cfg := config.Default()
	cfg.Roles = config.Roles{config.RoleCollector}
	cfg.Node.ID = "test-node-1"
	cfg.MySQL.DSN = "u:p@tcp(127.0.0.1:3306)/db"
	cfg.HTTP.MetricsToken = "short"
	require.Error(t, cfg.Validate(), "a short metrics token must be rejected")
	cfg.HTTP.MetricsToken = strings.Repeat("t", 24)
	require.NoError(t, cfg.Validate())
}
