package golog

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// capturedRequest is one request received by the fake collector.
type capturedRequest struct {
	path   string
	header http.Header
	body   []byte // decoded (gunzipped) body
	raw    []byte
	at     time.Time
}

// logs decodes the "logs" array of the body.
func (r capturedRequest) logs(t *testing.T) []map[string]any {
	t.Helper()
	return decodeArray(t, r.body, "logs")
}

// spans decodes the "spans" array of the body.
func (r capturedRequest) spans(t *testing.T) []map[string]any {
	t.Helper()
	return decodeArray(t, r.body, "spans")
}

func decodeArray(t *testing.T, body []byte, key string) []map[string]any {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatalf("invalid body %q: %v", body, err)
	}
	raw, ok := m[key]
	if !ok {
		t.Fatalf("body has no %q: %s", key, body)
	}
	var out []map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("invalid %s array: %v", key, err)
	}
	return out
}

func (r capturedRequest) batchID(t *testing.T) string {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(r.body, &m); err != nil {
		t.Fatalf("invalid body: %v", err)
	}
	s, _ := m["batch_id"].(string)
	return s
}

// fakeCollector is an httptest server acting as the goLogs Collector.
type fakeCollector struct {
	t   *testing.T
	srv *httptest.Server

	mu      sync.Mutex
	reqs    []capturedRequest
	respond func(call int, req capturedRequest, w http.ResponseWriter)
}

func newFakeCollector(t *testing.T) *fakeCollector {
	t.Helper()
	fc := &fakeCollector{t: t}
	fc.srv = httptest.NewServer(http.HandlerFunc(fc.handle))
	t.Cleanup(fc.srv.Close)
	return fc
}

func (fc *fakeCollector) respondWith(f func(call int, req capturedRequest, w http.ResponseWriter)) {
	fc.mu.Lock()
	fc.respond = f
	fc.mu.Unlock()
}

func (fc *fakeCollector) handle(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	body := raw
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			fc.t.Errorf("bad gzip body: %v", err)
			http.Error(w, "bad gzip", http.StatusBadRequest)
			return
		}
		if body, err = io.ReadAll(zr); err != nil {
			fc.t.Errorf("bad gzip body: %v", err)
			http.Error(w, "bad gzip", http.StatusBadRequest)
			return
		}
	}
	req := capturedRequest{
		path:   r.URL.Path,
		header: r.Header.Clone(),
		body:   body,
		raw:    raw,
		at:     time.Now(),
	}
	fc.mu.Lock()
	fc.reqs = append(fc.reqs, req)
	call := len(fc.reqs)
	resp := fc.respond
	fc.mu.Unlock()
	if resp != nil {
		resp(call, req, w)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	io.WriteString(w, `{"accepted":1,"dropped":0}`)
}

func (fc *fakeCollector) requests() []capturedRequest {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return append([]capturedRequest(nil), fc.reqs...)
}

func (fc *fakeCollector) count() int {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return len(fc.reqs)
}

func (fc *fakeCollector) url() string { return fc.srv.URL }

// testHooks returns fast hooks for tests.
func testHooks() hooks {
	h := defaultHooks()
	h.backoffBase = time.Millisecond
	h.maxBackoff = 5 * time.Millisecond
	// Keep a collector supplied Retry-After comparable to the real default:
	// retrying a 429 immediately would distort the retry tests.
	h.maxRetryAfter = time.Minute
	h.authPause = 80 * time.Millisecond
	h.retryAfterDefault = time.Millisecond
	h.monitorInterval = 0 // disabled
	return h
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// newTestClient builds a client with sensible test defaults.
func newTestClient(t *testing.T, fc *fakeCollector, mutate func(*Config)) *Client {
	t.Helper()
	cfg := Config{
		Endpoint:        fc.url(),
		APIKey:          "gl_test_abc",
		Service:         "test-svc",
		Instance:        "test-instance",
		Version:         "1.2.3",
		Env:             "test",
		FlushInterval:   10 * time.Millisecond,
		Timeout:         2 * time.Second,
		MaxRetries:      3,
		MaxRetryAge:     time.Minute,
		BatchMaxRecords: 500,
		BatchMaxBytes:   1 << 20,
		QueueSize:       1000,
		Logger:          discardLogger(),
	}
	if mutate != nil {
		mutate(&cfg)
	}
	c, err := newClient(cfg, testHooks())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { c.Close(2 * time.Second) })
	return c
}

// waitFor polls cond until it is true or the timeout expires.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

// logOnce emits a single record through the client handler.
func logOnce(c *Client, level slog.Level, msg string, attrs ...any) {
	slog.New(c.Handler()).Log(context.Background(), level, msg, attrs...)
}

func TestBatchIDFormat(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		id := newBatchID()
		if len(id) != 26 {
			t.Fatalf("batch id %q has length %d, want 26", id, len(id))
		}
		for _, c := range id {
			if !bytes.ContainsRune([]byte(crockford), c) {
				t.Fatalf("batch id %q contains %q outside the Crockford alphabet", id, c)
			}
		}
		if seen[id] {
			t.Fatalf("duplicate batch id %q", id)
		}
		seen[id] = true
	}
	// The first character encodes the timestamp's top bits and must be small.
	if id := newBatchID(); id[0] > '7' {
		t.Fatalf("batch id %q does not look like a ULID", id)
	}
}

func TestNewValidation(t *testing.T) {
	base := func() Config {
		return Config{Endpoint: "https://logs.example.com", APIKey: "k", Service: "svc"}
	}
	if _, err := New(base()); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"missing endpoint", func(c *Config) { c.Endpoint = "" }},
		{"bad scheme", func(c *Config) { c.Endpoint = "ftp://x" }},
		{"no host", func(c *Config) { c.Endpoint = "http:///path" }},
		{"bad url", func(c *Config) { c.Endpoint = "://x" }},
		{"missing key", func(c *Config) { c.APIKey = "" }},
		{"missing service", func(c *Config) { c.Service = "" }},
		{"dot service", func(c *Config) { c.Service = "." }},
		{"dotdot service", func(c *Config) { c.Service = ".." }},
		{"bad service", func(c *Config) { c.Service = "bad service!" }},
		{"long service", func(c *Config) { c.Service = string(bytes.Repeat([]byte("a"), 129)) }},
		{"bad ratio", func(c *Config) { c.TraceSampleRatio = Float64(1.5) }},
		{"bad compress", func(c *Config) { c.Compress = "zstd" }},
		{"bad records", func(c *Config) { c.BatchMaxRecords = -1 }},
		{"bad retries", func(c *Config) { c.MaxRetries = -2 }},
		{"bad queue", func(c *Config) { c.QueueSize = -5 }},
		{"long instance", func(c *Config) { c.Instance = string(bytes.Repeat([]byte("a"), 129)) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base()
			tc.mutate(&cfg)
			if _, err := New(cfg); err == nil {
				t.Fatalf("expected an error for %s", tc.name)
			}
		})
	}
}

func TestConfigDefaults(t *testing.T) {
	c, err := New(Config{Endpoint: "https://x.example", APIKey: "k", Service: "svc"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close(time.Second)
	if c.cfg.BatchMaxRecords != DefaultBatchMaxRecords || c.cfg.BatchMaxBytes != DefaultBatchMaxBytes ||
		c.cfg.FlushInterval != DefaultFlushInterval || c.cfg.QueueSize != DefaultQueueSize ||
		c.cfg.Timeout != DefaultTimeout || c.cfg.MaxRetries != DefaultMaxRetries ||
		c.cfg.MaxRetryAge != DefaultMaxRetryAge || c.cfg.Compress != CompressGzip {
		t.Fatalf("unexpected defaults: %+v", c.cfg)
	}
	if c.ratio != 1.0 || !c.alwaysErr || !*c.cfg.Enabled {
		t.Fatalf("unexpected boolean defaults: ratio=%v alwaysErr=%v enabled=%v", c.ratio, c.alwaysErr, *c.cfg.Enabled)
	}
	if c.cfg.Instance == "" {
		t.Fatal("instance must default to the hostname")
	}
	if len(c.cfg.MaskKeys) != len(DefaultMaskKeys) {
		t.Fatalf("mask keys not defaulted: %v", c.cfg.MaskKeys)
	}
}

func TestConfigFromEnv(t *testing.T) {
	for _, kv := range [][2]string{
		{"GOLOG_ENDPOINT", "https://env.example"},
		{"GOLOG_API_KEY", "gl_env_key"},
		{"GOLOG_SERVICE", "env-svc"},
		{"GOLOG_INSTANCE", "env-inst"},
		{"GOLOG_ENV", "prod"},
		{"GOLOG_VERSION", "9.9.9"},
		{"GOLOG_MIN_LEVEL", "warn"},
		{"GOLOG_BATCH_MAX_RECORDS", "77"},
		{"GOLOG_BATCH_MAX_BYTES", "4242"},
		{"GOLOG_FLUSH_INTERVAL", "250ms"},
		{"GOLOG_QUEUE_SIZE", "42"},
		{"GOLOG_COMPRESS", "none"},
		{"GOLOG_TIMEOUT", "3"},
		{"GOLOG_MAX_RETRIES", "7"},
		{"GOLOG_MAX_RETRY_AGE", "90s"},
		{"GOLOG_TRACE_SAMPLE_RATIO", "0.25"},
		{"GOLOG_ALWAYS_REPORT_ERROR_SPANS", "false"},
		{"GOLOG_MASK_KEYS", "password, mysecret"},
		{"GOLOG_ENABLED", "false"},
		{"GOLOG_CAPTURE_CALLER", "always"},
	} {
		t.Setenv(kv[0], kv[1])
	}
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	if cfg.Endpoint != "https://env.example" || cfg.APIKey != "gl_env_key" || cfg.Service != "env-svc" ||
		cfg.Instance != "env-inst" || cfg.Env != "prod" || cfg.Version != "9.9.9" {
		t.Fatalf("string fields not read: %+v", cfg)
	}
	if cfg.MinLevel != slog.LevelWarn || cfg.BatchMaxRecords != 77 || cfg.BatchMaxBytes != 4242 ||
		cfg.QueueSize != 42 || cfg.FlushInterval != 250*time.Millisecond ||
		cfg.Timeout != 3*time.Second || cfg.MaxRetries != 7 || cfg.MaxRetryAge != 90*time.Second {
		t.Fatalf("numeric fields not read: %+v", cfg)
	}
	if cfg.Compress != CompressNone {
		t.Fatalf("compress = %q", cfg.Compress)
	}
	if *cfg.TraceSampleRatio != 0.25 || *cfg.AlwaysReportErrorSpans || *cfg.Enabled {
		t.Fatalf("pointer fields not read: %+v", cfg)
	}
	if len(cfg.MaskKeys) != 2 || cfg.MaskKeys[1] != "mysecret" {
		t.Fatalf("mask keys = %v", cfg.MaskKeys)
	}
	if cfg.CaptureCaller != CallerAlways {
		t.Fatalf("capture caller = %v", cfg.CaptureCaller)
	}

	t.Setenv("GOLOG_BATCH_MAX_RECORDS", "notanumber")
	if _, err := ConfigFromEnv(); err == nil {
		t.Fatal("expected an error for a malformed integer")
	}
	t.Setenv("GOLOG_BATCH_MAX_RECORDS", "")
	t.Setenv("GOLOG_MIN_LEVEL", "loud")
	if _, err := ConfigFromEnv(); err == nil {
		t.Fatal("expected an error for a malformed level")
	}
}

func TestMaxRetriesExplicitZero(t *testing.T) {
	base := func() Config {
		return Config{Endpoint: "https://x.example", APIKey: "k", Service: "svc"}
	}
	// Omitted MaxRetries keeps the documented default (backward compatible).
	c, err := New(base())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.cfg.MaxRetries != DefaultMaxRetries {
		t.Fatalf("default MaxRetries = %d, want %d", c.cfg.MaxRetries, DefaultMaxRetries)
	}
	_ = c.Close(time.Second)

	// Explicit disable via the dedicated field works even with the zero value.
	cfg := base()
	cfg.DisableRetries = true
	c, err = New(cfg)
	if err != nil {
		t.Fatalf("New DisableRetries: %v", err)
	}
	if c.cfg.MaxRetries != 0 {
		t.Fatalf("DisableRetries MaxRetries = %d, want 0", c.cfg.MaxRetries)
	}
	_ = c.Close(time.Second)

	// GOLOG_MAX_RETRIES=0 is explicit, not "unset".
	t.Setenv("GOLOG_ENDPOINT", "https://x.example")
	t.Setenv("GOLOG_API_KEY", "k")
	t.Setenv("GOLOG_SERVICE", "svc")
	t.Setenv("GOLOG_MAX_RETRIES", "0")
	envCfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	c, err = New(envCfg)
	if err != nil {
		t.Fatalf("New env zero retries: %v", err)
	}
	if c.cfg.MaxRetries != 0 {
		t.Fatalf("GOLOG_MAX_RETRIES=0 gave MaxRetries %d, want 0", c.cfg.MaxRetries)
	}
	_ = c.Close(time.Second)
}

func TestParseLevel(t *testing.T) {
	for in, want := range map[string]slog.Level{
		"debug": slog.LevelDebug, "TRACE": slog.LevelDebug, "info": slog.LevelInfo,
		"warn": slog.LevelWarn, "WARNING": slog.LevelWarn, "error": slog.LevelError,
		"fatal": slog.LevelError + 4, "-4": slog.Level(-4), "8": slog.Level(8),
	} {
		got, err := ParseLevel(in)
		if err != nil || got != want {
			t.Errorf("ParseLevel(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := ParseLevel("nope"); err == nil {
		t.Error("expected an error for an invalid level")
	}
}

func TestNilClientSafety(t *testing.T) {
	if got := (Stats{LastError: "boom"}); got.LastError != "boom" {
		t.Fatalf("unexpected stats %+v", got)
	}
	var nilClient *Client
	if nilClient.Enabled() || nilClient.Service() != "" {
		t.Fatal("nil client getters must be safe")
	}
	if got := nilClient.Stats(); got != (Stats{}) {
		t.Fatalf("nil client stats = %+v", got)
	}
	if err := nilClient.Flush(nil); err != nil {
		t.Fatalf("nil client Flush: %v", err)
	}
	if err := nilClient.Close(time.Second); err != nil {
		t.Fatalf("nil client Close: %v", err)
	}
}
