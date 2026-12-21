package golog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// flushLogs flushes c and returns all decoded log records the collector saw.
func flushLogs(t *testing.T, c *Client, fc *fakeCollector) []map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	var out []map[string]any
	for _, r := range fc.requests() {
		if r.path == logsPath {
			out = append(out, r.logs(t)...)
		}
	}
	return out
}

func fieldsOf(t *testing.T, rec map[string]any) map[string]any {
	t.Helper()
	f, ok := rec["fields"].(map[string]any)
	if !ok {
		return nil
	}
	return f
}

func TestHandlerAttrMapping(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	when := time.Date(2024, 12, 31, 23, 59, 59, 123456789, time.UTC)

	logger := slog.New(c.Handler()).
		With("svc_attr", "pre").
		WithGroup("grp").
		With("g1", 1)
	logger.Info("hello",
		"i", 42,
		"f", 1.5,
		"b", true,
		"s", "text",
		"dur", 3*time.Second,
		"when", when,
		"nested", map[string]any{"a": 1, "b": []any{1, "x"}},
		"n", nil,
	)

	recs := flushLogs(t, c, fc)
	if len(recs) != 1 {
		t.Fatalf("got %d records, want 1: %v", len(recs), recs)
	}
	rec := recs[0]
	if rec["level"] != "INFO" || rec["msg"] != "hello" {
		t.Fatalf("unexpected record: %v", rec)
	}
	fields := fieldsOf(t, rec)
	for k, want := range map[string]any{
		"svc_attr": "pre", // with-attr stays at the root
		"grp.g1":   float64(1),
		"grp.i":    float64(42),
		"grp.f":    1.5,
		"grp.b":    true,
		"grp.s":    "text",
		"grp.dur":  "3s",
		"grp.when": when.Format(time.RFC3339Nano),
		"grp.n":    nil,
	} {
		got, ok := fields[k]
		if !ok {
			t.Errorf("missing field %q in %v", k, fields)
			continue
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("field %q = %#v, want %#v", k, got, want)
		}
	}
	nested, ok := fields["grp.nested"].(string)
	if !ok {
		t.Fatalf("nested map must become a JSON string, got %#v", fields["grp.nested"])
	}
	if nested != `{"a":1,"b":[1,"x"]}` {
		t.Errorf("nested = %q", nested)
	}
	if _, ok := rec["ts_us"]; !ok {
		t.Error("ts_us missing")
	}
}

func TestHandlerGroupsAndPaths(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	logger := slog.New(c.Handler()).WithGroup("a").WithGroup("b")
	logger.Info("deep", slog.Group("c", "d", 1), "e", 2)

	recs := flushLogs(t, c, fc)
	if len(recs) != 1 {
		t.Fatalf("got %d records", len(recs))
	}
	fields := fieldsOf(t, recs[0])
	if fields["a.b.c.d"] != float64(1) {
		t.Errorf("nested group not flattened: %v", fields)
	}
	if fields["a.b.e"] != float64(2) {
		t.Errorf("record attr not prefixed: %v", fields)
	}

	// Inline groups (empty key) do not add a path segment.
	logger.Info("inline", slog.Group("", "x", 1))
	recs = flushLogs(t, c, fc)
	last := recs[len(recs)-1]
	if fieldsOf(t, last)["a.b.x"] != float64(1) {
		t.Errorf("inline group not flattened: %v", fieldsOf(t, last))
	}
}

func TestHandlerErrorAttr(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	logger := slog.New(c.Handler())

	err := errors.New("boom")
	logger.Error("failed", "err", err, "order_id", 10086, "cause", err)
	logger.Warn("warned", "error", err)
	logger.Info("informed", "err", err)

	recs := flushLogs(t, c, fc)
	if len(recs) != 3 {
		t.Fatalf("got %d records", len(recs))
	}
	byMsg := map[string]map[string]any{}
	for _, r := range recs {
		byMsg[r["msg"].(string)] = r
	}
	failed := byMsg["failed"]
	errObj, ok := failed["error"].(map[string]any)
	if !ok {
		t.Fatalf("error object missing: %v", failed)
	}
	if errObj["type"] != "*errors.errorString" || errObj["message"] != "boom" {
		t.Errorf("unexpected error object: %v", errObj)
	}
	stack, _ := errObj["stack"].(string)
	if stack == "" {
		t.Error("ERROR records must carry a stack")
	}
	for _, unwanted := range []string{"log/slog.", "sdk/go.(*handler)", "sdk/go.splitErrorFields", "sdk/go.goroutineStack", "sdk/go.errorField"} {
		if strings.Contains(stack, unwanted) {
			t.Errorf("stack not trimmed of %q:\n%s", unwanted, stack)
		}
	}
	if !strings.Contains(stack, "TestHandlerErrorAttr") {
		t.Errorf("stack does not point at the caller:\n%s", stack)
	}
	fields := fieldsOf(t, failed)
	if _, ok := fields["err"]; ok {
		t.Error("error attr must not also appear in fields")
	}
	if fields["order_id"] != float64(10086) {
		t.Errorf("order_id missing: %v", fields)
	}
	if fields["cause"] != "boom" {
		t.Errorf("error under a non-error key must become a string, got %#v", fields["cause"])
	}

	// WARN carries the error object but no stack (stacks are for ERROR+).
	warnObj, ok := byMsg["warned"]["error"].(map[string]any)
	if !ok {
		t.Fatalf("WARN error object missing: %v", byMsg["warned"])
	}
	if _, hasStack := warnObj["stack"]; hasStack {
		t.Error("WARN must not capture a stack")
	}
	// INFO keeps the error object but never a stack.
	infoObj, ok := byMsg["informed"]["error"].(map[string]any)
	if !ok {
		t.Fatalf("INFO error object missing: %v", byMsg["informed"])
	}
	if infoObj["message"] != "boom" {
		t.Errorf("INFO error message = %#v", infoObj["message"])
	}
	if _, hasStack := infoObj["stack"]; hasStack {
		t.Error("INFO must not capture a stack")
	}
}

func TestHandlerCaller(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	logger := slog.New(c.Handler())
	logger.Info("info")
	logger.Warn("warn")
	logger.Error("error")

	recs := flushLogs(t, c, fc)
	if len(recs) != 3 {
		t.Fatalf("got %d records", len(recs))
	}
	byMsg := map[string]map[string]any{}
	for _, r := range recs {
		byMsg[r["msg"].(string)] = r
	}
	if caller, _ := byMsg["warn"]["caller"].(string); !strings.HasPrefix(caller, "handler_test.go:") {
		t.Errorf("WARN caller = %q", caller)
	}
	if caller, _ := byMsg["error"]["caller"].(string); !strings.HasPrefix(caller, "handler_test.go:") {
		t.Errorf("ERROR caller = %q", caller)
	}
	if _, ok := byMsg["info"]["caller"]; ok {
		t.Error("INFO must not capture a caller by default")
	}

	// CallerAlways / CallerNever.
	always := newTestClient(t, fc, func(cfg *Config) { cfg.CaptureCaller = CallerAlways })
	slog.New(always.Handler()).Info("always")
	recs = flushLogs(t, always, fc)
	if caller, _ := recs[len(recs)-1]["caller"].(string); !strings.HasPrefix(caller, "handler_test.go:") {
		t.Errorf("CallerAlways caller = %q", caller)
	}

	never := newTestClient(t, fc, func(cfg *Config) { cfg.CaptureCaller = CallerNever })
	slog.New(never.Handler()).Error("never")
	recs = flushLogs(t, never, fc)
	if caller, ok := recs[len(recs)-1]["caller"]; ok {
		t.Errorf("CallerNever caller = %q", caller)
	}
}

func TestHandlerMasking(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	logger := slog.New(c.Handler()).WithGroup("db")
	logger.Info("masked",
		"password", "hunter2",
		"Authorization", "Bearer xyz",
		"my_token", "keep",
		"card", "4111111111111111",
		"note", "ok",
	)
	recs := flushLogs(t, c, fc)
	fields := fieldsOf(t, recs[0])
	for _, k := range []string{"db.password", "db.Authorization", "db.card"} {
		if fields[k] != MaskedValue {
			t.Errorf("field %q = %#v, want %q", k, fields[k], MaskedValue)
		}
	}
	for _, k := range []string{"db.my_token", "db.note"} {
		if fields[k] == MaskedValue {
			t.Errorf("field %q must not be masked", k)
		}
	}
}

func TestHandlerFieldLimits(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	logger := slog.New(c.Handler())

	attrs := make([]any, 0, 200)
	for i := 0; i < 100; i++ {
		attrs = append(attrs, fmt.Sprintf("k%d", i), i)
	}
	attrs = append(attrs, strings.Repeat("x", 65), "too long")
	logger.Info("many", attrs...)

	big := append([]any{}, "big", strings.Repeat("y", 20000))
	logger.Info("big field", big...)

	recs := flushLogs(t, c, fc)
	if len(recs) != 2 {
		t.Fatalf("got %d records", len(recs))
	}
	fields := fieldsOf(t, recs[0])
	if len(fields) > MaxFieldsKeys {
		t.Errorf("got %d fields, want <= %d", len(fields), MaxFieldsKeys)
	}
	if _, ok := fields[strings.Repeat("x", 65)]; ok {
		t.Error("over-long key must be dropped")
	}
	// Serialized size stays within the protocol budget.
	buf := appendKeyValue(nil, "x", 1)[:0]
	for k, v := range fields {
		buf = appendKeyValue(buf, k, v)
	}
	if len(buf) > MaxFieldsBytes {
		t.Errorf("fields serialize to %d bytes, want <= %d", len(buf), MaxFieldsBytes)
	}
	bigFields := fieldsOf(t, recs[1])
	if len(bigFields) != 0 {
		t.Errorf("oversized field must be dropped, got %d fields", len(bigFields))
	}
}

func TestHandlerMsgTruncation(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	msg := strings.Repeat("中", 12000) // 36000 bytes
	slog.New(c.Handler()).Info(msg)

	recs := flushLogs(t, c, fc)
	got := recs[0]["msg"].(string)
	if len(got) > MaxMsgBytes {
		t.Fatalf("msg is %d bytes, want <= %d", len(got), MaxMsgBytes)
	}
	if !utf8.ValidString(got) {
		t.Fatal("truncated msg is not valid UTF-8")
	}
	if !strings.HasPrefix(got, "中中") {
		t.Fatal("truncation changed the beginning of the message")
	}
}

func TestHandlerTraceContext(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	logger := slog.New(c.Handler())

	ctx, span := c.StartSpan(context.Background(), "op")
	logger.InfoContext(ctx, "traced")
	logger.InfoContext(context.Background(), "untraced")

	recs := flushLogs(t, c, fc)
	byMsg := map[string]map[string]any{}
	for _, r := range recs {
		byMsg[r["msg"].(string)] = r
	}
	traced := byMsg["traced"]
	if traced["trace_id"] != span.TraceID() || traced["span_id"] != span.SpanID() {
		t.Errorf("trace ids not propagated: %v", traced)
	}
	if _, ok := byMsg["untraced"]["trace_id"]; ok {
		t.Error("record without a trace context must not carry trace_id")
	}
}

func TestHandlerEnabledAndLevelFilter(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) { cfg.MinLevel = slog.LevelWarn })
	h := c.Handler()
	if h.Enabled(context.Background(), slog.LevelInfo) {
		t.Error("INFO must be disabled when MinLevel is WARN")
	}
	if !h.Enabled(context.Background(), slog.LevelWarn) {
		t.Error("WARN must be enabled when MinLevel is WARN")
	}
	logger := slog.New(h)
	logger.Info("dropped by level")
	logger.Warn("kept")
	recs := flushLogs(t, c, fc)
	if len(recs) != 1 || recs[0]["msg"] != "kept" {
		t.Fatalf("unexpected records: %v", recs)
	}

	disabled := newTestClient(t, fc, func(cfg *Config) { cfg.Enabled = Bool(false) })
	if disabled.Handler().Enabled(context.Background(), slog.LevelError) {
		t.Error("a disabled client must disable the handler")
	}
	slog.New(disabled.Handler()).Error("never sent")
	if err := disabled.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if disabled.Stats().Enqueued != 0 {
		t.Errorf("disabled client enqueued %d records", disabled.Stats().Enqueued)
	}
}

func TestHandlerFatalLevel(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	logger := slog.New(c.Handler())
	logger.Log(context.Background(), slog.LevelError+4, "fatal")
	logger.Log(context.Background(), slog.LevelError+10, "very fatal")
	logger.Debug("debug")
	recs := flushLogs(t, c, fc)
	var levels []string
	for _, r := range recs {
		levels = append(levels, r["level"].(string))
	}
	want := []string{"FATAL", "FATAL"}
	if strings.Join(levels, ",") != strings.Join(want, ",") {
		t.Fatalf("levels = %v, want %v", levels, want)
	}
	// An empty message is still present in the body.
	if _, ok := recs[0]["msg"]; !ok {
		t.Error("msg must always be present")
	}
}

func TestHandlerResource(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	slog.New(c.Handler()).Info("x")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	reqs := fc.requests()
	if len(reqs) != 1 {
		t.Fatalf("got %d requests", len(reqs))
	}
	var body struct {
		V        int    `json:"v"`
		BatchID  string `json:"batch_id"`
		Resource struct {
			Service  string `json:"service"`
			Instance string `json:"instance"`
			Version  string `json:"version"`
			Env      string `json:"env"`
			Lang     string `json:"lang"`
			Sdk      string `json:"sdk"`
		} `json:"resource"`
	}
	if err := decodeUseNumber(reqs[0].body, &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.V != 1 {
		t.Errorf("v = %d", body.V)
	}
	if body.Resource.Service != "test-svc" || body.Resource.Instance != "test-instance" ||
		body.Resource.Version != "1.2.3" || body.Resource.Env != "test" ||
		body.Resource.Lang != "go" || body.Resource.Sdk != "golog-go/"+Version {
		t.Errorf("unexpected resource: %+v", body.Resource)
	}
	if body.BatchID != reqs[0].header.Get("X-Golog-Batch-Id") {
		t.Errorf("batch_id %q != header %q", body.BatchID, reqs[0].header.Get("X-Golog-Batch-Id"))
	}
}

func TestHandlerDroppedMarkerOnNextWarn(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	logger := slog.New(c.Handler())
	c.noteDroppedQueue(3)

	logger.Info("info must not consume the marker")
	attrs := make([]any, 0, 160)
	for i := 0; i < 80; i++ {
		attrs = append(attrs, fmt.Sprintf("k%02d", i), i)
	}
	logger.Warn("warn carries marker", attrs...)

	recs := flushLogs(t, c, fc)
	byMsg := map[string]map[string]any{}
	for _, r := range recs {
		byMsg[r["msg"].(string)] = r
	}
	if fields := fieldsOf(t, byMsg["info must not consume the marker"]); fields != nil {
		if _, ok := fields["dropped"]; ok {
			t.Fatalf("INFO consumed the drop marker: %v", fields)
		}
	}
	fields := fieldsOf(t, byMsg["warn carries marker"])
	if got, ok := fields["dropped"]; !ok || got != float64(3) {
		t.Fatalf("WARN fields.dropped = %#v (ok=%v), want 3; fields=%v", got, ok, fields)
	}
	if len(fields) > MaxFieldsKeys {
		t.Fatalf("fields count = %d, want <= %d", len(fields), MaxFieldsKeys)
	}
	// The marker is consumed once.
	logger.Warn("second warn")
	recs = flushLogs(t, c, fc)
	last := recs[len(recs)-1]
	if fields := fieldsOf(t, last); fields != nil {
		if _, ok := fields["dropped"]; ok {
			t.Fatalf("marker attached twice: %v", fields)
		}
	}
}

func TestHandlerDroppedMarkerCoversRejectedAndRetryDrops(t *testing.T) {
	t.Run("rejected", func(t *testing.T) {
		fc := newFakeCollector(t)
		fc.respondWith(func(call int, _ capturedRequest, w http.ResponseWriter) {
			if call == 1 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"accepted":1}`))
		})
		c := newTestClient(t, fc, nil)
		logger := slog.New(c.Handler())
		logger.Info("rejected record")
		waitFor(t, 2*time.Second, "rejected drop", func() bool { return c.Stats().DroppedRejected == 1 })
		logger.Warn("after rejection")
		recs := flushLogs(t, c, fc)
		last := recs[len(recs)-1]
		if got := fieldsOf(t, last)["dropped"]; got != float64(1) {
			t.Fatalf("dropped = %#v, want 1", got)
		}
	})
	t.Run("retry", func(t *testing.T) {
		fc := newFakeCollector(t)
		fc.respondWith(func(_ int, _ capturedRequest, w http.ResponseWriter) {
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		c := newTestClient(t, fc, func(cfg *Config) { cfg.DisableRetries = true })
		logger := slog.New(c.Handler())
		logger.Info("retry dropped record")
		waitFor(t, 2*time.Second, "retry drop", func() bool { return c.Stats().DroppedRetry == 1 })
		logger.Warn("after retry drop")
		recs := flushLogs(t, c, fc)
		last := recs[len(recs)-1]
		if got := fieldsOf(t, last)["dropped"]; got != float64(1) {
			t.Fatalf("dropped = %#v, want 1", got)
		}
	})
}

func TestHandlerRecoverCountsInternalErrors(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	rec := slog.NewRecord(time.Now(), slog.LevelError, "panics", 0)
	rec.AddAttrs(slog.Any("bad", panickyJSON{}))
	if err := c.Handler().Handle(context.Background(), rec); err != nil {
		t.Fatalf("Handle returned %v, want nil", err)
	}
	stats := c.Stats()
	if stats.InternalErrors != 1 {
		t.Fatalf("InternalErrors = %d, want 1", stats.InternalErrors)
	}
	if stats.Enqueued != 0 {
		t.Fatalf("panicking record must not be enqueued: %+v", stats)
	}
}
