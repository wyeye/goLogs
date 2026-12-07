package golog

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

// flushAll flushes c and returns the decoded log and span records.
func flushAll(t *testing.T, c *Client, fc *fakeCollector) (logs, spans []map[string]any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	for _, r := range fc.requests() {
		switch r.path {
		case logsPath:
			logs = append(logs, r.logs(t)...)
		case spansPath:
			spans = append(spans, r.spans(t)...)
		default:
			t.Errorf("unexpected path %q", r.path)
		}
	}
	return logs, spans
}

func TestTraceparentExtractInject(t *testing.T) {
	const header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	tc, ok := ParseTraceparent(header)
	if !ok {
		t.Fatalf("failed to parse %q", header)
	}
	h := http.Header{}
	Inject(ContextWithTraceContext(context.Background(), tc), h)
	if got := h.Get("traceparent"); got != header {
		t.Fatalf("inject produced %q, want %q", got, header)
	}
	if got := Extract(h); got != tc {
		t.Fatalf("extract produced %+v, want %+v", got, tc)
	}
	// Missing / invalid headers produce the zero context.
	if got := Extract(http.Header{}); got != (TraceContext{}) {
		t.Fatalf("empty header extracted %+v", got)
	}
	h.Set("traceparent", "garbage")
	if got := Extract(h); got != (TraceContext{}) {
		t.Fatalf("invalid header extracted %+v", got)
	}
	// Inject is a no-op without a context.
	h2 := http.Header{}
	Inject(context.Background(), h2)
	if len(h2) != 0 {
		t.Fatalf("inject without trace context wrote %v", h2)
	}
	// A header value must round-trip through the http.Header canonical form.
	if got := FormatTraceparent(tc); got != header {
		t.Fatalf("FormatTraceparent = %q", got)
	}
}

func TestSamplingDeterminism(t *testing.T) {
	for i := 0; i < 200; i++ {
		id := newTraceID()
		a := sampledByRatio(id, 0.5)
		b := sampledByRatio(id, 0.5)
		if a != b {
			t.Fatalf("sampling not deterministic for %s", id)
		}
	}
	if !sampledByRatio(newTraceID(), 1) {
		t.Fatal("ratio 1 must sample")
	}
	if sampledByRatio(newTraceID(), 0) {
		t.Fatal("ratio 0 must not sample")
	}
	// The ratio should be roughly honoured across many ids.
	sampled := 0
	const n = 2000
	for i := 0; i < n; i++ {
		if sampledByRatio(newTraceID(), 0.25) {
			sampled++
		}
	}
	if sampled < n/10 || sampled > n*4/10 {
		t.Fatalf("sampled %d of %d traces at ratio 0.25", sampled, n)
	}
}

func TestSpanParentChild(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)

	rootCtx, root := c.StartSpan(context.Background(), "root", WithKind(KindServer))
	if !root.Sampled() {
		t.Fatal("root span must be sampled with ratio 1")
	}
	childCtx, child := c.StartSpan(rootCtx, "child", WithKind(KindClient))
	if child.TraceID() != root.TraceID() {
		t.Errorf("child trace id %s != root %s", child.TraceID(), root.TraceID())
	}
	if child.ParentSpanID() != root.SpanID() {
		t.Errorf("child parent %s != root span %s", child.ParentSpanID(), root.SpanID())
	}
	if child.TraceID() == "" || len(child.TraceID()) != 32 || len(child.SpanID()) != 16 {
		t.Errorf("bad ids: trace=%s span=%s", child.TraceID(), child.SpanID())
	}
	if tc, ok := TraceContextFromContext(childCtx); !ok || tc.SpanID != child.SpanID() || !tc.Sampled {
		t.Errorf("child context = %+v, %v", tc, ok)
	}
	if !child.Sampled() {
		t.Error("child must inherit the sampling flag")
	}
	child.SetAttr("k", "v")
	child.SetStatus(StatusOK, "")
	child.End()
	root.End()

	_, spans := flushAll(t, c, fc)
	if len(spans) != 2 {
		t.Fatalf("got %d spans, want 2", len(spans))
	}
	byName := map[string]map[string]any{}
	for _, s := range spans {
		byName[s["name"].(string)] = s
	}
	if byName["root"]["kind"] != "SERVER" || byName["child"]["kind"] != "CLIENT" {
		t.Errorf("kinds = %v / %v", byName["root"]["kind"], byName["child"]["kind"])
	}
	if _, ok := byName["root"]["parent_span_id"]; ok {
		t.Error("root span must not have a parent_span_id")
	}
	if byName["child"]["parent_span_id"] != root.SpanID() {
		t.Errorf("child parent = %v", byName["child"]["parent_span_id"])
	}
	if byName["child"]["status"] != "OK" {
		t.Errorf("status = %v", byName["child"]["status"])
	}
	if attrs, ok := byName["child"]["attrs"].(map[string]any); !ok || attrs["k"] != "v" {
		t.Errorf("attrs = %v", byName["child"]["attrs"])
	}
	startUs, ok := byName["child"]["start_us"].(float64)
	if !ok || startUs < 1e15 {
		t.Errorf("start_us = %v", byName["child"]["start_us"])
	}
	if dur, ok := byName["child"]["duration_us"].(float64); !ok || dur < 0 {
		t.Errorf("duration_us = %v", byName["child"]["duration_us"])
	}
}

func TestSpanEndIdempotent(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	_, span := c.StartSpan(context.Background(), "once")
	span.End()
	span.End()
	span.End()
	// End after the span ended must not change the reported record.
	span.SetAttr("late", true)
	_, spans := flushAll(t, c, fc)
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	if attrs, ok := spans[0]["attrs"].(map[string]any); ok {
		if _, has := attrs["late"]; has {
			t.Error("attributes set after End must not be reported")
		}
	}
}

func TestErrorSpansAlwaysReported(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) { cfg.TraceSampleRatio = Float64(0) })

	_, unsampled := c.StartSpan(context.Background(), "happy")
	unsampled.End()

	_, failing := c.StartSpan(context.Background(), "failing")
	if failing.Sampled() {
		t.Fatal("span must not be sampled with ratio 0")
	}
	failing.RecordError(errors.New("kaputt"))
	failing.End()

	logs, spans := flushAll(t, c, fc)
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1 (only the error span)", len(spans))
	}
	s := spans[0]
	if s["name"] != "failing" || s["status"] != "ERROR" {
		t.Errorf("unexpected span: %v", s)
	}
	if s["status_message"] != "kaputt" {
		t.Errorf("status_message = %v", s["status_message"])
	}
	attrs, _ := s["attrs"].(map[string]any)
	if attrs["error.type"] != "*errors.errorString" || attrs["error.message"] != "kaputt" {
		t.Errorf("error attrs = %v", attrs)
	}
	if len(logs) != 0 {
		t.Errorf("unexpected logs: %v", logs)
	}

	// With always_report_error_spans=false the error span is dropped too.
	strict := newTestClient(t, fc, func(cfg *Config) {
		cfg.TraceSampleRatio = Float64(0)
		cfg.AlwaysReportErrorSpans = Bool(false)
	})
	_, s2 := strict.StartSpan(context.Background(), "quiet")
	s2.RecordError(errors.New("nope"))
	s2.End()
	_, spans2 := flushAll(t, strict, fc)
	for _, sp := range spans2 {
		if sp["name"] == "quiet" {
			t.Fatal("unsampled error span must not be reported when disabled")
		}
	}
}

func TestUnsampledLogsCarryTraceIDs(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, func(cfg *Config) { cfg.TraceSampleRatio = Float64(0) })
	ctx, span := c.StartSpan(context.Background(), "unsampled")
	slog.New(c.Handler()).ErrorContext(ctx, "still logged")
	span.End()

	logs, spans := flushAll(t, c, fc)
	if len(logs) != 1 {
		t.Fatalf("got %d logs", len(logs))
	}
	if logs[0]["trace_id"] != span.TraceID() || logs[0]["span_id"] != span.SpanID() {
		t.Errorf("log record lost the trace context: %v", logs[0])
	}
	if len(spans) != 0 {
		t.Errorf("unsampled span was reported: %v", spans)
	}
}

func TestSpanIsReportedSeparatelyFromLogs(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	ctx, span := c.StartSpan(context.Background(), "op")
	slog.New(c.Handler()).InfoContext(ctx, "log line")
	span.End()
	flushAll(t, c, fc)
	reqs := fc.requests()
	if len(reqs) != 2 {
		t.Fatalf("got %d requests, want 2 (one for logs, one for spans)", len(reqs))
	}
	seen := map[string]bool{}
	for _, r := range reqs {
		seen[r.path] = true
		r.batchID(t) // both bodies carry a batch id
	}
	if !seen[logsPath] || !seen[spansPath] {
		t.Fatalf("paths = %v", seen)
	}
}

func TestSpanAttrLimitsAndMasking(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	_, span := c.StartSpan(context.Background(), strings.Repeat("n", 400))
	span.SetAttr("password", "hunter2")
	span.SetAttr("http.status_code", 500)
	for i := 0; i < 100; i++ {
		span.SetAttr(strings.Repeat("k", 70), i) // over-long keys are dropped
	}
	span.SetStatus(StatusError, strings.Repeat("s", 900))
	span.End()

	_, spans := flushAll(t, c, fc)
	if len(spans) != 1 {
		t.Fatalf("got %d spans", len(spans))
	}
	s := spans[0]
	name := s["name"].(string)
	if len(name) > MaxNameBytes || !utf8.ValidString(name) {
		t.Errorf("name not truncated: %d bytes", len(name))
	}
	msg := s["status_message"].(string)
	if len(msg) > MaxStatusMsgBytes {
		t.Errorf("status_message not truncated: %d bytes", len(msg))
	}
	attrs, _ := s["attrs"].(map[string]any)
	if attrs["password"] != MaskedValue {
		t.Errorf("password attr not masked: %v", attrs["password"])
	}
	if attrs["http.status_code"] != float64(500) {
		t.Errorf("status code attr = %v", attrs["http.status_code"])
	}
	if len(attrs) > MaxFieldsKeys {
		t.Errorf("%d attrs, want <= %d", len(attrs), MaxFieldsKeys)
	}
}

func TestStopSpanWithParentFromHeader(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	// Simulate an inbound request that is part of a remote trace.
	tc := TraceContext{
		TraceID: "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:  "00f067aa0ba902b7",
		Sampled: true,
	}
	ctx := ContextWithTraceContext(context.Background(), tc)
	_, span := c.StartSpan(ctx, "inbound")
	span.End()
	_, spans := flushAll(t, c, fc)
	if len(spans) != 1 {
		t.Fatalf("got %d spans", len(spans))
	}
	if spans[0]["trace_id"] != tc.TraceID || spans[0]["parent_span_id"] != tc.SpanID {
		t.Errorf("span did not join the inbound trace: %v", spans[0])
	}
}

func TestDefaultClient(t *testing.T) {
	SetDefault(nil)
	t.Cleanup(func() { SetDefault(nil) })

	ctx, span := StartSpan(context.Background(), "noop")
	if span == nil {
		t.Fatal("StartSpan must never return a nil span")
	}
	if span.TraceID() != "" || span.SpanID() != "" {
		t.Errorf("no-op span has ids: %s/%s", span.TraceID(), span.SpanID())
	}
	span.SetAttr("a", 1)
	span.SetStatus(StatusError, "x")
	span.RecordError(errors.New("ignored"))
	span.End()
	span.End()
	if span.Context() == nil {
		t.Fatal("no-op span Context must not be nil")
	}
	if ctx == nil {
		t.Fatal("StartSpan must return a context")
	}
	if Default() != nil {
		t.Fatal("Default must be nil after SetDefault(nil)")
	}

	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	SetDefault(c)
	if Default() != c {
		t.Fatal("Default did not return the installed client")
	}
	_, s := StartSpan(context.Background(), "default client")
	s.End()
	_, spans := flushAll(t, c, fc)
	if len(spans) != 1 || spans[0]["name"] != "default client" {
		t.Fatalf("spans = %v", spans)
	}

	var nilSpan *Span
	nilSpan.End()
	nilSpan.SetAttr("x", 1)
	nilSpan.SetStatus(StatusOK, "")
	nilSpan.RecordError(errors.New("x"))
	if nilSpan.TraceID() != "" || nilSpan.SpanID() != "" || nilSpan.Name() != "" ||
		nilSpan.Sampled() || nilSpan.ParentSpanID() != "" {
		t.Fatal("nil span getters must return zero values")
	}
	if nilSpan.Context() == nil {
		t.Fatal("nil span Context must not panic")
	}
}

func TestWrapTransportInjectsTraceparent(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)

	var seenHeader string
	downstream := &recordingRoundTripper{}
	transport := WrapTransport(c, downstream)
	req, err := http.NewRequest(http.MethodGet, "http://downstream.test/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	defer resp.Body.Close()
	seenHeader = downstream.lastHeader.Get("traceparent")
	if seenHeader == "" {
		t.Fatal("traceparent was not injected")
	}
	tc, ok := ParseTraceparent(seenHeader)
	if !ok {
		t.Fatalf("injected traceparent %q is invalid", seenHeader)
	}
	if req.Header.Get("traceparent") != "" {
		t.Error("the caller's request must not be mutated")
	}

	_, spans := flushAll(t, c, fc)
	if len(spans) != 1 {
		t.Fatalf("got %d spans", len(spans))
	}
	s := spans[0]
	if s["name"] != "GET downstream.test" || s["kind"] != "CLIENT" {
		t.Errorf("unexpected client span: %v", s)
	}
	if s["trace_id"] != tc.TraceID || s["span_id"] != tc.SpanID {
		t.Errorf("span %v does not match the injected traceparent %v", s, tc)
	}
	attrs, _ := s["attrs"].(map[string]any)
	if attrs["http.status_code"] != float64(204) {
		t.Errorf("status attr = %v", attrs["http.status_code"])
	}
}

// recordingRoundTripper records the last request headers.
type recordingRoundTripper struct {
	lastHeader http.Header
}

func (rt *recordingRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	rt.lastHeader = r.Header.Clone()
	return &http.Response{
		StatusCode: 204,
		Body:       http.NoBody,
		Header:     http.Header{},
		Request:    r,
	}, nil
}

func TestSpanSetName(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	_, span := c.StartSpan(context.Background(), "provisional /orders/12345")
	if span.Name() != "provisional /orders/12345" {
		t.Fatalf("initial name = %q", span.Name())
	}
	span.SetName("GET /orders/{id}")
	if span.Name() != "GET /orders/{id}" {
		t.Fatalf("renamed span reports %q", span.Name())
	}
	span.End()
	// Renaming after End is ignored (the span is already reported).
	span.SetName("too late")
	if span.Name() != "GET /orders/{id}" {
		t.Fatalf("name after End = %q, want the name used for the report", span.Name())
	}

	_, spans := flushAll(t, c, fc)
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	if got := spans[0]["name"]; got != "GET /orders/{id}" {
		t.Fatalf("reported name = %v", got)
	}
}

// TestSpanSetNameIsRaceFree renames the span from another goroutine while it is
// ending: either name may win, but it must not race or panic.
func TestSpanSetNameIsRaceFree(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	for i := 0; i < 50; i++ {
		_, span := c.StartSpan(context.Background(), "initial")
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			span.SetName("renamed")
		}()
		go func() {
			defer wg.Done()
			span.End()
		}()
		wg.Wait()
		if name := span.Name(); name != "initial" && name != "renamed" {
			t.Fatalf("unexpected name %q", name)
		}
	}
}

// W3C Trace Context requires consumers to accept a higher, known-shape version
// and to ignore trailing fields after the flags; version ff stays invalid and
// version 00 remains exactly 55 characters.
func TestParseTraceparentFutureVersionTolerance(t *testing.T) {
	const base = "-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7"
	for _, test := range []struct {
		header string
		want   bool
	}{
		{"00" + base + "-01", true},
		{"01" + base + "-01", true},
		{"0a" + base + "-00", true},
		{"01" + base + "-01-future-field", true},
		{"01" + base + "-01-whatever-the-future-looks-like", true},
		{"00" + base + "-01-extra", false}, // version 00 is fixed length
		{"ff" + base + "-01", false},
		{"FF" + base + "-01", false},
		{"01" + base + "-0G", false},
		{"01" + base, false},
	} {
		tc, ok := ParseTraceparent(test.header)
		if ok != test.want {
			t.Errorf("ParseTraceparent(%q) ok = %v, want %v", test.header, ok, test.want)
			continue
		}
		if !ok {
			continue
		}
		if tc.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" ||
			tc.SpanID != "00f067aa0ba902b7" {
			t.Errorf("ParseTraceparent(%q) = %+v", test.header, tc)
		}
	}
}

// An unsampled inbound trace must keep its trace id and parent link and
// propagate the same flags, so a downstream service does not resample.
func TestUnsampledParentIsPropagatedWithSameTraceAndParent(t *testing.T) {
	fc := newFakeCollector(t)
	c := newTestClient(t, fc, nil)
	const header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
	in := http.Header{}
	in.Set(TraceparentHeader, header)
	parent := Extract(in)
	ctx := ContextWithTraceContext(context.Background(), parent)
	childCtx, span := c.StartSpan(ctx, "server", WithKind(KindServer))
	if span.Sampled() {
		t.Fatal("the child must inherit the unsampled decision")
	}
	if span.TraceID() != parent.TraceID || span.ParentSpanID() != parent.SpanID {
		t.Errorf("child = %s/%s, parent = %s/%s", span.TraceID(), span.ParentSpanID(),
			parent.TraceID, parent.SpanID)
	}
	out := http.Header{}
	Inject(childCtx, out)
	if got := out.Get(TraceparentHeader); got != "00-"+parent.TraceID+"-"+span.SpanID()+"-00" {
		t.Errorf("outbound traceparent = %q", got)
	}
	// An unsampled, successful span is not reported, but logs still carry the
	// trace ids because they are unaffected by trace sampling.
	span.End()
	if _, spans := flushAll(t, c, fc); len(spans) != 0 {
		t.Errorf("unsampled span was reported: %v", spans)
	}
}
