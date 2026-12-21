package golog

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// SpanOption configures a span created by StartSpan.
type SpanOption func(*spanConfig)

type spanConfig struct {
	kind Kind
}

// WithKind sets the span kind (default INTERNAL).
func WithKind(k Kind) SpanOption {
	return func(c *spanConfig) { c.kind = k }
}

// Span is an in-flight operation of a trace. All methods are safe on a nil
// receiver and on a no-op span, and are safe for concurrent use.
type Span struct {
	c         *Client
	parentCtx context.Context

	traceID      string
	spanID       string
	parentSpanID string
	tracestate   string
	name         string
	kind         Kind
	sampled      bool
	startUs      int64
	startMono    time.Time

	mu            sync.Mutex
	attrs         []field
	status        Status
	statusMessage string
	ended         bool
}

// noopSpan returns a span that reports nothing.
func noopSpan() *Span {
	return &Span{kind: KindInternal, startMono: time.Now()}
}

func (s *Span) noteInternalError() {
	if s != nil && s.c != nil {
		s.c.noteInternalError()
	}
}

// StartSpan starts a span as a child of the tracing context carried by ctx.
// Without a parent it starts a root span and decides sampling deterministically
// from the new trace id (Config.TraceSampleRatio).
//
// The returned context carries the new span, so log records emitted with it are
// annotated with the trace and span ids.
func (c *Client) StartSpan(ctx context.Context, name string, opts ...SpanOption) (context.Context, *Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg := spanConfig{kind: KindInternal}
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	if cfg.kind == "" {
		cfg.kind = KindInternal
	}
	now := time.Now()
	s := &Span{
		c:         c,
		parentCtx: ctx,
		name:      name,
		kind:      cfg.kind,
		spanID:    newSpanID(),
		startUs:   now.UnixMicro(),
		startMono: now,
		status:    StatusUnset,
	}
	if parent, ok := TraceContextFromContext(ctx); ok {
		s.traceID = parent.TraceID
		s.parentSpanID = parent.SpanID
		s.sampled = parent.Sampled
		s.tracestate = parent.Tracestate
	} else {
		s.traceID = newTraceID()
		s.sampled = sampledByRatio(s.traceID, c.sampleRatio())
	}
	return ContextWithTraceContext(ctx, TraceContext{
		TraceID:    s.traceID,
		SpanID:     s.spanID,
		Sampled:    s.sampled,
		Tracestate: s.tracestate,
	}), s
}

// TraceID returns the 32 character trace id.
func (s *Span) TraceID() string {
	if s == nil {
		return ""
	}
	return s.traceID
}

// SpanID returns the 16 character span id.
func (s *Span) SpanID() string {
	if s == nil {
		return ""
	}
	return s.spanID
}

// ParentSpanID returns the parent span id, or "" for a root span.
func (s *Span) ParentSpanID() string {
	if s == nil {
		return ""
	}
	return s.parentSpanID
}

// Sampled reports whether the span is recorded.
func (s *Span) Sampled() bool {
	if s == nil {
		return false
	}
	return s.sampled
}

// Name returns the span name. The name may change until the span ends (for
// example once the router resolved the route template).
func (s *Span) Name() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.name
}

// SetName replaces the span name. It is used when a low-cardinality route
// template only becomes known after the handler ran (http.Request.Pattern) and
// is ignored once the span ended.
func (s *Span) SetName(name string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if !s.ended {
		s.name = name
	}
	s.mu.Unlock()
}

// SetAttr records an attribute. Attributes are only reported when the span is.
// Values supplied by the application (String()/MarshalJSON implementations) are
// canonicalised defensively: a panic never reaches the caller.
func (s *Span) SetAttr(key string, value any) {
	if s == nil {
		return
	}
	defer func() {
		if recover() != nil {
			s.noteInternalError()
		}
	}()
	// Canonicalise before taking the lock: user code (String/MarshalJSON) may
	// panic, and a panic while holding the mutex would deadlock the span.
	canonical := canonicalValue(value)
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.attrs = append(s.attrs, field{key: key, val: canonical})
	s.mu.Unlock()
}

// SetStatus sets the span status and optional message.
func (s *Span) SetStatus(status Status, message string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if !s.ended {
		s.status = status
		s.statusMessage = message
	}
	s.mu.Unlock()
}

// RecordError marks the span as failed and records the error type/message.
// A panicking Error() implementation is swallowed.
func (s *Span) RecordError(err error) {
	if s == nil || err == nil {
		return
	}
	defer func() {
		if recover() != nil {
			s.noteInternalError()
		}
	}()
	// Render the error before taking the lock: a panicking Error() must not
	// leave the mutex held.
	errType := fmt.Sprintf("%T", err)
	errMessage := err.Error()
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.status = StatusError
	if s.statusMessage == "" {
		s.statusMessage = errMessage
	}
	s.attrs = append(s.attrs,
		field{key: "error.type", val: errType},
		field{key: "error.message", val: errMessage},
	)
	s.mu.Unlock()
}

// Context returns a context carrying this span, so log records emitted with it
// are annotated with this span's ids.
func (s *Span) Context() context.Context {
	if s == nil {
		return context.Background()
	}
	ctx := s.parentCtx
	if ctx == nil {
		ctx = context.Background()
	}
	return ContextWithTraceContext(ctx, TraceContext{
		TraceID:    s.traceID,
		SpanID:     s.spanID,
		Sampled:    s.sampled,
		Tracestate: s.tracestate,
	})
}

// End finishes the span. It is idempotent: only the first call reports.
// The duration is measured with the monotonic clock. Encoding the span can
// involve application supplied values, so a panic is swallowed instead of
// escaping into the caller.
func (s *Span) End() {
	if s == nil {
		return
	}
	defer func() {
		if recover() != nil {
			s.noteInternalError()
		}
	}()
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	durationUs := time.Since(s.startMono).Microseconds()
	name := s.name
	attrs := s.attrs
	s.attrs = nil // hand the slice off; later SetAttr calls must not alias it
	status := s.status
	statusMessage := s.statusMessage
	s.mu.Unlock()

	c := s.c
	if c == nil {
		return
	}
	report := s.sampled || (status == StatusError && c.reportErrorSpans())
	if !report {
		return
	}
	rec := spanRecord{
		traceID:       s.traceID,
		spanID:        s.spanID,
		parentSpanID:  s.parentSpanID,
		name:          name,
		kind:          s.kind,
		startUs:       s.startUs,
		durationUs:    durationUs,
		status:        status,
		statusMessage: statusMessage,
		attrs:         finalizeFields(attrs, c.cfg.MaskKeys),
	}
	level := slog.LevelInfo
	if status == StatusError {
		level = slog.LevelWarn
	}
	c.submitRecord(entrySpan, level, func(dst []byte) []byte { return encodeSpan(dst, &rec) })
}
