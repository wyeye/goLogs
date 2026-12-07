package golog

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"sync/atomic"
)

// TraceContext is the cross-process tracing context: the W3C traceparent
// fields and the opaque tracestate value (docs/protocol.md §7).
type TraceContext struct {
	// TraceID is a 32 character lowercase hex string, never all zero.
	TraceID string
	// SpanID is a 16 character lowercase hex string, never all zero.
	SpanID string
	// Sampled reports whether spans of this trace are recorded.
	Sampled bool
	// Tracestate is the raw W3C tracestate header value, propagated opaquely
	// (docs/protocol.md §7). It may be empty.
	Tracestate string
}

// IsValid reports whether both ids have the protocol format.
func (tc TraceContext) IsValid() bool {
	return validTraceID(tc.TraceID) && validSpanID(tc.SpanID)
}

// String returns the W3C traceparent form, or "" when the ids are invalid.
func (tc TraceContext) String() string {
	return FormatTraceparent(tc)
}

// Handler names of the tracing headers.
const (
	TraceparentHeader = "traceparent"
	TracestateHeader  = "tracestate"
	TraceIDHeader     = "X-Trace-Id"
)

// ParseTraceparent parses a W3C traceparent header value:
//
//	version(2)-trace-id(32)-parent-id(16)-flags(2)
//
// Only lowercase hex is accepted and neither id may be all zero (matches the
// conformance vectors' invalid list). Version "00" must be exactly 55
// characters; a higher, known-shape version (not "ff") is accepted and any
// trailing fields are ignored, as W3C Trace Context requires of consumers that
// do not understand the version.
func ParseTraceparent(s string) (TraceContext, bool) {
	if len(s) < 55 || s[2] != '-' || s[35] != '-' || s[52] != '-' {
		return TraceContext{}, false
	}
	version, ok := parseLowerHex2(s[0:2])
	if !ok || version == 0xff {
		return TraceContext{}, false
	}
	if version == 0 && len(s) != 55 {
		// Version 00 has no extension point: extra data is invalid.
		return TraceContext{}, false
	}
	traceID := s[3:35]
	spanID := s[36:52]
	if !validTraceID(traceID) || !validSpanID(spanID) {
		return TraceContext{}, false
	}
	flags, ok := parseLowerHex2(s[53:55])
	if !ok {
		return TraceContext{}, false
	}
	return TraceContext{TraceID: traceID, SpanID: spanID, Sampled: flags&1 == 1}, true
}

// FormatTraceparent renders tc as a W3C traceparent header value, or "" when
// the ids are invalid.
func FormatTraceparent(tc TraceContext) string {
	if !tc.IsValid() {
		return ""
	}
	flags := "00"
	if tc.Sampled {
		flags = "01"
	}
	return "00-" + tc.TraceID + "-" + tc.SpanID + "-" + flags
}

func validTraceID(s string) bool {
	if len(s) != 32 || s == "00000000000000000000000000000000" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func validSpanID(s string) bool {
	if len(s) != 16 || s == "0000000000000000" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func parseLowerHex2(s string) (byte, bool) {
	if len(s) != 2 {
		return 0, false
	}
	var v byte
	for i := 0; i < 2; i++ {
		c := s[i]
		var d byte
		switch {
		case c >= '0' && c <= '9':
			d = c - '0'
		case c >= 'a' && c <= 'f':
			d = c - 'a' + 10
		default:
			return 0, false
		}
		v = v<<4 | d
	}
	return v, true
}

type traceContextKey struct{}

// ContextWithTraceContext returns a context carrying tc.
func ContextWithTraceContext(ctx context.Context, tc TraceContext) context.Context {
	return context.WithValue(ctx, traceContextKey{}, tc)
}

// TraceContextFromContext extracts the tracing context previously stored by
// StartSpan, the net/http middleware or ContextWithTraceContext.
func TraceContextFromContext(ctx context.Context) (TraceContext, bool) {
	if ctx == nil {
		return TraceContext{}, false
	}
	tc, ok := ctx.Value(traceContextKey{}).(TraceContext)
	if !ok || !tc.IsValid() {
		return TraceContext{}, false
	}
	return tc, true
}

// Extract reads the W3C traceparent header and carries an existing tracestate
// along opaquely. It returns the zero TraceContext when traceparent is missing
// or invalid.
func Extract(h http.Header) TraceContext {
	if h == nil {
		return TraceContext{}
	}
	tc, ok := ParseTraceparent(h.Get(TraceparentHeader))
	if !ok {
		return TraceContext{}
	}
	tc.Tracestate = h.Get(TracestateHeader)
	return tc
}

// Inject writes the traceparent (and, when present, the tracestate) header for
// the trace carried by ctx. It is a no-op when ctx has no valid tracing context.
func Inject(ctx context.Context, h http.Header) {
	if h == nil {
		return
	}
	tc, ok := TraceContextFromContext(ctx)
	if !ok {
		return
	}
	h.Set(TraceparentHeader, FormatTraceparent(tc))
	if tc.Tracestate != "" {
		h.Set(TracestateHeader, tc.Tracestate)
	} else {
		// A stale tracestate belongs to another trace; sending it with this
		// traceparent would associate the new trace with unrelated state.
		h.Del(TracestateHeader)
	}
}

// newTraceID returns a random, non-zero 128-bit trace id in lowercase hex.
func newTraceID() string { return hexEncode(randomNonZeroID(16)) }

// newSpanID returns a random, non-zero 64-bit span id in lowercase hex.
func newSpanID() string { return hexEncode(randomNonZeroID(8)) }

// sampledByRatio decides root sampling deterministically from the trace id so
// that every service seeing the same trace id makes the same decision.
func sampledByRatio(traceID string, ratio float64) bool {
	if ratio >= 1 {
		return true
	}
	if ratio <= 0 {
		return false
	}
	v, err := strconv.ParseUint(traceID[:16], 16, 64)
	if err != nil {
		return true
	}
	return float64(v)/float64(math.MaxUint64) < ratio
}

// defaultClient is used by the package level StartSpan/slog helpers.
var defaultClient atomic.Pointer[Client]

// SetDefault installs c as the process-wide default client used by the
// package level StartSpan function. Passing nil clears it.
func SetDefault(c *Client) { defaultClient.Store(c) }

// Default returns the process-wide default client, or nil.
func Default() *Client { return defaultClient.Load() }

// StartSpan starts a span using the default client. Without a default client
// it returns ctx unchanged and a no-op span (never nil).
func StartSpan(ctx context.Context, name string, opts ...SpanOption) (context.Context, *Span) {
	c := defaultClient.Load()
	if c == nil {
		return ctx, noopSpan()
	}
	return c.StartSpan(ctx, name, opts...)
}
