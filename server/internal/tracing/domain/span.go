// Package domain (tracing) holds the Tracing bounded context's domain model.
package domain

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// SpanKind classifies a span. Numeric values are stored in hot tables.
type SpanKind uint8

const (
	KindInternal SpanKind = 0
	KindServer   SpanKind = 1
	KindClient   SpanKind = 2
	KindProducer SpanKind = 3
	KindConsumer SpanKind = 4
)

var kindNames = [...]string{"INTERNAL", "SERVER", "CLIENT", "PRODUCER", "CONSUMER"}

// String returns the protocol name.
func (k SpanKind) String() string {
	if int(k) < len(kindNames) {
		return kindNames[k]
	}
	return fmt.Sprintf("KIND(%d)", uint8(k))
}

// ParseSpanKind parses a protocol name case-insensitively; empty means INTERNAL.
func ParseSpanKind(s string) (SpanKind, bool) {
	if s == "" {
		return KindInternal, true
	}
	for i, n := range kindNames {
		if strings.EqualFold(s, n) {
			return SpanKind(i), true
		}
	}
	return 0, false
}

// MarshalJSON encodes the kind as its name.
func (k SpanKind) MarshalJSON() ([]byte, error) { return json.Marshal(k.String()) }

// UnmarshalJSON decodes a kind name.
func (k *SpanKind) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, ok := ParseSpanKind(s)
	if !ok {
		return fmt.Errorf("tracing: invalid span kind %q", s)
	}
	*k = v
	return nil
}

// SpanStatus is the outcome of a span. Numeric values are stored in hot tables.
type SpanStatus uint8

const (
	StatusUnset SpanStatus = 0
	StatusOK    SpanStatus = 1
	StatusError SpanStatus = 2
)

var statusNames = [...]string{"UNSET", "OK", "ERROR"}

// String returns the protocol name.
func (s SpanStatus) String() string {
	if int(s) < len(statusNames) {
		return statusNames[s]
	}
	return fmt.Sprintf("STATUS(%d)", uint8(s))
}

// ParseSpanStatus parses a protocol name case-insensitively; empty means UNSET.
func ParseSpanStatus(s string) (SpanStatus, bool) {
	if s == "" {
		return StatusUnset, true
	}
	for i, n := range statusNames {
		if strings.EqualFold(s, n) {
			return SpanStatus(i), true
		}
	}
	return 0, false
}

// MarshalJSON encodes the status as its name.
func (s SpanStatus) MarshalJSON() ([]byte, error) { return json.Marshal(s.String()) }

// UnmarshalJSON decodes a status name.
func (s *SpanStatus) UnmarshalJSON(b []byte) error {
	var str string
	if err := json.Unmarshal(b, &str); err != nil {
		return err
	}
	v, ok := ParseSpanStatus(str)
	if !ok {
		return fmt.Errorf("tracing: invalid span status %q", str)
	}
	*s = v
	return nil
}

// Span is one immutable span fact, as stored in S3 span segments
// (docs/glseg.md §4.2) and in the Redis buffer. (TraceID, SpanID) is unique.
type Span struct {
	TraceID       kernel.TraceID `json:"trace_id"`
	SpanID        kernel.SpanID  `json:"span_id"`
	ParentSpanID  kernel.SpanID  `json:"parent_span_id,omitempty"`
	Service       string         `json:"service"`
	Instance      string         `json:"instance,omitempty"`
	Name          string         `json:"name"`
	Kind          SpanKind       `json:"kind"`
	StartUS       int64          `json:"start_us"`
	DurationUS    int64          `json:"duration_us"`
	Status        SpanStatus     `json:"status"`
	StatusMessage string         `json:"status_message,omitempty"`
	Attrs         map[string]any `json:"attrs,omitempty"`
	RecvUS        int64          `json:"recv_us"`
	Flags         kernel.Flags   `json:"flags,omitempty"`
}

// IsRoot reports whether the span has no parent.
func (s *Span) IsRoot() bool { return s.ParentSpanID == "" }

// Less orders spans by (StartUS, TraceID, SpanID) ascending, the order used inside segments.
func (s *Span) Less(o *Span) bool {
	if s.StartUS != o.StartUS {
		return s.StartUS < o.StartUS
	}
	if s.TraceID != o.TraceID {
		return s.TraceID < o.TraceID
	}
	return s.SpanID < o.SpanID
}

// SortSpans sorts spans by (StartUS, TraceID, SpanID) ascending.
func SortSpans(spans []Span) {
	sort.Slice(spans, func(i, j int) bool { return spans[i].Less(&spans[j]) })
}
