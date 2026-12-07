// Package domain (logging) holds the Logging bounded context's domain model.
package domain

import (
	"sort"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// ErrorInfo is the structured error attached to a log record.
type ErrorInfo struct {
	Type    string `json:"type,omitempty"`
	Message string `json:"message,omitempty"`
	Stack   string `json:"stack,omitempty"`
}

// IsZero reports whether no error information is present.
func (e *ErrorInfo) IsZero() bool {
	return e == nil || (e.Type == "" && e.Message == "" && e.Stack == "")
}

// LogRecord is one immutable log fact, as stored in S3 segments (NDJSON, see
// docs/glseg.md §4.1) and in the Redis buffer. JSON field names are part of
// the storage format and must not change.
type LogRecord struct {
	ID       kernel.RecordID `json:"id"`
	TsUS     int64           `json:"ts_us"`   // event time, UTC µs (already corrected by the collector)
	RecvUS   int64           `json:"recv_us"` // receive time, UTC µs
	Level    kernel.Level    `json:"level"`
	Service  string          `json:"service"`
	Instance string          `json:"instance,omitempty"`
	TraceID  kernel.TraceID  `json:"trace_id,omitempty"`
	SpanID   kernel.SpanID   `json:"span_id,omitempty"`
	Logger   string          `json:"logger,omitempty"`
	Thread   string          `json:"thread,omitempty"`
	Caller   string          `json:"caller,omitempty"`
	Msg      string          `json:"msg"`
	Fields   map[string]any  `json:"fields,omitempty"`
	Error    *ErrorInfo      `json:"error,omitempty"`
	Flags    kernel.Flags    `json:"flags,omitempty"`
}

// Less orders records by (TsUS, ID) ascending, the order used inside segments.
func (r *LogRecord) Less(o *LogRecord) bool {
	if r.TsUS != o.TsUS {
		return r.TsUS < o.TsUS
	}
	return r.ID < o.ID
}

// SortRecords sorts recs by (TsUS, ID) ascending.
func SortRecords(recs []LogRecord) {
	sort.Slice(recs, func(i, j int) bool { return recs[i].Less(&recs[j]) })
}
