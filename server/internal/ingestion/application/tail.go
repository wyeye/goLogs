package application

import (
	"encoding/json"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// tailRecord is the compact Live Tail payload published per log record
// (docs/architecture.md §3.1.1). The Query API's SSE stream forwards it to the
// browser as is, so the JSON field names are a UI contract.
type tailRecord struct {
	ID       string               `json:"id"`
	TsUS     int64                `json:"ts_us"`
	Level    kernel.Level         `json:"level"`
	Service  string               `json:"service"`
	Instance string               `json:"instance,omitempty"`
	TraceID  kernel.TraceID       `json:"trace_id,omitempty"`
	SpanID   kernel.SpanID        `json:"span_id,omitempty"`
	Msg      string               `json:"msg"`
	Fields   map[string]any       `json:"fields,omitempty"`
	Error    *logdomain.ErrorInfo `json:"error,omitempty"`
}

// marshalTail encodes one record for Live Tail.
func marshalTail(rec *logdomain.LogRecord) ([]byte, error) {
	return json.Marshal(tailRecord{
		ID:       rec.ID.String(),
		TsUS:     rec.TsUS,
		Level:    rec.Level,
		Service:  rec.Service,
		Instance: rec.Instance,
		TraceID:  rec.TraceID,
		SpanID:   rec.SpanID,
		Msg:      rec.Msg,
		Fields:   rec.Fields,
		Error:    rec.Error,
	})
}
