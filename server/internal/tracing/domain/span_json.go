package domain

import (
	"encoding/json"
	"strconv"

	"github.com/wyeye/goLogs/server/pkg/fastjson"
)

// AppendJSON appends the JSON encoding of s to dst: the same document
// json.Marshal(s) produces, without reflection. Unusual attribute value types
// are delegated to json.Marshal for the whole span.
func (s *Span) AppendJSON(dst []byte) ([]byte, error) {
	start := len(dst)
	if out, ok := s.appendJSONFast(dst); ok {
		return out, nil
	}
	b, err := json.Marshal(s)
	if err != nil {
		return dst[:start], err
	}
	return append(dst[:start], b...), nil
}

func (s *Span) appendJSONFast(dst []byte) ([]byte, bool) {
	dst = append(dst, `{"trace_id":`...)
	dst = fastjson.AppendString(dst, string(s.TraceID))
	dst = append(dst, `,"span_id":`...)
	dst = fastjson.AppendString(dst, string(s.SpanID))
	if s.ParentSpanID != "" {
		dst = append(dst, `,"parent_span_id":`...)
		dst = fastjson.AppendString(dst, string(s.ParentSpanID))
	}
	dst = append(dst, `,"service":`...)
	dst = fastjson.AppendString(dst, s.Service)
	if s.Instance != "" {
		dst = append(dst, `,"instance":`...)
		dst = fastjson.AppendString(dst, s.Instance)
	}
	dst = append(dst, `,"name":`...)
	dst = fastjson.AppendString(dst, s.Name)
	dst = append(dst, `,"kind":`...)
	dst = fastjson.AppendString(dst, s.Kind.String())
	dst = append(dst, `,"start_us":`...)
	dst = strconv.AppendInt(dst, s.StartUS, 10)
	dst = append(dst, `,"duration_us":`...)
	dst = strconv.AppendInt(dst, s.DurationUS, 10)
	dst = append(dst, `,"status":`...)
	dst = fastjson.AppendString(dst, s.Status.String())
	if s.StatusMessage != "" {
		dst = append(dst, `,"status_message":`...)
		dst = fastjson.AppendString(dst, s.StatusMessage)
	}
	if len(s.Attrs) > 0 {
		dst = append(dst, `,"attrs":`...)
		var ok bool
		if dst, ok = fastjson.AppendFlatMap(dst, s.Attrs); !ok {
			return dst, false
		}
	}
	dst = append(dst, `,"recv_us":`...)
	dst = strconv.AppendInt(dst, s.RecvUS, 10)
	if s.Flags != 0 {
		dst = fastjson.AppendFlags(dst, s.Flags)
	}
	return append(dst, '}'), true
}
