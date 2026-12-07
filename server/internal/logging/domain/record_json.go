package domain

import (
	"encoding/json"
	"strconv"

	"github.com/wyeye/goLogs/server/pkg/fastjson"
)

// AppendJSON appends the JSON encoding of r to dst. The result is the same
// JSON document json.Marshal(r) produces (same keys, same omitempty rules,
// sorted `fields` keys, HTML-safe string escaping); it only avoids the
// reflection and per-value allocations of encoding/json on the collector's hot
// path. Anything it does not know how to encode cheaply (e.g. float field
// values or unusual dynamic types) is delegated to json.Marshal for the whole
// record, so the output is always valid and identical in meaning.
func (r *LogRecord) AppendJSON(dst []byte) ([]byte, error) {
	start := len(dst)
	out, ok := r.appendJSONFast(dst)
	if ok {
		return out, nil
	}
	b, err := json.Marshal(r)
	if err != nil {
		return dst[:start], err
	}
	return append(dst[:start], b...), nil
}

func (r *LogRecord) appendJSONFast(dst []byte) ([]byte, bool) {
	dst = append(dst, `{"id":"`...)
	dst = strconv.AppendInt(dst, int64(r.ID), 10)
	dst = append(dst, `","ts_us":`...)
	dst = strconv.AppendInt(dst, r.TsUS, 10)
	dst = append(dst, `,"recv_us":`...)
	dst = strconv.AppendInt(dst, r.RecvUS, 10)
	dst = append(dst, `,"level":`...)
	dst = fastjson.AppendString(dst, r.Level.String())
	dst = append(dst, `,"service":`...)
	dst = fastjson.AppendString(dst, r.Service)
	if r.Instance != "" {
		dst = append(dst, `,"instance":`...)
		dst = fastjson.AppendString(dst, r.Instance)
	}
	if r.TraceID != "" {
		dst = append(dst, `,"trace_id":`...)
		dst = fastjson.AppendString(dst, string(r.TraceID))
	}
	if r.SpanID != "" {
		dst = append(dst, `,"span_id":`...)
		dst = fastjson.AppendString(dst, string(r.SpanID))
	}
	if r.Logger != "" {
		dst = append(dst, `,"logger":`...)
		dst = fastjson.AppendString(dst, r.Logger)
	}
	if r.Thread != "" {
		dst = append(dst, `,"thread":`...)
		dst = fastjson.AppendString(dst, r.Thread)
	}
	if r.Caller != "" {
		dst = append(dst, `,"caller":`...)
		dst = fastjson.AppendString(dst, r.Caller)
	}
	dst = append(dst, `,"msg":`...)
	dst = fastjson.AppendString(dst, r.Msg)
	if len(r.Fields) > 0 {
		dst = append(dst, `,"fields":`...)
		var ok bool
		if dst, ok = fastjson.AppendFlatMap(dst, r.Fields); !ok {
			return dst, false
		}
	}
	if r.Error != nil {
		dst = append(dst, `,"error":{`...)
		n := len(dst)
		if r.Error.Type != "" {
			dst = append(dst, `"type":`...)
			dst = fastjson.AppendString(dst, r.Error.Type)
		}
		if r.Error.Message != "" {
			if len(dst) > n {
				dst = append(dst, ',')
			}
			dst = append(dst, `"message":`...)
			dst = fastjson.AppendString(dst, r.Error.Message)
		}
		if r.Error.Stack != "" {
			if len(dst) > n {
				dst = append(dst, ',')
			}
			dst = append(dst, `"stack":`...)
			dst = fastjson.AppendString(dst, r.Error.Stack)
		}
		dst = append(dst, '}')
	}
	if r.Flags != 0 {
		dst = fastjson.AppendFlags(dst, r.Flags)
	}
	return append(dst, '}'), true
}
