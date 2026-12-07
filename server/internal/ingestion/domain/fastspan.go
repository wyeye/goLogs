package domain

import (
	"strconv"

	"github.com/wyeye/goLogs/server/pkg/fastjson"
)

// decodeSpanItem is the span counterpart of decodeLogItem: a verified fast path
// for flat, well-formed span records with a fallback to the reference decoder
// for everything else.
func decodeSpanItem(raw []byte, it *SpanItem) error {
	if fastDecodeSpanItem(raw, it) {
		return nil
	}
	*it = SpanItem{}
	return decodeItem(raw, it)
}

func fastDecodeSpanItem(raw []byte, it *SpanItem) bool {
	s := fastjson.Scanner{B: raw}
	if !s.Expect('{') {
		return false
	}
	s.SkipWS()
	if s.I < len(s.B) && s.B[s.I] == '}' {
		s.I++
		return s.End()
	}
	var seen int
	for {
		key, ok := s.Str()
		if !ok || !s.Expect(':') {
			return false
		}
		var bit int
		switch key {
		case "trace_id":
			bit = 1 << 0
		case "span_id":
			bit = 1 << 1
		case "parent_span_id":
			bit = 1 << 2
		case "name":
			bit = 1 << 3
		case "kind":
			bit = 1 << 4
		case "start_us":
			bit = 1 << 5
		case "duration_us":
			bit = 1 << 6
		case "status":
			bit = 1 << 7
		case "status_message":
			bit = 1 << 8
		case "attrs":
			bit = 1 << 9
		default:
			return false
		}
		if seen&bit != 0 {
			return false
		}
		seen |= bit

		switch key {
		case "trace_id":
			it.TraceID, ok = s.Str()
		case "span_id":
			it.SpanID, ok = s.Str()
		case "parent_span_id":
			it.ParentSpanID, ok = s.Str()
		case "status_message":
			it.StatusMessage, ok = s.Str()
		case "name", "kind", "status":
			var v string
			if v, ok = s.Str(); ok {
				switch key {
				case "name":
					it.Name = &v
				case "kind":
					it.Kind = &v
				default:
					it.Status = &v
				}
			}
		case "start_us", "duration_us":
			var tok string
			if tok, ok = s.Number(); ok {
				var v int64
				var err error
				if v, err = strconv.ParseInt(tok, 10, 64); err != nil {
					return false
				}
				if key == "start_us" {
					it.StartUS = &v
				} else {
					it.DurationUS = &v
				}
			}
		case "attrs":
			it.Attrs, ok = s.FlatObject(true)
		}
		if !ok {
			return false
		}

		s.SkipWS()
		if s.I >= len(s.B) {
			return false
		}
		switch s.B[s.I] {
		case ',':
			s.I++
		case '}':
			s.I++
			return s.End()
		default:
			return false
		}
	}
}
