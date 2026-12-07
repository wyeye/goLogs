package domain

import (
	"strconv"

	"github.com/wyeye/goLogs/server/pkg/fastjson"
)

// decodeLogItem decodes one raw `logs[]` entry into a LogItem.
//
// It has a hand-written fast path for the overwhelmingly common record shape
// (flat object, known lowercase keys, scalar `fields` values) and falls back to
// decodeItem (encoding/json with UseNumber) for everything else. The fast path
// only accepts input whose decoded result is provably identical to the
// reference decoder; on any doubt (unknown key, duplicate key, nested value,
// null, surrogate escape, invalid UTF-8, malformed JSON, ...) it returns
// ok=false and the caller decodes with the reference path, so malformed input
// keeps producing exactly the same errors.
func decodeLogItem(raw []byte, it *LogItem) error {
	if fastDecodeLogItem(raw, it) {
		return nil
	}
	*it = LogItem{}
	return decodeItem(raw, it)
}

const (
	seenTs = 1 << iota
	seenLevel
	seenMsg
	seenTrace
	seenSpan
	seenLogger
	seenThread
	seenCaller
	seenFields
	seenError
)

func fastDecodeLogItem(raw []byte, it *LogItem) bool {
	s := fastjson.Scanner{B: raw}
	if !s.Expect('{') {
		return false
	}
	var seen int
	s.SkipWS()
	if s.I < len(s.B) && s.B[s.I] == '}' {
		s.I++
		return s.End()
	}
	for {
		key, ok := s.Str()
		if !ok || !s.Expect(':') {
			return false
		}
		var bit int
		switch key {
		case "ts_us":
			bit = seenTs
		case "level":
			bit = seenLevel
		case "msg":
			bit = seenMsg
		case "trace_id":
			bit = seenTrace
		case "span_id":
			bit = seenSpan
		case "logger":
			bit = seenLogger
		case "thread":
			bit = seenThread
		case "caller":
			bit = seenCaller
		case "fields":
			bit = seenFields
		case "error":
			bit = seenError
		default:
			return false // unknown key (may match a known one case-insensitively)
		}
		if seen&bit != 0 {
			return false
		}
		seen |= bit

		switch bit {
		case seenTs:
			tok, ok := s.Number()
			if !ok {
				return false
			}
			v, err := strconv.ParseInt(tok, 10, 64)
			if err != nil {
				return false
			}
			it.TsUS = &v
		case seenLevel:
			v, ok := s.Str()
			if !ok {
				return false
			}
			it.Level = &v
		case seenMsg:
			v, ok := s.Str()
			if !ok {
				return false
			}
			it.Msg = &v
		case seenTrace:
			if it.TraceID, ok = s.Str(); !ok {
				return false
			}
		case seenSpan:
			if it.SpanID, ok = s.Str(); !ok {
				return false
			}
		case seenLogger:
			if it.Logger, ok = s.Str(); !ok {
				return false
			}
		case seenThread:
			if it.Thread, ok = s.Str(); !ok {
				return false
			}
		case seenCaller:
			if it.Caller, ok = s.Str(); !ok {
				return false
			}
		case seenFields:
			m, ok := s.FlatObject(true)
			if !ok {
				return false
			}
			it.Fields = m
		case seenError:
			e, ok := errorItem(&s)
			if !ok {
				return false
			}
			it.Error = e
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

func errorItem(s *fastjson.Scanner) (*ErrorItem, bool) {
	if !s.Expect('{') {
		return nil, false
	}
	e := &ErrorItem{}
	s.SkipWS()
	if s.I < len(s.B) && s.B[s.I] == '}' {
		s.I++
		return e, true
	}
	var seen int
	for {
		k, ok := s.Str()
		if !ok || !s.Expect(':') {
			return nil, false
		}
		var dst *string
		var bit int
		switch k {
		case "type":
			dst, bit = &e.Type, 1
		case "message":
			dst, bit = &e.Message, 2
		case "stack":
			dst, bit = &e.Stack, 4
		default:
			return nil, false
		}
		if seen&bit != 0 {
			return nil, false
		}
		seen |= bit
		if *dst, ok = s.Str(); !ok {
			return nil, false
		}
		s.SkipWS()
		if s.I >= len(s.B) {
			return nil, false
		}
		switch s.B[s.I] {
		case ',':
			s.I++
		case '}':
			s.I++
			return e, true
		default:
			return nil, false
		}
	}
}
