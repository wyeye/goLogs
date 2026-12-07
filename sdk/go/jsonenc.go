package golog

import (
	"bytes"
	"encoding/json"
	"math"
	"strconv"
	"time"
	"unicode/utf8"
)

// This file contains the hand-written JSON writer used for request bodies. It
// is deliberately independent from encoding/json for the outer document so
// that field order, omission rules and numeric formatting are fully
// deterministic and match the cross-language conformance vectors
// (sdk/testdata/protocol/serialization.json).

const hexDigits = "0123456789abcdef"

// appendJSONString appends s as a JSON string literal. Invalid UTF-8 is
// replaced by U+FFFD, control characters are escaped and non-ASCII text is
// kept verbatim (JSON allows raw UTF-8).
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' {
				i++
				continue
			}
			dst = append(dst, s[start:i]...)
			switch c {
			case '"':
				dst = append(dst, '\\', '"')
			case '\\':
				dst = append(dst, '\\', '\\')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xF])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, `\ufffd`...)
			i += size
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

// appendJSONFloat appends the shortest representation of f that round-trips.
// Non-finite values have no JSON representation and are sent as strings.
func appendJSONFloat(dst []byte, f float64) []byte {
	if math.IsNaN(f) {
		return append(dst, `"NaN"`...)
	}
	if math.IsInf(f, 1) {
		return append(dst, `"+Inf"`...)
	}
	if math.IsInf(f, -1) {
		return append(dst, `"-Inf"`...)
	}
	return strconv.AppendFloat(dst, f, 'g', -1, 64)
}

// appendScalar appends a canonical scalar (nil, bool, string, int64, uint64,
// float64 or json.Number). Anything else is serialized to a compact JSON
// string, which is the protocol rule for nested values.
func appendScalar(dst []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(dst, "null"...)
	case bool:
		if x {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case string:
		return appendJSONString(dst, x)
	case int64:
		return strconv.AppendInt(dst, x, 10)
	case uint64:
		return strconv.AppendUint(dst, x, 10)
	case float64:
		return appendJSONFloat(dst, x)
	case json.Number:
		if _, err := x.Float64(); err == nil {
			return append(dst, x.String()...)
		}
		return appendJSONString(dst, x.String())
	default:
		return appendJSONString(dst, compactJSON(v))
	}
}

// compactJSON serializes v without spaces or HTML escaping.
func compactJSON(v any) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "unserializable: " + err.Error()
	}
	b := buf.Bytes()
	if n := len(b); n > 0 && b[n-1] == '\n' {
		b = b[:n-1]
	}
	return string(b)
}

// canonicalValue converts an arbitrary attribute value into a canonical
// scalar. Values that are not scalars are returned as compact JSON strings.
func canonicalValue(v any) any {
	switch x := v.(type) {
	case nil, bool, string, int64, uint64, float64, json.Number:
		return v
	case int:
		return int64(x)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case uint:
		return uint64(x)
	case uint8:
		return int64(x)
	case uint16:
		return int64(x)
	case uint32:
		return int64(x)
	case uintptr:
		return uint64(x)
	case float32:
		// Keep the shortest form of the float32 value.
		return json.Number(strconv.FormatFloat(float64(x), 'g', -1, 32))
	case time.Time:
		return x.Format(time.RFC3339Nano)
	case time.Duration:
		return x.String()
	case error:
		return x.Error()
	case []byte:
		return string(x)
	case json.RawMessage:
		return compactJSON(x)
	default:
		return compactJSON(v)
	}
}

// appendKeyValue appends `"key":value` for a field map entry.
func appendKeyValue(dst []byte, key string, v any) []byte {
	dst = appendJSONString(dst, key)
	dst = append(dst, ':')
	return appendFieldValue(dst, v)
}

// appendFieldValue appends a field/attr value: scalars keep their JSON type,
// nested objects/arrays become compact JSON strings, time values become
// RFC3339Nano strings and durations their String() form.
func appendFieldValue(dst []byte, v any) []byte {
	switch x := v.(type) {
	case nil, bool, string, int64, uint64, float64, json.Number:
		return appendScalar(dst, v)
	default:
		return appendScalar(dst, canonicalValue(x))
	}
}
