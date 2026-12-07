// Package fastjson holds small hand-written JSON scanning helpers for hot paths.
package fastjson

import (
	"encoding/json"
	"strconv"
	"unicode/utf8"
)

// Scanner is a minimal, allocation-light JSON scanner for the flat shapes the
// hot paths deal with. Every method reports ok=false on anything it does not
// handle with certainty (callers then fall back to encoding/json), so it never
// accepts input the reference decoder would reject or decode differently.
type Scanner struct {
	B []byte
	I int
}

func (s *Scanner) SkipWS() {
	for s.I < len(s.B) {
		switch s.B[s.I] {
		case ' ', '\t', '\n', '\r':
			s.I++
		default:
			return
		}
	}
}

// Expect consumes c after optional whitespace.
func (s *Scanner) Expect(c byte) bool {
	s.SkipWS()
	if s.I < len(s.B) && s.B[s.I] == c {
		s.I++
		return true
	}
	return false
}

// Str parses a JSON string starting at the current position (after
// whitespace). Strings with escapes limited to the single-character escapes and
// non-surrogate \uXXXX are unescaped; anything else reports ok=false.
func (s *Scanner) Str() (string, bool) {
	s.SkipWS()
	if s.I >= len(s.B) || s.B[s.I] != '"' {
		return "", false
	}
	start := s.I + 1
	j := start
	hasEsc := false
	for j < len(s.B) {
		c := s.B[j]
		if c == '"' {
			break
		}
		if c < 0x20 {
			return "", false
		}
		if c == '\\' {
			hasEsc = true
			j += 2
			continue
		}
		j++
	}
	if j >= len(s.B) {
		return "", false
	}
	body := s.B[start:j]
	s.I = j + 1
	if !hasEsc {
		if !utf8.Valid(body) {
			return "", false
		}
		return string(body), true
	}
	out, ok := unescapeFast(body)
	return out, ok
}

func hex4(b []byte) (rune, bool) {
	var r rune
	for _, c := range b {
		r <<= 4
		switch {
		case c >= '0' && c <= '9':
			r |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			r |= rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			r |= rune(c-'A') + 10
		default:
			return 0, false
		}
	}
	return r, true
}

func unescapeFast(body []byte) (string, bool) {
	out := make([]byte, 0, len(body))
	for i := 0; i < len(body); {
		c := body[i]
		if c != '\\' {
			// Copy the unescaped run and validate it as UTF-8.
			j := i
			for j < len(body) && body[j] != '\\' {
				j++
			}
			if !utf8.Valid(body[i:j]) {
				return "", false
			}
			out = append(out, body[i:j]...)
			i = j
			continue
		}
		if i+1 >= len(body) {
			return "", false
		}
		switch body[i+1] {
		case '"', '\\', '/':
			out = append(out, body[i+1])
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			if i+6 > len(body) {
				return "", false
			}
			r, ok := hex4(body[i+2 : i+6])
			if !ok || (r >= 0xD800 && r <= 0xDFFF) {
				return "", false // surrogates: leave to the reference decoder
			}
			out = utf8.AppendRune(out, r)
			i += 6
			continue
		default:
			return "", false
		}
		i += 2
	}
	return string(out), true
}

// Number returns the raw token of a JSON number (RFC 8259 grammar) at the
// current position.
func (s *Scanner) Number() (string, bool) {
	s.SkipWS()
	start := s.I
	j := s.I
	if j < len(s.B) && s.B[j] == '-' {
		j++
	}
	if j >= len(s.B) {
		return "", false
	}
	switch {
	case s.B[j] == '0':
		j++
	case s.B[j] >= '1' && s.B[j] <= '9':
		for j < len(s.B) && s.B[j] >= '0' && s.B[j] <= '9' {
			j++
		}
	default:
		return "", false
	}
	if j < len(s.B) && s.B[j] == '.' {
		j++
		d := j
		for j < len(s.B) && s.B[j] >= '0' && s.B[j] <= '9' {
			j++
		}
		if j == d {
			return "", false
		}
	}
	if j < len(s.B) && (s.B[j] == 'e' || s.B[j] == 'E') {
		j++
		if j < len(s.B) && (s.B[j] == '+' || s.B[j] == '-') {
			j++
		}
		d := j
		for j < len(s.B) && s.B[j] >= '0' && s.B[j] <= '9' {
			j++
		}
		if j == d {
			return "", false
		}
	}
	s.I = j
	return string(s.B[start:j]), true
}

func (s *Scanner) Lit(word string) bool {
	if len(s.B)-s.I >= len(word) && string(s.B[s.I:s.I+len(word)]) == word {
		s.I += len(word)
		return true
	}
	return false
}

// End reports whether only whitespace remains.
func (s *Scanner) End() bool {
	s.SkipWS()
	return s.I == len(s.B)
}

// FlatObject parses a flat object of scalar values into the map the reference
// decoder (UseNumber) would produce. An empty object yields an empty non-nil
// map, like encoding/json.
func (s *Scanner) FlatObject(useNumber bool) (map[string]any, bool) {
	if !s.Expect('{') {
		return nil, false
	}
	m := make(map[string]any, 8)
	s.SkipWS()
	if s.I < len(s.B) && s.B[s.I] == '}' {
		s.I++
		return m, true
	}
	for {
		k, ok := s.Str()
		if !ok || !s.Expect(':') {
			return nil, false
		}
		s.SkipWS()
		if s.I >= len(s.B) {
			return nil, false
		}
		var v any
		switch c := s.B[s.I]; {
		case c == '"':
			str, ok := s.Str()
			if !ok {
				return nil, false
			}
			v = str
		case c == '-' || (c >= '0' && c <= '9'):
			tok, ok := s.Number()
			if !ok {
				return nil, false
			}
			if useNumber {
				v = json.Number(tok)
			} else {
				f, err := strconv.ParseFloat(tok, 64)
				if err != nil {
					return nil, false
				}
				v = f
			}
		case c == 't':
			if !s.Lit("true") {
				return nil, false
			}
			v = true
		case c == 'f':
			if !s.Lit("false") {
				return nil, false
			}
			v = false
		case c == 'n':
			if !s.Lit("null") {
				return nil, false
			}
			v = nil
		default:
			return nil, false // nested object/array
		}
		if _, dup := m[k]; dup {
			return nil, false
		}
		m[k] = v
		s.SkipWS()
		if s.I >= len(s.B) {
			return nil, false
		}
		switch s.B[s.I] {
		case ',':
			s.I++
		case '}':
			s.I++
			return m, true
		default:
			return nil, false
		}
	}
}

// DecodeFlatObject decodes b, a flat JSON object of scalar values, into the
// map encoding/json would produce (json.Number values when useNumber, float64
// otherwise). ok=false means "not handled here": the caller must use
// encoding/json, which also yields the reference error for malformed input.
func DecodeFlatObject(b []byte, useNumber bool) (map[string]any, bool) {
	s := Scanner{B: b}
	m, ok := s.FlatObject(useNumber)
	if !ok || !s.End() {
		return nil, false
	}
	return m, true
}

const maxSkipDepth = 64

// SkipValue advances past one complete JSON value, validating it against the
// RFC 8259 grammar (string contents are checked for control characters and
// valid escapes, but not for UTF-8 validity, like encoding/json). It returns
// the start offset of the value. ok=false means malformed or too deeply nested;
// callers fall back to encoding/json for the authoritative error.
func (s *Scanner) SkipValue() (start int, ok bool) {
	s.SkipWS()
	start = s.I
	return start, s.skipValue(0)
}

func (s *Scanner) skipValue(depth int) bool {
	if depth > maxSkipDepth || s.I >= len(s.B) {
		return false
	}
	switch c := s.B[s.I]; {
	case c == '"':
		return s.skipString()
	case c == '{':
		s.I++
		s.SkipWS()
		if s.I < len(s.B) && s.B[s.I] == '}' {
			s.I++
			return true
		}
		for {
			s.SkipWS()
			if s.I >= len(s.B) || s.B[s.I] != '"' || !s.skipString() || !s.Expect(':') {
				return false
			}
			s.SkipWS()
			if !s.skipValue(depth + 1) {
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
				return true
			default:
				return false
			}
		}
	case c == '[':
		s.I++
		s.SkipWS()
		if s.I < len(s.B) && s.B[s.I] == ']' {
			s.I++
			return true
		}
		for {
			s.SkipWS()
			if !s.skipValue(depth + 1) {
				return false
			}
			s.SkipWS()
			if s.I >= len(s.B) {
				return false
			}
			switch s.B[s.I] {
			case ',':
				s.I++
			case ']':
				s.I++
				return true
			default:
				return false
			}
		}
	case c == '-' || (c >= '0' && c <= '9'):
		_, ok := s.Number()
		return ok
	case c == 't':
		return s.Lit("true")
	case c == 'f':
		return s.Lit("false")
	case c == 'n':
		return s.Lit("null")
	}
	return false
}

// skipString advances past a string literal, validating escapes.
func (s *Scanner) skipString() bool {
	j := s.I + 1
	for j < len(s.B) {
		c := s.B[j]
		switch {
		case c == '"':
			s.I = j + 1
			return true
		case c < 0x20:
			return false
		case c == '\\':
			if j+1 >= len(s.B) {
				return false
			}
			switch s.B[j+1] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				j += 2
			case 'u':
				if j+6 > len(s.B) {
					return false
				}
				if _, ok := hex4(s.B[j+2 : j+6]); !ok {
					return false
				}
				j += 6
			default:
				return false
			}
		default:
			j++
		}
	}
	return false
}
