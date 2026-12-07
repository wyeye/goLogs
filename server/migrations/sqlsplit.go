package migrations

import "strings"

type scanState int

const (
	stateNormal scanState = iota
	stateLineComment
	stateBlockComment
	stateSingleQuote
	stateDoubleQuote
	stateBacktick
)

// SplitStatements splits a SQL script into statements at ';' that appear
// outside string literals, quoted identifiers and comments. Comments are kept in
// the returned text (except for trailing text after the last statement that
// contains no SQL), and every returned statement is terminated by ";".
//
// The DDL files shipped with goLogs only contain CREATE TABLE / CREATE INDEX
// statements, so this deliberately simple splitter is sufficient; it does handle
// "--", "#" and "/* */" comments plus single-quote, double-quote and backtick
// quoting, which is what makes the naive strings.Split(script, ";") approach
// wrong. Double quoting is what PostgreSQL's COLLATE "C" and quoted identifiers
// need. Nested block comments (allowed by PostgreSQL) and dollar quoting are NOT
// handled — the shipped DDL uses neither.
func SplitStatements(src string) []string {
	var (
		out     []string
		start   int
		state   = stateNormal
		hasCode bool
	)
	for i := 0; i < len(src); {
		c := src[i]
		switch state {
		case stateNormal:
			switch {
			case c == '-' && i+1 < len(src) && src[i+1] == '-':
				state = stateLineComment
				i += 2
			case c == '#':
				state = stateLineComment
				i++
			case c == '/' && i+1 < len(src) && src[i+1] == '*':
				state = stateBlockComment
				i += 2
			case c == '\'':
				state = stateSingleQuote
				hasCode = true
				i++
			case c == '"':
				state = stateDoubleQuote
				hasCode = true
				i++
			case c == '`':
				state = stateBacktick
				hasCode = true
				i++
			case c == ';':
				if hasCode {
					out = append(out, strings.TrimSpace(src[start:i])+";")
				}
				hasCode = false
				i++
				start = i
			case c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f' || c == '\v':
				i++
			default:
				hasCode = true
				i++
			}
		case stateLineComment:
			if c == '\n' {
				state = stateNormal
			}
			i++
		case stateBlockComment:
			if c == '*' && i+1 < len(src) && src[i+1] == '/' {
				state = stateNormal
				i += 2
				continue
			}
			i++
		case stateSingleQuote, stateDoubleQuote, stateBacktick:
			quote := byte('\'')
			switch state {
			case stateDoubleQuote:
				quote = '"'
			case stateBacktick:
				quote = '`'
			}
			switch {
			case c == '\\' && state != stateBacktick && i+1 < len(src):
				i += 2
			case c == quote:
				if i+1 < len(src) && src[i+1] == quote {
					i += 2 // doubled quote is an escaped quote
					continue
				}
				state = stateNormal
				i++
			default:
				i++
			}
		}
	}
	if hasCode {
		out = append(out, strings.TrimSpace(src[start:])+";")
	}
	return out
}

// StripComments removes "--", "#" and "/* */" comments (those outside string
// literals and quoted identifiers) from src and tidies up the resulting blank
// lines. It is used to turn documented DDL into clean, executable SQL.
func StripComments(src string) string {
	var (
		b     strings.Builder
		state = stateNormal
	)
	b.Grow(len(src))
	for i := 0; i < len(src); {
		c := src[i]
		switch state {
		case stateNormal:
			switch {
			case c == '-' && i+1 < len(src) && src[i+1] == '-':
				state = stateLineComment
				i += 2
			case c == '#':
				state = stateLineComment
				i++
			case c == '/' && i+1 < len(src) && src[i+1] == '*':
				state = stateBlockComment
				i += 2
				b.WriteByte(' ')
			case c == '\'':
				state = stateSingleQuote
				b.WriteByte(c)
				i++
			case c == '"':
				state = stateDoubleQuote
				b.WriteByte(c)
				i++
			case c == '`':
				state = stateBacktick
				b.WriteByte(c)
				i++
			default:
				b.WriteByte(c)
				i++
			}
		case stateLineComment:
			if c == '\n' {
				state = stateNormal
				b.WriteByte('\n')
			}
			i++
		case stateBlockComment:
			if c == '*' && i+1 < len(src) && src[i+1] == '/' {
				state = stateNormal
				i += 2
				continue
			}
			i++
		case stateSingleQuote, stateDoubleQuote, stateBacktick:
			quote := byte('\'')
			switch state {
			case stateDoubleQuote:
				quote = '"'
			case stateBacktick:
				quote = '`'
			}
			switch {
			case c == '\\' && state != stateBacktick && i+1 < len(src):
				b.WriteByte(c)
				b.WriteByte(src[i+1])
				i += 2
			case c == quote:
				b.WriteByte(c)
				if i+1 < len(src) && src[i+1] == quote {
					b.WriteByte(quote)
					i += 2
					continue
				}
				state = stateNormal
				i++
			default:
				b.WriteByte(c)
				i++
			}
		}
	}
	return tidyLines(b.String())
}

// tidyLines trims trailing whitespace per line, collapses runs of blank lines to
// one and trims leading/trailing blank lines.
func tidyLines(s string) string {
	lines := strings.Split(s, "\n")
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimRight(line, " \t\r\f\v")
		if line == "" && (len(out) == 0 || out[len(out)-1] == "") {
			continue
		}
		out = append(out, line)
	}
	for len(out) > 0 && out[len(out)-1] == "" {
		out = out[:len(out)-1]
	}
	return strings.Join(out, "\n")
}
