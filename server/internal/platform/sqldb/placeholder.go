package sqldb

import (
	"fmt"
	"strconv"
	"strings"
)

// RewritePlaceholders converts the portable "?" placeholders of query into
// PostgreSQL's numbered "$1", "$2", ... form.
//
// The rewrite is lexical: it never touches text inside single-quoted string
// literals (with ” as the escaped quote), double-quoted identifiers (with "" as
// the escaped quote), "--" line comments or "/* */" block comments (which
// PostgreSQL allows to nest). Every other "?" is a placeholder, so statements
// that use PostgreSQL's own "?" operators (jsonb/ejson key existence) are not
// supported — the portable SQL subset does not use them.
//
// A statement that already carries a "$n" reference outside a literal is
// rejected: rewriting it again would silently shift the numbering.
func RewritePlaceholders(query string) (string, error) {
	out, _, err := rewritePlaceholders(query)
	return out, err
}

// rewritePlaceholders is RewritePlaceholders plus the number of placeholders it
// produced (used by tests to assert the numbering).
func rewritePlaceholders(query string) (string, int, error) {
	var b strings.Builder
	b.Grow(len(query) + 8)
	n := 0
	for i := 0; i < len(query); {
		switch c := query[i]; c {
		case '\'':
			end, err := skipQuoted(query, i, '\'')
			if err != nil {
				return "", 0, err
			}
			b.WriteString(query[i:end])
			i = end
		case '"':
			end, err := skipQuoted(query, i, '"')
			if err != nil {
				return "", 0, err
			}
			b.WriteString(query[i:end])
			i = end
		case '-':
			if i+1 < len(query) && query[i+1] == '-' {
				end := strings.IndexByte(query[i:], '\n')
				if end < 0 {
					b.WriteString(query[i:])
					i = len(query)
					continue
				}
				b.WriteString(query[i : i+end])
				i += end
				continue
			}
			b.WriteByte(c)
			i++
		case '/':
			if i+1 < len(query) && query[i+1] == '*' {
				end, err := skipBlockComment(query, i)
				if err != nil {
					return "", 0, err
				}
				b.WriteString(query[i:end])
				i = end
				continue
			}
			b.WriteByte(c)
			i++
		case '?':
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			i++
		case '$':
			return "", 0, fmt.Errorf("sqldb: statement already contains a numbered placeholder near %q: "+
				"write portable \"?\" placeholders instead", snippet(query, i))
		default:
			b.WriteByte(c)
			i++
		}
	}
	return b.String(), n, nil
}

// skipQuoted returns the index just past the quoted run that starts at
// query[start] (quote is '\” or '"'), treating a doubled quote as an escaped
// one.
func skipQuoted(query string, start int, quote byte) (int, error) {
	for i := start + 1; i < len(query); i++ {
		if query[i] != quote {
			continue
		}
		if i+1 < len(query) && query[i+1] == quote {
			i++
			continue
		}
		return i + 1, nil
	}
	return 0, fmt.Errorf("sqldb: unterminated %c quote at byte %d", quote, start)
}

// skipBlockComment returns the index just past the "/* ... */" comment that
// starts at query[start]. PostgreSQL block comments nest.
func skipBlockComment(query string, start int) (int, error) {
	depth := 0
	for i := start; i < len(query); {
		switch {
		case i+1 < len(query) && query[i] == '/' && query[i+1] == '*':
			depth++
			i += 2
		case i+1 < len(query) && query[i] == '*' && query[i+1] == '/':
			depth--
			i += 2
			if depth == 0 {
				return i, nil
			}
		default:
			i++
		}
	}
	return 0, fmt.Errorf("sqldb: unterminated block comment at byte %d", start)
}

// snippet returns a short excerpt of query around i for error messages.
func snippet(query string, i int) string {
	const radius = 12
	from := max(0, i-radius)
	to := min(len(query), i+radius)
	return query[from:to]
}
