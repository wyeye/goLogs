package migrations

import (
	"regexp"
	"strings"
)

// This file parses the DDL scripts shipped in migrations/* into the pieces
// the tests (and, potentially, the DBA-facing tooling) reason about: the tables,
// their columns and their indexes. It is deliberately a small hand-written
// parser for the portable SQL subset goLogs uses (see docs/storage.md §2.1), not
// a general SQL parser.

var (
	// createTableHeadRe matches the head of "CREATE TABLE IF NOT EXISTS t (".
	createTableHeadRe = regexp.MustCompile(`(?is)^\s*CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+(\S+?)\s*\(`)
	// inlineUniqueKeyRe matches MySQL's inline "UNIQUE KEY name (cols)" and
	// "KEY name (cols)" (invalid in PostgreSQL).
	inlineUniqueKeyRe = regexp.MustCompile(`(?i)\b(UNIQUE\s+)?(?:KEY|INDEX)\s+("[^"]+"|` + "`[^`]+`" + `|[A-Za-z0-9_]+)\s*\(([^()]*)\)`)
	// inlinePrimaryKeyRe matches "PRIMARY KEY (cols)" (same syntax everywhere).
	inlinePrimaryKeyRe = regexp.MustCompile(`(?i)\bPRIMARY\s+KEY\s*\(([^()]*)\)`)
	// constraintUniqueRe matches PostgreSQL's inline
	// "CONSTRAINT uk_x UNIQUE (cols)".
	constraintUniqueRe = regexp.MustCompile(`(?i)\bCONSTRAINT\s+("[^"]+"|` + "`[^`]+`" + `|[A-Za-z0-9_]+)\s+UNIQUE\s*\(([^()]*)\)`)
	// createIndexRe matches PostgreSQL's standalone
	// "CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON table (cols)".
	createIndexRe = regexp.MustCompile(`(?is)^\s*CREATE\s+(UNIQUE\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?(\S+?)\s+ON\s+(\S+?)\s*\(`)
	// columnDefKeywords are the leading keywords of a table-body item that is a
	// constraint/index rather than a column definition.
	columnDefKeywords = map[string]bool{
		"primary": true, "unique": true, "key": true, "index": true,
		"constraint": true, "check": true, "foreign": true, "exclude": true,
		"like": true, "partition": true,
	}
)

// unquoteIdent removes the SQL identifier quotes (double quotes or backticks)
// around s.
func unquoteIdent(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '`' && s[len(s)-1] == '`') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

// matchingParen returns the index of the ')' matching the '(' at open, honouring
// quoted strings and identifiers.
func matchingParen(s string, open int) (int, bool) {
	if open >= len(s) || s[open] != '(' {
		return 0, false
	}
	depth := 0
	var quote byte
	for i := open; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			switch {
			case c == '\\' && quote != '`':
				i++
			case c == quote:
				if i+1 < len(s) && s[i+1] == quote {
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			quote = c
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i, true
			}
		}
	}
	return 0, false
}

// splitTopLevel splits s at the given separator byte, ignoring separators inside
// parentheses, quoted strings and quoted identifiers.
func splitTopLevel(s string, sep byte) []string {
	var (
		out   []string
		start int
		depth int
		quote byte
	)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			switch {
			case c == '\\' && quote != '`':
				i++
			case c == quote:
				if i+1 < len(s) && s[i+1] == quote {
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			quote = c
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case sep:
			if depth == 0 {
				out = append(out, s[start:i])
				start = i + 1
			}
		}
	}
	return append(out, s[start:])
}

// leadingIdent returns the identifier at the start of a table-body item, e.g.
// "meta_key" from `meta_key VARCHAR(64) COLLATE "C" NOT NULL`.
func leadingIdent(item string) (string, bool) {
	item = strings.TrimSpace(item)
	if item == "" {
		return "", false
	}
	if item[0] == '"' || item[0] == '`' {
		quote := item[0]
		for i := 1; i < len(item); i++ {
			if item[i] == quote {
				if i+1 < len(item) && item[i+1] == quote {
					i++
					continue
				}
				return item[1:i], true
			}
		}
		return "", false
	}
	end := strings.IndexFunc(item, func(r rune) bool {
		return r == ' ' || r == '\t' || r == '\r' || r == '\n' || r == '\f' || r == '\v' || r == '(' || r == ','
	})
	if end < 0 {
		return item, true
	}
	if end == 0 {
		return "", false
	}
	return item[:end], true
}

// parseColumnList parses "(a, b, c)" contents into lower-cased column names.
func parseColumnList(s string) []string {
	items := splitTopLevel(s, ',')
	out := make([]string, 0, len(items))
	for _, item := range items {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		// An index column may carry trailing modifiers (COLLATE/ASC/DESC/prefix
		// length): keep the identifier only.
		name, ok := leadingIdent(item)
		if !ok {
			continue
		}
		out = append(out, strings.ToLower(unquoteIdent(name)))
	}
	return out
}

// splitCreateTable parses "CREATE TABLE IF NOT EXISTS t (...)" and returns the
// unqualified table name plus the text between the outer parentheses.
func splitCreateTable(stmt string) (table, body string, ok bool) {
	m := createTableHeadRe.FindStringSubmatchIndex(stmt)
	if m == nil {
		return "", "", false
	}
	table = strings.ToLower(unquoteIdent(stmt[m[2]:m[3]]))
	open := m[1] - 1
	closeIdx, ok := matchingParen(stmt, open)
	if !ok {
		return "", "", false
	}
	return table, stmt[open+1 : closeIdx], true
}

// ParseTableColumns returns the column names defined by a CREATE TABLE body, in
// declaration order (lower-cased). Constraint/index items are skipped.
func ParseTableColumns(body string) []string {
	items := splitTopLevel(body, ',')
	out := make([]string, 0, len(items))
	for _, item := range items {
		name, ok := leadingIdent(item)
		if !ok {
			continue
		}
		if columnDefKeywords[strings.ToLower(name)] {
			continue
		}
		out = append(out, strings.ToLower(unquoteIdent(name)))
	}
	return out
}

// ParseIndexes extracts every index declared by the DDL script for dialect, in
// declaration order.
//
// It understands all three spellings the shipped DDL uses:
//
//   - "PRIMARY KEY (cols)" — reported with Name "PRIMARY" and Unique true;
//   - MySQL's inline "UNIQUE KEY uk_x (cols)" / "KEY idx_x (cols)";
//   - PostgreSQL's "CONSTRAINT uk_x UNIQUE (cols)" and standalone
//     "CREATE [UNIQUE] INDEX [IF NOT EXISTS] idx_x ON t (cols)".
//
// Index names are returned as written (callers comparing MySQL with PostgreSQL
// must compare the indexed columns, because PostgreSQL index names embed the
// table name to stay schema-global).
func ParseIndexes(dialect, ddl string) []Index {
	var out []Index
	for _, stmt := range SplitStatements(ddl) {
		clean := StripComments(stmt)
		if clean == "" {
			continue
		}
		if table, body, ok := splitCreateTable(clean); ok {
			if m := inlinePrimaryKeyRe.FindStringSubmatch(body); m != nil {
				out = append(out, Index{Table: table, Name: "PRIMARY", Columns: parseColumnList(m[1]), Unique: true})
			}
			for _, m := range inlineUniqueKeyRe.FindAllStringSubmatch(body, -1) {
				out = append(out, Index{
					Table:   table,
					Name:    unquoteIdent(m[2]),
					Columns: parseColumnList(m[3]),
					Unique:  strings.TrimSpace(m[1]) != "",
				})
			}
			for _, m := range constraintUniqueRe.FindAllStringSubmatch(body, -1) {
				out = append(out, Index{
					Table:   table,
					Name:    unquoteIdent(m[1]),
					Columns: parseColumnList(m[2]),
					Unique:  true,
				})
			}
			continue
		}
		m := createIndexRe.FindStringSubmatchIndex(clean)
		if m == nil {
			continue
		}
		open := m[1] - 1
		closeIdx, ok := matchingParen(clean, open)
		if !ok {
			continue
		}
		// The UNIQUE group does not participate in the match for a plain index,
		// in which case FindStringSubmatchIndex reports -1.
		unique := false
		if m[2] >= 0 {
			unique = strings.TrimSpace(clean[m[2]:m[3]]) != ""
		}
		out = append(out, Index{
			Table:   strings.ToLower(unquoteIdent(clean[m[6]:m[7]])),
			Name:    unquoteIdent(clean[m[4]:m[5]]),
			Columns: parseColumnList(clean[open+1 : closeIdx]),
			Unique:  unique,
		})
	}
	return out
}
