package migrations

import (
	"regexp"
	"strings"
)

// This file holds the dialect knobs the DDL package needs: PostgreSQL and the
// MySQL family disagree on identifier quoting, index syntax and a few column
// types. Everything here is pure string manipulation; the dialect name may be a
// directory name (NormalizeDialect output) or a raw config value.

// postgresAliases are the dialect names that select DirPostgres.
var postgresAliases = map[string]bool{
	DirPostgres:  true,
	"postgresql": true,
	"pg":         true,
}

// IsPostgres reports whether dialect selects the PostgreSQL dialect. The name is
// case-insensitive and trimmed, and accepts the "postgresql"/"pg" aliases.
func IsPostgres(dialect string) bool {
	return postgresAliases[strings.ToLower(strings.TrimSpace(dialect))]
}

// QuoteIdent quotes ident with the dialect's identifier quotes and doubles an
// embedded quote character: backticks for MySQL/GoldenDB, double quotes for
// PostgreSQL.
func QuoteIdent(dialect, ident string) string {
	if IsPostgres(dialect) {
		return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
	}
	return quoteDDLIdent(ident)
}

// DropTableSQL renders "DROP TABLE IF EXISTS <table>;" for dialect.
//
// MySQL and GoldenDB tables are written bare, exactly as before PostgreSQL
// support was added (table names are generated, lowercase and never keywords, so
// quoting buys nothing and would change the DBA scripts byte for byte).
// PostgreSQL identifiers are double-quoted, because an unquoted identifier is
// folded to lower case and a table created with quotes must be dropped with
// quotes.
func DropTableSQL(dialect, table string) string {
	if IsPostgres(dialect) {
		return "DROP TABLE IF EXISTS " + QuoteIdent(dialect, table) + ";"
	}
	return "DROP TABLE IF EXISTS " + table + ";"
}

// tinyintRe and charRe translate the MySQL type spellings that PostgreSQL does
// not have (or has with different semantics) in column definitions.
var (
	tinyintRe = regexp.MustCompile(`(?i)\bTINYINT\b`)
	charRe    = regexp.MustCompile(`(?i)\bCHAR\s*\(`)
)

// TranslateColumnDefinition translates a MySQL column definition such as
// "TINYINT NOT NULL DEFAULT 0" to the dialect's spelling.
//
// PostgreSQL: TINYINT → SMALLINT (no 1-byte integer), CHAR(n) → VARCHAR(n)
// (CHAR pads with spaces, so DEFAULT ” would be stored as n spaces and break
// both "= ”" and equality). MySQL/GoldenDB definitions are returned unchanged.
func TranslateColumnDefinition(dialect, definition string) string {
	if !IsPostgres(dialect) {
		return definition
	}
	out := tinyintRe.ReplaceAllString(definition, "SMALLINT")
	out = charRe.ReplaceAllString(out, "VARCHAR(")
	return out
}
