package sqldb

import (
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// defaultMaxPostgresPlaceholders is the signed 16-bit parameter limit of the
// PostgreSQL frontend/backend protocol (see Postgres.MaxPlaceholders).
const defaultMaxPostgresPlaceholders = 32767

// PostgreSQL SQLSTATE codes we care about (Appendix A of the PostgreSQL manual).
const (
	pgUniqueViolation      = "23505"
	pgUndefinedTable       = "42P01"
	pgDeadlockDetected     = "40P01"
	pgLockNotAvailable     = "55P03"
	pgSerializationFailure = "40001"
)

// Postgres is the PostgreSQL dialect (portable alternative to MySQL/GoldenDB).
//
// Repositories keep writing "?" placeholders; the postgres driver wrapper
// (postgres.go) rewrites them to the numbered "$1".."$n" form, so this type only
// has to spell the statements a dialect builds itself.
type Postgres struct{}

// Name implements Dialect.
func (Postgres) Name() string { return PostgresName }

// QuoteIdent implements Dialect.
func (Postgres) QuoteIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// MaxStatementBytes implements Dialect.
func (Postgres) MaxStatementBytes() int { return defaultMaxStatementBytes }

// MaxPlaceholders implements Dialect.
//
// The Bind/Parse messages count parameters in an Int16 field, i.e. the
// documented maximum is 32767. PostgreSQL's own implementation reads the field
// unsigned and accepts 65535, but a statement with exactly 65535 parameters is
// not reliable: under concurrent load the server intermittently rejected the
// bind with "invalid byte sequence for encoding UTF8: 0x00" (SQLSTATE 22021),
// which is why this dialect stays at the protocol's signed 16-bit limit. The
// cost is one extra statement per 32767 placeholders, i.e. ~1927 rows of a
// 17-column day table instead of 3855.
func (Postgres) MaxPlaceholders() int { return defaultMaxPostgresPlaceholders }

// InsertSQL implements Dialect.
func (d Postgres) InsertSQL(table string, cols []string, rows int, mode InsertMode) string {
	if table == "" || len(cols) == 0 || rows <= 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("INSERT INTO ")
	b.WriteString(d.QuoteIdent(table))
	b.WriteString(" (")
	for i, c := range cols {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(d.QuoteIdent(c))
	}
	b.WriteString(") VALUES ")
	tuple := "(" + Placeholders(len(cols)) + ")"
	b.Grow(len(tuple) * rows)
	for i := 0; i < rows; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(tuple)
	}
	if mode == InsertIgnore {
		b.WriteString(" ON CONFLICT DO NOTHING")
	}
	return b.String()
}

// InsertIgnoreSQL implements Dialect.
func (d Postgres) InsertIgnoreSQL(table string, cols []string, rows int) string {
	return d.InsertSQL(table, cols, rows, InsertIgnore)
}

// UpsertSQL implements Dialect. PostgreSQL needs the conflict target spelled
// out, so it uses conflictCols (keyCols when that is empty); a row made only of
// key columns degrades to "DO NOTHING" instead of a no-op self-assignment.
func (d Postgres) UpsertSQL(table string, cols, keyCols, conflictCols []string, rows int) string {
	insert := d.InsertSQL(table, cols, rows, InsertPlain)
	if insert == "" {
		return ""
	}
	keys := make(map[string]struct{}, len(keyCols))
	for _, k := range keyCols {
		keys[k] = struct{}{}
	}
	var assigns []string
	for _, c := range cols {
		if _, ok := keys[c]; ok {
			continue
		}
		assigns = append(assigns, d.QuoteIdent(c)+" = EXCLUDED."+d.QuoteIdent(c))
	}
	if len(conflictCols) == 0 {
		conflictCols = keyCols
	}
	conflict := " ON CONFLICT ("
	quoted := make([]string, len(conflictCols))
	for i, k := range conflictCols {
		quoted[i] = d.QuoteIdent(k)
	}
	conflict += strings.Join(quoted, ", ") + ")"
	if len(assigns) == 0 {
		return insert + conflict + " DO NOTHING"
	}
	return insert + conflict + " DO UPDATE SET " + strings.Join(assigns, ", ")
}

// LimitOffsetSQL implements Dialect. PostgreSQL accepts OFFSET without a LIMIT,
// so a page without a limit needs no placeholder limit.
func (Postgres) LimitOffsetSQL(limit, offset int64) (string, []any) {
	switch {
	case limit > 0:
		return " LIMIT ? OFFSET ?", []any{limit, offset}
	case offset > 0:
		return " OFFSET ?", []any{offset}
	default:
		return "", nil
	}
}

// ColumnExistsSQL implements Dialect.
func (Postgres) ColumnExistsSQL() string {
	return `SELECT COUNT(*) FROM information_schema.columns
WHERE table_schema = current_schema() AND table_name = ? AND column_name = ?`
}

// IndexExistsSQL implements Dialect.
func (Postgres) IndexExistsSQL() string {
	return `SELECT COUNT(*) FROM pg_indexes
WHERE schemaname = current_schema() AND tablename = ? AND indexname = ?`
}

// ListTablesSQL implements Dialect.
func (Postgres) ListTablesSQL() string {
	return `SELECT table_name FROM information_schema.tables
WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' ORDER BY table_name`
}

// TableSizesSQL implements Dialect. pg_table_size includes TOAST and the
// free-space/visibility maps; indexes are reported separately.
func (Postgres) TableSizesSQL() string {
	return `SELECT c.relname::text, GREATEST(c.reltuples, 0)::bigint,
       pg_table_size(c.oid)::bigint, pg_indexes_size(c.oid)::bigint
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = current_schema() AND c.relkind IN ('r', 'p') ORDER BY c.relname`
}

// AddIndexSQL implements Dialect. PostgreSQL has "CREATE INDEX IF NOT EXISTS",
// but the caller has already checked IndexExistsSQL.
func (d Postgres) AddIndexSQL(table, name string, cols []string) string {
	quoted := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = d.QuoteIdent(c)
	}
	return "CREATE INDEX " + d.QuoteIdent(name) + " ON " + d.QuoteIdent(table) +
		" (" + strings.Join(quoted, ", ") + ")"
}

// AddColumnSQL implements Dialect. definition is the MySQL column definition the
// migrations package holds; the MySQL-only type names (TINYINT, DATETIME, ...)
// are translated to their PostgreSQL equivalents.
func (d Postgres) AddColumnSQL(table, name, definition string) string {
	return "ALTER TABLE " + d.QuoteIdent(table) +
		" ADD COLUMN " + d.QuoteIdent(name) + " " + postgresColumnDefinition(definition)
}

// IsDuplicateKey implements Dialect.
func (Postgres) IsDuplicateKey(err error) bool { return pgErrCode(err) == pgUniqueViolation }

// IsNoSuchTable implements Dialect.
func (Postgres) IsNoSuchTable(err error) bool { return pgErrCode(err) == pgUndefinedTable }

// IsDeadlockOrLockTimeout implements Dialect.
func (Postgres) IsDeadlockOrLockTimeout(err error) bool {
	switch pgErrCode(err) {
	case pgDeadlockDetected, pgLockNotAvailable, pgSerializationFailure:
		return true
	}
	return false
}

// IsLockTimeout implements Dialect.
func (Postgres) IsLockTimeout(err error) bool { return pgErrCode(err) == pgLockNotAvailable }

// pgErrCode extracts the SQLSTATE of err ("" when err is not a PostgreSQL
// error). It unwraps, so errors wrapped with %w are recognised.
func pgErrCode(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

// postgresTypeNames maps the MySQL type keywords of the portable DDL subset to
// their PostgreSQL spelling. An empty value drops the keyword (MySQL modifiers
// PostgreSQL does not have).
var postgresTypeNames = map[string]string{
	"tinyint":        "SMALLINT",
	"mediumint":      "INTEGER",
	"int":            "INTEGER",
	"integer":        "INTEGER",
	"smallint":       "SMALLINT",
	"bigint":         "BIGINT",
	"datetime":       "TIMESTAMP",
	"double":         "DOUBLE PRECISION",
	"float":          "REAL",
	"tinyblob":       "BYTEA",
	"blob":           "BYTEA",
	"mediumblob":     "BYTEA",
	"longblob":       "BYTEA",
	"tinytext":       "TEXT",
	"mediumtext":     "TEXT",
	"longtext":       "TEXT",
	"unsigned":       "",
	"auto_increment": "",
	"zerofill":       "",
}

// postgresColumnDefinition translates a MySQL column definition into the
// PostgreSQL spelling of the portable subset, e.g.
// "TINYINT NOT NULL DEFAULT 0" -> "SMALLINT NOT NULL DEFAULT 0". Anything it
// does not know is passed through (PostgreSQL then rejects it, which is the
// honest outcome for a definition outside the portable subset).
func postgresColumnDefinition(def string) string {
	fields := strings.Fields(def)
	out := make([]string, 0, len(fields)+1)
	for i := 0; i < len(fields); i++ {
		token := fields[i]
		word := token
		var suffix string
		if p := strings.IndexByte(token, '('); p > 0 {
			word, suffix = token[:p], token[p:]
		}
		repl, known := postgresTypeNames[strings.ToLower(word)]
		if !known {
			out = append(out, token)
			continue
		}
		if strings.EqualFold(repl, "DOUBLE PRECISION") && i+1 < len(fields) &&
			strings.EqualFold(fields[i+1], "precision") {
			i++
		}
		if repl == "" {
			continue
		}
		out = append(out, repl+suffix)
	}
	return strings.Join(out, " ")
}

// validateSchemaName checks a PostgreSQL schema/search_path value. It accepts
// the identifier shape of ValidateTableName plus a comma-separated search_path
// list of such identifiers.
func validateSchemaName(schema string) error {
	for _, part := range strings.Split(schema, ",") {
		part = strings.TrimSpace(part)
		if err := ValidateTableName(part); err != nil {
			return fmt.Errorf("%w: schema name %q (want a comma separated list of ^[a-z0-9_]{1,64}$)", ErrInvalidIdentifier, schema)
		}
	}
	return nil
}
