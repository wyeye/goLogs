// Package sqldb is the thin, dialect-aware layer over database/sql used by every
// relational repository (metadata, catalog, retention, chunk manifest, hot
// log/span day tables).
//
// Supported dialects are MySQL 8.0 (development/CI), GoldenDB (production,
// MySQL 8.0.25 compatible and distributed) and PostgreSQL 16+ (portable
// alternative target). MySQL and GoldenDB are separate types so they can diverge
// once the GoldenDB compatibility spike (docs/ddl/goldendb/README.md) has
// validated GoldenDB specific sharding DDL.
//
// Portable SQL subset (docs/storage.md §2.1): no foreign keys, no triggers, no
// stored procedures, no FULLTEXT, no AUTO_INCREMENT, times as BIGINT UTC µs, no
// cross-table JOIN.
//
// Every repository writes its statements with "?" placeholders and asks this
// package for anything a dialect spells differently (identifier quoting, INSERT
// IGNORE, LIMIT/OFFSET, catalog queries). PostgreSQL needs numbered
// placeholders, so the postgres driver wrapper in postgres.go rewrites "?" to
// "$n" before the statement reaches the server; see RewritePlaceholders.
package sqldb

import (
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// InsertMode selects the INSERT variant used by BatchInsert.
type InsertMode int

const (
	// InsertPlain is a plain multi-row "INSERT INTO ..." — duplicate keys fail.
	InsertPlain InsertMode = iota
	// InsertIgnore is "INSERT IGNORE INTO ..." — duplicate keys are skipped, so
	// replayed batches are idempotent (docs/decisions.md D-05).
	InsertIgnore
)

// String implements fmt.Stringer.
func (m InsertMode) String() string {
	switch m {
	case InsertPlain:
		return "insert"
	case InsertIgnore:
		return "insert-ignore"
	default:
		return fmt.Sprintf("InsertMode(%d)", int(m))
	}
}

// Dialect isolates the SQL differences between the supported databases.
// Repositories depend on this interface only; they never build dialect specific
// SQL themselves.
type Dialect interface {
	// Name is the dialect name used in configuration ("mysql", "goldendb",
	// "postgres").
	Name() string
	// QuoteIdent quotes an identifier (backticks for MySQL/GoldenDB, double
	// quotes for PostgreSQL), escaping the quote character by doubling it.
	QuoteIdent(s string) string
	// MaxStatementBytes is the maximum estimated size of one generated
	// statement, comfortably below max_allowed_packet (16 MiB).
	MaxStatementBytes() int
	// MaxPlaceholders is the maximum number of "?" placeholders per statement.
	MaxPlaceholders() int
	// InsertSQL renders a multi-row INSERT with rows x len(cols) placeholders.
	// It returns "" for an empty table/column list or rows <= 0.
	InsertSQL(table string, cols []string, rows int, mode InsertMode) string
	// InsertIgnoreSQL renders the idempotent multi-row INSERT of rows x
	// len(cols) placeholders: "INSERT IGNORE INTO ..." on MySQL/GoldenDB,
	// "INSERT INTO ... ON CONFLICT DO NOTHING" on PostgreSQL. It returns "" for
	// an empty table/column list or rows <= 0.
	InsertIgnoreSQL(table string, cols []string, rows int) string
	// UpsertSQL renders an "INSERT ... ON DUPLICATE KEY UPDATE" (MySQL) or
	// "INSERT ... ON CONFLICT (conflictCols) DO UPDATE SET ..." (PostgreSQL)
	// with rows rows, updating every column that is not in keyCols.
	//
	// keyCols and conflictCols answer different questions and are usually the
	// same slice:
	//   - keyCols are the columns a conflict must NOT overwrite (MySQL has no
	//     conflict target at all: ON DUPLICATE KEY UPDATE fires for any unique
	//     index);
	//   - conflictCols are the columns of the unique constraint PostgreSQL's
	//     ON CONFLICT must name. PostgreSQL cannot infer it, so a caller whose
	//     conflict target is not the primary key passes it explicitly; an empty
	//     conflictCols means "same as keyCols".
	UpsertSQL(table string, cols, keyCols, conflictCols []string, rows int) string
	// LimitOffsetSQL renders the trailing LIMIT/OFFSET clause of a page query
	// together with the arguments it needs, in the order they must be appended
	// to the statement's own arguments. The returned clause starts with a space
	// and is "" when neither a limit nor an offset applies. offset-only pages
	// never force the caller to know that MySQL cannot spell "OFFSET" without a
	// LIMIT.
	LimitOffsetSQL(limit, offset int64) (clause string, args []any)
	// ColumnExistsSQL is a "SELECT COUNT(*)" statement over the current schema
	// that counts the column named ? of the table named ? (parameters in that
	// order).
	ColumnExistsSQL() string
	// IndexExistsSQL is a "SELECT COUNT(*)" statement over the current schema
	// that counts the index named ? of the table named ? (parameters in that
	// order).
	IndexExistsSQL() string
	// ListTablesSQL lists the tables of the current database (MySQL) or schema
	// (PostgreSQL) as one table_name column, in name order.
	ListTablesSQL() string
	// TableSizesSQL lists the tables of the current database/schema with their
	// storage footprint as the columns (table_name, row_estimate, data_bytes,
	// index_bytes), in name order. Row counts and sizes are the engine's
	// statistics (InnoDB information_schema / pg_class), i.e. estimates that may
	// lag behind the data; they are not exact counts.
	TableSizesSQL() string
	// AddIndexSQL renders the DDL that creates the secondary index name over
	// cols of table. Callers check IndexExistsSQL first.
	AddIndexSQL(table, name string, cols []string) string
	// AddColumnSQL renders the DDL that adds column name to table. definition
	// is the column definition as written in the MySQL DDL (e.g.
	// "INT NOT NULL DEFAULT 0"); PostgreSQL translates the type names.
	AddColumnSQL(table, name, definition string) string
	// IsDuplicateKey reports whether err is a duplicate-key/unique-violation.
	IsDuplicateKey(err error) bool
	// IsNoSuchTable reports whether err is "table does not exist".
	IsNoSuchTable(err error) bool
	// IsDeadlockOrLockTimeout reports whether err is retryable (deadlock, lock
	// wait timeout or a PostgreSQL serialization failure).
	IsDeadlockOrLockTimeout(err error) bool
	// IsLockTimeout reports whether err is a lock wait timeout (as opposed to a
	// deadlock, which is safe to retry more often).
	IsLockTimeout(err error) bool
}

// mysqlFamily implements Dialect for the MySQL wire protocol; MySQL and
// GoldenDB embed it and only differ in Name (so far).
type mysqlFamily struct{}

// defaultMaxStatementBytes is 2 MiB, well below GoldenDB/MySQL
// max_allowed_packet = 16 MiB (docs/storage.md §2.1).
const defaultMaxStatementBytes = 2 << 20

// defaultMaxPlaceholders is the MySQL protocol limit for prepared statements.
const defaultMaxPlaceholders = 65535

// mysqlOffsetOnlyLimit is the placeholder limit MySQL requires in front of an
// "OFFSET ?" clause: MySQL cannot express OFFSET without LIMIT.
const mysqlOffsetOnlyLimit = "18446744073709551615"

// MySQL error numbers we care about.
const (
	erDupEntry        = 1062 // ER_DUP_ENTRY
	erNoSuchTable     = 1146 // ER_NO_SUCH_TABLE
	erLockWaitTimeout = 1205 // ER_LOCK_WAIT_TIMEOUT
	erLockDeadlock    = 1213 // ER_LOCK_DEADLOCK
	erDupEntryWithKey = 1586 // ER_DUP_ENTRY_WITH_KEY_NAME
)

// Name implements Dialect.
func (mysqlFamily) Name() string { return "mysql" }

// QuoteIdent implements Dialect.
func (mysqlFamily) QuoteIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}

// MaxStatementBytes implements Dialect.
func (mysqlFamily) MaxStatementBytes() int { return defaultMaxStatementBytes }

// MaxPlaceholders implements Dialect.
func (mysqlFamily) MaxPlaceholders() int { return defaultMaxPlaceholders }

// InsertSQL implements Dialect.
func (d mysqlFamily) InsertSQL(table string, cols []string, rows int, mode InsertMode) string {
	if table == "" || len(cols) == 0 || rows <= 0 {
		return ""
	}
	var b strings.Builder
	if mode == InsertIgnore {
		b.WriteString("INSERT IGNORE INTO ")
	} else {
		b.WriteString("INSERT INTO ")
	}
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
	return b.String()
}

// InsertIgnoreSQL implements Dialect.
func (d mysqlFamily) InsertIgnoreSQL(table string, cols []string, rows int) string {
	return d.InsertSQL(table, cols, rows, InsertIgnore)
}

// UpsertSQL implements Dialect.
func (d mysqlFamily) UpsertSQL(table string, cols, keyCols, _ []string, rows int) string {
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
		assigns = append(assigns, d.QuoteIdent(c)+" = VALUES("+d.QuoteIdent(c)+")")
	}
	if len(assigns) == 0 {
		// Every column belongs to the key: MySQL still wants an assignment, so
		// use a harmless self-assignment of the first column.
		first := cols[0]
		assigns = append(assigns, d.QuoteIdent(first)+" = VALUES("+d.QuoteIdent(first)+")")
	}
	return insert + " ON DUPLICATE KEY UPDATE " + strings.Join(assigns, ", ")
}

// LimitOffsetSQL implements Dialect.
func (mysqlFamily) LimitOffsetSQL(limit, offset int64) (string, []any) {
	switch {
	case limit > 0:
		return " LIMIT ? OFFSET ?", []any{limit, offset}
	case offset > 0:
		// MySQL only accepts OFFSET together with LIMIT.
		return " LIMIT " + mysqlOffsetOnlyLimit + " OFFSET ?", []any{offset}
	default:
		return "", nil
	}
}

// ColumnExistsSQL implements Dialect.
func (mysqlFamily) ColumnExistsSQL() string {
	return `SELECT COUNT(*) FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?`
}

// IndexExistsSQL implements Dialect. STATISTICS holds one row per indexed
// column, so the count is over the distinct index names (0 or 1).
func (mysqlFamily) IndexExistsSQL() string {
	return `SELECT COUNT(DISTINCT INDEX_NAME) FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = ?`
}

// ListTablesSQL implements Dialect.
func (mysqlFamily) ListTablesSQL() string {
	return `SELECT table_name FROM information_schema.tables
WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE' ORDER BY table_name`
}

// TableSizesSQL implements Dialect. COALESCE keeps tables without statistics
// (views of other engines, GoldenDB proxies) at 0 instead of NULL.
func (mysqlFamily) TableSizesSQL() string {
	return `SELECT table_name, COALESCE(table_rows, 0), COALESCE(data_length, 0), COALESCE(index_length, 0)
FROM information_schema.tables
WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE' ORDER BY table_name`
}

// AddIndexSQL implements Dialect.
func (d mysqlFamily) AddIndexSQL(table, name string, cols []string) string {
	quoted := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = d.QuoteIdent(c)
	}
	return "ALTER TABLE " + d.QuoteIdent(table) +
		" ADD INDEX " + d.QuoteIdent(name) + " (" + strings.Join(quoted, ", ") + ")"
}

// AddColumnSQL implements Dialect.
func (d mysqlFamily) AddColumnSQL(table, name, definition string) string {
	return "ALTER TABLE " + d.QuoteIdent(table) +
		" ADD COLUMN " + d.QuoteIdent(name) + " " + definition
}

// IsDuplicateKey implements Dialect.
func (mysqlFamily) IsDuplicateKey(err error) bool {
	n := mysqlErrNumber(err)
	return n == erDupEntry || n == erDupEntryWithKey
}

// IsNoSuchTable implements Dialect.
func (mysqlFamily) IsNoSuchTable(err error) bool {
	return mysqlErrNumber(err) == erNoSuchTable
}

// IsDeadlockOrLockTimeout implements Dialect.
func (mysqlFamily) IsDeadlockOrLockTimeout(err error) bool {
	n := mysqlErrNumber(err)
	return n == erLockDeadlock || n == erLockWaitTimeout
}

// IsLockTimeout implements Dialect.
func (mysqlFamily) IsLockTimeout(err error) bool {
	return mysqlErrNumber(err) == erLockWaitTimeout
}

// MySQL is the MySQL 8.0 dialect (development, CI and tests).
type MySQL struct{ mysqlFamily }

// Name implements Dialect.
func (MySQL) Name() string { return "mysql" }

// GoldenDB is the GoldenDB dialect (production). It is currently identical to
// MySQL; see docs/ddl/goldendb/README.md for what the M0 spike may change.
type GoldenDB struct{ mysqlFamily }

// Name implements Dialect.
func (GoldenDB) Name() string { return "goldendb" }

var (
	_ Dialect = MySQL{}
	_ Dialect = GoldenDB{}
	_ Dialect = Postgres{}
)

// PostgresName is the canonical name of the PostgreSQL dialect.
const PostgresName = "postgres"

// NewDialect resolves a dialect name. An empty name selects MySQL (the
// development/CI default, mirroring migrations.NormalizeDialect). PostgreSQL
// accepts "postgres", "postgresql" and "pg".
func NewDialect(name string) (Dialect, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "mysql":
		return MySQL{}, nil
	case "goldendb":
		return GoldenDB{}, nil
	case PostgresName, "postgresql", "pg":
		return Postgres{}, nil
	default:
		return nil, fmt.Errorf("sqldb: unknown dialect %q (want \"mysql\", \"goldendb\" or \"postgres\")", name)
	}
}

// IsPostgres reports whether d is the PostgreSQL dialect.
func IsPostgres(d Dialect) bool {
	_, ok := d.(Postgres)
	return ok
}

// mysqlErrNumber extracts the MySQL error number from err (0 if not a MySQL
// error). It unwraps, so errors wrapped with %w are recognised.
func mysqlErrNumber(err error) uint16 {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return me.Number
	}
	return 0
}
