// Package sqldb is the thin, dialect-aware layer over database/sql used by every
// relational repository (metadata, catalog, retention, chunk manifest, hot
// log/span day tables).
//
// Supported dialects are MySQL 8.0 (development/CI) and GoldenDB (production,
// MySQL 8.0.25 compatible and distributed). They are currently behaviourally
// identical, but they are separate types so they can diverge once the GoldenDB
// compatibility spike (docs/ddl/goldendb/README.md) has validated GoldenDB
// specific sharding DDL.
//
// Portable SQL subset (docs/storage.md §2.1): no foreign keys, no triggers, no
// stored procedures, no FULLTEXT, no AUTO_INCREMENT, times as BIGINT UTC µs, no
// cross-table JOIN.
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
	// Name is the dialect name used in configuration ("mysql", "goldendb").
	Name() string
	// QuoteIdent quotes an identifier with backticks, escaping embedded
	// backticks by doubling them.
	QuoteIdent(s string) string
	// MaxStatementBytes is the maximum estimated size of one generated
	// statement, comfortably below max_allowed_packet (16 MiB).
	MaxStatementBytes() int
	// MaxPlaceholders is the maximum number of "?" placeholders per statement.
	MaxPlaceholders() int
	// InsertSQL renders a multi-row INSERT with rows x len(cols) placeholders.
	// It returns "" for an empty table/column list or rows <= 0.
	InsertSQL(table string, cols []string, rows int, mode InsertMode) string
	// UpsertSQL renders an "INSERT ... ON DUPLICATE KEY UPDATE" with rows rows,
	// updating every non-key column from the proposed row.
	UpsertSQL(table string, cols, keyCols []string, rows int) string
	// IsDuplicateKey reports whether err is a duplicate-key/unique-violation.
	IsDuplicateKey(err error) bool
	// IsNoSuchTable reports whether err is "table does not exist".
	IsNoSuchTable(err error) bool
	// IsDeadlockOrLockTimeout reports whether err is retryable (deadlock or
	// lock wait timeout).
	IsDeadlockOrLockTimeout(err error) bool
}

// mysqlFamily implements Dialect for the MySQL wire protocol; MySQL and
// GoldenDB embed it and only differ in Name (so far).
type mysqlFamily struct{}

// defaultMaxStatementBytes is 2 MiB, well below GoldenDB/MySQL
// max_allowed_packet = 16 MiB (docs/storage.md §2.1).
const defaultMaxStatementBytes = 2 << 20

// defaultMaxPlaceholders is the MySQL protocol limit for prepared statements.
const defaultMaxPlaceholders = 65535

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

// UpsertSQL implements Dialect.
func (d mysqlFamily) UpsertSQL(table string, cols, keyCols []string, rows int) string {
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
)

// NewDialect resolves a dialect name. An empty name selects MySQL (the
// development/CI default, mirroring migrations.NormalizeDialect).
func NewDialect(name string) (Dialect, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "mysql":
		return MySQL{}, nil
	case "goldendb":
		return GoldenDB{}, nil
	default:
		return nil, fmt.Errorf("sqldb: unknown dialect %q (want \"mysql\" or \"goldendb\")", name)
	}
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
