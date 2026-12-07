package sqldb

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestNewDialect(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in      string
		name    string
		wantErr bool
	}{
		{in: "", name: "mysql"},
		{in: "mysql", name: "mysql"},
		{in: "MySQL", name: "mysql"},
		{in: " goldendb ", name: "goldendb"},
		{in: "GoldenDB", name: "goldendb"},
		{in: "postgres", name: "postgres"},
		{in: "postgresql", name: "postgres"},
		{in: "pg", name: "postgres"},
		{in: "oracle", wantErr: true},
	}
	for _, c := range cases {
		d, err := NewDialect(c.in)
		if c.wantErr {
			require.Error(t, err, "input %q", c.in)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, c.name, d.Name())
	}
}

func TestDialectLimits(t *testing.T) {
	t.Parallel()
	for _, d := range []Dialect{MySQL{}, GoldenDB{}} {
		require.Equal(t, 2<<20, d.MaxStatementBytes())
		require.Equal(t, 65535, d.MaxPlaceholders())
	}
	// PostgreSQL's Bind/Parse parameter count is an Int16 (see
	// Postgres.MaxPlaceholders).
	require.Equal(t, 2<<20, Postgres{}.MaxStatementBytes())
	require.Equal(t, 32767, Postgres{}.MaxPlaceholders())
}

func TestQuoteIdent(t *testing.T) {
	t.Parallel()
	d := MySQL{}
	require.Equal(t, "`log_hot_20250101`", d.QuoteIdent("log_hot_20250101"))
	require.Equal(t, "`a``b`", d.QuoteIdent("a`b"))
	require.Equal(t, "`x;drop table t`", d.QuoteIdent("x;drop table t"))
	require.Equal(t, "``", d.QuoteIdent(""))
}

func TestInsertSQL(t *testing.T) {
	t.Parallel()
	d := MySQL{}
	cols := []string{"id", "ts_us", "message"}

	require.Equal(t,
		"INSERT INTO `log_hot_20250101` (`id`,`ts_us`,`message`) VALUES (?,?,?),(?,?,?),(?,?,?)",
		d.InsertSQL("log_hot_20250101", cols, 3, InsertPlain))
	require.Equal(t,
		"INSERT IGNORE INTO `log_hot_20250101` (`id`,`ts_us`,`message`) VALUES (?,?,?)",
		d.InsertSQL("log_hot_20250101", cols, 1, InsertIgnore))

	// Placeholder count must match rows x columns.
	query := d.InsertSQL("t", cols, 100, InsertPlain)
	require.Equal(t, 100*len(cols), countPlaceholders(query))

	require.Equal(t, "", d.InsertSQL("", cols, 1, InsertPlain))
	require.Equal(t, "", d.InsertSQL("t", nil, 1, InsertPlain))
	require.Equal(t, "", d.InsertSQL("t", cols, 0, InsertPlain))
	require.Equal(t, "", d.InsertSQL("t", cols, -1, InsertPlain))

	// An unknown mode degrades to a plain INSERT instead of panicking.
	require.Contains(t, d.InsertSQL("t", cols, 1, InsertMode(42)), "INSERT INTO")
}

func TestUpsertSQL(t *testing.T) {
	t.Parallel()
	d := MySQL{}
	cols := []string{"service_id", "hour_us", "node_id", "records", "bytes"}
	keys := []string{"service_id", "hour_us", "node_id"}

	require.Equal(t,
		"INSERT INTO `usage_hourly` (`service_id`,`hour_us`,`node_id`,`records`,`bytes`) VALUES (?,?,?,?,?),(?,?,?,?,?) "+
			"ON DUPLICATE KEY UPDATE `records` = VALUES(`records`), `bytes` = VALUES(`bytes`)",
		d.UpsertSQL("usage_hourly", cols, keys, nil, 2))

	// All columns are key columns: MySQL still needs an assignment.
	require.Equal(t,
		"INSERT INTO `t` (`a`,`b`) VALUES (?,?) ON DUPLICATE KEY UPDATE `a` = VALUES(`a`)",
		d.UpsertSQL("t", []string{"a", "b"}, []string{"a", "b"}, nil, 1))

	require.Equal(t, "", d.UpsertSQL("", cols, keys, nil, 1))
	require.Equal(t, "", d.UpsertSQL("t", cols, keys, nil, 0))
}

func TestDialectErrorPredicates(t *testing.T) {
	t.Parallel()
	for _, d := range []Dialect{MySQL{}, GoldenDB{}} {
		dup := &mysql.MySQLError{Number: 1062, Message: "Duplicate entry"}
		noTable := &mysql.MySQLError{Number: 1146, Message: "Table 'x' doesn't exist"}
		deadlock := &mysql.MySQLError{Number: 1213, Message: "Deadlock found"}
		lockWait := &mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded"}
		other := &mysql.MySQLError{Number: 1045, Message: "Access denied"}

		require.True(t, d.IsDuplicateKey(dup))
		require.True(t, d.IsDuplicateKey(fmt.Errorf("insert: %w", dup)))
		require.False(t, d.IsDuplicateKey(other))
		require.False(t, d.IsDuplicateKey(nil))

		require.True(t, d.IsNoSuchTable(noTable))
		require.True(t, d.IsNoSuchTable(&TableMissingError{Table: "t", Err: noTable}))
		require.False(t, d.IsNoSuchTable(dup))

		require.True(t, d.IsDeadlockOrLockTimeout(deadlock))
		require.True(t, d.IsDeadlockOrLockTimeout(fmt.Errorf("tx: %w", lockWait)))
		require.False(t, d.IsDeadlockOrLockTimeout(dup))
		require.False(t, d.IsDeadlockOrLockTimeout(errors.New("boom")))
	}
}

func TestTableMissingError(t *testing.T) {
	t.Parallel()
	cause := &mysql.MySQLError{Number: 1146, Message: "Table 'log_hot_20990101' doesn't exist"}
	err := error(&TableMissingError{Table: "log_hot_20990101", Err: cause})
	require.Contains(t, err.Error(), "log_hot_20990101")
	require.ErrorIs(t, err, cause)

	wrapped := fmt.Errorf("hot indexer: %w", err)
	var missing *TableMissingError
	require.True(t, errors.As(wrapped, &missing))
	require.Equal(t, "log_hot_20990101", missing.Table)
	require.True(t, MySQL{}.IsNoSuchTable(errors.Unwrap(missing)))

	bare := &TableMissingError{Table: "t"}
	require.Nil(t, bare.Unwrap())
	require.Equal(t, `sqldb: table "t" does not exist`, bare.Error())
	var nilErr *TableMissingError
	require.Equal(t, "<nil>", nilErr.Error())
	require.Nil(t, nilErr.Unwrap())
}

func TestValidateTableName(t *testing.T) {
	t.Parallel()
	valid := []string{
		"log_hot_20250101",
		"span_hot_20250101",
		"sys_meta",
		"usage_hourly",
		"a",
		"a1_b2",
		strings.Repeat("a", 64),
	}
	for _, name := range valid {
		require.NoError(t, ValidateTableName(name), "name %q", name)
	}

	invalid := []string{
		"",
		"Log_hot_20250101",
		"log_hot_20250101; DROP TABLE app",
		"log_hot_20250101 --x",
		"log`hot",
		"`log_hot`",
		"log_hot.20250101",
		"log hot",
		"log-hot",
		"log_hot_20250101'",
		"log\"; DROP TABLE app; --",
		" log_hot_20250101",
		"log_hot_20250101 ",
		"ümlaut",
		strings.Repeat("a", 65),
	}
	for _, name := range invalid {
		err := ValidateTableName(name)
		require.Error(t, err, "name %q", name)
		require.ErrorIs(t, err, ErrInvalidIdentifier)
	}
}

func TestValidateColumnName(t *testing.T) {
	t.Parallel()
	require.NoError(t, validateColumnName("error_message"))
	require.ErrorIs(t, validateColumnName("error message"), ErrInvalidIdentifier)
}

// countPlaceholders counts "?" characters outside the quoted identifiers of a
// generated statement.
func countPlaceholders(query string) int {
	n := 0
	for i := 0; i < len(query); i++ {
		if query[i] == '?' {
			n++
		}
	}
	return n
}
