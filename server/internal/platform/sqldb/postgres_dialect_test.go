package sqldb

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestNewDialectPostgres(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"postgres", "postgresql", "pg", "PostgreSQL", " postgres "} {
		d, err := NewDialect(name)
		require.NoError(t, err, "input %q", name)
		require.Equal(t, PostgresName, d.Name())
	}
	_, err := NewDialect("oracle")
	require.Error(t, err)
}

func TestPostgresLimits(t *testing.T) {
	t.Parallel()
	d := Postgres{}
	require.Equal(t, 2<<20, d.MaxStatementBytes())
	require.Equal(t, 32767, d.MaxPlaceholders())
}

func TestPostgresQuoteIdent(t *testing.T) {
	t.Parallel()
	d := Postgres{}
	require.Equal(t, `"log_hot_20250101"`, d.QuoteIdent("log_hot_20250101"))
	require.Equal(t, `"a""b"`, d.QuoteIdent(`a"b`))
	require.Equal(t, `"x;drop table t"`, d.QuoteIdent("x;drop table t"))
	require.Equal(t, `""`, d.QuoteIdent(""))
}

func TestPostgresInsertSQL(t *testing.T) {
	t.Parallel()
	d := Postgres{}
	cols := []string{"id", "ts_us", "message"}

	require.Equal(t,
		`INSERT INTO "log_hot_20250101" ("id","ts_us","message") VALUES (?,?,?),(?,?,?)`,
		d.InsertSQL("log_hot_20250101", cols, 2, InsertPlain))
	require.Equal(t,
		`INSERT INTO "log_hot_20250101" ("id","ts_us","message") VALUES (?,?,?) ON CONFLICT DO NOTHING`,
		d.InsertSQL("log_hot_20250101", cols, 1, InsertIgnore))
	require.Equal(t, d.InsertSQL("t", cols, 1, InsertIgnore), d.InsertIgnoreSQL("t", cols, 1))
	require.Equal(t, 3, countPlaceholders(d.InsertSQL("t", cols, 1, InsertIgnore)))

	require.Equal(t, "", d.InsertIgnoreSQL("", cols, 1))
	require.Equal(t, "", d.InsertIgnoreSQL("t", nil, 1))
	require.Equal(t, "", d.InsertIgnoreSQL("t", cols, 0))
}

func TestPostgresUpsertSQL(t *testing.T) {
	t.Parallel()
	d := Postgres{}
	cols := []string{"service_id", "hour_us", "node_id", "records", "bytes"}
	keys := []string{"service_id", "hour_us", "node_id"}

	require.Equal(t,
		`INSERT INTO "usage_hourly" ("service_id","hour_us","node_id","records","bytes") VALUES (?,?,?,?,?),(?,?,?,?,?) `+
			`ON CONFLICT ("service_id", "hour_us", "node_id") `+
			`DO UPDATE SET "records" = EXCLUDED."records", "bytes" = EXCLUDED."bytes"`,
		d.UpsertSQL("usage_hourly", cols, keys, nil, 2))

	// All columns are key columns: DO NOTHING instead of a no-op assignment.
	require.Equal(t,
		`INSERT INTO "t" ("a","b") VALUES (?,?) ON CONFLICT ("a", "b") DO NOTHING`,
		d.UpsertSQL("t", []string{"a", "b"}, []string{"a", "b"}, nil, 1))

	// A conflict target that is not the preserved column set (retention_policy:
	// keep id/created_us, conflict on (app_id, service)).
	require.Equal(t,
		`INSERT INTO "retention_policy" ("id","app_id","service","hot_days","created_us","updated_us") VALUES (?,?,?,?,?,?) `+
			`ON CONFLICT ("app_id", "service") `+
			`DO UPDATE SET "hot_days" = EXCLUDED."hot_days", "updated_us" = EXCLUDED."updated_us"`,
		d.UpsertSQL("retention_policy",
			[]string{"id", "app_id", "service", "hot_days", "created_us", "updated_us"},
			[]string{"id", "app_id", "service", "created_us"},
			[]string{"app_id", "service"}, 1))

	require.Equal(t, "", d.UpsertSQL("t", cols, keys, nil, 0))
}

func TestLimitOffsetSQL(t *testing.T) {
	t.Parallel()
	cases := []struct {
		dialect Dialect
		limit   int64
		offset  int64
		clause  string
		args    []any
	}{
		{MySQL{}, 10, 20, " LIMIT ? OFFSET ?", []any{int64(10), int64(20)}},
		{MySQL{}, 10, 0, " LIMIT ? OFFSET ?", []any{int64(10), int64(0)}},
		{MySQL{}, 0, 20, " LIMIT 18446744073709551615 OFFSET ?", []any{int64(20)}},
		{MySQL{}, 0, 0, "", nil},
		{GoldenDB{}, 0, 20, " LIMIT 18446744073709551615 OFFSET ?", []any{int64(20)}},
		{Postgres{}, 10, 20, " LIMIT ? OFFSET ?", []any{int64(10), int64(20)}},
		{Postgres{}, 0, 20, " OFFSET ?", []any{int64(20)}},
		{Postgres{}, 0, 0, "", nil},
	}
	for _, c := range cases {
		clause, args := c.dialect.LimitOffsetSQL(c.limit, c.offset)
		require.Equal(t, c.clause, clause, "%s limit=%d offset=%d", c.dialect.Name(), c.limit, c.offset)
		require.Equal(t, c.args, args, "%s limit=%d offset=%d", c.dialect.Name(), c.limit, c.offset)
	}
}

func TestCatalogSQL(t *testing.T) {
	t.Parallel()
	mysql := MySQL{}
	pg := Postgres{}

	require.Contains(t, mysql.ColumnExistsSQL(), "information_schema.COLUMNS")
	require.Contains(t, mysql.ColumnExistsSQL(), "DATABASE()")
	require.Contains(t, mysql.IndexExistsSQL(), "information_schema.STATISTICS")
	require.Contains(t, mysql.ListTablesSQL(), "information_schema.tables")
	require.Contains(t, mysql.ListTablesSQL(), "DATABASE()")

	require.Contains(t, mysql.TableSizesSQL(), "data_length")
	require.Contains(t, mysql.TableSizesSQL(), "DATABASE()")
	require.Contains(t, pg.TableSizesSQL(), "pg_table_size")
	require.Contains(t, pg.TableSizesSQL(), "current_schema()")

	require.Contains(t, pg.ColumnExistsSQL(), "information_schema.columns")
	require.Contains(t, pg.ColumnExistsSQL(), "current_schema()")
	require.Contains(t, pg.IndexExistsSQL(), "pg_indexes")
	require.Contains(t, pg.IndexExistsSQL(), "current_schema()")
	require.Contains(t, pg.ListTablesSQL(), "information_schema.tables")
	require.Contains(t, pg.ListTablesSQL(), "current_schema()")

	for _, d := range []Dialect{mysql, GoldenDB{}, pg} {
		require.Equal(t, 2, countPlaceholders(d.ColumnExistsSQL()), d.Name())
		require.Equal(t, 2, countPlaceholders(d.IndexExistsSQL()), d.Name())
		require.Equal(t, 0, countPlaceholders(d.ListTablesSQL()), d.Name())
		require.Equal(t, 0, countPlaceholders(d.TableSizesSQL()), d.Name())
	}
}

func TestAddDDLSQL(t *testing.T) {
	t.Parallel()
	cols := []string{"state", "updated_us"}

	require.Equal(t,
		"ALTER TABLE `chunk_manifest` ADD INDEX `idx_state_updated` (`state`, `updated_us`)",
		MySQL{}.AddIndexSQL("chunk_manifest", "idx_state_updated", cols))
	require.Equal(t,
		`CREATE INDEX "idx_state_updated" ON "chunk_manifest" ("state", "updated_us")`,
		Postgres{}.AddIndexSQL("chunk_manifest", "idx_state_updated", cols))

	require.Equal(t,
		"ALTER TABLE `chunk_manifest` ADD COLUMN `footer_len` INT NOT NULL DEFAULT 0",
		MySQL{}.AddColumnSQL("chunk_manifest", "footer_len", "INT NOT NULL DEFAULT 0"))
	require.Equal(t,
		`ALTER TABLE "chunk_manifest" ADD COLUMN "level" SMALLINT NOT NULL DEFAULT 0`,
		Postgres{}.AddColumnSQL("chunk_manifest", "level", "TINYINT NOT NULL DEFAULT 0"))
	require.Equal(t,
		`ALTER TABLE "t" ADD COLUMN "c" BIGINT NOT NULL DEFAULT 0`,
		Postgres{}.AddColumnSQL("t", "c", "BIGINT NOT NULL DEFAULT 0"))
	require.Equal(t,
		`ALTER TABLE "t" ADD COLUMN "c" VARCHAR(64) NOT NULL DEFAULT ''`,
		Postgres{}.AddColumnSQL("t", "c", "VARCHAR(64) NOT NULL DEFAULT ''"))
	require.Equal(t,
		`ALTER TABLE "t" ADD COLUMN "c" DOUBLE PRECISION NOT NULL DEFAULT 0`,
		Postgres{}.AddColumnSQL("t", "c", "DOUBLE NOT NULL DEFAULT 0"))
	require.Equal(t,
		`ALTER TABLE "t" ADD COLUMN "c" TEXT`,
		Postgres{}.AddColumnSQL("t", "c", "LONGTEXT"))
	// An unknown definition is passed through instead of silently mangled.
	require.Equal(t,
		`ALTER TABLE "t" ADD COLUMN "c" INTERVAL DAY`,
		Postgres{}.AddColumnSQL("t", "c", "INTERVAL DAY"))
}

func TestPostgresErrorPredicates(t *testing.T) {
	t.Parallel()
	d := Postgres{}

	dup := &pgconn.PgError{Code: pgUniqueViolation, Message: "duplicate key value violates unique constraint"}
	noTable := &pgconn.PgError{Code: pgUndefinedTable, Message: `relation "t" does not exist`}
	deadlock := &pgconn.PgError{Code: pgDeadlockDetected, Message: "deadlock detected"}
	lockTimeout := &pgconn.PgError{Code: pgLockNotAvailable, Message: "lock not available"}
	serialization := &pgconn.PgError{Code: pgSerializationFailure, Message: "could not serialize access"}
	other := &pgconn.PgError{Code: "28P01", Message: "password authentication failed"}

	require.True(t, d.IsDuplicateKey(dup))
	require.True(t, d.IsDuplicateKey(fmt.Errorf("insert: %w", dup)))
	require.False(t, d.IsDuplicateKey(other))
	require.False(t, d.IsDuplicateKey(nil))

	require.True(t, d.IsNoSuchTable(noTable))
	require.True(t, d.IsNoSuchTable(&TableMissingError{Table: "t", Err: noTable}))
	require.False(t, d.IsNoSuchTable(dup))

	require.True(t, d.IsDeadlockOrLockTimeout(deadlock))
	require.True(t, d.IsDeadlockOrLockTimeout(fmt.Errorf("tx: %w", lockTimeout)))
	require.True(t, d.IsDeadlockOrLockTimeout(serialization))
	require.False(t, d.IsDeadlockOrLockTimeout(dup))
	require.False(t, d.IsDeadlockOrLockTimeout(errors.New("boom")))

	require.True(t, d.IsLockTimeout(lockTimeout))
	require.False(t, d.IsLockTimeout(deadlock))
	// The MySQL predicates never fire for a PostgreSQL error and vice versa.
	require.False(t, MySQL{}.IsDuplicateKey(dup))
	require.False(t, d.IsDuplicateKey(fmt.Errorf("mysql: %w", errors.New("dup"))))
}

func TestValidateSchemaName(t *testing.T) {
	t.Parallel()
	for _, ok := range []string{"public", "golog", "a_b1", "public,golog"} {
		require.NoError(t, validateSchemaName(ok), "schema %q", ok)
	}
	for _, bad := range []string{"", "Public", "a-b", "a b", "a;drop", "a.b"} {
		require.Error(t, validateSchemaName(bad), "schema %q", bad)
	}
}
