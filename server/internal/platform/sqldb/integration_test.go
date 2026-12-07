package sqldb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/dbtest"
	"github.com/wyeye/goLogs/server/migrations"
)

// testEnv is one isolated test database plus a sqldb pool on it, running on the
// dialect selected by GOLOG_TEST_DB_DRIVER (see internal/platform/dbtest):
// MySQL 8.0 by default, PostgreSQL when the variable says "postgres".
type testEnv struct {
	db     *DB
	dsn    string
	driver string
}

// newTestEnv creates the isolated golog_test_t1 database from scratch and drops
// it when the test ends. It skips when the root DSN of the selected dialect is
// not set, so "go test ./..." works without infrastructure.
func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	database := dbtest.New(t, "t1")
	db, err := Open(context.Background(), Config{
		DSN: database.DSN, Dialect: database.Driver, MaxOpenConns: 8, MaxIdleConns: 4,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.Equal(t, database.Schema, db.Schema())
	return &testEnv{db: db, dsn: database.DSN, driver: database.Driver}
}

// dropIndexSQL renders the DDL that drops idx from table (the two dialects spell
// it differently).
func dropIndexSQL(d Dialect, table, idx string) string {
	if IsPostgres(d) {
		return "DROP INDEX " + d.QuoteIdent(idx)
	}
	return "ALTER TABLE " + d.QuoteIdent(table) + " DROP INDEX " + d.QuoteIdent(idx)
}

// TestIntegration exercises the whole relational foundation against a real
// MySQL 8.0 or PostgreSQL instance.
func TestIntegration(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	day := time.Date(2025, 1, 1, 10, 0, 0, 0, shanghai)
	logTable := DayTableName(PrefixLogHot, day, shanghai)
	require.Equal(t, "log_hot_20250101", logTable)

	t.Run("ApplyStaticDDLIsIdempotent", func(t *testing.T) {
		require.NoError(t, ApplyStaticDDL(ctx, env.db))
		require.NoError(t, ApplyStaticDDL(ctx, env.db))

		names, err := migrations.StaticTableNames(env.db.Dialect.Name())
		require.NoError(t, err)
		missing, err := env.db.CheckTables(ctx, names)
		require.NoError(t, err)
		require.Empty(t, missing)

		missing, err = env.db.CheckTables(ctx, []string{"sys_meta", "golog_t1_no_such_table"})
		require.NoError(t, err)
		require.Equal(t, []string{"golog_t1_no_such_table"}, missing)
	})

	t.Run("EnsureSecondaryIndexes", func(t *testing.T) {
		// PostgreSQL index names are schema-global, so migrations resolves the
		// dialect's spelling (idx_chunk_manifest_state_updated there).
		indexes := migrations.RequiredIndexesFor(env.db.Dialect.Name())
		require.NotEmpty(t, indexes)
		idx := indexes[0]
		require.Equal(t, "chunk_manifest", idx.Table)
		count := func() int {
			var n int
			require.NoError(t, env.db.QueryRowContext(ctx, env.db.Dialect.IndexExistsSQL(),
				idx.Table, idx.Name).Scan(&n))
			return n
		}
		require.Equal(t, 1, count(), "the fresh 001_meta.sql must create the index")

		_, err := env.db.ExecContext(ctx, dropIndexSQL(env.db.Dialect, idx.Table, idx.Name))
		require.NoError(t, err)
		require.Zero(t, count())

		require.NoError(t, EnsureSecondaryIndexes(ctx, env.db))
		require.Equal(t, 1, count())
		require.NoError(t, EnsureSecondaryIndexes(ctx, env.db), "the upgrade must be idempotent")
		require.Equal(t, 1, count())

		// ApplyStaticDDL runs the same upgrade for an existing deployment.
		_, err = env.db.ExecContext(ctx, dropIndexSQL(env.db.Dialect, idx.Table, idx.Name))
		require.NoError(t, err)
		require.NoError(t, ApplyStaticDDL(ctx, env.db))
		require.Equal(t, 1, count())
	})

	t.Run("CreateDayTablesIsIdempotent", func(t *testing.T) {
		require.NoError(t, CreateDayTables(ctx, env.db, day, shanghai))
		require.NoError(t, CreateDayTables(ctx, env.db, day, shanghai))

		want := []string{
			DayTableName(PrefixLogHot, day, shanghai),
			DayTableName(PrefixSpanHot, day, shanghai),
		}
		require.Equal(t, []string{"log_hot_20250101", "span_hot_20250101"}, want)
		missing, err := env.db.CheckTables(ctx, want)
		require.NoError(t, err)
		require.Empty(t, missing)

		require.NoError(t, CreateDayTable(ctx, env.db, KindSpan, day, shanghai))
		require.Error(t, CreateDayTable(ctx, env.db, DayTableKind("metrics"), day, shanghai))
	})

	// staticRows is the 17-column row shape of log_hot_*.
	staticCols := []string{
		"id", "ts_us", "recv_us", "level", "service", "instance", "trace_id", "span_id",
		"logger", "thread", "caller", "message", "fields", "error_type", "error_message",
		"error_stack", "flags",
	}
	dayStartUS := day.UnixMicro()
	mkRows := func(n int) [][]any {
		rows := make([][]any, n)
		for i := range rows {
			rows[i] = []any{
				int64(i + 1), dayStartUS + int64(i), dayStartUS + int64(i), int64(30),
				"svc-a", "inst-1", "", "", "app.Main", "main", "app/main.go:42",
				strings.Repeat("m", 64), nil, "", nil, nil, int64(0),
			}
		}
		return rows
	}

	t.Run("BatchInsertSplitsAndCounts", func(t *testing.T) {
		const n = 30000
		var statements int
		env.db.onStatement = func(query string, args int) {
			statements++
			require.Equal(t, 17, strings.Count(query[:strings.Index(query, ") VALUES")], ",")+1)
			require.Equal(t, 0, args%17)
		}
		affected, err := env.db.BatchInsert(ctx, logTable, staticCols, mkRows(n), InsertPlain)
		env.db.onStatement = nil
		require.NoError(t, err)
		require.Equal(t, int64(n), affected)
		// MySQL: 65535 placeholders / 17 columns = 3855 rows per statement, i.e.
		// 8 statements. PostgreSQL caps at 32767 placeholders (Bind counts are an
		// Int16), so 1927 rows per statement and 16 statements.
		wantStatements := 8
		if IsPostgres(env.db.Dialect) {
			wantStatements = 16
		}
		require.Equal(t, wantStatements, statements, "30000 rows must be split into %d statements", wantStatements)

		var count int64
		require.NoError(t, env.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+logTable).Scan(&count))
		require.Equal(t, int64(n), count)

		// Replaying the same batch with IGNORE is idempotent.
		affected, err = env.db.BatchInsert(ctx, logTable, staticCols, mkRows(n), InsertIgnore)
		require.NoError(t, err)
		require.Zero(t, affected, "second INSERT IGNORE must affect no rows")
		require.NoError(t, env.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+logTable).Scan(&count))
		require.Equal(t, int64(n), count)

		// A plain INSERT reports the duplicate-key error instead of ignoring it.
		_, err = env.db.BatchInsert(ctx, logTable, staticCols, mkRows(1), InsertPlain)
		require.Error(t, err)
		require.True(t, env.db.Dialect.IsDuplicateKey(err), "want 1062, got %v", err)
	})

	t.Run("TableMissingError", func(t *testing.T) {
		_, err := env.db.BatchInsert(ctx, "log_hot_20990101", staticCols, mkRows(3), InsertIgnore)
		require.Error(t, err)
		var missing *TableMissingError
		require.ErrorAs(t, err, &missing)
		require.Equal(t, "log_hot_20990101", missing.Table)
		require.True(t, env.db.Dialect.IsNoSuchTable(missing.Unwrap()))

		missingTables, err := env.db.CheckTables(ctx, []string{"log_hot_20990101"})
		require.NoError(t, err)
		require.Equal(t, []string{"log_hot_20990101"}, missingTables)
	})

	t.Run("UpsertUsageHourly", func(t *testing.T) {
		cols := []string{
			"service_id", "hour_us", "node_id", "app_id", "records", "bytes",
			"dropped_records", "dropped_bytes", "warn_count", "error_count", "updated_us",
		}
		keys := []string{"service_id", "hour_us", "node_id"}
		hour := dayStartUS - dayStartUS%3600_000_000
		row := func(records, updated int64) [][]any {
			return [][]any{{
				int64(7), hour, "node-a", int64(3), records, int64(1000),
				int64(0), int64(0), int64(2), int64(1), updated,
			}}
		}
		affected, err := env.db.BatchInsert(ctx, "usage_hourly", cols, row(10, 111), InsertPlain)
		require.NoError(t, err)
		require.Equal(t, int64(1), affected)

		affected, err = env.db.BatchUpsert(ctx, "usage_hourly", cols, keys, row(20, 222))
		require.NoError(t, err)
		// MySQL counts an updated row as 2, PostgreSQL as 1 (docs: BatchUpsert).
		wantAffected := int64(2)
		if IsPostgres(env.db.Dialect) {
			wantAffected = 1
		}
		require.Equal(t, wantAffected, affected)

		var records, updated int64
		require.NoError(t, env.db.QueryRowContext(ctx,
			"SELECT records, updated_us FROM usage_hourly WHERE service_id = 7 AND hour_us = ? AND node_id = 'node-a'",
			hour).Scan(&records, &updated))
		require.Equal(t, int64(20), records)
		require.Equal(t, int64(222), updated)

		// Upserting identical values affects nothing on MySQL and reports the
		// matched row on PostgreSQL (it rewrites the row unconditionally).
		affected, err = env.db.BatchUpsert(ctx, "usage_hourly", cols, keys, row(20, 222))
		require.NoError(t, err)
		if IsPostgres(env.db.Dialect) {
			require.Equal(t, int64(1), affected)
		} else {
			require.Zero(t, affected)
		}

		// A multi-row upsert goes through the same statement splitter.
		many := make([][]any, 0, 100)
		for i := 0; i < 100; i++ {
			many = append(many, []any{
				int64(100 + i), hour, "node-b", int64(3), int64(i), int64(i),
				int64(0), int64(0), int64(0), int64(0), int64(1),
			})
		}
		affected, err = env.db.BatchUpsert(ctx, "usage_hourly", cols, keys, many)
		require.NoError(t, err)
		require.Equal(t, int64(100), affected)
	})

	t.Run("WithTxCommitRollbackAndIsolation", func(t *testing.T) {
		insert := func(tx *sql.Tx, key string) error {
			_, err := tx.ExecContext(ctx,
				"INSERT INTO sys_meta (meta_key, meta_value, updated_us) VALUES (?, ?, ?)",
				key, "v", int64(1))
			return err
		}
		exists := func(key string) bool {
			var n int
			require.NoError(t, env.db.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM sys_meta WHERE meta_key = ?", key).Scan(&n))
			return n > 0
		}

		require.NoError(t, env.db.WithTx(ctx, func(tx *sql.Tx) error {
			var isolation string
			query := "SELECT @@transaction_isolation"
			if IsPostgres(env.db.Dialect) {
				query = "SELECT current_setting('transaction_isolation')"
			}
			if err := tx.QueryRowContext(ctx, query).Scan(&isolation); err != nil {
				return err
			}
			require.Equal(t, "READ COMMITTED", strings.ToUpper(strings.ReplaceAll(isolation, "-", " ")))
			return insert(tx, "t1_commit")
		}))
		require.True(t, exists("t1_commit"))

		wantErr := errors.New("boom")
		err := env.db.WithTx(ctx, func(tx *sql.Tx) error {
			if err := insert(tx, "t1_rollback"); err != nil {
				return err
			}
			return wantErr
		})
		require.ErrorIs(t, err, wantErr)
		require.False(t, exists("t1_rollback"), "the transaction must be rolled back")

		func() {
			defer func() {
				r := recover()
				require.NotNil(t, r, "the panic must be re-raised")
				require.Equal(t, "kaboom", r)
			}()
			_ = env.db.WithTx(ctx, func(tx *sql.Tx) error {
				if err := insert(tx, "t1_panic"); err != nil {
					return err
				}
				panic("kaboom")
			})
		}()
		require.False(t, exists("t1_panic"), "a panicking transaction must be rolled back")
	})

	t.Run("SavepointKeepsTxUsable", func(t *testing.T) {
		// PostgreSQL aborts a transaction after a failed statement; the
		// savepoint helper must keep the outer transaction usable so an expected
		// duplicate key can be tolerated. MySQL only rolls the statement back, so
		// the same code path works there (and this test proves it).
		require.NoError(t, ApplyStaticDDL(ctx, env.db))
		require.NoError(t, env.db.WithTx(ctx, func(tx *sql.Tx) error {
			insert := func(key string) error {
				_, err := tx.ExecContext(ctx,
					"INSERT INTO sys_meta (meta_key, meta_value, updated_us) VALUES (?, ?, ?)",
					key, "v", int64(1))
				return err
			}
			require.NoError(t, insert("sp_dup"))
			err := Savepoint(ctx, tx, "sp_probe", func() error {
				return insert("sp_dup") // duplicate key, expected
			})
			require.Error(t, err)
			require.True(t, env.db.Dialect.IsDuplicateKey(err), "want a duplicate-key error, got %v", err)
			// The outer transaction is still able to write and to see its rows.
			require.NoError(t, insert("sp_after"))
			var n int
			require.NoError(t, tx.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM sys_meta WHERE meta_key IN (?, ?)", "sp_dup", "sp_after").Scan(&n))
			require.Equal(t, 2, n)
			return nil
		}))
		var n int
		require.NoError(t, env.db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM sys_meta WHERE meta_key IN (?, ?)", "sp_dup", "sp_after").Scan(&n))
		require.Equal(t, 2, n)

		// A savepoint with a portable name is required.
		err := env.db.WithTx(ctx, func(tx *sql.Tx) error {
			return Savepoint(ctx, tx, "not a name", func() error { return nil })
		})
		require.ErrorIs(t, err, ErrInvalidIdentifier)
	})

	t.Run("WithTxRetriesDeadlock", func(t *testing.T) {
		ddl := "CREATE TABLE IF NOT EXISTS lock_probe (id BIGINT NOT NULL, v BIGINT NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB"
		if IsPostgres(env.db.Dialect) {
			ddl = "CREATE TABLE IF NOT EXISTS lock_probe (id BIGINT NOT NULL, v BIGINT NOT NULL, PRIMARY KEY (id))"
		}
		_, err := env.db.ExecContext(ctx, ddl)
		require.NoError(t, err)
		_, err = env.db.ExecContext(ctx, "DELETE FROM lock_probe")
		require.NoError(t, err)
		_, err = env.db.ExecContext(ctx, "INSERT INTO lock_probe (id, v) VALUES (1, 0), (2, 0)")
		require.NoError(t, err)

		var attempts atomic.Int64
		var barrier sync.WaitGroup
		barrier.Add(2)
		run := func(ids [2]int64) error {
			var own int
			return env.db.WithTx(ctx, func(tx *sql.Tx) error {
				own++
				attempts.Add(1)
				// Lock our first row, then let the other transaction lock its own
				// first row so that requesting the second row closes the cycle.
				if _, err := tx.ExecContext(ctx, "UPDATE lock_probe SET v = v + 1 WHERE id = ?", ids[0]); err != nil {
					return err
				}
				if own == 1 {
					barrier.Done()
					barrier.Wait()
				}
				if _, err := tx.ExecContext(ctx, "UPDATE lock_probe SET v = v + 1 WHERE id = ?", ids[1]); err != nil {
					return err
				}
				return nil
			})
		}

		errs := make(chan error, 2)
		go func() { errs <- run([2]int64{1, 2}) }()
		go func() { errs <- run([2]int64{2, 1}) }()
		require.NoError(t, <-errs)
		require.NoError(t, <-errs)

		require.Equal(t, int64(3), attempts.Load(), "one transaction must have retried once")
		var v1, v2 int64
		require.NoError(t, env.db.QueryRowContext(ctx, "SELECT v FROM lock_probe WHERE id = 1").Scan(&v1))
		require.NoError(t, env.db.QueryRowContext(ctx, "SELECT v FROM lock_probe WHERE id = 2").Scan(&v2))
		require.Equal(t, int64(2), v1)
		require.Equal(t, int64(2), v2)
	})

	t.Run("DialectAgainstLiveServer", func(t *testing.T) {
		require.Equal(t, env.driver, env.db.Dialect.Name())
		_, err := env.db.ExecContext(ctx, "SELECT * FROM golog_t1_no_such_table")
		require.Error(t, err)
		require.True(t, env.db.Dialect.IsNoSuchTable(err))
		require.Contains(t, (&TableMissingError{Table: "golog_t1_no_such_table", Err: err}).Error(),
			"does not exist")
	})
}

// TestIntegrationGoldenDBContract runs the portable subset against a real
// GoldenDB test instance when one is configured (docs/storage.md §2.2).
func TestIntegrationGoldenDBContract(t *testing.T) {
	dsn := os.Getenv("GOLOG_TEST_GOLDENDB_DSN")
	if dsn == "" {
		t.Skip("GOLOG_TEST_GOLDENDB_DSN not set; skipping GoldenDB contract test")
	}
	ctx := context.Background()
	db, err := Open(ctx, Config{DSN: dsn, Dialect: "goldendb"})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	require.Equal(t, "goldendb", db.Dialect.Name())

	names, err := migrations.StaticTableNames("goldendb")
	require.NoError(t, err)
	missing, err := db.CheckTables(ctx, names)
	require.NoError(t, err)
	require.Empty(t, missing, "GoldenDB test schema must be pre-created by the DBA")
}

// TestIntegrationModernGoVersion is a cheap sanity check that the driver works
// with the configured timeouts; it reports which server version the tests ran
// against, which is handy when a failure is environment specific.
func TestIntegrationServerVersion(t *testing.T) {
	env := newTestEnv(t)
	var version string
	require.NoError(t, env.db.QueryRowContext(context.Background(), "SELECT VERSION()").Scan(&version))
	require.NotEmpty(t, version)
	fmt.Printf("sqldb: %s server version %s\n", env.db.Dialect.Name(), version)
}
