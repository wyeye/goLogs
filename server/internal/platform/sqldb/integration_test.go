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

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/migrations"
)

// testDBName is this worker's isolated database (COMMON.md §3).
const testDBName = "golog_test_t1"

// mysqlEnv is one isolated MySQL test database plus a sqldb pool on it.
type mysqlEnv struct {
	db  *DB
	dsn string
}

// newMySQLEnv creates golog_test_t1 from scratch and drops it when the test
// ends. It skips when GOLOG_TEST_MYSQL_ROOT_DSN is not set, so "go test ./..."
// works without infrastructure.
func newMySQLEnv(t *testing.T) *mysqlEnv {
	t.Helper()
	root := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if root == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN not set; skipping MySQL integration test")
	}
	adminCfg, err := mysql.ParseDSN(root)
	require.NoError(t, err)
	adminCfg.DBName = ""
	adminCfg.MultiStatements = true
	admin, err := sql.Open("mysql", adminCfg.FormatDSN())
	require.NoError(t, err)
	defer func() { _ = admin.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+testDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+testDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		admin2, aerr := sql.Open("mysql", adminCfg.FormatDSN())
		if aerr == nil {
			defer func() { _ = admin2.Close() }()
			_, _ = admin2.ExecContext(cctx, "DROP DATABASE IF EXISTS "+testDBName)
		}
	})

	userCfg, err := mysql.ParseDSN(root)
	require.NoError(t, err)
	userCfg.DBName = testDBName
	dsn := userCfg.FormatDSN()
	db, err := Open(context.Background(), Config{DSN: dsn, Dialect: "mysql", MaxOpenConns: 8, MaxIdleConns: 4})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.Equal(t, testDBName, db.Schema())
	return &mysqlEnv{db: db, dsn: dsn}
}

// TestIntegrationMySQL exercises the whole relational foundation against a real
// MySQL 8.0 instance.
func TestIntegrationMySQL(t *testing.T) {
	env := newMySQLEnv(t)
	ctx := context.Background()
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	day := time.Date(2025, 1, 1, 10, 0, 0, 0, shanghai)
	logTable := DayTableName(PrefixLogHot, day, shanghai)
	require.Equal(t, "log_hot_20250101", logTable)

	t.Run("ApplyStaticDDLIsIdempotent", func(t *testing.T) {
		require.NoError(t, ApplyStaticDDL(ctx, env.db))
		require.NoError(t, ApplyStaticDDL(ctx, env.db))

		names, err := migrations.StaticTableNames("mysql")
		require.NoError(t, err)
		missing, err := env.db.CheckTables(ctx, names)
		require.NoError(t, err)
		require.Empty(t, missing)

		missing, err = env.db.CheckTables(ctx, []string{"sys_meta", "golog_t1_no_such_table"})
		require.NoError(t, err)
		require.Equal(t, []string{"golog_t1_no_such_table"}, missing)
	})

	t.Run("EnsureSecondaryIndexes", func(t *testing.T) {
		count := func() int {
			var n int
			require.NoError(t, env.db.QueryRowContext(ctx,
				`SELECT COUNT(DISTINCT INDEX_NAME) FROM information_schema.STATISTICS
				 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'chunk_manifest' AND INDEX_NAME = 'idx_state_updated'`,
				env.db.Schema()).Scan(&n))
			return n
		}
		require.Equal(t, 1, count(), "the fresh 001_meta.sql must create the index")

		_, err := env.db.ExecContext(ctx, "ALTER TABLE chunk_manifest DROP INDEX idx_state_updated")
		require.NoError(t, err)
		require.Zero(t, count())

		require.NoError(t, EnsureSecondaryIndexes(ctx, env.db))
		require.Equal(t, 1, count())
		require.NoError(t, EnsureSecondaryIndexes(ctx, env.db), "the upgrade must be idempotent")
		require.Equal(t, 1, count())

		// ApplyStaticDDL runs the same upgrade for an existing deployment.
		_, err = env.db.ExecContext(ctx, "ALTER TABLE chunk_manifest DROP INDEX idx_state_updated")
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
		// 65535 placeholders / 17 columns = 3855 rows per statement.
		require.Equal(t, 8, statements, "30000 rows must be split into 8 statements")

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
		require.Equal(t, int64(2), affected, "MySQL counts an updated row as 2")

		var records, updated int64
		require.NoError(t, env.db.QueryRowContext(ctx,
			"SELECT records, updated_us FROM usage_hourly WHERE service_id = 7 AND hour_us = ? AND node_id = 'node-a'",
			hour).Scan(&records, &updated))
		require.Equal(t, int64(20), records)
		require.Equal(t, int64(222), updated)

		// Upserting identical values affects nothing.
		affected, err = env.db.BatchUpsert(ctx, "usage_hourly", cols, keys, row(20, 222))
		require.NoError(t, err)
		require.Zero(t, affected)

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
			if err := tx.QueryRowContext(ctx, "SELECT @@transaction_isolation").Scan(&isolation); err != nil {
				return err
			}
			require.Equal(t, "READ-COMMITTED", isolation)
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

	t.Run("WithTxRetriesDeadlock", func(t *testing.T) {
		_, err := env.db.ExecContext(ctx,
			"CREATE TABLE IF NOT EXISTS lock_probe (id BIGINT NOT NULL, v BIGINT NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB")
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
		require.Equal(t, "mysql", env.db.Dialect.Name())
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
	env := newMySQLEnv(t)
	var version string
	require.NoError(t, env.db.QueryRowContext(context.Background(), "SELECT VERSION()").Scan(&version))
	require.NotEmpty(t, version)
	fmt.Printf("sqldb: MySQL server version %s\n", version)
}
