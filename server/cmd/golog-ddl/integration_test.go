package main

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
)

// cliTestDBName is this worker's isolated database for CLI integration tests. It
// is distinct from sqldb's golog_test_t1 so that "go test ./..." can run the two
// packages in parallel.
const cliTestDBName = "golog_test_t1_cli"

// newCLIEnv creates cliTestDBName from scratch, applies the static DDL and drops
// the database when the test ends. It skips without GOLOG_TEST_MYSQL_ROOT_DSN.
func newCLIEnv(t *testing.T) (db *sqldb.DB, dsn string) {
	t.Helper()
	root := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if root == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN not set; skipping MySQL integration test")
	}
	adminCfg, err := mysql.ParseDSN(root)
	require.NoError(t, err)
	adminCfg.DBName = ""
	admin, err := sql.Open("mysql", adminCfg.FormatDSN())
	require.NoError(t, err)
	defer func() { _ = admin.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+cliTestDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+cliTestDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		a, aerr := sql.Open("mysql", adminCfg.FormatDSN())
		if aerr == nil {
			defer func() { _ = a.Close() }()
			_, _ = a.ExecContext(cctx, "DROP DATABASE IF EXISTS "+cliTestDBName)
		}
	})

	userCfg, err := mysql.ParseDSN(root)
	require.NoError(t, err)
	userCfg.DBName = cliTestDBName
	dsn = userCfg.FormatDSN()
	db, err = sqldb.Open(ctx, sqldb.Config{DSN: dsn, Dialect: "mysql", MaxOpenConns: 4, MaxIdleConns: 2})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, sqldb.ApplyStaticDDL(ctx, db))
	return db, dsn
}

// dropTables executes the DROP TABLE statements of a rendered expire script and
// returns how many were executed.
func dropTables(t *testing.T, db *sqldb.DB, script string) int {
	t.Helper()
	ctx := context.Background()
	n := 0
	for _, line := range strings.Split(script, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "DROP TABLE IF EXISTS ") {
			continue
		}
		require.True(t, strings.HasSuffix(line, ";"), "generated DROP must end with ';': %q", line)
		_, err := db.ExecContext(ctx, strings.TrimSuffix(line, ";"))
		require.NoError(t, err)
		n++
	}
	return n
}

// execStatements executes every CREATE TABLE statement of a rendered plan and
// returns how many were executed.
func execStatements(t *testing.T, db *sqldb.DB, script string) int {
	t.Helper()
	ctx := context.Background()
	var cur []string
	n := 0
	for _, line := range strings.Split(script, "\n") {
		if strings.HasPrefix(line, "CREATE TABLE ") {
			cur = []string{line}
			continue
		}
		if len(cur) == 0 {
			continue
		}
		cur = append(cur, line)
		if strings.HasSuffix(line, ";") {
			_, err := db.ExecContext(ctx, strings.Join(cur, "\n"))
			require.NoError(t, err)
			n++
			cur = nil
		}
	}
	return n
}

func TestIntegrationCheckAndExpire(t *testing.T) {
	db, dsn := newCLIEnv(t)
	ctx := context.Background()
	loc := time.UTC
	today := time.Date(2025, 1, 20, 0, 0, 0, 0, loc)

	// Day tables for 2025-01-15 .. 2025-01-23 (today + lookahead covers 20..23).
	for d := today.AddDate(0, 0, -5); !d.After(today.AddDate(0, 0, 3)); d = d.AddDate(0, 0, 1) {
		require.NoError(t, sqldb.CreateDayTables(ctx, db, d, loc))
	}

	t.Run("planIsExecutable", func(t *testing.T) {
		code, stdout, stderr := runCLI(t, "plan", "--from", "2025-02-01", "--days", "2", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)

		require.Equal(t, 4, execStatements(t, db, stdout))
		planTables := []string{
			"log_hot_20250201", "span_hot_20250201",
			"log_hot_20250202", "span_hot_20250202",
		}
		missing, err := db.CheckTables(ctx, planTables)
		require.NoError(t, err)
		require.Empty(t, missing)

		// The plan is idempotent (CREATE TABLE IF NOT EXISTS).
		require.Equal(t, 4, execStatements(t, db, stdout))
		// The generated tables are usable: insert and read one row back.
		_, err = db.ExecContext(ctx,
			"INSERT INTO log_hot_20250201 (id, ts_us, recv_us, level, service, message) VALUES (1, 2, 3, 30, 'svc', 'hello')")
		require.NoError(t, err)
		var msg string
		require.NoError(t, db.QueryRowContext(ctx, "SELECT message FROM log_hot_20250201 WHERE id = 1").Scan(&msg))
		require.Equal(t, "hello", msg)
	})

	t.Run("checkAllPresent", func(t *testing.T) {
		code, stdout, stderr := runCLI(t, "check", "--dsn", dsn, "--today", "2025-01-20",
			"--lookahead", "3", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "schema="+cliTestDBName)
		require.Contains(t, stdout, "-- static tables checked: 9")
		require.Contains(t, stdout, "-- day tables checked: 8")
		require.Contains(t, stdout, "OK: all 17 tables exist.")
	})

	t.Run("checkMissingDayTable", func(t *testing.T) {
		_, err := db.ExecContext(ctx, "DROP TABLE log_hot_20250121")
		require.NoError(t, err)
		defer func() {
			require.NoError(t, sqldb.CreateDayTable(ctx, db, sqldb.KindLog,
				time.Date(2025, 1, 21, 0, 0, 0, 0, loc), loc))
		}()

		code, stdout, stderr := runCLI(t, "check", "--dsn", dsn, "--today", "2025-01-20",
			"--lookahead", "3", "--tz", "UTC")
		require.Equal(t, exitMissing, code, "missing tables must exit 2")
		require.Empty(t, stderr)
		require.Contains(t, stdout, "MISSING day tables (1): log_hot_20250121")
		require.NotContains(t, stdout, "MISSING static tables")
	})

	t.Run("checkMissingStaticTable", func(t *testing.T) {
		_, err := db.ExecContext(ctx, "DROP TABLE sampling_rule")
		require.NoError(t, err)
		defer func() { require.NoError(t, sqldb.ApplyStaticDDL(ctx, db)) }()

		code, stdout, _ := runCLI(t, "check", "--dsn", dsn, "--today", "2025-01-20",
			"--lookahead", "0", "--kinds", "log", "--tz", "UTC")
		require.Equal(t, exitMissing, code)
		require.Contains(t, stdout, "MISSING static tables (1): sampling_rule")
	})

	t.Run("checkLookaheadZeroOnlyToday", func(t *testing.T) {
		code, stdout, stderr := runCLI(t, "check", "--dsn", dsn, "--today", "2025-01-23",
			"--lookahead", "0", "--tz", "UTC")
		// 2025-01-24 is beyond what was created.
		code2, _, _ := runCLI(t, "check", "--dsn", dsn, "--today", "2025-01-24", "--lookahead", "0", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)
		require.Equal(t, exitMissing, code2, "2025-01-24 has no day tables")
		require.Contains(t, stdout, "-- day tables checked: 2 (2025-01-23..2025-01-23)")
	})

	t.Run("expireFromDatabase", func(t *testing.T) {
		code, stdout, stderr := runCLI(t, "expire", "--dsn", dsn, "--keep-days", "2",
			"--today", "2025-01-20", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "-- source: database "+cliTestDBName)
		require.Contains(t, stdout, "cutoff=2025-01-18")
		// 2025-01-15..2025-01-17 exist and are older than the cutoff.
		require.Equal(t, 6, strings.Count(stdout, "DROP TABLE IF EXISTS "))
		require.Contains(t, stdout, "DROP TABLE IF EXISTS log_hot_20250115;")
		require.Contains(t, stdout, "DROP TABLE IF EXISTS span_hot_20250117;")
		require.NotContains(t, stdout, "log_hot_20250118")
		require.NotContains(t, stdout, "sys_meta")

		// The generated script must be executable and must remove exactly those
		// tables (2025-01-15 .. 2025-01-17, both kinds).
		require.Equal(t, 6, dropTables(t, db, stdout))
		missing, err := db.CheckTables(ctx, []string{
			"log_hot_20250115", "span_hot_20250115",
			"log_hot_20250116", "span_hot_20250116",
			"log_hot_20250117", "span_hot_20250117",
		})
		require.NoError(t, err)
		require.Len(t, missing, 6)
		// Tables inside the retention period are untouched.
		missing, err = db.CheckTables(ctx, []string{"log_hot_20250118", "span_hot_20250120"})
		require.NoError(t, err)
		require.Empty(t, missing)

		// Re-running now finds nothing left to drop.
		code, stdout, stderr = runCLI(t, "expire", "--dsn", dsn, "--keep-days", "2",
			"--today", "2025-01-20", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "-- nothing to drop")
	})

	t.Run("expireNothingToDropFromDatabase", func(t *testing.T) {
		code, stdout, stderr := runCLI(t, "expire", "--dsn", dsn, "--keep-days", "0",
			"--today", "2025-01-10", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "-- nothing to drop")
	})

	t.Run("expireKindsFilterFromDatabase", func(t *testing.T) {
		code, stdout, stderr := runCLI(t, "expire", "--dsn", dsn, "--keep-days", "100",
			"--today", "2025-01-20", "--kinds", "span", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)
		if strings.Contains(stdout, "DROP TABLE") {
			require.NotContains(t, stdout, "log_hot_")
		}
	})

	t.Run("checkConnectionErrors", func(t *testing.T) {
		code, _, stderr := runCLI(t, "check", "--dsn", "u:p@tcp(127.0.0.1:1)/db", "--today", "2025-01-20")
		require.Equal(t, exitError, code)
		require.Contains(t, stderr, "check:")

		// A DSN without a database cannot list tables.
		noDB := strings.Replace(dsn, "/"+cliTestDBName, "/", 1)
		code, _, stderr = runCLI(t, "expire", "--dsn", noDB, "--keep-days", "1", "--today", "2025-01-20")
		require.Equal(t, exitError, code)
		require.Contains(t, stderr, "must select a database")
	})
}
