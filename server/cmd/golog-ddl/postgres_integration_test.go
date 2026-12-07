package main

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/migrations"
)

// cliTestPGDBName is this package's isolated database for the PostgreSQL CLI
// integration test (distinct from the MySQL one so both can run in parallel).
const cliTestPGDBName = "golog_test_t1_cli_pg"

// newCLIPGEnv creates cliTestPGDBName from scratch, applies the static DDL and
// drops the database when the test ends. It skips without
// GOLOG_TEST_PG_ROOT_DSN.
func newCLIPGEnv(t *testing.T) (db *sqldb.DB, dsn string) {
	t.Helper()
	root := os.Getenv("GOLOG_TEST_PG_ROOT_DSN")
	if strings.TrimSpace(root) == "" {
		t.Skip("GOLOG_TEST_PG_ROOT_DSN not set; skipping PostgreSQL integration test")
	}
	// The test server is configured with a URL style DSN
	// (postgres://user:pass@host:port/db?sslmode=disable); swap the database.
	u, err := url.Parse(root)
	require.NoError(t, err)
	require.Contains(t, root, "://", "GOLOG_TEST_PG_ROOT_DSN must be a postgres:// URL")

	adminCfg, err := pgx.ParseConfig(root)
	require.NoError(t, err)
	admin, err := sql.Open("pgx", root)
	require.NoError(t, err)
	defer func() { _ = admin.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+cliTestPGDBName+" WITH (FORCE)")
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+cliTestPGDBName)
	require.NoError(t, err)
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		a := stdlib.OpenDB(*adminCfg)
		defer func() { _ = a.Close() }()
		_, _ = a.ExecContext(cctx, "DROP DATABASE IF EXISTS "+cliTestPGDBName+" WITH (FORCE)")
	})

	u.Path = "/" + cliTestPGDBName
	dsn = u.String()
	db, err = sqldb.Open(ctx, sqldb.Config{DSN: dsn, Dialect: migrations.DirPostgres, MaxOpenConns: 4, MaxIdleConns: 2})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, sqldb.ApplyStaticDDL(ctx, db))
	return db, dsn
}

// execScript executes every statement of a rendered SQL script and returns how
// many were executed. Comments (including the plan header) are stripped.
func execScript(t *testing.T, db *sqldb.DB, script string) int {
	t.Helper()
	ctx := context.Background()
	n := 0
	for _, stmt := range migrations.SplitStatements(script) {
		ddl := migrations.StripComments(stmt)
		if ddl == "" {
			continue
		}
		_, err := db.ExecContext(ctx, strings.TrimSuffix(ddl, ";"))
		require.NoErrorf(t, err, "statement failed: %s", ddl)
		n++
	}
	return n
}

// TestIntegrationPostgres runs the plan/check/expire flows against a real
// PostgreSQL server: the generated scripts must be executable as-is and the
// dialect specific identifier quoting and table listing must work.
func TestIntegrationPostgres(t *testing.T) {
	db, dsn := newCLIPGEnv(t)
	ctx := context.Background()
	loc := time.UTC
	today := time.Date(2025, 1, 20, 0, 0, 0, 0, loc)

	// Day tables for 2025-01-15 .. 2025-01-23 (today + lookahead covers 20..23).
	for d := today.AddDate(0, 0, -5); !d.After(today.AddDate(0, 0, 3)); d = d.AddDate(0, 0, 1) {
		require.NoError(t, sqldb.CreateDayTables(ctx, db, d, loc))
	}

	t.Run("planIsExecutable", func(t *testing.T) {
		code, stdout, stderr := runCLI(t, "plan", "--dialect", "postgres",
			"--from", "2025-02-01", "--days", "1", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)
		// 2 day tables x (CREATE TABLE + 3/4 CREATE INDEX).
		require.Equal(t, 9, execScript(t, db, stdout))
		missing, err := db.CheckTables(ctx, []string{"log_hot_20250201", "span_hot_20250201"})
		require.NoError(t, err)
		require.Empty(t, missing)

		// Idempotent: CREATE TABLE/INDEX IF NOT EXISTS.
		require.Equal(t, 9, execScript(t, db, stdout))

		// The generated tables are usable, and '' is not space padded.
		_, err = db.ExecContext(ctx,
			`INSERT INTO span_hot_20250201 (trace_id, span_id, service, name, start_us, duration_us, recv_us)
			 VALUES ('', '', 'svc', 'root', 1, 2, 3)`)
		require.NoError(t, err)
		var traceID string
		var traceLen int
		require.NoError(t, db.QueryRowContext(ctx,
			`SELECT trace_id, octet_length(trace_id) FROM span_hot_20250201`).Scan(&traceID, &traceLen))
		require.Equal(t, "", traceID)
		require.Zero(t, traceLen)
	})

	t.Run("checkAllPresent", func(t *testing.T) {
		code, stdout, stderr := runCLI(t, "check", "--dialect", "postgres", "--dsn", dsn,
			"--today", "2025-01-20", "--lookahead", "3", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "dialect=postgres")
		require.Contains(t, stdout, "schema=public")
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

		code, stdout, stderr := runCLI(t, "check", "--dialect", "postgres", "--dsn", dsn,
			"--today", "2025-01-20", "--lookahead", "3", "--tz", "UTC")
		require.Equal(t, exitMissing, code, "missing tables must exit 2")
		require.Empty(t, stderr)
		require.Contains(t, stdout, "MISSING day tables (1): log_hot_20250121")
	})

	t.Run("missingDatabaseIsNotAnError", func(t *testing.T) {
		// PostgreSQL resolves the schema through current_schema(), so a DSN
		// without a database name still lists tables (the default database is the
		// connecting user); a bad DSN is an error.
		code, _, stderr := runCLI(t, "check", "--dialect", "postgres",
			"--dsn", "postgres://nobody:nobody@127.0.0.1:1/nodb?sslmode=disable", "--today", "2025-01-20")
		require.Equal(t, exitError, code)
		require.Contains(t, stderr, "check:")
	})

	t.Run("expireFromDatabase", func(t *testing.T) {
		code, stdout, stderr := runCLI(t, "expire", "--dialect", "postgres", "--dsn", dsn,
			"--keep-days", "2", "--today", "2025-01-20", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "-- source: database public")
		require.Contains(t, stdout, "cutoff=2025-01-18")
		require.Equal(t, 6, strings.Count(stdout, "DROP TABLE IF EXISTS "))
		// PostgreSQL identifiers are double-quoted.
		require.Contains(t, stdout, `DROP TABLE IF EXISTS "log_hot_20250115";`)
		require.Contains(t, stdout, `DROP TABLE IF EXISTS "span_hot_20250117";`)
		require.NotContains(t, stdout, "log_hot_20250118")
		require.NotContains(t, stdout, "sys_meta")

		require.Equal(t, 6, execScript(t, db, stdout))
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

		code, stdout, stderr = runCLI(t, "expire", "--dialect", "postgres", "--dsn", dsn,
			"--keep-days", "2", "--today", "2025-01-20", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "-- nothing to drop")
	})

	t.Run("staticIsExecutable", func(t *testing.T) {
		code, stdout, stderr := runCLI(t, "static", "--dialect", "postgres")
		require.Equal(t, exitOK, code, stderr)
		// Re-running the whole static DDL is a no-op.
		require.Equal(t, 14, execScript(t, db, stdout))
		names, err := migrations.StaticTableNames(migrations.DirPostgres)
		require.NoError(t, err)
		missing, err := db.CheckTables(ctx, names)
		require.NoError(t, err)
		require.Empty(t, missing)
	})
}
