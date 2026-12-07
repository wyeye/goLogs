package main

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/migrations"
)

func TestApplyUsageErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"missing dsn", []string{"apply"}, "--dsn is required"},
		{"zero days", []string{"apply", "--dsn", "x", "--days", "0"}, "--days must be in 1..400"},
		{"too many days", []string{"apply", "--dsn", "x", "--days", "401"}, "--days must be in 1..400"},
		{"bad from", []string{"apply", "--dsn", "x", "--from", "2025/01/01"}, "--from"},
		{"bad dialect", []string{"apply", "--dsn", "x", "--dialect", "oracle"}, "apply:"},
		{"bad tz", []string{"apply", "--dsn", "x", "--tz", "Mars/Base"}, "unknown time zone"},
		{"bad kinds", []string{"apply", "--dsn", "x", "--kinds", "metrics"}, "unknown kind"},
		{"extra arg", []string{"apply", "--dsn", "x", "extra"}, "unexpected argument"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			code, stdout, stderr := runCLI(t, tc.args...)
			require.Equal(t, exitUsage, code, stderr)
			require.Empty(t, stdout)
			require.Contains(t, stderr, tc.want)
		})
	}
}

// TestApplyDoesNotLeakDSN checks that a failed connection never echoes the DSN
// (it carries the DDL account's password).
func TestApplyDoesNotLeakDSN(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "apply", "--dsn", "ddl:s3cr3t-pass@tcp(127.0.0.1:1)/golog", "--days", "1")
	require.Equal(t, exitError, code)
	require.NotContains(t, stdout, "s3cr3t-pass")
	require.NotContains(t, stderr, "s3cr3t-pass")
	// A failure must never look like a success: no "OK" line, and with no
	// connection there is nothing to report at all.
	require.Empty(t, stdout)
	require.NotContains(t, stderr, "OK:")
}

// applyScenario runs the dialect independent apply flow against an environment
// that already has the static tables (newCLIEnv/newCLIPGEnv apply them).
func applyScenario(t *testing.T, db *sqldb.DB, dsn, dialect string) {
	t.Helper()
	ctx := context.Background()
	base := []string{"--dialect", dialect, "--dsn", dsn, "--tz", "UTC", "--from", "2025-03-01"}
	run := func(extra ...string) (int, string, string) {
		return runCLI(t, append(append([]string{"apply"}, base...), extra...)...)
	}
	names := []string{
		"log_hot_20250301", "span_hot_20250301",
		"log_hot_20250302", "span_hot_20250302",
		"log_hot_20250303", "span_hot_20250303",
	}

	t.Run("dryRunExecutesNothing", func(t *testing.T) {
		code, stdout, stderr := run("--days", "3", "--dry-run")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "-- dry-run: nothing was executed")
		require.Contains(t, stdout, "day tables would create (6)")
		missing, err := db.CheckTables(ctx, names)
		require.NoError(t, err)
		require.ElementsMatch(t, names, missing)
	})

	t.Run("createsMissingDayTables", func(t *testing.T) {
		code, stdout, stderr := run("--days", "3")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "day tables created (6)")
		require.Contains(t, stdout, "OK: 0 day tables already existed, 6 create")
		missing, err := db.CheckTables(ctx, names)
		require.NoError(t, err)
		require.Empty(t, missing)
	})

	t.Run("idempotentAndKeepsData", func(t *testing.T) {
		code, stdout, stderr := run("--days", "3")
		require.Equal(t, exitOK, code, stderr)
		require.NotContains(t, stdout, "day tables created")
		require.Contains(t, stdout, "OK: 6 day tables already existed, 0 create")
	})

	t.Run("onlyFillsTheGap", func(t *testing.T) {
		_, err := db.ExecContext(ctx, "DROP TABLE span_hot_20250302")
		require.NoError(t, err)
		code, stdout, stderr := run("--days", "3")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "day tables created (1): span_hot_20250302")
		require.Contains(t, stdout, "OK: 5 day tables already existed, 1 create")
	})

	t.Run("kindsFilter", func(t *testing.T) {
		code, stdout, stderr := run("--days", "1", "--from", "2025-04-01", "--kinds", "log")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "day tables created (1): log_hot_20250401")
		missing, err := db.CheckTables(ctx, []string{"log_hot_20250401", "span_hot_20250401"})
		require.NoError(t, err)
		require.Equal(t, []string{"span_hot_20250401"}, missing)
	})

	t.Run("checkAgreesAfterApply", func(t *testing.T) {
		code, stdout, stderr := runCLI(t, "check", "--dialect", dialect, "--dsn", dsn,
			"--today", "2025-03-01", "--lookahead", "2", "--tz", "UTC")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "OK: all")
	})

	t.Run("withStaticRepairsMissingStaticTable", func(t *testing.T) {
		_, err := db.ExecContext(ctx, "DROP TABLE sampling_rule")
		require.NoError(t, err)
		code, stdout, stderr := run("--days", "1", "--with-static", "--dry-run")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "static tables would create (1): sampling_rule")

		code, stdout, stderr = run("--days", "1", "--with-static")
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "static tables created (1): sampling_rule")
		missing, err := db.CheckTables(ctx, []string{"sampling_rule"})
		require.NoError(t, err)
		require.Empty(t, missing)
	})
}

// TestIntegrationApplyMySQL runs the apply flow against a real MySQL server.
func TestIntegrationApplyMySQL(t *testing.T) {
	db, dsn := newCLIEnv(t)
	applyScenario(t, db, dsn, migrations.DirMySQL)
}

// TestIntegrationApplyGoldenDB runs the apply flow with the goldendb dialect. The
// dialect is byte-identical to MySQL today (docs/ddl/goldendb/README.md), so the
// MySQL server of the test environment stands in for it.
func TestIntegrationApplyGoldenDB(t *testing.T) {
	db, dsn := newCLIEnv(t)
	applyScenario(t, db, dsn, migrations.DirGoldenDB)
}

// TestIntegrationApplyPostgres runs the apply flow against a real PostgreSQL.
func TestIntegrationApplyPostgres(t *testing.T) {
	db, dsn := newCLIPGEnv(t)
	applyScenario(t, db, dsn, migrations.DirPostgres)
}

// TestWriteApplyNeverSaysOKOnFailure: what was done before a failure is listed,
// but the closing OK line is reserved for success.
func TestWriteApplyNeverSaysOKOnFailure(t *testing.T) {
	t.Parallel()
	r := applyReport{
		dialect: "mysql", schema: "golog", loc: time.UTC, connected: true,
		from: time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC), days: 3, kinds: allKinds,
		created: []string{"log_hot_20250301", "span_hot_20250301"}, existed: 1,
	}
	var failed, ok strings.Builder
	require.NoError(t, writeApply(&failed, r, true))
	require.NoError(t, writeApply(&ok, r, false))
	require.Contains(t, failed.String(), "day tables created (2): log_hot_20250301 span_hot_20250301")
	require.NotContains(t, failed.String(), "OK:")
	require.Contains(t, ok.String(), "OK: 1 day tables already existed, 2 created.")

	// Blind mode (existing tables could not be probed) follows the same rule.
	r.blind, r.blindReason, r.ensured = true, "no SELECT", []string{"log_hot_20250301"}
	failed.Reset()
	ok.Reset()
	require.NoError(t, writeApply(&failed, r, true))
	require.NoError(t, writeApply(&ok, r, false))
	require.NotContains(t, failed.String(), "OK:")
	require.Contains(t, failed.String(), "day tables ensured (1): log_hot_20250301")
	require.Contains(t, ok.String(), "OK: 1 day tables ensured.")

	// Not connected: nothing to say.
	var none strings.Builder
	require.NoError(t, writeApply(&none, applyReport{dialect: "mysql"}, true))
	require.Empty(t, none.String())
}

// TestIntegrationApplyCreateOnlyAccountMySQL: the DDL account of
// database.ddl_dsn-style setups may hold CREATE and nothing else. apply cannot
// probe which tables exist then (no SELECT), and must still work: it falls back
// to CREATE TABLE IF NOT EXISTS for every table, says so, and --dry-run (which
// needs the probe) refuses instead of guessing.
func TestIntegrationApplyCreateOnlyAccountMySQL(t *testing.T) {
	db, dsn := newCLIEnv(t)
	ctx := context.Background()
	cfg, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	sum := sha1.Sum([]byte(cfg.DBName)) // accounts are server-global; see sqldb's accountSuffix
	user, pass := "gl_cli_"+hex.EncodeToString(sum[:])[:10], "create-only-pw"
	for _, stmt := range []string{
		"DROP USER IF EXISTS '" + user + "'@'%'",
		"CREATE USER '" + user + "'@'%' IDENTIFIED BY '" + pass + "'",
		"GRANT CREATE ON `" + cfg.DBName + "`.* TO '" + user + "'@'%'",
	} {
		_, err = db.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP USER IF EXISTS '"+user+"'@'%'") })
	cfg.User, cfg.Passwd = user, pass
	limited := cfg.FormatDSN()

	args := []string{"apply", "--dsn", limited, "--tz", "UTC", "--from", "2025-05-01", "--days", "2"}
	for round := 1; round <= 2; round++ { // the second round is the idempotence check
		code, stdout, stderr := runCLI(t, args...)
		require.Equal(t, exitOK, code, stderr)
		require.Contains(t, stdout, "could not be probed")
		require.Contains(t, stdout, "day tables ensured (4)")
		require.Contains(t, stdout, "OK: 4 day tables ensured.")
	}
	missing, err := db.CheckTables(ctx, []string{
		"log_hot_20250501", "span_hot_20250501", "log_hot_20250502", "span_hot_20250502",
	})
	require.NoError(t, err)
	require.Empty(t, missing)

	code, stdout, stderr := runCLI(t, append(args, "--dry-run")...)
	require.Equal(t, exitError, code)
	require.Contains(t, stderr, "--dry-run needs SELECT")
	require.NotContains(t, stdout, "OK:")
}
