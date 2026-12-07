package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// runCLI executes one CLI invocation and returns its exit code and output.
func runCLI(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

// requireGolden compares got with testdata/<name>. Run the tests with
// UPDATE_GOLDEN=1 to rewrite the golden files.
func requireGolden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, []byte(got), 0o644))
		return
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err, "missing golden file %s (run with UPDATE_GOLDEN=1)", path)
	require.Equal(t, string(want), got)
}

func TestRunUsage(t *testing.T) {
	t.Parallel()

	code, stdout, stderr := runCLI(t)
	require.Equal(t, exitUsage, code)
	require.Empty(t, stdout)
	require.Contains(t, stderr, "Usage:")
	require.Contains(t, stderr, "golog-ddl plan")

	code, stdout, stderr = runCLI(t, "help")
	require.Equal(t, exitOK, code)
	require.Contains(t, stdout, "Commands:")
	require.Empty(t, stderr)

	code, stdout, _ = runCLI(t, "nope")
	require.Equal(t, exitUsage, code)
	require.Empty(t, stdout)

	code, _, stderr = runCLI(t, "nope")
	require.Contains(t, stderr, `unknown command "nope"`)
}

func TestHelpFlags(t *testing.T) {
	t.Parallel()
	for _, cmd := range []string{"static", "plan", "expire", "check"} {
		code, stdout, stderr := runCLI(t, cmd, "-h")
		require.Equal(t, exitOK, code, "%s -h", cmd)
		require.Empty(t, stdout, "%s -h writes usage to stderr", cmd)
		require.Contains(t, stderr, "Usage of "+cmd+":")
	}
}

func TestStaticGolden(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "static")
	require.Equal(t, exitOK, code, stderr)
	requireGolden(t, "static_mysql.golden", stdout)
	require.Equal(t, 9, strings.Count(stdout, "CREATE TABLE IF NOT EXISTS"))
	require.Contains(t, stdout, "CREATE TABLE IF NOT EXISTS chunk_manifest")
	require.NotContains(t, stdout, "-- 1 ACTIVE", "comments must be stripped from the DDL")
	require.True(t, strings.HasSuffix(stdout, ";\n"))
}

func TestStaticGoldenDBMatchesMySQL(t *testing.T) {
	t.Parallel()
	code, mysqlOut, stderr := runCLI(t, "static", "--dialect", "mysql")
	require.Equal(t, exitOK, code, stderr)
	code, goldenOut, stderr := runCLI(t, "static", "--dialect", "goldendb")
	require.Equal(t, exitOK, code, stderr)
	// The dialect name is the only difference until the GoldenDB spike lands
	// dedicated DDL (docs/ddl/goldendb/README.md).
	require.Contains(t, goldenOut, "dialect=goldendb")
	require.Equal(t, mysqlOut, strings.ReplaceAll(goldenOut, "goldendb", "mysql"))
}

// TestStaticGoldenPostgres pins the PostgreSQL static DDL script: no MySQL table
// options, VARCHAR instead of CHAR, standalone CREATE INDEX statements.
func TestStaticGoldenPostgres(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "static", "--dialect", "postgres")
	require.Equal(t, exitOK, code, stderr)
	requireGolden(t, "static_postgres.golden", stdout)
	require.Equal(t, 9, strings.Count(stdout, "CREATE TABLE IF NOT EXISTS"))
	require.Equal(t, 5, strings.Count(stdout, "CREATE INDEX IF NOT EXISTS"))
	require.NotContains(t, stdout, "ENGINE=")
	require.NotContains(t, stdout, "TINYINT")
	require.Contains(t, stdout, `COLLATE "C"`)
	require.Contains(t, stdout, "CONSTRAINT uk_app_name UNIQUE (name)")
	require.True(t, strings.HasSuffix(stdout, ";\n"))
}

// TestStaticDialectAliases checks that the PostgreSQL aliases select the same
// embedded directory.
func TestStaticDialectAliases(t *testing.T) {
	t.Parallel()
	_, pgOut, stderr := runCLI(t, "static", "--dialect", "postgres")
	require.Contains(t, pgOut, "dialect=postgres")
	for _, alias := range []string{"postgresql", "pg", "PostgreSQL"} {
		code, out, stderr := runCLI(t, "static", "--dialect", alias)
		require.Equal(t, exitOK, code, stderr)
		require.Equal(t, pgOut, out, "alias %q", alias)
	}
	require.Empty(t, stderr)
}

// TestPlanPostgresGolden pins the PostgreSQL day-table plan: the day-table
// indexes are separate statements whose names carry the day suffix, because
// PostgreSQL index names are schema-global.
func TestPlanPostgresGolden(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "plan", "--dialect", "postgres",
		"--from", "2025-01-31", "--days", "2", "--tz", "UTC")
	require.Equal(t, exitOK, code, stderr)
	requireGolden(t, "plan_postgres_utc_2days.golden", stdout)
	require.Equal(t, 2, strings.Count(stdout, "-- log_hot_"), "one header per log day table")
	require.Contains(t, stdout, "CREATE INDEX IF NOT EXISTS idx_log_hot_20250131_ts ON log_hot_20250131 (ts_us, id)")
	require.Contains(t, stdout, "CREATE INDEX IF NOT EXISTS idx_span_hot_20250201_status_start ON span_hot_20250201 (status, start_us)")
	require.NotContains(t, stdout, "ENGINE=")
	// The rendered template is executable as-is: every statement ends with ';'.
	require.True(t, strings.HasSuffix(stdout, ";\n"))
}

// TestPlanPostgresWithStatic checks the mixed plan (static DDL + day tables).
func TestPlanPostgresWithStatic(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "plan", "--dialect", "postgres",
		"--from", "2025-03-01", "--days", "1", "--tz", "UTC", "--kinds", "span", "--with-static")
	require.Equal(t, exitOK, code, stderr)
	require.Contains(t, stdout, "-- postgres/001_meta.sql")
	require.Contains(t, stdout, "CREATE TABLE IF NOT EXISTS sys_meta")
	require.Contains(t, stdout, "CREATE TABLE IF NOT EXISTS span_hot_20250301")
	require.NotContains(t, stdout, "log_hot_20250301")
}

// TestExpirePostgresQuotesIdentifiers checks that PostgreSQL DROP statements use
// double-quoted identifiers while MySQL/GoldenDB keep the bare form
// (TestExpireRangeGolden).
func TestExpirePostgresQuotesIdentifiers(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "expire", "--dialect", "postgres",
		"--keep-days", "7", "--today", "2025-01-20",
		"--from", "2025-01-01", "--to", "2025-01-15", "--tz", "UTC", "--kinds", "log")
	require.Equal(t, exitOK, code, stderr)
	require.Contains(t, stdout, "dialect=postgres")
	require.Contains(t, stdout, `DROP TABLE IF EXISTS "log_hot_20250112";`)
	require.NotContains(t, stdout, "DROP TABLE IF EXISTS log_hot_")
}

func TestPlanGolden(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "plan", "--from", "2025-01-31", "--days", "2", "--tz", "UTC")
	require.Equal(t, exitOK, code, stderr)
	requireGolden(t, "plan_utc_2days.golden", stdout)
	require.Equal(t, 2, strings.Count(stdout, "-- log_hot_"), "one header per log day table")
	require.Equal(t, 2, strings.Count(stdout, "-- span_hot_"))
	require.Contains(t, stdout, "CREATE TABLE IF NOT EXISTS log_hot_20250131")
	require.Contains(t, stdout, "CREATE TABLE IF NOT EXISTS log_hot_20250201")
	require.Contains(t, stdout, "CREATE TABLE IF NOT EXISTS span_hot_20250201")
}

func TestPlanWithStaticAndKinds(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "plan", "--from", "2025-03-01", "--days", "1", "--tz", "Asia/Shanghai", "--kinds", "span", "--with-static")
	require.Equal(t, exitOK, code, stderr)
	require.Contains(t, stdout, "-- mysql/001_meta.sql")
	require.Contains(t, stdout, "CREATE TABLE IF NOT EXISTS sys_meta")
	require.Contains(t, stdout, "CREATE TABLE IF NOT EXISTS span_hot_20250301")
	require.NotContains(t, stdout, "log_hot_20250301")
	require.Contains(t, stdout, "kinds=span")
}

func TestPlanUsesBucketTimezone(t *testing.T) {
	t.Parallel()
	// 2024-12-31T16:30Z is already 2025-01-01 in Asia/Shanghai.
	code, stdout, stderr := runCLI(t, "plan", "--from", "2025-01-01", "--days", "1",
		"--tz", "Asia/Shanghai", "--kinds", "log")
	require.Equal(t, exitOK, code, stderr)
	require.Contains(t, stdout, "CREATE TABLE IF NOT EXISTS log_hot_20250101")

	code, stdout, stderr = runCLI(t, "plan", "--from", "2024-12-31", "--days", "2",
		"--tz", "Asia/Shanghai", "--kinds", "log")
	require.Equal(t, exitOK, code, stderr)
	require.Contains(t, stdout, "CREATE TABLE IF NOT EXISTS log_hot_20241231")
	require.Contains(t, stdout, "CREATE TABLE IF NOT EXISTS log_hot_20250101")
}

func TestExpireRangeGolden(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "expire",
		"--keep-days", "7", "--today", "2025-01-20",
		"--from", "2025-01-01", "--to", "2025-01-15", "--tz", "UTC")
	require.Equal(t, exitOK, code, stderr)
	requireGolden(t, "expire_range_utc.golden", stdout)
	// cutoff 2025-01-13: 12 expired days x 2 kinds.
	require.Equal(t, 24, strings.Count(stdout, "DROP TABLE IF EXISTS "))
	require.NotContains(t, stdout, "log_hot_20250113;")
	require.Contains(t, stdout, "DROP TABLE IF EXISTS log_hot_20250112;")
	require.Contains(t, stdout, "DROP TABLE IF EXISTS span_hot_20250101;")
}

func TestExpireNothingToDrop(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "expire",
		"--keep-days", "7", "--today", "2025-01-20",
		"--from", "2025-01-13", "--to", "2025-01-20", "--tz", "UTC")
	require.Equal(t, exitOK, code, stderr)
	require.Contains(t, stdout, "-- nothing to drop")
	require.Zero(t, strings.Count(stdout, "DROP TABLE"))
}

func TestExpireKindsFilter(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "expire",
		"--keep-days", "0", "--today", "2025-01-02",
		"--from", "2025-01-01", "--to", "2025-01-01", "--kinds", "span", "--tz", "UTC")
	require.Equal(t, exitOK, code, stderr)
	require.Contains(t, stdout, "DROP TABLE IF EXISTS span_hot_20250101;")
	require.NotContains(t, stdout, "log_hot_20250101")
}

func TestExpireKeepsTodayWhenKeepDaysZero(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := runCLI(t, "expire",
		"--keep-days", "0", "--today", "2025-01-02",
		"--from", "2025-01-02", "--to", "2025-01-02", "--tz", "UTC")
	require.Equal(t, exitOK, code, stderr)
	require.Contains(t, stdout, "-- nothing to drop")
}

func TestCheckGoldenWithoutDatabase(t *testing.T) {
	t.Parallel()
	// A dial failure is an error (exit 1), not "missing tables".
	code, stdout, stderr := runCLI(t, "check", "--dsn", "u:p@tcp(127.0.0.1:1)/nodb", "--today", "2025-01-20")
	require.Equal(t, exitError, code)
	require.Empty(t, stdout)
	require.Contains(t, stderr, "check:")
}

func TestArgumentErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		args []string
		want string
	}{
		{name: "plan without from", args: []string{"plan", "--days", "1"}, want: "--from is required"},
		{name: "plan without days", args: []string{"plan", "--from", "2025-01-01"}, want: "--days must be in 1..400"},
		{name: "plan zero days", args: []string{"plan", "--from", "2025-01-01", "--days", "0"}, want: "--days must be in 1..400"},
		{name: "plan too many days", args: []string{"plan", "--from", "2025-01-01", "--days", "401"}, want: "--days must be in 1..400"},
		{name: "plan bad from", args: []string{"plan", "--from", "2025-1-1", "--days", "1"}, want: "invalid --from"},
		{name: "plan equals from is ok for parse", args: []string{"plan", "--from", "20250101", "--days", "1"}, want: "invalid --from"},
		{name: "plan bad tz", args: []string{"plan", "--from", "2025-01-01", "--days", "1", "--tz", "Mars/Olympus"}, want: "unknown time zone"},
		{name: "plan bad dialect", args: []string{"plan", "--from", "2025-01-01", "--days", "1", "--dialect", "oracle"}, want: "unknown dialect"},
		{name: "plan bad kinds", args: []string{"plan", "--from", "2025-01-01", "--days", "1", "--kinds", "log,traces"}, want: `unknown kind "traces"`},
		{name: "plan empty kinds", args: []string{"plan", "--from", "2025-01-01", "--days", "1", "--kinds", " , "}, want: "no day-table kind selected"},
		{name: "plan extra arg", args: []string{"plan", "--from", "2025-01-01", "--days", "1", "extra"}, want: `unexpected argument "extra"`},
		{name: "plan unknown flag", args: []string{"plan", "--nope"}, want: "flag provided but not defined"},
		{name: "static bad dialect", args: []string{"static", "--dialect", "oracle"}, want: "unknown dialect"},
		{name: "static extra arg", args: []string{"static", "extra"}, want: `unexpected argument "extra"`},
		{name: "expire without keep-days", args: []string{"expire", "--dsn", "u:p@tcp(h:3306)/db"}, want: "--keep-days is required"},
		{name: "expire negative keep-days", args: []string{"expire", "--keep-days", "-1", "--dsn", "u:p@tcp(h:3306)/db"}, want: "--keep-days is required"},
		{name: "expire with dsn and range", args: []string{"expire", "--keep-days", "7", "--dsn", "u:p@tcp(h:3306)/db", "--from", "2025-01-01", "--to", "2025-01-02"}, want: "mutually exclusive"},
		{name: "expire without source", args: []string{"expire", "--keep-days", "7"}, want: "either --dsn or both --from and --to"},
		{name: "expire only from", args: []string{"expire", "--keep-days", "7", "--from", "2025-01-01"}, want: "either --dsn or both --from and --to"},
		{name: "expire inverted range", args: []string{"expire", "--keep-days", "7", "--from", "2025-01-02", "--to", "2025-01-01"}, want: "is before --from"},
		{name: "expire bad today", args: []string{"expire", "--keep-days", "7", "--today", "yesterday", "--from", "2025-01-01", "--to", "2025-01-02"}, want: "invalid date"},
		{name: "check without dsn", args: []string{"check"}, want: "--dsn is required"},
		{name: "check negative lookahead", args: []string{"check", "--dsn", "u:p@tcp(h:3306)/db", "--lookahead", "-1"}, want: "--lookahead must be in 0..30"},
		{name: "check huge lookahead", args: []string{"check", "--dsn", "u:p@tcp(h:3306)/db", "--lookahead", "31"}, want: "--lookahead must be in 0..30"},
		{name: "check extra arg", args: []string{"check", "--dsn", "u:p@tcp(h:3306)/db", "extra"}, want: `unexpected argument "extra"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			code, stdout, stderr := runCLI(t, c.args...)
			require.Equal(t, exitUsage, code, "stderr: %s", stderr)
			require.Empty(t, stdout)
			require.Contains(t, stderr, c.want)
		})
	}
}

func TestParseKinds(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in      string
		want    []string
		wantErr bool
	}{
		{in: "", want: []string{"log", "span"}},
		{in: "log", want: []string{"log"}},
		{in: "span", want: []string{"span"}},
		{in: "span,log", want: []string{"log", "span"}},
		{in: " LOG , span ", want: []string{"log", "span"}},
		{in: "log,log", want: []string{"log"}},
		{in: "log,", want: []string{"log"}},
		{in: ",", wantErr: true},
		{in: "traces", wantErr: true},
	}
	for _, c := range cases {
		got, err := parseKinds(c.in)
		if c.wantErr {
			require.Error(t, err, "input %q", c.in)
			continue
		}
		require.NoError(t, err, "input %q", c.in)
		names := make([]string, len(got))
		for i, k := range got {
			names[i] = k.name
		}
		require.Equal(t, c.want, names)
	}
}

func TestParseDay(t *testing.T) {
	t.Parallel()
	loc := time.UTC
	now := time.Date(2025, 6, 15, 23, 30, 0, 0, loc)

	day, err := parseDay("2025-01-01", loc, now)
	require.NoError(t, err)
	require.Equal(t, time.Date(2025, 1, 1, 0, 0, 0, 0, loc), day)

	day, err = parseDay("", loc, now)
	require.NoError(t, err)
	require.Equal(t, time.Date(2025, 6, 15, 0, 0, 0, 0, loc), day)

	_, err = parseDay("2025-13-01", loc, now)
	require.Error(t, err)
	_, err = parseDay("01/02/2025", loc, now)
	require.Error(t, err)
}

func TestLoadLocation(t *testing.T) {
	t.Parallel()
	loc, err := loadLocation("")
	require.NoError(t, err)
	require.Equal(t, time.UTC, loc)
	loc, err = loadLocation("UTC")
	require.NoError(t, err)
	require.Equal(t, time.UTC, loc)
	loc, err = loadLocation("Asia/Shanghai")
	require.NoError(t, err)
	require.Equal(t, "Asia/Shanghai", loc.String())
	_, err = loadLocation("Nowhere/Special")
	require.Error(t, err)
}

func TestExpiredFromExisting(t *testing.T) {
	t.Parallel()
	names := []string{
		"sys_meta",
		"log_hot_20250101",
		"span_hot_20250101",
		"log_hot_20250113",
		"span_hot_20250113",
		"log_hot_20250120",
		"log_hot_notaday",
		"metrics_hot_20250101",
	}
	kinds, err := parseKinds("")
	require.NoError(t, err)

	got := expiredFromExisting(names, kinds, "20250113")
	require.Equal(t, []string{
		"log_hot_20250101", "span_hot_20250101",
	}, got)

	logKinds, err := parseKinds("log")
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250101"}, expiredFromExisting(names, logKinds, "20250113"))
	require.Empty(t, expiredFromExisting(names, kinds, "20250101"))
}

func TestExpiredFromRange(t *testing.T) {
	t.Parallel()
	kinds, err := parseKinds("")
	require.NoError(t, err)
	from := time.Date(2025, 1, 30, 0, 0, 0, 0, time.UTC)
	to := time.Date(2025, 2, 2, 0, 0, 0, 0, time.UTC)

	got := expiredFromRange(from, to, kinds, time.UTC, "20250202")
	require.Equal(t, []string{
		"log_hot_20250130", "span_hot_20250130",
		"log_hot_20250131", "span_hot_20250131",
		"log_hot_20250201", "span_hot_20250201",
	}, got)

	require.Empty(t, expiredFromRange(from, to, kinds, time.UTC, "20250130"))
}
