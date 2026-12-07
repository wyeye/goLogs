package migrations

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
)

// pgTestDBName is this package's isolated database for the PostgreSQL
// integration test. It is created and dropped by the test.
const pgTestDBName = "golog_test_pgddl"

// pgTestDSN returns the root DSN of the PostgreSQL test server and skips the
// test when it is not configured.
func pgTestDSN(t *testing.T) string {
	t.Helper()
	root := os.Getenv("GOLOG_TEST_PG_ROOT_DSN")
	if strings.TrimSpace(root) == "" {
		t.Skip("GOLOG_TEST_PG_ROOT_DSN not set; skipping PostgreSQL integration test")
	}
	return root
}

// newPGTestDB creates pgTestDBName from scratch on the PostgreSQL test server,
// connects to it and drops it when the test ends. The database is deliberately
// created with the server default (locale aware) collation, so a passing test
// proves that the DDL's explicit COLLATE "C" — and not the cluster default —
// provides the utf8mb4_bin semantics.
func newPGTestDB(t *testing.T) *sql.DB {
	t.Helper()
	root := pgTestDSN(t)
	adminCfg, err := pgx.ParseConfig(root)
	require.NoError(t, err)
	admin := stdlib.OpenDB(*adminCfg)
	defer func() { _ = admin.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+pgTestDBName+" WITH (FORCE)")
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+pgTestDBName)
	require.NoError(t, err)
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		a := stdlib.OpenDB(*adminCfg)
		defer func() { _ = a.Close() }()
		_, _ = a.ExecContext(cctx, "DROP DATABASE IF EXISTS "+pgTestDBName+" WITH (FORCE)")
	})

	testCfg := adminCfg.Copy()
	testCfg.Database = pgTestDBName
	db := stdlib.OpenDB(*testCfg)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, db.PingContext(ctx))
	return db
}

// execDDL executes every statement of a rendered DDL script.
func execDDL(t *testing.T, db *sql.DB, script string) int {
	t.Helper()
	ctx := context.Background()
	stmts := SplitStatements(script)
	require.NotEmpty(t, stmts)
	for _, stmt := range stmts {
		_, err := db.ExecContext(ctx, strings.TrimSuffix(strings.TrimSpace(stmt), ";"))
		require.NoErrorf(t, err, "statement failed: %s", stmt)
	}
	return len(stmts)
}

// pgDDLScripts returns the static DDL followed by both rendered day tables for
// day (YYYYMMDD), i.e. everything a DBA has to execute for one day.
func pgDDLScripts(t *testing.T, day string) []string {
	t.Helper()
	files, err := Static(DirPostgres)
	require.NoError(t, err)
	out := make([]string, 0, len(files)+2)
	for _, f := range files {
		out = append(out, f.SQL)
	}
	for _, kind := range []string{KindLog, KindSpan} {
		ddl, err := RenderDayTableSQL(DirPostgres, kind, day)
		require.NoError(t, err)
		out = append(out, ddl)
	}
	return out
}

// TestPostgresDDLIntegration executes the whole PostgreSQL DDL on a real server
// and checks the semantics the MySQL DDL guarantees with utf8mb4_bin and CHAR(n).
func TestPostgresDDLIntegration(t *testing.T) {
	db := newPGTestDB(t)
	ctx := context.Background()
	const day = "20250101"
	scripts := pgDDLScripts(t, day)

	// 1. The DDL executes and is idempotent (CREATE TABLE/INDEX IF NOT EXISTS).
	for _, script := range scripts {
		execDDL(t, db, script)
	}
	for _, script := range scripts {
		execDDL(t, db, script) // second run must not fail
	}

	// 2. Every static table exists in the current schema.
	wantTables, err := StaticTableNames(DirPostgres)
	require.NoError(t, err)
	wantTables = append(wantTables, "log_hot_"+day, "span_hot_"+day)
	var gotTables []string
	rows, err := db.QueryContext(ctx, `SELECT table_name FROM information_schema.tables
WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' ORDER BY table_name`)
	require.NoError(t, err)
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		gotTables = append(gotTables, name)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.ElementsMatch(t, wantTables, gotTables)

	// 3. Every index exists, including the day-table indexes whose name carries
	// the day suffix, and re-running the DDL did not create duplicates.
	rows, err = db.QueryContext(ctx,
		`SELECT indexname FROM pg_indexes WHERE schemaname = current_schema()`)
	require.NoError(t, err)
	gotIndexes := make(map[string]int)
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		gotIndexes[name]++
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	for _, name := range []string{
		"idx_app_key_app", "idx_usage_hourly_app_hour",
		"idx_chunk_manifest_scan", "idx_chunk_manifest_scan_all", "idx_chunk_manifest_state_updated",
		// day tables: schema-global names, hence the day suffix
		"idx_log_hot_" + day + "_ts", "idx_log_hot_" + day + "_svc_ts", "idx_log_hot_" + day + "_trace",
		"idx_span_hot_" + day + "_start", "idx_span_hot_" + day + "_svc_start",
		"idx_span_hot_" + day + "_root_start", "idx_span_hot_" + day + "_status_start",
		// unique keys keep their MySQL name
		"uk_app_name", "uk_key_hash", "uk_service_app_name", "uk_rule_prio", "uk_retention_scope",
	} {
		require.Equal(t, 1, gotIndexes[name], "index %s must exist exactly once", name)
	}

	// The required secondary index name (migrations.RequiredIndexes) resolves to
	// the name the DDL declares.
	for _, idx := range RequiredIndexesFor(DirPostgres) {
		require.Equal(t, 1, gotIndexes[idx.Name], "required index %s must exist exactly once", idx.Name)
	}

	// 4. No CHAR(n) pads: '' stays 0 bytes and round-trips.
	_, err = db.ExecContext(ctx, `INSERT INTO span_hot_`+day+`
 (trace_id, span_id, parent_span_id, service, name, start_us, duration_us, recv_us)
 VALUES ('', '', '', 'svc', 'root', 1, 2, 3)`)
	require.NoError(t, err)
	var traceID, parentSpanID string
	var traceLen, parentLen int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT trace_id, parent_span_id, octet_length(trace_id), octet_length(parent_span_id)
   FROM span_hot_`+day).Scan(&traceID, &parentSpanID, &traceLen, &parentLen))
	require.Equal(t, "", traceID, "trace_id must not be space padded")
	require.Equal(t, "", parentSpanID, "parent_span_id must not be space padded")
	require.Zero(t, traceLen)
	require.Zero(t, parentLen)
	// The log day table's trace_id/span_id defaults behave the same.
	_, err = db.ExecContext(ctx, `INSERT INTO log_hot_`+day+`
 (id, ts_us, recv_us, level, service, message) VALUES (1, 2, 3, 30, 'svc', 'hello')`)
	require.NoError(t, err)
	var logTraceID, logSpanID string
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT trace_id, span_id FROM log_hot_`+day+` WHERE id = 1`).Scan(&logTraceID, &logSpanID))
	require.Equal(t, "", logTraceID)
	require.Equal(t, "", logSpanID)

	// 5. Key columns use COLLATE "C": catalog check plus byte-order behaviour.
	var collations []string
	rows, err = db.QueryContext(ctx, `SELECT DISTINCT collation_name FROM information_schema.columns
WHERE table_schema = current_schema()
  AND ((table_name = 'chunk_manifest' AND column_name IN ('segment_id', 'service'))
    OR (table_name = 'app_key' AND column_name = 'key_hash')
    OR (table_name = 'span_hot_`+day+`' AND column_name IN ('trace_id', 'span_id', 'parent_span_id')))
ORDER BY collation_name`)
	require.NoError(t, err)
	for rows.Next() {
		var name sql.NullString
		require.NoError(t, rows.Scan(&name))
		collations = append(collations, name.String)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Equal(t, []string{"C"}, collations, "key columns must be COLLATE \"C\"")

	// Byte order, not locale order: 'B' (0x42) sorts before 'a' (0x61) under "C".
	// The contrast with the database default collation only exists when the
	// cluster locale is not already byte ordered (it is "C" or "C.UTF-8" on some
	// images); the assertions below hold either way.
	var localeBeforeA, cBeforeA bool
	require.NoError(t, db.QueryRowContext(ctx, `SELECT 'a' < 'B'`).Scan(&localeBeforeA))
	require.NoError(t, db.QueryRowContext(ctx, `SELECT 'a' COLLATE "C" < 'B'`).Scan(&cBeforeA))
	require.False(t, cBeforeA, "COLLATE \"C\" must order by bytes (uppercase first)")
	if !localeBeforeA {
		t.Log("test database default collation is already byte ordered; " +
			"the COLLATE \"C\" contrast is not observable on this cluster")
	}

	_, err = db.ExecContext(ctx, `INSERT INTO span_hot_`+day+`
 (trace_id, span_id, service, name, start_us, duration_us, recv_us)
 VALUES ('a', 'a', 'svc', 'n', 1, 1, 1), ('B', 'B', 'svc', 'n', 1, 1, 1)`)
	require.NoError(t, err)
	var first string
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT trace_id FROM span_hot_`+day+` WHERE trace_id <> '' ORDER BY trace_id LIMIT 1`).Scan(&first))
	require.Equal(t, "B", first, "the column collation must order by bytes (uppercase first)")

	// 6. Unique keys are case sensitive (utf8mb4_bin equivalent): 'Foo' and 'foo'
	// are different app names, but a repeated 'foo' is rejected.
	_, err = db.ExecContext(ctx, `INSERT INTO app (id, name, created_us, updated_us) VALUES (1, 'Foo', 0, 0)`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `INSERT INTO app (id, name, created_us, updated_us) VALUES (2, 'foo', 0, 0)`)
	require.NoError(t, err, "a case-different name must not violate uk_app_name")
	_, err = db.ExecContext(ctx, `INSERT INTO app (id, name, created_us, updated_us) VALUES (3, 'foo', 0, 0)`)
	require.Error(t, err, "an identical name must violate uk_app_name")
	require.Contains(t, err.Error(), "duplicate key")

	// 7. Column widths match the MySQL DDL (application level limits depend on
	// them) and fixed-width columns are VARCHAR, never CHAR.
	widths := map[string]int{
		"chunk_manifest.segment_id":    64,
		"chunk_manifest.s3_key":        512,
		"app_key.key_hash":             64,
		"app_key.key_prefix":           16,
		"log_hot_" + day + ".trace_id": 32,
	}
	for column, want := range widths {
		table, col, ok := strings.Cut(column, ".")
		require.True(t, ok)
		var typ string
		var maxLen int
		require.NoError(t, db.QueryRowContext(ctx, `SELECT data_type, character_maximum_length
FROM information_schema.columns
WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2`, table, col).Scan(&typ, &maxLen))
		require.Equal(t, "character varying", typ, "%s must be VARCHAR, not CHAR", column)
		require.Equal(t, want, maxLen, "%s width", column)
	}

	// 8. The static upgrade steps (RequiredColumns/RequiredIndexes) are no-ops on
	// a fresh database: every column and index they would add already exists.
	for _, col := range RequiredColumns() {
		var n int
		require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.columns
WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2`,
			col.Table, col.Name).Scan(&n))
		require.Equal(t, 1, n, "column %s.%s must exist in the fresh DDL", col.Table, col.Name)
		// The dialect-aware ADD COLUMN is valid SQL and idempotent, so running it
		// even though the column exists must succeed.
		stmt := col.AddColumnSQLFor(DirPostgres)
		require.Contains(t, stmt, "ADD COLUMN IF NOT EXISTS")
		_, err := db.ExecContext(ctx, stmt)
		require.NoErrorf(t, err, "ADD COLUMN IF NOT EXISTS must be valid: %s", stmt)
	}
}

// TestPostgresDDLRejectsUnportableSpellings is a fast, database-free guard: the
// PostgreSQL DDL must not contain the MySQL spellings that change semantics.
func TestPostgresDDLRejectsUnportableSpellings(t *testing.T) {
	t.Parallel()
	for _, script := range pgDDLScripts(t, "20250101") {
		flat := StripComments(script)
		require.NotRegexp(t, `(?i)\bCHAR\s*\(`, flat, "CHAR(n) pads with spaces")
		require.NotRegexp(t, `(?i)\bTINYINT\b`, flat)
		require.NotRegexp(t, `(?i)\bUNSIGNED\b`, flat)
		require.NotContains(t, flat, "`", "backtick identifiers are MySQL only")
		// Inline MySQL index syntax is not valid PostgreSQL.
		require.NotRegexp(t, `(?im)^\s+(UNIQUE\s+)?KEY\s+\w+\s*\(`, flat)
		require.NotRegexp(t, `(?im)^\s+KEY\s+\w+\s*\(`, flat)
	}
}
