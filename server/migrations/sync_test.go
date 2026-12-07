package migrations

import (
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// docsDDLDir returns the path of docs/ddl/<dir> relative to this test file, or
// ok=false when the repository layout is not available (e.g. an installed copy).
func docsDDLDir(t *testing.T, dir string) (string, bool) {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", false
	}
	// <repo>/server/migrations/sync_test.go -> <repo>/docs/ddl/<dir>
	path := filepath.Join(filepath.Dir(file), "..", "..", "docs", "ddl", dir)
	if st, err := os.Stat(path); err != nil || !st.IsDir() {
		return "", false
	}
	abs, err := filepath.Abs(path)
	require.NoError(t, err)
	return abs, true
}

// docsSource maps an embedded dialect directory to the docs/ddl directory it is
// a byte-identical copy of. GoldenDB currently shares the MySQL DDL (it waits
// for the M0 compatibility spike, docs/ddl/goldendb/README.md).
var docsSource = []struct{ embedded, docs string }{
	{embedded: DirMySQL, docs: DirMySQL},
	{embedded: DirGoldenDB, docs: DirMySQL},
	{embedded: DirPostgres, docs: DirPostgres},
}

// TestEmbeddedDDLMatchesDocs keeps server/migrations/{mysql,goldendb,postgres}
// byte identical to docs/ddl, the single source of truth for the schema. When
// the docs change, copy them over:
//
//	cp docs/ddl/mysql/*.sql docs/ddl/mysql/*.tmpl server/migrations/mysql/
//	cp docs/ddl/mysql/*.sql docs/ddl/mysql/*.tmpl server/migrations/goldendb/
//	cp docs/ddl/postgres/*.sql docs/ddl/postgres/*.tmpl server/migrations/postgres/
func TestEmbeddedDDLMatchesDocs(t *testing.T) {
	t.Parallel()
	embedded := 0
	for _, c := range docsSource {
		docsDir, ok := docsDDLDir(t, c.docs)
		if !ok {
			t.Skipf("docs/ddl/%s not found; skipping docs-sync test", c.docs)
		}
		entries, err := os.ReadDir(docsDir)
		require.NoError(t, err)
		require.NotEmpty(t, entries)

		found := 0
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			name := e.Name()
			if filepath.Ext(name) != ".sql" && filepath.Ext(name) != ".tmpl" {
				continue
			}
			want, err := os.ReadFile(filepath.Join(docsDir, name))
			require.NoError(t, err)
			path := c.embedded + "/" + name
			got, err := FS.ReadFile(path)
			require.NoErrorf(t, err, "missing embedded copy %s (copy it from docs/ddl/%s/%s)", path, c.docs, name)
			require.Equalf(t, string(want), string(got),
				"%s drifted from docs/ddl/%s/%s", path, c.docs, name)
			found++
			embedded++
		}
		require.Equal(t, 3, found, "docs/ddl/%s must ship 001_meta.sql + two day-table templates", c.docs)
	}
	require.GreaterOrEqual(t, embedded, 9, "expected at least three files in three dialect directories")
}

// schemaShape is the dialect-independent structure of a schema: table names,
// column names and the indexed column sets (index names are deliberately NOT
// compared: PostgreSQL index names embed the table name because they are
// schema-global, MySQL's do not).
type schemaShape struct {
	tables  []string
	cols    map[string][]string
	indexes map[string][]string
}

// indexShape renders "unique:col1,col2" / "index:col1,col2", the comparable form
// of one index.
func indexShape(idx Index) string {
	kind := "index:"
	if idx.Unique {
		kind = "unique:"
	}
	out := kind
	for i, c := range idx.Columns {
		if i > 0 {
			out += ","
		}
		out += c
	}
	return out
}

// schemaShapeOf parses the static DDL plus both day-table templates of dialect
// into a schemaShape. The same day is rendered for every dialect so the day
// table names match.
func schemaShapeOf(t *testing.T, dialect string) schemaShape {
	t.Helper()
	var scripts []string
	files, err := Static(dialect)
	require.NoError(t, err)
	for _, f := range files {
		scripts = append(scripts, f.SQL)
	}
	for _, kind := range []string{KindLog, KindSpan} {
		tmpl, err := DayTableTemplate(dialect, kind)
		require.NoError(t, err)
		rendered, err := RenderDayTable(tmpl, "20250101")
		require.NoError(t, err)
		scripts = append(scripts, rendered)
	}

	shape := schemaShape{cols: map[string][]string{}, indexes: map[string][]string{}}
	for _, script := range scripts {
		for _, stmt := range SplitStatements(script) {
			table, body, ok := splitCreateTable(StripComments(stmt))
			if !ok {
				continue
			}
			shape.tables = append(shape.tables, table)
			shape.cols[table] = ParseTableColumns(body)
		}
		for _, idx := range ParseIndexes(dialect, script) {
			shape.indexes[idx.Table] = append(shape.indexes[idx.Table], indexShape(idx))
		}
	}
	for table := range shape.indexes {
		sort.Strings(shape.indexes[table])
	}
	return shape
}

// TestPostgresMatchesMySQLStructure is the drift guard between the dialects: the
// PostgreSQL DDL is a per-column translation of the MySQL one, so every table,
// column and indexed column set must match (types, table options and index names
// may differ, see docs/ddl/postgres/README.md).
func TestPostgresMatchesMySQLStructure(t *testing.T) {
	t.Parallel()
	mysql := schemaShapeOf(t, DirMySQL)
	pg := schemaShapeOf(t, DirPostgres)

	require.Equal(t, mysql.tables, pg.tables, "the dialect DDLs must create the same tables")
	for _, table := range mysql.tables {
		require.Equal(t, mysql.cols[table], pg.cols[table], "table %s: column sets must match", table)
	}
	require.Equal(t, mysql.indexes, pg.indexes,
		"the dialects must index the same columns (index names may differ)")
}

// TestPostgresDDLTranslationRules pins the traps documented in
// docs/ddl/postgres/README.md for every embedded PostgreSQL file.
func TestPostgresDDLTranslationRules(t *testing.T) {
	t.Parallel()
	files, err := Static(DirPostgres)
	require.NoError(t, err)
	var scripts []string
	for _, f := range files {
		scripts = append(scripts, f.SQL)
	}
	for _, kind := range []string{KindLog, KindSpan} {
		tmpl, err := DayTableTemplate(DirPostgres, kind)
		require.NoError(t, err)
		scripts = append(scripts, tmpl)
	}
	for _, script := range scripts {
		flat := StripComments(script)
		upper := strings.ToUpper(flat)
		require.NotContains(t, upper, "ENGINE=", "no MySQL table options")
		require.NotContains(t, upper, "CHARSET", "no MySQL table options")
		require.NotContains(t, upper, "TINYINT", "TINYINT has no PostgreSQL equivalent")
		require.NotContains(t, upper, "AUTO_INCREMENT", "IDs are application generated")
		require.NotContains(t, upper, "UNSIGNED", "PostgreSQL has no UNSIGNED")
		// CHAR(n) pads with spaces; every fixed-width string column must be VARCHAR.
		require.NotRegexp(t, `(?i)\bCHAR\s*\(`, flat)
	}

	// Every key/indexed string column carries COLLATE "C" (utf8mb4_bin equivalent).
	all := files[0].SQL
	for _, col := range []string{
		"meta_key", "name", "key_hash", "service", "instance", "node_id", "segment_id",
	} {
		require.Regexp(t, `(?m)^\s+`+col+`\s+\w+\([0-9]+\)\s+COLLATE "C"`, all,
			"key column %s must use COLLATE \"C\"", col)
	}
	// Day tables: the index columns are the string columns of the hot tables.
	logTmpl, spanTmpl, err := DayTableTemplates(DirPostgres)
	require.NoError(t, err)
	for _, col := range []string{"service", "trace_id", "span_id"} {
		require.Regexp(t, `(?m)^\s+`+col+`\s+\w+\([0-9]+\)\s+COLLATE "C"`, logTmpl,
			"log_hot key column %s must use COLLATE \"C\"", col)
	}
	for _, col := range []string{"trace_id", "span_id", "parent_span_id", "service"} {
		require.Regexp(t, `(?m)^\s+`+col+`\s+\w+\([0-9]+\)\s+COLLATE "C"`, spanTmpl,
			"span_hot key column %s must use COLLATE \"C\"", col)
	}
}
