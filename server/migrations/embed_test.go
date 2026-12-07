package migrations

import (
	"strings"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"
)

func TestNormalizeDialect(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "", want: DirMySQL},
		{in: "mysql", want: DirMySQL},
		{in: "MySQL", want: DirMySQL},
		{in: " goldendb ", want: DirGoldenDB},
		{in: "GoldenDB", want: DirGoldenDB},
		{in: "postgres", want: DirPostgres},
		{in: "PostgreSQL", want: DirPostgres},
		{in: " pg ", want: DirPostgres},
		{in: "oracle", wantErr: true},
	}
	for _, c := range cases {
		got, err := NormalizeDialect(c.in)
		if c.wantErr {
			require.Error(t, err, "input %q", c.in)
			continue
		}
		require.NoError(t, err, "input %q", c.in)
		require.Equal(t, c.want, got)
	}
}

// allDialectDirs is every dialect directory with an embedded DDL copy.
var allDialectDirs = []string{DirMySQL, DirGoldenDB, DirPostgres}

func TestStaticOrderedAndComplete(t *testing.T) {
	t.Parallel()
	for _, dialect := range allDialectDirs {
		files, err := Static(dialect)
		require.NoError(t, err)
		require.Len(t, files, 1)
		require.Equal(t, "001_meta.sql", files[0].Name)
		require.Equal(t, dialect+"/001_meta.sql", files[0].Path)
		require.Contains(t, files[0].SQL, "CREATE TABLE IF NOT EXISTS sys_meta")
	}
}

func TestStaticRejectsUnknownDialect(t *testing.T) {
	t.Parallel()
	_, err := Static("oracle")
	require.Error(t, err)
}

func TestStaticTableNames(t *testing.T) {
	t.Parallel()
	want := []string{
		"sys_meta", "app", "app_key", "service", "service_instance",
		"sampling_rule", "retention_policy", "usage_hourly", "chunk_manifest",
	}
	for _, dialect := range allDialectDirs {
		got, err := StaticTableNames(dialect)
		require.NoError(t, err)
		require.Equal(t, want, got, "dialect %s", dialect)
	}
}

func TestSplitStatements(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   string
		want []string
	}{
		{
			name: "empty",
			in:   "",
			want: nil,
		},
		{
			name: "only comments",
			in:   "-- hello\n-- world\n",
			want: nil,
		},
		{
			name: "two statements",
			in:   "CREATE TABLE a (x INT);\nCREATE TABLE b (y INT);\n",
			want: []string{"CREATE TABLE a (x INT);", "CREATE TABLE b (y INT);"},
		},
		{
			name: "semicolon inside string literal",
			in:   "INSERT INTO a VALUES ('x;y');\nINSERT INTO a VALUES ('z');",
			want: []string{"INSERT INTO a VALUES ('x;y');", "INSERT INTO a VALUES ('z');"},
		},
		{
			name: "semicolon inside quoted identifier",
			in:   "CREATE TABLE `a;b` (x INT);",
			want: []string{"CREATE TABLE `a;b` (x INT);"},
		},
		{
			name: "semicolon inside line comment",
			in:   "-- drop everything; really\nCREATE TABLE a (x INT);\n",
			want: []string{"-- drop everything; really\nCREATE TABLE a (x INT);"},
		},
		{
			name: "semicolon inside block comment",
			in:   "/* a; b */ CREATE TABLE a (x INT);",
			want: []string{"/* a; b */ CREATE TABLE a (x INT);"},
		},
		{
			name: "trailing comment after last statement is dropped",
			in:   "CREATE TABLE a (x INT);\n-- tail comment\n",
			want: []string{"CREATE TABLE a (x INT);"},
		},
		{
			name: "missing trailing semicolon",
			in:   "CREATE TABLE a (x INT)",
			want: []string{"CREATE TABLE a (x INT);"},
		},
		{
			name: "escaped single quote",
			in:   "INSERT INTO a VALUES ('it\\'s;ok');",
			want: []string{"INSERT INTO a VALUES ('it\\'s;ok');"},
		},
		{
			name: "doubled single quote",
			in:   "INSERT INTO a VALUES ('it''s;ok');",
			want: []string{"INSERT INTO a VALUES ('it''s;ok');"},
		},
		{
			name: "hash comment",
			in:   "# a; b\nSELECT 1;",
			want: []string{"# a; b\nSELECT 1;"},
		},
		{
			// PostgreSQL: COLLATE "C" and double-quoted identifiers must not end
			// the statement, and "--" inside a quoted identifier is not a comment.
			name: "postgres collate and quoted identifiers",
			in:   "CREATE TABLE t (a VARCHAR(8) COLLATE \"C\" NOT NULL DEFAULT '');\nCREATE INDEX IF NOT EXISTS idx_t_a ON t (a);\n",
			want: []string{
				"CREATE TABLE t (a VARCHAR(8) COLLATE \"C\" NOT NULL DEFAULT '');",
				"CREATE INDEX IF NOT EXISTS idx_t_a ON t (a);",
			},
		},
		{
			name: "postgres quoted identifier containing a semicolon and dashes",
			in:   "CREATE TABLE \"we;ird--t\" (a INT);",
			want: []string{"CREATE TABLE \"we;ird--t\" (a INT);"},
		},
		{
			name: "postgres doubled double quote",
			in:   "CREATE TABLE \"a\"\"b\" (a INT);",
			want: []string{"CREATE TABLE \"a\"\"b\" (a INT);"},
		},
		{
			name: "postgres constraint unique",
			in:   "CREATE TABLE t (a INT, b INT, CONSTRAINT uk_t UNIQUE (a, b));",
			want: []string{"CREATE TABLE t (a INT, b INT, CONSTRAINT uk_t UNIQUE (a, b));"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, c.want, SplitStatements(c.in))
		})
	}
}

func TestSplitStatementsOnStaticDDL(t *testing.T) {
	t.Parallel()
	files, err := Static(DirMySQL)
	require.NoError(t, err)
	stmts := SplitStatements(files[0].SQL)
	require.Len(t, stmts, 9, "every CREATE TABLE statement becomes one statement")
	for _, stmt := range stmts {
		require.True(t, strings.HasSuffix(stmt, ";"), "statement must end with ';': %q", stmt)
		require.Contains(t, strings.ToUpper(stmt), "CREATE TABLE IF NOT EXISTS")
	}
}

// TestSplitStatementsOnPostgresDDL checks the PostgreSQL script: the CREATE
// TABLE statements (inline CONSTRAINT ... UNIQUE, COLLATE "C") plus the
// standalone CREATE INDEX statements.
func TestSplitStatementsOnPostgresDDL(t *testing.T) {
	t.Parallel()
	files, err := Static(DirPostgres)
	require.NoError(t, err)
	stmts := SplitStatements(files[0].SQL)
	require.Len(t, stmts, 9+5, "9 CREATE TABLE + 5 CREATE INDEX statements")
	creates, indexes := 0, 0
	for _, stmt := range stmts {
		require.True(t, strings.HasSuffix(stmt, ";"), "statement must end with ';': %q", stmt)
		upper := strings.ToUpper(stmt)
		switch {
		case strings.Contains(upper, "CREATE TABLE IF NOT EXISTS"):
			creates++
			require.NotContains(t, upper, "ENGINE=", "PostgreSQL has no table options")
		case strings.Contains(upper, "CREATE INDEX IF NOT EXISTS"):
			indexes++
		default:
			require.Failf(t, "unexpected statement", "%q", stmt)
		}
	}
	require.Equal(t, 9, creates)
	require.Equal(t, 5, indexes)
}

func TestStripComments(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   string
		want string
	}{
		{name: "line comment", in: "-- x\nSELECT 1", want: "SELECT 1"},
		{name: "inline comment", in: "SELECT 1, -- one\nSELECT 2", want: "SELECT 1,\nSELECT 2"},
		{name: "hash comment", in: "# x\nSELECT 1", want: "SELECT 1"},
		{name: "block comment", in: "SELECT /* x */ 1", want: "SELECT   1"},
		{name: "comment marker in string", in: "SELECT '-- not a comment'", want: "SELECT '-- not a comment'"},
		{name: "comment marker in identifier", in: "SELECT `--x` FROM t", want: "SELECT `--x` FROM t"},
		{name: "escaped quote then comment", in: `SELECT 'it\'s', -- c`, want: `SELECT 'it\'s',`},
		{
			// PostgreSQL: "C" is a quoted identifier, not a string, and must be
			// kept; the inline comment goes away.
			name: "postgres collate and constraint",
			in: "-- head\nCREATE TABLE t (\n  a VARCHAR(8) COLLATE \"C\" NOT NULL, -- key\n" +
				"  CONSTRAINT uk_t UNIQUE (a)\n);",
			want: "CREATE TABLE t (\n  a VARCHAR(8) COLLATE \"C\" NOT NULL,\n" +
				"  CONSTRAINT uk_t UNIQUE (a)\n);",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, c.want, StripComments(c.in))
		})
	}
}

func TestRenderDayTable(t *testing.T) {
	t.Parallel()
	tmpl, _, err := DayTableTemplates(DirMySQL)
	require.NoError(t, err)
	require.Contains(t, tmpl, DayTableDatePlaceholder)

	out, err := RenderDayTable(tmpl, "20250101")
	require.NoError(t, err)
	require.NotContains(t, out, DayTableDatePlaceholder)
	require.Contains(t, out, "CREATE TABLE IF NOT EXISTS log_hot_20250101")

	for _, bad := range []string{"", "2025010", "202501011", "2025-01-01", "2025O101", "abcdefgh"} {
		_, err := RenderDayTable(tmpl, bad)
		require.Error(t, err, "input %q", bad)
	}

	_, err = RenderDayTable("CREATE TABLE x (id INT);", "20250101")
	require.Error(t, err, "template without the placeholder must fail")
}

func TestDayTableTemplates(t *testing.T) {
	t.Parallel()
	for _, dialect := range allDialectDirs {
		logTmpl, spanTmpl, err := DayTableTemplates(dialect)
		require.NoError(t, err)
		require.Contains(t, logTmpl, "log_hot_")
		require.Contains(t, spanTmpl, "span_hot_")
	}

	_, err := DayTableTemplate(DirMySQL, "metrics")
	require.Error(t, err)
	_, _, err = DayTableTemplates("oracle")
	require.Error(t, err)
}

func TestRenderDayTableSQL(t *testing.T) {
	t.Parallel()
	for _, dialect := range allDialectDirs {
		for _, c := range []struct{ kind, table string }{
			{KindLog, "log_hot_20241231"},
			{KindSpan, "span_hot_20241231"},
		} {
			stmt, err := RenderDayTableSQL(dialect, c.kind, "20241231")
			require.NoError(t, err, "dialect %s", dialect)
			require.True(t, strings.HasSuffix(stmt, ";"), "must end with ';'")
			require.NotContains(t, stmt, "--", "comments must be stripped")
			require.Contains(t, stmt, "CREATE TABLE IF NOT EXISTS "+c.table+" (")
			stmts := SplitStatements(stmt)
			require.NotEmpty(t, stmts)
			if dialect == DirPostgres {
				// The day table needs its indexes as separate statements, and the
				// index names carry the day suffix (schema-global names in PG).
				require.Greater(t, len(stmts), 1)
				for _, s := range stmts[1:] {
					require.Contains(t, s, c.table)
					require.Contains(t, s, "20241231")
				}
			} else {
				require.Len(t, stmts, 1)
			}
		}
	}

	_, err := RenderDayTableSQL(DirMySQL, KindLog, "2025")
	require.Error(t, err)
}

func TestMySQLAndGoldenDBEmbeddedDDLAreIdentical(t *testing.T) {
	t.Parallel()
	mysqlFiles, err := Static(DirMySQL)
	require.NoError(t, err)
	goldenFiles, err := Static(DirGoldenDB)
	require.NoError(t, err)
	require.Len(t, goldenFiles, len(mysqlFiles))
	for i := range mysqlFiles {
		require.Equal(t, mysqlFiles[i].Name, goldenFiles[i].Name)
		require.Equal(t, mysqlFiles[i].SQL, goldenFiles[i].SQL)
	}
	for _, kind := range []string{KindLog, KindSpan} {
		a, err := DayTableTemplate(DirMySQL, kind)
		require.NoError(t, err)
		b, err := DayTableTemplate(DirGoldenDB, kind)
		require.NoError(t, err)
		require.Equal(t, a, b)
	}
}

func TestStaticFSWithCustomFS(t *testing.T) {
	t.Parallel()
	fsys := fstest.MapFS{
		"mysql/001_a.sql": &fstest.MapFile{Data: []byte("CREATE TABLE IF NOT EXISTS a (id BIGINT);")},
		"mysql/README.md": &fstest.MapFile{Data: []byte("not a migration")},
		"mysql/zzz.txt":   &fstest.MapFile{Data: []byte("ignored")},
	}
	files, err := StaticFS(fsys, DirMySQL)
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.Equal(t, "001_a.sql", files[0].Name)

	names, err := StaticTableNamesFS(fsys, DirMySQL)
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, names)

	_, err = StaticFS(fsys, DirGoldenDB)
	require.Error(t, err)
}
