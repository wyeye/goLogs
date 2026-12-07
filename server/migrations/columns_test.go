package migrations

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// normalizeSQLSpace collapses whitespace runs so that a definition can be
// compared against the column-aligned DDL text.
func normalizeSQLSpace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// TestRequiredColumnsAreInFreshDDL keeps RequiredColumns and 001_meta.sql in
// sync: a fresh database already has every column the upgrade step would
// otherwise add (PERF F1: chunk_manifest.footer_len).
func TestRequiredColumnsAreInFreshDDL(t *testing.T) {
	t.Parallel()
	cols := RequiredColumns()
	require.NotEmpty(t, cols)
	for _, dialect := range allDialectDirs {
		files, err := Static(dialect)
		require.NoError(t, err)
		var ddl strings.Builder
		for _, f := range files {
			ddl.WriteString(f.SQL)
		}
		flat := normalizeSQLSpace(ddl.String())
		for _, col := range cols {
			require.Contains(t, flat, col.Name, "%s: column %s missing from the fresh DDL", dialect, col.Name)
			require.Contains(t, flat, col.Name+" "+col.DefinitionFor(dialect),
				"%s: column %s must be declared as %q", dialect, col.Name, col.DefinitionFor(dialect))
			require.Contains(t, col.AddColumnSQLFor(dialect), col.Table)
			require.Contains(t, col.AddColumnSQLFor(dialect), col.Name)
			require.Contains(t, col.AddColumnSQLFor(dialect), col.DefinitionFor(dialect))
		}
	}
}

func TestRequiredColumnsAddSQL(t *testing.T) {
	t.Parallel()
	cols := RequiredColumns()
	require.Equal(t,
		"ALTER TABLE `chunk_manifest` ADD COLUMN `footer_len` INT NOT NULL DEFAULT 0",
		cols[0].AddColumnSQL())
	// The returned slice is a copy: mutating it must not change the requirement.
	require.Equal(t,
		"ALTER TABLE `chunk_manifest` ADD COLUMN `level` TINYINT NOT NULL DEFAULT 0",
		cols[1].AddColumnSQL())
	cols[0].Name = "mutated"
	require.Equal(t, "footer_len", RequiredColumns()[0].Name)
	require.Equal(t, "level", RequiredColumns()[1].Name)
}

// TestRequiredColumnsAddSQLForDialect pins the per-dialect ALTER statements.
// MySQL/GoldenDB must stay byte identical to AddColumnSQL.
func TestRequiredColumnsAddSQLForDialect(t *testing.T) {
	t.Parallel()
	cols := RequiredColumns()
	for _, dialect := range []string{DirMySQL, DirGoldenDB, "", "MySQL"} {
		require.Equal(t, cols[0].AddColumnSQL(), cols[0].AddColumnSQLFor(dialect), "dialect %q", dialect)
		require.Equal(t, cols[1].AddColumnSQL(), cols[1].AddColumnSQLFor(dialect), "dialect %q", dialect)
	}
	for _, dialect := range []string{DirPostgres, "postgresql", "PG"} {
		// TINYINT has no PostgreSQL equivalent: the level column becomes SMALLINT.
		require.Equal(t,
			`ALTER TABLE "chunk_manifest" ADD COLUMN IF NOT EXISTS "footer_len" INT NOT NULL DEFAULT 0`,
			cols[0].AddColumnSQLFor(dialect), "dialect %q", dialect)
		require.Equal(t,
			`ALTER TABLE "chunk_manifest" ADD COLUMN IF NOT EXISTS "level" SMALLINT NOT NULL DEFAULT 0`,
			cols[1].AddColumnSQLFor(dialect), "dialect %q", dialect)
	}
}

func TestTranslateColumnDefinition(t *testing.T) {
	t.Parallel()
	cases := []struct{ dialect, in, want string }{
		{DirMySQL, "TINYINT NOT NULL DEFAULT 0", "TINYINT NOT NULL DEFAULT 0"},
		{DirGoldenDB, "INT NOT NULL DEFAULT 0", "INT NOT NULL DEFAULT 0"},
		{DirPostgres, "TINYINT NOT NULL DEFAULT 0", "SMALLINT NOT NULL DEFAULT 0"},
		{DirPostgres, "INT NOT NULL DEFAULT 0", "INT NOT NULL DEFAULT 0"},
		{DirPostgres, "CHAR(32) NOT NULL DEFAULT ''", "VARCHAR(32) NOT NULL DEFAULT ''"},
		{DirPostgres, "tinyint unsigned", "SMALLINT unsigned"},
	}
	for _, c := range cases {
		require.Equal(t, c.want, TranslateColumnDefinition(c.dialect, c.in), "in=%q", c.in)
	}
}
