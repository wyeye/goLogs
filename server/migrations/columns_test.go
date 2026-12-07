package migrations

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRequiredColumnsAreInFreshDDL keeps RequiredColumns and 001_meta.sql in
// sync: a fresh database already has every column the upgrade step would
// otherwise add (PERF F1: chunk_manifest.footer_len).
func TestRequiredColumnsAreInFreshDDL(t *testing.T) {
	t.Parallel()
	cols := RequiredColumns()
	require.NotEmpty(t, cols)
	for _, dialect := range []string{DirMySQL, DirGoldenDB} {
		files, err := Static(dialect)
		require.NoError(t, err)
		var ddl strings.Builder
		for _, f := range files {
			ddl.WriteString(f.SQL)
		}
		for _, col := range cols {
			require.Contains(t, ddl.String(), col.Name, "%s: column %s missing from the fresh DDL", dialect, col.Name)
			require.Contains(t, col.AddColumnSQL(), col.Table)
			require.Contains(t, col.AddColumnSQL(), col.Name)
			require.Contains(t, col.AddColumnSQL(), col.Definition)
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
