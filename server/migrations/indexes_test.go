package migrations

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRequiredIndexesAreInFreshDDL keeps RequiredIndexes and 001_meta.sql in
// sync: a fresh database must already have every index the upgrade step would
// otherwise add.
func TestRequiredIndexesAreInFreshDDL(t *testing.T) {
	t.Parallel()
	for _, dialect := range []string{DirMySQL, DirGoldenDB} {
		files, err := Static(dialect)
		require.NoError(t, err)
		var ddl strings.Builder
		for _, f := range files {
			ddl.WriteString(f.SQL)
		}
		for _, idx := range RequiredIndexes() {
			require.Contains(t, ddl.String(), "KEY "+idx.Name, "%s: index %s missing from the fresh DDL", dialect, idx.Name)
			for _, col := range idx.Columns {
				require.Contains(t, ddl.String(), col)
			}
			require.Contains(t, idx.AddIndexSQL(), idx.Name)
			require.Contains(t, idx.AddIndexSQL(), idx.Table)
		}
	}
}

func TestRequiredIndexesAddSQL(t *testing.T) {
	t.Parallel()
	indexes := RequiredIndexes()
	require.NotEmpty(t, indexes)
	require.Equal(t,
		"ALTER TABLE `chunk_manifest` ADD INDEX `idx_state_updated` (`state`, `updated_us`)",
		indexes[0].AddIndexSQL())
	// The returned slice is a copy: mutating it must not change the requirement.
	indexes[0].Name = "mutated"
	require.Equal(t, "idx_state_updated", RequiredIndexes()[0].Name)
}
