package migrations

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// docsDDLDir returns the path of docs/ddl/mysql relative to this test file, or
// ok=false when the repository layout is not available (e.g. an installed copy).
func docsDDLDir(t *testing.T) (string, bool) {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", false
	}
	// <repo>/server/migrations/sync_test.go -> <repo>/docs/ddl/mysql
	dir := filepath.Join(filepath.Dir(file), "..", "..", "docs", "ddl", "mysql")
	if st, err := os.Stat(dir); err != nil || !st.IsDir() {
		return "", false
	}
	abs, err := filepath.Abs(dir)
	require.NoError(t, err)
	return abs, true
}

// TestEmbeddedDDLMatchesDocs keeps server/migrations/{mysql,goldendb} byte
// identical to docs/ddl/mysql, the single source of truth for the schema. When
// the docs change, copy them over:
//
//	cp docs/ddl/mysql/*.sql docs/ddl/mysql/*.tmpl server/migrations/mysql/
//	cp docs/ddl/mysql/*.sql docs/ddl/mysql/*.tmpl server/migrations/goldendb/
func TestEmbeddedDDLMatchesDocs(t *testing.T) {
	t.Parallel()
	docsDir, ok := docsDDLDir(t)
	if !ok {
		t.Skip("docs/ddl/mysql not found; skipping docs-sync test")
	}
	entries, err := os.ReadDir(docsDir)
	require.NoError(t, err)
	require.NotEmpty(t, entries)

	embedded := 0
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
		for _, dialect := range []string{DirMySQL, DirGoldenDB} {
			path := dialect + "/" + name
			got, err := FS.ReadFile(path)
			require.NoErrorf(t, err, "missing embedded copy %s (copy it from docs/ddl/mysql/%s)", path, name)
			require.Equalf(t, string(want), string(got),
				"%s drifted from docs/ddl/mysql/%s", path, name)
			embedded++
		}
	}
	require.GreaterOrEqual(t, embedded, 6, "expected at least three files in two dialect directories")
}
