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
	for _, dialect := range allDialectDirs {
		files, err := Static(dialect)
		require.NoError(t, err)
		var ddl strings.Builder
		for _, f := range files {
			ddl.WriteString(f.SQL)
		}
		declared := ParseIndexes(dialect, ddl.String())
		byName := make(map[string]Index, len(declared))
		for _, idx := range declared {
			byName[idx.Table+"."+idx.Name] = idx
		}
		for _, idx := range RequiredIndexes() {
			key := idx.Table + "." + idx.NameFor(dialect)
			got, ok := byName[key]
			require.True(t, ok, "%s: index %s missing from the fresh DDL", dialect, key)
			require.Equal(t, idx.Columns, got.Columns, "%s: index %s columns", dialect, key)
			require.Contains(t, idx.AddIndexSQLFor(dialect), idx.NameFor(dialect))
			require.Contains(t, idx.AddIndexSQLFor(dialect), idx.Table)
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

// TestRequiredIndexesAddSQLForDialect pins the per-dialect CREATE statements
// (PostgreSQL index names are schema-global, hence the table prefix).
func TestRequiredIndexesAddSQLForDialect(t *testing.T) {
	t.Parallel()
	idx := RequiredIndexes()[0]
	require.Equal(t, "idx_chunk_manifest_state_updated", idx.NameFor(DirPostgres))
	require.Equal(t, "idx_state_updated", idx.NameFor(DirMySQL))
	for _, dialect := range []string{DirMySQL, DirGoldenDB, ""} {
		require.Equal(t, idx.AddIndexSQL(), idx.AddIndexSQLFor(dialect), "dialect %q", dialect)
	}
	require.Equal(t,
		`CREATE INDEX IF NOT EXISTS "idx_chunk_manifest_state_updated" ON "chunk_manifest" ("state", "updated_us")`,
		idx.AddIndexSQLFor(DirPostgres))
	// NameFor is idempotent, so a slice returned with resolved names still
	// renders the same statement.
	pgIdx := idx
	pgIdx.Name = idx.NameFor(DirPostgres)
	require.Equal(t, idx.AddIndexSQLFor(DirPostgres), pgIdx.AddIndexSQLFor(DirPostgres))

	unique := Index{Table: "app", Name: "uk_app_name", Columns: []string{"name"}, Unique: true}
	require.Equal(t,
		"ALTER TABLE `app` ADD UNIQUE INDEX `uk_app_name` (`name`)",
		unique.AddIndexSQL())
	require.Equal(t,
		`CREATE UNIQUE INDEX IF NOT EXISTS "uk_app_name" ON "app" ("name")`,
		unique.AddIndexSQLFor(DirPostgres))
}

func TestParseIndexes(t *testing.T) {
	t.Parallel()

	mysqlDDL := `
CREATE TABLE IF NOT EXISTS chunk_manifest (
  segment_id VARCHAR(64) NOT NULL,
  kind       TINYINT NOT NULL,
  state      TINYINT NOT NULL,
  updated_us BIGINT NOT NULL,
  PRIMARY KEY (segment_id),
  UNIQUE KEY uk_manifest (segment_id, kind),
  KEY idx_scan (kind, state),
  -- this comment mentions KEY idx_fake (a) and must be ignored
  KEY idx_state_updated (state, updated_us)
) ENGINE=InnoDB;`
	got := ParseIndexes(DirMySQL, mysqlDDL)
	require.Equal(t, []Index{
		{Table: "chunk_manifest", Name: "PRIMARY", Columns: []string{"segment_id"}, Unique: true},
		{Table: "chunk_manifest", Name: "uk_manifest", Columns: []string{"segment_id", "kind"}, Unique: true},
		{Table: "chunk_manifest", Name: "idx_scan", Columns: []string{"kind", "state"}},
		{Table: "chunk_manifest", Name: "idx_state_updated", Columns: []string{"state", "updated_us"}},
	}, got)

	pgDDL := `
CREATE TABLE IF NOT EXISTS app (
  id   BIGINT NOT NULL,
  name VARCHAR(64) COLLATE "C" NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uk_app_name UNIQUE (name)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_app_name_lower ON app (name);
CREATE INDEX IF NOT EXISTS "idx_app_id" ON "app" ("id");`
	got = ParseIndexes(DirPostgres, pgDDL)
	require.Equal(t, []Index{
		{Table: "app", Name: "PRIMARY", Columns: []string{"id"}, Unique: true},
		{Table: "app", Name: "uk_app_name", Columns: []string{"name"}, Unique: true},
		{Table: "app", Name: "idx_app_name_lower", Columns: []string{"name"}, Unique: true},
		{Table: "app", Name: "idx_app_id", Columns: []string{"id"}},
	}, got)
}

// TestParseTableColumns parses the column list of a CREATE TABLE body for both
// dialects (the inline constraint/index items must not leak into the list).
func TestParseTableColumns(t *testing.T) {
	t.Parallel()
	_, body, ok := splitCreateTable(`CREATE TABLE IF NOT EXISTS t (
  a BIGINT NOT NULL,
  b VARCHAR(8) COLLATE "C" NOT NULL DEFAULT '',
  PRIMARY KEY (a),
  CONSTRAINT uk_t UNIQUE (a, b),
  KEY idx_b (b)
)`)
	require.True(t, ok)
	require.Equal(t, []string{"a", "b"}, ParseTableColumns(body))
}

// TestRequiredIndexesForResolvesNames pins the name the dialect's
// IndexExistsSQL/AddIndexSQL must use: PostgreSQL index names are schema-global,
// so the required secondary index embeds its table name there.
func TestRequiredIndexesForResolvesNames(t *testing.T) {
	t.Parallel()
	for _, dialect := range []string{DirMySQL, DirGoldenDB, ""} {
		require.Equal(t, RequiredIndexes(), RequiredIndexesFor(dialect), "dialect %q", dialect)
	}
	pg := RequiredIndexesFor(DirPostgres)
	require.Len(t, pg, len(RequiredIndexes()))
	require.Equal(t, "chunk_manifest", pg[0].Table)
	require.Equal(t, "idx_chunk_manifest_state_updated", pg[0].Name)
	require.Equal(t, []string{"state", "updated_us"}, pg[0].Columns)
	// Resolving an already resolved slice is idempotent (PGName keeps the name).
	pg[0].Name = RequiredIndexesFor(DirPostgres)[0].Name
	require.Equal(t, "idx_chunk_manifest_state_updated", pg[0].NameFor(DirPostgres))
	// The returned slice is a copy: mutating it must not change the requirement.
	pg[0].Name = "mutated"
	require.Equal(t, "idx_state_updated", RequiredIndexes()[0].Name)
	require.Equal(t, "idx_chunk_manifest_state_updated", RequiredIndexesFor(DirPostgres)[0].Name)
}
