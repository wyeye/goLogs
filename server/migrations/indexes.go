package migrations

import "strings"

// Index is a secondary index the static schema requires. Fresh databases get it
// from NNN_*.sql; a database created before an index was added gets it from the idempotent
// "ensure secondary indexes" step of sqldb.ApplyStaticDDL (it checks
// information_schema.STATISTICS first, because MySQL/GoldenDB have no
// "CREATE INDEX IF NOT EXISTS").
type Index struct {
	// Table is the unqualified table name.
	Table string
	// Name is the index name (the MySQL/GoldenDB spelling; PostgreSQL embeds the
	// table name, see PGName).
	Name string
	// Columns are the indexed columns, in order.
	Columns []string
	// Unique reports whether the index enforces uniqueness.
	Unique bool
}

// requiredIndexes lists the secondary indexes added after the initial schema.
// Keep it in sync with docs/ddl/mysql/001_meta.sql (a test enforces that the
// fresh DDL contains every one of them).
func requiredIndexes() []Index {
	return []Index{
		{
			// ListCompactedBefore: WHERE state = ? AND updated_us < ?
			// (the Janitor's hourly compacted-grace pass).
			Table:   "chunk_manifest",
			Name:    "idx_state_updated",
			Columns: []string{"state", "updated_us"},
		},
	}
}

// RequiredIndexes returns the secondary indexes the static schema requires, in
// creation order (with the MySQL/GoldenDB index names).
func RequiredIndexes() []Index {
	out := requiredIndexes()
	return append([]Index(nil), out...)
}

// RequiredIndexesFor returns RequiredIndexes with Name resolved for dialect, so
// the slice can be fed straight into Dialect.IndexExistsSQL /
// Dialect.AddIndexSQL (which take the name as an argument). PostgreSQL index
// names are schema-global, so a secondary "idx_*" index embeds the table name
// ("idx_state_updated" on chunk_manifest becomes
// "idx_chunk_manifest_state_updated"), exactly as docs/ddl/postgres writes it.
//
// For MySQL/GoldenDB the result is identical to RequiredIndexes.
func RequiredIndexesFor(dialect string) []Index {
	out := RequiredIndexes()
	for i := range out {
		out[i].Name = out[i].NameFor(dialect)
	}
	return out
}

// AddIndexSQL renders the ALTER TABLE ... ADD INDEX statement of the index.
// MySQL 8.0 and GoldenDB share the syntax; identifiers are backtick-quoted.
func (i Index) AddIndexSQL() string { return i.AddIndexSQLFor(DirMySQL) }

// AddIndexSQLFor renders the statement that creates the index in dialect.
//
// MySQL/GoldenDB use "ALTER TABLE ... ADD [UNIQUE] INDEX ..." (they have no
// "CREATE INDEX IF NOT EXISTS", so callers check information_schema first).
// PostgreSQL uses "CREATE [UNIQUE] INDEX IF NOT EXISTS", which is idempotent on
// its own.
func (i Index) AddIndexSQLFor(dialect string) string {
	cols := make([]string, len(i.Columns))
	for n, c := range i.Columns {
		cols[n] = QuoteIdent(dialect, c)
	}
	unique := ""
	if i.Unique {
		unique = "UNIQUE "
	}
	if IsPostgres(dialect) {
		return "CREATE " + unique + "INDEX IF NOT EXISTS " + QuoteIdent(dialect, i.NameFor(dialect)) +
			" ON " + QuoteIdent(dialect, i.Table) +
			" (" + strings.Join(cols, ", ") + ")"
	}
	return "ALTER TABLE " + QuoteIdent(dialect, i.Table) +
		" ADD " + unique + "INDEX " + QuoteIdent(dialect, i.NameFor(dialect)) +
		" (" + strings.Join(cols, ", ") + ")"
}

// PGName returns the PostgreSQL index name: index names are schema-global in
// PostgreSQL, so a secondary "idx_*" index embeds the table name
// ("idx_state_updated" on chunk_manifest becomes
// "idx_chunk_manifest_state_updated"). Unique-key names ("uk_*") are already
// namespaced by convention and stay as they are. The mapping is idempotent,
// matching the names written in docs/ddl/postgres/.
func (i Index) PGName() string {
	prefix := "idx_" + i.Table + "_"
	if strings.HasPrefix(i.Name, prefix) {
		return i.Name
	}
	if suffix, ok := strings.CutPrefix(i.Name, "idx_"); ok {
		return prefix + suffix
	}
	return i.Name
}

// NameFor returns the index name in dialect (see PGName for PostgreSQL).
func (i Index) NameFor(dialect string) string {
	if IsPostgres(dialect) {
		return i.PGName()
	}
	return i.Name
}

// quoteDDLIdent backtick-quotes an identifier, doubling embedded backticks.
func quoteDDLIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}

// Column is a table column that a later revision of the static DDL added to an
// existing table. Fresh databases get it from NNN_*.sql; a database created
// before the column existed gets it from sqldb.EnsureStaticColumns (an
// idempotent information_schema check, because the project has not been deployed
// yet and the DDL is edited in place instead of adding ALTER migrations).
type Column struct {
	// Table is the unqualified table name.
	Table string
	// Name is the column name.
	Name string
	// Definition is the column definition as written in the DDL, e.g.
	// "INT NOT NULL DEFAULT 0".
	Definition string
}

// requiredColumns lists the columns the static schema requires beyond those of
// the initial CREATE TABLE statements, in creation order.
func requiredColumns() []Column {
	return []Column{
		// PERF F1 (footer read path): exact footer length of the segment object,
		// 0 = unknown (readers fall back to the speculative tail read).
		{Table: "chunk_manifest", Name: "footer_len", Definition: "INT NOT NULL DEFAULT 0"},
		// PERF C2 (tiered compaction): 0 fresh from the Chunker, 1 produced by an
		// early (open-hour) merge, 2 by the final merge of a closed hour.
		{Table: "chunk_manifest", Name: "level", Definition: "TINYINT NOT NULL DEFAULT 0"},
	}
}

// RequiredColumns returns the columns the static schema requires, in creation
// order.
func RequiredColumns() []Column {
	out := requiredColumns()
	return append([]Column(nil), out...)
}

// AddColumnSQL renders the ALTER TABLE ... ADD COLUMN statement of the column.
// MySQL 8.0 and GoldenDB share the syntax; identifiers are backtick-quoted.
func (c Column) AddColumnSQL() string { return c.AddColumnSQLFor(DirMySQL) }

// AddColumnSQLFor renders the ALTER TABLE ... ADD COLUMN statement in dialect.
//
// MySQL/GoldenDB keep the historical backtick-quoted form (no IF NOT EXISTS:
// the caller checks information_schema first, because MySQL has no
// "ADD COLUMN IF NOT EXISTS" that also works on GoldenDB). PostgreSQL uses
// double-quoted identifiers, the translated definition and
// "ADD COLUMN IF NOT EXISTS", so the upgrade step is idempotent without a
// catalog query.
func (c Column) AddColumnSQLFor(dialect string) string {
	if IsPostgres(dialect) {
		return "ALTER TABLE " + QuoteIdent(dialect, c.Table) +
			" ADD COLUMN IF NOT EXISTS " + QuoteIdent(dialect, c.Name) + " " + c.DefinitionFor(dialect)
	}
	return "ALTER TABLE " + quoteDDLIdent(c.Table) +
		" ADD COLUMN " + quoteDDLIdent(c.Name) + " " + c.Definition
}

// DefinitionFor returns the column definition as written for dialect
// ("TINYINT" becomes "SMALLINT" on PostgreSQL).
func (c Column) DefinitionFor(dialect string) string {
	return TranslateColumnDefinition(dialect, c.Definition)
}
