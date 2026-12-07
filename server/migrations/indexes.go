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
	// Name is the index name.
	Name string
	// Columns are the indexed columns, in order.
	Columns []string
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
// creation order.
func RequiredIndexes() []Index {
	out := requiredIndexes()
	return append([]Index(nil), out...)
}

// AddIndexSQL renders the ALTER TABLE ... ADD INDEX statement of the index.
// MySQL 8.0 and GoldenDB share the syntax; identifiers are backtick-quoted.
func (i Index) AddIndexSQL() string {
	cols := make([]string, len(i.Columns))
	for n, c := range i.Columns {
		cols[n] = quoteDDLIdent(c)
	}
	return "ALTER TABLE " + quoteDDLIdent(i.Table) +
		" ADD INDEX " + quoteDDLIdent(i.Name) +
		" (" + strings.Join(cols, ", ") + ")"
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
func (c Column) AddColumnSQL() string {
	return "ALTER TABLE " + quoteDDLIdent(c.Table) +
		" ADD COLUMN " + quoteDDLIdent(c.Name) + " " + c.Definition
}
