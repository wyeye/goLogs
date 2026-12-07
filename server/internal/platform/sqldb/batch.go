package sqldb

import (
	"context"
	"fmt"
)

// Wire-size estimate constants used by the batch splitter. They are approximate:
// the goal is to stay far below max_allowed_packet (16 MiB), not to be exact.
const (
	// valueOverheadBytes approximates the per-value cost (length prefix, quote
	// and the separating comma).
	valueOverheadBytes = 8
	// rowOverheadBytes approximates the per-row cost (parentheses and comma).
	rowOverheadBytes = 8
)

// batchSpan is a half-open range [from, to) of row indexes sent in one statement.
type batchSpan struct{ from, to int }

// estimateRowBytes estimates the size of one row's arguments on the wire: the
// lengths of string/[]byte values plus a fixed overhead per value and per row.
func estimateRowBytes(vals []any) int {
	n := rowOverheadBytes
	for _, v := range vals {
		n += valueOverheadBytes
		switch t := v.(type) {
		case string:
			n += len(t)
		case []byte:
			n += len(t)
		}
	}
	return n
}

// planBatches splits rows into statements so that every statement has at most
// maxPlaceholders placeholders (numCols values per row) and an estimated payload
// of at most maxBytes bytes. A single row that exceeds maxBytes on its own is
// still sent alone. The returned spans are contiguous and cover all rows.
func planBatches(rows [][]any, numCols, maxPlaceholders, maxBytes int) []batchSpan {
	if len(rows) == 0 || numCols <= 0 {
		return nil
	}
	if maxPlaceholders < numCols {
		maxPlaceholders = numCols
	}
	maxRows := maxPlaceholders / numCols
	if maxRows < 1 {
		maxRows = 1
	}
	if maxBytes <= 0 {
		maxBytes = defaultMaxStatementBytes
	}
	spans := make([]batchSpan, 0, len(rows)/maxRows+1)
	start, count, bytes := 0, 0, 0
	for i, row := range rows {
		sz := estimateRowBytes(row)
		tooManyRows := count >= maxRows
		tooBig := count > 0 && bytes+sz > maxBytes
		if tooManyRows || tooBig {
			spans = append(spans, batchSpan{from: start, to: i})
			start, count, bytes = i, 0, 0
		}
		count++
		bytes += sz
	}
	if start < len(rows) {
		spans = append(spans, batchSpan{from: start, to: len(rows)})
	}
	return spans
}

// BatchInsert inserts rows (all with len(cols) values) into table, splitting the
// work into statements that respect the dialect's placeholder and statement-size
// limits. Each statement runs in its own auto-commit: there is no wrapping
// transaction, so a failure part-way leaves the earlier statements committed
// (idempotent replay is handled by InsertIgnore or by the caller).
//
// It returns the total number of affected rows (for InsertIgnore this excludes
// ignored duplicates). When the table does not exist, a *TableMissingError is
// returned so callers such as the HotIndexer can back off and retry without
// dropping data (docs/storage.md §4.4).
func (db *DB) BatchInsert(ctx context.Context, table string, cols []string, rows [][]any, mode InsertMode) (int64, error) {
	if ctx == nil {
		return 0, fmt.Errorf("sqldb: nil context")
	}
	if err := ValidateTableName(table); err != nil {
		return 0, err
	}
	if len(cols) == 0 {
		return 0, fmt.Errorf("sqldb: batch insert into %q: no columns", table)
	}
	for _, c := range cols {
		if err := validateColumnName(c); err != nil {
			return 0, err
		}
	}
	if mode != InsertPlain && mode != InsertIgnore {
		return 0, fmt.Errorf("sqldb: batch insert into %q: unknown insert mode %s", table, mode)
	}
	if len(rows) == 0 {
		return 0, nil
	}
	for i, row := range rows {
		if len(row) != len(cols) {
			return 0, fmt.Errorf("sqldb: batch insert into %q: row %d has %d values, want %d", table, i, len(row), len(cols))
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := db.check(); err != nil {
		return 0, err
	}

	spans := planBatches(rows, len(cols), db.Dialect.MaxPlaceholders(), db.Dialect.MaxStatementBytes())
	var affected int64
	for _, sp := range spans {
		if err := ctx.Err(); err != nil {
			return affected, err
		}
		n := sp.to - sp.from
		query := db.Dialect.InsertSQL(table, cols, n, mode)
		args := flattenRows(rows[sp.from:sp.to])
		if db.onStatement != nil {
			db.onStatement(query, len(args))
		}
		res, err := db.ExecContext(ctx, query, args...)
		if err != nil {
			if db.Dialect.IsNoSuchTable(err) {
				return affected, &TableMissingError{Table: table, Err: err}
			}
			return affected, fmt.Errorf("sqldb: batch insert into %q (%d rows): %w", table, n, err)
		}
		got, err := res.RowsAffected()
		if err != nil {
			return affected, fmt.Errorf("sqldb: batch insert into %q (%d rows): rows affected: %w", table, n, err)
		}
		affected += got
	}
	return affected, nil
}

// BatchUpsert inserts rows like BatchInsert, using the dialect's
// "INSERT ... ON DUPLICATE KEY UPDATE" / "ON CONFLICT (keyCols) DO UPDATE" form
// for cols that are not in keyCols, i.e. keyCols must be the unique key of the
// upsert.
//
// It returns the total affected rows as reported by the server, which differs
// between the dialects: MySQL counts an updated row as 2 and an unchanged one as
// 0, PostgreSQL counts both as 1. Callers use the count for logging only.
func (db *DB) BatchUpsert(ctx context.Context, table string, cols, keyCols []string, rows [][]any) (int64, error) {
	if ctx == nil {
		return 0, fmt.Errorf("sqldb: nil context")
	}
	if err := ValidateTableName(table); err != nil {
		return 0, err
	}
	if len(cols) == 0 || len(keyCols) == 0 {
		return 0, fmt.Errorf("sqldb: batch upsert into %q: need columns and key columns", table)
	}
	known := make(map[string]bool, len(cols))
	for _, c := range cols {
		if err := validateColumnName(c); err != nil {
			return 0, err
		}
		known[c] = true
	}
	for _, k := range keyCols {
		if err := validateColumnName(k); err != nil {
			return 0, err
		}
		if !known[k] {
			return 0, fmt.Errorf("sqldb: batch upsert into %q: key column %q is not in cols", table, k)
		}
	}
	if len(rows) == 0 {
		return 0, nil
	}
	for i, row := range rows {
		if len(row) != len(cols) {
			return 0, fmt.Errorf("sqldb: batch upsert into %q: row %d has %d values, want %d", table, i, len(row), len(cols))
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := db.check(); err != nil {
		return 0, err
	}

	spans := planBatches(rows, len(cols), db.Dialect.MaxPlaceholders(), db.Dialect.MaxStatementBytes())
	var affected int64
	for _, sp := range spans {
		if err := ctx.Err(); err != nil {
			return affected, err
		}
		n := sp.to - sp.from
		query := db.Dialect.UpsertSQL(table, cols, keyCols, keyCols, n)
		args := flattenRows(rows[sp.from:sp.to])
		if db.onStatement != nil {
			db.onStatement(query, len(args))
		}
		res, err := db.ExecContext(ctx, query, args...)
		if err != nil {
			if db.Dialect.IsNoSuchTable(err) {
				return affected, &TableMissingError{Table: table, Err: err}
			}
			return affected, fmt.Errorf("sqldb: batch upsert into %q (%d rows): %w", table, n, err)
		}
		got, err := res.RowsAffected()
		if err != nil {
			return affected, fmt.Errorf("sqldb: batch upsert into %q (%d rows): rows affected: %w", table, n, err)
		}
		affected += got
	}
	return affected, nil
}

// flattenRows concatenates rows into one args slice for ExecContext.
func flattenRows(rows [][]any) []any {
	n := 0
	for _, r := range rows {
		n += len(r)
	}
	args := make([]any, 0, n)
	for _, r := range rows {
		args = append(args, r...)
	}
	return args
}
