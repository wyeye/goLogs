package sqldb

import (
	"context"
	"fmt"
	"io/fs"
	"time"

	"github.com/wyeye/goLogs/server/migrations"
)

// The helpers in this file exist for development, CI and tests ONLY. In
// production every table is pre-created by a DBA and the application account has
// DML rights only (docs/storage.md §4.2), so nothing here runs automatically:
// Open never issues DDL.

// ApplyStaticDDL executes the embedded static (non-daily) DDL for db's dialect,
// creating the metadata/control tables if they are missing. Statements are
// executed one by one, so it does not need multiStatements.
//
// golog-server calls it only with --auto-migrate (development). Production
// creates the static tables through the DBA scripts or "golog-ddl apply
// --with-static" (a scheduled job with a DDL account), which share this code.
func ApplyStaticDDL(ctx context.Context, db *DB) error {
	if err := db.check(); err != nil {
		return err
	}
	return ApplyStaticDDLFS(ctx, db, migrations.FS, db.Dialect.Name())
}

// ApplyStaticDDLFS is ApplyStaticDDL against an arbitrary file system laid out
// like migrations.FS (<dialect>/NNN_*.sql). Dev/test only.
func ApplyStaticDDLFS(ctx context.Context, db *DB, fsys fs.FS, dialect string) error {
	if ctx == nil {
		return fmt.Errorf("sqldb: nil context")
	}
	if err := db.check(); err != nil {
		return err
	}
	files, err := migrations.StaticFS(fsys, dialect)
	if err != nil {
		return err
	}
	for _, f := range files {
		for _, stmt := range migrations.SplitStatements(f.SQL) {
			ddl := migrations.StripComments(stmt)
			if ddl == "" {
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, err := db.ExecContext(ctx, ddl); err != nil {
				return fmt.Errorf("sqldb: apply %s: %w", f.Path, err)
			}
		}
	}
	// Fresh databases already have every required secondary index (the CREATE
	// TABLE statements carry them); this upgrades databases created by an older
	// 001_meta.sql. It is idempotent and issues no DDL when the index exists.
	if err := EnsureSecondaryIndexes(ctx, db); err != nil {
		return err
	}
	// Same for the columns a later revision of the static DDL added in place
	// (chunk_manifest.footer_len): a dev database created before them would
	// otherwise fail every manifest INSERT.
	return EnsureStaticColumns(ctx, db)
}

// EnsureSecondaryIndexes creates the secondary indexes of
// migrations.RequiredIndexes when they are missing. None of the supported
// dialects can rely on "CREATE INDEX IF NOT EXISTS" alone (MySQL/GoldenDB do
// not have it at all), so the existence check is dialect specific
// (Dialect.IndexExistsSQL) and the CREATE INDEX only runs when count == 0.
//
// Existing production deployments run this through the DBA (the application
// account has no DDL rights); dev/test get it from ApplyStaticDDL.
func EnsureSecondaryIndexes(ctx context.Context, db *DB) error {
	if ctx == nil {
		return fmt.Errorf("sqldb: nil context")
	}
	if err := db.check(); err != nil {
		return err
	}
	existsSQL := db.Dialect.IndexExistsSQL()
	// RequiredIndexesFor resolves the dialect's index name: PostgreSQL index
	// names are schema-global, so a secondary "idx_*" index embeds the table
	// name there (migrations.Index.NameFor).
	for _, idx := range migrations.RequiredIndexesFor(db.Dialect.Name()) {
		var n int
		if err := db.QueryRowContext(ctx, existsSQL, idx.Table, idx.Name).Scan(&n); err != nil {
			return fmt.Errorf("sqldb: check index %s.%s: %w", idx.Table, idx.Name, err)
		}
		if n > 0 {
			continue
		}
		if _, err := db.ExecContext(ctx, db.Dialect.AddIndexSQL(idx.Table, idx.Name, idx.Columns)); err != nil {
			return fmt.Errorf("sqldb: add index %s.%s: %w", idx.Table, idx.Name, err)
		}
	}
	return nil
}

// CreateDayTable creates the day table of one kind (KindLog or KindSpan) for the
// calendar date of day in loc, if it does not exist. The statement is an
// idempotent CREATE TABLE IF NOT EXISTS. golog-server only calls it in
// --auto-migrate (development); production day tables come from "golog-ddl plan"
// (DBA) or "golog-ddl apply" (a scheduled job with a dedicated DDL account).
func CreateDayTable(ctx context.Context, db *DB, kind DayTableKind, day time.Time, loc *time.Location) error {
	if ctx == nil {
		return fmt.Errorf("sqldb: nil context")
	}
	if err := db.check(); err != nil {
		return err
	}
	name, err := dayTableName(kind, day, loc)
	if err != nil {
		return err
	}
	if err := ValidateTableName(name); err != nil {
		return err
	}
	mnemonic := migrations.KindLog
	if kind.Prefix() == PrefixSpanHot {
		mnemonic = migrations.KindSpan
	}
	ddl, err := migrations.RenderDayTableSQL(db.Dialect.Name(), mnemonic, dayStart(day, loc).Format(dayLayout))
	if err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("sqldb: create day table %q: %w", name, err)
	}
	return nil
}

// CreateDayTables creates both day tables (log and span) for the calendar date of
// day in loc, if they do not exist. Dev/test only.
func CreateDayTables(ctx context.Context, db *DB, day time.Time, loc *time.Location) error {
	for _, kind := range DayTableKinds() {
		if err := CreateDayTable(ctx, db, kind, day, loc); err != nil {
			return err
		}
	}
	return nil
}

// EnsureStaticColumns adds the columns of migrations.RequiredColumns that an
// existing database lacks. Like EnsureSecondaryIndexes it checks the dialect's
// column catalog first, because MySQL and GoldenDB have no
// "ADD COLUMN IF NOT EXISTS".
//
// Existing production deployments run this through the DBA (the application
// account has no DDL rights); dev/test get it from ApplyStaticDDL.
func EnsureStaticColumns(ctx context.Context, db *DB) error {
	if ctx == nil {
		return fmt.Errorf("sqldb: nil context")
	}
	if err := db.check(); err != nil {
		return err
	}
	existsSQL := db.Dialect.ColumnExistsSQL()
	for _, col := range migrations.RequiredColumns() {
		var n int
		if err := db.QueryRowContext(ctx, existsSQL, col.Table, col.Name).Scan(&n); err != nil {
			return fmt.Errorf("sqldb: check column %s.%s: %w", col.Table, col.Name, err)
		}
		if n > 0 {
			continue
		}
		if _, err := db.ExecContext(ctx, db.Dialect.AddColumnSQL(col.Table, col.Name, col.Definition)); err != nil {
			return fmt.Errorf("sqldb: add column %s.%s: %w", col.Table, col.Name, err)
		}
	}
	return nil
}
