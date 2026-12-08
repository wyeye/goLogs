// Package infrastructure holds the adapters of the storage usage report: the
// relational statistics reader, the Catalog adapter and the disk capacity probe.
package infrastructure

import (
	"context"
	"errors"
	"fmt"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/internal/storageusage/application"
)

// Database implements application.Database over a sqldb.DB.
type Database struct{ db *sqldb.DB }

var _ application.Database = (*Database)(nil)

// NewDatabase returns the reader.
func NewDatabase(db *sqldb.DB) (*Database, error) {
	if db == nil || db.DB == nil || db.Dialect == nil {
		return nil, errors.New("storageusage: nil sqldb.DB")
	}
	return &Database{db: db}, nil
}

// DialectName implements application.Database.
func (d *Database) DialectName() string { return d.db.Dialect.Name() }

// TableSizes implements application.Database.
func (d *Database) TableSizes(ctx context.Context) ([]application.TableStat, error) {
	rows, err := d.db.QueryContext(ctx, d.db.Dialect.TableSizesSQL())
	if err != nil {
		return nil, fmt.Errorf("table sizes: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []application.TableStat
	for rows.Next() {
		var t application.TableStat
		if err := rows.Scan(&t.Name, &t.Rows, &t.DataBytes, &t.IndexBytes); err != nil {
			return nil, fmt.Errorf("scan table sizes: %w", err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("table sizes: %w", err)
	}
	return out, nil
}

// ServiceRows implements application.Database. The table name comes from the
// catalog listing and is quoted; a table that no longer exists yields an empty
// result instead of an error (the Janitor drops expired day tables).
func (d *Database) ServiceRows(ctx context.Context, table string) (map[string]int64, error) {
	rows, err := d.db.QueryContext(ctx,
		"SELECT service, COUNT(*) FROM "+d.db.Dialect.QuoteIdent(table)+" GROUP BY service")
	if err != nil {
		if d.db.Dialect.IsNoSuchTable(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("count %s: %w", table, err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]int64{}
	for rows.Next() {
		var (
			svc string
			n   int64
		)
		if err := rows.Scan(&svc, &n); err != nil {
			return nil, fmt.Errorf("scan %s: %w", table, err)
		}
		out[svc] = n
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("count %s: %w", table, err)
	}
	return out, nil
}
