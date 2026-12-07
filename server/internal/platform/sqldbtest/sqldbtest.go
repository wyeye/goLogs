// Package sqldbtest is the dialect-parameterised integration-test fixture of the
// relational repositories: it creates the isolated database of the selected
// dialect (see internal/platform/dbtest), opens a sqldb.DB on it and applies the
// static DDL, so every repository integration test runs unchanged on MySQL and
// on PostgreSQL.
//
//	# MySQL (default)
//	source deploy/test.env && go test ./internal/...
//	# PostgreSQL
//	source deploy/test.env && GOLOG_TEST_DB_DRIVER=postgres go test ./internal/...
package sqldbtest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/dbtest"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/migrations"
)

// Driver returns the dialect selected by GOLOG_TEST_DB_DRIVER (default "mysql").
func Driver() string { return dbtest.Driver() }

// IsPostgres reports whether the tests run on the PostgreSQL dialect.
func IsPostgres() bool { return dbtest.IsPostgres() }

// Env is one isolated test database with a sqldb pool on it and the static DDL
// applied.
type Env struct {
	// DB is the pool on the isolated database.
	DB *sqldb.DB
	// Driver is the dialect name ("mysql", "goldendb" or "postgres").
	Driver string
	// DBName is the database name ("golog_test_<name>").
	DBName string
	// Schema is what DB.Schema() must report: the MySQL database name or the
	// PostgreSQL schema ("public").
	Schema string
	// DSN is the connection string of DB.
	DSN string
}

// New creates the isolated database golog_test_<name> from scratch, opens a pool
// on it, applies the static DDL and drops the database when the test ends.
func New(t *testing.T, name string) *Env {
	t.Helper()
	return NewWithPool(t, name, 8, 4)
}

// NewWithPool is New with an explicit pool size.
func NewWithPool(t *testing.T, name string, maxOpen, maxIdle int) *Env {
	t.Helper()
	database := dbtest.New(t, name)
	return open(t, database, maxOpen, maxIdle)
}

// Open opens a pool on an existing fixture database (useful when a test needs a
// second, independent pool).
func Open(t *testing.T, database *dbtest.Database, maxOpen, maxIdle int) *Env {
	t.Helper()
	return open(t, database, maxOpen, maxIdle)
}

// open opens the pool and applies the static DDL. Applying the DDL right after
// creating the database keeps every caller identical to the previous
// per-package fixtures.
func open(t *testing.T, database *dbtest.Database, maxOpen, maxIdle int) *Env {
	t.Helper()
	ctx := context.Background()
	if database.Driver == dbtest.DriverPostgres {
		// The embedded PostgreSQL DDL is landed by the DDL/migrations
		// workstream; until it is embedded there is nothing to apply and the
		// test cannot run on this dialect.
		if _, err := migrations.Static(dbtest.DriverPostgres); err != nil {
			t.Skipf("no embedded PostgreSQL DDL yet (migrations/%s): %v", dbtest.DriverPostgres, err)
		}
	}
	// The connection lifetimes keep their sqldb defaults (30m/5m).
	db, err := sqldb.Open(ctx, sqldb.Config{
		DSN:          database.DSN,
		Dialect:      database.Driver,
		MaxOpenConns: maxOpen,
		MaxIdleConns: maxIdle,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.Equal(t, database.Schema, db.Schema())
	require.NoError(t, sqldb.ApplyStaticDDL(ctx, db))
	return &Env{
		DB:     db,
		Driver: database.Driver,
		DBName: database.Name,
		Schema: database.Schema,
		DSN:    database.DSN,
	}
}
