// Package dbtest provides the dialect-parameterised, isolated test database of
// the relational integration tests. It deliberately does NOT import sqldb, so
// that sqldb's own tests can use it without an import cycle; repository tests
// use the thin wrapper internal/platform/sqldbtest, which opens a sqldb.DB on
// the database created here.
//
// GOLOG_TEST_DB_DRIVER selects the dialect:
//
//	""/"mysql"  MySQL 8.0 (the default; the CI configuration)
//	"goldendb"  GoldenDB through the same fixtures as MySQL
//	"postgres"  PostgreSQL 16+ (the dialect-neutral alternative)
//
// The DSN with CREATE/DROP DATABASE rights comes from GOLOG_TEST_MYSQL_ROOT_DSN
// (MySQL, no database part) or GOLOG_TEST_PG_ROOT_DSN (PostgreSQL) — see
// deploy/test.env. Without it the test is skipped, so `go test ./...` keeps
// working without any infrastructure.
//
// Every fixture creates the isolated database golog_test_<name> and drops it when
// the test ends, which keeps the parallel test binaries of different workers
// apart.
package dbtest

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	// Register the "pgx" database/sql driver for the administrative statements
	// of the PostgreSQL fixture (CREATE/DROP DATABASE).
	_ "github.com/jackc/pgx/v5/stdlib"
)

// Environment variables read by this package.
const (
	// EnvDriver selects the dialect of the repository integration tests.
	EnvDriver = "GOLOG_TEST_DB_DRIVER"
	// EnvMySQLRootDSN is the MySQL DSN with CREATE/DROP DATABASE rights.
	EnvMySQLRootDSN = "GOLOG_TEST_MYSQL_ROOT_DSN"
	// EnvPostgresRootDSN is the PostgreSQL DSN with CREATE/DROP DATABASE
	// rights.
	EnvPostgresRootDSN = "GOLOG_TEST_PG_ROOT_DSN"

	// DriverMySQL, DriverGoldenDB and DriverPostgres are the accepted values of
	// EnvDriver.
	DriverMySQL    = "mysql"
	DriverGoldenDB = "goldendb"
	DriverPostgres = "postgres"

	// PostgresMaintenanceDB is the database the PostgreSQL fixture connects to
	// in order to create and drop the test database.
	PostgresMaintenanceDB = "postgres"
	// PostgresSchema is what a PostgreSQL connection reports as its schema
	// (the default search_path).
	PostgresSchema = "public"
	// adminTimeout bounds the CREATE/DROP DATABASE statements.
	adminTimeout = 60 * time.Second
)

// dbNameRe is the shape of the database names this package creates. It matches
// sqldb.ValidateTableName, which is what makes the interpolation into the
// CREATE/DROP DATABASE statements safe.
var dbNameRe = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

// Driver returns the dialect selected by GOLOG_TEST_DB_DRIVER (default "mysql").
func Driver() string {
	switch v := strings.ToLower(strings.TrimSpace(os.Getenv(EnvDriver))); v {
	case "":
		return DriverMySQL
	case "postgresql", "pg":
		return DriverPostgres
	default:
		return v
	}
}

// IsPostgres reports whether the tests run on the PostgreSQL dialect.
func IsPostgres() bool { return Driver() == DriverPostgres }

// Database is one isolated, empty test database.
type Database struct {
	// Driver is the dialect name ("mysql", "goldendb" or "postgres").
	Driver string
	// Name is the database name ("golog_test_<name>").
	Name string
	// Schema is the schema a connection to Name reports: the database name
	// itself for MySQL, "public" for PostgreSQL.
	Schema string
	// DSN is a connection string to Name (with the rights of the root DSN).
	DSN string
}

// New creates the isolated database golog_test_<name> from scratch and drops it
// (and everything in it) when the test ends. It skips the test when the root DSN
// of the selected dialect is not configured.
func New(t *testing.T, name string) *Database {
	t.Helper()
	dbName := "golog_test_" + name
	require.True(t, dbNameRe.MatchString(dbName),
		"database name %q must match %s", dbName, dbNameRe)
	ctx, cancel := context.WithTimeout(context.Background(), adminTimeout)
	defer cancel()
	switch Driver() {
	case DriverMySQL, DriverGoldenDB:
		return newMySQL(t, ctx, dbName)
	case DriverPostgres:
		return newPostgres(t, ctx, dbName)
	default:
		t.Fatalf("%s=%q: want %q or %q", EnvDriver, Driver(), DriverMySQL, DriverPostgres)
		return nil
	}
}

// newMySQL creates the test database through the MySQL root DSN.
func newMySQL(t *testing.T, ctx context.Context, dbName string) *Database {
	t.Helper()
	root := os.Getenv(EnvMySQLRootDSN)
	if root == "" {
		t.Skipf("%s not set; skipping MySQL integration test", EnvMySQLRootDSN)
	}
	adminCfg, err := mysql.ParseDSN(root)
	require.NoError(t, err)
	adminCfg.DBName = ""
	adminCfg.MultiStatements = true
	admin, err := sql.Open("mysql", adminCfg.FormatDSN())
	require.NoError(t, err)
	defer func() { _ = admin.Close() }()

	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+dbName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+dbName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), adminTimeout)
		defer ccancel()
		admin2, aerr := sql.Open("mysql", adminCfg.FormatDSN())
		if aerr != nil {
			return
		}
		defer func() { _ = admin2.Close() }()
		_, _ = admin2.ExecContext(cctx, "DROP DATABASE IF EXISTS "+dbName)
	})

	userCfg, err := mysql.ParseDSN(root)
	require.NoError(t, err)
	userCfg.DBName = dbName
	return &Database{Driver: Driver(), Name: dbName, Schema: dbName, DSN: userCfg.FormatDSN()}
}

// newPostgres creates the test database through the PostgreSQL root DSN. One
// database is the closest analogue of a MySQL database here: an isolated
// namespace per fixture, dropped WITH (FORCE) so a leaked pool cannot block the
// cleanup.
func newPostgres(t *testing.T, ctx context.Context, dbName string) *Database {
	t.Helper()
	root := os.Getenv(EnvPostgresRootDSN)
	if root == "" {
		t.Skipf("%s not set; skipping PostgreSQL integration test", EnvPostgresRootDSN)
	}
	adminDSN, err := postgresDSNWithDatabase(root, PostgresMaintenanceDB)
	require.NoError(t, err)
	admin, err := sql.Open("pgx", adminDSN)
	require.NoError(t, err)
	defer func() { _ = admin.Close() }()

	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+dbName+" WITH (FORCE)")
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+dbName)
	require.NoError(t, err)
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), adminTimeout)
		defer ccancel()
		admin2, aerr := sql.Open("pgx", adminDSN)
		if aerr != nil {
			return
		}
		defer func() { _ = admin2.Close() }()
		_, _ = admin2.ExecContext(cctx, "DROP DATABASE IF EXISTS "+dbName+" WITH (FORCE)")
	})

	dsn, err := postgresDSNWithDatabase(root, dbName)
	require.NoError(t, err)
	return &Database{Driver: DriverPostgres, Name: dbName, Schema: PostgresSchema, DSN: dsn}
}

// postgresDSNWithDatabase returns root pointed at dbName, keeping every other
// setting (sslmode, user, password, connect_timeout, ...).
//
// It rewrites the string instead of the parsed config, because pgx.ConnConfig
// pins the original connection string (ConnString returns it verbatim), so
// assigning ConnConfig.Database afterwards has no effect.
func postgresDSNWithDatabase(root, dbName string) (string, error) {
	var dsn string
	if strings.HasPrefix(root, "postgres://") || strings.HasPrefix(root, "postgresql://") {
		u, err := url.Parse(root)
		if err != nil {
			return "", fmt.Errorf("parse %q: %w", root, err)
		}
		u.Path = "/" + dbName
		q := u.Query()
		q.Del("dbname")
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		// libpq keyword/value form: a later setting overrides an earlier one.
		dsn = strings.TrimSpace(root) + " dbname=" + dbName
	}
	// Prove the rewrite produced what the fixture needs before using it.
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return "", fmt.Errorf("parse rewritten DSN: %w", err)
	}
	if cfg.Database != dbName {
		return "", fmt.Errorf("rewritten DSN points at database %q, want %q", cfg.Database, dbName)
	}
	return dsn, nil
}
