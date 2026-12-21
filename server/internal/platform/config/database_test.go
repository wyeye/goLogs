package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// pgDocument is a valid document that configures the relational database
// through the dialect-neutral database section.
const pgDocument = `
roles: [collector]
database:
  driver: postgres
  dsn: "postgres://golog:strong-db-pass@127.0.0.1:15432/golog?sslmode=disable"
  schema: golog
  max_open_conns: 7
  max_idle_conns: 3
  conn_max_lifetime: 10m
redis:
  addrs: ["127.0.0.1:6379"]
`

func TestDatabaseSectionPostgres(t *testing.T) {
	cfg, err := Parse([]byte(pgDocument))
	require.NoError(t, err)

	db := cfg.ResolveDatabase()
	require.Equal(t, "postgres", db.Driver)
	require.Equal(t, "postgres://golog:strong-db-pass@127.0.0.1:15432/golog?sslmode=disable", db.DSN)
	require.Equal(t, "golog", db.Schema)
	require.Equal(t, 7, db.MaxOpenConns)
	require.Equal(t, 3, db.MaxIdleConns)
	require.Equal(t, "10m0s", db.ConnMaxLifetime.D().String())
	// The legacy section keeps its documented defaults.
	require.Equal(t, "mysql", cfg.MySQL.Dialect)
}

func TestDatabaseSectionDefaults(t *testing.T) {
	cfg, err := Parse([]byte(minimalCollector))
	require.NoError(t, err)

	db := cfg.ResolveDatabase()
	require.Equal(t, "mysql", db.Driver, "the mysql section is the default driver")
	require.Equal(t, "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog", db.DSN)
	require.Empty(t, db.Schema)
	require.Equal(t, 32, db.MaxOpenConns, "pool defaults keep living in the mysql section")
	require.Equal(t, 16, db.MaxIdleConns)
}

func TestDatabaseSectionOverridesLegacyFieldByField(t *testing.T) {
	doc := minimalCollector + `
database:
  max_open_conns: 5
  max_idle_conns: 2
`
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	db := cfg.ResolveDatabase()
	require.Equal(t, 5, db.MaxOpenConns)
	require.Equal(t, 2, db.MaxIdleConns)
	require.Equal(t, "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog", db.DSN, "the DSN still comes from mysql")
	require.Equal(t, "mysql", db.Driver)
}

func TestDatabaseSectionConflictingDSN(t *testing.T) {
	doc := `
roles: [collector]
database:
  dsn: "postgres://golog:strong-db-pass@127.0.0.1:15432/golog"
mysql:
  dsn: "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
`
	_, err := Parse([]byte(doc))
	require.Error(t, err)
	require.Contains(t, err.Error(), "database.dsn")
	require.Contains(t, err.Error(), "mysql.dsn")
}

func TestDatabaseSectionRejectsSchemaWithoutPostgres(t *testing.T) {
	doc := minimalCollector + `
database:
  schema: golog
`
	_, err := Parse([]byte(doc))
	require.Error(t, err)
	require.Contains(t, err.Error(), "database.schema")
}

func TestDatabaseSectionUnknownDriver(t *testing.T) {
	doc := `
roles: [collector]
database:
  driver: oracle
  dsn: "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
`
	_, err := Parse([]byte(doc))
	require.Error(t, err)
	require.Contains(t, err.Error(), "database.driver")
}

func TestDatabaseSectionConflictingDriver(t *testing.T) {
	doc := `
roles: [collector]
database:
  driver: postgres
  dsn: "postgres://golog:strong-db-pass@127.0.0.1:15432/golog"
mysql:
  dialect: goldendb
  dsn: "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
`
	_, err := Parse([]byte(doc))
	require.Error(t, err)
	require.Contains(t, err.Error(), "contradict")
}

func TestMySQLDialectIsDatabaseDriver(t *testing.T) {
	doc := `
roles: [collector]
mysql:
  dsn: "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog"
  dialect: goldendb
redis:
  addrs: ["127.0.0.1:6379"]
`
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, "goldendb", cfg.ResolveDatabase().Driver)
}

// databaseOnlyCollector configures the database exclusively through the
// database section, so an environment override cannot collide with the legacy
// mysql.dsn.
const databaseOnlyCollector = `
roles: [collector]
database:
  dsn: "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
`

func TestDatabaseEnvOverrides(t *testing.T) {
	t.Setenv(EnvDBDSN, "postgres://golog:env@127.0.0.1:15432/golog?sslmode=disable")
	t.Setenv(EnvDBDriver, "postgres")
	t.Setenv(EnvDBSchema, "golog_test")
	cfg, err := Parse([]byte(databaseOnlyCollector))
	require.NoError(t, err)
	db := cfg.ResolveDatabase()
	require.Equal(t, "postgres", db.Driver)
	require.Equal(t, "postgres://golog:env@127.0.0.1:15432/golog?sslmode=disable", db.DSN)
	require.Equal(t, "golog_test", db.Schema)
}

func TestLegacyMySQLEnvStillWorks(t *testing.T) {
	t.Setenv(EnvMySQLDSN, "golog:env@tcp(127.0.0.1:3306)/golog")
	doc := `
roles: [collector]
mysql:
  dsn: "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
`
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, "golog:env@tcp(127.0.0.1:3306)/golog", cfg.ResolveDatabase().DSN)
}

func TestRedactedMasksDatabaseDSN(t *testing.T) {
	cfg, err := Parse([]byte(pgDocument))
	require.NoError(t, err)
	red := cfg.Redacted()
	require.Contains(t, red.Database.DSN, "postgres://golog:"+RedactedString+"@")
	require.NotContains(t, red.Database.DSN, "secret")
	require.NotContains(t, red.String(), "golog:strong-db-pass@")

	// The legacy section is masked the same way it always was.
	legacy, err := Parse([]byte(minimalCollector))
	require.NoError(t, err)
	require.NotContains(t, legacy.Redacted().String(), "golog:strong-db-pass@")

	// A password query parameter is masked too (both spellings).
	kv := cfg.Database
	kv.DSN = "host=127.0.0.1 user=golog password=secret dbname=golog"
	c2 := *cfg
	c2.Database = kv
	require.NotContains(t, c2.Redacted().Database.DSN, "secret")
}

func TestDatabaseSectionRoundTripFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "golog.yaml")
	require.NoError(t, os.WriteFile(path, []byte(pgDocument), 0o600))
	cfg, err := Load(path)
	require.NoError(t, err)
	require.Equal(t, "postgres", cfg.ResolveDatabase().Driver)
	require.Equal(t, "golog", cfg.Database.Schema, "the raw section is kept for printing")
}

const ddlDSNDocument = `
roles: [collector]
database:
  driver: mysql
  dsn: "app:app-pw@tcp(127.0.0.1:3306)/golog"
  ddl_dsn: "ddl:ddl-pw@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
`

func TestDDLDSNIsOptionalAndResolved(t *testing.T) {
	cfg, err := Parse([]byte(pgDocument))
	require.NoError(t, err)
	require.Empty(t, cfg.ResolveDatabase().DDLDSN, "no DDL account unless configured")

	cfg, err = Parse([]byte(ddlDSNDocument))
	require.NoError(t, err)
	require.Equal(t, "ddl:ddl-pw@tcp(127.0.0.1:3306)/golog", cfg.ResolveDatabase().DDLDSN)
}

func TestDDLDSNEnvOverride(t *testing.T) {
	t.Setenv(EnvDBDDLDSN, "ddl:env-pw@tcp(127.0.0.1:3306)/golog")
	cfg, err := Parse([]byte(ddlDSNDocument))
	require.NoError(t, err)
	require.Equal(t, "ddl:env-pw@tcp(127.0.0.1:3306)/golog", cfg.ResolveDatabase().DDLDSN)
}

// The DDL account is a more powerful secret than the application account; it
// must never be printed or logged.
func TestDDLDSNIsRedacted(t *testing.T) {
	cfg, err := Parse([]byte(ddlDSNDocument))
	require.NoError(t, err)
	red := cfg.Redacted()
	require.Contains(t, red.Database.DDLDSN, RedactedString)
	require.NotContains(t, red.Database.DDLDSN, "ddl-pw")
	for _, out := range []string{cfg.String(), cfg.LogValue().String()} {
		require.NotContains(t, out, "ddl-pw")
		require.NotContains(t, out, "app-pw")
	}
}

// The legacy mysql section keeps configuring the application account while
// database.ddl_dsn adds the DDL account (the layout of deploy/golog.example.yaml).
func TestDDLDSNWithLegacyMySQLSection(t *testing.T) {
	doc := `
roles: [collector]
mysql:
  dsn: "app:app-pw@tcp(127.0.0.1:3306)/golog"
database:
  ddl_dsn: "ddl:ddl-pw@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
`
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	db := cfg.ResolveDatabase()
	require.Equal(t, "app:app-pw@tcp(127.0.0.1:3306)/golog", db.DSN)
	require.Equal(t, "ddl:ddl-pw@tcp(127.0.0.1:3306)/golog", db.DDLDSN)
}
