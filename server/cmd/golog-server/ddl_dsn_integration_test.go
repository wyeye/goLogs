package main

// database.ddl_dsn end to end: the application account is DML-only, a dedicated
// DDL account creates the hot day tables (docs/storage.md §4.2). Same
// infrastructure and skip rules as integration_test.go.

import (
	"context"
	"crypto/sha1"
	"database/sql"
	"encoding/hex"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
)

// dmlOnlyMySQLDSN prepares the isolated schema of env the way production looks:
// the static tables exist (the DBA created them once) and the returned DSN is an
// account with DML rights only.
func dmlOnlyMySQLDSN(t *testing.T, env *testEnv) (appDSN string, db *sqldb.DB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db, err := sqldb.Open(ctx, sqldb.Config{DSN: env.mysqlDSN, Dialect: "mysql", MaxOpenConns: 4, MaxIdleConns: 2})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, sqldb.ApplyStaticDDL(ctx, db))

	cfg, err := mysql.ParseDSN(env.mysqlDSN)
	require.NoError(t, err)
	// MySQL accounts are server-global and other tests create DML-only logins
	// too: name this one after the isolated schema.
	sum := sha1.Sum([]byte(cfg.DBName))
	user, pass := "gl_app_"+hex.EncodeToString(sum[:])[:10], "app-dml-pw"
	admin, err := sql.Open("mysql", env.mysqlDSN)
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	for _, stmt := range []string{
		"DROP USER IF EXISTS '" + user + "'@'%'",
		"CREATE USER '" + user + "'@'%' IDENTIFIED BY '" + pass + "'",
		"GRANT SELECT, INSERT, UPDATE, DELETE ON `" + cfg.DBName + "`.* TO '" + user + "'@'%'",
	} {
		_, err = admin.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	t.Cleanup(func() {
		_, _ = admin.ExecContext(context.Background(), "DROP USER IF EXISTS '"+user+"'@'%'")
	})
	cfg.User, cfg.Passwd = user, pass
	return cfg.FormatDSN(), db
}

// dayTablesOf returns the today..today+lookahead day tables of cfg.
func dayTablesOf(cfg *config.Config) []string {
	loc, _ := time.LoadLocation(cfg.BucketTZ)
	if loc == nil {
		loc = time.UTC
	}
	var names []string
	today := time.Now().In(loc)
	for d := 0; d <= cfg.Retention.DDLLookaheadDays; d++ {
		for _, kind := range sqldb.DayTableKinds() {
			names = append(names, sqldb.DayTableName(kind.Prefix(), today.AddDate(0, 0, d), loc))
		}
	}
	return names
}

// TestDDLDSNCreatesDayTablesWithDMLOnlyAppAccount: without any --auto-migrate,
// the server starts with a DML-only application account, creates the missing
// day tables through database.ddl_dsn, and the hourly retention check recreates
// a table that disappears later.
func TestDDLDSNCreatesDayTablesWithDMLOnlyAppAccount(t *testing.T) {
	env := newTestEnv(t, "ddldsn")
	appDSN, admin := dmlOnlyMySQLDSN(t, env)

	cfg := testConfig(env, config.Roles{config.RoleQuery, config.RoleRetention})
	cfg.Node.ID = "ddldsn-a"
	cfg.Storage.Type = config.StorageTypeLocal // the DB is what this test is about
	cfg.Storage.Local.Dir = t.TempDir()
	cfg.MySQL.DSN = appDSN
	cfg.Database.DDLDSN = env.mysqlDSN // the privileged account of the test schema

	want := dayTablesOf(cfg)
	ctx := context.Background()
	missing, err := admin.CheckTables(ctx, want)
	require.NoError(t, err)
	require.ElementsMatch(t, want, missing, "the schema starts without day tables")

	// Production mode: no AutoMigrate. The DML-only account cannot create them.
	app := startApp(t, cfg, Options{Dev: true})
	require.NotNil(t, app)

	missing, err = admin.CheckTables(ctx, want)
	require.NoError(t, err)
	require.Empty(t, missing, "start-up must create today..today+lookahead through ddl_dsn")

	// A table that disappears later is recreated by the retention check
	// (ddl_watch_interval is 1s in the test config).
	gone := want[len(want)-1]
	_, err = admin.ExecContext(ctx, "DROP TABLE "+gone)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		m, cerr := admin.CheckTables(ctx, []string{gone})
		return cerr == nil && len(m) == 0
	}, 20*time.Second, 200*time.Millisecond, "the watch loop must recreate %s", gone)
}

// TestWithoutDDLDSNMissingDayTablesStayMissing: the default (no ddl_dsn) is the
// unchanged DBA workflow: a DML-only server starts, warns and creates nothing.
func TestWithoutDDLDSNMissingDayTablesStayMissing(t *testing.T) {
	env := newTestEnv(t, "noddldsn")
	appDSN, admin := dmlOnlyMySQLDSN(t, env)

	cfg := testConfig(env, config.Roles{config.RoleQuery, config.RoleRetention})
	cfg.Node.ID = "ddldsn-b"
	cfg.Storage.Type = config.StorageTypeLocal
	cfg.Storage.Local.Dir = t.TempDir()
	cfg.MySQL.DSN = appDSN

	startApp(t, cfg, Options{Dev: true})
	time.Sleep(3 * time.Second) // a few watch rounds
	want := dayTablesOf(cfg)
	missing, err := admin.CheckTables(context.Background(), want)
	require.NoError(t, err)
	require.ElementsMatch(t, want, missing)
}
