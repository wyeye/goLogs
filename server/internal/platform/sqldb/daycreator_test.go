package sqldb

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestNewDayTableCreatorValidation(t *testing.T) {
	t.Parallel()
	_, err := NewDayTableCreator(Config{Dialect: "mysql"})
	require.Error(t, err, "an empty DDL DSN must be rejected")
	_, err = NewDayTableCreator(Config{DSN: "u:p@tcp(127.0.0.1:1)/db", Dialect: "oracle"})
	require.Error(t, err)
	c, err := NewDayTableCreator(Config{DSN: "u:p@tcp(127.0.0.1:1)/db", Dialect: "goldendb"})
	require.NoError(t, err, "constructing must not connect")
	require.NotNil(t, c)

	// A malformed DSN is rejected up front (nothing connects), for both dialects,
	// and the error does not echo the password.
	for _, tc := range []struct{ dialect, dsn string }{
		{"mysql", "ddl:s3cr3t-pw@tcp(127.0.0.1:3306)golog"},
		{"goldendb", "not a dsn s3cr3t-pw"},
		{"postgres", "postgres://ddl:s3cr3t-pw@host:notaport/golog"},
	} {
		_, err = NewDayTableCreator(Config{DSN: tc.dsn, Dialect: tc.dialect})
		require.Errorf(t, err, "%s: %q must be rejected", tc.dialect, tc.dsn)
		require.NotContains(t, err.Error(), "s3cr3t-pw", tc.dialect)
	}
	_, err = NewDayTableCreator(Config{DSN: "postgres://ddl:pw@127.0.0.1:5432/golog", Dialect: "pg"})
	require.NoError(t, err, "a valid PostgreSQL DSN constructs without connecting")

	var nilCreator *DayTableCreator
	require.Error(t, nilCreator.EnsureDayTables(context.Background(), nil, time.UTC))
	require.NoError(t, c.EnsureDayTables(context.Background(), nil, time.UTC), "no days = no connection")
}

// TestDayTableCreatorUnreachableDoesNotLeakDSN: a DDL endpoint that is down
// yields an error, and the error never carries the DDL password.
func TestDayTableCreatorUnreachableDoesNotLeakDSN(t *testing.T) {
	t.Parallel()
	c, err := NewDayTableCreator(Config{DSN: "ddl:s3cr3t-pass@tcp(127.0.0.1:1)/golog", Dialect: "mysql"})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err = c.EnsureDayTables(ctx, []time.Time{time.Now()}, time.UTC)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "s3cr3t-pass")
}

// accountSuffix derives a short, stable, identifier-safe suffix from a DSN's
// database name, so concurrently running tests never share (or drop) a login.
func accountSuffix(dsn string) string {
	sum := sha1.Sum([]byte(dsn))
	return hex.EncodeToString(sum[:])[:10]
}

// splitAccounts creates the two logins of docs/storage.md §4.2 on the test
// database and returns their DSNs: the application account has DML rights only,
// the DDL account (database.ddl_dsn) has the least a day-table creator needs.
//
//	MySQL/GoldenDB: DML on db.*          |  CREATE on db.*
//	PostgreSQL:     DML on schema tables |  CREATE on the schema, plus default
//	                (via default privs)  |  privileges so that the tables it
//	                                     |  creates are usable by the app role
func splitAccounts(t *testing.T, env *testEnv) (appDSN, ddlDSN string) {
	t.Helper()
	ctx := context.Background()
	// Accounts are server-global (not per database) and "go test ./..." runs
	// packages in parallel: name them after the isolated test database.
	suffix := accountSuffix(env.dsn)
	app, ddl, pass := "gl_app_"+suffix, "gl_ddl_"+suffix, "split-pw"
	if IsPostgres(env.db.Dialect) {
		u, err := url.Parse(env.dsn)
		require.NoError(t, err)
		drop := func() {
			for _, r := range []string{app, ddl} {
				_, _ = env.db.ExecContext(context.Background(), "DROP OWNED BY "+r)
				_, _ = env.db.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+r)
			}
		}
		drop() // leftovers of an aborted run; errors are fine when the roles do not exist yet
		t.Cleanup(drop)
		for _, stmt := range []string{
			"CREATE ROLE " + app + " LOGIN PASSWORD '" + pass + "'",
			"CREATE ROLE " + ddl + " LOGIN PASSWORD '" + pass + "'",
			// PostgreSQL 15+ already denies PUBLIC the right to create in schema
			// public; keep the test independent of the server's version.
			"REVOKE CREATE ON SCHEMA public FROM PUBLIC",
			"GRANT USAGE ON SCHEMA public TO " + app,
			"GRANT USAGE, CREATE ON SCHEMA public TO " + ddl,
			// Tables are owned by the creator: hand every table the DDL account
			// creates to the application role, or the app would not see them.
			"ALTER DEFAULT PRIVILEGES FOR ROLE " + ddl + " IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO " + app,
		} {
			_, err = env.db.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		// Static tables already exist (created by the privileged account).
		_, err = env.db.ExecContext(ctx, "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO "+app)
		require.NoError(t, err)
		withUser := func(name string) string {
			c := *u
			c.User = url.UserPassword(name, pass)
			return c.String()
		}
		return withUser(app), withUser(ddl)
	}
	cfg, err := mysql.ParseDSN(env.dsn)
	require.NoError(t, err)
	drop := func() {
		for _, u := range []string{app, ddl} {
			_, _ = env.db.ExecContext(context.Background(), "DROP USER IF EXISTS '"+u+"'@'%'")
		}
	}
	drop()
	t.Cleanup(drop)
	for _, stmt := range []string{
		"CREATE USER '" + app + "'@'%' IDENTIFIED BY '" + pass + "'",
		"GRANT SELECT, INSERT, UPDATE, DELETE ON `" + cfg.DBName + "`.* TO '" + app + "'@'%'",
		"CREATE USER '" + ddl + "'@'%' IDENTIFIED BY '" + pass + "'",
		"GRANT CREATE ON `" + cfg.DBName + "`.* TO '" + ddl + "'@'%'",
	} {
		_, err = env.db.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	withUser := func(name string) string {
		c := *cfg
		c.User, c.Passwd = name, pass
		return c.FormatDSN()
	}
	return withUser(app), withUser(ddl)
}

// TestDayTableCreatorSplitsAppAndDDLAccounts is the point of database.ddl_dsn:
// the application account cannot create a table, the DDL account can, and the
// application account then reads/writes the new table.
func TestDayTableCreatorSplitsAppAndDDLAccounts(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	appDSN, ddlDSN := splitAccounts(t, env)

	app, err := Open(ctx, Config{DSN: appDSN, Dialect: env.driver, MaxOpenConns: 2, MaxIdleConns: 1})
	require.NoError(t, err)
	t.Cleanup(func() { _ = app.Close() })

	day := time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)
	names := []string{"log_hot_20250601", "span_hot_20250601", "log_hot_20250602", "span_hot_20250602"}

	// The application account is DML-only: creating a day table must fail.
	require.Error(t, CreateDayTable(ctx, app, KindLog, day, time.UTC),
		"the application account must not be able to create tables")
	missing, err := app.CheckTables(ctx, names)
	require.NoError(t, err)
	require.ElementsMatch(t, names, missing)

	// The DDL account has the minimum rights (no SELECT/INSERT/DROP/ALTER) and is
	// enough to create the tables, idempotently.
	creator, err := NewDayTableCreator(Config{DSN: ddlDSN, Dialect: env.driver})
	require.NoError(t, err)
	days := []time.Time{day, day.AddDate(0, 0, 1)}
	require.NoError(t, creator.EnsureDayTables(ctx, days, time.UTC))
	require.NoError(t, creator.EnsureDayTables(ctx, days, time.UTC))

	missing, err = app.CheckTables(ctx, names)
	require.NoError(t, err)
	require.Empty(t, missing)

	// The application account uses what the DDL account created.
	var n int
	require.NoError(t, app.QueryRowContext(ctx, "SELECT COUNT(*) FROM log_hot_20250601").Scan(&n))
	require.Zero(t, n)
	_, err = app.ExecContext(ctx, strings.Join([]string{
		"INSERT INTO span_hot_20250601 (trace_id, span_id, service, name, start_us, duration_us, recv_us)",
		"VALUES ('t', 's', 'svc', 'root', 1, 2, 3)",
	}, " "))
	require.NoError(t, err)

	// MySQL/GoldenDB: the DDL account holds CREATE on the schema and nothing
	// else, so it can neither drop tables nor read log data. PostgreSQL has no
	// such thing as a CREATE-only table creator: the owner of a table can always
	// drop and read it, so the DDL role (which owns the day tables) can too. The
	// server never does either; the privilege boundary there is "the application
	// role cannot create or drop", which is asserted above.
	if !IsPostgres(env.db.Dialect) {
		ddl, err := Open(ctx, Config{DSN: ddlDSN, Dialect: env.driver, MaxOpenConns: 1, MaxIdleConns: 1})
		require.NoError(t, err)
		t.Cleanup(func() { _ = ddl.Close() })
		_, err = ddl.ExecContext(ctx, "DROP TABLE log_hot_20250601")
		require.Error(t, err, "a CREATE-only account must not be able to drop tables")
		require.Error(t, ddl.QueryRowContext(ctx, "SELECT COUNT(*) FROM span_hot_20250601").Scan(&n),
			"a CREATE-only account must not be able to read log data")
	}
}
