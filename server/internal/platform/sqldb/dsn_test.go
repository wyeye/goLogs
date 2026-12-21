package sqldb

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/migrations"
)

func TestBuildDSNAppliesDefaults(t *testing.T) {
	t.Parallel()
	cfg, dsn, err := buildDSN("root:golog@tcp(127.0.0.1:13306)/golog")
	require.NoError(t, err)
	require.Equal(t, "golog", cfg.DBName)
	require.Equal(t, "root", cfg.User)
	require.False(t, cfg.ParseTime)
	require.False(t, cfg.InterpolateParams)
	require.False(t, cfg.MultiStatements)
	require.Equal(t, 5*time.Second, cfg.Timeout)
	require.Equal(t, 30*time.Second, cfg.ReadTimeout)
	require.Equal(t, 30*time.Second, cfg.WriteTimeout)
	require.Equal(t, []string{"utf8mb4"}, charsetsOf(t, cfg))

	require.Contains(t, dsn, "charset=utf8mb4")
	require.Contains(t, dsn, "timeout=5s")
	require.Contains(t, dsn, "readTimeout=30s")
	require.Contains(t, dsn, "writeTimeout=30s")
	require.NotContains(t, dsn, "parseTime")
	require.NotContains(t, dsn, "interpolateParams")
	require.NotContains(t, dsn, "multiStatements")
}

func TestBuildDSNHonoursExplicitParams(t *testing.T) {
	t.Parallel()
	raw := "user:pass@tcp(127.0.0.1:13306)/golog?charset=latin1&parseTime=true&interpolateParams=true&multiStatements=true&timeout=1s&readTimeout=2s"
	cfg, dsn, err := buildDSN(raw)
	require.NoError(t, err)
	require.True(t, cfg.ParseTime)
	require.True(t, cfg.InterpolateParams)
	require.True(t, cfg.MultiStatements)
	require.Equal(t, time.Second, cfg.Timeout)
	require.Equal(t, 2*time.Second, cfg.ReadTimeout)
	require.Equal(t, 30*time.Second, cfg.WriteTimeout, "missing timeouts still get the default")
	require.Equal(t, []string{"latin1"}, charsetsOf(t, cfg))

	require.Contains(t, dsn, "charset=latin1")
	require.Contains(t, dsn, "parseTime=true")
	require.Contains(t, dsn, "interpolateParams=true")
	require.Contains(t, dsn, "multiStatements=true")
	require.Contains(t, dsn, "timeout=1s")
	require.Contains(t, dsn, "readTimeout=2s")
	require.Contains(t, dsn, "writeTimeout=30s")
}

func TestBuildDSNErrors(t *testing.T) {
	t.Parallel()
	_, _, err := buildDSN("")
	require.Error(t, err)
	_, _, err = buildDSN("   ")
	require.Error(t, err)
	_, _, err = buildDSN("user:pass@tcp(127.0.0.1:13306)golog") // missing '/'
	require.Error(t, err)
}

func TestDSNParamSet(t *testing.T) {
	t.Parallel()
	require.Nil(t, dsnParamSet("user:pass@tcp(h:3306)/db"))
	require.Equal(t, map[string]bool{"charset": true, "loc": true},
		dsnParamSet("user:pass@tcp(h:3306)/db?charset=utf8mb4&loc=UTC"))
	// A '?' inside the password is not the parameter separator.
	require.Equal(t, map[string]bool{"charset": true},
		dsnParamSet("user:p?ss@tcp(h:3306)/db?charset=utf8mb4"))
}

func TestConfigWithDefaults(t *testing.T) {
	t.Parallel()
	cfg, err := Config{}.withDefaults()
	require.NoError(t, err)
	require.Equal(t, defaultMaxOpenConns, cfg.MaxOpenConns)
	require.Equal(t, defaultMaxIdleConns, cfg.MaxIdleConns)
	require.Equal(t, defaultConnMaxLifetime, cfg.ConnMaxLifetime)
	require.Equal(t, defaultConnMaxIdleTime, cfg.ConnMaxIdleTime)

	custom, err := Config{
		MaxOpenConns:    4,
		MaxIdleConns:    2,
		ConnMaxLifetime: time.Minute,
		ConnMaxIdleTime: time.Second,
	}.withDefaults()
	require.NoError(t, err)
	require.Equal(t, 4, custom.MaxOpenConns)
	require.Equal(t, 2, custom.MaxIdleConns)
	require.Equal(t, time.Minute, custom.ConnMaxLifetime)
	require.Equal(t, time.Second, custom.ConnMaxIdleTime)

	_, err = Config{MaxOpenConns: -1}.withDefaults()
	require.Error(t, err)
	_, err = Config{MaxIdleConns: -1}.withDefaults()
	require.Error(t, err)
	_, err = Config{ConnMaxLifetime: -time.Second}.withDefaults()
	require.Error(t, err)
	_, err = Config{ConnMaxIdleTime: -time.Second}.withDefaults()
	require.Error(t, err)
}

func TestOpenValidation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	_, err := Open(ctx, Config{Dialect: "mysql"})
	require.ErrorContains(t, err, "empty DSN")

	_, err = Open(ctx, Config{DSN: "user:pass@tcp(127.0.0.1:1)/db", Dialect: "oracle"})
	require.ErrorContains(t, err, "unknown dialect")

	// The postgres path only accepts a libpq DSN, and a schema must be a
	// portable identifier.
	_, err = Open(ctx, Config{DSN: "user:pass@tcp(127.0.0.1:1)/db", Dialect: "postgres"})
	require.ErrorContains(t, err, "parse DSN")
	_, err = Open(ctx, Config{DSN: "postgres://u:p@127.0.0.1:1/db", Dialect: "postgres", Schema: "Bad Schema"})
	require.ErrorContains(t, err, "invalid schema")

	_, err = Open(ctx, Config{DSN: "user:pass@tcp(127.0.0.1:1)/db", MaxOpenConns: -2})
	require.ErrorContains(t, err, "negative pool size")

	// A DSN that cannot be dialled must fail fast, not hang.
	dctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	start := time.Now()
	_, err = Open(dctx, Config{DSN: "user:pass@tcp(127.0.0.1:1)/db"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "ping")
	require.Less(t, time.Since(start), 2*time.Second)
}

func TestOpenRejectsNilContext(t *testing.T) {
	t.Parallel()
	//nolint:staticcheck // deliberately testing the nil-context guard
	_, err := Open(nil, Config{DSN: "user:pass@tcp(127.0.0.1:1)/db"})
	require.Error(t, err)
}

func TestBatchInsertValidation(t *testing.T) {
	t.Parallel()
	db := &DB{Dialect: MySQL{}}
	ctx := context.Background()

	_, err := db.BatchInsert(ctx, "Bad Name", []string{"a"}, [][]any{{1}}, InsertPlain)
	require.ErrorIs(t, err, ErrInvalidIdentifier)

	_, err = db.BatchInsert(ctx, "t", nil, [][]any{{1}}, InsertPlain)
	require.Error(t, err)

	_, err = db.BatchInsert(ctx, "t", []string{"a`"}, [][]any{{1}}, InsertPlain)
	require.ErrorIs(t, err, ErrInvalidIdentifier)

	_, err = db.BatchInsert(ctx, "t", []string{"a"}, [][]any{{1}}, InsertMode(9))
	require.Error(t, err)

	_, err = db.BatchInsert(ctx, "t", []string{"a", "b"}, [][]any{{1}}, InsertPlain)
	require.ErrorContains(t, err, "row 0 has 1 values, want 2")

	// Empty input is a no-op and must not touch the (nil) pool.
	n, err := db.BatchInsert(ctx, "t", []string{"a"}, nil, InsertPlain)
	require.NoError(t, err)
	require.Zero(t, n)

	//nolint:staticcheck // deliberately testing the nil-context guard
	_, err = db.BatchInsert(nil, "t", []string{"a"}, [][]any{{1}}, InsertPlain)
	require.Error(t, err)
}

func TestBatchUpsertValidation(t *testing.T) {
	t.Parallel()
	db := &DB{Dialect: MySQL{}}
	ctx := context.Background()

	_, err := db.BatchUpsert(ctx, "t", nil, []string{"a"}, nil)
	require.Error(t, err)
	_, err = db.BatchUpsert(ctx, "t", []string{"a"}, []string{"b"}, [][]any{{1}})
	require.ErrorContains(t, err, "not in cols")
	_, err = db.BatchUpsert(ctx, "t", []string{"a"}, []string{"a"}, [][]any{{1, 2}})
	require.ErrorContains(t, err, "want 1")

	n, err := db.BatchUpsert(ctx, "t", []string{"a"}, []string{"a"}, nil)
	require.NoError(t, err)
	require.Zero(t, n)

	//nolint:staticcheck // deliberately testing the nil-context guard
	_, err = db.BatchUpsert(nil, "t", []string{"a"}, []string{"a"}, [][]any{{1}})
	require.Error(t, err)
}

func TestWithTxValidation(t *testing.T) {
	t.Parallel()
	db := &DB{Dialect: MySQL{}}
	require.Error(t, db.WithTx(context.Background(), nil))
	//nolint:staticcheck // deliberately testing the nil-context guard
	require.Error(t, db.WithTx(nil, func(*sql.Tx) error { return nil }))
}

func TestCheckTablesValidation(t *testing.T) {
	t.Parallel()
	db := &DB{Dialect: MySQL{}}
	_, err := db.CheckTables(context.Background(), []string{"valid", "bad name"})
	require.ErrorIs(t, err, ErrInvalidIdentifier)
}

func TestDevDDLHelpersRejectUninitialisedDB(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	require.ErrorIs(t, ApplyStaticDDL(ctx, nil), errNilDB)
	require.ErrorIs(t, ApplyStaticDDLFS(ctx, &DB{Dialect: MySQL{}}, migrations.FS, "mysql"), errNilDB)
	require.ErrorIs(t, CreateDayTables(ctx, nil, time.Now(), nil), errNilDB)
	require.ErrorIs(t, CreateDayTable(ctx, &DB{}, KindLog, time.Now(), nil), errNilDB)
}

// charsetsOf extracts the negotiated charsets. The driver keeps them in an
// unexported field, so round-trip through the DSN.
func charsetsOf(t *testing.T, cfg interface{ FormatDSN() string }) []string {
	t.Helper()
	dsn := cfg.FormatDSN()
	i := strings.Index(dsn, "charset=")
	if i < 0 {
		return nil
	}
	rest := dsn[i+len("charset="):]
	if j := strings.IndexAny(rest, "&"); j >= 0 {
		rest = rest[:j]
	}
	return strings.Split(rest, ",")
}

func TestBuildPostgresDSN(t *testing.T) {
	t.Parallel()

	t.Run("URLForm", func(t *testing.T) {
		cfg, err := buildPostgresDSN("postgres://golog:secret@127.0.0.1:15432/golog?sslmode=disable")
		require.NoError(t, err)
		require.Equal(t, "golog", cfg.Database)
		require.Equal(t, "golog", cfg.User)
		require.Equal(t, "secret", cfg.Password)
		require.Equal(t, "127.0.0.1", cfg.Host)
		require.Equal(t, uint16(15432), cfg.Port)
		require.Equal(t, 5*time.Second, cfg.ConnectTimeout, "the 5s connect timeout default applies")
		require.Empty(t, cfg.RuntimeParams["search_path"], "the DSN does not pin a search_path")
	})

	t.Run("KeywordValueForm", func(t *testing.T) {
		cfg, err := buildPostgresDSN("host=127.0.0.1 port=15432 user=golog password=secret dbname=golog connect_timeout=2 sslmode=disable")
		require.NoError(t, err)
		require.Equal(t, "golog", cfg.Database)
		require.Equal(t, 2*time.Second, cfg.ConnectTimeout, "an explicit connect_timeout wins")
	})

	t.Run("HonoursExplicitSearchPath", func(t *testing.T) {
		cfg, err := buildPostgresDSN("postgres://golog:secret@127.0.0.1:15432/golog?search_path=golog_shard")
		require.NoError(t, err)
		require.Equal(t, "golog_shard", cfg.RuntimeParams["search_path"])
	})

	t.Run("Errors", func(t *testing.T) {
		_, err := buildPostgresDSN("")
		require.ErrorContains(t, err, "empty DSN")
		_, err = buildPostgresDSN("user:pass@tcp(127.0.0.1:3306)/golog")
		require.ErrorContains(t, err, "parse DSN")
	})
}

// TestBuildPostgresDSNErrorRedactsPassword ensures a malformed PostgreSQL DSN
// never leaks its password through the wrapped pgx error.
func TestBuildPostgresDSNErrorRedactsPassword(t *testing.T) {
	const password = "super-secret-pg-pw"
	for _, dsn := range []string{
		"postgres://user:" + password + "@127.0.0.1:notaport/db",
		"host=127.0.0.1 user=u password=" + password + " dbname=db connect_timeout=bogus",
	} {
		_, err := buildPostgresDSN(dsn)
		require.Error(t, err)
		require.NotContains(t, err.Error(), password, dsn)
	}
}
