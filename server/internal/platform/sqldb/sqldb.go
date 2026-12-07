package sqldb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	// Register the "mysql" driver sql.Open uses (the package init does it);
	// the postgres path builds a connector (postgres.go) and needs no
	// registration.
	_ "github.com/go-sql-driver/mysql"
)

// Pool and timeout defaults (docs/storage.md §6: batch writes are the hot path,
// queries fan out over up to ~8 day tables).
const (
	defaultMaxOpenConns    = 32
	defaultMaxIdleConns    = 16
	defaultConnMaxLifetime = 30 * time.Minute
	defaultConnMaxIdleTime = 5 * time.Minute
)

// Config configures Open.
type Config struct {
	// DSN is a go-sql-driver/mysql DSN for the MySQL/GoldenDB dialects and a
	// libpq/pgx DSN ("postgres://user:pass@host:port/db?sslmode=disable" or the
	// keyword/value form) for the postgres dialect. MySQL parameters Open
	// manages (charset, timeouts, parseTime, interpolateParams, multiStatements)
	// are merged with defaults; see Open.
	DSN string
	// Dialect is "mysql" (default), "goldendb" or "postgres" ("postgresql" and
	// "pg" are accepted aliases).
	Dialect string
	// Schema is the PostgreSQL schema searched first (default "public"). It is
	// applied as the session search_path and is what Schema() reports; the
	// MySQL/GoldenDB dialects take their schema from the DSN and ignore it.
	Schema string
	// MaxOpenConns is the connection pool size (default 32).
	MaxOpenConns int
	// MaxIdleConns is the idle connection pool size (default 16).
	MaxIdleConns int
	// ConnMaxLifetime is the maximum connection lifetime (default 30m).
	ConnMaxLifetime time.Duration
	// ConnMaxIdleTime is the maximum idle time of a connection (default 5m).
	ConnMaxIdleTime time.Duration
}

func (c Config) withDefaults() (Config, error) {
	if c.MaxOpenConns < 0 || c.MaxIdleConns < 0 {
		return Config{}, fmt.Errorf("sqldb: negative pool size (maxOpen=%d maxIdle=%d)", c.MaxOpenConns, c.MaxIdleConns)
	}
	if c.ConnMaxLifetime < 0 || c.ConnMaxIdleTime < 0 {
		return Config{}, fmt.Errorf("sqldb: negative connection lifetime (maxLifetime=%s maxIdleTime=%s)", c.ConnMaxLifetime, c.ConnMaxIdleTime)
	}
	if c.MaxOpenConns == 0 {
		c.MaxOpenConns = defaultMaxOpenConns
	}
	if c.MaxIdleConns == 0 {
		c.MaxIdleConns = defaultMaxIdleConns
	}
	if c.ConnMaxLifetime == 0 {
		c.ConnMaxLifetime = defaultConnMaxLifetime
	}
	if c.ConnMaxIdleTime == 0 {
		c.ConnMaxIdleTime = defaultConnMaxIdleTime
	}
	return c, nil
}

// DB is a connection pool plus the dialect used to build its SQL.
type DB struct {
	*sql.DB
	// Dialect is the SQL dialect of the connection.
	Dialect Dialect

	// schema is the MySQL database name from the DSN or the PostgreSQL schema
	// (search_path) of the connection.
	schema string
	// onStatement is a test hook invoked before every generated statement
	// (BatchInsert); nil in production.
	onStatement func(query string, args int)
}

// Open validates cfg, merges the mandatory DSN parameters (charset=utf8mb4,
// parseTime=false, interpolateParams=false, multiStatements=false unless set
// explicitly, and 5s/30s/30s connect, read and write timeouts when absent for
// MySQL/GoldenDB; a 5s connect timeout when absent for PostgreSQL), opens the
// pool and pings the server.
func Open(ctx context.Context, cfg Config) (*DB, error) {
	if ctx == nil {
		return nil, errors.New("sqldb: nil context")
	}
	dialect, err := NewDialect(cfg.Dialect)
	if err != nil {
		return nil, err
	}
	cfg, err = cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	var (
		pool   *sql.DB
		schema string
	)
	if IsPostgres(dialect) {
		pool, schema, err = openPostgres(cfg)
		if err != nil {
			return nil, err
		}
	} else {
		mcfg, dsn, dsnErr := buildDSN(cfg.DSN)
		if dsnErr != nil {
			return nil, dsnErr
		}
		schema = mcfg.DBName
		pool, err = sql.Open("mysql", dsn)
		if err != nil {
			return nil, fmt.Errorf("sqldb: open: %w", err)
		}
	}
	pool.SetMaxOpenConns(cfg.MaxOpenConns)
	pool.SetMaxIdleConns(cfg.MaxIdleConns)
	pool.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	pool.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)

	db := &DB{DB: pool, Dialect: dialect, schema: schema}
	if err := pool.PingContext(ctx); err != nil {
		_ = pool.Close()
		return nil, fmt.Errorf("sqldb: ping: %w", err)
	}
	return db, nil
}

// errNilDB is returned by DB methods called on an uninitialised or closed DB.
var errNilDB = errors.New("sqldb: DB is not initialised (use Open)")

// check reports whether db is ready for use.
func (db *DB) check() error {
	if db == nil || db.DB == nil || db.Dialect == nil {
		return errNilDB
	}
	return nil
}

// Schema returns the MySQL database name from the DSN ("" when the DSN has
// none) or the PostgreSQL schema the session search_path points at (default
// "public").
func (db *DB) Schema() string { return db.schema }

// CheckTables reports which of tables do not exist, using
// "SELECT 1 FROM <t> LIMIT 0" per table. Unlike information_schema this works
// under a restricted DML-only application account (docs/storage.md §4.2).
func (db *DB) CheckTables(ctx context.Context, tables []string) (missing []string, err error) {
	for _, t := range tables {
		if err := ValidateTableName(t); err != nil {
			return nil, err
		}
	}
	if err := db.check(); err != nil {
		return nil, err
	}
	for _, t := range tables {
		if err := ctx.Err(); err != nil {
			return missing, err
		}
		_, qerr := db.ExecContext(ctx, "SELECT 1 FROM "+db.Dialect.QuoteIdent(t)+" LIMIT 0")
		if qerr == nil {
			continue
		}
		if db.Dialect.IsNoSuchTable(qerr) {
			missing = append(missing, t)
			continue
		}
		return missing, fmt.Errorf("sqldb: check table %q: %w", t, qerr)
	}
	return missing, nil
}
