package sqldb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// pgDefaultSchema is the schema search_path points at when Config.Schema is
// empty.
const pgDefaultSchema = "public"

// openPostgres builds the pool of the PostgreSQL dialect: it parses the DSN,
// applies the defaults Open documents, pins the session search_path to the
// configured schema and wraps the pgx stdlib connector so that every statement
// gets its "?" placeholders rewritten to "$n".
//
// It returns the pool and the schema DB.Schema reports.
func openPostgres(cfg Config) (*sql.DB, string, error) {
	schema := strings.TrimSpace(cfg.Schema)
	if schema == "" {
		schema = pgDefaultSchema
	}
	if err := validateSchemaName(schema); err != nil {
		return nil, "", fmt.Errorf("sqldb: invalid schema: %w", err)
	}
	pc, err := buildPostgresDSN(cfg.DSN)
	if err != nil {
		return nil, "", err
	}
	// The DSN wins when it sets search_path explicitly; otherwise the configured
	// schema is the session default.
	if _, ok := pc.RuntimeParams["search_path"]; !ok {
		pc.RuntimeParams["search_path"] = schema
	} else if s := pc.RuntimeParams["search_path"]; s != "" {
		schema = s
	}
	pool := sql.OpenDB(&pgRewriteConnector{inner: stdlib.GetConnector(*pc)})
	return pool, schema, nil
}

// pgRewriteConnector wraps a driver.Connector so that every connection speaks
// portable "?" placeholders.
type pgRewriteConnector struct {
	inner driver.Connector
}

// Connect implements driver.Connector.
func (c *pgRewriteConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &pgRewriteConn{Conn: conn}, nil
}

// Driver implements driver.Connector.
func (c *pgRewriteConnector) Driver() driver.Driver { return c.inner.Driver() }

// pgRewriteConn rewrites the placeholders of every statement it sends. The
// embedded driver.Conn keeps Close and the fallbacks working; the interfaces
// below are forwarded to the wrapped connection when it implements them.
type pgRewriteConn struct {
	driver.Conn
}

var (
	_ driver.ExecerContext      = (*pgRewriteConn)(nil)
	_ driver.QueryerContext     = (*pgRewriteConn)(nil)
	_ driver.ConnPrepareContext = (*pgRewriteConn)(nil)
	_ driver.ConnBeginTx        = (*pgRewriteConn)(nil)
	_ driver.Pinger             = (*pgRewriteConn)(nil)
	_ driver.SessionResetter    = (*pgRewriteConn)(nil)
	_ driver.Validator          = (*pgRewriteConn)(nil)
	_ driver.NamedValueChecker  = (*pgRewriteConn)(nil)
)

// Prepare implements driver.Conn.
func (c *pgRewriteConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// PrepareContext implements driver.ConnPrepareContext.
func (c *pgRewriteConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	preparer, ok := c.Conn.(driver.ConnPrepareContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	rewritten, err := RewritePlaceholders(query)
	if err != nil {
		return nil, err
	}
	return preparer.PrepareContext(ctx, rewritten)
}

// ExecContext implements driver.ExecerContext.
func (c *pgRewriteConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	execer, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	rewritten, err := RewritePlaceholders(query)
	if err != nil {
		return nil, err
	}
	return execer.ExecContext(ctx, rewritten, args)
}

// QueryContext implements driver.QueryerContext.
func (c *pgRewriteConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	queryer, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	rewritten, err := RewritePlaceholders(query)
	if err != nil {
		return nil, err
	}
	return queryer.QueryContext(ctx, rewritten, args)
}

// BeginTx implements driver.ConnBeginTx (the sqldb.WithTx READ COMMITTED
// transaction needs it).
func (c *pgRewriteConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	beginner, ok := c.Conn.(driver.ConnBeginTx)
	if !ok {
		if opts.Isolation != driver.IsolationLevel(sql.LevelDefault) || opts.ReadOnly {
			return nil, errors.New("sqldb: postgres connection does not support transaction options")
		}
		return c.Conn.Begin()
	}
	return beginner.BeginTx(ctx, opts)
}

// Ping implements driver.Pinger.
func (c *pgRewriteConn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

// ResetSession implements driver.SessionResetter.
func (c *pgRewriteConn) ResetSession(ctx context.Context) error {
	if r, ok := c.Conn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

// IsValid implements driver.Validator.
func (c *pgRewriteConn) IsValid() bool {
	if v, ok := c.Conn.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

// CheckNamedValue implements driver.NamedValueChecker by delegating to the
// wrapped connection, so pgx keeps accepting sql.Scanner/driver.Valuer values
// directly.
func (c *pgRewriteConn) CheckNamedValue(nv *driver.NamedValue) error {
	if chk, ok := c.Conn.(driver.NamedValueChecker); ok {
		return chk.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

// buildPostgresDSN parses a PostgreSQL DSN (either
// "postgres://user:pass@host:port/db?sslmode=disable" or the keyword/value form
// "host=... user=... dbname=...") and applies the connection defaults Open
// documents: a 5s connect timeout when the DSN sets none.
//
// Unlike the MySQL DSN there is nothing else to force: PostgreSQL has no
// interpolateParams/parseTime/multiStatements concept, character encoding is
// always UTF-8 and a multi-statement string is a protocol error.
func buildPostgresDSN(raw string) (*pgx.ConnConfig, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, errors.New("sqldb: empty DSN")
	}
	cfg, err := pgx.ParseConfig(raw)
	if err != nil {
		return nil, fmt.Errorf("sqldb: parse DSN: %w", err)
	}
	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = defaultDialTimeout
	}
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = make(map[string]string, 1)
	}
	return cfg, nil
}
