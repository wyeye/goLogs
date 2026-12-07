package sqldb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// DayTableCreator creates hot day tables with a dedicated DDL account
// (database.ddl_dsn), so the application account can stay DML-only
// (docs/storage.md §4.2).
//
// It holds no connection: every EnsureDayTables call opens a short-lived pool
// with the DDL credentials and closes it again. golog-server therefore keeps no
// DDL session around, and an unreachable DDL endpoint can never block start-up.
// It only issues CREATE TABLE IF NOT EXISTS (CreateDayTable): it never drops or
// alters anything and never touches the static tables.
type DayTableCreator struct {
	cfg Config
}

// ddlOpenTimeout bounds opening the DDL connection and creating the tables of
// one EnsureDayTables call.
const ddlOpenTimeout = 2 * time.Minute

// NewDayTableCreator validates cfg (the DDL account's DSN plus the application
// database's dialect and schema) and returns a creator. It parses the DSN but
// does not connect.
func NewDayTableCreator(cfg Config) (*DayTableCreator, error) {
	if strings.TrimSpace(cfg.DSN) == "" {
		return nil, errors.New("sqldb: day table creator: empty DDL DSN")
	}
	dialect, err := NewDialect(cfg.Dialect)
	if err != nil {
		return nil, err
	}
	// Parse the DSN now (no connection): a typo in database.ddl_dsn must stop the
	// start-up and fail config-check, not show up as an hourly log line while no
	// table is ever created. The driver's parse errors do not echo the DSN.
	if IsPostgres(dialect) {
		_, err = buildPostgresDSN(cfg.DSN)
	} else {
		_, _, err = buildDSN(cfg.DSN)
	}
	if err != nil {
		return nil, fmt.Errorf("sqldb: day table creator: invalid DDL DSN: %w", err)
	}
	// A DDL session needs one connection, and nothing to keep warm.
	cfg.MaxOpenConns = 2
	cfg.MaxIdleConns = 1
	return &DayTableCreator{cfg: cfg}, nil
}

// EnsureDayTables creates the log and span day tables of every given calendar
// day (in loc) that do not exist yet. The error never contains the DSN.
func (c *DayTableCreator) EnsureDayTables(ctx context.Context, days []time.Time, loc *time.Location) error {
	if c == nil {
		return errors.New("sqldb: nil day table creator")
	}
	if ctx == nil {
		return errors.New("sqldb: nil context")
	}
	if len(days) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, ddlOpenTimeout)
	defer cancel()
	db, err := Open(ctx, c.cfg)
	if err != nil {
		return fmt.Errorf("sqldb: day table creator: connect with the DDL account: %w", err)
	}
	defer func() { _ = db.Close() }()
	for _, day := range days {
		if err := CreateDayTables(ctx, db, day, loc); err != nil {
			return err
		}
	}
	return nil
}
