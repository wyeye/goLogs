package sqldb

import (
	"context"
	"database/sql"
	"fmt"
)

// Savepoint runs fn inside a SAVEPOINT of tx.
//
// PostgreSQL aborts the whole transaction when one statement fails, so a caller
// that wants to survive an expected error (a duplicate key it probes for, a
// table that retention dropped) and keep using tx must isolate that statement.
// MySQL only rolls back the failed statement, so the savepoint is a no-op there
// and the helper is safe to use on every dialect.
//
// A nil error from fn releases the savepoint; an error rolls it back (undoing
// its statements) and is returned. name must be a portable identifier.
func Savepoint(ctx context.Context, tx *sql.Tx, name string, fn func() error) error {
	if ctx == nil {
		return fmt.Errorf("sqldb: nil context")
	}
	if tx == nil {
		return fmt.Errorf("sqldb: nil transaction")
	}
	if fn == nil {
		return fmt.Errorf("sqldb: nil savepoint func")
	}
	if err := ValidateTableName(name); err != nil {
		return fmt.Errorf("sqldb: savepoint: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+name); err != nil {
		return fmt.Errorf("sqldb: savepoint %s: %w", name, err)
	}
	if err := fn(); err != nil {
		if _, rbErr := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+name); rbErr != nil {
			return fmt.Errorf("%w (rollback to savepoint %s: %v)", err, name, rbErr)
		}
		return err
	}
	if _, err := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+name); err != nil {
		return fmt.Errorf("sqldb: release savepoint %s: %w", name, err)
	}
	return nil
}
