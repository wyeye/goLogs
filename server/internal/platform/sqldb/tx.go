package sqldb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

const (
	// txMaxAttempts is the total number of tries of one WithTx call after a
	// deadlock. InnoDB rolls the victim back immediately, so a retry is cheap;
	// concurrent short transactions on the same rows (e.g. a manifest insert and a
	// compaction commit) can collide a few times in a row under load.
	txMaxAttempts = 5
	// txMaxLockTimeoutAttempts bounds the retries of a lock-wait timeout: each
	// attempt already waited innodb_lock_wait_timeout, so retrying as often as a
	// deadlock would stall the caller for minutes.
	txMaxLockTimeoutAttempts = 3
	// txBackoffBase is the base delay between deadlock retries; attempts back
	// off 1x, 2x, ... plus up to 50% jitter.
	txBackoffBase = 20 * time.Millisecond
)

// WithTx runs fn inside a READ COMMITTED transaction and commits it.
//
// The transaction is rolled back when fn returns an error and when fn panics
// (the panic is re-raised after the rollback). Deadlock (MySQL 1213 /
// PostgreSQL 40P01), serialization failure (PostgreSQL 40001) and lock-wait
// timeout (MySQL 1205 / PostgreSQL 55P03) failures are retried (up to 5 and 3
// attempts in total respectively) with a small jittered backoff, because the
// portable SQL subset deliberately relies on single-table short transactions
// rather than locking discipline (docs/storage.md §2.1).
//
// A dialect difference both databases share: once a statement inside a
// transaction fails, PostgreSQL puts the whole transaction into the aborted
// state, so a caller that wants to continue after an expected error must use
// the idempotent ON CONFLICT form (Dialect.InsertIgnoreSQL/UpsertSQL) or wrap
// the risky statement in a savepoint (Savepoint below).
func (db *DB) WithTx(ctx context.Context, fn func(*sql.Tx) error) error {
	if ctx == nil {
		return errors.New("sqldb: nil context")
	}
	if fn == nil {
		return errors.New("sqldb: nil transaction func")
	}
	if err := db.check(); err != nil {
		return err
	}
	var lastErr error
	for attempt := 1; attempt <= txMaxAttempts; attempt++ {
		err := db.withTxOnce(ctx, fn)
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt == txMaxAttempts || !db.Dialect.IsDeadlockOrLockTimeout(err) {
			return err
		}
		if db.Dialect.IsLockTimeout(err) && attempt >= txMaxLockTimeoutAttempts {
			return err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return lastErr
		}
		delay := txBackoff(attempt)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return lastErr
		case <-timer.C:
		}
	}
	return lastErr
}

// txBackoff returns the delay before retry attempt+1.
func txBackoff(attempt int) time.Duration {
	base := time.Duration(attempt) * txBackoffBase
	jitter := time.Duration(rand.Int64N(int64(base/2) + 1))
	return base + jitter
}

// withTxOnce runs fn in one transaction attempt.
func (db *DB) withTxOnce(ctx context.Context, fn func(*sql.Tx) error) (err error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("sqldb: begin tx: %w", err)
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p)
		}
	}()
	if fnErr := fn(tx); fnErr != nil {
		if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
			return errors.Join(fnErr, fmt.Errorf("sqldb: rollback tx: %w", rbErr))
		}
		return fnErr
	}
	if cmErr := tx.Commit(); cmErr != nil {
		_ = tx.Rollback()
		return fmt.Errorf("sqldb: commit tx: %w", cmErr)
	}
	return nil
}
