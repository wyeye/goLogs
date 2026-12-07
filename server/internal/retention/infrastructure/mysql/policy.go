// Package mysql implements the Retention repositories on top of sqldb
// (table retention_policy, docs/ddl/mysql/001_meta.sql).
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// table is the retention policy table.
const table = "retention_policy"

// sysMetaTable is the metadata/control table (docs/ddl/mysql/001_meta.sql).
const sysMetaTable = "sys_meta"

// sysMetaColumns is the column order of the sys_meta inserts of this package.
var sysMetaColumns = []string{"meta_key", "meta_value", "updated_us"}

// policyColumns is the SELECT list of the policy queries.
const policyColumns = "id, app_id, service, hot_days, cold_days, hot_min_level, created_us, updated_us"

// PolicyRepository is the sqldb implementation of
// retention/domain.RetentionPolicyRepository.
type PolicyRepository struct {
	db    *sqldb.DB
	ids   kernel.IDGenerator
	clock kernel.Clock
}

var _ domain.RetentionPolicyRepository = (*PolicyRepository)(nil)

// NewPolicyRepository returns the repository. ids generates policy ids and clock
// supplies the timestamps.
func NewPolicyRepository(db *sqldb.DB, ids kernel.IDGenerator, clock kernel.Clock) (*PolicyRepository, error) {
	if db == nil {
		return nil, errors.New("retention: nil sqldb.DB")
	}
	if ids == nil {
		return nil, errors.New("retention: nil IDGenerator")
	}
	if clock == nil {
		clock = kernel.SystemClock{}
	}
	return &PolicyRepository{db: db, ids: ids, clock: clock}, nil
}

// List implements domain.RetentionPolicyRepository.
func (r *PolicyRepository) List(ctx context.Context) ([]domain.RetentionPolicy, error) {
	rows, err := r.db.QueryContext(ctx,
		"SELECT "+policyColumns+" FROM "+table+" ORDER BY app_id, service")
	if err != nil {
		return nil, fmt.Errorf("retention: list policies: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []domain.RetentionPolicy
	for rows.Next() {
		p, err := scanPolicy(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("retention: list policies: %w", err)
	}
	return out, nil
}

// Upsert implements domain.RetentionPolicyRepository.
func (r *PolicyRepository) Upsert(ctx context.Context, p domain.RetentionPolicy) (domain.RetentionPolicy, error) {
	now := r.clock.Now().UnixMicro()
	var (
		id      int64
		created int64
	)
	err := r.db.QueryRowContext(ctx,
		"SELECT id, created_us FROM "+table+" WHERE app_id = ? AND service = ?",
		p.AppID, p.Service).Scan(&id, &created)
	switch {
	case err == nil:
		if _, err := r.db.ExecContext(ctx,
			"UPDATE "+table+" SET hot_days = ?, cold_days = ?, hot_min_level = ?, updated_us = ? WHERE id = ?",
			p.HotDays, p.ColdDays, int(p.HotMinLevel), now, id); err != nil {
			return domain.RetentionPolicy{}, fmt.Errorf("retention: update policy %s: %w", p.Scope(), err)
		}
		p.ID, p.CreatedUS, p.UpdatedUS = id, created, now
		return p, nil
	case !errors.Is(err, sql.ErrNoRows):
		return domain.RetentionPolicy{}, fmt.Errorf("retention: select policy %s: %w", p.Scope(), err)
	}

	newID := int64(r.ids.Next(time.UnixMicro(now)))
	// Another node may insert the same scope concurrently: a duplicate key is
	// ignored by the idempotent INSERT form of the dialect.
	if _, err := r.db.ExecContext(ctx, r.db.Dialect.InsertIgnoreSQL(table, policyWriteColumns, 1),
		newID, p.AppID, p.Service, p.HotDays, p.ColdDays, int(p.HotMinLevel), now, now); err != nil {
		return domain.RetentionPolicy{}, fmt.Errorf("retention: insert policy %s: %w", p.Scope(), err)
	}
	// Another node may have won the race; always return the stored row.
	if err := r.db.QueryRowContext(ctx,
		"SELECT id, created_us FROM "+table+" WHERE app_id = ? AND service = ?",
		p.AppID, p.Service).Scan(&id, &created); err != nil {
		return domain.RetentionPolicy{}, fmt.Errorf("retention: re-select policy %s: %w", p.Scope(), err)
	}
	if id != newID {
		if _, err := r.db.ExecContext(ctx,
			"UPDATE "+table+" SET hot_days = ?, cold_days = ?, hot_min_level = ?, updated_us = ? WHERE id = ?",
			p.HotDays, p.ColdDays, int(p.HotMinLevel), now, id); err != nil {
			return domain.RetentionPolicy{}, fmt.Errorf("retention: update policy %s: %w", p.Scope(), err)
		}
	}
	p.ID, p.CreatedUS, p.UpdatedUS = id, created, now
	return p, nil
}

// replaceLockKey is the sys_meta row that serializes Replace. The
// retention_policy table may be empty, so SELECT ... FOR UPDATE cannot lock the
// scope set; a single metadata row gives every PUT the same mutex without a
// second table.
const replaceLockKey = "retention_policy:replace"

// replaceLockAttempts bounds the retries of the one-time lock-row insert. The
// row is created before the Replace transaction, so concurrent replacements only
// contend on SELECT ... FOR UPDATE of an existing row (no INSERT IGNORE
// duplicate-key deadlocks inside the transaction).
const replaceLockAttempts = 5

// policyWriteColumns is the column order of the Replace upsert.
var policyWriteColumns = []string{
	"id", "app_id", "service", "hot_days", "cold_days", "hot_min_level", "created_us", "updated_us",
}

// policyKeepColumns are the columns an upsert must not overwrite: the identity
// and creation time of an existing scope survive a replace.
var policyKeepColumns = []string{"id", "app_id", "service", "created_us"}

// policyConflictColumns is the unique key of a scope
// (uk_retention_scope, docs/ddl/mysql/001_meta.sql). PostgreSQL's ON CONFLICT
// has to name it, while MySQL's ON DUPLICATE KEY UPDATE needs no target.
var policyConflictColumns = []string{"app_id", "service"}

// Replace implements domain.RetentionPolicyRepository: it replaces the whole
// set in one transaction, keeping the id/created_us of scopes that already exist.
//
// Concurrent PUTs serialize on the sys_meta replace lock, and the per-policy
// write is an upsert (INSERT ... ON DUPLICATE KEY UPDATE), so a concurrent
// Upsert of the same scope cannot cause a duplicate-key 500 either.
func (r *PolicyRepository) Replace(ctx context.Context, ps []domain.RetentionPolicy) ([]domain.RetentionPolicy, error) {
	// A duplicate scope would make the whole set ambiguous (and the upsert
	// below would silently keep the last one). The service layer rejects it
	// with a validation error; a direct caller gets a conflict instead.
	seen := make(map[string]struct{}, len(ps))
	for _, p := range ps {
		key := scopeKey(p.AppID, p.Service)
		if _, ok := seen[key]; ok {
			return nil, fmt.Errorf("%w: duplicate scope %s", domain.ErrConflict, p.Scope())
		}
		seen[key] = struct{}{}
	}
	now := r.clock.Now().UnixMicro()
	if err := r.ensureReplaceLock(ctx, now); err != nil {
		return nil, err
	}
	out := make([]domain.RetentionPolicy, len(ps))
	upsert := r.db.Dialect.UpsertSQL(table, policyWriteColumns, policyKeepColumns, policyConflictColumns, 1)
	err := r.db.WithTx(ctx, func(tx *sql.Tx) error {
		if err := lockPolicyReplace(ctx, tx); err != nil {
			return err
		}
		for i, p := range ps {
			id := int64(r.ids.Next(time.UnixMicro(now)))
			if _, err := tx.ExecContext(ctx, upsert,
				id, p.AppID, p.Service, p.HotDays, p.ColdDays, int(p.HotMinLevel), now, now); err != nil {
				return fmt.Errorf("retention: upsert policy %s: %w", p.Scope(), err)
			}
			out[i] = p
		}
		deleteSQL, args := deleteMissingScopesSQL(ps)
		if _, err := tx.ExecContext(ctx, deleteSQL, args...); err != nil {
			return fmt.Errorf("retention: delete removed policies: %w", err)
		}
		stored, err := listPolicies(ctx, tx)
		if err != nil {
			return err
		}
		byKey := make(map[string]domain.RetentionPolicy, len(stored))
		for _, p := range stored {
			byKey[scopeKey(p.AppID, p.Service)] = p
		}
		for i := range out {
			p, ok := byKey[scopeKey(out[i].AppID, out[i].Service)]
			if !ok {
				return fmt.Errorf("retention: policy %s disappeared during replace", out[i].Scope())
			}
			out[i].ID, out[i].CreatedUS, out[i].UpdatedUS = p.ID, p.CreatedUS, p.UpdatedUS
		}
		return nil
	})
	if err != nil {
		if r.db.Dialect.IsDuplicateKey(err) {
			return nil, fmt.Errorf("%w: %v", domain.ErrConflict, err)
		}
		return nil, err
	}
	return out, nil
}

// ensureReplaceLock creates the sys_meta lock row when it is missing. The insert
// runs autocommit (outside the Replace transaction) and retries a duplicate-key
// deadlock, so the transaction itself only ever locks an existing row.
func (r *PolicyRepository) ensureReplaceLock(ctx context.Context, now int64) error {
	var value string
	err := r.db.QueryRowContext(ctx,
		"SELECT meta_value FROM sys_meta WHERE meta_key = ?", replaceLockKey).Scan(&value)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("retention: check policy replace lock: %w", err)
	}
	var lastErr error
	for attempt := 1; attempt <= replaceLockAttempts; attempt++ {
		if _, err := r.db.ExecContext(ctx,
			r.db.Dialect.InsertIgnoreSQL(sysMetaTable, sysMetaColumns, 1),
			replaceLockKey, "", now); err == nil {
			return nil
		} else {
			lastErr = err
			if !r.db.Dialect.IsDeadlockOrLockTimeout(err) {
				return fmt.Errorf("retention: create policy replace lock: %w", err)
			}
		}
		timer := time.NewTimer(time.Duration(attempt) * 5 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return fmt.Errorf("retention: create policy replace lock: %w", lastErr)
}

// lockPolicyReplace acquires the per-database Replace mutex.
func lockPolicyReplace(ctx context.Context, tx *sql.Tx) error {
	var value string
	if err := tx.QueryRowContext(ctx,
		"SELECT meta_value FROM sys_meta WHERE meta_key = ? FOR UPDATE", replaceLockKey).Scan(&value); err != nil {
		return fmt.Errorf("retention: lock policy replace: %w", err)
	}
	return nil
}

// deleteMissingScopesSQL renders the DELETE of every stored scope that is not in
// ps (GoldenDB-compatible OR list, no row constructors).
func deleteMissingScopesSQL(ps []domain.RetentionPolicy) (string, []any) {
	if len(ps) == 0 {
		return "DELETE FROM " + table, nil
	}
	var b strings.Builder
	b.WriteString("DELETE FROM " + table + " WHERE NOT (")
	args := make([]any, 0, 2*len(ps))
	for i, p := range ps {
		if i > 0 {
			b.WriteString(" OR ")
		}
		b.WriteString("(app_id = ? AND service = ?)")
		args = append(args, p.AppID, p.Service)
	}
	b.WriteString(")")
	return b.String(), args
}

// listPolicies reads the whole policy set inside a transaction.
func listPolicies(ctx context.Context, tx *sql.Tx) ([]domain.RetentionPolicy, error) {
	rows, err := tx.QueryContext(ctx, "SELECT "+policyColumns+" FROM "+table+" ORDER BY app_id, service")
	if err != nil {
		return nil, fmt.Errorf("retention: list policies: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []domain.RetentionPolicy
	for rows.Next() {
		p, err := scanPolicy(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("retention: list policies: %w", err)
	}
	return out, nil
}

// scopeKey identifies a policy scope.
func scopeKey(appID int64, service string) string {
	return strconv.FormatInt(appID, 10) + "\x00" + service
}

// scanPolicy reads one policy row.
func scanPolicy(rows *sql.Rows) (domain.RetentionPolicy, error) {
	var (
		p     domain.RetentionPolicy
		level int
	)
	if err := rows.Scan(&p.ID, &p.AppID, &p.Service, &p.HotDays, &p.ColdDays, &level, &p.CreatedUS, &p.UpdatedUS); err != nil {
		return domain.RetentionPolicy{}, fmt.Errorf("retention: scan policy: %w", err)
	}
	p.HotMinLevel = kernel.Level(level)
	return p, nil
}
