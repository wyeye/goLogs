// Package mysql implements the Access repository ports on top of the
// dialect-aware sqldb layer (docs/domain-model.md §5, docs/storage.md §2.1).
//
// It uses the app, app_key and sampling_rule tables of docs/ddl/mysql/001_meta.sql.
// All times are UTC microseconds stored as BIGINT; NULL quota/expiry/ratio
// columns map to nil pointers; API keys are stored as SHA-256 hex hash plus a
// short display prefix only.
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
)

// Table names (docs/ddl/mysql/001_meta.sql).
const (
	appTable  = "app"
	keyTable  = "app_key"
	ruleTable = "sampling_rule"
)

// Column lists shared by the statements of this package.
var (
	appColumns  = []string{"id", "name", "description", "status", "quota_daily_bytes", "rate_limit_bps", "created_us", "updated_us"}
	keyColumns  = []string{"id", "app_id", "key_prefix", "key_hash", "status", "expires_us", "created_us", "revoked_us", "last_used_us"}
	ruleColumns = []string{"id", "app_id", "service", "priority", "level_min", "level_max", "action", "ratio_ppm", "enabled", "created_us", "updated_us"}
)

// Store is the sqldb-backed implementation of domain.ApplicationRepository and
// domain.SamplingRuleRepository.
type Store struct {
	db *sqldb.DB
}

var (
	_ domain.ApplicationRepository  = (*Store)(nil)
	_ domain.SamplingRuleRepository = (*Store)(nil)
)

// New returns a Store over db. It fails for a nil database or dialect.
func New(db *sqldb.DB) (*Store, error) {
	if db == nil || db.DB == nil || db.Dialect == nil {
		return nil, errors.New("access/mysql: nil or uninitialised database")
	}
	return &Store{db: db}, nil
}

// DB returns the underlying connection pool (for health checks).
func (s *Store) DB() *sqldb.DB { return s.db }

// ctxErr guards against nil contexts, which database/sql cannot handle.
func ctxErr(ctx context.Context) error {
	if ctx == nil {
		return errors.New("access/mysql: nil context")
	}
	return nil
}

// table quotes a table name.
func (s *Store) table(name string) string { return s.db.Dialect.QuoteIdent(name) }

// columns renders a quoted, comma-separated column list.
func (s *Store) columns(cols []string) string {
	quoted := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = s.db.Dialect.QuoteIdent(c)
	}
	return strings.Join(quoted, ",")
}

// selectSQL builds "SELECT <cols> FROM <table>".
func (s *Store) selectSQL(table string, cols []string) string {
	return "SELECT " + s.columns(cols) + " FROM " + s.table(table)
}

// nullableInt converts an optional int64 into a driver value (NULL when nil).
func nullableInt(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

// intPtr converts a nullable column into a pointer.
func intPtr(v sql.NullInt64) *int64 {
	if !v.Valid {
		return nil
	}
	out := v.Int64
	return &out
}

// boolToTiny converts a bool into the TINYINT stored by MySQL.
func boolToTiny(v bool) int64 {
	if v {
		return 1
	}
	return 0
}

// scanApp scans the appColumns of one row.
func scanApp(sc interface{ Scan(...any) error }) (domain.Application, error) {
	var (
		app    domain.Application
		status sql.NullInt64
		daily  sql.NullInt64
		rate   sql.NullInt64
	)
	err := sc.Scan(&app.ID, &app.Name, &app.Description, &status, &daily, &rate, &app.CreatedUS, &app.UpdatedUS)
	if err != nil {
		return domain.Application{}, err
	}
	app.Status = domain.Status(status.Int64)
	app.QuotaDailyBytes = intPtr(daily)
	app.RateLimitBps = intPtr(rate)
	return app, nil
}

// scanKey scans the keyColumns of one row.
func scanKey(sc interface{ Scan(...any) error }) (domain.ApiKey, error) {
	var (
		key      domain.ApiKey
		status   sql.NullInt64
		expires  sql.NullInt64
		revoked  sql.NullInt64
		lastUsed sql.NullInt64
	)
	err := sc.Scan(&key.ID, &key.AppID, &key.Prefix, &key.Hash, &status, &expires, &key.CreatedUS, &revoked, &lastUsed)
	if err != nil {
		return domain.ApiKey{}, err
	}
	key.Status = domain.KeyStatus(status.Int64)
	key.ExpiresUS = intPtr(expires)
	key.RevokedUS = intPtr(revoked)
	key.LastUsedUS = intPtr(lastUsed)
	return key, nil
}

// Create implements domain.ApplicationRepository.
func (s *Store) Create(ctx context.Context, app domain.Application) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	query := s.db.Dialect.InsertSQL(appTable, appColumns, 1, sqldb.InsertPlain)
	_, err := s.db.ExecContext(ctx, query,
		app.ID, app.Name, app.Description, uint8(app.Status),
		nullableInt(app.QuotaDailyBytes), nullableInt(app.RateLimitBps),
		app.CreatedUS, app.UpdatedUS,
	)
	if err != nil {
		if s.db.Dialect.IsDuplicateKey(err) {
			return fmt.Errorf("%w: application name %q or id %d already exists", domain.ErrConflict, app.Name, app.ID)
		}
		return fmt.Errorf("access/mysql: create application %d: %w", app.ID, err)
	}
	return nil
}

// GetByID implements domain.ApplicationRepository.
func (s *Store) GetByID(ctx context.Context, id int64) (domain.Application, error) {
	if err := ctxErr(ctx); err != nil {
		return domain.Application{}, err
	}
	app, err := s.getApp(ctx, "id = ?", id)
	if err != nil {
		return domain.Application{}, err
	}
	keys, err := s.keysOf(ctx, []int64{id})
	if err != nil {
		return domain.Application{}, err
	}
	app.Keys = keys[id]
	return app, nil
}

// GetByName implements domain.ApplicationRepository.
func (s *Store) GetByName(ctx context.Context, name string) (domain.Application, error) {
	if err := ctxErr(ctx); err != nil {
		return domain.Application{}, err
	}
	app, err := s.getApp(ctx, "name = ?", name)
	if err != nil {
		return domain.Application{}, err
	}
	keys, err := s.keysOf(ctx, []int64{app.ID})
	if err != nil {
		return domain.Application{}, err
	}
	app.Keys = keys[app.ID]
	return app, nil
}

// getApp loads one app row (without keys).
func (s *Store) getApp(ctx context.Context, where string, arg any) (domain.Application, error) {
	row := s.db.QueryRowContext(ctx, s.selectSQL(appTable, appColumns)+" WHERE "+where, arg)
	app, err := scanApp(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Application{}, fmt.Errorf("%w: application", domain.ErrNotFound)
	}
	if err != nil {
		return domain.Application{}, fmt.Errorf("access/mysql: read application: %w", err)
	}
	return app, nil
}

// List implements domain.ApplicationRepository.
func (s *Store) List(ctx context.Context, opts domain.ListOptions) ([]domain.Application, error) {
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}
	limit := opts.Limit
	if limit < 0 {
		limit = 0
	}
	offset := opts.Offset
	if offset < 0 {
		offset = 0
	}
	query := s.selectSQL(appTable, appColumns) + " ORDER BY " + s.db.Dialect.QuoteIdent("id")
	args := []any{}
	switch {
	case limit > 0:
		query += " LIMIT ? OFFSET ?"
		args = append(args, limit, offset)
	case offset > 0:
		// MySQL only accepts OFFSET together with LIMIT.
		query += " LIMIT 18446744073709551615 OFFSET ?"
		args = append(args, offset)
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("access/mysql: list applications: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var apps []domain.Application
	ids := make([]int64, 0, 16)
	for rows.Next() {
		app, err := scanApp(rows)
		if err != nil {
			return nil, fmt.Errorf("access/mysql: scan application: %w", err)
		}
		apps = append(apps, app)
		ids = append(ids, app.ID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("access/mysql: list applications: %w", err)
	}
	if len(apps) == 0 {
		return []domain.Application{}, nil
	}
	keys, err := s.keysOf(ctx, ids)
	if err != nil {
		return nil, err
	}
	for i := range apps {
		apps[i].Keys = keys[apps[i].ID]
	}
	return apps, nil
}

// keysOf loads the keys of several applications in one query, grouped by app id.
func (s *Store) keysOf(ctx context.Context, appIDs []int64) (map[int64][]domain.ApiKey, error) {
	out := make(map[int64][]domain.ApiKey, len(appIDs))
	if len(appIDs) == 0 {
		return out, nil
	}
	args := make([]any, len(appIDs))
	for i, id := range appIDs {
		args[i] = id
	}
	query := s.selectSQL(keyTable, keyColumns) +
		" WHERE " + s.db.Dialect.QuoteIdent("app_id") + " IN " + sqldb.InPlaceholders(len(appIDs)) +
		" ORDER BY " + s.db.Dialect.QuoteIdent("created_us") + "," + s.db.Dialect.QuoteIdent("id")
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("access/mysql: list api keys: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		key, err := scanKey(rows)
		if err != nil {
			return nil, fmt.Errorf("access/mysql: scan api key: %w", err)
		}
		out[key.AppID] = append(out[key.AppID], key)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("access/mysql: list api keys: %w", err)
	}
	return out, nil
}

// updateAppSQL builds the UPDATE statement of the mutable application columns.
// extraWhere, when non-empty, is ANDed to the id predicate (used for the
// updated_us guard of UpdateIfUnchanged).
func (s *Store) updateAppSQL(extraWhere string) string {
	query := "UPDATE " + s.table(appTable) + " SET " +
		s.db.Dialect.QuoteIdent("name") + " = ?, " +
		s.db.Dialect.QuoteIdent("description") + " = ?, " +
		s.db.Dialect.QuoteIdent("status") + " = ?, " +
		s.db.Dialect.QuoteIdent("quota_daily_bytes") + " = ?, " +
		s.db.Dialect.QuoteIdent("rate_limit_bps") + " = ?, " +
		s.db.Dialect.QuoteIdent("updated_us") + " = ? WHERE " +
		s.db.Dialect.QuoteIdent("id") + " = ?"
	if extraWhere != "" {
		query += " AND " + extraWhere
	}
	return query
}

// execUpdate applies the mutable fields of app and reports how many rows MySQL
// changed (0 also for a row that matched but kept its old values).
func (s *Store) execUpdate(ctx context.Context, app domain.Application, extraWhere string, extraArgs ...any) (int64, error) {
	args := []any{
		app.Name, app.Description, uint8(app.Status),
		nullableInt(app.QuotaDailyBytes), nullableInt(app.RateLimitBps),
		app.UpdatedUS, app.ID,
	}
	args = append(args, extraArgs...)
	res, err := s.db.ExecContext(ctx, s.updateAppSQL(extraWhere), args...)
	if err != nil {
		if s.db.Dialect.IsDuplicateKey(err) {
			return 0, fmt.Errorf("%w: application name %q already exists", domain.ErrConflict, app.Name)
		}
		return 0, fmt.Errorf("access/mysql: update application %d: %w", app.ID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("access/mysql: update application %d: rows affected: %w", app.ID, err)
	}
	return affected, nil
}

// Update implements domain.ApplicationRepository. It overwrites the stored row
// unconditionally; admin mutations go through UpdateIfUnchanged instead.
func (s *Store) Update(ctx context.Context, app domain.Application) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	affected, err := s.execUpdate(ctx, app, "")
	if err != nil {
		return err
	}
	if affected == 0 {
		// MySQL reports 0 for an unchanged row, so distinguish "no change" from
		// "does not exist" with one extra lookup.
		if _, err := s.getApp(ctx, "id = ?", app.ID); err != nil {
			return err
		}
	}
	return nil
}

// UpdateIfUnchanged implements domain.ApplicationRepository: the write only
// lands when the stored updated_us still equals expectedUpdatedUS, so a
// concurrent admin update fails with ErrConflict instead of silently
// overwriting the other one.
func (s *Store) UpdateIfUnchanged(ctx context.Context, app domain.Application, expectedUpdatedUS int64) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	affected, err := s.execUpdate(ctx, app,
		s.db.Dialect.QuoteIdent("updated_us")+" = ?", expectedUpdatedUS)
	if err != nil {
		return err
	}
	if affected > 0 {
		return nil
	}
	// 0 affected rows: the row is missing, it was modified concurrently, or the
	// new values equal the stored ones (MySQL reports 0 changed rows then). One
	// lookup tells them apart: if the stored updated_us still equals the expected
	// one, the guard matched and the update was a no-op, which is success rather
	// than a conflict.
	stored, err := s.getApp(ctx, "id = ?", app.ID)
	if err != nil {
		return err
	}
	if stored.UpdatedUS != expectedUpdatedUS {
		return fmt.Errorf("%w: application %d was modified concurrently (updated_us %d, expected %d)",
			domain.ErrConflict, app.ID, stored.UpdatedUS, expectedUpdatedUS)
	}
	return nil
}

// AddKey implements domain.ApplicationRepository. The active-key cap is enforced
// atomically: the application row is locked (SELECT ... FOR UPDATE), the active
// keys are counted and the key is inserted in the same transaction. Counting
// first and inserting afterwards in separate statements would let concurrent
// issuers exceed MaxActiveKeys (TOCTOU).
func (s *Store) AddKey(ctx context.Context, appID int64, key domain.ApiKey) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("access/mysql: begin add api key %d: %w", key.ID, err)
	}
	defer func() { _ = tx.Rollback() }()

	// Lock the owning application row so every issuer for this app serialises
	// here. GoldenDB/MySQL both support SELECT ... FOR UPDATE on an InnoDB row.
	var lockedID int64
	err = tx.QueryRowContext(ctx,
		"SELECT "+s.db.Dialect.QuoteIdent("id")+" FROM "+s.table(appTable)+" WHERE "+
			s.db.Dialect.QuoteIdent("id")+" = ? FOR UPDATE", appID,
	).Scan(&lockedID)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: application %d", domain.ErrNotFound, appID)
	}
	if err != nil {
		return fmt.Errorf("access/mysql: lock application %d: %w", appID, err)
	}

	var active int
	err = tx.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM "+s.table(keyTable)+" WHERE "+
			s.db.Dialect.QuoteIdent("app_id")+" = ? AND "+
			s.db.Dialect.QuoteIdent("status")+" = ? AND ("+
			s.db.Dialect.QuoteIdent("expires_us")+" IS NULL OR "+
			s.db.Dialect.QuoteIdent("expires_us")+" > ?)",
		appID, uint8(domain.KeyActive), key.CreatedUS,
	).Scan(&active)
	if err != nil {
		return fmt.Errorf("access/mysql: count active api keys of application %d: %w", appID, err)
	}
	if active >= domain.MaxActiveKeys {
		return domain.ErrTooManyKeys
	}

	query := s.db.Dialect.InsertSQL(keyTable, keyColumns, 1, sqldb.InsertPlain)
	_, err = tx.ExecContext(ctx, query,
		key.ID, appID, key.Prefix, key.Hash, uint8(key.Status),
		nullableInt(key.ExpiresUS), key.CreatedUS, nullableInt(key.RevokedUS),
		nullableInt(key.LastUsedUS),
	)
	if err != nil {
		if s.db.Dialect.IsDuplicateKey(err) {
			return fmt.Errorf("%w: api key id %d or hash already exists", domain.ErrConflict, key.ID)
		}
		return fmt.Errorf("access/mysql: add api key %d: %w", key.ID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("access/mysql: commit api key %d: %w", key.ID, err)
	}
	return nil
}

// RevokeKey implements domain.ApplicationRepository.
func (s *Store) RevokeKey(ctx context.Context, appID, keyID, nowUS int64) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	query := "UPDATE " + s.table(keyTable) + " SET " +
		s.db.Dialect.QuoteIdent("status") + " = ?, " +
		s.db.Dialect.QuoteIdent("revoked_us") + " = ? WHERE " +
		s.db.Dialect.QuoteIdent("id") + " = ? AND " +
		s.db.Dialect.QuoteIdent("app_id") + " = ? AND " +
		s.db.Dialect.QuoteIdent("status") + " = ?"
	res, err := s.db.ExecContext(ctx, query, uint8(domain.KeyRevoked), nowUS, keyID, appID, uint8(domain.KeyActive))
	if err != nil {
		return fmt.Errorf("access/mysql: revoke api key %d: %w", keyID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("access/mysql: revoke api key %d: rows affected: %w", keyID, err)
	}
	if affected > 0 {
		return nil
	}
	// No row changed: the key is missing or already revoked.
	var status uint8
	err = s.db.QueryRowContext(ctx,
		"SELECT "+s.db.Dialect.QuoteIdent("status")+" FROM "+s.table(keyTable)+" WHERE "+
			s.db.Dialect.QuoteIdent("id")+" = ? AND "+s.db.Dialect.QuoteIdent("app_id")+" = ?",
		keyID, appID,
	).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: key %d", domain.ErrKeyNotFound, keyID)
	}
	if err != nil {
		return fmt.Errorf("access/mysql: read api key %d: %w", keyID, err)
	}
	if domain.KeyStatus(status) == domain.KeyRevoked {
		return fmt.Errorf("%w: key %d", domain.ErrKeyRevoked, keyID)
	}
	return fmt.Errorf("%w: key %d", domain.ErrKeyNotFound, keyID)
}

// FindKeyByHash implements domain.ApplicationRepository. The returned application
// has no keys.
func (s *Store) FindKeyByHash(ctx context.Context, hash string) (domain.ApiKey, domain.Application, error) {
	if err := ctxErr(ctx); err != nil {
		return domain.ApiKey{}, domain.Application{}, err
	}
	row := s.db.QueryRowContext(ctx, s.selectSQL(keyTable, keyColumns)+" WHERE "+
		s.db.Dialect.QuoteIdent("key_hash")+" = ?", hash)
	key, err := scanKey(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ApiKey{}, domain.Application{}, fmt.Errorf("%w: api key", domain.ErrNotFound)
	}
	if err != nil {
		return domain.ApiKey{}, domain.Application{}, fmt.Errorf("access/mysql: read api key by hash: %w", err)
	}
	app, err := s.getApp(ctx, "id = ?", key.AppID)
	if err != nil {
		return domain.ApiKey{}, domain.Application{}, err
	}
	return key, app, nil
}

// TouchKeys implements domain.ApplicationRepository: one transaction updates the
// last_used_us of every key, never lowering a newer stored value. Key ids that
// no longer exist are simply not changed. The ids are sorted so concurrent
// flushers acquire row locks in the same order and cannot deadlock each other.
func (s *Store) TouchKeys(ctx context.Context, lastUsedUS map[int64]int64) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	if len(lastUsedUS) == 0 {
		return nil
	}
	ids := make([]int64, 0, len(lastUsedUS))
	for id := range lastUsedUS {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("access/mysql: begin touch api keys: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	query := "UPDATE " + s.table(keyTable) + " SET " +
		s.db.Dialect.QuoteIdent("last_used_us") + " = GREATEST(COALESCE(" +
		s.db.Dialect.QuoteIdent("last_used_us") + ", 0), ?) WHERE " +
		s.db.Dialect.QuoteIdent("id") + " = ?"
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, query, lastUsedUS[id], id); err != nil {
			return fmt.Errorf("access/mysql: touch api key %d: %w", id, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("access/mysql: commit touch api keys: %w", err)
	}
	return nil
}

// ListByApp implements domain.SamplingRuleRepository.
func (s *Store) ListByApp(ctx context.Context, appID int64) ([]domain.SamplingRule, error) {
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}
	query := s.selectSQL(ruleTable, ruleColumns) + " WHERE " +
		s.db.Dialect.QuoteIdent("app_id") + " = ? ORDER BY " +
		s.db.Dialect.QuoteIdent("priority") + "," + s.db.Dialect.QuoteIdent("service")
	rows, err := s.db.QueryContext(ctx, query, appID)
	if err != nil {
		return nil, fmt.Errorf("access/mysql: list sampling rules of app %d: %w", appID, err)
	}
	defer func() { _ = rows.Close() }()
	rules := make([]domain.SamplingRule, 0, 8)
	for rows.Next() {
		rule, err := scanRule(rows)
		if err != nil {
			return nil, fmt.Errorf("access/mysql: scan sampling rule: %w", err)
		}
		rules = append(rules, rule)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("access/mysql: list sampling rules of app %d: %w", appID, err)
	}
	return rules, nil
}
