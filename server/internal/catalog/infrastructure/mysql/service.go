// Package mysql implements the Catalog repositories on top of sqldb
// (tables service and service_instance, docs/ddl/mysql/001_meta.sql).
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	catalog "github.com/wyeye/goLogs/server/internal/catalog/domain"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const (
	// serviceTable is the service catalog table.
	serviceTable = "service"
	// instanceTable is the service instance table.
	instanceTable = "service_instance"
	// serviceChunk bounds the number of ids per "IN (...)" statement.
	serviceChunk = 500
)

// serviceInsertColumns is the column order of the service INSERT.
var serviceInsertColumns = []string{"id", "app_id", "name", "first_seen_us", "last_seen_us"}

// ServiceRepository is the sqldb implementation of
// catalog/domain.ServiceRepository.
type ServiceRepository struct {
	db    *sqldb.DB
	ids   kernel.IDGenerator
	clock kernel.Clock
}

var _ catalog.ServiceRepository = (*ServiceRepository)(nil)

// NewServiceRepository returns the repository. ids generates the service ids
// (snowflake, docs/decisions.md D-05); clock fills in a sighting time when the
// caller passes zero.
func NewServiceRepository(db *sqldb.DB, ids kernel.IDGenerator, clock kernel.Clock) (*ServiceRepository, error) {
	if db == nil {
		return nil, errors.New("catalog: nil sqldb.DB")
	}
	if ids == nil {
		return nil, errors.New("catalog: nil IDGenerator")
	}
	if clock == nil {
		clock = kernel.SystemClock{}
	}
	return &ServiceRepository{db: db, ids: ids, clock: clock}, nil
}

// UpsertService implements catalog/domain.ServiceRepository.
func (r *ServiceRepository) UpsertService(ctx context.Context, appID int64, name string, seenUS int64) (int64, error) {
	if err := catalog.ValidateServiceName(name); err != nil {
		return 0, err
	}
	if appID <= 0 {
		return 0, fmt.Errorf("catalog: invalid app id %d", appID)
	}
	if seenUS <= 0 {
		seenUS = r.clock.Now().UnixMicro()
	}
	var (
		id      int64
		firstUS int64
		lastUS  int64
	)
	err := r.db.QueryRowContext(ctx,
		"SELECT id, first_seen_us, last_seen_us FROM service WHERE app_id = ? AND name = ?",
		appID, name).Scan(&id, &firstUS, &lastUS)
	switch {
	case err == nil:
		if seenUS <= lastUS && seenUS >= firstUS {
			return id, nil
		}
		if _, err := r.db.ExecContext(ctx,
			"UPDATE service SET first_seen_us = CASE WHEN first_seen_us > ? THEN ? ELSE first_seen_us END, "+
				"last_seen_us = CASE WHEN last_seen_us < ? THEN ? ELSE last_seen_us END WHERE id = ?",
			seenUS, seenUS, seenUS, seenUS, id); err != nil {
			return 0, fmt.Errorf("catalog: touch service %q (id %d): %w", name, id, err)
		}
		return id, nil
	case !errors.Is(err, sql.ErrNoRows):
		return 0, fmt.Errorf("catalog: select service %q (app %d): %w", name, appID, err)
	}

	newID := int64(r.ids.Next(time.UnixMicro(seenUS)))
	if _, err := r.db.ExecContext(ctx, r.db.Dialect.InsertIgnoreSQL(serviceTable, serviceInsertColumns, 1),
		newID, appID, name, seenUS, seenUS); err != nil {
		return 0, fmt.Errorf("catalog: insert service %q (app %d): %w", name, appID, err)
	}
	if err := r.db.QueryRowContext(ctx,
		"SELECT id, first_seen_us, last_seen_us FROM service WHERE app_id = ? AND name = ?",
		appID, name).Scan(&id, &firstUS, &lastUS); err != nil {
		return 0, fmt.Errorf("catalog: re-select service %q (app %d): %w", name, appID, err)
	}
	if seenUS < firstUS || seenUS > lastUS {
		if _, err := r.db.ExecContext(ctx,
			"UPDATE service SET first_seen_us = CASE WHEN first_seen_us > ? THEN ? ELSE first_seen_us END, "+
				"last_seen_us = CASE WHEN last_seen_us < ? THEN ? ELSE last_seen_us END WHERE id = ?",
			seenUS, seenUS, seenUS, seenUS, id); err != nil {
			return 0, fmt.Errorf("catalog: touch service %q (id %d): %w", name, id, err)
		}
	}
	return id, nil
}

// GetService implements catalog/domain.ServiceRepository.
func (r *ServiceRepository) GetService(ctx context.Context, appID int64, name string) (*catalog.Service, error) {
	s := catalog.Service{}
	err := r.db.QueryRowContext(ctx,
		"SELECT id, app_id, name, first_seen_us, last_seen_us FROM service WHERE app_id = ? AND name = ?",
		appID, name).Scan(&s.ID, &s.AppID, &s.Name, &s.FirstSeenUS, &s.LastSeenUS)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: service %q (app %d)", catalog.ErrNotFound, name, appID)
	}
	if err != nil {
		return nil, fmt.Errorf("catalog: select service %q (app %d): %w", name, appID, err)
	}
	return &s, nil
}

// ListServices implements catalog/domain.ServiceRepository.
func (r *ServiceRepository) ListServices(ctx context.Context, appID *int64) ([]catalog.Service, error) {
	query := "SELECT id, app_id, name, first_seen_us, last_seen_us FROM service"
	var args []any
	if appID != nil {
		query += " WHERE app_id = ?"
		args = append(args, *appID)
	}
	query += " ORDER BY name, app_id"
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("catalog: list services: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []catalog.Service
	for rows.Next() {
		var s catalog.Service
		if err := rows.Scan(&s.ID, &s.AppID, &s.Name, &s.FirstSeenUS, &s.LastSeenUS); err != nil {
			return nil, fmt.Errorf("catalog: scan service: %w", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("catalog: list services: %w", err)
	}
	return out, nil
}

// upsertInstanceSQL updates the descriptive columns only with non-empty values
// and keeps the timestamps monotonic, using only portable CASE expressions
// (docs/storage.md §2.1: no GREATEST/LEAST assumptions).
const upsertInstanceSQL = "UPDATE service_instance SET " +
	"version = CASE WHEN ? <> '' THEN ? ELSE version END, " +
	"env = CASE WHEN ? <> '' THEN ? ELSE env END, " +
	"host = CASE WHEN ? <> '' THEN ? ELSE host END, " +
	"lang = CASE WHEN ? <> '' THEN ? ELSE lang END, " +
	"sdk = CASE WHEN ? <> '' THEN ? ELSE sdk END, " +
	"first_seen_us = CASE WHEN first_seen_us > ? THEN ? ELSE first_seen_us END, " +
	"last_seen_us = CASE WHEN last_seen_us < ? THEN ? ELSE last_seen_us END " +
	"WHERE service_id = ? AND instance = ?"

// instanceInsertColumns is the column order of the instance INSERT. The
// statement itself is dialect specific (Dialect.InsertIgnoreSQL), because
// MySQL spells "INSERT IGNORE" where PostgreSQL needs "ON CONFLICT DO NOTHING".
var instanceInsertColumns = []string{
	"service_id", "instance", "version", "env", "host", "lang", "sdk",
	"first_seen_us", "last_seen_us",
}

// countInstancesSQL counts the instances of a service (cap enforcement).
const countInstancesSQL = "SELECT COUNT(*) FROM service_instance WHERE service_id = ?"

// oldestInstanceSQL finds the least recently seen instance of a service. When
// the cap is reached it is evicted to make room for a new identity: on
// Kubernetes the instance name defaults to the pod hostname, which changes on
// every restart, so ignoring new sightings forever would freeze the catalog on
// long-dead pods.
const oldestInstanceSQL = "SELECT instance, last_seen_us FROM service_instance WHERE service_id = ? " +
	"ORDER BY last_seen_us ASC, instance ASC LIMIT 1"

const deleteInstanceSQL = "DELETE FROM service_instance WHERE service_id = ? AND instance = ?"

// touchServiceSQL keeps the parent service timestamps monotonic: an instance
// sighting is also a service sighting (docs/domain-model.md ObserveService).
const touchServiceSQL = "UPDATE service SET " +
	"first_seen_us = CASE WHEN first_seen_us > ? THEN ? ELSE first_seen_us END, " +
	"last_seen_us = CASE WHEN last_seen_us < ? THEN ? ELSE last_seen_us END WHERE id = ?"

// touchService applies a sighting to the parent service row.
func (r *ServiceRepository) touchService(ctx context.Context, serviceID, seenUS int64) error {
	if _, err := r.db.ExecContext(ctx, touchServiceSQL, seenUS, seenUS, seenUS, seenUS, serviceID); err != nil {
		return fmt.Errorf("catalog: touch service %d: %w", serviceID, err)
	}
	return nil
}

// UpsertInstance implements catalog/domain.ServiceRepository. When the service
// already holds catalog.MaxInstancesPerService instances, the least recently
// seen one is evicted so constantly changing instance identities (Kubernetes
// pods) keep registering instead of being ignored forever.
func (r *ServiceRepository) UpsertInstance(ctx context.Context, inst catalog.Instance) (bool, error) {
	if inst.ServiceID <= 0 {
		return false, fmt.Errorf("catalog: invalid service id %d", inst.ServiceID)
	}
	if err := catalog.ValidateInstanceName(inst.Instance); err != nil {
		return false, err
	}
	if inst.LastSeenUS <= 0 {
		inst.LastSeenUS = r.clock.Now().UnixMicro()
	}
	if inst.FirstSeenUS <= 0 || inst.FirstSeenUS > inst.LastSeenUS {
		inst.FirstSeenUS = inst.LastSeenUS
	}
	res, err := r.db.ExecContext(ctx, upsertInstanceSQL,
		inst.Version, inst.Version,
		inst.Env, inst.Env,
		inst.Host, inst.Host,
		inst.Lang, inst.Lang,
		inst.SDK, inst.SDK,
		inst.FirstSeenUS, inst.FirstSeenUS,
		inst.LastSeenUS, inst.LastSeenUS,
		inst.ServiceID, inst.Instance)
	if err != nil {
		return false, fmt.Errorf("catalog: update instance %q (service %d): %w", inst.Instance, inst.ServiceID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("catalog: update instance %q: rows affected: %w", inst.Instance, err)
	}
	if n > 0 {
		if err := r.touchService(ctx, inst.ServiceID, inst.LastSeenUS); err != nil {
			return false, err
		}
		return false, nil // existing row updated
	}
	// Either the row exists and nothing changed, or it does not exist yet.
	var one int
	err = r.db.QueryRowContext(ctx,
		"SELECT 1 FROM service_instance WHERE service_id = ? AND instance = ? LIMIT 1",
		inst.ServiceID, inst.Instance).Scan(&one)
	switch {
	case err == nil:
		if err := r.touchService(ctx, inst.ServiceID, inst.LastSeenUS); err != nil {
			return false, err
		}
		return false, nil
	case !errors.Is(err, sql.ErrNoRows):
		return false, fmt.Errorf("catalog: probe instance %q (service %d): %w", inst.Instance, inst.ServiceID, err)
	}

	var count int64
	if err := r.db.QueryRowContext(ctx, countInstancesSQL, inst.ServiceID).Scan(&count); err != nil {
		return false, fmt.Errorf("catalog: count instances of service %d: %w", inst.ServiceID, err)
	}
	if count >= catalog.MaxInstancesPerService {
		var oldest string
		var oldestSeen int64
		err := r.db.QueryRowContext(ctx, oldestInstanceSQL, inst.ServiceID).Scan(&oldest, &oldestSeen)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			// Defensive: the count says the cap is reached but no row is visible.
			// Fall through and try the insert anyway.
		case err != nil:
			return false, fmt.Errorf("catalog: find oldest instance of service %d: %w", inst.ServiceID, err)
		case oldestSeen > inst.LastSeenUS:
			// A delayed sighting of an old identity must not evict a newer row.
			return false, r.touchService(ctx, inst.ServiceID, inst.LastSeenUS)
		default:
			if _, err := r.db.ExecContext(ctx, deleteInstanceSQL, inst.ServiceID, oldest); err != nil {
				return false, fmt.Errorf("catalog: evict instance %q (service %d): %w", oldest, inst.ServiceID, err)
			}
		}
	}
	// A duplicate key (another node won the race) is ignored.
	res, err = r.db.ExecContext(ctx,
		r.db.Dialect.InsertIgnoreSQL(instanceTable, instanceInsertColumns, 1),
		inst.ServiceID, inst.Instance, inst.Version, inst.Env, inst.Host, inst.Lang, inst.SDK,
		inst.FirstSeenUS, inst.LastSeenUS)
	if err != nil {
		return false, fmt.Errorf("catalog: insert instance %q (service %d): %w", inst.Instance, inst.ServiceID, err)
	}
	n, err = res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("catalog: insert instance %q: rows affected: %w", inst.Instance, err)
	}
	if err := r.touchService(ctx, inst.ServiceID, inst.LastSeenUS); err != nil {
		return false, err
	}
	return n > 0, nil
}

// instanceColumns is the SELECT list of the instance queries.
const instanceColumns = "service_id, instance, version, env, host, lang, sdk, first_seen_us, last_seen_us"

// ListInstances implements catalog/domain.ServiceRepository.
func (r *ServiceRepository) ListInstances(ctx context.Context, serviceID int64) ([]catalog.Instance, error) {
	return r.queryInstances(ctx, "WHERE service_id = ?", serviceID)
}

// ListInstancesByServices implements catalog/domain.ServiceRepository.
func (r *ServiceRepository) ListInstancesByServices(ctx context.Context, serviceIDs []int64) ([]catalog.Instance, error) {
	if len(serviceIDs) == 0 {
		return nil, nil
	}
	var out []catalog.Instance
	for start := 0; start < len(serviceIDs); start += serviceChunk {
		end := start + serviceChunk
		if end > len(serviceIDs) {
			end = len(serviceIDs)
		}
		chunk := serviceIDs[start:end]
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		insts, err := r.queryInstances(ctx, "WHERE service_id IN ("+sqldb.Placeholders(len(chunk))+")", args...)
		if err != nil {
			return nil, err
		}
		out = append(out, insts...)
	}
	return out, nil
}

// queryInstances runs the instance SELECT with the given WHERE clause.
func (r *ServiceRepository) queryInstances(ctx context.Context, where string, args ...any) ([]catalog.Instance, error) {
	q := "SELECT " + instanceColumns + " FROM service_instance " + where +
		" ORDER BY last_seen_us DESC, instance"
	rows, err := r.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("catalog: list instances: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []catalog.Instance
	for rows.Next() {
		var in catalog.Instance
		if err := rows.Scan(&in.ServiceID, &in.Instance, &in.Version, &in.Env, &in.Host,
			&in.Lang, &in.SDK, &in.FirstSeenUS, &in.LastSeenUS); err != nil {
			return nil, fmt.Errorf("catalog: scan instance: %w", err)
		}
		out = append(out, in)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("catalog: list instances: %w", err)
	}
	return out, nil
}
