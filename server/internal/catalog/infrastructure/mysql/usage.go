package mysql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	catalog "github.com/wyeye/goLogs/server/internal/catalog/domain"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// usageColumns is the full column set of usage_hourly.
var usageColumns = []string{
	"service_id", "hour_us", "node_id", "app_id",
	"records", "bytes", "dropped_records", "dropped_bytes",
	"warn_count", "error_count", "updated_us",
}

// usageKeyColumns is the primary key of usage_hourly.
var usageKeyColumns = []string{"service_id", "hour_us", "node_id"}

// usageSumColumns is the SUM(...) list shared by the read queries.
const usageSumColumns = "SUM(records), SUM(bytes), SUM(dropped_records), SUM(dropped_bytes), " +
	"SUM(warn_count), SUM(error_count)"

// UsageRepository is the sqldb implementation of
// catalog/domain.UsageRepository (table usage_hourly).
type UsageRepository struct {
	db  *sqldb.DB
	loc *time.Location
}

var _ catalog.UsageRepository = (*UsageRepository)(nil)

// NewUsageRepository returns the repository. loc is bucket_tz and aligns the
// hour buckets (nil means UTC).
func NewUsageRepository(db *sqldb.DB, loc *time.Location) (*UsageRepository, error) {
	if db == nil {
		return nil, errors.New("catalog: nil sqldb.DB")
	}
	if loc == nil {
		loc = time.UTC
	}
	return &UsageRepository{db: db, loc: loc}, nil
}

// UpsertNodeHourly implements catalog/domain.UsageRepository.
func (r *UsageRepository) UpsertNodeHourly(ctx context.Context, rows []catalog.UsageRow) error {
	if len(rows) == 0 {
		return nil
	}
	data := make([][]any, 0, len(rows))
	for _, u := range rows {
		if u.ServiceID <= 0 {
			return fmt.Errorf("catalog: usage row for hour %d has no service id", u.HourUS)
		}
		if u.NodeID == "" {
			return errors.New("catalog: usage row has empty node id")
		}
		data = append(data, []any{
			u.ServiceID, u.HourUS, u.NodeID, u.AppID,
			u.Records, u.Bytes, u.DroppedRecords, u.DroppedBytes,
			u.WarnCount, u.ErrorCount, u.UpdatedUS,
		})
	}
	if _, err := r.db.BatchUpsert(ctx, "usage_hourly", usageColumns, usageKeyColumns, data); err != nil {
		return fmt.Errorf("catalog: upsert usage_hourly: %w", err)
	}
	return nil
}

// SumByService implements catalog/domain.UsageRepository.
func (r *UsageRepository) SumByService(ctx context.Context, rng kernel.TimeRange, appID *int64) (map[int64]catalog.UsageTotals, error) {
	if rng.IsZero() {
		return nil, kernel.ErrTimeRangeRequired
	}
	hr := catalog.HourRange(rng, r.loc)
	var b strings.Builder
	b.WriteString("SELECT service_id, ")
	b.WriteString(usageSumColumns)
	b.WriteString(" FROM usage_hourly WHERE hour_us >= ? AND hour_us < ?")
	args := []any{hr.FromUS(), hr.ToUS()}
	if appID != nil {
		b.WriteString(" AND app_id = ?")
		args = append(args, *appID)
	}
	b.WriteString(" GROUP BY service_id")
	rows, err := r.db.QueryContext(ctx, b.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("catalog: sum usage by service: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := make(map[int64]catalog.UsageTotals)
	for rows.Next() {
		var (
			id int64
			t  catalog.UsageTotals
		)
		if err := rows.Scan(&id, &t.Records, &t.Bytes, &t.DroppedRecords, &t.DroppedBytes,
			&t.WarnCount, &t.ErrorCount); err != nil {
			return nil, fmt.Errorf("catalog: scan usage sum: %w", err)
		}
		out[id] = t
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("catalog: sum usage by service: %w", err)
	}
	return out, nil
}

// SumByHour implements catalog/domain.UsageRepository.
func (r *UsageRepository) SumByHour(ctx context.Context, rng kernel.TimeRange, serviceIDs []int64) ([]catalog.UsagePoint, error) {
	if rng.IsZero() {
		return nil, kernel.ErrTimeRangeRequired
	}
	if serviceIDs != nil && len(serviceIDs) == 0 {
		return nil, nil
	}
	hr := catalog.HourRange(rng, r.loc)
	var b strings.Builder
	b.WriteString("SELECT hour_us, ")
	b.WriteString(usageSumColumns)
	b.WriteString(" FROM usage_hourly WHERE hour_us >= ? AND hour_us < ?")
	args := []any{hr.FromUS(), hr.ToUS()}
	if serviceIDs != nil {
		b.WriteString(" AND service_id IN (" + sqldb.Placeholders(len(serviceIDs)) + ")")
		for _, id := range serviceIDs {
			args = append(args, id)
		}
	}
	b.WriteString(" GROUP BY hour_us ORDER BY hour_us")
	rows, err := r.db.QueryContext(ctx, b.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("catalog: sum usage by hour: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []catalog.UsagePoint
	for rows.Next() {
		var p catalog.UsagePoint
		if err := rows.Scan(&p.HourUS, &p.Records, &p.Bytes, &p.DroppedRecords, &p.DroppedBytes,
			&p.WarnCount, &p.ErrorCount); err != nil {
			return nil, fmt.Errorf("catalog: scan usage hour: %w", err)
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("catalog: sum usage by hour: %w", err)
	}
	return out, nil
}
