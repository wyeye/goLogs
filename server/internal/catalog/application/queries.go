package application

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	catalog "github.com/wyeye/goLogs/server/internal/catalog/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Queries is the read side of the Catalog context: the plain Go methods behind
// GET /services, GET /services/{name}/instances and GET /stats/overview
// (docs/api.md §5). It performs no HTTP work; the Query context wraps it.
type Queries struct {
	services catalog.ServiceRepository
	usage    catalog.UsageRepository
	loc      *time.Location
}

// NewQueries returns the read-side queries. loc is bucket_tz used to align the
// usage_hourly hour buckets (nil means UTC).
func NewQueries(services catalog.ServiceRepository, usage catalog.UsageRepository, loc *time.Location) (*Queries, error) {
	if services == nil {
		return nil, errors.New("catalog: nil ServiceRepository")
	}
	if usage == nil {
		return nil, errors.New("catalog: nil UsageRepository")
	}
	if loc == nil {
		loc = time.UTC
	}
	return &Queries{services: services, usage: usage, loc: loc}, nil
}

// ListServices returns the services of one application (nil appID = all) with
// the usage summed over the hours overlapping rng
// (GET /services?from=&to=&app=). Items are ordered by records descending and
// name ascending.
func (q *Queries) ListServices(ctx context.Context, rng kernel.TimeRange, appID *int64) ([]catalog.ServiceSummary, error) {
	if rng.IsZero() {
		return nil, kernel.ErrTimeRangeRequired
	}
	services, err := q.services.ListServices(ctx, appID)
	if err != nil {
		return nil, fmt.Errorf("catalog: list services: %w", err)
	}
	if len(services) == 0 {
		return []catalog.ServiceSummary{}, nil
	}
	totals, err := q.usage.SumByService(ctx, rng, appID)
	if err != nil {
		return nil, fmt.Errorf("catalog: sum usage by service: %w", err)
	}
	ids := make([]int64, 0, len(services))
	for _, s := range services {
		ids = append(ids, s.ID)
	}
	insts, err := q.services.ListInstancesByServices(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("catalog: list instances: %w", err)
	}
	byService := make(map[int64][]catalog.Instance, len(ids))
	for _, in := range insts {
		byService[in.ServiceID] = append(byService[in.ServiceID], in)
	}
	out := make([]catalog.ServiceSummary, 0, len(services))
	for _, s := range services {
		t := totals[s.ID]
		active := 0
		for _, in := range byService[s.ID] {
			// The known lifetime [first_seen, last_seen] must intersect the
			// window: historical identities (previous Kubernetes pods) must not
			// inflate the count, and a pod started after a historical window
			// must not be counted in it. Using the intersection instead of a
			// strict last_seen <= to also tolerates collector clock skew.
			if in.LastSeenUS >= rng.FromUS() && in.FirstSeenUS <= rng.ToUS() {
				active++
			}
		}
		out = append(out, catalog.ServiceSummary{
			Name:                s.Name,
			AppID:               s.AppID,
			Records:             t.Records,
			Bytes:               t.Bytes,
			WarnCount:           t.WarnCount,
			ErrorCount:          t.ErrorCount,
			InstanceCount:       len(byService[s.ID]),
			ActiveInstanceCount: active,
			LastSeenUS:          s.LastSeenUS,
			Langs:               catalog.SortedLangs(byService[s.ID]),
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Records != out[j].Records {
			return out[i].Records > out[j].Records
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// ListInstances returns the instances of the service with the given name
// (GET /services/{name}/instances). The same service name may exist in several
// applications; the instances are merged by instance name. It returns
// catalog.ErrNotFound when the service has never been seen.
func (q *Queries) ListInstances(ctx context.Context, serviceName string) ([]catalog.InstanceSummary, error) {
	name := catalog.NormalizeName(serviceName, catalog.MaxServiceNameLen)
	if name == "" {
		return nil, fmt.Errorf("%w: empty service name", catalog.ErrNotFound)
	}
	services, err := q.services.ListServices(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("catalog: list services: %w", err)
	}
	var ids []int64
	for _, s := range services {
		if s.Name == name {
			ids = append(ids, s.ID)
		}
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("%w: service %q", catalog.ErrNotFound, name)
	}
	insts, err := q.services.ListInstancesByServices(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("catalog: list instances: %w", err)
	}
	merged := make(map[string]catalog.Instance, len(insts))
	for _, in := range insts {
		prev, ok := merged[in.Instance]
		if !ok || in.LastSeenUS > prev.LastSeenUS {
			merged[in.Instance] = in
		}
	}
	out := make([]catalog.InstanceSummary, 0, len(merged))
	for _, in := range merged {
		out = append(out, catalog.InstanceSummary{
			Name:       in.Instance,
			Host:       in.Host,
			Version:    in.Version,
			Lang:       in.Lang,
			SDK:        in.SDK,
			LastSeenUS: in.LastSeenUS,
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].LastSeenUS != out[j].LastSeenUS {
			return out[i].LastSeenUS > out[j].LastSeenUS
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// StatsOverview returns the hourly usage series of one service ("" = all
// services) over rng (GET /stats/overview?step=1h). Only step 1h is supported;
// hours without data are returned as zero points so charts have a gap-free axis.
func (q *Queries) StatsOverview(ctx context.Context, rng kernel.TimeRange, service string, step time.Duration) ([]catalog.StatsPoint, error) {
	if rng.IsZero() {
		return nil, kernel.ErrTimeRangeRequired
	}
	if step != time.Hour {
		return nil, fmt.Errorf("%w: got %s", catalog.ErrUnsupportedStep, step)
	}
	var ids []int64
	if service != "" {
		services, err := q.services.ListServices(ctx, nil)
		if err != nil {
			return nil, fmt.Errorf("catalog: list services: %w", err)
		}
		for _, s := range services {
			if s.Name == service {
				ids = append(ids, s.ID)
			}
		}
		if len(ids) == 0 {
			ids = []int64{} // known-unused id set: no rows, but keep the axis
		}
	}
	points, err := q.usage.SumByHour(ctx, rng, ids)
	if err != nil {
		return nil, fmt.Errorf("catalog: sum usage by hour: %w", err)
	}
	byHour := make(map[int64]catalog.UsagePoint, len(points))
	for _, p := range points {
		byHour[p.HourUS] = p
	}
	hr := catalog.HourRange(rng, q.loc)
	out := make([]catalog.StatsPoint, 0, int((hr.ToUS()-hr.FromUS())/catalog.HourUS))
	for h := hr.FromUS(); h < hr.ToUS(); h += catalog.HourUS {
		p := byHour[h]
		out = append(out, catalog.StatsPoint{
			HourUS:     h,
			Records:    p.Records,
			Bytes:      p.Bytes,
			WarnCount:  p.WarnCount,
			ErrorCount: p.ErrorCount,
			Dropped:    p.DroppedRecords,
		})
	}
	return out, nil
}
