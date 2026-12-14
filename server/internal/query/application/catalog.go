package application

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	catalogdomain "github.com/wyeye/goLogs/server/internal/catalog/domain"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// StatsStep is the only supported /stats/overview step (docs/api.md §5).
const StatsStep = "1h"

// CatalogQueries is the read side of the Catalog bounded context
// (docs/api.md §5). *catalog/application.Queries implements it.
type CatalogQueries interface {
	// ListServices returns the services with their usage summed over rng.
	ListServices(ctx context.Context, rng kernel.TimeRange, appID *int64) ([]catalogdomain.ServiceSummary, error)
	// ListInstances returns the instances of one service.
	ListInstances(ctx context.Context, serviceName string) ([]catalogdomain.InstanceSummary, error)
	// StatsOverview returns the hourly usage series of one service ("" = all).
	StatsOverview(ctx context.Context, rng kernel.TimeRange, service string, step time.Duration) ([]catalogdomain.StatsPoint, error)
}

// CatalogFacade adapts the Catalog read side to the query DTOs of
// GET /services, GET /services/{name}/instances and GET /stats/overview
// (docs/api.md §5). It enforces the 31d stats window with the WindowPolicy.
type CatalogFacade struct {
	policy  *querydomain.WindowPolicy
	queries CatalogQueries
	clock   kernel.Clock
}

// NewCatalogFacade returns the facade over the Catalog queries.
func NewCatalogFacade(cfg Config) (*CatalogFacade, error) {
	if cfg.CatalogQueries == nil {
		return nil, errors.New("query: nil CatalogQueries")
	}
	policy, err := cfg.policy()
	if err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	return &CatalogFacade{policy: policy, queries: cfg.CatalogQueries, clock: cfg.Clock}, nil
}

// ListServices implements GET /services?from=&to= (docs/api.md §5): the services
// with their log/error/warn counts and last report time over the window.
func (f *CatalogFacade) ListServices(ctx context.Context, rng kernel.TimeRange, appID *int64) (ServiceListResponse, error) {
	window, warnings, err := f.statsWindow(rng)
	if err != nil {
		return ServiceListResponse{}, err
	}
	summaries, err := f.queries.ListServices(ctx, window, appID)
	if err != nil {
		return ServiceListResponse{}, backendError("list services", err)
	}
	items := make([]ServiceSummaryDTO, len(summaries))
	for i, s := range summaries {
		langs := s.Langs
		if langs == nil {
			langs = []string{}
		}
		items[i] = ServiceSummaryDTO{
			Name:                s.Name,
			LogCount:            s.Records,
			ErrorCount:          s.ErrorCount,
			WarnCount:           s.WarnCount,
			LastSeenUS:          s.LastSeenUS,
			InstanceCount:       s.InstanceCount,
			ActiveInstanceCount: s.ActiveInstanceCount,
			Langs:               langs,
		}
	}
	resp := ServiceListResponse{
		Items:    items,
		Window:   f.queryWindow(window, rng),
		Warnings: warnings,
	}
	if resp.Warnings == nil {
		resp.Warnings = []WarningCode{}
	}
	return resp, nil
}

// ListInstances implements GET /services/{name}/instances (docs/api.md §5).
func (f *CatalogFacade) ListInstances(ctx context.Context, serviceName string) (InstanceListResponse, error) {
	name := strings.TrimSpace(serviceName)
	if name == "" {
		return InstanceListResponse{}, fmt.Errorf("%w: empty service name", ErrInvalidRequest)
	}
	instances, err := f.queries.ListInstances(ctx, name)
	if err != nil {
		if errors.Is(err, catalogdomain.ErrNotFound) {
			return InstanceListResponse{}, fmt.Errorf("%w: service %q: %w", ErrNotFound, name, catalogdomain.ErrNotFound)
		}
		return InstanceListResponse{}, backendError("list instances", err)
	}
	items := make([]InstanceSummaryDTO, len(instances))
	for i, in := range instances {
		items[i] = InstanceSummaryDTO{
			Name:       in.Name,
			Host:       in.Host,
			Version:    in.Version,
			Lang:       in.Lang,
			SDK:        in.SDK,
			LastSeenUS: in.LastSeenUS,
			LogCount:   in.LogCount,
		}
	}
	return InstanceListResponse{Service: name, Items: items}, nil
}

// StatsOverview implements GET /stats/overview?from=&to=&service=&step=1h
// (docs/api.md §5): the hourly log/bytes/warn/error series.
func (f *CatalogFacade) StatsOverview(ctx context.Context, rng kernel.TimeRange, service, step string) (StatsOverviewResponse, error) {
	step = strings.ToLower(strings.TrimSpace(step))
	if step == "" {
		step = StatsStep
	}
	if step != StatsStep {
		return StatsOverviewResponse{}, fmt.Errorf("%w: only step=1h is supported, got %q", ErrInvalidRequest, step)
	}
	window, warnings, err := f.statsWindow(rng)
	if err != nil {
		return StatsOverviewResponse{}, err
	}
	service = strings.TrimSpace(service)
	points, err := f.queries.StatsOverview(ctx, window, service, time.Hour)
	if err != nil {
		if errors.Is(err, catalogdomain.ErrUnsupportedStep) {
			return StatsOverviewResponse{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
		}
		return StatsOverviewResponse{}, backendError("stats overview", err)
	}
	series := make([]StatsPointDTO, len(points))
	for i, p := range points {
		series[i] = StatsPointDTO{
			TsUS:       p.HourUS,
			LogCount:   p.Records,
			Bytes:      p.Bytes,
			WarnCount:  p.WarnCount,
			ErrorCount: p.ErrorCount,
		}
	}
	resp := StatsOverviewResponse{
		Step:     step,
		Series:   series,
		Window:   f.queryWindow(window, rng),
		Warnings: warnings,
	}
	if service != "" {
		resp.Service = &service
	}
	if resp.Warnings == nil {
		resp.Warnings = []WarningCode{}
	}
	return resp, nil
}

// statsWindow validates and clamps the window of a stats query (≤ 31d, docs
// api.md §2).
func (f *CatalogFacade) statsWindow(rng kernel.TimeRange) (kernel.TimeRange, []WarningCode, error) {
	if rng.IsZero() {
		return kernel.TimeRange{}, nil, kernel.ErrTimeRangeRequired
	}
	if rng.FromUS() >= rng.ToUS() {
		return kernel.TimeRange{}, nil, kernel.ErrTimeRangeInvalid
	}
	now := f.clock.Now()
	if err := f.policy.Check(querydomain.KindStats, rng, now); err != nil {
		return kernel.TimeRange{}, nil, err
	}
	clamped, wasClamped, ok := f.policy.ClampToRetention(rng, querydomain.KindStats, now)
	if !ok {
		return kernel.TimeRange{}, nil, &querydomain.WindowError{
			Code:            querydomain.CodeTimeRangeOutOfRetention,
			Kind:            querydomain.KindStats,
			MaxWindow:       f.policy.MaxWindow(querydomain.KindStats),
			Window:          rng.Size(),
			RetentionFromUS: f.policy.RetentionFloorUS(querydomain.KindStats, now),
		}
	}
	if wasClamped {
		return clamped, []WarningCode{WarningWindowClamped}, nil
	}
	return clamped, nil, nil
}

// queryWindow renders the effective window.
func (f *CatalogFacade) queryWindow(window kernel.TimeRange, requested kernel.TimeRange) QueryWindow {
	return QueryWindow{
		FromUS:  window.FromUS(),
		ToUS:    window.ToUS(),
		Clamped: window.FromUS() != requested.FromUS(),
	}
}
