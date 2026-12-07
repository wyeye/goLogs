package scope

import (
	"context"
	"log/slog"
	"sort"
	"strings"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// emptyScopeService is a service name that cannot exist (service names are
// validated identifiers). A stats request for it returns an empty series with
// the correct window, which is how an empty token scope is answered without
// disabling the service filter.
const emptyScopeService = "\x00mcp-empty-scope"

// appendWarningCode appends code unless it is already present.
func appendWarningCode(list []queryapp.WarningCode, code queryapp.WarningCode) []queryapp.WarningCode {
	for _, c := range list {
		if c == code {
			return list
		}
	}
	return append(list, code)
}

// MaxStatsScopeServices bounds how many per-service stats queries one scoped
// aggregation may issue (docs/mcp.md §4). A larger scope must name a service.
const MaxStatsScopeServices = 50

// CatalogAPI is the catalog surface the Catalog decorator wraps. It is the same
// method set as httpapi.CatalogAPI.
type CatalogAPI interface {
	// ListServices implements GET /services.
	ListServices(ctx context.Context, rng kernel.TimeRange, appID *int64) (queryapp.ServiceListResponse, error)
	// ListInstances implements GET /services/{name}/instances.
	ListInstances(ctx context.Context, serviceName string) (queryapp.InstanceListResponse, error)
	// StatsOverview implements GET /stats/overview.
	StatsOverview(ctx context.Context, rng kernel.TimeRange, service, step string) (queryapp.StatsOverviewResponse, error)
}

// Catalog decorates a CatalogAPI with the MCP token's service scope.
type Catalog struct {
	base     CatalogAPI
	resolver ServiceScope
	logger   *slog.Logger
}

// NewCatalog returns the scoped catalog API over base.
func NewCatalog(base CatalogAPI, resolver ServiceScope, logger *slog.Logger) *Catalog {
	return &Catalog{base: base, resolver: resolver, logger: loggerOrDiscard(logger)}
}

// ListServices implements GET /services: only the services of the token scope
// are returned.
func (d *Catalog) ListServices(ctx context.Context, rng kernel.TimeRange, appID *int64) (queryapp.ServiceListResponse, error) {
	allowed, all, err := scopeOf(ctx, d.resolver)
	if err != nil {
		return queryapp.ServiceListResponse{}, err
	}
	resp, err := d.base.ListServices(ctx, rng, appID)
	if err != nil || all {
		return resp, err
	}
	items := make([]queryapp.ServiceSummaryDTO, 0, len(resp.Items))
	for _, item := range resp.Items {
		if inSet(allowed, item.Name) {
			items = append(items, item)
		}
	}
	resp.Items = items
	return resp, nil
}

// ListInstances implements GET /services/{name}/instances. A service outside the
// scope is answered as 404 NOT_FOUND.
func (d *Catalog) ListInstances(ctx context.Context, serviceName string) (queryapp.InstanceListResponse, error) {
	allowed, all, err := scopeOf(ctx, d.resolver)
	if err != nil {
		return queryapp.InstanceListResponse{}, err
	}
	name := strings.TrimSpace(serviceName)
	if !all && name != "" && !inSet(allowed, name) {
		return queryapp.InstanceListResponse{}, errNotFound("service", name)
	}
	return d.base.ListInstances(ctx, name)
}

// StatsOverview implements GET /stats/overview restricted to the token scope:
//
//   - an explicit service must be in scope;
//   - without a service the series of the in-scope services are summed by hour
//     (usage_hourly rows are additive), up to MaxStatsScopeServices; a larger
//     scope must name a service.
func (d *Catalog) StatsOverview(ctx context.Context, rng kernel.TimeRange, service, step string) (queryapp.StatsOverviewResponse, error) {
	allowed, all, err := scopeOf(ctx, d.resolver)
	if err != nil {
		return queryapp.StatsOverviewResponse{}, err
	}
	if all {
		return d.base.StatsOverview(ctx, rng, service, step)
	}
	if service != "" {
		if !inSet(allowed, service) {
			return queryapp.StatsOverviewResponse{}, &ForbiddenServiceError{Requested: service, Services: available(allowed)}
		}
		return d.base.StatsOverview(ctx, rng, service, step)
	}
	names := sortedNames(allowed)
	switch len(names) {
	case 0:
		// No service in scope: an impossible service name yields the empty
		// series with the page's window/warnings/idle semantics. The sentinel is
		// internal, so it is never echoed back as the response's service.
		resp, err := d.base.StatsOverview(ctx, rng, emptyScopeService, step)
		if err == nil {
			resp.Service = nil
		}
		return resp, err
	case 1:
		return d.base.StatsOverview(ctx, rng, names[0], step)
	}
	if len(names) > MaxStatsScopeServices {
		return queryapp.StatsOverviewResponse{}, &ServiceRequiredError{Services: names}
	}
	var merged *queryapp.StatsOverviewResponse
	points := make(map[int64]queryapp.StatsPointDTO)
	for _, name := range names {
		resp, err := d.base.StatsOverview(ctx, rng, name, step)
		if err != nil {
			return queryapp.StatsOverviewResponse{}, err
		}
		if merged == nil {
			merged = &resp
			continue
		}
		for _, w := range resp.Warnings {
			merged.Warnings = appendWarningCode(merged.Warnings, w)
		}
		for _, p := range resp.Series {
			agg := points[p.TsUS]
			agg.TsUS = p.TsUS
			agg.LogCount += p.LogCount
			agg.Bytes += p.Bytes
			agg.WarnCount += p.WarnCount
			agg.ErrorCount += p.ErrorCount
			points[p.TsUS] = agg
		}
	}
	// The first response already contributed its points through its own series;
	// fold them in as well when building the merged series.
	for _, p := range merged.Series {
		agg := points[p.TsUS]
		agg.TsUS = p.TsUS
		agg.LogCount += p.LogCount
		agg.Bytes += p.Bytes
		agg.WarnCount += p.WarnCount
		agg.ErrorCount += p.ErrorCount
		points[p.TsUS] = agg
	}
	series := make([]queryapp.StatsPointDTO, 0, len(points))
	for _, p := range points {
		series = append(series, p)
	}
	sort.Slice(series, func(i, j int) bool { return series[i].TsUS < series[j].TsUS })
	merged.Series = series
	// A merged series cannot name one service: the field means "all services".
	merged.Service = nil
	return *merged, nil
}
