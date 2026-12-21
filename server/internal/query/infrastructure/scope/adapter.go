// Package scope adapts the access and catalog repositories to the
// application/scope ServiceScope port: it expands the application names of an
// MCP token into service names and caches the result for a short TTL.
package scope

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	accessdomain "github.com/wyeye/goLogs/server/internal/access/domain"
	catalogdomain "github.com/wyeye/goLogs/server/internal/catalog/domain"
	appscope "github.com/wyeye/goLogs/server/internal/query/application/scope"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// DefaultCacheTTL is how long one resolved scope is reused (docs/mcp.md §4).
const DefaultCacheTTL = 30 * time.Second

// Applications is the Access read side the adapter needs (app name -> app).
type Applications interface {
	// GetByName returns an application or accessdomain.ErrNotFound.
	GetByName(ctx context.Context, name string) (accessdomain.Application, error)
}

// Services is the Catalog service read side the adapter needs.
type Services interface {
	// ListServices returns the services of one application (nil = all),
	// ordered by (name, app_id).
	ListServices(ctx context.Context, appID *int64) ([]catalogdomain.Service, error)
}

// Config configures the adapter.
type Config struct {
	// Applications is required.
	Applications Applications
	// Services is required.
	Services Services
	// CacheTTL is the scope cache lifetime (0 means DefaultCacheTTL).
	CacheTTL time.Duration
	// Clock is the time source of the cache (nil means kernel.SystemClock).
	Clock kernel.Clock
	// Logger is the structured logger (nil means a discarding logger).
	Logger *slog.Logger
}

// Adapter implements appscope.ServiceScope.
type Adapter struct {
	apps   Applications
	svcs   Services
	ttl    time.Duration
	clock  kernel.Clock
	logger *slog.Logger

	mu    sync.Mutex
	cache map[string]entry
	// ambiguous remembers the service names already reported as belonging to
	// several applications, so the warning is logged once per process.
	ambiguous map[string]struct{}
}

// entry is one cached scope.
type entry struct {
	allowed map[string]struct{}
	all     bool
	expires time.Time
}

// New validates the dependencies and returns the adapter.
func New(cfg Config) (*Adapter, error) {
	if cfg.Applications == nil {
		return nil, errors.New("query/mcp: nil Applications")
	}
	if cfg.Services == nil {
		return nil, errors.New("query/mcp: nil Services")
	}
	if cfg.CacheTTL < 0 {
		return nil, fmt.Errorf("query/mcp: CacheTTL must be >= 0, got %s", cfg.CacheTTL)
	}
	if cfg.CacheTTL == 0 {
		cfg.CacheTTL = DefaultCacheTTL
	}
	if cfg.Clock == nil {
		cfg.Clock = kernel.SystemClock{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return &Adapter{
		apps:      cfg.Applications,
		svcs:      cfg.Services,
		ttl:       cfg.CacheTTL,
		clock:     cfg.Clock,
		logger:    cfg.Logger,
		cache:     make(map[string]entry),
		ambiguous: make(map[string]struct{}),
	}, nil
}

// AllowedServices implements appscope.ServiceScope.
func (a *Adapter) AllowedServices(ctx context.Context, p appscope.Principal) (map[string]struct{}, bool, error) {
	if p.All() {
		return nil, true, nil
	}
	key := cacheKey(p)
	now := a.clock.Now()
	a.mu.Lock()
	if e, ok := a.cache[key]; ok && now.Before(e.expires) {
		allowed := e.allowed
		all := e.all
		a.mu.Unlock()
		return cloneSet(allowed), all, nil
	}
	a.mu.Unlock()

	allowed, err := a.resolve(ctx, p)
	if err != nil {
		return nil, false, err
	}
	a.mu.Lock()
	a.cache[key] = entry{allowed: cloneSet(allowed), expires: now.Add(a.ttl)}
	a.mu.Unlock()
	return allowed, false, nil
}

// resolve expands the applications and merges the explicit services. A service
// name that belongs to more than one application is ambiguous: rather than
// silently widening the scope to the union, resolution fails closed with an
// explicit error so the token cannot read another application's service.
func (a *Adapter) resolve(ctx context.Context, p appscope.Principal) (map[string]struct{}, error) {
	allowed := make(map[string]struct{})
	var allServices []catalogdomain.Service
	if hasNonEmpty(p.Apps) {
		var err error
		allServices, err = a.svcs.ListServices(ctx, nil)
		if err != nil {
			return nil, fmt.Errorf("query/mcp: list all services: %w", err)
		}
	}
	owners := make(map[string]map[int64]struct{})
	for _, svc := range allServices {
		if owners[svc.Name] == nil {
			owners[svc.Name] = make(map[int64]struct{}, 1)
		}
		owners[svc.Name][svc.AppID] = struct{}{}
	}
	for _, rawApp := range p.Apps {
		name := strings.TrimSpace(rawApp)
		if name == "" {
			continue
		}
		app, err := a.apps.GetByName(ctx, name)
		if err != nil {
			if errors.Is(err, accessdomain.ErrNotFound) {
				// Fail closed: an unknown/renamed application contributes no
				// service. The token keeps whatever the other entries resolve to.
				a.logger.WarnContext(ctx, "query mcp scope: unknown application, ignoring it",
					"token", p.Name, "application", name)
				continue
			}
			return nil, fmt.Errorf("query/mcp: resolve application %q: %w", name, err)
		}
		for _, svc := range allServices {
			if svc.AppID != app.ID {
				continue
			}
			if len(owners[svc.Name]) > 1 {
				a.warnAmbiguous(ctx, svc.Name)
				return nil, fmt.Errorf("query/mcp: service %q is ambiguous across applications %s (requested application %q); rename the service or configure an explicit services scope",
					svc.Name, formatAppIDs(owners[svc.Name]), name)
			}
			allowed[svc.Name] = struct{}{}
		}
	}
	for _, raw := range p.Services {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		allowed[name] = struct{}{}
	}
	return allowed, nil
}

// hasNonEmpty reports whether list has at least one non-blank entry.
func hasNonEmpty(list []string) bool {
	for _, v := range list {
		if strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

// formatAppIDs renders the owning application ids in deterministic order.
func formatAppIDs(ids map[int64]struct{}) string {
	out := make([]int64, 0, len(ids))
	for id := range ids {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	parts := make([]string, len(out))
	for i, id := range out {
		parts[i] = fmt.Sprintf("%d", id)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

// warnAmbiguous logs the cross-application service ambiguity once per process.
// It never blocks a request: the same name is simply readable through both
// applications when either is in scope (docs/mcp.md §6).
func (a *Adapter) warnAmbiguous(ctx context.Context, service string) {
	a.mu.Lock()
	_, seen := a.ambiguous[service]
	if !seen {
		a.ambiguous[service] = struct{}{}
	}
	a.mu.Unlock()
	if seen {
		return
	}
	a.logger.WarnContext(ctx, "query mcp scope: service name exists under several applications; the scope is the union",
		"service", service)
}

// WarnAmbiguous scans the whole service table once and logs the names that exist
// under several applications. It is called at startup (docs/mcp.md §6); the
// result never affects authorization.
func (a *Adapter) WarnAmbiguous(ctx context.Context) error {
	services, err := a.svcs.ListServices(ctx, nil)
	if err != nil {
		return fmt.Errorf("query/mcp: list all services: %w", err)
	}
	owners := make(map[string]map[int64]struct{})
	for _, svc := range services {
		if owners[svc.Name] == nil {
			owners[svc.Name] = make(map[int64]struct{})
		}
		owners[svc.Name][svc.AppID] = struct{}{}
	}
	names := make([]string, 0, len(owners))
	for name, apps := range owners {
		if len(apps) > 1 {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		a.warnAmbiguous(ctx, name)
	}
	return nil
}

// cacheKey identifies one principal's scope.
func cacheKey(p appscope.Principal) string {
	apps := append([]string(nil), p.Apps...)
	services := append([]string(nil), p.Services...)
	sort.Strings(apps)
	sort.Strings(services)
	return p.Name + "|" + strings.Join(apps, ",") + "|" + strings.Join(services, ",")
}

// cloneSet copies a service set so a caller cannot mutate the cache.
func cloneSet(in map[string]struct{}) map[string]struct{} {
	if in == nil {
		return nil
	}
	out := make(map[string]struct{}, len(in))
	for k := range in {
		out[k] = struct{}{}
	}
	return out
}
