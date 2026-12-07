// Package application holds the Catalog use cases: the service/instance registry
// that Ingestion calls through ingestion/domain.ServiceObserver, the hourly
// usage aggregator behind ingestion/domain.UsageSink and the read-side queries
// served by the Query context.
package application

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	catalog "github.com/wyeye/goLogs/server/internal/catalog/domain"
	ingestiondomain "github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Registry defaults (docs/domain-model.md §2 Service: ObserveService is
// idempotent and cheap).
const (
	// DefaultThrottle is how long a sighting of the same
	// (app, service, instance) triple is suppressed, unless one of its
	// descriptive attributes changed.
	DefaultThrottle = 60 * time.Second
	// DefaultMaxEntries bounds the throttle/LRU cache (50k instances ≈ a few
	// MiB), so instance-name churn cannot grow memory without bound.
	DefaultMaxEntries = 50_000
	// DefaultMaxServicesPerApp is the number of distinct service names one
	// application may register (ingest.max_services_per_app).
	DefaultMaxServicesPerApp = 500
	// DefaultMaxCachedServices bounds the (app, service) -> id cache. With the
	// per-application limit above it is only a safety net for many applications.
	DefaultMaxCachedServices = 50_000
)

// RegistryConfig configures a Registry.
type RegistryConfig struct {
	// Throttle is the per-(app, service, instance) write interval
	// (default DefaultThrottle).
	Throttle time.Duration
	// MaxEntries is the LRU capacity of the throttle cache (default
	// DefaultMaxEntries).
	MaxEntries int
	// MaxServicesPerApp is the number of distinct service names one application
	// may register (default DefaultMaxServicesPerApp). A new name beyond it is
	// refused with ingestiondomain.ErrServiceLimitReached.
	MaxServicesPerApp int
	// MaxCachedServices is the capacity of the (app, service) -> id cache
	// (default DefaultMaxCachedServices).
	MaxCachedServices int
	// Clock is the time source (default kernel.SystemClock).
	Clock kernel.Clock
	// Logger receives throttled internal errors; optional.
	Logger *slog.Logger
}

func (c RegistryConfig) withDefaults() RegistryConfig {
	if c.Throttle <= 0 {
		c.Throttle = DefaultThrottle
	}
	if c.MaxEntries <= 0 {
		c.MaxEntries = DefaultMaxEntries
	}
	if c.MaxServicesPerApp <= 0 {
		c.MaxServicesPerApp = DefaultMaxServicesPerApp
	}
	if c.MaxCachedServices <= 0 {
		c.MaxCachedServices = DefaultMaxCachedServices
	}
	if c.Clock == nil {
		c.Clock = kernel.SystemClock{}
	}
	return c
}

// serviceKey identifies a service row.
type serviceKey struct {
	appID int64
	name  string
}

// obsKey identifies an instance sighting.
type obsKey struct {
	appID    int64
	service  string
	instance string
}

// obsEntry is one throttled instance sighting.
type obsEntry struct {
	key         obsKey
	attrs       catalog.Attributes
	lastWriteUS int64
	elem        *list.Element
}

// serviceCacheEntry caches (app, service) -> id.
type serviceCacheEntry struct {
	id          int64
	lastTouchUS int64
}

// Registry observes services and instances on the ingestion path. It throttles
// writes per instance and caches service ids; it satisfies
// ingestion/domain.ServiceObserver.
type Registry struct {
	repo       catalog.ServiceRepository
	cfg        RegistryConfig
	throttleUS int64

	mu   sync.Mutex
	seen map[obsKey]*obsEntry
	lru  *list.List // front = most recently seen; values are *obsEntry
	ids  map[serviceKey]*serviceCacheEntry
	// known records the service names that were registered (or accepted) per
	// application, so the per-app cardinality limit can be enforced without a
	// database round trip (R1-004).
	known  map[serviceKey]struct{}
	perApp map[int64]int
}

var _ ingestiondomain.ServiceObserver = (*Registry)(nil)

// NewRegistry returns a Registry writing through repo.
func NewRegistry(cfg RegistryConfig, repo catalog.ServiceRepository) (*Registry, error) {
	if repo == nil {
		return nil, errors.New("catalog: nil ServiceRepository")
	}
	cfg = cfg.withDefaults()
	return &Registry{
		repo:       repo,
		cfg:        cfg,
		throttleUS: cfg.Throttle.Microseconds(),
		seen:       make(map[obsKey]*obsEntry),
		lru:        list.New(),
		ids:        make(map[serviceKey]*serviceCacheEntry),
		known:      make(map[serviceKey]struct{}),
		perApp:     make(map[int64]int),
	}, nil
}

// Observe records a service/instance sighting (ingestion/domain.ServiceObserver).
// It never panics and returns nil when the sighting was throttled; errors are
// returned for the caller to log, they must not fail ingestion.
func (r *Registry) Observe(ctx context.Context, appID int64, res ingestiondomain.Resource, seenUS int64) error {
	service := catalog.NormalizeName(res.Service, catalog.MaxServiceNameLen)
	if err := catalog.ValidateServiceName(service); err != nil {
		return err
	}
	instance := catalog.NormalizeName(res.Instance, catalog.MaxInstanceNameLen)
	attrs := catalog.Attributes{
		Version: catalog.NormalizeAttribute(res.Version, catalog.MaxVersionLen),
		Env:     catalog.NormalizeAttribute(res.Env, catalog.MaxEnvLen),
		Host:    catalog.NormalizeAttribute(res.Host, catalog.MaxHostLen),
		Lang:    catalog.NormalizeAttribute(res.Lang, catalog.MaxLangLen),
		SDK:     catalog.NormalizeAttribute(res.SDK, catalog.MaxSDKLen),
	}
	nowUS := r.cfg.Clock.Now().UnixMicro()
	if seenUS <= 0 {
		seenUS = nowUS
	}
	key := obsKey{appID: appID, service: service, instance: instance}
	if !r.claim(key, attrs, nowUS) {
		return nil
	}
	serviceID, err := r.ResolveServiceID(ctx, appID, service, seenUS)
	if err != nil {
		r.backoff(key)
		return err
	}
	inst := catalog.Instance{
		ServiceID:   serviceID,
		Instance:    instance,
		Version:     attrs.Version,
		Env:         attrs.Env,
		Host:        attrs.Host,
		Lang:        attrs.Lang,
		SDK:         attrs.SDK,
		FirstSeenUS: seenUS,
		LastSeenUS:  seenUS,
	}
	if _, err := r.repo.UpsertInstance(ctx, inst); err != nil {
		r.backoff(key)
		return fmt.Errorf("catalog: observe instance %q of service %q: %w", instance, service, err)
	}
	return nil
}

// claim reports whether this sighting should be written. It records the attempt
// optimistically so concurrent duplicate sightings are throttled too.
func (r *Registry) claim(key obsKey, attrs catalog.Attributes, nowUS int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e, ok := r.seen[key]; ok {
		if e.attrs == attrs && nowUS-e.lastWriteUS < r.throttleUS {
			r.lru.MoveToFront(e.elem)
			return false
		}
		e.attrs = attrs
		e.lastWriteUS = nowUS
		r.lru.MoveToFront(e.elem)
		return true
	}
	e := &obsEntry{key: key, attrs: attrs, lastWriteUS: nowUS}
	e.elem = r.lru.PushFront(e)
	r.seen[key] = e
	for r.lru.Len() > r.cfg.MaxEntries {
		back := r.lru.Back()
		if back == nil {
			break
		}
		victim := back.Value.(*obsEntry)
		r.lru.Remove(back)
		delete(r.seen, victim.key)
	}
	return true
}

// backoff keeps the sighting throttled after a failed write so an unavailable
// database is retried at most once per Throttle per instance.
func (r *Registry) backoff(key obsKey) {
	r.mu.Lock()
	if e, ok := r.seen[key]; ok {
		e.lastWriteUS = r.cfg.Clock.Now().UnixMicro()
	}
	r.mu.Unlock()
}

// ResolveServiceID returns the id of (appID, service), inserting the service row
// when it is unknown and touching its last_seen_us (throttled by Throttle). It
// is also used by the UsageAggregator to resolve ids for usage rows.
func (r *Registry) ResolveServiceID(ctx context.Context, appID int64, service string, seenUS int64) (int64, error) {
	if err := catalog.ValidateServiceName(service); err != nil {
		return 0, err
	}
	key := serviceKey{appID: appID, name: service}
	nowUS := r.cfg.Clock.Now().UnixMicro()
	if seenUS <= 0 {
		seenUS = nowUS
	}
	r.mu.Lock()
	if e, ok := r.ids[key]; ok && nowUS-e.lastTouchUS < r.throttleUS {
		id := e.id
		r.mu.Unlock()
		return id, nil
	}
	// Enforce the per-application cardinality limit before touching the
	// database, so a client that emits random service names cannot grow the
	// catalog (usage rows, service cache, metadata DB) without bound.
	//
	// The count is copied while the lock is held: reading r.perApp after
	// unlocking races with the map writes of concurrent ResolveServiceID calls
	// and the Go runtime turns that into "concurrent map read and map write",
	// a fatal error that kills the process (N-01).
	count := 0
	if _, ok := r.known[key]; !ok {
		count = r.perApp[appID]
		if count >= r.cfg.MaxServicesPerApp {
			r.mu.Unlock()
			return 0, fmt.Errorf("%w: application %d already has %d service names (ingest.max_services_per_app), %q is refused",
				ingestiondomain.ErrServiceLimitReached, appID, count, service)
		}
	}
	r.mu.Unlock()

	id, err := r.repo.UpsertService(ctx, appID, service, seenUS)
	if err != nil {
		return 0, fmt.Errorf("catalog: upsert service %q (app %d): %w", service, appID, err)
	}
	r.mu.Lock()
	if _, ok := r.known[key]; !ok && r.perAppsLocked(appID) < r.cfg.MaxServicesPerApp {
		r.known[key] = struct{}{}
		r.perApp[appID]++
	}
	r.ids[key] = &serviceCacheEntry{id: id, lastTouchUS: nowUS}
	r.evictIDsLocked()
	r.mu.Unlock()
	return id, nil
}

// perAppsLocked returns the number of registered service names of an app.
// Caller holds r.mu.
func (r *Registry) perAppsLocked(appID int64) int { return r.perApp[appID] }

// evictIDsLocked keeps the id cache bounded: entries whose throttle window
// expired are dropped first, then the least recently touched ones. Caller holds
// r.mu.
func (r *Registry) evictIDsLocked() {
	if len(r.ids) <= r.cfg.MaxCachedServices {
		return
	}
	nowUS := r.cfg.Clock.Now().UnixMicro()
	for k, e := range r.ids {
		if len(r.ids) <= r.cfg.MaxCachedServices {
			return
		}
		if nowUS-e.lastTouchUS >= r.throttleUS {
			delete(r.ids, k)
		}
	}
	for k := range r.ids {
		if len(r.ids) <= r.cfg.MaxCachedServices {
			return
		}
		delete(r.ids, k)
	}
}

// ServicesPerApp reports how many service names are registered for an
// application in memory (observability/tests).
func (r *Registry) ServicesPerApp(appID int64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.perApp[appID]
}

// CachedServices reports how many (app, service) ids are cached
// (observability/tests).
func (r *Registry) CachedServices() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.ids)
}

// ServiceID is ResolveServiceID with "now" as the sighting time.
func (r *Registry) ServiceID(ctx context.Context, appID int64, service string) (int64, error) {
	return r.ResolveServiceID(ctx, appID, service, 0)
}

// KnownServiceID returns the cached service id without touching the database.
func (r *Registry) KnownServiceID(appID int64, service string) (int64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.ids[serviceKey{appID: appID, name: service}]
	if !ok {
		return 0, false
	}
	return e.id, true
}

// CachedInstances reports how many instances are currently tracked by the
// throttle cache (observability/tests).
func (r *Registry) CachedInstances() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lru.Len()
}
