package application

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// DefaultHotLevelTTL is how long one resolved hot minimum level is cached
// (docs/decisions.md D-11 / T11: "cached 30s").
const DefaultHotLevelTTL = 30 * time.Second

// hotLevelRetryTTL is how long a failed resolution is cached. It is much
// shorter than the normal TTL: the provider keeps serving the last known good
// level and retries the policy repository soon instead of pinning the fallback
// for the full TTL.
const hotLevelRetryTTL = 2 * time.Second

// HotLevelConfig configures a HotLevelProvider.
type HotLevelConfig struct {
	// TTL is the per-scope cache TTL (default DefaultHotLevelTTL).
	TTL time.Duration
	// Clock is the time source (default kernel.SystemClock).
	Clock kernel.Clock
	// Logger is optional.
	Logger *slog.Logger
}

// HotLevelProvider resolves the effective hot_min_level of a service and caches
// it. It never returns an error: on a resolution failure it logs and falls back
// to the last known value (or the built-in default WARN), so the HotIndexer keeps
// running with a safe level.
type HotLevelProvider struct {
	resolver PolicyResolver
	cfg      HotLevelConfig

	mu    sync.Mutex
	cache map[string]hotLevelEntry
}

type hotLevelEntry struct {
	level    kernel.Level
	expireAt time.Time
}

// NewHotLevelProvider returns a provider resolving through resolver.
func NewHotLevelProvider(cfg HotLevelConfig, resolver PolicyResolver) (*HotLevelProvider, error) {
	if resolver == nil {
		return nil, errors.New("retention: nil PolicyResolver")
	}
	if cfg.Clock == nil {
		cfg.Clock = kernel.SystemClock{}
	}
	if cfg.TTL == 0 {
		cfg.TTL = DefaultHotLevelTTL
	}
	return &HotLevelProvider{resolver: resolver, cfg: cfg, cache: make(map[string]hotLevelEntry)}, nil
}

func hotLevelKey(appID int64, service string) string {
	return service + "\x00" + strconv.FormatInt(appID, 10)
}

// HotMinLevel returns the effective hot_min_level of (appID, service).
//
// On a resolver error it serves the last known good level of the scope (logged
// as a warning) and only falls back to domain.DefaultHotMinLevel when no good
// level is known. The error result is cached for hotLevelRetryTTL, not the full
// TTL, so a transient policy-store failure recovers quickly.
func (h *HotLevelProvider) HotMinLevel(ctx context.Context, appID int64, service string) kernel.Level {
	key := hotLevelKey(appID, service)
	now := h.cfg.Clock.Now()
	h.mu.Lock()
	entry, known := h.cache[key]
	if known && now.Before(entry.expireAt) {
		h.mu.Unlock()
		return entry.level
	}
	h.mu.Unlock()

	p, err := h.resolver.Resolve(ctx, appID, service)
	level := p.HotMinLevel
	ttl := h.cfg.TTL
	switch {
	case err != nil:
		if h.cfg.Logger != nil {
			h.cfg.Logger.Warn("retention: resolve hot_min_level", "service", service, "app", appID, "err", err)
		}
		ttl = min(ttl, hotLevelRetryTTL)
		if !known {
			level = domain.DefaultHotMinLevel // no good level to keep serving
		} else {
			level = entry.level
		}
	case !level.Valid():
		if known {
			level = entry.level
		} else {
			level = domain.DefaultHotMinLevel
		}
	}
	h.mu.Lock()
	h.cache[key] = hotLevelEntry{level: level, expireAt: now.Add(ttl)}
	h.mu.Unlock()
	return level
}

// Invalidate drops every cached level (called after a policy change).
func (h *HotLevelProvider) Invalidate() {
	h.mu.Lock()
	h.cache = make(map[string]hotLevelEntry)
	h.mu.Unlock()
}

// ServiceHotLevel adapts HotLevelProvider to the narrower, service-only
// interface the HotIndexer consumes (T11: HotMinLevel(ctx, service)).
type ServiceHotLevel struct {
	p *HotLevelProvider
}

// ForService returns the service-only adapter of the provider.
func (h *HotLevelProvider) ForService() *ServiceHotLevel { return &ServiceHotLevel{p: h} }

// HotMinLevel returns the hot minimum level of service across all applications
// (app 0, i.e. the global/service scope resolution).
func (s *ServiceHotLevel) HotMinLevel(ctx context.Context, service string) kernel.Level {
	return s.p.HotMinLevel(ctx, 0, service)
}
