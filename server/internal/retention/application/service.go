// Package application holds the Retention use cases: policy administration,
// the cached hot-level provider consumed by the HotIndexer, the expiry Janitor
// (manifest + S3 + compacted grace) and the day-table planner.
package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// DefaultPolicyCacheTTL is how long the resolved policy set is cached.
const DefaultPolicyCacheTTL = 10 * time.Second

// PolicyResolver resolves the policy that applies to (appID, service). *Service
// implements it.
type PolicyResolver interface {
	Resolve(ctx context.Context, appID int64, service string) (domain.RetentionPolicy, error)
}

// ServiceConfig configures the policy service.
type ServiceConfig struct {
	// CacheTTL is the resolved-policy cache TTL (default
	// DefaultPolicyCacheTTL). Negative disables caching.
	CacheTTL time.Duration
	// Clock is the time source (default kernel.SystemClock).
	Clock kernel.Clock
	// Logger is optional.
	Logger *slog.Logger
}

// Service administers retention policies (GET/PUT /retention-policies) and
// resolves them for the rest of the system.
type Service struct {
	repo domain.RetentionPolicyRepository
	cfg  ServiceConfig
	ttl  time.Duration

	mu       sync.Mutex
	cached   []domain.RetentionPolicy
	cachedAt time.Time
	cacheOK  bool
}

// NewService returns a policy service backed by repo.
func NewService(cfg ServiceConfig, repo domain.RetentionPolicyRepository) (*Service, error) {
	if repo == nil {
		return nil, errors.New("retention: nil RetentionPolicyRepository")
	}
	if cfg.Clock == nil {
		cfg.Clock = kernel.SystemClock{}
	}
	ttl := cfg.CacheTTL
	if ttl == 0 {
		// 0 means "use the default" (docs: ServiceConfig.CacheTTL); a negative
		// value disables caching. Without this both production call sites, which
		// pass 0, would query the database on every Resolve (HI-10a).
		ttl = DefaultPolicyCacheTTL
	}
	return &Service{repo: repo, cfg: cfg, ttl: ttl}, nil
}

var _ PolicyResolver = (*Service)(nil)

// List returns every configured policy (repository order: app_id, service).
func (s *Service) List(ctx context.Context) ([]domain.RetentionPolicy, error) {
	ps, err := s.repo.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("retention: list policies: %w", err)
	}
	domain.Sort(ps)
	return ps, nil
}

// Upsert validates and stores one policy. It returns that policy's invariants as
// a *domain.ValidationError (errors.Is ErrInvalidPolicy) when it is invalid.
func (s *Service) Upsert(ctx context.Context, p domain.RetentionPolicy) (domain.RetentionPolicy, error) {
	p.Service = normalizeService(p.Service)
	if err := p.Validate(); err != nil {
		return domain.RetentionPolicy{}, err
	}
	saved, err := s.repo.Upsert(ctx, p)
	if err != nil {
		return domain.RetentionPolicy{}, fmt.Errorf("retention: upsert policy: %w", err)
	}
	s.invalidate()
	return saved, nil
}

// Replace validates and atomically replaces the whole policy set (the semantics
// of PUT /retention-policies). Existing scopes keep their id and created_us.
func (s *Service) Replace(ctx context.Context, ps []domain.RetentionPolicy) ([]domain.RetentionPolicy, error) {
	normalized := make([]domain.RetentionPolicy, len(ps))
	for i, p := range ps {
		p.Service = normalizeService(p.Service)
		normalized[i] = p
	}
	if err := domain.ValidatePolicies(normalized); err != nil {
		return nil, err
	}
	saved, err := s.repo.Replace(ctx, normalized)
	if err != nil {
		return nil, fmt.Errorf("retention: replace policies: %w", err)
	}
	s.invalidate()
	domain.Sort(saved)
	if s.cfg.Logger != nil {
		s.cfg.Logger.InfoContext(ctx, "audit: retention policies replaced",
			"policy_count", len(saved), "policies", policyAuditEntries(saved))
	}
	return saved, nil
}

// policyAuditEntries renders the replaced policy set for the structured audit
// log (no credentials are involved; scopes and retention bounds only).
func policyAuditEntries(ps []domain.RetentionPolicy) []map[string]any {
	out := make([]map[string]any, 0, len(ps))
	for _, p := range ps {
		out = append(out, map[string]any{
			"id":            p.ID,
			"app_id":        p.AppID,
			"service":       p.Service,
			"hot_days":      p.HotDays,
			"cold_days":     p.ColdDays,
			"hot_min_level": p.HotMinLevel.String(),
		})
	}
	return out
}

// Resolve returns the policy applying to (appID, service), or the built-in
// defaults when nothing is configured. The policy set is cached for CacheTTL so
// the HotIndexer path never hits the database per record.
func (s *Service) Resolve(ctx context.Context, appID int64, service string) (domain.RetentionPolicy, error) {
	ps, err := s.policies(ctx)
	if err != nil {
		return domain.DefaultPolicy(), err
	}
	return domain.Resolve(ps, appID, service), nil
}

// ResolveHotDays returns the hot retention days of (appID, service).
func (s *Service) ResolveHotDays(ctx context.Context, appID int64, service string) (int, error) {
	p, err := s.Resolve(ctx, appID, service)
	if err != nil {
		return domain.DefaultHotDays, err
	}
	return p.HotDays, nil
}

// Invalidate drops the cached policy set (called after a write).
func (s *Service) Invalidate() { s.invalidate() }

func (s *Service) invalidate() {
	s.mu.Lock()
	s.cacheOK = false
	s.cached = nil
	s.mu.Unlock()
}

// policies returns the cached policy set, loading it on a miss.
func (s *Service) policies(ctx context.Context) ([]domain.RetentionPolicy, error) {
	now := s.cfg.Clock.Now()
	s.mu.Lock()
	if s.cacheOK && now.Sub(s.cachedAt) < s.ttl {
		out := s.cached
		s.mu.Unlock()
		return out, nil
	}
	s.mu.Unlock()

	ps, err := s.repo.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("retention: list policies: %w", err)
	}
	s.mu.Lock()
	s.cached = ps
	s.cachedAt = now
	s.cacheOK = true
	s.mu.Unlock()
	return ps, nil
}

// normalizeService trims the scope service name; it does not truncate silently
// because an over-long name must be rejected, not changed behind the user's back.
func normalizeService(service string) string {
	return strings.TrimSpace(service)
}
