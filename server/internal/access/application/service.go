package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Invalidator drops cached authentication / sampling data of one application. It
// is implemented by Authenticator and RuleSource and called by the admin
// mutations of Service, so a change made through the console is visible to
// ingestion on the same node immediately. Other nodes converge within the cache
// TTL (30s for keys, 10s for rules).
type Invalidator interface {
	// Invalidate drops everything cached for appID.
	Invalidate(appID int64)
}

// ServiceConfig configures a Service.
type ServiceConfig struct {
	// Applications is the application/key repository (required).
	Applications domain.ApplicationRepository
	// Rules is the sampling rule repository (required).
	Rules domain.SamplingRuleRepository
	// Clock is the time source (default kernel.SystemClock).
	Clock kernel.Clock
	// IDs allocates application, key and rule ids (required).
	IDs kernel.IDGenerator
	// Invalidators are cache hooks called after every mutation.
	Invalidators []Invalidator
	// Logger receives the audit line of every successful mutation
	// (default slog.Default()). Audit lines start with "access audit" and never
	// contain key material beyond the display prefix.
	Logger *slog.Logger
}

// Service implements the Access administrative use cases. It is safe for
// concurrent use as long as its repositories are.
type Service struct {
	apps         domain.ApplicationRepository
	rules        domain.SamplingRuleRepository
	clock        kernel.Clock
	ids          kernel.IDGenerator
	invalidators []Invalidator
	logger       *slog.Logger
}

// NewService validates the configuration and builds a Service.
func NewService(cfg ServiceConfig) (*Service, error) {
	if cfg.Applications == nil {
		return nil, errors.New("access/application: nil application repository")
	}
	if cfg.Rules == nil {
		return nil, errors.New("access/application: nil sampling rule repository")
	}
	if cfg.IDs == nil {
		return nil, errors.New("access/application: nil id generator")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = kernel.SystemClock{}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		apps:         cfg.Applications,
		rules:        cfg.Rules,
		clock:        clock,
		ids:          cfg.IDs,
		invalidators: cfg.Invalidators,
		logger:       logger,
	}, nil
}

// nowUS returns the current time in UTC microseconds.
func (s *Service) nowUS() int64 { return s.clock.Now().UnixMicro() }

// nextID allocates a snowflake id. It returns an error wrapping ErrUnavailable
// when the generator cannot allocate (e.g. the snowflake node-id lease was lost
// and the generator was revoked): a revoked generator returns the zero id,
// which the domain would reject as an invalid input and the API would report as
// 400 INVALID_PARAM, while the real condition is an unavailable backend (503).
func (s *Service) nextID() (int64, error) {
	now := s.clock.Now()
	if gen, ok := s.ids.(kernel.RevocableIDGenerator); ok {
		id, err := gen.NextID(now)
		if err != nil {
			return 0, fmt.Errorf("%w: allocate id: %w", ErrUnavailable, err)
		}
		if id <= 0 {
			return 0, fmt.Errorf("%w: allocate id: generator returned the zero id", ErrUnavailable)
		}
		return int64(id), nil
	}
	id := s.ids.Next(now)
	if id <= 0 {
		return 0, fmt.Errorf("%w: allocate id: generator returned the zero id", ErrUnavailable)
	}
	return int64(id), nil
}

// audit writes one structured audit line for a successful admin mutation. It is
// the "who did what" trail of docs/architecture.md §8: ids and names only, never
// key material (the plaintext of a key must not leak into logs, and the hash is
// a credential-equivalent secret).
func (s *Service) audit(ctx context.Context, appID int64, op string, attrs ...slog.Attr) {
	if ctx == nil {
		ctx = context.Background()
	}
	all := make([]slog.Attr, 0, len(attrs)+3)
	all = append(all, slog.String("op", op), slog.Int64("app_id", appID))
	all = append(all, attrs...)
	s.logger.LogAttrs(ctx, slog.LevelInfo, "access audit: "+op, all...)
}

// invalidate notifies every registered cache of a mutation of appID.
func (s *Service) invalidate(appID int64) {
	for _, inv := range s.invalidators {
		if inv != nil {
			inv.Invalidate(appID)
		}
	}
}

// Quota is a quota change (nil means unlimited).
type Quota struct {
	// DailyBytes is the daily write budget in bytes.
	DailyBytes *int64
	// RateBps is the ingest rate limit in bytes per second.
	RateBps *int64
}

// RegisterApplicationInput is the input of RegisterApplication.
type RegisterApplicationInput struct {
	// Name is the unique application name (1..64 chars of [A-Za-z0-9._-]).
	Name string
	// Description is optional free text (max 255 characters).
	Description string
	// Status defaults to StatusActive when zero.
	Status domain.Status
	// DailyBytes and RateBps are the write quotas (nil means unlimited).
	DailyBytes *int64
	RateBps    *int64
}

// RegisterApplication creates an Active application with a freshly allocated id.
func (s *Service) RegisterApplication(ctx context.Context, in RegisterApplicationInput) (domain.Application, error) {
	id, err := s.nextID()
	if err != nil {
		return domain.Application{}, err
	}
	now := s.nowUS()
	app, err := domain.NewApplication(id, in.Name, in.Description, in.Status, in.DailyBytes, in.RateBps, now)
	if err != nil {
		return domain.Application{}, err
	}
	if err := s.apps.Create(ctx, app); err != nil {
		return domain.Application{}, err
	}
	s.invalidate(app.ID)
	s.audit(ctx, app.ID, "register application", slog.String("app_name", app.Name))
	return app, nil
}

// GetApplication returns one application including its keys.
func (s *Service) GetApplication(ctx context.Context, id int64) (domain.Application, error) {
	return s.apps.GetByID(ctx, id)
}

// ListApplications returns applications ordered by id.
func (s *Service) ListApplications(ctx context.Context, opts domain.ListOptions) ([]domain.Application, error) {
	return s.apps.List(ctx, opts)
}

// UpdateApplicationInput is a partial application update. A nil field is left
// unchanged; a non-nil Quota replaces both quota values.
type UpdateApplicationInput struct {
	// Name renames the application when non-nil.
	Name *string
	// Description replaces the description when non-nil.
	Description *string
	// Status changes the status when non-nil.
	Status *domain.Status
	// Quota replaces both quotas when non-nil.
	Quota *Quota
}

// UpdateApplication applies a partial update and persists it with optimistic
// concurrency control: the write only lands when the stored updated_us still
// equals the value read before the mutation, so two concurrent admin updates
// cannot silently overwrite each other (the loser gets ErrConflict / HTTP 409
// and can retry on fresh state).
func (s *Service) UpdateApplication(ctx context.Context, id int64, in UpdateApplicationInput) (domain.Application, error) {
	app, err := s.apps.GetByID(ctx, id)
	if err != nil {
		return domain.Application{}, err
	}
	expected := app.UpdatedUS
	changed := make([]string, 0, 4)
	// updated_us doubles as the optimistic-lock version, so it must strictly
	// increase: wall-clock microseconds can repeat (coarse clock, fast paths) or
	// step backwards (NTP correction), which would make a second update carry the
	// version of the first one and let a stale writer overwrite a newer one.
	now := s.nowUS()
	if now <= expected {
		now = expected + 1
	}
	if in.Name != nil {
		if err := app.Rename(*in.Name, now); err != nil {
			return domain.Application{}, err
		}
		changed = append(changed, "name")
	}
	if in.Description != nil {
		if err := app.ChangeDescription(*in.Description, now); err != nil {
			return domain.Application{}, err
		}
		changed = append(changed, "description")
	}
	if in.Status != nil {
		if err := app.SetStatus(*in.Status, now); err != nil {
			return domain.Application{}, err
		}
		changed = append(changed, "status")
	}
	if in.Quota != nil {
		if err := app.ChangeQuota(in.Quota.DailyBytes, in.Quota.RateBps, now); err != nil {
			return domain.Application{}, err
		}
		changed = append(changed, "quota")
	}
	if err := s.apps.UpdateIfUnchanged(ctx, app, expected); err != nil {
		return domain.Application{}, err
	}
	s.invalidate(app.ID)
	s.audit(ctx, app.ID, "update application", slog.String("fields", strings.Join(changed, ",")))
	return app, nil
}

// IssueKey creates a new API key for an application. It returns the key metadata
// and the plaintext key, which is available exactly once: only the hash and the
// display prefix are persisted.
func (s *Service) IssueKey(ctx context.Context, appID int64, env string, expiresUS *int64) (domain.ApiKey, string, error) {
	if err := domain.ValidateKeyEnv(env); err != nil {
		return domain.ApiKey{}, "", err
	}
	app, err := s.apps.GetByID(ctx, appID)
	if err != nil {
		return domain.ApiKey{}, "", err
	}
	plaintext, prefix, hash := domain.GenerateAPIKey(env)
	keyID, err := s.nextID()
	if err != nil {
		return domain.ApiKey{}, "", err
	}
	key, err := app.IssueKey(s.nowUS(), keyID, prefix, hash, expiresUS)
	if err != nil {
		return domain.ApiKey{}, "", err
	}
	if err := s.apps.AddKey(ctx, app.ID, key); err != nil {
		return domain.ApiKey{}, "", err
	}
	s.invalidate(app.ID)
	// Audit: identity of the key, never the plaintext or the hash.
	s.audit(ctx, app.ID, "issue api key",
		slog.Int64("key_id", key.ID),
		slog.String("key_prefix", key.Prefix),
		slog.String("env", env),
		slog.Any("expires_us", expiresAttr(expiresUS)),
	)
	return key, plaintext, nil
}

// expiresAttr renders an optional key expiry for the audit log as a plain int64
// (or nil) instead of a pointer.
func expiresAttr(expiresUS *int64) any {
	if expiresUS == nil {
		return nil
	}
	return *expiresUS
}

// RevokeKey permanently invalidates one key of an application.
func (s *Service) RevokeKey(ctx context.Context, appID, keyID int64) error {
	app, err := s.apps.GetByID(ctx, appID)
	if err != nil {
		return err
	}
	now := s.nowUS()
	if err := app.RevokeKey(keyID, now); err != nil {
		return err
	}
	if err := s.apps.RevokeKey(ctx, appID, keyID, now); err != nil {
		return err
	}
	s.invalidate(appID)
	s.audit(ctx, appID, "revoke api key", slog.Int64("key_id", keyID))
	return nil
}

// GetSamplingRules returns the application's sampling policy.
func (s *Service) GetSamplingRules(ctx context.Context, appID int64) (domain.SamplingPolicy, error) {
	if _, err := s.apps.GetByID(ctx, appID); err != nil {
		return domain.SamplingPolicy{}, err
	}
	rules, err := s.rules.ListByApp(ctx, appID)
	if err != nil {
		return domain.SamplingPolicy{}, err
	}
	return domain.SamplingPolicy{AppID: appID, Rules: rules}, nil
}

// SetSamplingRules validates and atomically replaces all rules of an
// application (replace-all semantics, docs/api.md §6). Rules with an unknown id
// are assigned a fresh snowflake id; ids of existing rules of the same
// application are preserved so that a read-modify-write round trip is stable.
func (s *Service) SetSamplingRules(ctx context.Context, appID int64, rules []domain.SamplingRule) (domain.SamplingPolicy, error) {
	if _, err := s.apps.GetByID(ctx, appID); err != nil {
		return domain.SamplingPolicy{}, err
	}
	existing, err := s.rules.ListByApp(ctx, appID)
	if err != nil {
		return domain.SamplingPolicy{}, err
	}
	byID := make(map[int64]domain.SamplingRule, len(existing))
	for _, r := range existing {
		byID[r.ID] = r
	}
	now := s.nowUS()
	fresh := make([]domain.SamplingRule, len(rules))
	used := make(map[int64]struct{}, len(rules))
	for i, r := range rules {
		r.AppID = appID
		r.UpdatedUS = now
		_, keep := byID[r.ID]
		_, duplicated := used[r.ID]
		if r.ID <= 0 || !keep || duplicated {
			id, err := s.nextID()
			if err != nil {
				return domain.SamplingPolicy{}, err
			}
			r.ID = id
			r.CreatedUS = now
		} else {
			r.CreatedUS = byID[r.ID].CreatedUS
		}
		used[r.ID] = struct{}{}
		fresh[i] = r
	}
	p := domain.SamplingPolicy{AppID: appID}
	if err := p.SetRules(fresh); err != nil {
		return domain.SamplingPolicy{}, classifyDomainRuleError(err)
	}
	if err := s.rules.ReplaceAll(ctx, appID, p.Rules); err != nil {
		return domain.SamplingPolicy{}, err
	}
	s.invalidate(appID)
	s.audit(ctx, appID, "set sampling rules", slog.Int("rule_count", len(p.Rules)))
	return p, nil
}
