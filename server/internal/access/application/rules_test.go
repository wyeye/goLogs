package application_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
	ingestiondomain "github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func newRuleSource(t *testing.T, f *fixture, cfg application.RuleSourceConfig) *application.RuleSource {
	t.Helper()
	cfg.Repository = f.store
	if cfg.Clock == nil {
		cfg.Clock = f.clock
	}
	src, err := application.NewRuleSource(cfg)
	require.NoError(t, err)
	return src
}

func TestRuleSourceMapsFiltersAndSorts(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	rules := []domain.SamplingRule{
		{Service: "search", Priority: 20, LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelWarn,
			Action: domain.SamplingSample, RatioPPM: intPtr(250_000), Enabled: true},
		{Service: "", Priority: 5, LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo,
			Action: domain.SamplingDrop, Enabled: false},
		{Service: "search", Priority: 10, LevelMin: kernel.LevelWarn, LevelMax: kernel.LevelFatal,
			Action: domain.SamplingKeep, Enabled: true},
		{Service: "api", Priority: 20, LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo,
			Action: domain.SamplingDrop, Enabled: true},
	}
	_, err := f.svc.SetSamplingRules(f.ctx, app.ID, rules)
	require.NoError(t, err)

	base := f.store.ListByAppCalls() // SetSamplingRules looked up the existing rules
	src := newRuleSource(t, f, application.RuleSourceConfig{})
	got, err := src.Rules(f.ctx, app.ID)
	require.NoError(t, err)
	require.Len(t, got, 3, "disabled rules are filtered out")
	// priority ascending, then service.
	require.Equal(t, 10, got[0].Priority)
	require.Equal(t, "search", got[0].Service)
	require.Equal(t, kernel.LevelWarn, got[0].LevelMin)
	require.Equal(t, kernel.LevelFatal, got[0].LevelMax)
	require.Equal(t, ingestiondomain.SamplingKeep, got[0].Action)
	require.Equal(t, 0, got[0].RatioPPM)

	require.Equal(t, 20, got[1].Priority)
	require.Equal(t, "api", got[1].Service)
	require.Equal(t, ingestiondomain.SamplingDrop, got[1].Action)

	require.Equal(t, 20, got[2].Priority)
	require.Equal(t, "search", got[2].Service)
	require.Equal(t, ingestiondomain.SamplingSample, got[2].Action)
	require.Equal(t, 250_000, got[2].RatioPPM)

	// Callers get a copy: mutating it must not corrupt the cache.
	got[0].Priority = 999
	again, err := src.Rules(f.ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, 10, again[0].Priority)
	require.Equal(t, base+1, f.store.ListByAppCalls())
}

func TestRuleSourceNeverDropsWarnOrAbove(t *testing.T) {
	f := newFixture(t)
	// Bypass the service (and therefore the domain validation) to simulate a
	// legacy/manual row that violates the DROP invariant.
	require.NoError(t, f.store.ReplaceAll(f.ctx, 42, []domain.SamplingRule{
		{Priority: 1, LevelMin: kernel.LevelWarn, LevelMax: kernel.LevelFatal, Action: domain.SamplingDrop, Enabled: true},
		{Priority: 2, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo, Action: domain.SamplingKeep, Enabled: true},
	}))
	src := newRuleSource(t, f, application.RuleSourceConfig{})
	rules, err := src.Rules(f.ctx, 42)
	require.NoError(t, err)
	require.Len(t, rules, 1)
	require.Equal(t, 2, rules[0].Priority)
	require.Equal(t, ingestiondomain.SamplingKeep, rules[0].Action)
}

func TestRuleSourceCacheTTLAndInvalidate(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	_, err := f.svc.SetSamplingRules(f.ctx, app.ID, []domain.SamplingRule{
		{Priority: 1, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo, Action: domain.SamplingKeep, Enabled: true},
	})
	require.NoError(t, err)
	base := f.store.ListByAppCalls() // SetSamplingRules looked up the existing rules
	src := newRuleSource(t, f, application.RuleSourceConfig{TTL: 10 * time.Second})

	_, err = src.Rules(f.ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, base+1, f.store.ListByAppCalls())

	f.clock.Advance(9 * time.Second)
	_, err = src.Rules(f.ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, base+1, f.store.ListByAppCalls())

	f.clock.Advance(time.Second) // TTL elapsed
	_, err = src.Rules(f.ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, base+2, f.store.ListByAppCalls())

	// Invalidation drops the entry immediately.
	src.Invalidate(app.ID)
	_, err = src.Rules(f.ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, base+3, f.store.ListByAppCalls())
	require.Equal(t, 1, src.CacheSize())
}

func TestRuleSourceEmptyRules(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	src := newRuleSource(t, f, application.RuleSourceConfig{})
	got, err := src.Rules(f.ctx, app.ID)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestRuleSourceEviction(t *testing.T) {
	f := newFixture(t)
	src := newRuleSource(t, f, application.RuleSourceConfig{MaxApps: 2})
	for _, id := range []int64{1, 2, 3} {
		_, err := src.Rules(f.ctx, id)
		require.NoError(t, err)
	}
	require.LessOrEqual(t, src.CacheSize(), 2)
}

// failingRuleRepo returns an infrastructure error and counts calls.
type failingRuleRepo struct {
	domain.SamplingRuleRepository
	err   error
	calls int
}

func (f *failingRuleRepo) ListByApp(context.Context, int64) ([]domain.SamplingRule, error) {
	f.calls++
	return nil, f.err
}

func TestRuleSourceDoesNotCacheErrors(t *testing.T) {
	f := newFixture(t)
	repo := &failingRuleRepo{SamplingRuleRepository: f.store, err: errors.New("mysql is down")}
	src, err := application.NewRuleSource(application.RuleSourceConfig{Repository: repo, Clock: f.clock})
	require.NoError(t, err)

	_, err = src.Rules(f.ctx, 1)
	require.Error(t, err)
	_, err = src.Rules(f.ctx, 1)
	require.Error(t, err)
	require.Equal(t, 2, repo.calls)
	require.Equal(t, 0, src.CacheSize())
}

func TestRuleSourcesRequireRepos(t *testing.T) {
	_, err := application.NewRuleSource(application.RuleSourceConfig{})
	require.Error(t, err)
	_, err = application.NewService(application.ServiceConfig{
		Applications: nil,
		Rules:        nil,
		IDs:          &seqIDs{},
	})
	require.Error(t, err)
}
