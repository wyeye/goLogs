package application

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func newTestPolicyService(t *testing.T, ttl time.Duration) (*Service, *fakePolicyRepo, *kernel.FakeClock) {
	t.Helper()
	repo := newFakePolicyRepo()
	clock := kernel.NewFakeClock(time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC))
	svc, err := NewService(ServiceConfig{CacheTTL: ttl, Clock: clock}, repo)
	require.NoError(t, err)
	return svc, repo, clock
}

func TestNewServiceValidation(t *testing.T) {
	if _, err := NewService(ServiceConfig{}, nil); err == nil {
		t.Fatal("nil repository must be rejected")
	}
}

func TestServiceUpsertValidates(t *testing.T) {
	svc, repo, _ := newTestPolicyService(t, time.Second)
	ctx := context.Background()

	bad := domain.RetentionPolicy{AppID: 7, HotDays: 90, ColdDays: 30, HotMinLevel: kernel.LevelWarn}
	_, err := svc.Upsert(ctx, bad)
	require.ErrorIs(t, err, domain.ErrInvalidPolicy)
	require.Zero(t, repo.count())

	good := domain.RetentionPolicy{AppID: 7, Service: " order-svc ", HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn}
	saved, err := svc.Upsert(ctx, good)
	require.NoError(t, err)
	require.NotZero(t, saved.ID)
	require.Equal(t, "order-svc", saved.Service, "scope names are trimmed")
	require.Equal(t, int64(7), saved.AppID)
	stored, ok := repo.get(7, "order-svc")
	require.True(t, ok)
	require.Equal(t, saved.ID, stored.ID)

	// Updating the same scope keeps the id.
	saved2, err := svc.Upsert(ctx, domain.RetentionPolicy{AppID: 7, Service: "order-svc", HotDays: 30, ColdDays: 365, HotMinLevel: kernel.LevelInfo})
	require.NoError(t, err)
	require.Equal(t, saved.ID, saved2.ID)
	require.Equal(t, 1, repo.count())
}

func TestServiceReplace(t *testing.T) {
	svc, repo, _ := newTestPolicyService(t, time.Second)
	ctx := context.Background()
	ps := []domain.RetentionPolicy{
		{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn},
		{Service: "report-svc", HotDays: 3, ColdDays: 30, HotMinLevel: kernel.LevelDebug},
	}
	saved, err := svc.Replace(ctx, ps)
	require.NoError(t, err)
	require.Len(t, saved, 2)
	require.Equal(t, 2, repo.count())
	ids := map[string]int64{}
	for _, p := range saved {
		ids[p.Service] = p.ID
	}

	// Replace keeps the ids of existing scopes and drops the others.
	saved, err = svc.Replace(ctx, []domain.RetentionPolicy{
		{Service: "report-svc", HotDays: 7, ColdDays: 60, HotMinLevel: kernel.LevelWarn},
		{AppID: 9, HotDays: 20, ColdDays: 200, HotMinLevel: kernel.LevelError},
	})
	require.NoError(t, err)
	require.Len(t, saved, 2)
	require.Equal(t, 2, repo.count())
	_, globalGone := repo.get(0, "")
	require.False(t, globalGone)
	for _, p := range saved {
		if p.Service == "report-svc" {
			require.Equal(t, ids["report-svc"], p.ID)
		}
	}

	// Invalid sets are rejected before touching the repository.
	before := repo.replaces
	_, err = svc.Replace(ctx, []domain.RetentionPolicy{{HotDays: 0, ColdDays: 0, HotMinLevel: kernel.LevelWarn}})
	require.ErrorIs(t, err, domain.ErrInvalidPolicy)
	require.Equal(t, before, repo.replaces)
}

func TestServiceResolveCaches(t *testing.T) {
	svc, repo, clock := newTestPolicyService(t, 10*time.Second)
	ctx := context.Background()
	_, err := svc.Upsert(ctx, domain.RetentionPolicy{AppID: 7, HotDays: 25, ColdDays: 250, HotMinLevel: kernel.LevelInfo})
	require.NoError(t, err)

	p, err := svc.Resolve(ctx, 7, "order-svc")
	require.NoError(t, err)
	require.Equal(t, 25, p.HotDays)
	require.Equal(t, kernel.LevelInfo, p.HotMinLevel)
	lists := repo.listCount()

	clock.Advance(5 * time.Second)
	_, err = svc.Resolve(ctx, 8, "other-svc")
	require.NoError(t, err)
	require.Equal(t, lists, repo.listCount(), "the policy set is cached")

	clock.Advance(10 * time.Second)
	_, err = svc.Resolve(ctx, 7, "order-svc")
	require.NoError(t, err)
	require.Equal(t, lists+1, repo.listCount(), "the cache expires after the TTL")

	// A write invalidates the cache.
	_, err = svc.Upsert(ctx, domain.RetentionPolicy{AppID: 7, HotDays: 5, ColdDays: 50, HotMinLevel: kernel.LevelWarn})
	require.NoError(t, err)
	p, err = svc.Resolve(ctx, 7, "order-svc")
	require.NoError(t, err)
	require.Equal(t, 5, p.HotDays)
	require.Equal(t, lists+2, repo.listCount())
}

func TestServiceResolveDefaultsAndErrors(t *testing.T) {
	svc, repo, clock := newTestPolicyService(t, time.Second)
	ctx := context.Background()
	p, err := svc.Resolve(ctx, 1, "svc")
	require.NoError(t, err)
	require.Equal(t, domain.DefaultHotDays, p.HotDays)
	require.Equal(t, domain.DefaultColdDays, p.ColdDays)
	require.Equal(t, domain.DefaultHotMinLevel, p.HotMinLevel)

	clock.Advance(2 * time.Second) // let the cached (successful) set expire
	repo.mu.Lock()
	repo.errList = errors.New("db down")
	repo.mu.Unlock()
	_, err = svc.Resolve(ctx, 1, "svc")
	require.Error(t, err)
	// The failure is not cached: a later call retries.
	repo.mu.Lock()
	repo.errList = nil
	repo.mu.Unlock()
	_, err = svc.Resolve(ctx, 1, "svc")
	require.NoError(t, err)

	repo.mu.Lock()
	repo.errWrite = errors.New("db down")
	repo.mu.Unlock()
	_, err = svc.Upsert(ctx, domain.RetentionPolicy{HotDays: 1, ColdDays: 2, HotMinLevel: kernel.LevelWarn})
	require.Error(t, err)

	repo.mu.Lock()
	repo.errWrite = nil
	repo.errList = errors.New("db down")
	repo.mu.Unlock()
	if _, err := svc.List(ctx); err == nil {
		t.Fatal("List must propagate repository errors")
	}
}

func TestServiceListSorts(t *testing.T) {
	svc, _, _ := newTestPolicyService(t, time.Second)
	ctx := context.Background()
	_, err := svc.Replace(ctx, []domain.RetentionPolicy{
		{AppID: 7, Service: "b", HotDays: 2, ColdDays: 3, HotMinLevel: kernel.LevelWarn},
		{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn},
		{AppID: 7, HotDays: 2, ColdDays: 3, HotMinLevel: kernel.LevelWarn},
	})
	require.NoError(t, err)
	ps, err := svc.List(ctx)
	require.NoError(t, err)
	require.Len(t, ps, 3)
	require.Equal(t, int64(0), ps[0].AppID)
	require.Equal(t, int64(7), ps[1].AppID)
	require.Equal(t, "", ps[1].Service)
	require.Equal(t, "b", ps[2].Service)
}

func TestHotLevelProvider(t *testing.T) {
	resolver := newFakePolicyResolver()
	clock := kernel.NewFakeClock(time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC))
	p, err := NewHotLevelProvider(HotLevelConfig{Clock: clock, TTL: 30 * time.Second}, resolver)
	require.NoError(t, err)
	ctx := context.Background()

	resolver.set(domain.RetentionPolicy{AppID: 7, HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelError})
	require.Equal(t, kernel.LevelError, p.HotMinLevel(ctx, 7, "order-svc"))
	require.Equal(t, 1, resolver.callCount())

	clock.Advance(10 * time.Second)
	require.Equal(t, kernel.LevelError, p.HotMinLevel(ctx, 7, "order-svc"))
	require.Equal(t, 1, resolver.callCount(), "cached for 30s")

	clock.Advance(30 * time.Second)
	resolver.set(domain.RetentionPolicy{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelInfo})
	require.Equal(t, kernel.LevelInfo, p.HotMinLevel(ctx, 7, "order-svc"))
	require.Equal(t, 2, resolver.callCount())

	// A different (app, service) is a different cache entry.
	require.Equal(t, kernel.LevelInfo, p.HotMinLevel(ctx, 8, "order-svc"))
	require.Equal(t, 3, resolver.callCount())

	// Resolution errors fall back to WARN, never to a zero (invalid) level.
	resolver.setErr(errors.New("db down"))
	clock.Advance(time.Minute)
	require.Equal(t, kernel.LevelWarn, p.HotMinLevel(ctx, 9, "pay-svc"))

	// An invalid configured level also falls back to WARN.
	resolver.setErr(nil)
	resolver.set(domain.RetentionPolicy{HotMinLevel: 0})
	clock.Advance(time.Minute)
	require.Equal(t, kernel.LevelWarn, p.HotMinLevel(ctx, 10, "pay-svc"))

	// Invalidate drops the cache.
	before := resolver.callCount()
	p.Invalidate()
	resolver.set(domain.RetentionPolicy{HotMinLevel: kernel.LevelDebug})
	require.Equal(t, kernel.LevelDebug, p.HotMinLevel(ctx, 10, "pay-svc"))
	require.Equal(t, before+1, resolver.callCount())

	// The service-only adapter resolves the global scope (app 0).
	adapter := p.ForService()
	require.Equal(t, kernel.LevelDebug, adapter.HotMinLevel(ctx, "pay-svc"))
	resolver.mu.Lock()
	require.Equal(t, [2]string{"0", "pay-svc"}, resolver.last)
	resolver.mu.Unlock()

	if _, err := NewHotLevelProvider(HotLevelConfig{}, nil); err == nil {
		t.Fatal("nil resolver must be rejected")
	}
}

// HI-10a: CacheTTL==0 must mean the documented default (10s), not "no cache";
// production call sites pass 0 and previously hit the database on every Resolve.
func TestServiceZeroCacheTTLUsesTheDefault(t *testing.T) {
	svc, repo, clock := newTestPolicyService(t, 0)
	ctx := context.Background()
	_, err := svc.Resolve(ctx, 0, "")
	require.NoError(t, err)
	lists := repo.listCount()
	clock.Advance(DefaultPolicyCacheTTL / 2)
	_, err = svc.Resolve(ctx, 0, "")
	require.NoError(t, err)
	require.Equal(t, lists, repo.listCount(), "CacheTTL=0 must cache like DefaultPolicyCacheTTL")
	clock.Advance(DefaultPolicyCacheTTL)
	_, err = svc.Resolve(ctx, 0, "")
	require.NoError(t, err)
	require.Equal(t, lists+1, repo.listCount(), "the default TTL must expire")
}

// HI-10a: a negative CacheTTL disables caching.
func TestServiceNegativeCacheTTLDisablesCaching(t *testing.T) {
	svc, repo, _ := newTestPolicyService(t, -time.Second)
	ctx := context.Background()
	_, err := svc.Resolve(ctx, 0, "")
	require.NoError(t, err)
	_, err = svc.Resolve(ctx, 0, "")
	require.NoError(t, err)
	require.Equal(t, 2, repo.listCount(), "a negative TTL must not cache")
}

// TestHotLevelKeepsLastGoodOnResolverError pins item 3: a transient resolver
// error must keep serving the last known good level for the scope, and the
// fallback/error cache must expire after hotLevelRetryTTL (2s), not the full TTL.
func TestHotLevelKeepsLastGoodOnResolverError(t *testing.T) {
	resolver := newFakePolicyResolver()
	clock := kernel.NewFakeClock(time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC))
	p, err := NewHotLevelProvider(HotLevelConfig{Clock: clock, TTL: 30 * time.Second}, resolver)
	require.NoError(t, err)
	ctx := context.Background()

	resolver.set(domain.RetentionPolicy{AppID: 7, HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelError})
	require.Equal(t, kernel.LevelError, p.HotMinLevel(ctx, 7, "order-svc"))
	require.Equal(t, 1, resolver.callCount())

	// TTL over, policy store down: keep the last good level instead of WARN.
	clock.Advance(31 * time.Second)
	resolver.setErr(errors.New("db down"))
	require.Equal(t, kernel.LevelError, p.HotMinLevel(ctx, 7, "order-svc"))
	require.Equal(t, 2, resolver.callCount())

	// The error result is cached for only 2s: still the last good level, no call.
	clock.Advance(time.Second)
	require.Equal(t, kernel.LevelError, p.HotMinLevel(ctx, 7, "order-svc"))
	require.Equal(t, 2, resolver.callCount(), "the last good level is served from the short cache")

	// 2s after the failed resolution the provider retries.
	clock.Advance(2 * time.Second)
	require.Equal(t, kernel.LevelError, p.HotMinLevel(ctx, 7, "order-svc"))
	require.Equal(t, 3, resolver.callCount(), "a failure is retried after hotLevelRetryTTL")

	// Recovery picks up the new level.
	resolver.setErr(nil)
	resolver.set(domain.RetentionPolicy{AppID: 7, HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelInfo})
	clock.Advance(2 * time.Second)
	require.Equal(t, kernel.LevelInfo, p.HotMinLevel(ctx, 7, "order-svc"))

	// Without any known good level the fallback is still WARN (and short-lived).
	clock.Advance(time.Minute)
	resolver.setErr(errors.New("db down"))
	require.Equal(t, kernel.LevelWarn, p.HotMinLevel(ctx, 0, "never-seen"))
	clock.Advance(time.Second)
	calls := resolver.callCount()
	require.Equal(t, kernel.LevelWarn, p.HotMinLevel(ctx, 0, "never-seen"))
	require.Equal(t, calls, resolver.callCount(), "the fallback is cached briefly, not for the full TTL")
}

// TestServiceReplaceAuditLog checks that Replace emits a structured audit log.
func TestServiceReplaceAuditLog(t *testing.T) {
	var buf bytes.Buffer
	repo := newFakePolicyRepo()
	svc, err := NewService(ServiceConfig{
		Clock:  kernel.NewFakeClock(time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)),
		Logger: slog.New(slog.NewJSONHandler(&buf, nil)),
	}, repo)
	require.NoError(t, err)
	_, err = svc.Replace(context.Background(), []domain.RetentionPolicy{
		{AppID: 7, Service: "order-svc", HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn},
	})
	require.NoError(t, err)
	out := buf.String()
	require.Contains(t, out, "retention policies replaced")
	require.Contains(t, out, `"policy_count":1`)
	require.Contains(t, out, `"service":"order-svc"`)
}
