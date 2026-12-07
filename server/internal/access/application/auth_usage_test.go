package application_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
)

// usageRepo records TouchKeys batches and can fail them.
type usageRepo struct {
	domain.ApplicationRepository
	mu    sync.Mutex
	calls []map[int64]int64
	err   error
}

func (r *usageRepo) TouchKeys(ctx context.Context, lastUsedUS map[int64]int64) error {
	batch := make(map[int64]int64, len(lastUsedUS))
	for id, at := range lastUsedUS {
		batch[id] = at
	}
	r.mu.Lock()
	r.calls = append(r.calls, batch)
	err := r.err
	r.mu.Unlock()
	if err != nil {
		return err
	}
	return r.ApplicationRepository.TouchKeys(ctx, lastUsedUS)
}

func (r *usageRepo) recorded() []map[int64]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]map[int64]int64, len(r.calls))
	copy(out, r.calls)
	return out
}

func (r *usageRepo) setErr(err error) {
	r.mu.Lock()
	r.err = err
	r.mu.Unlock()
}

func keyIDOf(t *testing.T, f *fixture, plaintext string) int64 {
	t.Helper()
	key, _, err := f.store.FindKeyByHash(f.ctx, domain.HashAPIKey(plaintext))
	require.NoError(t, err)
	return key.ID
}

func TestAuthenticatorFlushesLastUsedThrottled(t *testing.T) {
	f := newFixture(t)
	repo := &usageRepo{ApplicationRepository: f.store}
	_, plaintext := registerKey(t, f, "acme", nil)
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{
		Repository:         repo,
		Clock:              f.clock,
		UsageFlushInterval: time.Minute,
	})
	require.NoError(t, err)
	keyID := keyIDOf(t, f, plaintext)
	lookupsBefore := f.store.FindKeyByHashCalls()

	// Cache miss and cache hit both record usage, but the value kept is the
	// newest one.
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)
	f.clock.Advance(10 * time.Second)
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)
	require.Equal(t, lookupsBefore+1, f.store.FindKeyByHashCalls(), "the second authentication is a cache hit")

	require.NoError(t, auth.FlushUsage(f.ctx))
	calls := repo.recorded()
	require.Len(t, calls, 1)
	require.Equal(t, map[int64]int64{keyID: f.clock.Now().UnixMicro()}, calls[0])

	// Another flush inside the interval persists nothing.
	f.clock.Advance(10 * time.Second)
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)
	require.NoError(t, auth.FlushUsage(f.ctx))
	require.Len(t, repo.recorded(), 1, "a key is flushed at most once per interval")

	// Once the interval elapsed, the newest pending value is written.
	f.clock.Advance(50 * time.Second)
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)
	require.NoError(t, auth.FlushUsage(f.ctx))
	calls = repo.recorded()
	require.Len(t, calls, 2)
	require.Equal(t, f.clock.Now().UnixMicro(), calls[1][keyID])
}

func TestAuthenticatorUsagePendingMapIsBounded(t *testing.T) {
	f := newFixture(t)
	repo := &usageRepo{ApplicationRepository: f.store}
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{
		Repository:         repo,
		Clock:              f.clock,
		UsageFlushInterval: time.Minute,
		UsageMaxEntries:    2,
	})
	require.NoError(t, err)

	var plaintexts []string
	for _, name := range []string{"app-0", "app-1", "app-2"} {
		_, plaintext := registerKey(t, f, name, nil)
		plaintexts = append(plaintexts, plaintext)
		_, err := auth.Authenticate(f.ctx, plaintext)
		require.NoError(t, err)
	}

	require.NoError(t, auth.FlushUsage(f.ctx))
	calls := repo.recorded()
	require.Len(t, calls, 1)
	require.Len(t, calls[0], 2, "the pending map is capped at UsageMaxEntries")

	// Even after another round of authentications the map stays capped.
	f.clock.Advance(61 * time.Second)
	for _, plaintext := range plaintexts {
		_, err := auth.Authenticate(f.ctx, plaintext)
		require.NoError(t, err)
	}
	require.NoError(t, auth.FlushUsage(f.ctx))
	calls = repo.recorded()
	require.Len(t, calls, 2)
	require.Len(t, calls[1], 2)
}

func TestAuthenticatorUsageFlushFailureDoesNotAffectAuth(t *testing.T) {
	f := newFixture(t)
	repo := &usageRepo{ApplicationRepository: f.store, err: errors.New("mysql is down")}
	_, plaintext := registerKey(t, f, "acme", nil)
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{
		Repository:         repo,
		Clock:              f.clock,
		UsageFlushInterval: time.Minute,
	})
	require.NoError(t, err)

	_, err = auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)
	f.clock.Advance(61 * time.Second)
	require.Error(t, auth.FlushUsage(f.ctx), "the flusher reports the failure")

	// The failed write never changes the authentication outcome.
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)

	// The pending value survived the failure and is written on the next flush.
	repo.setErr(nil)
	f.clock.Advance(61 * time.Second)
	require.NoError(t, auth.FlushUsage(f.ctx))
	calls := repo.recorded()
	require.Len(t, calls, 2)
	require.NotEmpty(t, calls[1])
}

func TestAuthenticatorFlushesUsageOnShutdown(t *testing.T) {
	f := newFixture(t)
	repo := &usageRepo{ApplicationRepository: f.store}
	_, plaintext := registerKey(t, f, "acme", nil)
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{
		Repository:         repo,
		Clock:              f.clock,
		UsageFlushInterval: time.Hour,
	})
	require.NoError(t, err)

	_, err = auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- auth.RunUsageFlusher(ctx) }()
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("the usage flusher did not stop")
	}
	require.Len(t, repo.recorded(), 1, "shutdown performs a final flush")
}
