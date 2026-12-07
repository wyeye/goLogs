package application_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
	ingestiondomain "github.com/wyeye/goLogs/server/internal/ingestion/domain"
)

func newAuth(t *testing.T, f *fixture, cfg application.AuthenticatorConfig) *application.Authenticator {
	t.Helper()
	cfg.Repository = f.store
	if cfg.Clock == nil {
		cfg.Clock = f.clock
	}
	auth, err := application.NewAuthenticator(cfg)
	require.NoError(t, err)
	return auth
}

// registerKey creates an application + one key through the service.
func registerKey(t *testing.T, f *fixture, name string, expiresUS *int64) (domain.Application, string) {
	t.Helper()
	in := f.sample
	in.Name = name
	app, err := f.svc.RegisterApplication(f.ctx, in)
	require.NoError(t, err)
	_, plaintext, err := f.svc.IssueKey(f.ctx, app.ID, "prod", expiresUS)
	require.NoError(t, err)
	return app, plaintext
}

func TestAuthenticateSuccessAndCache(t *testing.T) {
	f := newFixture(t)
	app, plaintext := registerKey(t, f, "acme", nil)
	auth := newAuth(t, f, application.AuthenticatorConfig{})

	id, err := auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)
	require.Equal(t, app.ID, id.AppID)
	require.Equal(t, "acme", id.AppName)
	require.Equal(t, int64(5<<30), *id.QuotaDailyBytes)
	require.Equal(t, int64(2<<20), *id.RateLimitBps)
	require.Equal(t, 1, f.store.FindKeyByHashCalls())

	// Cached for 30s: no further repository lookups.
	f.clock.Advance(10 * time.Second)
	id2, err := auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)
	require.Equal(t, id, id2)
	require.Equal(t, 1, f.store.FindKeyByHashCalls())
	require.Equal(t, 1, auth.CacheSize())

	// Cached identities are copies: mutating the returned quota must not leak
	// into the cache.
	*id2.QuotaDailyBytes = 1
	id3, err := auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)
	require.Equal(t, int64(5<<30), *id3.QuotaDailyBytes)

	// At exactly the TTL the entry expires and the repository is queried again.
	f.clock.Advance(20 * time.Second)
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)
	require.Equal(t, 2, f.store.FindKeyByHashCalls())
}

func TestAuthenticateNegativeCache(t *testing.T) {
	f := newFixture(t)
	auth := newAuth(t, f, application.AuthenticatorConfig{})

	_, err := auth.Authenticate(f.ctx, "gl_prod_doesnotexist00000000000000000000")
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	require.Equal(t, 1, f.store.FindKeyByHashCalls())

	f.clock.Advance(4 * time.Second)
	_, err = auth.Authenticate(f.ctx, "gl_prod_doesnotexist00000000000000000000")
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	require.Equal(t, 1, f.store.FindKeyByHashCalls(), "negative entry must still be cached")

	f.clock.Advance(time.Second) // negative TTL elapsed
	_, err = auth.Authenticate(f.ctx, "gl_prod_doesnotexist00000000000000000000")
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	require.Equal(t, 2, f.store.FindKeyByHashCalls())

	// Obviously invalid input never reaches the repository.
	_, err = auth.Authenticate(f.ctx, "")
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	_, err = auth.Authenticate(f.ctx, string(make([]byte, 300)))
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	require.Equal(t, 2, f.store.FindKeyByHashCalls())
}

func TestAuthenticateRevokedKey(t *testing.T) {
	f := newFixture(t)
	app, plaintext := registerKey(t, f, "acme", nil)
	auth := newAuth(t, f, application.AuthenticatorConfig{})

	_, err := auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)
	key, _, err := f.store.FindKeyByHash(f.ctx, domain.HashAPIKey(plaintext))
	require.NoError(t, err)
	require.NoError(t, f.svc.RevokeKey(f.ctx, app.ID, key.ID))

	// The service invalidator was not wired into auth in this fixture, so the
	// positive entry survives until invalidated.
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err, "cache is stale until invalidated or expired")

	auth.Invalidate(app.ID)
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)

	// The negative answer is cached too.
	auth.Invalidate(app.ID)
	calls := f.store.FindKeyByHashCalls()
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	require.Equal(t, calls+1, f.store.FindKeyByHashCalls())
}

func TestAuthenticateExpiredKey(t *testing.T) {
	f := newFixture(t)
	expires := nowUS(t, f) + 10*1_000_000
	_, plaintext := registerKey(t, f, "acme", &expires)
	auth := newAuth(t, f, application.AuthenticatorConfig{})

	_, err := auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)

	// Key expiry is enforced exactly even though the positive entry lives 30s.
	f.clock.Advance(11 * time.Second)
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
}

func TestAuthenticateDisabledApplication(t *testing.T) {
	f := newFixture(t)
	app, plaintext := registerKey(t, f, "acme", nil)
	auth := newAuth(t, f, application.AuthenticatorConfig{})
	svcWithAuth, err := application.NewService(application.ServiceConfig{
		Applications: f.store,
		Rules:        f.store,
		Clock:        f.clock,
		IDs:          f.ids,
		Invalidators: []application.Invalidator{auth, f.inv},
	})
	require.NoError(t, err)

	_, err = auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)

	status := domain.StatusDisabled
	_, err = svcWithAuth.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Status: &status})
	require.NoError(t, err)

	// Admin mutation on the same node invalidates immediately -> 403 reason.
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.ErrorIs(t, err, ingestiondomain.ErrAppDisabled)

	// Negative entry is cached and served without a DB round trip.
	calls := f.store.FindKeyByHashCalls()
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.ErrorIs(t, err, ingestiondomain.ErrAppDisabled)
	require.Equal(t, calls, f.store.FindKeyByHashCalls())
}

func TestAuthenticateStaleUntilTTLWithoutInvalidation(t *testing.T) {
	f := newFixture(t)
	app, plaintext := registerKey(t, f, "acme", nil)
	auth := newAuth(t, f, application.AuthenticatorConfig{})

	_, err := auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)

	status := domain.StatusDisabled
	_, err = f.svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Status: &status})
	require.NoError(t, err)

	// Another node would only see this after the cache TTL.
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.NoError(t, err)
	f.clock.Advance(application.DefaultAuthPositiveTTL)
	_, err = auth.Authenticate(f.ctx, plaintext)
	require.ErrorIs(t, err, ingestiondomain.ErrAppDisabled)
}

func TestAuthenticatorEviction(t *testing.T) {
	f := newFixture(t)
	auth := newAuth(t, f, application.AuthenticatorConfig{MaxEntries: 2})
	var plaintexts []string
	for _, name := range []string{"a", "b", "c"} {
		_, pt := registerKey(t, f, name, nil)
		plaintexts = append(plaintexts, pt)
	}
	for _, pt := range plaintexts {
		_, err := auth.Authenticate(f.ctx, pt)
		require.NoError(t, err)
	}
	require.LessOrEqual(t, auth.CacheSize(), 2)
}

// failingRepo returns an infrastructure error from FindKeyByHash and counts calls.
type failingRepo struct {
	domain.ApplicationRepository
	err   error
	calls int
}

func (f *failingRepo) FindKeyByHash(context.Context, string) (domain.ApiKey, domain.Application, error) {
	f.calls++
	return domain.ApiKey{}, domain.Application{}, f.err
}

func TestAuthenticatorDoesNotCacheInfrastructureErrors(t *testing.T) {
	f := newFixture(t)
	repo := &failingRepo{ApplicationRepository: f.store, err: errors.New("mysql is down")}
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{Repository: repo, Clock: f.clock})
	require.NoError(t, err)

	_, err = auth.Authenticate(f.ctx, "gl_prod_whatever000000000000000000000000")
	require.Error(t, err)
	require.NotErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	_, err = auth.Authenticate(f.ctx, "gl_prod_whatever000000000000000000000000")
	require.Error(t, err)
	require.Equal(t, 2, repo.calls)
	require.Equal(t, 0, auth.CacheSize())
}

func TestAuthenticatorRequiresRepo(t *testing.T) {
	_, err := application.NewAuthenticator(application.AuthenticatorConfig{})
	require.Error(t, err)
}

// TestAuthenticatorEvictionKeepsFreshEntries is the HI-12 regression test: the
// insert-time eviction used the *new* entry's expiry (now+ttl) as "now", so every
// entry expiring before that — i.e. the whole cache once the clock had advanced —
// was deleted. A full cache must evict only its expired entries (plus the usual
// 1/8 victims), not flush itself on every insert.
func TestAuthenticatorEvictionKeepsFreshEntries(t *testing.T) {
	f := newFixture(t)
	auth := newAuth(t, f, application.AuthenticatorConfig{MaxEntries: 4})

	var plaintexts []string
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		_, pt := registerKey(t, f, name, nil)
		plaintexts = append(plaintexts, pt)
	}
	for _, pt := range plaintexts[:4] {
		_, err := auth.Authenticate(f.ctx, pt)
		require.NoError(t, err)
	}
	require.Equal(t, 4, auth.CacheSize())

	// The clock moves on, so the cached entries expire before "now + positiveTTL":
	// exactly the situation the old code mistook for "everything is expired".
	f.clock.Advance(5 * time.Second)
	_, err := auth.Authenticate(f.ctx, plaintexts[4])
	require.NoError(t, err)
	// One deliberate 1/8 victim is evicted; with the bug the whole cache was
	// flushed and only the new entry remained.
	require.Equal(t, 4, auth.CacheSize(), "the cache must not be flushed by one insert")

	// The remaining entries are still served from the cache.
	before := f.store.FindKeyByHashCalls()
	_, err = auth.Authenticate(f.ctx, plaintexts[4])
	require.NoError(t, err)
	require.Equal(t, before, f.store.FindKeyByHashCalls())
}

func TestAuthenticateMalformedKeyNeverReachesRepository(t *testing.T) {
	f := newFixture(t)
	auth := newAuth(t, f, application.AuthenticatorConfig{})
	for _, bad := range []string{
		"x", "gl_prod_short", "gl__" + "a0000000000000000000000000000000",
		"gl_prod_" + "!0000000000000000000000000000000",
		"gl_toolongenv_" + "a0000000000000000000000000000000",
		"xx_prod_" + "a0000000000000000000000000000000",
		"gl_prod_" + "a00000000000000000000000000000000", // 33 random characters
	} {
		_, err := auth.Authenticate(f.ctx, bad)
		require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized, bad)
	}
	require.Equal(t, 0, f.store.FindKeyByHashCalls())
	require.Equal(t, 0, auth.CacheSize())
}

func TestAuthenticateUnknownKeyFloodDoesNotEvictRealKeys(t *testing.T) {
	f := newFixture(t)
	auth := newAuth(t, f, application.AuthenticatorConfig{MaxEntries: 8, MaxUnknownPerSec: -1})
	var real []string
	for _, name := range []string{"a", "b", "c", "d"} {
		_, pt := registerKey(t, f, name, nil)
		real = append(real, pt)
		_, err := auth.Authenticate(f.ctx, pt)
		require.NoError(t, err)
	}
	for i := 0; i < 200; i++ {
		_, err := auth.Authenticate(f.ctx, fmt.Sprintf("gl_prod_%032d", i))
		require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	}
	before := f.store.FindKeyByHashCalls()
	for _, pt := range real {
		_, err := auth.Authenticate(f.ctx, pt)
		require.NoError(t, err)
	}
	require.Equal(t, before, f.store.FindKeyByHashCalls(), "real keys must still be cached after the flood")
	require.LessOrEqual(t, auth.CacheSize(), 8)
}

func TestAuthenticateShedsUnknownKeyFlood(t *testing.T) {
	f := newFixture(t)
	auth := newAuth(t, f, application.AuthenticatorConfig{MaxUnknownPerSec: 5})
	_, pt := registerKey(t, f, "real", nil)
	busy := 0
	for i := 0; i < 50; i++ {
		_, err := auth.Authenticate(f.ctx, fmt.Sprintf("gl_prod_%032d", i))
		if errors.Is(err, ingestiondomain.ErrAuthBusy) {
			busy++
			continue
		}
		require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	}
	require.Greater(t, busy, 30, "the burst of 10 must be exhausted and the rest shed")
	require.Less(t, f.store.FindKeyByHashCalls(), 15)

	// Tokens refill with time; a real key is found again.
	f.clock.Advance(2 * time.Second)
	_, err := auth.Authenticate(f.ctx, pt)
	require.NoError(t, err)
}

// TestAuthenticateConcurrentLookupsShareOneQuery checks that 32 concurrent
// requests for the same key perform exactly one repository lookup. The stub
// blocks inside FindKeyByHash until every goroutine has entered Authenticate, so
// the followers really have to share the leader's flight instead of finding a
// warm cache (the old "calls <= 32" assertion was vacuous: even one lookup per
// request satisfied it).
func TestAuthenticateConcurrentLookupsShareOneQuery(t *testing.T) {
	f := newFixture(t)
	_, pt := registerKey(t, f, "acme", nil)
	repo := &gatedRepo{
		ApplicationRepository: f.store,
		entered:               make(chan struct{}, 32),
		gate:                  make(chan struct{}),
	}
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{
		Repository:       repo,
		Clock:            f.clock,
		MaxUnknownPerSec: -1,
	})
	require.NoError(t, err)

	const requests = 32
	started := make(chan struct{}, requests)
	var wg sync.WaitGroup
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			started <- struct{}{}
			_, err := auth.Authenticate(f.ctx, pt)
			assert.NoError(t, err)
		}()
	}
	for i := 0; i < requests; i++ {
		<-started
	}
	// All goroutines are about to call Authenticate. The leader blocks in the
	// repository, so the others can only wait for its flight: give them a moment
	// to get there.
	select {
	case <-repo.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("no repository lookup started")
	}
	time.Sleep(250 * time.Millisecond) // settle: the followers join the flight
	require.Equal(t, 1, repo.callCount(), "every follower must share the leader's lookup")

	close(repo.gate)
	wg.Wait()
	require.Equal(t, 1, repo.callCount(), "exactly one repository lookup for 32 requests")
	require.Equal(t, 1, auth.CacheSize())
}

// panicMessage is what panicRepo panics with.
const panicMessage = "access test: FindKeyByHash exploded"

// panicRepo panics on its first FindKeyByHash call (optionally after blocking on
// gate, so a test can line up followers) and delegates normally afterwards.
type panicRepo struct {
	domain.ApplicationRepository

	mu      sync.Mutex
	calls   int
	panics  int
	gate    chan struct{}
	started chan struct{}
}

func (p *panicRepo) FindKeyByHash(ctx context.Context, hash string) (domain.ApiKey, domain.Application, error) {
	p.mu.Lock()
	p.calls++
	doPanic := p.panics > 0
	if doPanic {
		p.panics--
	}
	started, gate := p.started, p.gate
	p.mu.Unlock()
	if doPanic {
		if started != nil {
			close(started)
		}
		if gate != nil {
			<-gate
		}
		panic(panicMessage)
	}
	return p.ApplicationRepository.FindKeyByHash(ctx, hash)
}

func (p *panicRepo) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// TestAuthenticateLeaderPanicReleasesFlight is the A1 regression test: a leader
// whose repository lookup panics must still close its flight. Otherwise the
// hash stays registered forever and every later request for it becomes a
// follower of a flight that never finishes, blocking until its context ends.
func TestAuthenticateLeaderPanicReleasesFlight(t *testing.T) {
	f := newFixture(t)
	app, pt := registerKey(t, f, "acme", nil)
	repo := &panicRepo{ApplicationRepository: f.store, panics: 1}
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{
		Repository:       repo,
		Clock:            f.clock,
		MaxUnknownPerSec: -1,
	})
	require.NoError(t, err)

	// The panic is not swallowed: it is re-raised after the flight was closed.
	require.PanicsWithValue(t, panicMessage, func() {
		_, _ = auth.Authenticate(f.ctx, pt)
	})
	require.Equal(t, 1, repo.callCount())
	require.Equal(t, 0, auth.CacheSize(), "a panicking lookup must not cache anything")

	// No hang, no stale flight: the key is looked up again and resolves.
	ctx, cancel := context.WithTimeout(f.ctx, 10*time.Second)
	defer cancel()
	identity, err := auth.Authenticate(ctx, pt)
	require.NoError(t, err)
	require.Equal(t, app.ID, identity.AppID)
	require.Equal(t, 2, repo.callCount(), "the flight must be gone, so the repository is asked again")
}

// TestAuthenticateLeaderPanicReleasesFollowers checks that the followers of a
// panicking leader are released with an error instead of waiting for their
// contexts: with the bug they block forever (the test would hit its watchdog).
func TestAuthenticateLeaderPanicReleasesFollowers(t *testing.T) {
	f := newFixture(t)
	_, pt := registerKey(t, f, "acme", nil)
	gate := make(chan struct{})
	repo := &panicRepo{
		ApplicationRepository: f.store,
		panics:                1,
		gate:                  gate,
		started:               make(chan struct{}),
	}
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{
		Repository:       repo,
		Clock:            f.clock,
		MaxUnknownPerSec: -1,
	})
	require.NoError(t, err)

	panicked := make(chan any, 1)
	go func() {
		defer func() { panicked <- recover() }()
		_, _ = auth.Authenticate(f.ctx, pt)
	}()
	<-repo.started // the leader is registered and inside the repository lookup

	const followers = 8
	results := make(chan error, followers)
	var wg sync.WaitGroup
	for i := 0; i < followers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := auth.Authenticate(f.ctx, pt)
			results <- err
		}()
	}
	finished := make(chan struct{})
	go func() { wg.Wait(); close(finished) }()

	close(gate)
	require.Equal(t, panicMessage, <-panicked)
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("followers of a panicking leader were not released")
	}
	close(results)
	for err := range results {
		// Either the follower shared the leader's flight (and got the panic error)
		// or it arrived after the flight was gone and did its own successful lookup.
		if err != nil {
			require.Contains(t, err.Error(), "panicked", "follower must be released with an error: %v", err)
		}
	}
}

// panicCallsRepo panics on the given 1-based repository calls and delegates the
// rest, so a test can reproduce repeated failing lookups on the same key.
type panicCallsRepo struct {
	domain.ApplicationRepository

	mu     sync.Mutex
	calls  int
	panics map[int]bool // 1-based call numbers that panic
}

func (p *panicCallsRepo) FindKeyByHash(ctx context.Context, hash string) (domain.ApiKey, domain.Application, error) {
	p.mu.Lock()
	p.calls++
	doPanic := p.panics[p.calls]
	p.mu.Unlock()
	if doPanic {
		panic(panicMessage)
	}
	return p.ApplicationRepository.FindKeyByHash(ctx, hash)
}

func (p *panicCallsRepo) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// TestAuthenticatePanicRefundsUnknownReservation is the regression test for the
// leaked unknown-key reservation: load reserved a token before the repository
// call and refunded it only on its normal return paths, so a panic (which
// runFlight recovers, publishes to the followers and re-raises) leaked it. With
// MaxUnknownPerSec 1 (burst 2) two panics emptied the bucket and every later
// cache-missing lookup - legitimate keys included - answered ErrAuthBusy.
func TestAuthenticatePanicRefundsUnknownReservation(t *testing.T) {
	f := newFixture(t)
	app, pt := registerKey(t, f, "acme", nil)
	const burst = 2
	repo := &panicCallsRepo{
		ApplicationRepository: f.store,
		panics:                map[int]bool{1: true, 2: true},
	}
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{
		Repository:       repo,
		Clock:            f.clock, // frozen: no refill between the failures
		MaxUnknownPerSec: 1,       // burst = 2
	})
	require.NoError(t, err)

	// Every panicking lookup must give its reservation back.
	for i := 0; i < burst; i++ {
		require.PanicsWithValue(t, panicMessage, func() {
			_, _ = auth.Authenticate(f.ctx, pt)
		})
		require.Equal(t, 0, auth.CacheSize(), "a panicking lookup must not cache anything")
	}
	require.Equal(t, burst, repo.callCount())

	// A legitimate cache-missing key still reaches the repository instead of
	// being shed: the bucket refilled (at least) to its burst.
	identity, err := auth.Authenticate(f.ctx, pt)
	require.NoError(t, err)
	require.Equal(t, app.ID, identity.AppID)
	require.Equal(t, burst+1, repo.callCount(), "the legitimate lookup must reach the repository")

	// No double refund: refunds are capped at the burst, so the bucket now holds
	// exactly the burst. burst distinct unknown keys consume it exactly - a leak
	// would allow fewer repository calls, a double refund more.
	calls := repo.callCount()
	for i := 0; i < burst; i++ {
		_, err := auth.Authenticate(f.ctx, fmt.Sprintf("gl_prod_%032d", i))
		require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	}
	require.Equal(t, calls+burst, repo.callCount(), "the bucket must hold exactly the burst after the panics")
	_, err = auth.Authenticate(f.ctx, fmt.Sprintf("gl_prod_%032d", burst))
	require.ErrorIs(t, err, ingestiondomain.ErrAuthBusy, "the burst must be exhausted exactly")
}

// TestAuthenticatePanicRefundsExactlyOneReservation pins the refund to exactly
// one token per reservation. The bucket is one token below its burst and the
// panicking lookup reserves the last one, so a single refund restores the burst
// while a path that refunds twice (the old explicit refunds plus a defer, say)
// would hand out a lookup the node has to shed.
func TestAuthenticatePanicRefundsExactlyOneReservation(t *testing.T) {
	f := newFixture(t)
	repo := &panicCallsRepo{
		ApplicationRepository: f.store,
		panics:                map[int]bool{2: true},
	}
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{
		Repository:       repo,
		Clock:            f.clock, // frozen: no refill
		MaxUnknownPerSec: 1,       // burst = 2
	})
	require.NoError(t, err)

	// Spend one token on a genuinely unknown key: the bucket now holds 1.
	_, err = auth.Authenticate(f.ctx, "gl_prod_000000000000000000000000000000a1")
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)

	// This lookup reserves the last token and panics before any verdict.
	require.PanicsWithValue(t, panicMessage, func() {
		_, _ = auth.Authenticate(f.ctx, "gl_prod_000000000000000000000000000000b2")
	})

	// Exactly one token came back, so exactly one more lookup may reach the
	// repository before the bucket is empty again.
	calls := repo.callCount()
	_, err = auth.Authenticate(f.ctx, "gl_prod_000000000000000000000000000000c3")
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	require.Equal(t, calls+1, repo.callCount(), "a panic must refund exactly one token")
	_, err = auth.Authenticate(f.ctx, "gl_prod_000000000000000000000000000000d4")
	require.ErrorIs(t, err, ingestiondomain.ErrAuthBusy, "a double refund would have allowed a second lookup")
}

// slowRepo delays every repository lookup so concurrent lookups really overlap,
// and counts them.
type slowRepo struct {
	domain.ApplicationRepository
	delay time.Duration
	mu    sync.Mutex
	calls int
}

func (r *slowRepo) FindKeyByHash(ctx context.Context, hash string) (domain.ApiKey, domain.Application, error) {
	r.mu.Lock()
	r.calls++
	r.mu.Unlock()
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	return r.ApplicationRepository.FindKeyByHash(ctx, hash)
}

func (r *slowRepo) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

// TestAuthenticateUnknownKeyBurstIsReservedBeforeLookup is the token-bucket
// regression test: the bucket was only checked before the repository call and
// charged after it, so N concurrent distinct unknown keys all passed the check
// (a reviewer measured 200 repository calls with a burst of 10) and the
// over-draw drove the bucket deeply negative, which then shed legitimate
// cache-missing keys for a long time.
func TestAuthenticateUnknownKeyBurstIsReservedBeforeLookup(t *testing.T) {
	f := newFixture(t)
	repo := &slowRepo{ApplicationRepository: f.store, delay: 20 * time.Millisecond}
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{
		Repository:       repo,
		Clock:            f.clock, // frozen: no refill during the run
		MaxUnknownPerSec: 5,       // burst = 10
	})
	require.NoError(t, err)

	const (
		burst  = 10
		probes = 200
	)
	var wg sync.WaitGroup
	errs := make([]error, probes)
	start := make(chan struct{})
	for i := 0; i < probes; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = auth.Authenticate(f.ctx, fmt.Sprintf("gl_prod_%032d", i))
		}(i)
	}
	close(start)
	wg.Wait()

	// The burst bounds the repository calls; one refilled token is tolerated.
	require.LessOrEqual(t, repo.callCount(), burst+2,
		"concurrent unknown keys must not exceed the burst of repository calls")
	busy := 0
	for i, err := range errs {
		if errors.Is(err, ingestiondomain.ErrAuthBusy) {
			busy++
			continue
		}
		require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized, "probe %d", i)
	}
	require.GreaterOrEqual(t, busy, probes-(burst+2), "the lookups beyond the burst must be shed")
}

// TestAuthenticateKnownKeysDoNotConsumeUnknownBudget checks that legitimate keys
// never drain the unknown-key bucket, even when every request misses the cache.
// The clock advances by just one positive TTL per request (0.05 token at 5/s),
// so an implementation that charged known keys would have shed long before the
// 500th lookup.
func TestAuthenticateKnownKeysDoNotConsumeUnknownBudget(t *testing.T) {
	f := newFixture(t)
	const positiveTTL = 10 * time.Millisecond
	auth := newAuth(t, f, application.AuthenticatorConfig{
		MaxUnknownPerSec: 5, // burst = 10
		PositiveTTL:      positiveTTL,
	})
	var keys []string
	for _, name := range []string{"a", "b", "c"} {
		_, pt := registerKey(t, f, name, nil)
		keys = append(keys, pt)
	}
	before := f.store.FindKeyByHashCalls()
	for i := 0; i < 500; i++ {
		// Expire the positive entry of the key we are about to present, so every
		// request reaches the repository.
		f.clock.Advance(positiveTTL)
		_, err := auth.Authenticate(f.ctx, keys[i%len(keys)])
		require.NoError(t, err, "legitimate lookup %d must not be shed", i)
	}
	require.GreaterOrEqual(t, f.store.FindKeyByHashCalls()-before, 500,
		"every lookup must have reached the repository")
}

// blockingRepo reads the row, then pauses until release is closed before handing
// the result back, so a test can invalidate the cache while the lookup that read
// the old state is still in flight.
type blockingRepo struct {
	domain.ApplicationRepository
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	calls   int
}

func (r *blockingRepo) FindKeyByHash(ctx context.Context, hash string) (domain.ApiKey, domain.Application, error) {
	r.mu.Lock()
	r.calls++
	r.mu.Unlock()
	// Read the row first, then block: the test releases after the revoke, so the
	// blocked lookup returns its pre-revocation (positive) result.
	key, app, err := r.ApplicationRepository.FindKeyByHash(ctx, hash)
	r.once.Do(func() { close(r.entered) })
	<-r.release
	return key, app, err
}

func (r *blockingRepo) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

// TestAuthenticateDoesNotCacheLookupThatOverlappedInvalidate is the stale-entry
// regression test: Invalidate only purged entries already in the map, so a lookup
// that started before a revoke could store its positive result afterwards and
// keep authenticating the revoked key on this node for up to positiveTTL.
func TestAuthenticateDoesNotCacheLookupThatOverlappedInvalidate(t *testing.T) {
	f := newFixture(t)
	app, pt := registerKey(t, f, "acme", nil)
	repo := &blockingRepo{
		ApplicationRepository: f.store,
		entered:               make(chan struct{}),
		release:               make(chan struct{}),
	}
	auth, err := application.NewAuthenticator(application.AuthenticatorConfig{
		Repository: repo,
		Clock:      f.clock,
	})
	require.NoError(t, err)

	type result struct {
		identity ingestiondomain.AppIdentity
		err      error
	}
	done := make(chan result, 1)
	go func() {
		identity, err := auth.Authenticate(f.ctx, pt)
		done <- result{identity: identity, err: err}
	}()
	<-repo.entered // the row was read (still positive) and the lookup is paused

	// The revoke's invalidator fires while the lookup is still in flight.
	key, _, err := f.store.FindKeyByHash(f.ctx, domain.HashAPIKey(pt))
	require.NoError(t, err)
	auth.Invalidate(app.ID)
	require.NoError(t, f.svc.RevokeKey(f.ctx, app.ID, key.ID))
	close(repo.release)

	res := <-done
	require.NoError(t, res.err, "the in-flight request still gets its own result")
	require.Equal(t, app.ID, res.identity.AppID)
	require.Zero(t, auth.CacheSize(), "a result computed before the invalidation must not be cached")

	// The revoked key therefore does not authenticate any more: the next request
	// goes to the repository and is rejected.
	_, err = auth.Authenticate(f.ctx, pt)
	require.ErrorIs(t, err, ingestiondomain.ErrUnauthorized)
	require.Equal(t, 2, repo.callCount())
}

// gatedRepo blocks every lookup until gate is closed and counts them, so the
// followers of a lookup can be lined up while the leader is still inside the
// repository.
type gatedRepo struct {
	domain.ApplicationRepository
	entered chan struct{}
	gate    chan struct{}
	calls   int32
}

func (r *gatedRepo) FindKeyByHash(ctx context.Context, hash string) (domain.ApiKey, domain.Application, error) {
	atomic.AddInt32(&r.calls, 1)
	r.entered <- struct{}{}
	<-r.gate
	return r.ApplicationRepository.FindKeyByHash(ctx, hash)
}

func (r *gatedRepo) callCount() int { return int(atomic.LoadInt32(&r.calls)) }
