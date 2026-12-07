package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wyeye/goLogs/server/internal/access/domain"
	ingestiondomain "github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Authentication cache defaults (docs/architecture.md §3.1: authentication is on
// the ingest hot path and must not hit MySQL per request).
const (
	// DefaultAuthPositiveTTL is how long a successful key lookup is cached.
	DefaultAuthPositiveTTL = 30 * time.Second
	// DefaultAuthNegativeTTL is how long a failed key lookup (unknown, revoked,
	// expired, disabled application) is cached.
	DefaultAuthNegativeTTL = 5 * time.Second
	// DefaultAuthMaxEntries bounds the number of cached key hashes.
	DefaultAuthMaxEntries = 10_000
	// DefaultAuthMaxUnknownPerSec is the sustained rate of unknown-key lookups
	// (well-formed keys that no application owns) a node answers from MySQL
	// before it starts shedding lookups. It bounds what a key-guessing flood can
	// cost the database; legitimate traffic only ever produces cache hits and
	// the occasional first lookup of a known key.
	DefaultAuthMaxUnknownPerSec = 100
	// DefaultUsageFlushInterval is how often last_used_us is persisted per key.
	// Successful authentications only update an in-memory map on the hot path;
	// a key is written at most once per interval (docs/api.md §6).
	DefaultUsageFlushInterval = 60 * time.Second
	// DefaultUsageMaxEntries bounds the pending last_used_us map. When it is full
	// a key that is not already pending is skipped instead of growing memory
	// without bound; the next authentication after a flush records it again.
	DefaultUsageMaxEntries = 10_000
)

// AuthenticatorConfig configures an Authenticator.
type AuthenticatorConfig struct {
	// Repository resolves key hashes (required).
	Repository domain.ApplicationRepository
	// Clock is the time source (default kernel.SystemClock).
	Clock kernel.Clock
	// PositiveTTL is the cache TTL of successful lookups (default 30s).
	PositiveTTL time.Duration
	// NegativeTTL is the cache TTL of failed lookups (default 5s).
	NegativeTTL time.Duration
	// MaxEntries bounds the cache (default 10000).
	MaxEntries int
	// MaxUnknownPerSec bounds the unknown-key lookups per second (default
	// DefaultAuthMaxUnknownPerSec; negative disables the limit). The burst is
	// twice the rate.
	MaxUnknownPerSec int
	// UsageFlushInterval is how often last_used_us is flushed (default
	// DefaultUsageFlushInterval).
	UsageFlushInterval time.Duration
	// UsageMaxEntries bounds the pending key-usage map (default
	// DefaultUsageMaxEntries).
	UsageMaxEntries int
	// Logger receives best-effort flush failures (default discard).
	Logger *slog.Logger
}

// authEntry is one cache entry: either a resolved identity (err == nil) or a
// remembered authentication failure. appID is set whenever it is known (always
// for successful lookups and for failures of an existing key) so that
// Invalidate(appID) can drop them.
type authEntry struct {
	identity  ingestiondomain.AppIdentity
	err       error
	appID     int64
	keyID     int64 // key id of a successful lookup, for last_used_us
	expires   time.Time
	expiresUS *int64 // key expiry, enforced exactly on cache hits
}

// Authenticator implements ingestion/domain.AppAuthenticator over the Access
// repository with a bounded in-process TTL cache keyed by the SHA-256 hash of the
// presented plaintext key.
//
// Consistency: a mutation on this node invalidates the entry immediately through
// Service's Invalidator hooks; other nodes keep serving the old answer until the
// entry expires (positive 30s, negative 5s). Failed lookups are cached too, so a
// revoked key stops working immediately on this node and within 5s elsewhere,
// while a hostile client hammering an invalid key costs at most one DB query per
// 5s per node.
type Authenticator struct {
	repo        domain.ApplicationRepository
	clock       kernel.Clock
	positiveTTL time.Duration
	negativeTTL time.Duration
	maxEntries  int
	logger      *slog.Logger
	usage       *usageTracker

	mu      sync.Mutex
	entries map[string]authEntry

	// invalidations counts Invalidate calls. A lookup that reads it before the
	// repository call compares it again when storing its result, so a value read
	// before an invalidation cannot resurrect the invalidated entry (a revoked
	// key would otherwise keep authenticating for positiveTTL on this node).
	invalidations atomic.Uint64

	// flights deduplicates concurrent repository lookups of the same key hash.
	flightMu sync.Mutex
	flights  map[string]*authFlight

	// unknown is the token bucket of unknown-key lookups.
	unknown unknownBucket
}

// authFlight is one in-progress repository lookup that concurrent requests of
// the same key share.
type authFlight struct {
	done     chan struct{}
	identity ingestiondomain.AppIdentity
	keyID    int64
	err      error
	// retry is set when the leader failed because its own context ended; the
	// followers then look the key up themselves.
	retry bool
}

// unknownBucket is a token bucket that is only drained by lookups that found no
// key. A lookup reserves a token before it goes to the repository and gives it
// back when a key was found, so only genuinely unknown keys consume budget.
type unknownBucket struct {
	mu     sync.Mutex
	rate   float64 // tokens per second; <= 0 disables the limit
	burst  float64
	tokens float64
	last   time.Time
}

// refillLocked tops the bucket up to now.
func (b *unknownBucket) refillLocked(now time.Time) {
	if b.last.IsZero() {
		b.tokens, b.last = b.burst, now
		return
	}
	if d := now.Sub(b.last); d > 0 {
		b.tokens += d.Seconds() * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
		b.last = now
	}
}

// take reserves one token for a lookup and reports whether the repository may be
// asked. Reserving before the lookup (instead of charging after it) is what
// bounds concurrency: N simultaneous unknown keys cannot all pass the check and
// only then drain the bucket deeply below zero, which would shed legitimate
// lookups for a long time.
func (b *unknownBucket) take(now time.Time) bool {
	if b.rate <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillLocked(now)
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// refund returns a reserved token after the lookup turned out not to be an
// unknown key (the key exists, whatever its state) or did not produce a verdict
// at all (infrastructure failure, panic). It is capped at the burst, so it cannot
// be used to gain budget.
func (b *unknownBucket) refund() {
	if b.rate <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tokens++
	if b.tokens > b.burst {
		b.tokens = b.burst
	}
}

var _ ingestiondomain.AppAuthenticator = (*Authenticator)(nil)

// NewAuthenticator validates the configuration and builds an empty cache.
func NewAuthenticator(cfg AuthenticatorConfig) (*Authenticator, error) {
	if cfg.Repository == nil {
		return nil, errors.New("access/application: nil application repository")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = kernel.SystemClock{}
	}
	positive := cfg.PositiveTTL
	if positive <= 0 {
		positive = DefaultAuthPositiveTTL
	}
	negative := cfg.NegativeTTL
	if negative <= 0 {
		negative = DefaultAuthNegativeTTL
	}
	maxEntries := cfg.MaxEntries
	if maxEntries <= 0 {
		maxEntries = DefaultAuthMaxEntries
	}
	rate := cfg.MaxUnknownPerSec
	if rate == 0 {
		rate = DefaultAuthMaxUnknownPerSec
	}
	flushInterval := cfg.UsageFlushInterval
	if flushInterval <= 0 {
		flushInterval = DefaultUsageFlushInterval
	}
	usageMaxEntries := cfg.UsageMaxEntries
	if usageMaxEntries <= 0 {
		usageMaxEntries = DefaultUsageMaxEntries
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	a := &Authenticator{
		repo:        cfg.Repository,
		clock:       clock,
		positiveTTL: positive,
		negativeTTL: negative,
		maxEntries:  maxEntries,
		logger:      logger,
		entries:     make(map[string]authEntry),
		flights:     make(map[string]*authFlight),
		usage: &usageTracker{
			repo:        cfg.Repository,
			clock:       clock,
			logger:      logger,
			interval:    flushInterval,
			maxEntries:  usageMaxEntries,
			pending:     make(map[int64]int64),
			lastFlushed: make(map[int64]int64),
		},
	}
	if rate > 0 {
		a.unknown = unknownBucket{rate: float64(rate), burst: float64(2 * rate)}
	}
	return a, nil
}

// Authenticate resolves a plaintext API key to the writing application. It returns
// ingestiondomain.ErrUnauthorized when the key is unknown, revoked or expired and
// ingestiondomain.ErrAppDisabled when the key is fine but its application is
// disabled (docs/protocol.md §4.2).
func (a *Authenticator) Authenticate(ctx context.Context, apiKey string) (ingestiondomain.AppIdentity, error) {
	if ctx == nil {
		return ingestiondomain.AppIdentity{}, errors.New("access/application: nil context")
	}
	// Reject malformed input without touching the cache or MySQL: only keys in
	// the shape GenerateAPIKey mints can exist, so everything else is answered
	// from the format check alone.
	if len(apiKey) == 0 || len(apiKey) > domain.MaxAPIKeyLen || !domain.ValidAPIKeyFormat(apiKey) {
		return ingestiondomain.AppIdentity{}, ingestiondomain.ErrUnauthorized
	}
	hash := domain.HashAPIKey(apiKey)
	for {
		now := a.clock.Now()
		if identity, keyID, err, ok := a.lookup(hash, now); ok {
			if err == nil && keyID > 0 {
				a.recordUsage(keyID, now.UnixMicro())
			}
			return identity, err
		}
		fl, leader := a.joinFlight(hash)
		if !leader {
			select {
			case <-fl.done:
			case <-ctx.Done():
				return ingestiondomain.AppIdentity{}, ctx.Err()
			}
			if fl.retry && ctx.Err() == nil {
				continue
			}
			if fl.err == nil && fl.keyID > 0 {
				a.recordUsage(fl.keyID, a.clock.Now().UnixMicro())
			}
			return cloneIdentity(fl.identity), fl.err
		}
		identity, keyID, err := a.runFlight(ctx, hash, fl)
		if err == nil && keyID > 0 {
			a.recordUsage(keyID, a.clock.Now().UnixMicro())
		}
		return cloneIdentity(identity), err
	}
}

// runFlight runs the leader's repository lookup and always publishes its result,
// including when load panics: a leaked flight would keep the followers of this
// key hash blocked until their contexts end and would keep the hash registered
// (so every later request for it would become a follower of a flight that never
// finishes). The panic is re-raised after the followers were released with an
// error, so a programming error stays visible to the caller.
func (a *Authenticator) runFlight(ctx context.Context, hash string, fl *authFlight) (ingestiondomain.AppIdentity, int64, error) {
	var (
		identity ingestiondomain.AppIdentity
		keyID    int64
		err      error
	)
	defer func() {
		if p := recover(); p != nil {
			a.finishFlight(hash, fl, ingestiondomain.AppIdentity{}, 0,
				fmt.Errorf("access: lookup api key panicked: %v", p))
			panic(p)
		}
		a.finishFlight(hash, fl, identity, keyID, err)
	}()
	identity, keyID, err = a.load(ctx, hash)
	return identity, keyID, err
}

// joinFlight returns the in-progress lookup of hash, or registers the caller as
// its leader.
func (a *Authenticator) joinFlight(hash string) (*authFlight, bool) {
	a.flightMu.Lock()
	defer a.flightMu.Unlock()
	if fl, ok := a.flights[hash]; ok {
		return fl, false
	}
	fl := &authFlight{done: make(chan struct{})}
	a.flights[hash] = fl
	return fl, true
}

// finishFlight publishes the leader's result to its followers.
func (a *Authenticator) finishFlight(hash string, fl *authFlight, identity ingestiondomain.AppIdentity, keyID int64, err error) {
	fl.identity, fl.keyID, fl.err = cloneIdentity(identity), keyID, err
	fl.retry = errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
	a.flightMu.Lock()
	delete(a.flights, hash)
	a.flightMu.Unlock()
	close(fl.done)
}

// load resolves a key through the repository and caches the outcome.
func (a *Authenticator) load(ctx context.Context, hash string) (ingestiondomain.AppIdentity, int64, error) {
	if !a.unknown.take(a.clock.Now()) {
		// A flood of unknown keys drained the bucket: shed the lookup instead of
		// letting an unauthenticated client drive MySQL. The error is retryable.
		return ingestiondomain.AppIdentity{}, 0, ingestiondomain.ErrAuthBusy
	}
	// The reservation belongs to one outcome only: the key really does not
	// exist. Everything else - a key that was found whatever its state, an
	// infrastructure failure and a panic from the repository or the cache - must
	// give it back, or repeated failures drain the bucket and legitimate
	// cache-missing lookups are shed with ErrAuthBusy. A defer keeps that
	// accounting in one place: it runs exactly once per reservation, also on the
	// panic path (which runFlight re-raises), and it cannot refund twice when the
	// panic happens after the outcome was already decided, e.g. inside store.
	keepReservation := false
	defer func() {
		if !keepReservation {
			a.unknown.refund()
		}
	}()
	// Snapshot the invalidation counter before asking the repository: a lookup
	// that overlaps an Invalidate (e.g. a revoke) must not cache its now stale
	// result afterwards.
	generation := a.invalidations.Load()
	key, app, err := a.repo.FindKeyByHash(ctx, hash)
	now := a.clock.Now()
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			a.store(hash, authEntry{err: ingestiondomain.ErrUnauthorized, expires: now.Add(a.negativeTTL)}, generation)
			// The reservation is spent: the key really is unknown. Flagged only
			// after store returned, so a panic inside it still refunds rather
			// than being mistaken for an unknown-key outcome.
			keepReservation = true
			return ingestiondomain.AppIdentity{}, 0, ingestiondomain.ErrUnauthorized
		}
		// Infrastructure failures are not cached: try again next request, with
		// the reservation returned (by the defer) so a MySQL outage cannot drain
		// the budget.
		return ingestiondomain.AppIdentity{}, 0, fmt.Errorf("access: lookup api key: %w", err)
	}
	// The key exists, so this was not an unknown-key lookup whatever its state;
	// the defer returns the reservation.
	if authErr := authenticateFailure(app, key, now.UnixMicro()); authErr != nil {
		a.store(hash, authEntry{err: authErr, appID: app.ID, keyID: key.ID, expires: now.Add(a.negativeTTL)}, generation)
		return ingestiondomain.AppIdentity{}, key.ID, authErr
	}
	identity := ingestiondomain.AppIdentity{
		AppID:           app.ID,
		AppName:         app.Name,
		QuotaDailyBytes: cloneInt64Ptr(app.QuotaDailyBytes),
		RateLimitBps:    cloneInt64Ptr(app.RateLimitBps),
	}
	a.store(hash, authEntry{identity: identity, appID: app.ID, keyID: key.ID, expires: now.Add(a.positiveTTL), expiresUS: cloneInt64Ptr(key.ExpiresUS)}, generation)
	return identity, key.ID, nil
}

// Invalidate drops every cached entry of an application (positive and negative)
// and bumps the invalidation counter, so an in-flight lookup that read the
// pre-invalidation state does not cache it again when it returns.
func (a *Authenticator) Invalidate(appID int64) {
	a.invalidations.Add(1)
	a.mu.Lock()
	defer a.mu.Unlock()
	for hash, e := range a.entries {
		if e.appID == appID {
			delete(a.entries, hash)
		}
	}
}

// CacheSize returns the number of cached entries (diagnostics and tests).
func (a *Authenticator) CacheSize() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.entries)
}

// authenticateFailure maps an aggregate authentication failure to the ingestion
// sentinels.
func authenticateFailure(app domain.Application, key domain.ApiKey, nowUS int64) error {
	err := app.CanAuthenticate(key, nowUS)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, domain.ErrAppDisabled):
		return ingestiondomain.ErrAppDisabled
	default:
		return ingestiondomain.ErrUnauthorized
	}
}

// lookup returns a cached result. It deletes expired entries on the way.
func (a *Authenticator) lookup(hash string, now time.Time) (ingestiondomain.AppIdentity, int64, error, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	e, ok := a.entries[hash]
	if !ok {
		return ingestiondomain.AppIdentity{}, 0, nil, false
	}
	entryExpired := !now.Before(e.expires)
	// A key expiry learnt at lookup time is enforced exactly, even on a cache
	// hit, so an expiring key never keeps authenticating because of the cache.
	keyExpired := e.expiresUS != nil && *e.expiresUS <= now.UnixMicro()
	if entryExpired || (e.err == nil && keyExpired) {
		delete(a.entries, hash)
		return ingestiondomain.AppIdentity{}, 0, nil, false
	}
	return cloneIdentity(e.identity), e.keyID, e.err, true
}

// store inserts an entry unless an Invalidate happened after generation was
// read, in which case the entry describes pre-invalidation state and must not be
// cached (the caller still returns it for the current request). The generation is
// compared under the cache lock, so an Invalidate cannot slip between the check
// and the insert. When the cache is full, expired entries go first and
// then the failure entries (negative results), so a flood of bogus keys can only
// evict other bogus keys and never the positive entries of the real
// applications; only a positive entry may evict arbitrary positive ones. A
// failure entry that finds the cache full of positive entries is not cached.
func (a *Authenticator) store(hash string, e authEntry, generation uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.invalidations.Load() != generation {
		return
	}
	if _, replace := a.entries[hash]; !replace && len(a.entries) >= a.maxEntries {
		// Pass the current time, like RuleSource does: the new entry's expiry is
		// in the future, so using it would classify every entry expiring before
		// now+ttl as expired and flush the whole cache on every insert at the
		// limit (HI-12).
		if !a.evictLocked(a.clock.Now(), e.err == nil) {
			return
		}
	}
	a.entries[hash] = e
}

// evictLocked makes room for one entry and reports whether it succeeded.
// Callers must hold a.mu. Go map iteration order is random, so victims within a
// class are arbitrary.
func (a *Authenticator) evictLocked(now time.Time, positive bool) bool {
	for hash, e := range a.entries {
		if !now.Before(e.expires) {
			delete(a.entries, hash)
		}
	}
	if len(a.entries) < a.maxEntries {
		return true
	}
	victims := len(a.entries)/8 + 1
	for hash, e := range a.entries {
		if victims == 0 {
			break
		}
		if e.err != nil {
			delete(a.entries, hash)
			victims--
		}
	}
	if len(a.entries) < a.maxEntries {
		return true
	}
	if !positive {
		return false
	}
	if victims < 1 {
		victims = 1
	}
	for hash := range a.entries {
		if victims <= 0 {
			break
		}
		delete(a.entries, hash)
		victims--
	}
	return len(a.entries) < a.maxEntries
}

// cloneIdentity copies the identity's quota pointers so cached values are never
// shared with callers.
func cloneIdentity(id ingestiondomain.AppIdentity) ingestiondomain.AppIdentity {
	id.QuotaDailyBytes = cloneInt64Ptr(id.QuotaDailyBytes)
	id.RateLimitBps = cloneInt64Ptr(id.RateLimitBps)
	return id
}

// cloneInt64Ptr copies an optional int64.
func cloneInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
