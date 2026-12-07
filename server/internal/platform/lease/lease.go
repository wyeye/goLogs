// Package lease implements distributed leases on Redis: owner-checked TTL keys
// used for singleton tasks, per-partition consumer election and snowflake node
// id claims (docs/architecture.md §2.2, §3.1.1; docs/decisions.md D-05, D-10).
//
// A lease is a pair of Redis keys that hold the owner name and a TTL, plus a
// random per-process instance token:
//
//	SET <prefix>lease:{<name>} <owner> NX PX <ttl>
//	SET <prefix>lease:{<name>}:i <instance> PX <ttl>
//
// The braces are a Redis Cluster hash tag: both keys of one lease map to the same
// slot, so the Lua scripts below — which check the owner and the instance token
// together — are valid on a cluster instead of failing with CROSSSLOT (HI-06).
// The tag wraps the lease name only, so different leases stay in different slots
// and a process never pays a hot-slot penalty for holding many partitions.
//
// The instance token means two processes that were configured with the same
// node.id (e.g. two containers of one StatefulSet) can no longer both believe
// they own the same lease: only the process instance that wrote the token may
// renew or release the lease (R1-014).
//
// Acquisition is one atomic script (owner key and instance key, both with the
// TTL), so it can never leave an owner-only key behind that nobody could renew
// or re-acquire before the TTL expires, and no cleanup path ever deletes a
// successor's key (HI-06). Renewal and release stay owner+instance-checked
// compare-and-set/delete, so a process that lost its lease (its TTL expired and
// somebody else took over) can never renew or delete the new owner's key.
package lease

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

var (
	// ErrNotAcquired is returned by Acquire when the lease is currently held by
	// another owner (or by another process instance of the same owner).
	ErrNotAcquired = errors.New("lease: not acquired")
	// ErrLost is returned when the lease is no longer owned by us: the TTL
	// expired and another owner took over, the key was deleted, or a renewal
	// failed.
	ErrLost = errors.New("lease: lost")
	// ErrNoFreeNodeID is returned by AllocateNodeID when all node ids in
	// [0, kernel.MaxNodeID] are taken.
	ErrNoFreeNodeID = errors.New("lease: no free snowflake node id")
)

const (
	// releaseTimeout bounds the best-effort release after RunWithLease/on
	// release of a node id, so a dead Redis cannot hang shutdown.
	releaseTimeout = 5 * time.Second
	// minInterval is the smallest ticker/renew interval we allow.
	minInterval = time.Millisecond
	// renewRetryMax caps the backoff between retries of a failed renewal.
	renewRetryMax = 2 * time.Second
	// instanceSuffix is appended to the lease key of the per-process instance
	// token. The lease key carries the hash tag, so the suffix stays in the same
	// Redis Cluster slot.
	instanceSuffix = ":i"
)

// hashTag wraps a lease name into a Redis Cluster hash tag. Every key of one
// lease is built from it, so the multi-key scripts below never hit CROSSSLOT.
func hashTag(name string) string { return "{" + name + "}" }

// acquireScript takes the lease atomically: SET NX (owner and instance, both with
// the TTL), or — when this process instance already owns it — just extend the
// TTLs. One script means the acquire is all-or-nothing: a failure cannot leave an
// owner-only key behind and there is no cleanup DEL that could delete a
// successor's lease (HI-06).
// KEYS[1] = lease key, KEYS[2] = instance key,
// ARGV[1] = owner, ARGV[2] = instance, ARGV[3] = ttl in milliseconds.
// Returns 1 (acquired), 2 (re-acquired by this instance), 0 (held by another
// owner), 3 (same owner without an instance token) or 4 (same owner, another
// process instance).
var acquireScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if not cur then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3])
  redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3])
  return 1
end
if cur ~= ARGV[1] then return 0 end
local inst = redis.call('GET', KEYS[2])
if not inst then return 3 end
if inst ~= ARGV[2] then return 4 end
redis.call('PEXPIRE', KEYS[1], ARGV[3])
redis.call('PEXPIRE', KEYS[2], ARGV[3])
return 2
`)

// renewScript extends the TTL of both keys only while both still hold our owner
// and instance token.
// KEYS[1] = lease key, KEYS[2] = instance key,
// ARGV[1] = owner, ARGV[2] = instance, ARGV[3] = ttl in milliseconds.
var renewScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if redis.call('GET', KEYS[2]) ~= ARGV[2] then return 0 end
redis.call('PEXPIRE', KEYS[1], ARGV[3])
redis.call('PEXPIRE', KEYS[2], ARGV[3])
return 1
`)

// releaseScript deletes both keys only while both still hold our owner and
// instance token (compare-and-delete): a lost lease is never deleted from under
// its new owner.
// KEYS[1] = lease key, KEYS[2] = instance key,
// ARGV[1] = owner, ARGV[2] = instance.
var releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if redis.call('GET', KEYS[2]) ~= ARGV[2] then return 0 end
return redis.call('DEL', KEYS[1], KEYS[2])
`)

// Lease is a handle to a held Redis lease.
type Lease struct {
	c           redis.UniversalClient
	key         string
	instanceKey string
	name        string
	owner       string
	instance    string
	ttl         time.Duration
}

// Name returns the lease name (for node ids: "node:<n>").
func (l *Lease) Name() string { return l.name }

// Owner returns the owner name stored in Redis.
func (l *Lease) Owner() string { return l.owner }

// Key returns the Redis key backing the lease.
func (l *Lease) Key() string { return l.key }

// InstanceKey returns the Redis key holding the per-process instance token. It
// shares the hash tag of Key, so both live in one Redis Cluster slot.
func (l *Lease) InstanceKey() string { return l.instanceKey }

// TTL returns the lease TTL used for renewals.
func (l *Lease) TTL() time.Duration { return l.ttl }

// Renew resets the TTL. It returns ErrLost when the key is gone or is now held
// by another owner or another process instance.
func (l *Lease) Renew(ctx context.Context) error {
	n, err := renewScript.Run(ctx, l.c, []string{l.key, l.instanceKey},
		l.owner, l.instance, l.ttl.Milliseconds()).Int64()
	if err != nil {
		return fmt.Errorf("lease: renew %q: %w", l.name, err)
	}
	if n == 0 {
		return fmt.Errorf("%w: %q is not owned by %q", ErrLost, l.name, l.owner)
	}
	return nil
}

// Release deletes the key when we still own it. It returns ErrLost when the
// lease was already lost (deleted or taken over).
func (l *Lease) Release(ctx context.Context) error {
	n, err := releaseScript.Run(ctx, l.c, []string{l.key, l.instanceKey},
		l.owner, l.instance).Int64()
	if err != nil {
		return fmt.Errorf("lease: release %q: %w", l.name, err)
	}
	if n == 0 {
		return fmt.Errorf("%w: %q is not owned by %q", ErrLost, l.name, l.owner)
	}
	return nil
}

// Manager acquires, renews and releases leases in one Redis keyspace.
type Manager struct {
	c        redis.UniversalClient
	k        redisx.Keys
	clock    kernel.Clock
	instance string
	log      *slog.Logger
}

// NewManager returns a Manager using the given Redis client and key builder. A
// nil clock means kernel.SystemClock. Every Manager gets a random per-process
// instance token, so two processes with the same node.id can no longer share a
// lease (R1-014).
func NewManager(c redis.UniversalClient, k redisx.Keys, clock kernel.Clock) *Manager {
	return NewManagerWithInstance(c, k, clock, newInstanceToken())
}

// NewManagerWithInstance is NewManager with an explicit instance token (tests
// and processes that resume a deliberately shared identity).
func NewManagerWithInstance(c redis.UniversalClient, k redisx.Keys, clock kernel.Clock, instance string) *Manager {
	if clock == nil {
		clock = kernel.SystemClock{}
	}
	if instance == "" {
		instance = newInstanceToken()
	}
	return &Manager{c: c, k: k, clock: clock, instance: instance}
}

// SetLogger installs the logger used to warn about a lease that is held by the
// same owner name from another process instance (two processes configured with
// the same node.id, which operators should fix).
func (m *Manager) SetLogger(log *slog.Logger) {
	if m == nil {
		return
	}
	m.log = log
}

// Instance returns the per-process instance token of this Manager.
func (m *Manager) Instance() string {
	if m == nil {
		return ""
	}
	return m.instance
}

// Clock returns the clock the manager schedules retries with.
func (m *Manager) Clock() kernel.Clock { return m.clock }

// LeaseKey returns the Redis key of the named lease:
// "<prefix>lease:{<name>}" (the braces are the Redis Cluster hash tag, HI-06).
func (m *Manager) LeaseKey(name string) string { return m.k.Join("lease", hashTag(name)) }

// NodeKey returns the Redis key of snowflake node id n: "<prefix>node:{<n>}"
// (docs/architecture.md §3.1.1). The braces keep the node lease and its instance
// token in one Redis Cluster slot.
func (m *Manager) NodeKey(n uint16) string {
	return m.k.Join("node", hashTag(strconv.Itoa(int(n))))
}

// Acquire tries to take the lease once. A lease held by this process instance is
// renewed and returned (a process may re-acquire its own lease). A lease held by
// the same owner name but a different process instance, or by another owner,
// yields ErrNotAcquired: two processes that happen to share a node.id must not
// both consume the same partition or mint ids for the same snowflake node
// (R1-014).
func (m *Manager) Acquire(ctx context.Context, name, owner string, ttl time.Duration) (*Lease, error) {
	if err := validate(name, owner, ttl); err != nil {
		return nil, err
	}
	l := m.newLease(m.LeaseKey(name), name, owner, ttl)
	if err := m.tryAcquire(ctx, l); err != nil {
		return nil, err
	}
	return l, nil
}

// newLease builds an instance-scoped lease handle.
func (m *Manager) newLease(key, name, owner string, ttl time.Duration) *Lease {
	return &Lease{
		c:           m.c,
		key:         key,
		instanceKey: key + instanceSuffix,
		name:        name,
		owner:       owner,
		instance:    m.instance,
		ttl:         ttl,
	}
}

// newNodeLease builds the lease of a snowflake node id.
func (m *Manager) newNodeLease(n uint16, owner string, ttl time.Duration) *Lease {
	return m.newLease(m.NodeKey(n), "node:"+strconv.Itoa(int(n)), owner, ttl)
}

// tryAcquire is Acquire on a pre-built lease handle (also used for node ids).
func (m *Manager) tryAcquire(ctx context.Context, l *Lease) error {
	// One atomic script touches both keys of the lease (same hash slot): the lease
	// is either taken with its TTL, extended when this process instance already
	// owns it, or left alone. No follow-up write can fail and no cleanup DEL can
	// delete a successor's key (HI-06).
	n, err := acquireScript.Run(ctx, m.c, []string{l.key, l.instanceKey},
		l.owner, l.instance, l.ttl.Milliseconds()).Int64()
	if err != nil {
		return fmt.Errorf("lease: acquire %q: %w", l.name, err)
	}
	switch n {
	case 1, 2:
		return nil // taken, or re-acquired by this process instance
	case 3:
		return fmt.Errorf("%w: %q is held by the same owner %q without an instance token",
			ErrNotAcquired, l.name, l.owner)
	case 4:
		// Same owner name, different process instance: another live process owns
		// the lease. Sharing it would break the one-consumer-per-partition
		// invariant or mint colliding snowflake ids.
		if m.log != nil {
			m.log.Warn("lease is held by another process instance of the same owner",
				"lease", l.name, "owner", l.owner, "hint", "node.id must be unique per process")
		}
		return fmt.Errorf("%w: %q is held by the same owner %q but another process instance",
			ErrNotAcquired, l.name, l.owner)
	}
	// Held by another owner: read it only to explain who.
	holder, err := m.c.Get(ctx, l.key).Result()
	if errors.Is(err, redis.Nil) {
		// The holder's TTL expired between the script and the GET. Report
		// contention; acquireWait retries and takes the lease then.
		return fmt.Errorf("%w: %q", ErrNotAcquired, l.name)
	}
	if err != nil {
		return fmt.Errorf("lease: acquire %q: %w", l.name, err)
	}
	return fmt.Errorf("%w: %q is held by %q", ErrNotAcquired, l.name, holder)
}

// RunWithLease acquires the lease, runs fn while renewing the lease every ttl/3
// and releases the lease afterwards. Acquisition is retried every ttl/2 until
// ctx is done. If a renewal fails or the lease is lost, the context passed to
// fn is cancelled and RunWithLease returns an error matching ErrLost once fn
// has returned.
func (m *Manager) RunWithLease(ctx context.Context, name, owner string, ttl time.Duration, fn func(context.Context) error) error {
	if err := validate(name, owner, ttl); err != nil {
		return err
	}
	if fn == nil {
		return errors.New("lease: nil fn")
	}
	l, err := m.acquireWait(ctx, name, owner, ttl)
	if err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu   sync.Mutex
		lost error
	)
	r := startRenewer(l, func(err error) {
		mu.Lock()
		lost = err
		mu.Unlock()
		cancel() // signal fn that the lease is gone
	})

	fnErr := fn(runCtx)
	cancel()
	r.Stop()

	mu.Lock()
	lostErr := lost
	mu.Unlock()

	// Best-effort release: the parent context may already be cancelled.
	rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	_ = l.Release(rctx)
	rcancel()

	switch {
	case lostErr != nil:
		return fmt.Errorf("%w: %q: %w", ErrLost, name, lostErr)
	case fnErr != nil:
		return fnErr
	case ctx.Err() != nil:
		return ctx.Err()
	}
	return nil
}

// RunWithLeaseLoop is RunWithLease for singleton background jobs: when the
// lease is lost (Redis failover, a long pause) fn is cancelled and the lease is
// acquired again after a short delay instead of returning ErrLost to the caller
// (which would take the whole process down). It returns when ctx is done, when
// fn fails for a reason other than a lost lease, or on a validation error.
func (m *Manager) RunWithLeaseLoop(ctx context.Context, name, owner string, ttl time.Duration, fn func(context.Context) error) error {
	for {
		err := m.RunWithLease(ctx, name, owner, ttl, fn)
		if !errors.Is(err, ErrLost) || ctx.Err() != nil {
			return err
		}
		if m.log != nil {
			m.log.Warn("lease lost; re-acquiring", "lease", name, "owner", owner, "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(ttl / 2):
		}
	}
}

// acquireWait blocks trying to acquire the lease until it succeeds or ctx is
// done. Retries every ttl/2.
//
// Every failure to acquire is transient and retried: the lease may be held by
// somebody else (ErrNotAcquired) or Redis may be briefly unavailable (failover,
// network blip). Returning a transient error here would end RunWithLeaseLoop and
// turn a Redis hiccup into a fatal supervisor error (M6).
func (m *Manager) acquireWait(ctx context.Context, name, owner string, ttl time.Duration) (*Lease, error) {
	retry := ttl / 2
	if retry < minInterval {
		retry = minInterval
	}
	for {
		l, err := m.Acquire(ctx, name, owner, ttl)
		if err == nil {
			return l, nil
		}
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
		if !errors.Is(err, ErrNotAcquired) && m.log != nil {
			// Do not log a contended lease on every ttl/2 (that is the normal
			// standby path), only infrastructure trouble.
			m.log.Warn("lease acquire failed; retrying",
				"lease", name, "owner", owner, "retry", retry, "error", err)
		}
		next := m.clock.Now().Add(retry)
		if serr := sleepCtx(ctx, next.Sub(m.clock.Now()), retry); serr != nil {
			return nil, serr
		}
	}
}

// sleepCtx waits for d (clamped to max) or until ctx is done.
func sleepCtx(ctx context.Context, d, max time.Duration) error {
	if d <= 0 || d > max {
		d = max
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// renewer refreshes one lease in the background.
type renewer struct {
	lease    *Lease
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

// startRenewer renews l every ttl/3 until Stop is called or the lease is lost.
// A renewal that fails for a transient reason (network blip, Redis failover,
// timeout) is retried with a short backoff until the lease would have expired
// anyway (last successful renewal + ttl); only ErrLost, or running out of that
// window, reports the lease as lost. onLost is called at most once, from the
// renewer goroutine; the renewer then exits.
func startRenewer(l *Lease, onLost func(error)) *renewer {
	r := &renewer{lease: l, stop: make(chan struct{}), done: make(chan struct{})}
	interval := l.ttl / 3
	if interval < minInterval {
		interval = minInterval
	}
	go func() {
		defer close(r.done)
		t := time.NewTicker(interval)
		defer t.Stop()
		lastOK := time.Now()
		for {
			select {
			case <-r.stop:
				return
			case <-t.C:
				err := r.renewWithRetry(&lastOK)
				if err != nil {
					if errors.Is(err, errRenewStopped) {
						return // Stop() during a transient outage: not a lost lease
					}
					if onLost != nil {
						onLost(err)
					}
					return
				}
			}
		}
	}()
	return r
}

// errRenewStopped marks a renewal loop that Stop ended while Redis was
// unavailable. It is not a lost lease and must never reach onLost (M6): a clean
// shutdown during a Redis blip has to stay a clean shutdown.
var errRenewStopped = errors.New("lease: renewal stopped")

// renewWithRetry renews once and retries transient failures until the lease
// deadline. It returns nil on success, ErrLost-wrapped errors immediately, the
// last error once the deadline passed, and errRenewStopped when Stop was called
// before the lease deadline (which is not a lost lease).
func (r *renewer) renewWithRetry(lastOK *time.Time) error {
	l := r.lease
	backoff := l.ttl / 10
	if backoff > 250*time.Millisecond {
		backoff = 250 * time.Millisecond
	}
	if backoff < minInterval {
		backoff = minInterval
	}
	maxBackoff := renewRetryMax
	if m := l.ttl / 3; m < maxBackoff && m >= backoff {
		maxBackoff = m
	}
	for {
		select {
		case <-r.stop:
			return errRenewStopped
		default:
		}
		remaining := l.ttl - time.Since(*lastOK)
		if remaining <= 0 {
			remaining = time.Millisecond
		}
		attemptTimeout := l.ttl / 3
		if attemptTimeout > remaining {
			attemptTimeout = remaining
		}
		if attemptTimeout < minInterval {
			attemptTimeout = minInterval
		}
		ctx, cancel := context.WithTimeout(context.Background(), attemptTimeout)
		err := l.Renew(ctx)
		cancel()
		if err == nil {
			*lastOK = time.Now()
			return nil
		}
		if errors.Is(err, ErrLost) || time.Since(*lastOK) >= l.ttl {
			return err
		}
		select {
		case <-r.stop:
			return errRenewStopped
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// Stop ends renewal and waits for the renewer goroutine to finish.
func (r *renewer) Stop() {
	r.stopOnce.Do(func() { close(r.stop) })
	<-r.done
}

func validate(name, owner string, ttl time.Duration) error {
	if name == "" {
		return errors.New("lease: empty lease name")
	}
	if owner == "" {
		return errors.New("lease: empty owner")
	}
	return validateTTL(ttl)
}

func validateTTL(ttl time.Duration) error {
	if ttl < minInterval {
		return errors.New("lease: ttl must be at least 1ms")
	}
	return nil
}

// newInstanceToken returns a random per-process instance token (16 hex chars).
func newInstanceToken() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		// crypto/rand cannot fail on any supported platform; fall back to a
		// time+pid value rather than panicking in a constructor.
		return strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + strconv.Itoa(os.Getpid())
	}
	return hex.EncodeToString(b)
}
