package application

import (
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// minBucketBytes is the minimum burst capacity of a rate bucket, so very small
// configured rates still allow a single small batch through.
const minBucketBytes = 4 << 10

// rateLimiter is the per-application, in-process token bucket on decompressed
// bytes (docs/architecture.md §3.2). It is deliberately per node: the exact,
// cross-node limit is the daily quota (Redis), the rate limit only protects a
// single collector from one noisy application.
type rateLimiter struct {
	clock kernel.Clock
	max   time.Duration

	mu      sync.Mutex
	buckets map[int64]*tokenBucket
}

// tokenBucket is the state of one application's bucket.
type tokenBucket struct {
	tokens   float64
	capacity float64
	last     time.Time
}

// newRateLimiter returns a rate limiter driven by the injected clock.
func newRateLimiter(clock kernel.Clock, maxRetryAfter time.Duration) *rateLimiter {
	return &rateLimiter{
		clock:   clock,
		max:     maxRetryAfter,
		buckets: make(map[int64]*tokenBucket),
	}
}

// refund returns n bytes to the bucket of an application (at most one bucket
// capacity), so a failed or partly stored append does not permanently consume
// rate-limit budget (R1-018).
func (l *rateLimiter) refund(appID int64, n int64) {
	if n <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.buckets[appID]
	if b == nil {
		return
	}
	b.tokens += float64(n)
	if b.capacity > 0 && b.tokens > b.capacity {
		b.tokens = b.capacity
	}
}

// allow reports whether n bytes may be ingested now. If not, the returned
// duration is how long the caller should wait (Retry-After). A non-positive
// rate means unlimited. The bucket holds one second of the rate
// (at least minBucketBytes), so a single request that is larger than the
// bucket can never be allowed and gets a full-refill hint.
func (l *rateLimiter) allow(appID int64, rateBps int64, n int64) (bool, time.Duration) {
	if rateBps <= 0 || n <= 0 {
		return true, 0
	}
	capacity := float64(rateBps)
	if capacity < minBucketBytes {
		capacity = minBucketBytes
	}
	rate := float64(rateBps)

	now := l.clock.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.buckets[appID]
	if b == nil {
		b = &tokenBucket{tokens: capacity, capacity: capacity, last: now}
		l.buckets[appID] = b
	}
	// The configured rate may change (admin API); the burst capacity follows it.
	b.capacity = capacity
	if b.tokens > capacity {
		b.tokens = capacity
	}
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens += elapsed * rate
		if b.tokens > capacity {
			b.tokens = capacity
		}
		b.last = now
	}
	if b.tokens >= float64(n) {
		b.tokens -= float64(n)
		return true, 0
	}
	needSeconds := (float64(n) - b.tokens) / rate
	wait := time.Duration(needSeconds * float64(time.Second))
	if wait < time.Second {
		wait = time.Second
	}
	if l.max > 0 && wait > l.max {
		wait = l.max
	}
	return false, wait
}
