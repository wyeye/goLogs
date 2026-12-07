package application

import (
	"context"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// statsRefreshTimeout bounds one shared buffer stats refresh. The refresh runs
// detached from the request context (context.WithoutCancel), so it needs its own
// deadline to keep a hung Redis call from blocking every later request.
const statsRefreshTimeout = 5 * time.Second

// backpressure rejects new batches while the durable buffer is saturated
// (docs/architecture.md §3.2): any partition with more than MaxPartitionLen
// entries, or a Redis instance whose used memory exceeds the configured share,
// makes the collector answer 429 backpressure so SDKs back off instead of
// filling Redis.
//
// buffer.Stats is cached for StatsTTL (≤1s) because it costs several Redis round
// trips and must not be issued per request.
type backpressure struct {
	buf             buffer.Buffer
	maxPartitionLen int64
	memoryRatio     float64
	ttl             time.Duration
	clock           kernel.Clock

	mu         sync.Mutex
	stats      buffer.Stats
	fetched    time.Time
	valid      bool
	refreshing chan struct{} // non-nil while one shared refresh is in flight
}

// newBackpressure returns a backpressure checker. maxPartitionLen < 0 disables
// the length check, memoryRatio <= 0 disables the memory check.
func newBackpressure(buf buffer.Buffer, maxPartitionLen int, memoryRatio float64, ttl time.Duration, clock kernel.Clock) *backpressure {
	return &backpressure{
		buf:             buf,
		maxPartitionLen: int64(maxPartitionLen),
		memoryRatio:     memoryRatio,
		ttl:             ttl,
		clock:           clock,
	}
}

// overloaded reports whether the collector should reject new batches. Buffer
// stats errors are treated as "not overloaded": if Redis is really down the
// append will fail with 503, which is the more accurate answer.
func (b *backpressure) overloaded(ctx context.Context) bool {
	st, ok := b.current(ctx)
	if !ok {
		return false
	}
	if b.maxPartitionLen >= 0 {
		for _, p := range st.Partitions {
			if p.Len > b.maxPartitionLen {
				return true
			}
		}
	}
	if b.memoryRatio > 0 && st.MaxMemoryBytes > 0 {
		if float64(st.UsedMemoryBytes)/float64(st.MaxMemoryBytes) > b.memoryRatio {
			return true
		}
	}
	return false
}

// current returns the cached stats, refreshing them when older than the TTL.
// At most one refresh is in flight: callers that find a refresh running either
// use the still-valid stale value or wait for that refresh, instead of starting
// their own (which would turn every request after the TTL into ~33 Redis round
// trips).
func (b *backpressure) current(ctx context.Context) (buffer.Stats, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	now := b.clock.Now()
	b.mu.Lock()
	if b.valid && now.Sub(b.fetched) < b.ttl {
		st := b.stats
		b.mu.Unlock()
		return st, true
	}
	if b.refreshing != nil {
		if b.valid {
			// A stale value is better than making every caller wait for the
			// shared refresh: the refresh will update the cache when it finishes.
			st := b.stats
			b.mu.Unlock()
			return st, true
		}
		wait := b.refreshing
		b.mu.Unlock()
		select {
		case <-wait:
			b.mu.Lock()
			st, ok := b.stats, b.valid
			b.mu.Unlock()
			return st, ok
		case <-ctx.Done():
			return buffer.Stats{}, false
		}
	}
	wait := make(chan struct{})
	b.refreshing = wait
	b.mu.Unlock()

	// The refresh is shared by every request, so it must not be cancelled by the
	// one caller that happened to trigger it: a disconnecting client used to
	// poison the cache for everybody by making Stats fail with context.Canceled.
	refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), statsRefreshTimeout)
	st, err := b.buf.Stats(refreshCtx)
	cancel()

	callerDone := ctx.Err() != nil
	b.mu.Lock()
	b.refreshing = nil
	if err == nil {
		b.stats = st
		b.fetched = b.clock.Now()
		b.valid = true
	} else if !callerDone {
		// A genuine stats failure invalidates the cache; an error caused by the
		// triggering caller's cancellation must not.
		b.valid = false
	}
	result, ok := b.stats, b.valid
	close(wait)
	b.mu.Unlock()
	if err != nil {
		return buffer.Stats{}, false
	}
	return result, ok
}
