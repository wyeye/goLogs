package application

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// usageFlushTimeout bounds one best-effort last_used_us write. It keeps a slow
// MySQL from blocking the flusher (and therefore the graceful shutdown) for
// longer than the request path would tolerate.
const usageFlushTimeout = 5 * time.Second

// usageTracker records successful authentications in memory and persists them in
// throttled batches. Recording is a map write under one mutex (no I/O, no
// blocking); persistence happens on the flusher goroutine at most once per key
// per interval. A failed flush is logged and retried on the next interval, and
// it never changes the outcome of an Authenticate call.
type usageTracker struct {
	repo       domain.ApplicationRepository
	clock      kernel.Clock
	logger     *slog.Logger
	interval   time.Duration
	maxEntries int

	mu          sync.Mutex
	pending     map[int64]int64 // key id -> newest last-use time (UTC µs)
	lastFlushed map[int64]int64 // key id -> last persisted time (UTC µs)
}

// record remembers the newest last-use time of keyID. When the pending map is
// full, a key that is not already pending is skipped: this bounds memory and
// simply postpones its first write until after the next flush.
func (t *usageTracker) record(keyID, nowUS int64) {
	if t == nil || keyID <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if current, ok := t.pending[keyID]; ok {
		if nowUS > current {
			t.pending[keyID] = nowUS
		}
		return
	}
	if len(t.pending) >= t.maxEntries {
		return
	}
	t.pending[keyID] = nowUS
}

// flush persists the keys that were not persisted within the last interval. The
// pending entry is removed before the repository call, so a concurrent record
// during the call is not lost. The returned error is for diagnostics only.
func (t *usageTracker) flush(ctx context.Context) error {
	if t == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	nowUS := t.clock.Now().UnixMicro()
	intervalUS := t.interval.Microseconds()

	t.mu.Lock()
	if len(t.pending) == 0 {
		t.mu.Unlock()
		return nil
	}
	batch := make(map[int64]int64, len(t.pending))
	for keyID, at := range t.pending {
		if last, ok := t.lastFlushed[keyID]; ok && nowUS-last < intervalUS {
			continue
		}
		batch[keyID] = at
		delete(t.pending, keyID)
	}
	t.mu.Unlock()
	if len(batch) == 0 {
		return nil
	}

	err := t.repo.TouchKeys(ctx, batch)
	if err != nil {
		// Re-queue what could not be written so the next interval retries it.
		// The pending map stays bounded even when the repository is down for a
		// long time.
		t.mu.Lock()
		for keyID, at := range batch {
			if current, ok := t.pending[keyID]; ok {
				if at > current {
					t.pending[keyID] = at
				}
				continue
			}
			if len(t.pending) < t.maxEntries {
				t.pending[keyID] = at
			}
		}
		t.mu.Unlock()
		t.logger.Warn("access: last_used_us flush failed", "keys", len(batch), "error", err)
		return err
	}

	t.mu.Lock()
	for keyID := range batch {
		t.lastFlushed[keyID] = nowUS
	}
	// lastFlushed must not grow with every key ever seen: entries older than two
	// intervals no longer throttle anything.
	cutoff := nowUS - 2*intervalUS
	for keyID, at := range t.lastFlushed {
		if at < cutoff {
			delete(t.lastFlushed, keyID)
		}
	}
	t.mu.Unlock()
	return nil
}

// recordUsage queues one successful authentication. It never blocks on I/O and
// never returns an error.
func (a *Authenticator) recordUsage(keyID, nowUS int64) {
	if a == nil || a.usage == nil {
		return
	}
	a.usage.record(keyID, nowUS)
}

// FlushUsage persists the pending key-usage entries now. It is the shutdown hook
// (and a test seam); it still honours the per-key throttle.
func (a *Authenticator) FlushUsage(ctx context.Context) error {
	if a == nil || a.usage == nil {
		return nil
	}
	return a.usage.flush(ctx)
}

// RunUsageFlusher periodically flushes last_used_us until ctx is cancelled and
// performs one final flush on shutdown. It is meant to run under the process
// supervisor (cmd/golog-server).
func (a *Authenticator) RunUsageFlusher(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if a == nil || a.usage == nil {
		<-ctx.Done()
		return nil
	}
	ticker := time.NewTicker(a.usage.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), usageFlushTimeout)
			_ = a.FlushUsage(flushCtx)
			cancel()
			return nil
		case <-ticker.C:
			flushCtx, cancel := context.WithTimeout(ctx, usageFlushTimeout)
			_ = a.FlushUsage(flushCtx)
			cancel()
		}
	}
}
