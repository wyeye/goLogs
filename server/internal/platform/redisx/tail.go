package redisx

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Live Tail uses Redis Pub/Sub, one channel per service
// (`<prefix>tail:<service>`), plus a short-lived "watched" marker that lets the
// collector skip publishing for services nobody listens to
// (docs/architecture.md §3.1.1).
const (
	// DefaultWatchTTL is the lifetime of the per-service watch marker. The
	// Query API refreshes it while an SSE stream is open.
	DefaultWatchTTL = 30 * time.Second
	// DefaultWatchCacheTTL is how long a watch answer is cached locally, to
	// avoid a Redis round trip per record.
	DefaultWatchCacheTTL = time.Second
	// tailSubBuffer is the buffer of the message channel handed to the caller.
	tailSubBuffer = 64
	// DefaultWatchCacheEntries bounds the local watch cache so an application
	// that emits random service names cannot grow it without bound (R1-004).
	// Evicting an entry is harmless: the next IsWatched re-reads Redis.
	DefaultWatchCacheEntries = 4096
)

// TailMessage is one live-tail record published by the collector.
type TailMessage struct {
	// Service is the service the record belongs to.
	Service string
	// Payload is the opaque serialized record.
	Payload []byte
}

type watchEntry struct {
	watched bool
	expires time.Time
}

// Tail publishes and subscribes live-tail messages and tracks which services
// are being watched.
type Tail struct {
	client   redis.UniversalClient
	keys     Keys
	clock    kernel.Clock
	cacheTTL time.Duration
	// maxCache bounds the watch cache (default DefaultWatchCacheEntries).
	maxCache int

	mu    sync.Mutex
	cache map[string]watchEntry
}

// NewTail returns a Tail using the system clock.
func NewTail(client redis.UniversalClient, keys Keys) *Tail {
	return NewTailWithClock(client, keys, kernel.SystemClock{})
}

// NewTailWithClock returns a Tail with an injectable clock (tests use it to
// exercise the local watch cache deterministically).
func NewTailWithClock(client redis.UniversalClient, keys Keys, clock kernel.Clock) *Tail {
	if clock == nil {
		clock = kernel.SystemClock{}
	}
	return &Tail{
		client:   client,
		keys:     keys,
		clock:    clock,
		cacheTTL: DefaultWatchCacheTTL,
		maxCache: DefaultWatchCacheEntries,
		cache:    make(map[string]watchEntry),
	}
}

// SetWatchCacheEntries overrides the bound of the local watch cache (tests).
func (t *Tail) SetWatchCacheEntries(n int) {
	if n <= 0 {
		n = DefaultWatchCacheEntries
	}
	t.mu.Lock()
	t.maxCache = n
	t.trimLocked(t.clock.Now())
	t.mu.Unlock()
}

// WatchCacheLen reports how many services the local watch cache holds
// (observability/tests).
func (t *Tail) WatchCacheLen() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.cache)
}

// putLocked stores a watch answer and keeps the cache bounded: expired entries
// are dropped first, and if the cache is still full an arbitrary entry is
// evicted (the answer is cached for one second only, so a wrong eviction costs a
// single Redis EXISTS).
func (t *Tail) putLocked(service string, answer watchEntry, now time.Time) {
	if t.maxCache <= 0 {
		t.maxCache = DefaultWatchCacheEntries
	}
	if _, ok := t.cache[service]; !ok && len(t.cache) >= t.maxCache {
		t.trimLocked(now)
	}
	for len(t.cache) >= t.maxCache {
		for k := range t.cache {
			delete(t.cache, k)
			break
		}
	}
	t.cache[service] = answer
}

// trimLocked removes expired cache entries. Caller holds t.mu.
func (t *Tail) trimLocked(now time.Time) {
	for k, e := range t.cache {
		if !now.Before(e.expires) {
			delete(t.cache, k)
		}
	}
}

// Channel returns the Pub/Sub channel name for a service
// (`<prefix>tail:<service>`).
func (t *Tail) Channel(service string) string {
	return t.keys.Join("tail", service)
}

// WatchKey returns the watch marker key (`<prefix>tail:watch:<service>`).
func (t *Tail) WatchKey(service string) string {
	return t.keys.Join("tail", "watch", service)
}

// Publish sends payload to every subscriber of the service. Publishing with no
// subscriber is cheap and not an error; callers normally check IsWatched first
// to avoid the round trip entirely.
func (t *Tail) Publish(ctx context.Context, service string, payload []byte) error {
	if t == nil || t.client == nil {
		return errors.New("redisx: tail has no redis client")
	}
	if service == "" {
		return errors.New("redisx: empty tail service")
	}
	if _, err := t.client.Publish(ctx, t.Channel(service), payload).Result(); err != nil {
		return fmt.Errorf("redisx: publish tail %q: %w", service, err)
	}
	return nil
}

// publishChunk is the number of PUBLISH commands sent per pipeline round trip.
const publishChunk = 500

// PublishMany sends every payload to the subscribers of the service using
// pipelined PUBLISH commands (one round trip per publishChunk payloads instead
// of one per record). Payload order is preserved. It stops at the first failed
// round trip and returns that error; payloads of earlier chunks were published.
func (t *Tail) PublishMany(ctx context.Context, service string, payloads [][]byte) error {
	if t == nil || t.client == nil {
		return errors.New("redisx: tail has no redis client")
	}
	if service == "" {
		return errors.New("redisx: empty tail service")
	}
	channel := t.Channel(service)
	for start := 0; start < len(payloads); start += publishChunk {
		end := min(start+publishChunk, len(payloads))
		pipe := t.client.Pipeline()
		for _, p := range payloads[start:end] {
			pipe.Publish(ctx, channel, p)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("redisx: publish tail %q: %w", service, err)
		}
	}
	return nil
}

// Subscribe subscribes to the live tail of the given services. It returns a
// channel of messages together with a close function that must be called to
// release the connection; the channel is closed shortly after. The returned
// close function is idempotent.
func (t *Tail) Subscribe(ctx context.Context, services []string) (<-chan TailMessage, func() error, error) {
	if t == nil || t.client == nil {
		return nil, nil, errors.New("redisx: tail has no redis client")
	}
	if len(services) == 0 {
		return nil, nil, errors.New("redisx: subscribe needs at least one service")
	}
	channels := make([]string, 0, len(services))
	for _, service := range services {
		if service == "" {
			return nil, nil, errors.New("redisx: empty tail service")
		}
		channels = append(channels, t.Channel(service))
	}

	sub := t.client.Subscribe(ctx, channels...)
	// Establish the subscription before returning so connection failures are
	// reported to the caller instead of appearing as an endless empty stream.
	if _, err := sub.Receive(ctx); err != nil {
		_ = sub.Close()
		return nil, nil, fmt.Errorf("redisx: subscribe tail: %w", err)
	}

	out := make(chan TailMessage, tailSubBuffer)
	done := make(chan struct{})
	var once sync.Once
	closeFn := func() error {
		var err error
		once.Do(func() {
			close(done)
			err = sub.Close()
		})
		return err
	}

	go func() {
		defer close(out)
		messages := sub.Channel()
		for {
			select {
			case <-done:
				return
			case msg, ok := <-messages:
				if !ok {
					return
				}
				select {
				case out <- TailMessage{Service: t.serviceFromChannel(msg.Channel), Payload: []byte(msg.Payload)}:
				case <-done:
					return
				}
			}
		}
	}()
	return out, closeFn, nil
}

// MarkWatched records that a client is watching the service, extending the
// marker's TTL. The local cache is refreshed so this process sees its own write.
func (t *Tail) MarkWatched(ctx context.Context, service string, ttl time.Duration) error {
	if t == nil || t.client == nil {
		return errors.New("redisx: tail has no redis client")
	}
	if service == "" {
		return errors.New("redisx: empty tail service")
	}
	if ttl <= 0 {
		ttl = DefaultWatchTTL
	}
	if err := t.client.Set(ctx, t.WatchKey(service), 1, ttl).Err(); err != nil {
		return fmt.Errorf("redisx: mark watched %q: %w", service, err)
	}
	t.mu.Lock()
	t.putLocked(service, watchEntry{watched: true, expires: t.clock.Now().Add(t.cacheTTL)}, t.clock.Now())
	t.mu.Unlock()
	return nil
}

// IsWatched reports whether a client is watching the service. Answers are
// cached for DefaultWatchCacheTTL. Redis errors degrade to false (the collector
// then simply does not publish live tail), so the boolean return is enough.
func (t *Tail) IsWatched(ctx context.Context, service string) bool {
	if t == nil || t.client == nil || service == "" {
		return false
	}
	now := t.clock.Now()
	t.mu.Lock()
	if entry, ok := t.cache[service]; ok && now.Before(entry.expires) {
		watched := entry.watched
		t.mu.Unlock()
		return watched
	}
	t.mu.Unlock()

	n, err := t.client.Exists(ctx, t.WatchKey(service)).Result()
	if err != nil {
		return false
	}
	watched := n > 0
	t.mu.Lock()
	t.putLocked(service, watchEntry{watched: watched, expires: now.Add(t.cacheTTL)}, now)
	t.mu.Unlock()
	return watched
}

// serviceFromChannel maps a Pub/Sub channel back to its service name.
func (t *Tail) serviceFromChannel(channel string) string {
	return strings.TrimPrefix(channel, t.Channel(""))
}
