package mcp

import (
	"sync"
	"time"
)

// rateLimiter is a fixed-window per-token limiter for tools/call (docs/mcp.md
// §4). A limit of 0 disables it. The window starts at the first request of a
// token and lasts one minute; the clock is injectable so tests are
// deterministic.
type rateLimiter struct {
	limit int

	mu      sync.Mutex
	windows map[string]window
}

// window is one token's current minute.
type window struct {
	start time.Time
	count int
}

// newRateLimiter returns the limiter for limit requests per minute (0 = off).
func newRateLimiter(limit int) *rateLimiter {
	return &rateLimiter{limit: limit, windows: make(map[string]window)}
}

// allow records one request of key at now. When the budget is exhausted it
// reports retryAfter in whole seconds (at least 1) and does not consume.
func (l *rateLimiter) allow(key string, now time.Time) (retryAfter int, ok bool) {
	if l == nil || l.limit <= 0 {
		return 0, true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	w, exists := l.windows[key]
	if !exists || !now.Before(w.start.Add(time.Minute)) {
		l.windows[key] = window{start: now, count: 1}
		return 0, true
	}
	if w.count >= l.limit {
		remaining := w.start.Add(time.Minute).Sub(now)
		secs := int(remaining.Seconds())
		if secs < 1 {
			secs = 1
		}
		return secs, false
	}
	w.count++
	l.windows[key] = w
	return 0, true
}
