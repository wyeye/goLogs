package segread

import (
	"container/list"
	"strings"
	"sync"
)

// DefaultSLRUProbationShare is the share of the SLRU budget that new entries may
// occupy before they are promoted (docs/perf-design.md §2 F2: probation 20% /
// protected 80%).
const DefaultSLRUProbationShare = 0.2

// SLRU is a byte- and entry-bounded segmented LRU cache: a scan-resistant
// replacement policy for the footer tiers (docs/perf-design.md §2 F2).
//
// A new entry always enters the PROBATION segment. A second access (a hit while
// the entry is in probation) promotes it to the PROTECTED segment, which is
// served first on eviction: eviction always takes the least recently used entry
// of probation, and only falls back to protected when probation is empty. A
// one-off scan over thousands of segments therefore only churns probation and
// leaves the protected hot set in place, which a plain LRU cannot do.
//
// Both bounds are configurable: an entry count and the summed entry size in
// bytes (a saturated footer Bloom is 2-3 MiB, so the count alone would let a few
// thousand entries pin gigabytes). The protected segment is capped at
// 1-ProbationShare of both budgets; a promotion that would exceed it demotes the
// least recently used protected entry back to probation instead of evicting it.
//
// SLRU is safe for concurrent use. The zero value is not usable; use NewSLRU.
type SLRU[V any] struct {
	mu        sync.Mutex
	capacity  int
	maxBytes  int64
	probation *list.List // front = most recently used
	protected *list.List
	entries   map[string]*list.Element

	bytes       int64
	probBytes   int64
	protBytes   int64
	probMaxLen  int
	protMaxLen  int
	protMaxByte int64

	// hits and misses are updated under mu so Len/Bytes/Stats are consistent.
	hits       int64
	misses     int64
	evictions  int64
	promotions int64
}

// slruEntry is one cached value.
type slruEntry[V any] struct {
	key       string
	value     V
	size      int64
	protected bool
}

// NewSLRU returns an empty cache bounded by capacity entries and maxBytes bytes.
// A capacity <= 0 means 1; a maxBytes <= 0 means "no byte bound".
func NewSLRU[V any](capacity int, maxBytes int64) *SLRU[V] {
	if capacity <= 0 {
		capacity = 1
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	c := &SLRU[V]{
		capacity:  capacity,
		maxBytes:  maxBytes,
		probation: list.New(),
		protected: list.New(),
		entries:   make(map[string]*list.Element, preallocHint(capacity)),
	}
	c.applyShares()
	return c
}

// preallocHint bounds the initial map allocation: a huge entry cap (the index tier
// is byte-bounded with a 1M-entry safety valve) must not allocate that map upfront.
func preallocHint(capacity int) int {
	if capacity > 1024 {
		return 1024
	}
	if capacity < 0 {
		return 0
	}
	return capacity
}

// applyShares derives the protected/probation caps from the budgets.
func (c *SLRU[V]) applyShares() {
	c.probMaxLen = c.probationCap(c.capacity)
	c.protMaxLen = max(c.capacity-c.probMaxLen, 1)
	if c.maxBytes > 0 {
		c.protMaxByte = c.maxBytes - c.probationCapBytes(c.maxBytes)
		if c.protMaxByte < 0 {
			c.protMaxByte = 0
		}
	}
}

// probationCap returns the number of entries that make up the probation share.
func (c *SLRU[V]) probationCap(n int) int {
	p := int(float64(n) * DefaultSLRUProbationShare)
	if p < 1 {
		p = 1
	}
	if p > n {
		p = n
	}
	return p
}

// probationCapBytes returns the byte budget of the probation share.
func (c *SLRU[V]) probationCapBytes(n int64) int64 {
	p := int64(float64(n) * DefaultSLRUProbationShare)
	if p < 0 {
		p = 0
	}
	return p
}

// Capacity returns the entry-count bound.
func (c *SLRU[V]) Capacity() int {
	if c == nil {
		return 0
	}
	return c.capacity
}

// MaxBytes returns the byte bound (0 = unbounded).
func (c *SLRU[V]) MaxBytes() int64 {
	if c == nil {
		return 0
	}
	return c.maxBytes
}

// Len returns the number of cached entries.
func (c *SLRU[V]) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// Bytes returns the summed size of the cached entries.
func (c *SLRU[V]) Bytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bytes
}

// ProbationLen returns the number of entries in the probation segment.
func (c *SLRU[V]) ProbationLen() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.probation.Len()
}

// ProtectedLen returns the number of entries in the protected segment.
func (c *SLRU[V]) ProtectedLen() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.protected.Len()
}

// Stats returns hits, misses, evictions and promotions since creation (or the
// last Reset).
func (c *SLRU[V]) Stats() (hits, misses, evictions, promotions int64) {
	if c == nil {
		return 0, 0, 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses, c.evictions, c.promotions
}

// Get returns the value stored under key and records the access. A hit in
// probation promotes the entry to protected.
func (c *SLRU[V]) Get(key string) (V, bool) {
	var zero V
	if c == nil || key == "" {
		return zero, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[key]
	if !ok {
		c.misses++
		return zero, false
	}
	c.hits++
	e := el.Value.(*slruEntry[V])
	if e.protected {
		c.protected.MoveToFront(el)
		return e.value, true
	}
	// Second access: promote to the protected segment (this is the "2" of 2Q).
	c.probation.Remove(el)
	c.probBytes -= e.size
	e.protected = true
	c.entries[e.key] = c.protected.PushFront(e)
	c.protBytes += e.size
	c.promotions++
	c.demoteLocked()
	return e.value, true
}

// Put stores value under key, evicting probation first when a bound is exceeded.
// Replacing an existing key keeps the entry in its segment. size is the accounted
// size of value (bytes); negative sizes are stored as 0.
func (c *SLRU[V]) Put(key string, value V, size int64) {
	if c == nil || key == "" {
		return
	}
	if size < 0 {
		size = 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[key]; ok {
		e := el.Value.(*slruEntry[V])
		if e.protected {
			c.protBytes += size - e.size
			c.protected.MoveToFront(el)
		} else {
			c.probBytes += size - e.size
			c.probation.MoveToFront(el)
		}
		c.bytes += size - e.size
		e.value, e.size = value, size
		c.trimLocked()
		return
	}
	e := &slruEntry[V]{key: key, value: value, size: size}
	el := c.probation.PushFront(e)
	c.entries[key] = el
	c.bytes += size
	c.probBytes += size
	c.trimLocked()
}

// Delete drops key and returns whether it was cached.
func (c *SLRU[V]) Delete(key string) bool {
	if c == nil || key == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[key]
	if !ok {
		return false
	}
	c.removeLocked(el)
	return true
}

// DeletePrefix drops every entry whose key starts with prefix and returns the
// number of removed entries. It is the segment-scoped drop of the index tier
// (its keys are "<segment>\x00t" and "<segment>\x00b<block>").
func (c *SLRU[V]) DeletePrefix(prefix string) int {
	if c == nil || prefix == "" {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var victims []*list.Element
	for key, el := range c.entries {
		if strings.HasPrefix(key, prefix) {
			victims = append(victims, el)
		}
	}
	for _, el := range victims {
		c.removeLocked(el)
	}
	return len(victims)
}

// Reset drops every entry and zeroes the counters.
func (c *SLRU[V]) Reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.probation.Init()
	c.protected.Init()
	c.entries = make(map[string]*list.Element, preallocHint(c.capacity))
	c.bytes, c.probBytes, c.protBytes = 0, 0, 0
	c.hits, c.misses, c.evictions, c.promotions = 0, 0, 0, 0
}

// removeLocked drops one entry and fixes the accounting. c.mu must be held.
func (c *SLRU[V]) removeLocked(el *list.Element) {
	if el == nil {
		return
	}
	e := el.Value.(*slruEntry[V])
	if e.protected {
		c.protected.Remove(el)
		c.protBytes -= e.size
	} else {
		c.probation.Remove(el)
		c.probBytes -= e.size
	}
	c.bytes -= e.size
	delete(c.entries, e.key)
}

// demoteLocked moves the least recently used protected entries back to probation
// while the protected segment exceeds its share of either budget. It never drops
// data (an entry demoted to probation is still cached) and it is what keeps the
// probation/protected ratio at 20/80 under a promotion burst.
func (c *SLRU[V]) demoteLocked() {
	for c.protected.Len() > 1 &&
		(c.protected.Len() > c.protMaxLen || (c.maxBytes > 0 && c.protBytes > c.protMaxByte)) {
		back := c.protected.Back()
		e := back.Value.(*slruEntry[V])
		c.protected.Remove(back)
		c.protBytes -= e.size
		e.protected = false
		c.entries[e.key] = c.probation.PushFront(e)
		c.probBytes += e.size
	}
}

// trimLocked enforces both total bounds: evict the least recently used probation
// entry first, and fall back to protected only when probation is empty. The
// newest entry always stays (a single entry larger than the whole budget is still
// cached, exactly like the plain LRU it replaces).
func (c *SLRU[V]) trimLocked() {
	over := func() bool {
		if len(c.entries) > c.capacity {
			return true
		}
		return c.maxBytes > 0 && c.bytes > c.maxBytes
	}
	for over() && len(c.entries) > 1 {
		var victim *list.Element
		if c.probation.Len() > 0 {
			victim = c.probation.Back()
		} else {
			victim = c.protected.Back()
		}
		c.removeLocked(victim)
		c.evictions++
	}
}
