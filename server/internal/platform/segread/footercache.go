package segread

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// DefaultFooterCacheSize is the default number of footers kept in memory. A
// footer's summary tier is a few hundred bytes to a few hundred kilobytes (block
// table plus Bloom descriptors), so a couple of thousand entries fit comfortably
// in the query process.
const DefaultFooterCacheSize = 2048

// DefaultFooterCacheBytes bounds the estimated heap of the SUMMARY tier
// (query.footer_cache_bytes). The entry count alone is not a memory bound, and
// the tier now holds only the metadata, the block table and the segment-level
// trace Bloom, so it fits several times more segments than the whole-footer cache
// it replaces (docs/perf-design.md §2 F2).
const DefaultFooterCacheBytes = int64(256) << 20

// DefaultFooterIndexCacheBytes bounds the estimated heap of the INDEX tier: the
// segment token Blooms (up to 2 MiB each) and the per-block trace Blooms
// (query.footer_index_cache_bytes).
const DefaultFooterIndexCacheBytes = int64(128) << 20

// DefaultFooterIndexCacheEntries bounds the entry count of the index tier. The
// byte budget is what really bounds that tier (a bloom is KiBs, the budget is
// 128 MiB); the count only stops a pathological stream of tiny entries from
// growing the map without bound.
const DefaultFooterIndexCacheEntries = 1 << 20

// Tier names of the tier-qualified footer cache metrics
// (golog_footer_cache_{hits,misses}_total{tier}, golog_footer_cache_bytes{tier},
// golog_footer_cache_entries{tier}).
const (
	// TierSummary is the always-cached tier: Meta, block table, segment trace Bloom.
	TierSummary = "summary"
	// TierIndex is the lazily loaded tier: token Bloom and per-block trace Blooms.
	TierIndex = "index"
)

// DefaultLoadTimeout bounds one underlying footer load (F1). It is deliberately
// detached from the callers' contexts: one caller cancelling its query must not
// fail the other callers waiting for the same segment.
const DefaultLoadTimeout = 30 * time.Second

// DefaultNegativeTTL is how long a classified footer failure (not_found,
// corrupt, not_glseg, unsupported_version) is remembered and returned without
// another GET. A segment deleted by the Janitor must not be re-fetched by every
// concurrent query in that window.
const DefaultNegativeTTL = 30 * time.Second

// maxNegativeEntries bounds the negative cache; the oldest entry is evicted
// first.
const maxNegativeEntries = 4096

// ErrFooterLoadTimeout is returned to every waiter of a footer load whose own
// detached load deadline (SetLoadTimeout) expired (D2). It is deliberately NOT a
// context error: errors.Is(err, context.DeadlineExceeded) and
// errors.Is(err, context.Canceled) are both false, so a stalled GET does not look
// like a caller cancellation. The caller's context is still alive, so
// SkipTracker.Skip treats the segment as a skippable read failure (reason
// "read", golog_cold_segment_error_total{reason="read"}) instead of aborting the
// whole query.
var ErrFooterLoadTimeout = errors.New("footer load timed out")

// Acquirer is the optional I/O admission hook of FooterCache.Load (D4). It takes
// one admission — normally one slot of the process-wide segread.Gate, together
// with the query's own share — and returns the release function that must be
// called exactly once after the underlying reads finished.
type Acquirer func(ctx context.Context) (func(), error)

// LoadOpts holds the optional per-call settings of FooterCache.Load.
type LoadOpts struct {
	// Acquire, when non-nil, is called by the flight LEADER only, immediately
	// before the real object-store reads (the footer range GET and the concurrent
	// 16-byte header GET, together = ONE admission), and its release function is
	// called right after them. Followers waiting on the flight and cache hits
	// never call it, so N concurrent loads of one stalled segment consume ONE
	// process-wide slot instead of N (docs/perf-design.md §3 Q2, D4).
	//
	// An error from Acquire aborts the load and is returned unchanged to the
	// leader and to every follower (so a busy gate stays ErrGateBusy for the whole
	// flight and SkipTracker still aborts the query). The chosen policy is to
	// PROPAGATE the admission failure instead of retrying once as the new leader:
	// the gate rejected the query for lack of process-wide capacity, and a retry
	// would only queue again behind the same load. Admission failures are never
	// negative-cached and never reported to the Observer as a load.
	Acquire Acquirer
	// NeedIndex tells Load that the caller will prune with the INDEX tier (a
	// keyword or trace query sets it). The footer GET already contains the Blooms
	// when the manifest carries footer_len, so the cache keeps them from that SAME
	// read — no extra GET later — and deposits them into the index tier. With
	// NeedIndex=false the cache parses the summary tier only and drops the Bloom
	// bytes; a later keyword/trace query fetches exactly the Bloom it needs with
	// one ranged GET (docs/perf-design.md §2 F2).
	NeedIndex bool
}

// loadOptions merges the variadic LoadOpts of one Load call.
func loadOptions(opts []LoadOpts) LoadOpts {
	var o LoadOpts
	for _, opt := range opts {
		if opt.NeedIndex {
			o.NeedIndex = true
		}
		if opt.Acquire != nil {
			o.Acquire = opt.Acquire
		}
	}
	return o
}

// admit runs the optional I/O admission. A nil hook admits unconditionally
// (release is nil).
func (o LoadOpts) admit(ctx context.Context) (release func(), err error) {
	if o.Acquire == nil {
		return nil, nil
	}
	return o.Acquire(ctx)
}

// loadOptsCtxKey carries the LoadOpts of one query through its context, so a
// lazy index-tier Bloom load takes the same per-query share and the same
// process-wide gate slot as the footer loads of that query.
type loadOptsCtxKey struct{}

// WithLoadOpts returns a context that carries o for the lazy index-tier loads of
// one query (Footer.MayContainAllTokensCtx / Footer.SelectBlocksCtx): the ranged
// Bloom GET is admitted through o.Acquire exactly like a footer GET, and the gate
// slot is held only for that GET (docs/perf-design.md §2 F2).
func WithLoadOpts(ctx context.Context, o LoadOpts) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, loadOptsCtxKey{}, o)
}

// LoadOptsFrom returns the LoadOpts carried by ctx (the zero value when none).
func LoadOptsFrom(ctx context.Context) LoadOpts {
	if ctx == nil {
		return LoadOpts{}
	}
	if o, ok := ctx.Value(loadOptsCtxKey{}).(LoadOpts); ok {
		return o
	}
	return LoadOpts{}
}

// negativeKey identifies one remembered failure. The classification of a footer
// read depends on the caller-supplied size: a stale tiny StoredBytes makes the
// object "too small" (not_glseg) while the real object is fine, so the size is
// part of the key and such an entry can never poison a correct Load of the same
// id (D3). footerLen is NOT part of the key: a wrong hint cannot produce a
// cacheable error (ReadFooter falls back to the speculative path), so the hint
// cannot influence the classification.
type negativeKey struct {
	id   string
	size int64
}

// Observer receives the F1 footer-load statistics. Implementations must be
// safe for concurrent use and must not call back into the cache.
type Observer interface {
	// OnLoad reports one underlying footer load: the number of range GETs, the
	// bytes requested, the wall time, and shared=true when more than one caller
	// waited for this load (singleflight joined at least one other caller).
	OnLoad(gets int, bytes int64, elapsed time.Duration, shared bool)
	// OnNegativeHit reports one footer read that was answered from the negative
	// cache instead of the object store.
	OnNegativeHit()
}

// TierObserver receives the tier-qualified counters of the layered footer cache
// (golog_footer_cache_{hits,misses}_total{tier}) and the lazy index-tier loads
// (golog_footer_index_lazy_loads_total). Implementations must be safe for
// concurrent use and must not call back into the cache.
type TierObserver interface {
	// OnTierHit reports one hit of the given tier (TierSummary/TierIndex).
	OnTierHit(tier string)
	// OnTierMiss reports one miss of the given tier.
	OnTierMiss(tier string)
	// OnIndexLazyLoad reports one Bloom fetched by a lazy index-tier load.
	OnIndexLazyLoad()
}

// TierStat is one tier's snapshot (metrics and tests).
type TierStat struct {
	// Hits and Misses count Get calls since creation (or the last Reset).
	Hits, Misses int64
	// Evictions and Promotions count SLRU decisions.
	Evictions, Promotions int64
	// Bytes is the estimated heap of the tier, Entries its entry count.
	Bytes   int64
	Entries int
	// Capacity is the entry-count bound of the summary tier (0 for the index
	// tier, which is bounded by bytes only).
	Capacity int
}

// FooterCacheConfig configures a FooterCache (docs/perf-design.md §2 F2).
type FooterCacheConfig struct {
	// Capacity is the entry-count bound of the summary tier (default
	// DefaultFooterCacheSize).
	Capacity int
	// SummaryBytes is the byte bound of the summary tier (default
	// DefaultFooterCacheBytes).
	SummaryBytes int64
	// IndexBytes is the byte bound of the index tier (default
	// DefaultFooterIndexCacheBytes).
	IndexBytes int64
	// IndexEntries is the entry-count bound of the index tier (default
	// DefaultFooterIndexCacheEntries).
	IndexEntries int
	// Disk, when non-nil, is the optional on-disk L2 (query.footer_disk_cache_dir).
	Disk *DiskCache
	// LoadTimeout bounds one underlying load (0 = DefaultLoadTimeout).
	LoadTimeout time.Duration
	// NegativeTTL is the negative cache TTL (0 = DefaultNegativeTTL).
	NegativeTTL time.Duration
	// Clock replaces the cache clock (tests).
	Clock func() time.Time
	// Observer receives the F1 load statistics.
	Observer Observer
	// TierObserver receives the tier-qualified counters.
	TierObserver TierObserver
	// Logger receives the disk L2 diagnostics (default slog from the DiskCache).
	Logger LoggerFunc
}

// LoggerFunc is the subset of *slog.Logger the cache needs (it keeps segread free
// of a logging dependency in tests).
type LoggerFunc func(msg string, args ...any)

// FooterCache is a concurrency-safe, tiered, scan-resistant cache of parsed
// segment footers keyed by segment id. Segments are immutable, so a cached footer
// never goes stale; the cache is only bounded to keep memory predictable.
//
// The summary tier (Meta, block table, segment trace Bloom) is always cached; the
// index tier (token Bloom, per-block trace Blooms) has its own budget and is
// either deposited by a load that already carried it (LoadOpts.NeedIndex) or
// lazily fetched Bloom by Bloom with one ranged GET (docs/perf-design.md §2 F2).
// Both tiers use an SLRU (probation 20% / protected 80%), so a one-off scan over
// thousands of segments cannot evict the hot set.
//
// Load also collapses concurrent loads of one segment into a single read
// (singleflight) and remembers quickly-classified failures for a short TTL
// (negative cache). The zero value is not usable; use NewFooterCache,
// NewFooterCacheBytes or NewFooterCacheConfig. A nil *FooterCache is valid and
// means "no caching" (Load always reads).
// indexItem holds one cached entry of the index tier: either a per-block trace
// Bloom or a segment's block-level hashed inverted TokenIndex.
type indexItem struct {
	bloom  *textindex.Bloom
	tokIdx *glseg.TokenIndex
}

type FooterCache struct {
	mu       sync.Mutex
	capacity int
	maxBytes int64
	summary  *SLRU[*glseg.Footer]
	index    *SLRU[indexItem]
	hits     atomic.Int64
	misses   atomic.Int64

	// F1 fields (all guarded by mu, except the atomics).
	loadTimeout  time.Duration
	negativeTTL  time.Duration
	now          func() time.Time
	observer     Observer
	tierObserver TierObserver
	disk         *DiskCache
	log          LoggerFunc
	flights      map[string]*loadCall
	bloomFlights map[string]*bloomCall
	negative     map[negativeKey]*negativeEntry // front = most recently failed
	negOrder     []negativeKey                  // insertion order, oldest first
}

// loadCall is one in-flight singleflight load of a segment id. done is closed
// when footer/err are final; waiters counts the callers that joined (the
// initiating caller included).
type loadCall struct {
	done    chan struct{}
	footer  *glseg.Footer
	err     error
	waiters int
}

// bloomCall is one in-flight singleflight load of one index-tier item (block
// trace Bloom or segment TokenIndex).
type bloomCall struct {
	done    chan struct{}
	item    indexItem
	err     error
	waiters int
}

// negativeEntry is one remembered failure of one (id, size) pair.
type negativeEntry struct {
	key negativeKey
	err error
	at  time.Time
}

// NewFooterCache returns an empty cache holding at most capacity footers. A
// capacity <= 0 means DefaultFooterCacheSize.
func NewFooterCache(capacity int) *FooterCache {
	return NewFooterCacheBytes(capacity, DefaultFooterCacheBytes)
}

// NewFooterCacheBytes returns an empty cache whose summary tier is bounded by
// BOTH the number of footers and their estimated heap size
// (glseg.Footer.SummaryBytes); the index tier gets the default budget. A
// maxBytes <= 0 means DefaultFooterCacheBytes. The most recently inserted footer
// is always kept, even when it alone exceeds maxBytes.
func NewFooterCacheBytes(capacity int, maxBytes int64) *FooterCache {
	return NewFooterCacheConfig(FooterCacheConfig{Capacity: capacity, SummaryBytes: maxBytes})
}

// NewFooterCacheConfig returns an empty tiered footer cache.
func NewFooterCacheConfig(cfg FooterCacheConfig) *FooterCache {
	capacity := cfg.Capacity
	if capacity <= 0 {
		capacity = DefaultFooterCacheSize
	}
	summaryBytes := cfg.SummaryBytes
	if summaryBytes <= 0 {
		summaryBytes = DefaultFooterCacheBytes
	}
	indexBytes := cfg.IndexBytes
	if indexBytes <= 0 {
		indexBytes = DefaultFooterIndexCacheBytes
	}
	indexEntries := cfg.IndexEntries
	if indexEntries <= 0 {
		indexEntries = DefaultFooterIndexCacheEntries
	}
	loadTimeout := cfg.LoadTimeout
	if loadTimeout <= 0 {
		loadTimeout = DefaultLoadTimeout
	}
	negTTL := cfg.NegativeTTL
	if cfg.NegativeTTL == 0 {
		negTTL = DefaultNegativeTTL
	}
	now := cfg.Clock
	if now == nil {
		now = time.Now
	}
	return &FooterCache{
		capacity:     capacity,
		maxBytes:     summaryBytes,
		summary:      NewSLRU[*glseg.Footer](capacity, summaryBytes),
		index:        NewSLRU[indexItem](indexEntries, indexBytes),
		loadTimeout:  loadTimeout,
		negativeTTL:  negTTL,
		now:          now,
		observer:     cfg.Observer,
		tierObserver: cfg.TierObserver,
		disk:         cfg.Disk,
		log:          cfg.Logger,
		flights:      make(map[string]*loadCall, 16),
		bloomFlights: make(map[string]*bloomCall, 16),
		negative:     make(map[negativeKey]*negativeEntry, 64),
	}
}

// Capacity returns the maximum number of cached summary footers.
func (c *FooterCache) Capacity() int {
	if c == nil {
		return 0
	}
	return c.capacity
}

// SummaryMaxBytes returns the byte bound of the summary tier.
func (c *FooterCache) SummaryMaxBytes() int64 {
	if c == nil {
		return 0
	}
	return c.summary.MaxBytes()
}

// IndexMaxBytes returns the byte bound of the index tier.
func (c *FooterCache) IndexMaxBytes() int64 {
	if c == nil {
		return 0
	}
	return c.index.MaxBytes()
}

// Len returns the number of cached summary footers.
func (c *FooterCache) Len() int {
	if c == nil {
		return 0
	}
	return c.summary.Len()
}

// IndexLen returns the number of cached index-tier Blooms.
func (c *FooterCache) IndexLen() int {
	if c == nil {
		return 0
	}
	return c.index.Len()
}

// NegativeLen returns the number of remembered failures (negative cache).
func (c *FooterCache) NegativeLen() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.negative)
}

// Get returns the cached summary footer of id, if any, and records the access
// (a second access inside the SLRU promotes the entry to the protected set).
func (c *FooterCache) Get(id string) (*glseg.Footer, bool) {
	if c == nil || id == "" {
		return nil, false
	}
	f, ok := c.summary.Get(id)
	if !ok {
		c.misses.Add(1)
		c.observeMiss(TierSummary)
		return nil, false
	}
	c.hits.Add(1)
	c.observeHit(TierSummary)
	return f, true
}

// Put stores f under id, evicting the least recently used probation footer when
// the summary tier is full. A footer that still carries its index tier deposits
// it into the index tier, so every Bloom byte is accounted exactly once.
func (c *FooterCache) Put(id string, f *glseg.Footer) {
	if c == nil || id == "" || f == nil {
		return
	}
	c.depositIndex(id, f)
	c.mu.Lock()
	// A successful read supersedes the remembered failure of this very (id, size)
	// pair (e.g. a transient 404 that has since been fixed): never keep both.
	// Failures remembered for another size of the same id expire by their own
	// TTL; they can only ever answer a caller that still passes that stale size.
	c.forgetNegativeLocked(negativeKey{id: id, size: f.Size()})
	c.mu.Unlock()
	c.summary.Put(id, f, f.SummaryBytes())
}

// depositIndex moves a resident index tier into the index cache and leaves the
// footer with its (already installed) lazy loader.
func (c *FooterCache) depositIndex(id string, f *glseg.Footer) {
	idx := f.DetachIndex()
	if idx == nil {
		return
	}
	if idx.TokenIdx != nil {
		c.putTokenIndex(bloomTokenKey(id), idx.TokenIdx)
	}
	for i, bl := range idx.Blocks {
		if bl != nil {
			c.putBloom(bloomBlockKey(id, i), bl)
		}
	}
}

// Bytes returns the estimated heap held by the summary tier.
func (c *FooterCache) Bytes() int64 {
	if c == nil {
		return 0
	}
	return c.summary.Bytes()
}

// IndexBytes returns the estimated heap held by the index tier.
func (c *FooterCache) IndexBytes() int64 {
	if c == nil {
		return 0
	}
	return c.index.Bytes()
}

// TierStats returns the snapshot of one tier ("" means summary).
func (c *FooterCache) TierStats(tier string) TierStat {
	if c == nil {
		return TierStat{}
	}
	if tier == TierIndex {
		h, m, e, p := c.index.Stats()
		return TierStat{Hits: h, Misses: m, Evictions: e, Promotions: p, Bytes: c.index.Bytes(), Entries: c.index.Len()}
	}
	h, m, e, p := c.summary.Stats()
	return TierStat{Hits: h, Misses: m, Evictions: e, Promotions: p, Bytes: c.summary.Bytes(), Entries: c.summary.Len(), Capacity: c.capacity}
}

// Delete drops the footer and every index-tier Bloom of id from the caches (and
// its remembered failure, so the next Load really reads the object again).
func (c *FooterCache) Delete(id string) {
	if c == nil {
		return
	}
	c.summary.Delete(id)
	c.dropIndexTier(id)
	c.mu.Lock()
	// Forget every remembered failure of the segment, whatever size it was
	// classified with (Delete is rare: Janitor/tests).
	for _, key := range append([]negativeKey(nil), c.negOrder...) {
		if key.id == id {
			c.forgetNegativeLocked(key)
		}
	}
	c.mu.Unlock()
}

// dropIndexTier removes every cached Bloom of one segment id.
func (c *FooterCache) dropIndexTier(id string) {
	if c == nil || id == "" {
		return
	}
	c.index.DeletePrefix(id + "\x00")
}

// Reset drops every cached footer, every index-tier Bloom and every remembered
// failure and zeroes the hit/miss counters. Loads already in flight finish and
// populate the cache again.
func (c *FooterCache) Reset() {
	if c == nil {
		return
	}
	c.summary.Reset()
	c.index.Reset()
	c.mu.Lock()
	c.negative = make(map[negativeKey]*negativeEntry)
	c.negOrder = nil
	c.mu.Unlock()
	c.hits.Store(0)
	c.misses.Store(0)
}

// Stats returns the number of summary-tier cache hits and misses since creation.
func (c *FooterCache) Stats() (hits, misses int64) {
	if c == nil {
		return 0, 0
	}
	return c.hits.Load(), c.misses.Load()
}

// SetLoadTimeout sets the bound of one underlying footer load. d <= 0 restores
// DefaultLoadTimeout. The load runs under a context detached from the callers'
// so a cancelled query cannot fail the others waiting for the same segment.
func (c *FooterCache) SetLoadTimeout(d time.Duration) {
	if c == nil {
		return
	}
	if d <= 0 {
		d = DefaultLoadTimeout
	}
	c.mu.Lock()
	c.loadTimeout = d
	c.mu.Unlock()
}

// SetNegativeTTL sets how long a classified footer failure is remembered. 0
// disables the negative cache; a negative value restores DefaultNegativeTTL.
func (c *FooterCache) SetNegativeTTL(d time.Duration) {
	if c == nil {
		return
	}
	if d < 0 {
		d = DefaultNegativeTTL
	}
	c.mu.Lock()
	c.negativeTTL = d
	c.mu.Unlock()
}

// SetClock replaces the cache's clock. It exists for deterministic TTL tests;
// nil restores time.Now.
func (c *FooterCache) SetClock(now func() time.Time) {
	if c == nil {
		return
	}
	if now == nil {
		now = time.Now
	}
	c.mu.Lock()
	c.now = now
	c.mu.Unlock()
}

// SetObserver installs the optional footer-load observer (metrics).
func (c *FooterCache) SetObserver(o Observer) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.observer = o
	c.mu.Unlock()
}

// SetTierObserver installs the optional tier-qualified counter observer.
func (c *FooterCache) SetTierObserver(o TierObserver) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.tierObserver = o
	c.mu.Unlock()
}

// SetDiskCache installs (or clears) the optional on-disk L2.
func (c *FooterCache) SetDiskCache(d *DiskCache) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.disk = d
	c.mu.Unlock()
}

// DiskCache returns the installed on-disk L2 (nil when disabled).
func (c *FooterCache) DiskCache() *DiskCache {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.disk
}

// clock returns the cache clock. c.mu must be held.
func (c *FooterCache) clock() time.Time {
	if c.now == nil {
		return time.Now()
	}
	return c.now()
}

// timeout returns the load timeout. c.mu must be held.
func (c *FooterCache) timeout() time.Duration {
	if c.loadTimeout <= 0 {
		return DefaultLoadTimeout
	}
	return c.loadTimeout
}

// countingRangeReader counts the range GETs (and the requested bytes) of one
// footer load so the observer can report golog_footer_get_count.
//
// It is safe for concurrent use (atomics): ReadFooter issues the footer GET and
// the header GET concurrently. The inner reader MUST be concurrency-safe as
// well (glseg.RangeReader contract, D5).
type countingRangeReader struct {
	inner glseg.RangeReader
	reads atomic.Int64
	bytes atomic.Int64
}

func (r *countingRangeReader) Size() int64 { return r.inner.Size() }

func (r *countingRangeReader) ReadRange(ctx context.Context, off, length int64) ([]byte, error) {
	r.reads.Add(1)
	if length > 0 {
		r.bytes.Add(length)
	}
	return r.inner.ReadRange(ctx, off, length)
}

func (r *countingRangeReader) stats() (gets int, nbytes int64) {
	return int(r.reads.Load()), r.bytes.Load()
}

// Load returns the footer of the segment identified by id, reading it from the
// object store when it is not cached. cached reports whether the summary cache
// served the footer. footerLen is the manifest hint (chunk_manifest.footer_len, 0
// = unknown) that lets the codec read the footer in one range GET.
//
// Concurrent loads of one segment run once (singleflight) under a context
// detached from the callers with the cache's load timeout; each caller still
// returns its own ctx.Err() as soon as ITS context is cancelled, and the shared
// load keeps running for the remaining callers (the last waiter cancelling does
// not abort it). A load whose own detached deadline expires fails with
// ErrFooterLoadTimeout for every waiter (never a context.DeadlineExceeded: the
// callers' contexts are alive). Classified failures (not_found, corrupt,
// not_glseg, unsupported_version) are remembered per (id, size) for negativeTTL
// and returned without a GET; read/transient, timeout and context errors are
// never remembered.
//
// opts carries the optional I/O admission hook (LoadOpts.Acquire) — only the
// flight leader takes it, around the real reads, so followers and cache hits hold
// no process-wide gate slot (D4) — and LoadOpts.NeedIndex, which keeps the index
// tier from the same footer GET instead of dropping it (docs/perf-design.md §2
// F2). The returned footer always has its lazy index-tier loader installed, so
// Footer.MayContainAllTokensCtx / SelectBlocksCtx fetch a missing Bloom with one
// ranged GET.
//
// When the same segment is loaded with different size/footerLen hints, the first
// caller in flight wins (segments are immutable).
func (c *FooterCache) Load(ctx context.Context, st objstore.Store, key, id string, size, footerLen int64, opts ...LoadOpts) (footer *glseg.Footer, cached bool, err error) {
	o := loadOptions(opts)
	if f, ok := c.Get(id); ok {
		return f, true, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if c == nil {
		release, aerr := o.admit(ctx)
		if aerr != nil {
			return nil, false, aerr
		}
		if release != nil {
			defer release()
		}
		f, _, err := readFooter(ctx, st, key, id, size, footerLen, o.NeedIndex, nil, &countingRangeReader{})
		if err != nil {
			return nil, false, err
		}
		return f, false, nil
	}
	if err := c.negativeHit(id, size); err != nil {
		return nil, false, err
	}
	call, leader := c.joinFlight(id)
	if leader {
		go c.runFlight(ctx, st, key, id, size, footerLen, call, o)
	}
	select {
	case <-call.done:
		// A waiter whose OWN context ended gets its own error, even when the
		// shared load finished in the same instant (D2).
		if cerr := ctx.Err(); cerr != nil {
			return nil, false, cerr
		}
		if call.err != nil {
			return nil, false, call.err
		}
		return call.footer, false, nil
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}

// readFooter performs one footer read through cr (whose inner reader is set from
// the store) and wraps the failure with the segment id. When disk is non-nil the
// disk L2 is tried first and the exact footer+trailer bytes of a fresh object read
// are returned so the caller can persist them (docs/perf-design.md §2 F2); a disk
// failure never fails the read.
func readFooter(ctx context.Context, st objstore.Store, key, id string, size, footerLen int64, keepIndex bool, disk *DiskCache, cr *countingRangeReader) (*glseg.Footer, []byte, error) {
	cr.inner = NewObjectReader(st, key, size)
	if disk != nil {
		if f, ok := readFooterFromDisk(disk, id, size, footerLen, keepIndex); ok {
			return f, nil, nil
		}
	}
	var raw []byte
	glopts := []glseg.ReadOption{glseg.WithFooterLen(footerLen), glseg.WithFooterIndex(keepIndex)}
	if disk != nil {
		glopts = append(glopts, glseg.WithRawFooter(func(b []byte) { raw = b }))
	}
	f, err := glseg.ReadFooter(ctx, cr, glopts...)
	if err != nil {
		return nil, nil, fmt.Errorf("segread: read footer of segment %q: %w", id, err)
	}
	return f, raw, nil
}

// readFooterFromDisk returns the footer persisted by the disk L2, re-validating
// the trailer and the footer CRC. A corrupt, truncated, oversized or mismatched
// file is deleted and reported as a miss, so the caller falls through to S3.
func readFooterFromDisk(disk *DiskCache, id string, size, footerLen int64, keepIndex bool) (*glseg.Footer, bool) {
	data, ok := disk.Get(id, size, footerLen)
	if !ok {
		return nil, false
	}
	f, err := glseg.ParseFooterBytes(size, data, glseg.WithFooterIndex(keepIndex))
	if err != nil {
		disk.reportError("invalid footer file %s: %v", id, err)
		disk.Delete(id)
		return nil, false
	}
	return f, true
}

// joinFlight returns the in-flight load of id, creating it when none exists.
// leader reports whether the caller must run the load.
func (c *FooterCache) joinFlight(id string) (call *loadCall, leader bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if call, ok := c.flights[id]; ok {
		call.waiters++
		return call, false
	}
	call = &loadCall{done: make(chan struct{}), waiters: 1}
	c.flights[id] = call
	return call, true
}

// runFlight runs one singleflight footer load and publishes its result to every
// waiter, then to the footer/negative caches. The leader is the only caller that
// takes the optional I/O admission (LoadOpts.Acquire) and the only one that
// touches the object store (D4).
func (c *FooterCache) runFlight(ctx context.Context, st objstore.Store, key, id string, size, footerLen int64, call *loadCall, o LoadOpts) {
	loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.loadTimeoutFor())
	defer cancel()
	started := time.Now()
	var (
		f      *glseg.Footer
		raw    []byte
		err    error
		cr     = &countingRangeReader{}
		loaded bool
	)
	disk := c.DiskCache()
	// ONE admission covers the footer GET and the concurrent 16-byte header GET
	// (D4). Followers/hits never reach this point.
	release, aerr := o.admit(loadCtx)
	if aerr != nil {
		err = aerr // e.g. ErrGateBusy: propagated to every waiter, never cached
	} else {
		loaded = true
		f, raw, err = readFooter(loadCtx, st, key, id, size, footerLen, o.NeedIndex, disk, cr)
	}
	// The gate slot is released BEFORE the disk L2 write: the admission only covers
	// the object-store reads (docs/perf-design.md §2 F2, §3 Q2 D4).
	if release != nil {
		release()
	}
	if err == nil && disk != nil && raw != nil {
		// Persist the exact bytes we just validated. A failure only costs the next
		// restart cache hit; it is logged (rate limited) inside the disk cache.
		_ = disk.Put(id, raw)
	}
	// A context-classified failure whose cause is the flight's OWN detached
	// deadline (a stalled GET, or a gate admission that waited until then) is not
	// a caller cancellation: report the distinct sentinel so SkipTracker.Skip can
	// skip the segment instead of aborting the query (D2).
	if err != nil && loadCtx.Err() != nil &&
		(errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
		err = fmt.Errorf("segread: footer of segment %q: %w", id, ErrFooterLoadTimeout)
	}
	elapsed := time.Since(started)

	if f != nil {
		// Install the lazy index-tier loader BEFORE the footer is published: the
		// field is read without a lock by every pruning call.
		f.SetBloomLoader(&footerLoader{c: c, s: newBloomSession(st, key, id, size, footerLen, f)})
	}
	c.mu.Lock()
	call.footer, call.err = f, err
	c.mu.Unlock()
	if err == nil {
		c.Put(id, f)
	} else {
		c.rememberNegative(id, size, err)
	}
	c.mu.Lock()
	shared := call.waiters > 1
	obs := c.observer
	// Publish and retire the flight atomically: a caller that joins after this
	// cannot miss the published result and start a redundant second read.
	delete(c.flights, id)
	c.mu.Unlock()

	if loaded && obs != nil {
		gets, nbytes := cr.stats()
		obs.OnLoad(gets, nbytes, elapsed, shared)
	}
	close(call.done)
}

// loadTimeoutFor reads the configured load timeout.
func (c *FooterCache) loadTimeoutFor() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.timeout()
}

// negativeHit returns a remembered failure of the (id, size) pair while it is
// inside the TTL.
func (c *FooterCache) negativeHit(id string, size int64) error {
	if c == nil || id == "" {
		return nil
	}
	key := negativeKey{id: id, size: size}
	c.mu.Lock()
	if c.negativeTTL <= 0 {
		c.mu.Unlock()
		return nil
	}
	e, ok := c.negative[key]
	if !ok {
		c.mu.Unlock()
		return nil
	}
	if c.clock().Sub(e.at) >= c.negativeTTL {
		c.forgetNegativeLocked(key)
		c.mu.Unlock()
		return nil
	}
	obs := c.observer
	err := e.err
	c.mu.Unlock()
	if obs != nil {
		obs.OnNegativeHit()
	}
	return fmt.Errorf("segread: footer of segment %q (negative cache): %w", id, err)
}

// forgetNegativeLocked drops one remembered failure. c.mu must be held.
func (c *FooterCache) forgetNegativeLocked(key negativeKey) {
	if _, ok := c.negative[key]; !ok {
		return
	}
	delete(c.negative, key)
	for i, k := range c.negOrder {
		if k == key {
			c.negOrder = append(c.negOrder[:i], c.negOrder[i+1:]...)
			break
		}
	}
}

// rememberNegative stores err for the (id, size) pair when SegmentErrorReason
// classifies it as a stable segment-level failure. read/transient, timeout and
// context errors are never remembered.
func (c *FooterCache) rememberNegative(id string, size int64, err error) {
	if c == nil || id == "" || err == nil {
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrFooterLoadTimeout) {
		return
	}
	switch SegmentErrorReason(err) {
	case ReasonNotFound, ReasonCorrupt, ReasonNotGlseg, ReasonUnsupportedVersion:
	default:
		return
	}
	key := negativeKey{id: id, size: size}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.negativeTTL <= 0 {
		return
	}
	now := c.clock()
	if e, ok := c.negative[key]; ok {
		e.err, e.at = err, now
		return
	}
	c.negative[key] = &negativeEntry{key: key, err: err, at: now}
	c.negOrder = append(c.negOrder, key)
	for len(c.negOrder) > maxNegativeEntries {
		oldest := c.negOrder[0]
		c.negOrder = c.negOrder[1:]
		delete(c.negative, oldest)
	}
}

// ---- index tier: lazy Bloom loads ----------------------------------------

// bloomTokenKey / bloomBlockKey name the index-tier entries of one segment.
func bloomTokenKey(id string) string { return id + "\x00t" }

func bloomBlockKey(id string, block int) string {
	return id + "\x00b" + strconv.Itoa(block)
}

// bloomSession is the object location of one segment's bloom area plus the
// descriptors of the Blooms the footer references. It is what the lazy loader
// needs, captured when the footer was read (it holds no reference to the Footer,
// so a cached footer and its loader can be collected together).
type bloomSession struct {
	store     objstore.Store
	key, id   string
	size      int64
	footerLen int64
	bloomOff  int64
	bloomLen  int64
	numBlocks int
	token     *glseg.BloomRef
	blocks    []glseg.BloomRef
	has       []bool
}

// newBloomSession captures the lazy-load location of f.
func newBloomSession(st objstore.Store, key, id string, size, footerLen int64, f *glseg.Footer) *bloomSession {
	off, length := f.BloomArea()
	n := len(f.Meta.Blocks)
	s := &bloomSession{
		store: st, key: key, id: id, size: size, footerLen: footerLen,
		bloomOff: off, bloomLen: length, numBlocks: n,
	}
	if ref := f.TokenBloomRef(); ref != nil {
		cp := *ref
		s.token = &cp
	}
	s.blocks = make([]glseg.BloomRef, n)
	s.has = make([]bool, n)
	for i := 0; i < n; i++ {
		ref := f.Meta.Blocks[i].TraceBloom
		if ref == nil {
			continue
		}
		s.blocks[i] = *ref
		s.has[i] = true
	}
	return s
}

// footerLoader implements glseg.BloomLoader on top of one FooterCache. It is
// installed on every footer the cache returns and holds only immutable state.
type footerLoader struct {
	c *FooterCache
	s *bloomSession
}

// LoadTokenIndex implements glseg.BloomLoader.
func (l *footerLoader) LoadTokenIndex(ctx context.Context) (*glseg.TokenIndex, error) {
	if l == nil || l.c == nil || l.s == nil || l.s.token == nil || l.s.token.Len <= 0 {
		return nil, nil
	}
	item, err := l.c.loadIndexItem(ctx, l.s, bloomTokenKey(l.s.id), *l.s.token, true)
	return item.tokIdx, err
}

// LoadBlockBloom implements glseg.BloomLoader.
func (l *footerLoader) LoadBlockBloom(ctx context.Context, block int) (*textindex.Bloom, error) {
	if l == nil || l.c == nil || l.s == nil || block < 0 || block >= len(l.s.has) || !l.s.has[block] {
		return nil, nil
	}
	ref := l.s.blocks[block]
	if ref.Len <= 0 {
		return nil, nil
	}
	item, err := l.c.loadIndexItem(ctx, l.s, bloomBlockKey(l.s.id, block), ref, false)
	return item.bloom, err
}

// bloomRange resolves the absolute object range of one index/Bloom reference.
func (s *bloomSession) bloomRange(ref glseg.BloomRef) (off, length int64, ok bool) {
	if ref.Off < 0 || ref.Len <= 0 || ref.Len > glseg.MaxFooterBytes() {
		return 0, 0, false
	}
	if ref.Off > s.bloomLen || ref.Len > s.bloomLen-ref.Off {
		return 0, 0, false
	}
	return s.bloomOff + ref.Off, ref.Len, true
}

func (c *FooterCache) loadIndexItem(ctx context.Context, s *bloomSession, key string, ref glseg.BloomRef, isTokenIdx bool) (indexItem, error) {
	if c == nil || s == nil {
		return indexItem{}, nil
	}
	if item, ok := c.index.Get(key); ok {
		c.observeHit(TierIndex)
		return item, nil
	}
	c.observeMiss(TierIndex)
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return indexItem{}, err
	}
	call, leader := c.joinBloomFlight(key)
	if leader {
		go c.runIndexFlight(ctx, s, key, ref, isTokenIdx, call)
	}
	select {
	case <-call.done:
		if cerr := ctx.Err(); cerr != nil {
			return indexItem{}, cerr
		}
		return call.item, call.err
	case <-ctx.Done():
		return indexItem{}, ctx.Err()
	}
}

func (c *FooterCache) joinBloomFlight(key string) (call *bloomCall, leader bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if call, ok := c.bloomFlights[key]; ok {
		call.waiters++
		return call, false
	}
	call = &bloomCall{done: make(chan struct{}), waiters: 1}
	c.bloomFlights[key] = call
	return call, true
}

func (c *FooterCache) runIndexFlight(ctx context.Context, s *bloomSession, key string, ref glseg.BloomRef, isTokenIdx bool, call *bloomCall) {
	o := LoadOptsFrom(ctx)
	loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.loadTimeoutFor())
	defer cancel()
	var (
		item indexItem
		err  error
		got  bool
	)
	off, length, ok := s.bloomRange(ref)
	if !ok {
		err = fmt.Errorf("%w: bloom of segment %q has an invalid range [%d,%d)", glseg.ErrCorrupt, s.id, ref.Off, ref.Len)
	} else {
		release, aerr := o.admit(loadCtx)
		if aerr != nil {
			err = aerr
		} else {
			if release != nil {
				defer release()
			}
			got = true
			var data []byte
			data, err = objstore.ReadRangeBytes(loadCtx, s.store, s.key, off, length)
			switch {
			case err != nil:
				err = fmt.Errorf("segread: read bloom of segment %q: %w", s.id, err)
			case int64(len(data)) != length:
				err = fmt.Errorf("%w: short bloom read of segment %q (%d of %d bytes)", glseg.ErrCorrupt, s.id, len(data), length)
			default:
				if isTokenIdx {
					item.tokIdx, err = glseg.ParseTokenIndex(ref, data, s.numBlocks)
				} else {
					item.bloom, err = glseg.ParseBloom(ref, data)
				}
				if err != nil {
					err = fmt.Errorf("segread: bloom of segment %q: %w", s.id, err)
				}
			}
		}
	}
	if err != nil && loadCtx.Err() != nil &&
		(errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
		err = fmt.Errorf("segread: bloom of segment %q: %w", s.id, ErrFooterLoadTimeout)
	}
	c.mu.Lock()
	call.item, call.err = item, err
	delete(c.bloomFlights, key)
	close(call.done)
	c.mu.Unlock()
	if err == nil {
		if isTokenIdx && item.tokIdx != nil {
			c.putTokenIndex(key, item.tokIdx)
			if got {
				c.observeLazyLoad()
			}
		} else if !isTokenIdx && item.bloom != nil {
			c.putBloom(key, item.bloom)
			if got {
				c.observeLazyLoad()
			}
		}
	}
}

func (c *FooterCache) putBloom(key string, bl *textindex.Bloom) {
	if c == nil || bl == nil {
		return
	}
	c.index.Put(key, indexItem{bloom: bl}, int64(bl.Len())+64)
}

func (c *FooterCache) putTokenIndex(key string, idx *glseg.TokenIndex) {
	if c == nil || idx == nil {
		return
	}
	c.index.Put(key, indexItem{tokIdx: idx}, idx.Bytes())
}

// observeHit / observeMiss / observeLazyLoad report to the tier observer.
func (c *FooterCache) observeHit(tier string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	o := c.tierObserver
	c.mu.Unlock()
	if o != nil {
		o.OnTierHit(tier)
	}
}

func (c *FooterCache) observeMiss(tier string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	o := c.tierObserver
	c.mu.Unlock()
	if o != nil {
		o.OnTierMiss(tier)
	}
}

func (c *FooterCache) observeLazyLoad() {
	if c == nil {
		return
	}
	c.mu.Lock()
	o := c.tierObserver
	c.mu.Unlock()
	if o != nil {
		o.OnIndexLazyLoad()
	}
}
