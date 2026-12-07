package cold

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const (
	// DefaultPrewarmWindow is how far back the footer prewarmer loads summaries on
	// startup (query.footer_warm_window; 0 disables the prewarmer).
	DefaultPrewarmWindow = 6 * time.Hour
	// DefaultPrewarmInterval is how often it picks up newly published segments
	// (query.footer_warm_interval).
	DefaultPrewarmInterval = 60 * time.Second
	// DefaultPrewarmConcurrency is the number of in-flight prewarm loads
	// (query.footer_warm_concurrency).
	DefaultPrewarmConcurrency = 4
	// DefaultPrewarmMaxRows bounds the manifest rows one pass of one kind reads.
	DefaultPrewarmMaxRows = 20000
	// prewarmMaxBackoffTicks bounds the "the query gate is busy" back-off: the
	// prewarmer skips at most this many intervals before it tries again, so it can
	// never starve queries by retrying continuously (docs/perf-design.md §2 F2).
	prewarmMaxBackoffTicks = 8
)

// ManifestFinder is the narrow manifest view the footer prewarmer needs: the
// COMMITTED-segment listing of one time window (docs/perf-design.md §2 F2). It is
// a structural interface so the prewarmer does not depend on the full repository
// contract.
type ManifestFinder interface {
	Find(ctx context.Context, q logdomain.ManifestQuery) ([]logdomain.ChunkManifest, error)
}

// PrewarmObserver receives the footer prewarmer's counters
// (golog_footer_prewarm_loaded_total, golog_footer_prewarm_errors_total,
// golog_footer_prewarm_lag_seconds). Implementations must be safe for concurrent
// use and must not call back into the prewarmer.
type PrewarmObserver interface {
	// OnPrewarmLoaded reports n footers the prewarmer read from the object store
	// (cache hits are not counted: the prewarmer re-lists the same window every
	// interval).
	OnPrewarmLoaded(n int)
	// OnPrewarmError reports one failed prewarm pass or load.
	OnPrewarmError()
	// OnPrewarmLag reports how far the prewarmed manifest head is behind the wall
	// clock (0 when fully caught up).
	OnPrewarmLag(d time.Duration)
}

// PrewarmConfig configures the footer prewarmer (docs/perf-design.md §2 F2).
type PrewarmConfig struct {
	// Manifest lists the COMMITTED segments of the warm window (required).
	Manifest ManifestFinder
	// Since is the optional "published since the watermark" listing used by the
	// incremental pass; when nil the prewarmer re-lists the warm window with Find
	// every interval (correct, but it re-reads more rows).
	Since logdomain.CommittedSinceLister
	// Store reads the segment objects (required).
	Store objstore.Store
	// Cache is the shared footer cache the prewarm loads go through (required):
	// they are singleflighted, negative-cached and admitted through the Q2 gate
	// with the other queries.
	Cache *segread.FooterCache
	// Gate is the process-wide read gate (nil = no gate). The prewarmer is
	// PriorityNormal with its own owner, so it can never take the slots reserved
	// for point lookups and trace details.
	Gate *segread.Gate
	// Window is how far back the startup pass loads summaries (default
	// DefaultPrewarmWindow).
	Window time.Duration
	// Interval is the incremental period (default DefaultPrewarmInterval).
	Interval time.Duration
	// Concurrency bounds the in-flight prewarm loads (default
	// DefaultPrewarmConcurrency).
	Concurrency int
	// MaxRows bounds the manifest rows one pass of one kind reads (default
	// DefaultPrewarmMaxRows).
	MaxRows int
	// Kinds are the segment kinds to prewarm (default log and span).
	Kinds []logdomain.SegmentKind
	// Clock supplies the window timestamps (default kernel.SystemClock).
	Clock kernel.Clock
	// Logger receives diagnostics (default slog.Default).
	Logger *slog.Logger
	// Observer receives the counters (optional).
	Observer PrewarmObserver
}

// Prewarmer loads the summary tier of the recent segment footers in the
// background so a query does not pay the cold footer reads after a restart or
// after a compaction produced new segments (docs/perf-design.md §2 F2).
//
// It runs in the query role, through the shared FooterCache (so a prewarmer load
// and a concurrent query load of the same segment collapse into one GET, share the
// negative cache and are admitted through the process-wide gate at
// PriorityNormal under its own owner), and it never fails startup: a busy gate, a
// missing object or a broken manifest only costs a warning and a back-off.
type Prewarmer struct {
	cfg       PrewarmConfig
	lim       *segread.Limiter
	acq       segread.Acquirer
	watermark int64 // highest updated_us seen, in UTC µs

	mu     sync.Mutex
	loaded int64
	errors int64
	lag    time.Duration
}

// NewPrewarmer validates cfg and returns a Prewarmer. It performs no I/O.
func NewPrewarmer(cfg PrewarmConfig) (*Prewarmer, error) {
	if cfg.Manifest == nil {
		return nil, errors.New("cold: prewarmer Manifest is required")
	}
	if cfg.Store == nil {
		return nil, errors.New("cold: prewarmer Store is required")
	}
	if cfg.Cache == nil {
		return nil, errors.New("cold: prewarmer Cache is required")
	}
	if cfg.Window <= 0 {
		return nil, errors.New("cold: prewarmer Window must be > 0 (0 disables the prewarmer)")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultPrewarmInterval
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = DefaultPrewarmConcurrency
	}
	if cfg.MaxRows <= 0 {
		cfg.MaxRows = DefaultPrewarmMaxRows
	}
	if len(cfg.Kinds) == 0 {
		cfg.Kinds = []logdomain.SegmentKind{logdomain.SegmentLog, logdomain.SegmentSpan}
	}
	if cfg.Clock == nil {
		cfg.Clock = kernel.SystemClock{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	// Two disjoint bounds, exactly like the cold readers: lim bounds the number of
	// worker goroutines, the gated limiter (its own process-wide owner) is the
	// admission of one real footer GET. Sharing one limiter for both would
	// deadlock: a worker would hold a slot and wait for another slot of the same
	// semaphore inside FooterCache.Load (D4).
	lim := segread.NewLimiter(cfg.Concurrency)
	admission := segread.NewGatedLimiter(cfg.Concurrency, cfg.Gate, segread.PriorityNormal)
	return &Prewarmer{cfg: cfg, lim: lim, acq: admission.AcquireFunc()}, nil
}

// Stats returns the number of footers preloaded, the number of failed loads/passes
// and the current lag.
func (p *Prewarmer) Stats() (loaded, failures int64, lag time.Duration) {
	if p == nil {
		return 0, 0, 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.loaded, p.errors, p.lag
}

// Watermark returns the highest updated_us the prewarmer has processed (UTC µs).
func (p *Prewarmer) Watermark() int64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.watermark
}

// Run preloads the warm window and then picks up newly published segments every
// cfg.Interval until ctx is cancelled. Cancellation is a clean stop (nil error) so
// the server supervisor does not treat shutdown as a failure.
func (p *Prewarmer) Run(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Startup: the warm window of every kind. A failure (manifest, S3, busy gate)
	// is logged and never aborts the process: prewarming is an optimisation.
	if err := p.runWindow(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		p.reportError("cold: footer prewarm of the warm window failed", err)
	}

	t := time.NewTicker(p.cfg.Interval)
	defer t.Stop()
	skip := 0
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			if skip > 0 {
				skip--
				continue
			}
			err := p.runIncremental(ctx)
			if ctx.Err() != nil {
				return nil
			}
			if err == nil {
				skip = 0
				continue
			}
			p.reportError("cold: incremental footer prewarm failed", err)
			// Busy gate: back off instead of competing with the queries it warms
			// for. Any other error retries on the next interval.
			if errors.Is(err, segread.ErrGateBusy) {
				skip = min(skip+1, prewarmMaxBackoffTicks)
			} else {
				skip = 0
			}
		}
	}
}

// RunOnce performs one startup pass and one incremental pass. It exists for tests
// and for an operator-triggered warm-up.
func (p *Prewarmer) RunOnce(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.runWindow(ctx); err != nil {
		return err
	}
	return p.runIncremental(ctx)
}

// runWindow loads the summary tier of the segments of the last Window for every
// kind (the startup pass).
//
// It merges two listings: the receive-bucket window (Find: every segment whose
// hour falls inside the window, however old its manifest row is) and the
// "published since now-window" listing (ListCommittedSince: the output of a
// compaction run, whose receive bucket may be much older than its publication).
// The watermark then starts at the listing instant, so the incremental pass can
// never miss a segment published during the startup pass.
func (p *Prewarmer) runWindow(ctx context.Context) error {
	now := p.nowUS()
	from := now - p.cfg.Window.Microseconds()
	rng, err := kernel.NewTimeRange(from, now)
	if err != nil {
		return fmt.Errorf("cold: prewarm window: %w", err)
	}
	rows := make([]logdomain.ChunkManifest, 0, 256)
	seen := make(map[string]struct{}, 256)
	add := func(got []logdomain.ChunkManifest) {
		for _, m := range got {
			if _, ok := seen[m.SegmentID]; ok {
				continue
			}
			seen[m.SegmentID] = struct{}{}
			rows = append(rows, m)
		}
	}
	for _, kind := range p.cfg.Kinds {
		got, ferr := p.cfg.Manifest.Find(ctx, logdomain.ManifestQuery{
			Kind:  kind,
			Range: rng,
			Limit: p.cfg.MaxRows,
		})
		if ferr != nil {
			return fmt.Errorf("cold: prewarm list %s segments: %w", kind, ferr)
		}
		add(got)
		if p.cfg.Since != nil {
			published, serr := p.cfg.Since.ListCommittedSince(ctx, kind, from, p.cfg.MaxRows)
			if serr != nil {
				return fmt.Errorf("cold: prewarm list published %s segments: %w", kind, serr)
			}
			add(published)
		}
	}
	if err := p.preload(ctx, rows); err != nil {
		// The watermark must not move past rows that were never warmed, otherwise
		// the failed rows would never be retried (a busy gate is transient). Point
		// it at the beginning of the window so the incremental pass retries it.
		start := now - p.cfg.Window.Microseconds()
		p.mu.Lock()
		if p.watermark == 0 || start < p.watermark {
			p.watermark = start
		}
		p.mu.Unlock()
		return err
	}
	// The watermark is the instant the listing started (never later): a segment
	// published from now on has updated_us >= that instant, so the incremental pass
	// finds it. The newest listed row may be older, which the lag gauge reports.
	p.setWatermark(maxInt64(maxUpdatedUS(rows), now))
	p.reportLag(p.nowUS())
	return nil
}

// runIncremental loads the segments published since the watermark (new chunker
// segments and the output of a compaction run, whose receive bucket may be much
// older than its publication time).
func (p *Prewarmer) runIncremental(ctx context.Context) error {
	now := p.nowUS()
	startedAt := now
	watermark := p.Watermark()
	var firstErr error
	for _, kind := range p.cfg.Kinds {
		for pass := 0; pass < prewarmMaxBackoffTicks; pass++ {
			rows, err := p.listSince(ctx, kind, watermark)
			if err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("cold: prewarm list %s segments since %d: %w", kind, watermark, err)
				}
				break
			}
			if len(rows) == 0 {
				break
			}
			if err := p.preload(ctx, rows); err != nil {
				if firstErr == nil {
					firstErr = err
				}
				break
			}
			watermark = maxInt64(watermark, maxUpdatedUS(rows))
			p.setWatermark(watermark)
			if len(rows) < p.cfg.MaxRows {
				break
			}
		}
	}
	if firstErr == nil {
		// No gap: the next pass starts from this pass's start instant, so a segment
		// published while this pass was running is still listed next time.
		p.setWatermark(startedAt)
		p.reportLag(p.nowUS())
	}
	return firstErr
}

// listSince returns the next page of segments published after watermark. Without a
// CommittedSinceLister it falls back to the warm-window listing (the cache turns
// the repeated rows into hits).
func (p *Prewarmer) listSince(ctx context.Context, kind logdomain.SegmentKind, watermark int64) ([]logdomain.ChunkManifest, error) {
	if p.cfg.Since != nil {
		return p.cfg.Since.ListCommittedSince(ctx, kind, watermark, p.cfg.MaxRows)
	}
	now := p.nowUS()
	from := now - p.cfg.Window.Microseconds()
	rng, err := kernel.NewTimeRange(from, now)
	if err != nil {
		return nil, fmt.Errorf("cold: prewarm window: %w", err)
	}
	return p.cfg.Manifest.Find(ctx, logdomain.ManifestQuery{Kind: kind, Range: rng, Limit: p.cfg.MaxRows})
}

// preload reads the summary tier of rows with the configured concurrency. A
// segment that cannot be read only costs a warning and a counter (R1-009 applies
// to queries; a prewarm failure must never fail anything).
func (p *Prewarmer) preload(ctx context.Context, rows []logdomain.ChunkManifest) error {
	if len(rows) == 0 {
		return nil
	}
	var (
		mu       sync.Mutex
		newLoads int
		failures int
	)
	opts := segread.LoadOpts{Acquire: p.acq, NeedIndex: false}
	err := segread.ForEach(ctx, p.lim, len(rows), func(ctx context.Context, i int) error {
		m := &rows[i]
		_, cached, lerr := p.cfg.Cache.Load(ctx, p.cfg.Store, m.S3Key, m.SegmentID, m.StoredBytes, m.FooterLen, opts)
		if lerr != nil {
			if ctx.Err() != nil {
				return lerr
			}
			// A busy gate is a query-level condition: stop the pass and let Run back
			// off instead of hammering the same admission.
			if errors.Is(lerr, segread.ErrGateBusy) {
				return lerr
			}
			mu.Lock()
			failures++
			mu.Unlock()
			p.cfg.Logger.Warn("cold: footer prewarm skipped an unreadable segment",
				"segment_id", m.SegmentID, "s3_key", m.S3Key,
				"reason", segread.SegmentErrorReason(lerr), "error", lerr)
			return nil
		}
		if !cached {
			mu.Lock()
			newLoads++
			mu.Unlock()
		}
		return nil
	})
	p.mu.Lock()
	p.loaded += int64(newLoads)
	p.errors += int64(failures)
	p.mu.Unlock()
	if newLoads > 0 || failures > 0 {
		if o := p.cfg.Observer; o != nil {
			if newLoads > 0 {
				o.OnPrewarmLoaded(newLoads)
			}
			for i := 0; i < failures; i++ {
				o.OnPrewarmError()
			}
		}
	}
	return err
}

// advanceWatermark moves the watermark to the newest listed row (or to now when
// the window was empty).
func (p *Prewarmer) advanceWatermark(rows []logdomain.ChunkManifest, nowUS int64) {
	wm := maxUpdatedUS(rows)
	if wm <= 0 {
		wm = nowUS
	}
	p.setWatermark(wm)
}

// setWatermark stores wm when it is newer than the current one.
func (p *Prewarmer) setWatermark(wm int64) {
	p.mu.Lock()
	if wm > p.watermark {
		p.watermark = wm
	}
	p.mu.Unlock()
}

// reportLag publishes how far the prewarmed manifest head is behind the clock.
func (p *Prewarmer) reportLag(nowUS int64) {
	p.mu.Lock()
	wm := p.watermark
	lag := time.Duration(0)
	if wm > 0 && nowUS > wm {
		lag = time.Duration(nowUS-wm) * time.Microsecond
	}
	p.lag = lag
	obs := p.cfg.Observer
	p.mu.Unlock()
	if obs != nil {
		obs.OnPrewarmLag(lag)
	}
}

// reportError logs one failed pass and counts it.
func (p *Prewarmer) reportError(msg string, err error) {
	p.mu.Lock()
	p.errors++
	obs := p.cfg.Observer
	p.mu.Unlock()
	if obs != nil {
		obs.OnPrewarmError()
	}
	p.cfg.Logger.Warn(msg, "error", err)
}

// nowUS returns the current time in UTC µs.
func (p *Prewarmer) nowUS() int64 { return p.cfg.Clock.Now().UnixMicro() }

// maxUpdatedUS returns the highest updated_us of rows (0 when empty).
func maxUpdatedUS(rows []logdomain.ChunkManifest) int64 {
	var m int64
	for i := range rows {
		m = maxInt64(m, rows[i].UpdatedUS)
	}
	return m
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
