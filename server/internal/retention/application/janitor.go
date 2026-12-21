package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	logdom "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/lease"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Janitor defaults.
const (
	// DefaultJanitorInterval is how often the janitor runs.
	DefaultJanitorInterval = time.Hour
	// DefaultGracePeriod is how long a COMPACTED segment's S3 object is kept
	// after compaction (readers of the pre-compaction snapshot, docs/glossary).
	DefaultGracePeriod = time.Hour
	// DefaultJanitorBatchSize is the ListExpired/ListCompactedBefore page size.
	DefaultJanitorBatchSize = 500
	// DefaultJanitorLeaseTTL is the Redis lease TTL of the janitor singleton.
	DefaultJanitorLeaseTTL = 30 * time.Second
	// janitorLeaseName is the singleton lease name
	// (docs/architecture.md §2.2: single-instance retention role).
	janitorLeaseName = "retention:janitor"
	// maxJitter caps the jittered first run.
	maxJitter = 5 * time.Minute
)

// JanitorConfig configures a Janitor.
type JanitorConfig struct {
	// Interval is the run interval (default DefaultJanitorInterval).
	Interval time.Duration
	// GracePeriod is the compacted-segment grace period (default
	// DefaultGracePeriod).
	GracePeriod time.Duration
	// BatchSize is the manifest page size (default DefaultJanitorBatchSize).
	BatchSize int
	// Clock is the time source (default kernel.SystemClock).
	Clock kernel.Clock
	// Logger is optional.
	Logger *slog.Logger
	// Leases enables the singleton Redis lease when non-nil.
	Leases *lease.Manager
	// Owner is the lease owner name (usually nodeID/instance name).
	Owner string
	// LeaseTTL is the lease TTL (default DefaultJanitorLeaseTTL).
	LeaseTTL time.Duration
	// Jitter returns the delay before the first run (default: random in
	// [0, min(Interval/10, maxJitter)]). Tests set it to a zero function.
	Jitter func(interval time.Duration) time.Duration
}

func (c JanitorConfig) withDefaults() JanitorConfig {
	if c.Interval <= 0 {
		c.Interval = DefaultJanitorInterval
	}
	if c.GracePeriod <= 0 {
		c.GracePeriod = DefaultGracePeriod
	}
	if c.BatchSize <= 0 {
		c.BatchSize = DefaultJanitorBatchSize
	}
	if c.Clock == nil {
		c.Clock = kernel.SystemClock{}
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = DefaultJanitorLeaseTTL
	}
	if c.Owner == "" {
		c.Owner = "retention"
	}
	if c.Jitter == nil {
		c.Jitter = defaultJitter
	}
	return c
}

// defaultJitter spreads the first run of the singleton job over up to 10% of the
// interval (capped at maxJitter) so several processes do not collide.
func defaultJitter(interval time.Duration) time.Duration {
	limit := interval / 10
	if limit > maxJitter {
		limit = maxJitter
	}
	if limit <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(limit)))
}

// JanitorStats is the outcome of one janitor run.
type JanitorStats struct {
	// Expired is the number of manifests marked EXPIRED.
	Expired int
	// Deleted is the number of S3 objects deleted (or already absent).
	Deleted int
	// Errors is the number of per-object failures that were tolerated.
	Errors int
}

// Add accumulates o into s.
func (s *JanitorStats) Add(o JanitorStats) {
	s.Expired += o.Expired
	s.Deleted += o.Deleted
	s.Errors += o.Errors
}

// ExpiredPager is the legacy offset-paged listing. It is kept as a fallback for
// repositories without keyset support only; the Janitor uses ExpiredKeysetPager
// on the production and in-memory repositories.
type ExpiredPager interface {
	ListExpiredPage(ctx context.Context, kind logdom.SegmentKind, beforeBucketUS int64, offset, limit int) ([]logdom.ChunkManifest, error)
}

// ExpiredKeysetPager lists one page of expired segments strictly after the
// (service, bucket_start_us, created_us, segment_id) cursor. A stable keyset
// cursor is required because state updates remove rows from the result set: an
// OFFSET would skip rows after the previous page expired. An empty afterID means
// "start from the beginning".
type ExpiredKeysetPager interface {
	ListExpiredAfter(ctx context.Context, kind logdom.SegmentKind, beforeBucketUS int64,
		afterService string, afterBucketUS, afterCreatedUS int64, afterSegmentID string, limit int) ([]logdom.ChunkManifest, error)
}

// CompactedKeysetPager lists one page of COMPACTED segments strictly after the
// (updated_us, segment_id) cursor, so a failed/grace row cannot pin the page
// head forever.
type CompactedKeysetPager interface {
	ListCompactedBeforeAfter(ctx context.Context, updatedBeforeUS, afterUpdatedUS int64, afterSegmentID string, limit int) ([]logdom.ChunkManifest, error)
}

// Janitor expires cold segments: it deletes their S3 objects and marks the
// manifest rows EXPIRED, then removes the objects of COMPACTED segments whose
// grace period is over (docs/storage.md §5, docs/domain-model.md ExpireChunk).
//
// v1 limitation: expiry uses the GLOBAL cold_days only. Per-app/per-service
// policies are stored and served by the API and do drive hot_min_level and the
// day-table planner, but the S3 janitor deliberately uses one global cutoff
// because segments are not partitioned by app and a per-service sweep would scan
// the manifest once per service.
type Janitor struct {
	manifests logdom.ChunkManifestRepository
	objects   objstore.Store
	policies  PolicyResolver
	cfg       JanitorConfig
}

// NewJanitor returns a Janitor. manifests, objects and policies are required.
func NewJanitor(cfg JanitorConfig, manifests logdom.ChunkManifestRepository, objects objstore.Store, policies PolicyResolver) (*Janitor, error) {
	if manifests == nil {
		return nil, errors.New("retention: nil ChunkManifestRepository")
	}
	if objects == nil {
		return nil, errors.New("retention: nil objstore.Store")
	}
	if policies == nil {
		return nil, errors.New("retention: nil PolicyResolver")
	}
	return &Janitor{manifests: manifests, objects: objects, policies: policies, cfg: cfg.withDefaults()}, nil
}

// RunOnce performs one expiry pass at the given time. It is idempotent: expired
// manifests are not selected again, and per-object errors are counted and
// skipped so one bad object cannot block the sweep.
func (j *Janitor) RunOnce(ctx context.Context, now time.Time) (JanitorStats, error) {
	var stats JanitorStats
	policy, err := j.policies.Resolve(ctx, 0, "")
	if err != nil {
		return stats, fmt.Errorf("retention: resolve global policy: %w", err)
	}
	cutoffUS := policy.ColdCutoffUS(now.UnixMicro())

	// (a) Cold expiry: COMMITTED and COMPACTED segments whose receive bucket is
	// older than the global cold_days. A segment written or superseded within the
	// grace window is left alone: a merge that just published the row (or a
	// source a merge is still superseding) must not lose its object while a query
	// may still be reading the pre-merge snapshot, and a segment compacted a
	// minute ago must not disappear before its grace period is over just because
	// its receive bucket is very old (R1-026).
	graceCutoffUS := now.Add(-j.cfg.GracePeriod).UnixMicro()
	keyset, hasKeyset := j.manifests.(ExpiredKeysetPager)
	pager, canPage := j.manifests.(ExpiredPager)
	for _, kind := range []logdom.SegmentKind{logdom.SegmentLog, logdom.SegmentSpan} {
		offset := 0
		var (
			hasCursor    bool
			cursorSvc    string
			cursorBucket int64
			cursorCreate int64
			cursorID     string
		)
		for {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			var listed []logdom.ChunkManifest
			var err error
			switch {
			case hasKeyset:
				service, bucket, created, id := "", int64(0), int64(0), ""
				if hasCursor {
					service, bucket, created, id = cursorSvc, cursorBucket, cursorCreate, cursorID
				}
				listed, err = keyset.ListExpiredAfter(ctx, kind, cutoffUS, service, bucket, created, id, j.cfg.BatchSize)
			case canPage:
				listed, err = pager.ListExpiredPage(ctx, kind, cutoffUS, offset, j.cfg.BatchSize)
			default:
				listed, err = j.manifests.ListExpired(ctx, kind, cutoffUS, j.cfg.BatchSize)
			}
			if err != nil {
				return stats, fmt.Errorf("retention: list expired %s segments: %w", kind, err)
			}
			if len(listed) == 0 {
				break
			}
			// Advance the cursor from this page's sort key before expiring rows:
			// expiring removes them from the result set, and the next page must
			// start after the last listed row, never at an OFFSET that would skip
			// rows when the set shrinks.
			if hasKeyset {
				last := listed[len(listed)-1]
				cursorSvc, cursorBucket, cursorCreate, cursorID = last.Service, last.BucketStartUS, last.CreatedUS, last.SegmentID
				hasCursor = true
			}
			batch := j.withinGrace(listed, graceCutoffUS)
			if len(batch) == 0 {
				// The whole page is still inside its grace period: advance past it
				// (N-05), but do not confuse this with a failure to make progress.
			} else {
				_, s := j.expire(ctx, batch, graceCutoffUS, now.UnixMicro())
				stats.Add(s)
				// A page where every claim/delete failed still advanced the cursor:
				// the next page must be visited so later expired segments are not
				// starved by a persistently failing row.
			}
			if len(listed) < j.cfg.BatchSize {
				break
			}
			if canPage && !hasKeyset {
				offset += len(listed)
			}
		}
	}

	// (b) Compacted grace period: the merged object is authoritative, so the
	// sources may go away once their readers had time to finish.
	compactedKeyset, hasCompactedKeyset := j.manifests.(CompactedKeysetPager)
	var (
		hasCompactedCursor bool
		afterUpdatedUS     int64
		afterSegmentID     string
	)
	for {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		var batch []logdom.ChunkManifest
		var err error
		if hasCompactedKeyset {
			if hasCompactedCursor {
				batch, err = compactedKeyset.ListCompactedBeforeAfter(ctx, graceCutoffUS, afterUpdatedUS, afterSegmentID, j.cfg.BatchSize)
			} else {
				batch, err = compactedKeyset.ListCompactedBeforeAfter(ctx, graceCutoffUS, 0, "", j.cfg.BatchSize)
			}
		} else {
			batch, err = j.manifests.ListCompactedBefore(ctx, graceCutoffUS, j.cfg.BatchSize)
		}
		if err != nil {
			return stats, fmt.Errorf("retention: list compacted segments: %w", err)
		}
		if len(batch) == 0 {
			break
		}
		if hasCompactedKeyset {
			last := batch[len(batch)-1]
			afterUpdatedUS, afterSegmentID = last.UpdatedUS, last.SegmentID
			hasCompactedCursor = true
		}
		done, s := j.expire(ctx, batch, graceCutoffUS, now.UnixMicro())
		stats.Add(s)
		if len(batch) < j.cfg.BatchSize {
			break
		}
		if !hasCompactedKeyset && done == 0 {
			// Legacy repositories without a cursor cannot advance past a page that
			// made no progress; production/memory use the keyset path above.
			break
		}
	}

	if j.cfg.Logger != nil {
		j.cfg.Logger.Info("retention: janitor run",
			"cold_cutoff_us", cutoffUS, "grace_cutoff_us", graceCutoffUS,
			"expired", stats.Expired, "deleted", stats.Deleted, "errors", stats.Errors)
	}
	return stats, nil
}

// withinGrace drops the segments that must keep their objects although their
// receive bucket is already cold (R1-026):
//
//   - a source superseded by a merge younger than GracePeriod, because a query
//     that started before the merge may still be reading the source object
//     (docs/glseg.md §7 keeps sources for a grace period);
//   - a segment created within GracePeriod — the merged segment of such a merge,
//     or a segment written by a backlog replay — because deleting it right away
//     could break a query that is already reading it.
//
// The dropped rows are selected again by the next run, so this only delays the
// deletion by at most GracePeriod.
func (j *Janitor) withinGrace(batch []logdom.ChunkManifest, graceCutoffUS int64) []logdom.ChunkManifest {
	if j.cfg.GracePeriod <= 0 || len(batch) == 0 {
		return batch
	}
	out := batch[:0]
	for _, m := range batch {
		if m.State == logdom.ChunkCompacted && m.UpdatedUS > graceCutoffUS {
			continue
		}
		if m.CreatedUS > graceCutoffUS {
			continue
		}
		out = append(out, m)
	}
	return out
}

// expire claims and then deletes the objects of batch. done is the number of
// segments that reached EXPIRED (progress signal for the caller's paging loop).
//
// Each row is claimed with a conditional UPDATE before its object is touched: a
// compaction commit between the listing and the claim changes state/updated_us,
// so the claim fails and the object is kept for the grace period (N-05/R1-026).
// The object is only deleted for a claimed row, and a failed delete reverts the
// claim so the next run retries (a failed revert leaves an EXPIRED row whose
// object the orphan GC collects).
func (j *Janitor) expire(ctx context.Context, batch []logdom.ChunkManifest, graceCutoffUS, claimedUS int64) (int, JanitorStats) {
	var stats JanitorStats
	done := 0
	for _, listed := range batch {
		claim, ok, err := j.manifests.ClaimExpired(ctx, listed, graceCutoffUS, claimedUS)
		if err != nil {
			stats.Errors++
			j.logError("claim expired manifest", listed, err)
			continue // retried by the next run
		}
		if !ok {
			continue // another writer got there first, or the grace rules changed
		}
		if listed.S3Key != "" {
			if err := j.objects.Delete(ctx, listed.S3Key); err != nil && !errors.Is(err, objstore.ErrNotFound) {
				stats.Errors++
				j.logError("delete object", listed, err)
				if rbErr := j.manifests.RevertExpired(ctx, claim); rbErr != nil {
					j.logError("revert claim", listed, rbErr)
				}
				continue // retried by the next run (or collected by the orphan GC)
			}
			stats.Deleted++
		}
		stats.Expired++
		done++
	}
	return done, stats
}

func (j *Janitor) logError(op string, m logdom.ChunkManifest, err error) {
	if j.cfg.Logger == nil {
		return
	}
	j.cfg.Logger.Warn("retention: janitor", "op", op, "segment", m.SegmentID, "key", m.S3Key, "err", err)
}

// Run executes RunOnce immediately (after a jittered delay) and then every
// Interval until ctx is cancelled. When a lease manager is configured the loop
// runs under the "retention:janitor" singleton lease. It returns nil on a clean
// cancellation.
func (j *Janitor) Run(ctx context.Context) error {
	var err error
	if j.cfg.Leases == nil {
		err = j.loop(ctx)
	} else {
		err = j.cfg.Leases.RunWithLeaseLoop(ctx, janitorLeaseName, j.cfg.Owner, j.cfg.LeaseTTL, j.loop)
	}
	// RunWithLease reports the parent context's cancellation as its result;
	// a graceful shutdown is not an error for a background singleton.
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return nil
	}
	return err
}

// loop is the leased body of Run.
func (j *Janitor) loop(ctx context.Context) error {
	if d := j.cfg.Jitter(j.cfg.Interval); d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
	j.runAndLog(ctx)
	ticker := time.NewTicker(j.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			j.runAndLog(ctx)
		}
	}
}

func (j *Janitor) runAndLog(ctx context.Context) {
	if _, err := j.RunOnce(ctx, j.cfg.Clock.Now()); err != nil && ctx.Err() == nil {
		if j.cfg.Logger != nil {
			j.cfg.Logger.Error("retention: janitor run failed", "err", err)
		}
	}
}
