// Package compactor implements the Logging Compactor and the orphan collector
// of the cold path (docs/glseg.md §7 "合并（Compactor）", docs/storage.md §5,
// docs/domain-model.md §4).
//
// The Compactor merges the small segments of one (kind, service, receive hour)
// group into bigger ones. It reads the source segments block by block into a
// glseg builder (which de-duplicates rows by record id / (trace_id, span_id),
// docs/glseg.md §7), spools the merged segment to a temp file, uploads and
// verifies it, and only then commits "insert merged + mark sources COMPACTED" in
// one manifest transaction (docs/domain-model.md §7). Sources are not deleted
// here: the retention Janitor deletes COMPACTED objects after the grace period.
//
// Crash safety: the merged object is only visible once its manifest row exists,
// and a source only disappears once the same transaction marked it COMPACTED.
// An upload that never got committed is an orphan, collected by GCOrphans.
package compactor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/lease"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Defaults (docs/architecture.md §9, docs/storage.md §5).
const (
	// DefaultMinSegments is the smallest number of segments of one
	// (kind, service, bucket) group that triggers a merge.
	DefaultMinSegments = 2
	// DefaultMaxMergedRawBytes is the largest uncompressed size of one merged
	// segment; bigger groups are split into time-contiguous merged segments.
	DefaultMaxMergedRawBytes = 256 << 20
	// DefaultSettleAfter is how long after the end of a receive hour its segments
	// are left alone, so the Chunker is certainly done with them.
	DefaultSettleAfter = 10 * time.Minute
	// DefaultInterval is the time between two compaction runs.
	DefaultInterval = 5 * time.Minute
	// DefaultBatchLimit bounds the number of compaction groups listed per query
	// of a run (and, for the row-oriented fallback listing, the number of rows).
	DefaultBatchLimit = 500
	// DefaultBlockRawBytes is the target uncompressed block size of a merged
	// segment (block_raw_bytes = 1MiB).
	DefaultBlockRawBytes = 1 << 20
	// DefaultLeaseTTL is the TTL of the compactor singleton lease.
	DefaultLeaseTTL = 30 * time.Second
	// DefaultOrphanAge is how old an unreferenced object must be before the GC
	// deletes it (docs/glseg.md §7).
	DefaultOrphanAge = 2 * time.Hour
	// DefaultGCInterval is how often Run collects orphans.
	DefaultGCInterval = 6 * time.Hour
	// DefaultGCRate is the number of manifest lookups per second GCOrphans
	// performs (rate limited so a GC pass cannot overload the metadata database).
	DefaultGCRate = 200
	// DefaultWorkers is the number of merges (of different groups or splits) the
	// compactor pool runs concurrently (compactor.workers, C1).
	DefaultWorkers = 2
	// DefaultReadAhead is the number of source segments a merge opens ahead of
	// its builder (compactor.read_ahead, C1).
	DefaultReadAhead = 3
	// DefaultReadConcurrency is the number of block batches one merge fetches and
	// decodes in parallel (compactor.read_concurrency, C1).
	DefaultReadConcurrency = 4
	// DefaultWholeReadMaxBytes is the largest stored source size a merge fetches
	// with a single whole-object GET (compactor.whole_read_max_bytes, C1);
	// bigger sources keep the ranged read.
	DefaultWholeReadMaxBytes = 16 << 20
	// DefaultEarlyMinSegments is the number of level-0 segments of an open
	// receive hour that triggers an early merge (compactor.early_min_segments,
	// C2).
	DefaultEarlyMinSegments = 6
	// DefaultEarlyAge is how old the oldest level-0 segment of an open hour must
	// be before it is merged early (compactor.early_age, C2).
	DefaultEarlyAge = 20 * time.Minute
	// LeaseName is the name of the singleton lease of the compactor
	// (docs/architecture.md §2.2).
	LeaseName = "compactor"
	// defaultBucketTZ is the bucket_tz default (docs/architecture.md §9).
	defaultBucketTZ = "Asia/Shanghai"
	// hourUS is one hour in UTC microseconds.
	hourUS = int64(3600) * 1_000_000
	// maxReadBatchBlocks and maxReadBatchBytes bound one block read batch of the
	// merge, keeping the memory of a compaction step small.
	maxReadBatchBlocks = 32
	maxReadBatchBytes  = 8 << 20
	// maxCompactRounds bounds the "list, merge, list again" loop of one run and
	// kind (R1-002): a round that merges nothing ends the loop, the cap is only a
	// safety net against pathological churn.
	maxCompactRounds = 16
)

// Commit/merge stages reported to Metrics.GroupFailed and Metrics.StageDone.
const (
	stageRead     = "read"
	stageDecode   = "decode"
	stageEncode   = "encode"
	stagePut      = "put"
	stageVerify   = "verify"
	stageManifest = "manifest"
	stageGC       = "gc"
)

// mergeStages lists the stages every merge reports to Metrics.StageDone, in
// order. A stage that did not run (the merge failed earlier) is not reported.
var mergeStages = []string{stageRead, stageDecode, stageEncode, stagePut, stageVerify, stageManifest}

// Stats reports one compaction run.
type Stats struct {
	// Groups is the number of (kind, service, bucket) groups that had at least
	// MinSegments sources.
	Groups int
	// Merged is the number of successful merge operations.
	Merged int
	// SegmentsIn is the number of source segments merged.
	SegmentsIn int
	// SegmentsOut is the number of merged segments written.
	SegmentsOut int
	// Errors is the number of merge operations that failed.
	Errors int
	// EarlyMerged is the number of successful early (open-hour, level-1) merges
	// of this run (C2).
	EarlyMerged int
}

// Metrics receives the compactor's self-monitoring signals
// (docs/architecture.md §7: golog_compaction_backlog). Implementations must be
// safe for concurrent use.
type Metrics interface {
	// GroupMerged reports one successful merge operation. level is the level of
	// the produced segment (1 early/open-hour merge, 2 final merge), so the
	// merged-output counters can be split by level (C2, docs/perf-design.md §4).
	GroupMerged(kind logdomain.SegmentKind, level, sources int, rows, rawBytes, storedBytes int64, elapsed time.Duration)
	// StreamFallback reports one merge that detected an out-of-order source and
	// fell back to the builder path (golog_compaction_stream_fallback_total).
	StreamFallback(kind logdomain.SegmentKind)
	// GroupFailed reports one failed merge operation and its stage.
	GroupFailed(kind logdomain.SegmentKind, stage string)
	// OrphansCollected reports one GC pass (objects = manifest lookups done).
	OrphansCollected(scanned, deleted int)
	// StageDone reports the time one merge spent in one stage
	// (read, decode, encode, put, verify, manifest), so a slow merge can be
	// attributed (docs/perf-design.md §4, C1). A stage that did not run is not
	// reported. decode currently also covers Builder.Add because reading and
	// decoding are not separable in glseg.ReadLogBlocks.
	//
	// Parallel semantics (C1): read and decode are measured per prefetch and per
	// block batch and ADDED UP, so the reported value is the wall time the merge
	// spent in that stage, not the merge's elapsed time: four 30ms GETs issued in
	// parallel report 120ms of read. read + decode can therefore exceed the
	// duration passed to GroupMerged; the difference is the overlap the pipeline
	// bought. encode, put, verify and manifest are serial stages and are reported
	// as their wall time.
	StageDone(kind logdomain.SegmentKind, stage string, elapsed time.Duration)
	// GetsDone reports how many objstore GetRange calls one merge made (footer,
	// block and verify reads), i.e. what a whole-object read would replace
	// (docs/perf-design.md §4, C1).
	GetsDone(kind logdomain.SegmentKind, gets int64)
	// InflightBytes reports the uncompressed bytes reserved by the merges that
	// are running now (golog_compaction_inflight_bytes, C1). The value is the
	// current reservation, not a delta.
	InflightBytes(n int64)
	// WorkersBusy reports the number of merges running concurrently
	// (golog_compaction_workers_busy, C1). The value is the current count.
	WorkersBusy(n int)
}

// NoopMetrics is the default Metrics implementation.
type NoopMetrics struct{}

// GroupMerged implements Metrics.
func (NoopMetrics) GroupMerged(logdomain.SegmentKind, int, int, int64, int64, int64, time.Duration) {}

// StreamFallback implements Metrics.
func (NoopMetrics) StreamFallback(logdomain.SegmentKind) {}

// GroupFailed implements Metrics.
func (NoopMetrics) GroupFailed(logdomain.SegmentKind, string) {}

// OrphansCollected implements Metrics.
func (NoopMetrics) OrphansCollected(int, int) {}

// StageDone implements Metrics.
func (NoopMetrics) StageDone(logdomain.SegmentKind, string, time.Duration) {}

// GetsDone implements Metrics.
func (NoopMetrics) GetsDone(logdomain.SegmentKind, int64) {}

// InflightBytes implements Metrics.
func (NoopMetrics) InflightBytes(int64) {}

// WorkersBusy implements Metrics.
func (NoopMetrics) WorkersBusy(int) {}

// Config configures a Compactor. Manifest and Store are required.
type Config struct {
	// Manifest reads and commits the segment manifest (required).
	Manifest logdomain.ChunkManifestRepository
	// Store holds the segment objects (required).
	Store objstore.Store
	// Leases elects the single compactor of a deployment; nil means "no leasing"
	// (single process, tests).
	Leases *lease.Manager
	// NodeID is the lease owner (default "compactor-<pid>").
	NodeID string
	// BucketLocation is bucket_tz (nil means Asia/Shanghai).
	BucketLocation *time.Location
	// MinSegments is the smallest group size that is merged (default 2).
	MinSegments int
	// MaxMergedRawBytes caps the uncompressed size of one merged segment
	// (default 256MiB).
	MaxMergedRawBytes int64
	// SettleAfter is the quiet period after the end of a receive hour before its
	// segments are merged (default 10m).
	SettleAfter time.Duration
	// OrphanAge is how old an unreferenced object must be before the GC deletes
	// it (default DefaultOrphanAge, 2h). It is wired from
	// compactor.orphan_age (HI-11).
	OrphanAge time.Duration
	// Interval is the time between two runs of Run (default 5m).
	Interval time.Duration
	// BatchLimit bounds the number of compaction groups whose members are loaded
	// per query (default 500). The rows of a group are all loaded, so the number
	// of manifest rows read can be BatchLimit * group size. A run repeats the
	// query until the eligible set is drained (R1-002).
	BatchLimit int
	// TempDir is the spool directory of merged segments (default os.TempDir).
	TempDir string
	// Clock drives the settle rule and segment timestamps (default system clock).
	Clock kernel.Clock
	// Logger receives diagnostics (default slog.Default).
	Logger *slog.Logger
	// BlockRawBytes is the target uncompressed block size (default 1MiB).
	BlockRawBytes int
	// Metrics receives counters; nil means NoopMetrics.
	Metrics Metrics
	// GCInterval is how often Run collects orphan objects (default
	// DefaultGCInterval).
	GCInterval time.Duration
	// LeaseTTL is the TTL of the singleton lease Run holds (default
	// DefaultLeaseTTL).
	LeaseTTL time.Duration
	// Workers is the number of merges (of different groups or splits) the pool
	// runs concurrently (default 2, compactor.workers).
	Workers int
	// ReadAhead is the number of source segments a merge opens ahead of the one
	// it is feeding to the builder (default 3, compactor.read_ahead).
	ReadAhead int
	// ReadConcurrency is the number of block batches of one source that are
	// fetched and decoded in parallel (default 4, compactor.read_concurrency).
	ReadConcurrency int
	// WholeReadMaxBytes is the largest stored source a merge fetches with one
	// whole-object GET (default 16MiB, compactor.whole_read_max_bytes); 0 keeps
	// every source on the ranged read path.
	WholeReadMaxBytes int64
	// MaxInflightRawBytes is the memory budget of the merges running concurrently
	// (default MaxMergedRawBytes, compactor.max_inflight_raw_bytes): a split
	// reserves its uncompressed size before it starts and a split bigger than the
	// budget runs alone. 0 means "the whole budget", i.e. MaxMergedRawBytes.
	MaxInflightRawBytes int64
	// EarlyMerge enables the tiered (open-hour) compaction of C2: while a receive
	// hour is still open, a group of at least EarlyMinSegments level-0 segments
	// whose oldest member is older than EarlyAge is merged into one level-1
	// segment, so the most frequently queried hour holds far fewer segments.
	// Default false (compactor.early_merge): the pass costs an extra rewrite of
	// the recent hour, so it is opt-in.
	EarlyMerge bool
	// EarlyMinSegments is the smallest number of level-0 segments of an open
	// hour that triggers an early merge (default 6,
	// compactor.early_min_segments).
	EarlyMinSegments int
	// EarlyAge is how old the oldest level-0 segment of an open hour must be
	// before the group is merged early (default 20m, compactor.early_age).
	EarlyAge time.Duration
	// OnRun, when set, is called with the statistics of every successful RunOnce
	// of Run (the composition root publishes golog_compaction_backlog there).
	OnRun func(Stats)
}

// withDefaults validates cfg and fills in the defaults.
func (c Config) withDefaults() (Config, error) {
	if c.Manifest == nil {
		return c, errors.New("compactor: Manifest is required")
	}
	if c.Store == nil {
		return c, errors.New("compactor: Store is required")
	}
	if c.BucketLocation == nil {
		loc, err := time.LoadLocation(defaultBucketTZ)
		if err != nil {
			return c, fmt.Errorf("compactor: load bucket_tz %q: %w", defaultBucketTZ, err)
		}
		c.BucketLocation = loc
	}
	if c.MinSegments == 0 {
		c.MinSegments = DefaultMinSegments
	}
	if c.MinSegments < 0 {
		return c, errors.New("compactor: negative MinSegments")
	}
	if c.MaxMergedRawBytes == 0 {
		c.MaxMergedRawBytes = DefaultMaxMergedRawBytes
	}
	if c.MaxMergedRawBytes < 0 {
		return c, errors.New("compactor: negative MaxMergedRawBytes")
	}
	if c.SettleAfter == 0 {
		c.SettleAfter = DefaultSettleAfter
	}
	if c.SettleAfter < 0 {
		return c, errors.New("compactor: negative SettleAfter")
	}
	if c.OrphanAge == 0 {
		c.OrphanAge = DefaultOrphanAge
	}
	if c.OrphanAge < 0 {
		return c, errors.New("compactor: negative OrphanAge")
	}
	if c.Interval == 0 {
		c.Interval = DefaultInterval
	}
	if c.Interval < 0 {
		return c, errors.New("compactor: negative Interval")
	}
	if c.BatchLimit == 0 {
		c.BatchLimit = DefaultBatchLimit
	}
	if c.BatchLimit < 0 {
		return c, errors.New("compactor: negative BatchLimit")
	}
	if c.TempDir == "" {
		c.TempDir = os.TempDir()
	}
	if c.Clock == nil {
		c.Clock = kernel.SystemClock{}
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.BlockRawBytes == 0 {
		c.BlockRawBytes = DefaultBlockRawBytes
	}
	if c.BlockRawBytes < 0 {
		return c, errors.New("compactor: negative BlockRawBytes")
	}
	if c.Metrics == nil {
		c.Metrics = NoopMetrics{}
	}
	if c.GCInterval == 0 {
		c.GCInterval = DefaultGCInterval
	}
	if c.GCInterval < 0 {
		return c, errors.New("compactor: negative GCInterval")
	}
	if c.LeaseTTL == 0 {
		c.LeaseTTL = DefaultLeaseTTL
	}
	if c.LeaseTTL < 0 {
		return c, errors.New("compactor: negative LeaseTTL")
	}
	if c.NodeID == "" {
		c.NodeID = fmt.Sprintf("compactor-%d", os.Getpid())
	}
	// C1 merge pipeline (docs/perf-design.md §4).
	if c.Workers == 0 {
		c.Workers = DefaultWorkers
	}
	if c.Workers < 0 {
		return c, errors.New("compactor: negative Workers")
	}
	if c.ReadAhead == 0 {
		c.ReadAhead = DefaultReadAhead
	}
	if c.ReadAhead < 0 {
		return c, errors.New("compactor: negative ReadAhead")
	}
	if c.ReadConcurrency == 0 {
		c.ReadConcurrency = DefaultReadConcurrency
	}
	if c.ReadConcurrency < 0 {
		return c, errors.New("compactor: negative ReadConcurrency")
	}
	if c.WholeReadMaxBytes == 0 {
		c.WholeReadMaxBytes = DefaultWholeReadMaxBytes
	}
	if c.WholeReadMaxBytes < 0 {
		return c, errors.New("compactor: negative WholeReadMaxBytes")
	}
	if c.MaxInflightRawBytes == 0 {
		c.MaxInflightRawBytes = c.MaxMergedRawBytes
	}
	if c.MaxInflightRawBytes < 0 {
		return c, errors.New("compactor: negative MaxInflightRawBytes")
	}
	// C2 tiered (open-hour) compaction (docs/perf-design.md §4).
	if c.EarlyMinSegments == 0 {
		c.EarlyMinSegments = DefaultEarlyMinSegments
	}
	if c.EarlyMinSegments < 2 {
		return c, fmt.Errorf("compactor: early_min_segments must be >= 2, got %d", c.EarlyMinSegments)
	}
	if c.EarlyAge == 0 {
		c.EarlyAge = DefaultEarlyAge
	}
	if c.EarlyAge < 0 {
		return c, errors.New("compactor: negative EarlyAge")
	}
	return c, nil
}

// Compactor merges small segments and collects orphan objects. It is safe for
// concurrent RunOnce calls (the manifest transaction keeps the result
// consistent), but Run is meant to be the only caller in a deployment.
type Compactor struct {
	cfg Config
	// budget is the memory budget of the concurrent merges
	// (compactor.max_inflight_raw_bytes, C1).
	budget *memBudget
	// busy counts the merges running now (golog_compaction_workers_busy).
	busy atomic.Int64
}

// New validates cfg and returns a Compactor. It performs no I/O.
func New(cfg Config) (*Compactor, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	c := &Compactor{cfg: cfg}
	c.budget = newMemBudget(cfg.MaxInflightRawBytes, c.cfg.Metrics.InflightBytes)
	return c, nil
}

// setWorkersBusy adjusts the number of running merges by delta and publishes it
// to the golog_compaction_workers_busy gauge.
func (c *Compactor) setWorkersBusy(delta int64) {
	n := c.busy.Add(delta)
	if n < 0 {
		n = 0
	}
	c.cfg.Metrics.WorkersBusy(int(n))
}

// Config returns the effective configuration.
func (c *Compactor) Config() Config { return c.cfg }

// RunOnce merges every eligible group whose receive hour ended at least
// SettleAfter ago, for both kinds. Failures of one group are counted in
// Stats.Errors and do not abort the run; a cancelled context stops the run and
// is returned.
//
// The eligible set is worked off in rounds until a round merges nothing, so a
// backlog larger than one BatchLimit page makes progress within a single run
// (R1-002). Merging removes a group from the eligible set (its members become
// COMPACTED and only one merged segment stays COMMITTED), which is what makes
// the oldest-bucket-first order advance instead of re-reading its own head.
func (c *Compactor) RunOnce(ctx context.Context) (Stats, error) {
	var stats Stats
	if ctx == nil {
		return stats, errors.New("compactor: nil context")
	}
	now := c.cfg.Clock.Now().UTC()
	beforeUS := now.Add(-c.cfg.SettleAfter - time.Hour).UnixMicro()

	// C2 tiered compaction: while an hour is still open (current and previous
	// receive hour), groups that accumulated enough level-0 segments are merged
	// early into level-1 segments, so the most frequently queried hour holds far
	// fewer segments. The final pass below then treats those level-1 segments like
	// any other member of a closed hour. Disabled by default.
	if c.cfg.EarlyMerge {
		for _, kind := range []logdomain.SegmentKind{logdomain.SegmentLog, logdomain.SegmentSpan} {
			if err := c.compactKind(ctx, c.earlyPass(kind, beforeUS, now.UnixMicro()), &stats); err != nil {
				return stats, err
			}
		}
	}
	for _, kind := range []logdomain.SegmentKind{logdomain.SegmentLog, logdomain.SegmentSpan} {
		if err := c.compactKind(ctx, c.finalPass(kind, beforeUS), &stats); err != nil {
			return stats, err
		}
	}
	return stats, nil
}

// compactPass describes one listing/merge pass of a run: the manifest query, the
// split size cap, the level of the produced segments and whether it is the early
// (open-hour) pass.
type compactPass struct {
	kind   logdomain.SegmentKind
	query  logdomain.CompactableGroupQuery
	level  int
	maxRaw int64
	early  bool
}

// finalPass is the closed-hour pass: every COMMITTED segment of a bucket that
// ended at least settle_after ago, merged into level-2 segments.
func (c *Compactor) finalPass(kind logdomain.SegmentKind, beforeUS int64) compactPass {
	return compactPass{
		kind: kind,
		query: logdomain.CompactableGroupQuery{
			Kind:           kind,
			BeforeBucketUS: beforeUS,
			MinGroupSize:   c.cfg.MinSegments,
			LimitGroups:    c.cfg.BatchLimit,
			// Only segments that can still be merged with MinSegments-1 others
			// count; see CompactableGroupQuery.MaxSegmentRawBytes. The bound is
			// max/MinSegments rather than max/2: with MinSegments > 2, a group of
			// min-sized-but-max/2 segments would never fit MinSegments rows into
			// one split, yet it would keep occupying the LimitGroups window and
			// starve later groups.
			MaxSegmentRawBytes: c.maxSelectableSegmentRawBytes(),
		},
		level:  2,
		maxRaw: c.cfg.MaxMergedRawBytes,
	}
}

// earlyPass is the open-hour pass of C2: level-0 segments of buckets that are NOT
// yet due for the final merge (bucket_start_us >= beforeUS, i.e. the current and
// the previous receive hour), at least early_min_segments of them, oldest one at
// least early_age old, merged into level-1 segments.
//
// The split cap is half of max_merged_raw_bytes so an early output stays below
// the final pass's per-segment selection bound (max/MinSegments) and can still be
// merged into a level-2 segment once the hour closes.
func (c *Compactor) earlyPass(kind logdomain.SegmentKind, beforeUS, nowUS int64) compactPass {
	minGroup := c.cfg.EarlyMinSegments
	maxRaw := c.cfg.MaxMergedRawBytes / 2
	if maxRaw <= 0 {
		maxRaw = c.cfg.MaxMergedRawBytes
	}
	bound := int64(0)
	if maxRaw > 0 && minGroup > 1 {
		bound = maxRaw/int64(minGroup) + 1
	}
	return compactPass{
		kind: kind,
		query: logdomain.CompactableGroupQuery{
			Kind:               kind,
			OpenHours:          true,
			OpenAfterUS:        beforeUS,
			NowUS:              nowUS,
			MinOldestAgeUS:     int64(c.cfg.EarlyAge / time.Microsecond),
			MinGroupSize:       minGroup,
			LimitGroups:        c.cfg.BatchLimit,
			MaxSegmentRawBytes: bound,
		},
		level:  1,
		maxRaw: maxRaw,
		early:  true,
	}
}

// compactKind merges the eligible groups of one pass. It repeats until a round
// finds nothing left to merge (or nothing succeeds) and never retries a group
// that failed in the same run, so a persistent failure cannot turn the round loop
// into a retry storm.
//
// The splits of one round are run by a pool of compactor.workers goroutines
// (docs/perf-design.md §4 item 4): different groups do not depend on each other
// (every CommitCompaction is its own manifest transaction) and the splits of one
// group are disjoint source sets, so they may run concurrently. Listing, the
// failed/seen bookkeeping, the statistics and the log lines stay in this
// goroutine, so they are deterministic and need no lock.
func (c *Compactor) compactKind(ctx context.Context, pass compactPass, stats *Stats) error {
	kind := pass.kind
	minGroup := pass.query.MinGroupSize
	seen := make(map[groupKey]struct{})
	failed := make(map[groupKey]struct{})
	for round := 0; round < maxCompactRounds; round++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		rows, err := c.listCompactable(ctx, pass)
		if err != nil {
			return fmt.Errorf("compactor: list compactable %s segments: %w", kind, err)
		}
		if len(rows) == 0 {
			return nil
		}
		groups := groupRows(rows)
		var units []mergeUnit
		for _, key := range sortedGroupKeys(groups) {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, bad := failed[key]; bad {
				continue
			}
			members := groups[key]
			if len(members) < minGroup {
				continue // singletons (and groups below the pass minimum) are never merged
			}
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				stats.Groups++
			}
			splits := planSplits(members, pass.maxRaw)
			mergeable := mergeableSplits(splits, minGroup)
			if len(mergeable) == 0 {
				// The group cannot yield a whole batch under the size cap. Do not
				// count it as failed (a later run may see the same rows) and do not
				// retry it in this run: the selection already excludes groups whose
				// members are too large for minGroup to fit, so this is only a
				// guard for the row-oriented fallback listing.
				continue
			}
			for _, split := range mergeable {
				units = append(units, mergeUnit{key: key, split: split, level: pass.level})
			}
		}
		if len(units) == 0 {
			return nil
		}
		results, err := c.runMergeUnits(ctx, pass, units)
		if err != nil {
			return err
		}
		mergedThisRound := 0
		for _, res := range results {
			key, split := res.unit.key, res.unit.split
			if res.err != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return ctxErr
				}
				failed[key] = struct{}{}
				stats.Errors++
				c.cfg.Metrics.GroupFailed(kind, stageOf(res.err))
				c.cfg.Logger.Warn("compaction group failed",
					"kind", kind.String(), "service", key.service,
					"bucket_start_us", key.bucketUS, "sources", len(split),
					"level", pass.level, "error", res.err)
				continue
			}
			merged := res.merged
			mergedThisRound++
			stats.Merged++
			stats.SegmentsIn += len(split)
			stats.SegmentsOut++
			if pass.early {
				stats.EarlyMerged++
			}
			c.cfg.Logger.Info("segments compacted",
				"kind", kind.String(), "service", key.service, "bucket_start_us", key.bucketUS,
				"sources", len(split), "merged_segment_id", merged.SegmentID,
				"level", merged.Level,
				"rows", merged.RowCount, "raw_bytes", merged.RawBytes, "stored_bytes", merged.StoredBytes)
		}
		if mergedThisRound == 0 {
			return nil
		}
	}
	return nil
}

// mergeUnit is one merge the pool runs: the sources of one split of one group.
type mergeUnit struct {
	key   groupKey
	split []logdomain.ChunkManifest
	// level is the manifest level of the produced segment (1 early merge, 2
	// final merge; C2).
	level int
}

// mergeUnitResult is the outcome of one mergeUnit. Every worker writes only its
// own index, so the results slice needs no lock.
type mergeUnitResult struct {
	unit   mergeUnit
	merged logdomain.ChunkManifest
	err    error
}

// runMergeUnits runs the units with at most cfg.Workers merges in flight and
// returns one result per unit, in unit order. When ctx is done the dispatch stops
// immediately, the running merges are waited for (no goroutine outlives the call)
// and ctx.Err() is returned. A failing merge does not stop the others: the
// failure isolation is the caller's per-group bookkeeping.
func (c *Compactor) runMergeUnits(ctx context.Context, pass compactPass, units []mergeUnit) ([]mergeUnitResult, error) {
	kind := pass.kind
	results := make([]mergeUnitResult, len(units))
	workers := c.cfg.Workers
	if workers < 1 {
		workers = 1
	}
	if workers > len(units) {
		workers = len(units)
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case i, ok := <-jobs:
					if !ok {
						return
					}
					merged, err := c.mergeSplit(ctx, kind, units[i].split, units[i].level)
					results[i] = mergeUnitResult{unit: units[i], merged: merged, err: err}
				}
			}
		}()
	}
dispatch:
	for i := range units {
		select {
		case <-ctx.Done():
			break dispatch
		case jobs <- i:
		}
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return results, nil
}

// listCompactable returns the COMMITTED members of the eligible compaction groups
// of one pass. The group-oriented repository query is preferred: the row-oriented
// ListCompactable window returns the alphabetically first services' rows, whose
// unmergeable singletons can occupy it forever (R1-002). Implementations that do
// not offer the group query (test doubles) still work through the fallback — but
// only for the final pass: the row-oriented query cannot express the open-hour
// constraints, so the early pass is skipped for such a repository (the Compactor
// needs the group lister for C2, which both production repositories implement).
func (c *Compactor) listCompactable(ctx context.Context, pass compactPass) ([]logdomain.ChunkManifest, error) {
	lister, ok := c.cfg.Manifest.(logdomain.CompactableGroupLister)
	if !ok {
		if pass.query.OpenHours {
			return nil, nil
		}
		return c.cfg.Manifest.ListCompactable(ctx, pass.kind, pass.query.BeforeBucketUS, c.cfg.BatchLimit)
	}
	return lister.ListCompactableGroups(ctx, pass.query)
}

// maxSelectableSegmentRawBytes is the raw-size bound of the segments the group
// query may return: MaxMergedRawBytes/MinSegments+1, i.e. raw <= max/MinSegments.
// Any MinSegments such members then fit into one split, so every returned group
// (>= MinSegments members) is guaranteed to yield a merge. It returns 0 (no
// filter) when MaxMergedRawBytes is not positive.
func (c *Compactor) maxSelectableSegmentRawBytes() int64 {
	if c.cfg.MaxMergedRawBytes <= 0 {
		return 0
	}
	n := c.cfg.MinSegments
	if n < 2 {
		n = 2
	}
	return c.cfg.MaxMergedRawBytes/int64(n) + 1
}

// mergeableSplits returns the splits that hold at least minSegments sources.
func mergeableSplits(splits [][]logdomain.ChunkManifest, minSegments int) [][]logdomain.ChunkManifest {
	out := splits[:0]
	for _, split := range splits {
		if len(split) >= minSegments {
			out = append(out, split)
		}
	}
	return out
}

// Run runs RunOnce every Interval until ctx is done, under the "compactor"
// singleton lease when Leases is configured, and collects orphan objects every
// GCInterval. The first run is jittered so parallel deployments do not
// sync up.
func (c *Compactor) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("compactor: nil context")
	}
	loop := func(ctx context.Context) error {
		if err := sleepCtx(ctx, c.jitter()); err != nil {
			return err
		}
		ticker := time.NewTicker(c.cfg.Interval)
		defer ticker.Stop()
		nextGC := c.cfg.Clock.Now().Add(c.cfg.GCInterval)
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
				stats, err := c.RunOnce(ctx)
				switch {
				case err == nil:
					if c.cfg.OnRun != nil {
						c.cfg.OnRun(stats)
					}
					c.cfg.Logger.Debug("compaction run finished", "groups", stats.Groups,
						"merged", stats.Merged, "segments_in", stats.SegmentsIn,
						"segments_out", stats.SegmentsOut, "errors", stats.Errors)
				case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
					return err
				default:
					c.cfg.Logger.Error("compaction run failed", "error", err)
				}
				if !c.cfg.Clock.Now().Before(nextGC) {
					if _, err := c.GCOrphans(ctx); err != nil {
						if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
							return err
						}
						c.cfg.Logger.Error("orphan GC failed", "error", err)
						c.cfg.Metrics.GroupFailed(logdomain.SegmentLog, stageGC)
					}
					nextGC = c.cfg.Clock.Now().Add(c.cfg.GCInterval)
				}
			}
		}
	}
	if c.cfg.Leases != nil {
		return c.cfg.Leases.RunWithLeaseLoop(ctx, LeaseName, c.cfg.NodeID, c.cfg.LeaseTTL, loop)
	}
	return loop(ctx)
}

// jitter returns a random delay in [0, Interval) so replicas do not run in
// lockstep.
func (c *Compactor) jitter() time.Duration {
	if c.cfg.Interval <= 0 {
		return 0
	}
	n := time.Now().UnixNano()
	if n < 0 {
		n = -n
	}
	return time.Duration(n % int64(c.cfg.Interval))
}

// sleepCtx waits for d or until ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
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

// stageError tags a failure with the merge stage it happened in.
type stageError struct {
	stage string
	err   error
}

func (e *stageError) Error() string { return "compactor: " + e.stage + ": " + e.err.Error() }

func (e *stageError) Unwrap() error { return e.err }

// stageOf returns the stage of err.
func stageOf(err error) string {
	var se *stageError
	if errors.As(err, &se) {
		return se.stage
	}
	return stageRead
}

// glsegKind maps the manifest kind onto the glseg kind.
func glsegKind(k logdomain.SegmentKind) glseg.Kind {
	if k == logdomain.SegmentSpan {
		return glseg.KindSpan
	}
	return glseg.KindLog
}

// objectMeta returns the user metadata stored with a segment object
// (docs/glseg.md §2).
func objectMeta(meta *glseg.Meta) map[string]string {
	return map[string]string{
		"golog-format": strconv.Itoa(int(meta.FormatVersion)),
		"golog-kind":   string(meta.Kind),
		"golog-rows":   strconv.FormatInt(meta.Rows, 10),
	}
}

// GCOrphans deletes the objects under logs/ and spans/ that are older than
// Config.OrphanAge and have no manifest row in any state (docs/glseg.md §7).
// Manifest lookups are rate limited to DefaultGCRate per second.
func (c *Compactor) GCOrphans(ctx context.Context) (int, error) {
	if ctx == nil {
		return 0, errors.New("compactor: nil context")
	}
	cutoff := c.cfg.Clock.Now().UTC().Add(-c.cfg.OrphanAge)
	limiter := newRateLimiter(DefaultGCRate)
	stateLookup, haveStates := c.cfg.Manifest.(logdomain.SegmentStateLookup)
	checker, batched := c.cfg.Manifest.(logdomain.SegmentExistenceChecker)
	deleted, scanned := 0, 0

	type candidate struct {
		key     string
		id      string
		modTime time.Time
	}
	var batch []candidate
	remove := func(cd candidate) error {
		if err := c.cfg.Store.Delete(ctx, cd.key); err != nil {
			return fmt.Errorf("compactor: delete orphan %q: %w", cd.key, err)
		}
		deleted++
		c.cfg.Logger.Info("orphan segment object deleted", "key", cd.key, "mod_time", cd.modTime)
		return nil
	}
	// flush resolves the collected candidates with one manifest query (or one Get
	// each when the repository has no batch lookup) and deletes the orphans.
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		defer func() { batch = batch[:0] }()
		if err := limiter.wait(ctx); err != nil {
			return err
		}
		scanned += len(batch)
		ids := make([]string, len(batch))
		for i, cd := range batch {
			ids[i] = cd.id
		}
		if haveStates {
			// A manifest row in state EXPIRED no longer references its object:
			// a Janitor whose claim revert failed leaves such a row behind, and
			// the GC is the self-healing cleaner for that object.
			states, err := stateLookup.SegmentStates(ctx, ids)
			if err != nil {
				return fmt.Errorf("compactor: look up %d manifest rows: %w", len(ids), err)
			}
			for _, cd := range batch {
				if state, ok := states[cd.id]; ok && state != logdomain.ChunkExpired {
					continue // a row in any other state still references the object
				}
				if err := remove(cd); err != nil {
					return err
				}
			}
			return nil
		}
		if batched {
			existing, err := checker.ExistingSegmentIDs(ctx, ids)
			if err != nil {
				return fmt.Errorf("compactor: look up %d manifest rows: %w", len(ids), err)
			}
			for _, cd := range batch {
				if _, ok := existing[cd.id]; ok {
					continue // a row exists in some state: keep the object
				}
				if err := remove(cd); err != nil {
					return err
				}
			}
			return nil
		}
		for _, cd := range batch {
			rec, err := c.cfg.Manifest.Get(ctx, cd.id)
			switch {
			case err == nil:
				if rec.State != logdomain.ChunkExpired {
					continue
				}
			case errors.Is(err, logdomain.ErrNotFound):
			default:
				return fmt.Errorf("compactor: look up manifest row %q: %w", cd.id, err)
			}
			if err := remove(cd); err != nil {
				return err
			}
		}
		return nil
	}

	for _, prefix := range []string{"logs/", "spans/"} {
		err := c.cfg.Store.List(ctx, prefix, func(info objstore.ObjectInfo) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			// Never touch a fresh object: an upload whose manifest commit is still
			// in flight must not be deleted.
			if !info.ModTime.Before(cutoff) {
				return nil
			}
			id := segmentIDFromKey(info.Key)
			if id == "" {
				return nil
			}
			batch = append(batch, candidate{key: info.Key, id: id, modTime: info.ModTime})
			if len(batch) >= gcBatchSize {
				return flush()
			}
			return nil
		})
		if err == nil {
			err = flush()
		}
		if err != nil {
			c.cfg.Metrics.OrphansCollected(scanned, deleted)
			return deleted, err
		}
	}
	c.cfg.Metrics.OrphansCollected(scanned, deleted)
	return deleted, nil
}

// gcBatchSize is the number of candidate objects resolved by one manifest query
// in GCOrphans.
const gcBatchSize = 500

// segmentIDFromKey extracts the segment id (file name stem) of a segment object
// key. It returns "" for keys that are not glseg segment objects.
func segmentIDFromKey(key string) string {
	base := key
	for i := len(key) - 1; i >= 0; i-- {
		if key[i] == '/' {
			base = key[i+1:]
			break
		}
	}
	const suffix = ".glseg"
	if len(base) <= len(suffix) || base[len(base)-len(suffix):] != suffix {
		return ""
	}
	id := base[:len(base)-len(suffix)]
	if len(id) != 32 {
		return ""
	}
	for i := 0; i < len(id); i++ {
		ch := id[i]
		if (ch < '0' || ch > '9') && (ch < 'a' || ch > 'f') {
			return ""
		}
	}
	return id
}

// rateLimiter is a token bucket used to bound the manifest lookups of the GC.
type rateLimiter struct {
	mu       sync.Mutex
	rate     float64 // tokens per second
	burst    float64
	tokens   float64
	last     time.Time
	initOnce bool
}

// newRateLimiter returns a limiter allowing rate operations per second with a
// burst equal to one second of operations.
func newRateLimiter(rate int) *rateLimiter {
	if rate < 1 {
		rate = 1
	}
	return &rateLimiter{rate: float64(rate), burst: float64(rate), tokens: float64(rate)}
}

// wait blocks until one token is available or ctx is done.
func (l *rateLimiter) wait(ctx context.Context) error {
	for {
		l.mu.Lock()
		now := time.Now()
		if !l.initOnce {
			l.initOnce = true
			l.last = now
		}
		elapsed := now.Sub(l.last).Seconds()
		if elapsed > 0 {
			l.tokens = min(l.burst, l.tokens+elapsed*l.rate)
			l.last = now
		}
		if l.tokens >= 1 {
			l.tokens--
			l.mu.Unlock()
			return nil
		}
		wait := time.Duration((1 - l.tokens) / l.rate * float64(time.Second))
		l.mu.Unlock()
		if wait < time.Millisecond {
			wait = time.Millisecond
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

// sortedGroupKeys returns the group keys in a deterministic order (kind, bucket,
// service).
func sortedGroupKeys(groups map[groupKey][]logdomain.ChunkManifest) []groupKey {
	keys := make([]groupKey, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].kind != keys[j].kind {
			return keys[i].kind < keys[j].kind
		}
		if keys[i].bucketUS != keys[j].bucketUS {
			return keys[i].bucketUS < keys[j].bucketUS
		}
		return keys[i].service < keys[j].service
	})
	return keys
}
