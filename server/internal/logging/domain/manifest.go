package domain

import (
	"context"
	"errors"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// SegmentKind says whether a segment holds logs or spans. The numeric values are
// stored in chunk_manifest.kind.
type SegmentKind uint8

const (
	SegmentLog  SegmentKind = 1
	SegmentSpan SegmentKind = 2
)

// String returns "log" or "span".
func (k SegmentKind) String() string {
	switch k {
	case SegmentLog:
		return "log"
	case SegmentSpan:
		return "span"
	}
	return "unknown"
}

// ChunkState is the persisted lifecycle state of a segment (docs/domain-model.md,
// LogChunk). OPEN..VERIFIED exist only in the Chunker's memory.
type ChunkState uint8

const (
	ChunkCommitted ChunkState = 1
	ChunkCompacted ChunkState = 2
	ChunkExpired   ChunkState = 3
)

// ChunkManifest is one row of chunk_manifest (docs/ddl/mysql/001_meta.sql).
type ChunkManifest struct {
	SegmentID     string
	Kind          SegmentKind
	Service       string
	BucketStartUS int64 // receive-hour bucket start (bucket_tz aligned), UTC µs
	MinTsUS       int64 // event-time range (spans: start_us)
	MaxTsUS       int64
	MinRecvUS     int64
	MaxRecvUS     int64
	RowCount      int64
	RawBytes      int64
	StoredBytes   int64
	S3Key         string
	// FooterLen is the exact footer length in bytes of the segment object
	// (glseg.Meta.FooterLen, chunk_manifest.footer_len). 0 means unknown: readers
	// then fall back to the speculative tail read (docs/glseg.md §3.4).
	FooterLen int64
	// Level is the compaction level of the segment (chunk_manifest.level):
	// 0 = fresh from the Chunker, 1 = produced by an early (open-hour) merge,
	// 2 = produced by the final merge of a closed hour (docs/storage.md §3.2.1).
	Level         int
	FormatVersion int
	State         ChunkState
	SupersededBy  string
	// Source of a freshly chunked segment (empty for merged segments).
	SourcePartition *int
	SourceEntryFrom string
	SourceEntryTo   string
	CreatedUS       int64
	UpdatedUS       int64
}

// ErrNotFound is returned by repositories when a row does not exist.
var ErrNotFound = errors.New("logging: not found")

// ErrSourcesChanged is returned by CommitCompaction when at least one source
// segment is no longer COMMITTED (it was expired or compacted by another run
// meanwhile). The merged row must not be published in that case (R1-026):
// committing it would re-publish already expired data to the query path.
var ErrSourcesChanged = errors.New("logging: compaction sources are no longer committed")

// DefaultQueryLimit is the row limit Find applies when ManifestQuery.Limit is
// 0. It keeps a manifest listing bounded even when the caller forgets to pass a
// limit (R1-019: a 24h /ops/chunks request must never materialise an unbounded
// result set).
const DefaultQueryLimit = 20000

// ManifestQuery selects COMMITTED segments whose event-time range may overlap Range.
// Implementations MUST use the bucket pre-filter of docs/storage.md §3.2
// (bucket_start in [from-1h-5min, to+24h]) and then the exact
// min_ts <= to-1 AND max_ts >= from test.
type ManifestQuery struct {
	Kind     SegmentKind
	Services []string // empty = all services
	Range    kernel.TimeRange
	// Limit bounds the number of returned rows (0 = DefaultQueryLimit). The
	// rows are the first ones in the documented order (MinTsUS ascending).
	Limit int
}

// CompactableGroupQuery selects the segments of the (kind, service, receive
// bucket) groups the Compactor may merge.
//
// A group is eligible when it holds at least MinGroupSize COMMITTED segments of
// kind whose BucketStartUS is strictly before BeforeBucketUS. Only the
// LimitGroups eligible groups with the oldest bucket are returned (together
// with every COMMITTED member of those groups), so successive calls advance over
// the backlog instead of re-reading the head of an alphabetical service order
// (R1-002: no starvation of the tail of the (service, bucket) order).
//
// A single Chunker partition produces several segments for the same (service,
// receive hour) — one per builder rollover (size target, age target, memory
// pressure) — and a service normally lives on exactly one partition, so the
// group members are those per-rollover segments. Merging therefore has to be
// driven by (kind, service, bucket) and never by partition.
type CompactableGroupQuery struct {
	Kind           SegmentKind
	BeforeBucketUS int64
	// MinGroupSize is the smallest group size that is worth merging (< 2 means
	// "no filter", which the Compactor must not use: singletons are skipped).
	MinGroupSize int
	// LimitGroups bounds the number of groups returned (<= 0 means "no bound",
	// which no caller should use).
	LimitGroups int
	// MaxSegmentRawBytes, when > 0, restricts both the group counting and the
	// returned members to segments with raw_bytes < MaxSegmentRawBytes. The
	// Compactor passes MaxMergedRawBytes/MinSegments+1 (raw <= max/MinSegments),
	// so any MinSegments such segments fit into one merged segment and every
	// listed group (>= MinGroupSize members) yields a real merge. Without it a
	// group of already-large segments (two 150MiB segments against a 256MiB cap)
	// would stay "eligible" forever, never merge, and eventually fill the
	// LimitGroups window (starvation).
	MaxSegmentRawBytes int64

	// ---- C2 (perf/c2-streaming): tiered (open-hour) compaction -------------
	// OpenHours selects the early-merge mode: the groups of the receive hours
	// that are NOT yet due for the final merge instead of the closed ones. A
	// group is eligible when it holds at least MinGroupSize COMMITTED LEVEL-0
	// segments, its bucket starts at or after OpenAfterUS (i.e. it is the current
	// or the previous receive hour) and its oldest member is older than
	// MinOldestAgeUS (created_us < NowUS-MinOldestAgeUS). Level-1 members are not
	// counted or returned, so an early merge never re-merges its own output.
	//
	// The final (closed-hour) mode leaves OpenHours false: it counts and returns
	// members of every level, so a group's level-1 segments and the level-0
	// segments that arrived later are merged together again.
	OpenHours bool
	// OpenAfterUS is the bucket cutoff of the open-hour mode: buckets with
	// bucket_start_us >= OpenAfterUS are still open (the final merge uses the same
	// value as its exclusive BeforeBucketUS cutoff).
	OpenAfterUS int64
	// NowUS is the current time (UTC µs) the open-hour age rule is evaluated at.
	NowUS int64
	// MinOldestAgeUS is the minimum age of the OLDEST member of an open-hour
	// group: the group is only merged when min(created_us) < NowUS-MinOldestAgeUS.
	MinOldestAgeUS int64
}

// SegmentExistenceChecker is an optional extension of ChunkManifestRepository:
// it answers "which of these segment ids have a manifest row in ANY state" with
// one query per batch. The orphan GC prefers it over one Get per object (a
// 180-day bucket holds 10^5 objects; one SELECT each would hammer the metadata
// DB every GC run).
type SegmentExistenceChecker interface {
	ExistingSegmentIDs(ctx context.Context, segmentIDs []string) (map[string]struct{}, error)
}

// SegmentStateLookup is an optional extension of ChunkManifestRepository: it
// returns the state of every existing segment id with one query per batch. The
// orphan GC uses it to treat the objects of EXPIRED rows as deletable orphans
// (a Janitor whose revert failed leaves such a row behind, so the GC is the
// self-healing cleaner).
type SegmentStateLookup interface {
	SegmentStates(ctx context.Context, segmentIDs []string) (map[string]ChunkState, error)
}

// ExpireClaim records the previous state of a segment the retention Janitor
// claimed for expiry, so a failed object delete can be reverted and retried by
// the next run.
type ExpireClaim struct {
	SegmentID string
	// PreviousState is the state the listing observed (COMMITTED or COMPACTED).
	PreviousState ChunkState
	// PreviousUpdatedUS is updated_us the listing observed.
	PreviousUpdatedUS int64
	// ClaimedUS is the updated_us written by ClaimExpired.
	ClaimedUS int64
}

// CompactableGroupLister is an optional extension of ChunkManifestRepository
// implemented by the production (MySQL) repository and the in-memory fake. The
// Compactor prefers it over the row-oriented ListCompactable, whose
// (service, bucket, created) row window can keep returning unmergeable
// singletons and starve the groups further down the order (R1-002).
// Implementations must return the groups ordered by receive bucket ascending
// (oldest first) and the members of every group ordered by CreatedUS ascending.
type CompactableGroupLister interface {
	// ListCompactableGroups returns the COMMITTED members of the eligible
	// groups, see CompactableGroupQuery.
	ListCompactableGroups(ctx context.Context, q CompactableGroupQuery) ([]ChunkManifest, error)
}

// CommittedSinceLister is the optional "segments published since a watermark"
// listing the footer prewarmer uses (docs/perf-design.md §2 F2). It is a separate
// interface (not part of ChunkManifestRepository) so existing test doubles stay
// valid; it is implemented by the sqldb and the in-memory repositories.
type CommittedSinceLister interface {
	// ListCommittedSince returns COMMITTED segments of kind whose updated_us is
	// greater than afterUpdatedUS, ordered by (updated_us, segment_id) ascending
	// and bounded by limit (<= 0 means DefaultQueryLimit).
	//
	// A freshly inserted row carries updated_us = created_us, so the listing is
	// "every segment published since the watermark", including the merged output
	// of a compaction run, whose receive bucket may be hours old. The sqldb
	// implementation uses the existing idx_state_updated(state, updated_us) index
	// (a range scan, never a full table scan).
	ListCommittedSince(ctx context.Context, kind SegmentKind, afterUpdatedUS int64, limit int) ([]ChunkManifest, error)
}

// SegmentUsage is the object-store footprint of one (kind, service, state)
// group of the manifest (the storage usage page, docs/api.md §6.5).
type SegmentUsage struct {
	Kind    SegmentKind
	Service string
	// State is ChunkCommitted (live data) or ChunkCompacted (superseded, the
	// object stays until the Janitor's grace period is over).
	State ChunkState
	// Segments is the number of manifest rows of the group.
	Segments int64
	// Rows is the number of log records / spans.
	Rows int64
	// RawBytes is the uncompressed size, StoredBytes the object size.
	RawBytes    int64
	StoredBytes int64
}

// SegmentUsageLister is the optional aggregate listing behind the storage usage
// page. It is a separate interface (not part of ChunkManifestRepository) so
// existing test doubles stay valid; the sqldb repository implements it.
type SegmentUsageLister interface {
	// SumSegmentUsage returns one row per (kind, service, state) for the
	// COMMITTED and COMPACTED segments, i.e. every state whose object may still
	// exist in the object store. EXPIRED rows are already (being) deleted.
	SumSegmentUsage(ctx context.Context) ([]SegmentUsage, error)
}

// ChunkManifestRepository persists the segment manifest. It must live on a single
// table/shard so CommitCompaction is atomic.
type ChunkManifestRepository interface {
	// Insert stores a COMMITTED segment. A duplicate segment_id is not an error.
	Insert(ctx context.Context, m ChunkManifest) error
	// Get returns one segment (any state) or ErrNotFound.
	Get(ctx context.Context, segmentID string) (*ChunkManifest, error)
	// Find returns COMMITTED segments matching the query, ordered by MinTsUS asc
	// and bounded by q.Limit (0 = DefaultQueryLimit).
	Find(ctx context.Context, q ManifestQuery) ([]ChunkManifest, error)
	// ListCompactable returns COMMITTED segments of a kind with BucketStartUS <
	// beforeBucketUS, ordered by (Service, BucketStartUS, CreatedUS), at most limit.
	//
	// It is the row-oriented fallback of CompactableGroupLister: the window can
	// be occupied by unmergeable singletons of the alphabetically first services,
	// so a caller that needs guaranteed progress should use the group lister
	// (R1-002).
	ListCompactable(ctx context.Context, kind SegmentKind, beforeBucketUS int64, limit int) ([]ChunkManifest, error)
	// CommitCompaction atomically inserts merged (COMMITTED) and marks every source
	// COMPACTED with SupersededBy = merged.SegmentID. Idempotent for the same ids.
	//
	// It returns ErrSourcesChanged (and inserts nothing) when a source is no
	// longer COMMITTED, so a merge that lost a race against the retention Janitor
	// cannot re-publish expired data (R1-026).
	CommitCompaction(ctx context.Context, merged ChunkManifest, sourceIDs []string) error
	// ListExpired returns COMMITTED or COMPACTED segments of a kind with
	// BucketStartUS < beforeBucketUS, at most limit (for retention).
	ListExpired(ctx context.Context, kind SegmentKind, beforeBucketUS int64, limit int) ([]ChunkManifest, error)
	// ClaimExpired atomically marks one listed segment EXPIRED when it is still
	// expirable: created_us <= graceCutoffUS and (state COMMITTED or state
	// COMPACTED with updated_us <= graceCutoffUS). It is a compare-and-swap on
	// the listed state/updated_us, so a compaction commit or another Janitor
	// that changed the row in between makes the claim fail (ok=false) instead of
	// deleting an object a reader may still need. A successful claim returns
	// the previous state/updated_us needed by RevertExpired.
	ClaimExpired(ctx context.Context, listed ChunkManifest, graceCutoffUS, claimedUS int64) (ExpireClaim, bool, error)
	// RevertExpired restores a segment claimed by ClaimExpired when the object
	// delete failed: it only applies while the row is still EXPIRED with
	// updated_us == claim.ClaimedUS, so a later writer is never overwritten.
	RevertExpired(ctx context.Context, claim ExpireClaim) error
	// MarkExpired sets state EXPIRED for the given segments.
	MarkExpired(ctx context.Context, segmentIDs []string) error
	// ListCompactedBefore returns COMPACTED segments last updated before updatedBeforeUS
	// whose S3 object can now be deleted (grace period over), at most limit.
	ListCompactedBefore(ctx context.Context, updatedBeforeUS int64, limit int) ([]ChunkManifest, error)
}
