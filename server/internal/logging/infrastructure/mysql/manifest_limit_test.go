package mysql

// Unit tests of the SQL the manifest repository renders for the R1-019 (Find row
// limit) and R1-002 (group-oriented compactable listing) fixes. They need no
// database: findSQL/groupHeaderSQL/groupMemberSQL are pure functions.

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// newSQLOnlyRepository returns a repository whose SQL can be rendered without a
// database (db is only needed to execute it).
func newSQLOnlyRepository() *ManifestRepository { return NewManifestRepository(nil, nil) }

// TestFindSQLIsLimited pins R1-019: every Find carries a LIMIT and the caller's
// limit is clamped, so a 24h /ops/chunks request (or a cold search) can never
// materialise an unbounded result set.
func TestFindSQLIsLimited(t *testing.T) {
	repo := newSQLOnlyRepository()
	rng := kernel.MustTimeRange(1_000_000, 2_000_000)

	query, args := repo.findSQL(domain.ManifestQuery{Kind: domain.SegmentLog, Range: rng, Limit: 501})
	require.Contains(t, query, "LIMIT ?")
	require.Equal(t, int64(501), args[len(args)-1])

	// No limit given: the repository applies its documented default.
	query, args = repo.findSQL(domain.ManifestQuery{Kind: domain.SegmentLog, Range: rng})
	require.Contains(t, query, "LIMIT ?")
	require.Equal(t, int64(domain.DefaultQueryLimit), args[len(args)-1])

	// An absurd caller limit is clamped to the hard ceiling.
	query, args = repo.findSQL(domain.ManifestQuery{Kind: domain.SegmentLog, Range: rng, Limit: 10 * maxFindLimit})
	require.Equal(t, int64(maxFindLimit), args[len(args)-1])

	// A negative limit means the default as well.
	_, args = repo.findSQL(domain.ManifestQuery{Kind: domain.SegmentLog, Range: rng, Limit: -3})
	require.Equal(t, int64(domain.DefaultQueryLimit), args[len(args)-1])

	require.Equal(t, domain.DefaultQueryLimit, clampFindLimit(0))
	require.Equal(t, 7, clampFindLimit(7))
	require.Equal(t, maxFindLimit, clampFindLimit(maxFindLimit+1))

	// The documented ordering and filters are unchanged.
	require.Contains(t, query, "ORDER BY min_ts_us ASC, segment_id ASC")
	require.Contains(t, query, "bucket_start_us >= ?")
	require.Contains(t, query, "min_ts_us < ? AND max_ts_us >= ?")
}

// TestGroupListSQL pins the shape of the group-oriented compactable query
// (R1-002): one GROUP BY/HAVING header query ordered by the oldest receive bucket
// and a member query for exactly the selected groups.
func TestGroupListSQL(t *testing.T) {
	repo := newSQLOnlyRepository()

	q := domain.CompactableGroupQuery{
		Kind:           domain.SegmentSpan,
		BeforeBucketUS: 42,
		MinGroupSize:   2,
		LimitGroups:    7,
	}
	header, args := repo.groupHeaderSQL(q)
	require.Contains(t, header, "GROUP BY service, bucket_start_us")
	require.Contains(t, header, "HAVING COUNT(*) >= ?")
	require.Contains(t, header, "ORDER BY bucket_start_us ASC, service ASC",
		"the oldest bucket must be served first (no starvation)")
	require.Contains(t, header, "LIMIT ?")
	require.NotContains(t, header, "ORDER BY service ASC, bucket_start_us")
	require.Equal(t, []any{int64(domain.ChunkCommitted), int64(domain.SegmentSpan), int64(42), int64(2), int64(7)}, args)

	// Without a group size filter the HAVING clause is omitted (and so is its arg).
	q.MinGroupSize = 1
	q.LimitGroups = 0
	header, args = repo.groupHeaderSQL(q)
	require.NotContains(t, header, "HAVING")
	require.NotContains(t, header, "LIMIT")
	require.Equal(t, []any{int64(domain.ChunkCommitted), int64(domain.SegmentSpan), int64(42)}, args)

	groups := []compactableGroup{
		{service: "svc-b", bucketUS: 200},
		{service: "svc-a", bucketUS: 100},
	}
	members, memberArgs := repo.groupMemberSQL(domain.CompactableGroupQuery{Kind: domain.SegmentLog}, groups)
	require.Contains(t, members, "state = ? AND kind = ?")
	require.Contains(t, members, "(service = ? AND bucket_start_us = ?) OR (service = ? AND bucket_start_us = ?)")
	require.Contains(t, members, "ORDER BY bucket_start_us ASC, service ASC, created_us ASC")
	require.Equal(t, []any{
		int64(domain.ChunkCommitted), int64(domain.SegmentLog),
		"svc-b", int64(200), "svc-a", int64(100),
	}, memberArgs)

	// C2 open-hour mode: the early pass filters level-0 members of the buckets
	// that are still open, and only groups whose oldest member is old enough.
	open := domain.CompactableGroupQuery{
		Kind:               domain.SegmentSpan,
		OpenHours:          true,
		OpenAfterUS:        900,
		NowUS:              2000,
		MinOldestAgeUS:     300,
		MinGroupSize:       6,
		LimitGroups:        3,
		MaxSegmentRawBytes: 10,
	}
	header, args = repo.groupHeaderSQL(open)
	require.Contains(t, header, "level = 0")
	require.Contains(t, header, "bucket_start_us >= ?")
	require.NotContains(t, header, "bucket_start_us < ?")
	require.Contains(t, header, "HAVING COUNT(*) >= ?")
	require.Contains(t, header, "MIN(created_us) < ?")
	require.Contains(t, header, "ORDER BY bucket_start_us ASC, service ASC")
	require.Equal(t, []any{
		int64(domain.ChunkCommitted), int64(domain.SegmentSpan), int64(900),
		int64(10), int64(6), int64(1700), int64(3),
	}, args)

	members, memberArgs = repo.groupMemberSQL(domain.CompactableGroupQuery{Kind: domain.SegmentSpan, OpenHours: true}, groups)
	require.Contains(t, members, "level = 0")
	require.Contains(t, members, "(service = ? AND bucket_start_us = ?)")
	require.Equal(t, []any{
		int64(domain.ChunkCommitted), int64(domain.SegmentSpan),
		"svc-b", int64(200), "svc-a", int64(100),
	}, memberArgs)
}
