// Package manifesttest holds the shared conformance suite of
// domain.ChunkManifestRepository implementations. It is run against the sqldb
// repository (needs MySQL) and against logging/infrastructure/memory.Manifest
// (always), so the in-memory fake used by other packages' unit tests is proven
// to behave like the production repository.
//
// The suite is sequential: every stage builds on the rows of the previous one.
// It only uses services and buckets it created itself, so it can run against a
// table that already contains other rows (the list queries are bounded by a
// bucket cut-off that this suite owns).
package manifesttest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// hourUS is one hour in UTC microseconds.
const hourUS = int64(3600) * 1_000_000

// baseUS is the receive-hour bucket all fixture rows hang off. It is in the
// distant past so the suite never collides with rows of a live system.
var baseUS = time.Date(2025, 1, 1, 3, 0, 0, 0, time.UTC).UnixMicro()

// segID builds a deterministic 32-char segment id.
func segID(n int) string { return fmt.Sprintf("%032x", n) }

// fixtures returns the log/span segments the contract inserts.
func fixtures() (logs, spans []domain.ChunkManifest) {
	partition := 3
	logs = []domain.ChunkManifest{
		{
			SegmentID: segID(1), Kind: domain.SegmentLog, Service: "svc-a",
			BucketStartUS: baseUS, MinTsUS: baseUS + 10, MaxTsUS: baseUS + 100,
			MinRecvUS: baseUS + 11, MaxRecvUS: baseUS + 12,
			RowCount: 3, RawBytes: 300, StoredBytes: 100, FooterLen: 812,
			S3Key:         "logs/svc-a/dt=2025-01-01/hh=03/" + segID(1) + ".glseg",
			FormatVersion: 1, CreatedUS: baseUS + 1_000,
			SourcePartition: &partition, SourceEntryFrom: "1735689600100-0", SourceEntryTo: "1735689600100-9",
		},
		{
			SegmentID: segID(2), Kind: domain.SegmentLog, Service: "svc-a",
			BucketStartUS: baseUS + hourUS, MinTsUS: baseUS + hourUS + 10, MaxTsUS: baseUS + hourUS + 200,
			MinRecvUS: baseUS + hourUS + 11, MaxRecvUS: baseUS + hourUS + 12,
			// FooterLen 0 means "unknown": it must round-trip as 0 so the reader
			// falls back to the speculative footer read.
			RowCount: 5, RawBytes: 500, StoredBytes: 150,
			S3Key:         "logs/svc-a/dt=2025-01-01/hh=04/" + segID(2) + ".glseg",
			FormatVersion: 1, CreatedUS: baseUS + 2_000,
		},
		{
			SegmentID: segID(3), Kind: domain.SegmentLog, Service: "svc-b",
			BucketStartUS: baseUS + 2*hourUS, MinTsUS: baseUS + 2*hourUS + 10, MaxTsUS: baseUS + 2*hourUS + 20,
			MinRecvUS: baseUS + 2*hourUS, MaxRecvUS: baseUS + 2*hourUS,
			RowCount: 1, RawBytes: 90, StoredBytes: 70, FooterLen: 3001,
			S3Key:         "logs/svc-b/dt=2025-01-01/hh=05/" + segID(3) + ".glseg",
			FormatVersion: 1, CreatedUS: baseUS + 3_000,
		},
	}
	spans = []domain.ChunkManifest{
		{
			SegmentID: segID(4), Kind: domain.SegmentSpan, Service: "svc-a",
			BucketStartUS: baseUS, MinTsUS: baseUS + 20, MaxTsUS: baseUS + 30,
			MinRecvUS: baseUS + 31, MaxRecvUS: baseUS + 32,
			RowCount: 2, RawBytes: 200, StoredBytes: 80, FooterLen: 700,
			S3Key:         "spans/svc-a/dt=2025-01-01/hh=03/" + segID(4) + ".glseg",
			FormatVersion: 1, CreatedUS: baseUS + 4_000,
		},
		{
			// Receive bucket 30h after the window covered below: the exact overlap
			// matches, so only the bucket pre-filter can exclude it (an event time
			// is never more than 24h earlier than its receive hour).
			SegmentID: segID(5), Kind: domain.SegmentSpan, Service: "svc-d",
			BucketStartUS: baseUS + 30*hourUS, MinTsUS: baseUS + 10, MaxTsUS: baseUS + 5*hourUS + 100,
			MinRecvUS: baseUS, MaxRecvUS: baseUS + 1,
			RowCount: 1, RawBytes: 100, StoredBytes: 60,
			S3Key:         "spans/svc-d/dt=2025-01-02/hh=09/" + segID(5) + ".glseg",
			FormatVersion: 1, CreatedUS: baseUS + 5_000,
		},
		{
			// Receive bucket far in the past relative to the event time: excluded
			// for a window starting more than 65min after the bucket.
			SegmentID: segID(6), Kind: domain.SegmentSpan, Service: "svc-c",
			BucketStartUS: baseUS, MinTsUS: baseUS + 2*hourUS, MaxTsUS: baseUS + 2*hourUS + 10,
			MinRecvUS: baseUS, MaxRecvUS: baseUS + 1,
			RowCount: 1, RawBytes: 100, StoredBytes: 60,
			S3Key:         "spans/svc-c/dt=2025-01-01/hh=03/" + segID(6) + ".glseg",
			FormatVersion: 1, CreatedUS: baseUS + 6_000,
		},
	}
	return logs, spans
}

// rangeUS builds a TimeRange; the contract never uses invalid ranges.
func rangeUS(from, to int64) kernel.TimeRange { return kernel.MustTimeRange(from, to) }

// ids returns the segment ids of ms in order.
func ids(ms []domain.ChunkManifest) []string {
	out := make([]string, len(ms))
	for i := range ms {
		out[i] = ms[i].SegmentID
	}
	return out
}

// all returns the log and span fixtures in insertion order.
func all(logs, spans []domain.ChunkManifest) []domain.ChunkManifest {
	out := make([]domain.ChunkManifest, 0, len(logs)+len(spans))
	out = append(out, logs...)
	return append(out, spans...)
}

// RunManifestContract exercises repo against the documented semantics of
// domain.ChunkManifestRepository (docs/storage.md §3.2, docs/glseg.md §7).
func RunManifestContract(t *testing.T, repo domain.ChunkManifestRepository) {
	t.Helper()
	require.NotNil(t, repo, "nil repository")
	ctx := t.Context()
	logs, spans := fixtures()

	t.Run("GetUnknownIsNotFound", func(t *testing.T) {
		_, err := repo.Get(ctx, segID(99))
		require.ErrorIs(t, err, domain.ErrNotFound)
	})

	t.Run("InsertAndGetRoundTrip", func(t *testing.T) {
		for _, m := range all(logs, spans) {
			require.NoError(t, repo.Insert(ctx, m))
		}
		for _, want := range all(logs, spans) {
			got, err := repo.Get(ctx, want.SegmentID)
			require.NoError(t, err)
			require.Equal(t, want.SegmentID, got.SegmentID)
			require.Equal(t, want.Kind, got.Kind)
			require.Equal(t, want.Service, got.Service)
			require.Equal(t, want.BucketStartUS, got.BucketStartUS)
			require.Equal(t, want.MinTsUS, got.MinTsUS)
			require.Equal(t, want.MaxTsUS, got.MaxTsUS)
			require.Equal(t, want.MinRecvUS, got.MinRecvUS)
			require.Equal(t, want.MaxRecvUS, got.MaxRecvUS)
			require.Equal(t, want.RowCount, got.RowCount)
			require.Equal(t, want.RawBytes, got.RawBytes)
			require.Equal(t, want.StoredBytes, got.StoredBytes)
			require.Equal(t, want.FooterLen, got.FooterLen)
			require.Equal(t, want.S3Key, got.S3Key)
			require.Equal(t, want.FormatVersion, got.FormatVersion)
			require.Equal(t, want.CreatedUS, got.CreatedUS)
			require.Equal(t, domain.ChunkCommitted, got.State, "Insert must store the row as COMMITTED")
			require.Empty(t, got.SupersededBy)
			if want.SourcePartition == nil {
				require.Nil(t, got.SourcePartition, "SQL NULL source_partition must round-trip as nil")
				require.Empty(t, got.SourceEntryFrom)
				require.Empty(t, got.SourceEntryTo)
			} else {
				require.NotNil(t, got.SourcePartition)
				require.Equal(t, *want.SourcePartition, *got.SourcePartition)
				require.Equal(t, want.SourceEntryFrom, got.SourceEntryFrom)
				require.Equal(t, want.SourceEntryTo, got.SourceEntryTo)
			}
		}
	})

	t.Run("InsertIsIdempotentAndDoesNotOverwrite", func(t *testing.T) {
		dup := logs[0]
		dup.RowCount = 999
		dup.Service = "other-svc"
		dup.FooterLen = 999
		dup.State = domain.ChunkExpired
		require.NoError(t, repo.Insert(ctx, dup), "a duplicate segment_id must not be an error")
		got, err := repo.Get(ctx, logs[0].SegmentID)
		require.NoError(t, err)
		require.Equal(t, int64(3), got.RowCount, "Insert must not overwrite an existing segment")
		require.Equal(t, "svc-a", got.Service)
		require.Equal(t, int64(812), got.FooterLen, "Insert must not overwrite the footer length")
		require.Equal(t, domain.ChunkCommitted, got.State)
	})

	t.Run("FindFiltersAndOrders", func(t *testing.T) {
		got, err := repo.Find(ctx, domain.ManifestQuery{
			Kind:  domain.SegmentLog,
			Range: rangeUS(baseUS-hourUS, baseUS+3*hourUS),
		})
		require.NoError(t, err)
		require.Equal(t, ids(logs), ids(got), "logs of all services, ordered by min_ts_us")

		got, err = repo.Find(ctx, domain.ManifestQuery{
			Kind:     domain.SegmentLog,
			Services: []string{"svc-a"},
			Range:    rangeUS(baseUS-hourUS, baseUS+3*hourUS),
		})
		require.NoError(t, err)
		require.Equal(t, ids(logs[:2]), ids(got))

		got, err = repo.Find(ctx, domain.ManifestQuery{
			Kind:     domain.SegmentLog,
			Services: []string{"svc-b"},
			Range:    rangeUS(baseUS-hourUS, baseUS+3*hourUS),
		})
		require.NoError(t, err)
		require.Equal(t, ids(logs[2:]), ids(got))

		got, err = repo.Find(ctx, domain.ManifestQuery{
			Kind:     domain.SegmentLog,
			Services: []string{"svc-b", "no-such-service"},
			Range:    rangeUS(baseUS-hourUS, baseUS), // ends before every min_ts_us
		})
		require.NoError(t, err)
		require.Empty(t, got)

		// Kind is part of the filter.
		spanRows, err := repo.Find(ctx, domain.ManifestQuery{
			Kind:     domain.SegmentSpan,
			Services: []string{"svc-a"},
			Range:    rangeUS(baseUS, baseUS+hourUS),
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(4)}, ids(spanRows))
	})

	t.Run("FindExactOverlap", func(t *testing.T) {
		// seg1 covers [base+10, base+100]; max_ts_us is inclusive.
		got, err := repo.Find(ctx, domain.ManifestQuery{
			Kind:     domain.SegmentLog,
			Services: []string{"svc-a"},
			Range:    rangeUS(baseUS+100, baseUS+150),
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(1)}, ids(got), "touching max_ts_us must overlap")

		got, err = repo.Find(ctx, domain.ManifestQuery{
			Kind:     domain.SegmentLog,
			Services: []string{"svc-a"},
			Range:    rangeUS(baseUS+101, baseUS+150),
		})
		require.NoError(t, err)
		require.Empty(t, got, "a segment entirely before the range must not match")

		got, err = repo.Find(ctx, domain.ManifestQuery{
			Kind:     domain.SegmentLog,
			Services: []string{"svc-a"},
			Range:    rangeUS(baseUS+11, baseUS+12),
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(1)}, ids(got), "a segment covering the whole range must match")
	})

	t.Run("FindBucketPrefilter", func(t *testing.T) {
		// seg5 has bucket base+30h but event time inside [base, base+1h): the
		// bucket pre-filter (to + 24h) must exclude it.
		got, err := repo.Find(ctx, domain.ManifestQuery{
			Kind:     domain.SegmentSpan,
			Services: []string{"svc-d"},
			Range:    rangeUS(baseUS, baseUS+hourUS),
		})
		require.NoError(t, err)
		require.Empty(t, got, "a receive bucket more than 24h after the window cannot match")

		// Widening the window until it comes within 24h of the bucket surfaces it.
		got, err = repo.Find(ctx, domain.ManifestQuery{
			Kind:     domain.SegmentSpan,
			Services: []string{"svc-d"},
			Range:    rangeUS(baseUS+5*hourUS, baseUS+6*hourUS),
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(5)}, ids(got))

		// seg6 has bucket base but its event time is base+2h: a window starting
		// more than 1h05m after the bucket is excluded up front, while a window
		// reaching back to the bucket sees it.
		got, err = repo.Find(ctx, domain.ManifestQuery{
			Kind:     domain.SegmentSpan,
			Services: []string{"svc-c"},
			Range:    rangeUS(baseUS+2*hourUS, baseUS+3*hourUS),
		})
		require.NoError(t, err)
		require.Empty(t, got, "a receive bucket more than 65min before the window cannot match")
		got, err = repo.Find(ctx, domain.ManifestQuery{
			Kind:     domain.SegmentSpan,
			Services: []string{"svc-c"},
			Range:    rangeUS(baseUS+hourUS, baseUS+3*hourUS),
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(6)}, ids(got))
	})

	t.Run("ListCompactable", func(t *testing.T) {
		got, err := repo.ListCompactable(ctx, domain.SegmentLog, baseUS+3*hourUS, 0)
		require.NoError(t, err)
		require.Equal(t, ids(logs), ids(got), "ordered by service, bucket, created")

		got, err = repo.ListCompactable(ctx, domain.SegmentLog, baseUS+3*hourUS, 2)
		require.NoError(t, err)
		require.Equal(t, ids(logs[:2]), ids(got), "limit truncates")

		got, err = repo.ListCompactable(ctx, domain.SegmentLog, baseUS, 0)
		require.NoError(t, err)
		require.Empty(t, got, "bucket_start_us < before is strict")

		got, err = repo.ListCompactable(ctx, domain.SegmentSpan, baseUS+40*hourUS, 0)
		require.NoError(t, err)
		require.Equal(t, []string{segID(4), segID(6), segID(5)}, ids(got))
	})

	t.Run("ExistingSegmentIDs", func(t *testing.T) {
		checker, ok := repo.(domain.SegmentExistenceChecker)
		require.True(t, ok, "the repository must implement domain.SegmentExistenceChecker")
		got, err := checker.ExistingSegmentIDs(ctx, []string{logs[0].SegmentID, segID(9999), spans[0].SegmentID})
		require.NoError(t, err)
		require.Len(t, got, 2)
		require.Contains(t, got, logs[0].SegmentID)
		require.Contains(t, got, spans[0].SegmentID)
		got, err = checker.ExistingSegmentIDs(ctx, nil)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("ListCompactableGroups", func(t *testing.T) {
		// R1-002: compaction groups are (kind, service, receive bucket) and the
		// lister must advance over the whole backlog (oldest bucket first, bounded
		// number of groups) instead of re-reading the head of an alphabetical row
		// order. The suite inserts its own group members in their own services and
		// buckets so the earlier assertions stay valid.
		lister, ok := repo.(domain.CompactableGroupLister)
		require.True(t, ok, "the repository must implement domain.CompactableGroupLister")

		member := func(id int, service string, bucketUS, createdUS int64) domain.ChunkManifest {
			return domain.ChunkManifest{
				SegmentID: segID(id), Kind: domain.SegmentLog, Service: service,
				BucketStartUS: bucketUS, MinTsUS: bucketUS + 10, MaxTsUS: bucketUS + 90,
				MinRecvUS: bucketUS, MaxRecvUS: bucketUS + 1,
				RowCount: 1, RawBytes: 100, StoredBytes: 50,
				S3Key:         "logs/" + service + "/" + segID(id) + ".glseg",
				FormatVersion: 1, CreatedUS: createdUS,
			}
		}
		// Group A (bucket +10h) rolls over three times — created out of id order to
		// prove the members are ordered by seal time — and group B (bucket +11h)
		// twice. The two svc-single segments are unmergeable singletons, one of them
		// in the OLDEST bucket of all: they must never starve the groups behind
		// them.
		members := []domain.ChunkManifest{
			member(200, "svc-group", baseUS+10*hourUS, baseUS+3_000),
			member(201, "svc-group", baseUS+10*hourUS, baseUS+1_000),
			member(202, "svc-group", baseUS+10*hourUS, baseUS+2_000),
			member(210, "svc-group-b", baseUS+11*hourUS, baseUS+5_000),
			member(211, "svc-group-b", baseUS+11*hourUS, baseUS+6_000),
			member(219, "svc-single", baseUS+9*hourUS, baseUS+100),
			member(220, "svc-single", baseUS+12*hourUS, baseUS+200),
		}
		for _, m := range members {
			require.NoError(t, repo.Insert(ctx, m))
		}

		got, err := lister.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
			Kind: domain.SegmentLog, BeforeBucketUS: baseUS + 20*hourUS, MinGroupSize: 2,
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(201), segID(202), segID(200), segID(210), segID(211)}, ids(got),
			"oldest group first, members by seal time, singletons skipped")

		// One group per call: the oldest ELIGIBLE group, so repeated runs walk the
		// backlog instead of returning the same head forever.
		got, err = lister.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
			Kind: domain.SegmentLog, BeforeBucketUS: baseUS + 20*hourUS, MinGroupSize: 2, LimitGroups: 1,
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(201), segID(202), segID(200)}, ids(got))

		got, err = lister.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
			Kind: domain.SegmentLog, BeforeBucketUS: baseUS + 20*hourUS, MinGroupSize: 3,
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(201), segID(202), segID(200)}, ids(got), "MinGroupSize filters group B")

		got, err = lister.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
			Kind: domain.SegmentLog, BeforeBucketUS: baseUS + 11*hourUS, MinGroupSize: 2,
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(201), segID(202), segID(200)}, ids(got),
			"bucket_start_us < before is strict")

		got, err = lister.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
			Kind: domain.SegmentLog, BeforeBucketUS: baseUS + 10*hourUS, MinGroupSize: 2,
		})
		require.NoError(t, err)
		require.Empty(t, got)

		// The span groups of the fixtures are singletons: nothing to merge.
		got, err = lister.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
			Kind: domain.SegmentSpan, BeforeBucketUS: baseUS + 40*hourUS, MinGroupSize: 2,
		})
		require.NoError(t, err)
		require.Empty(t, got)

		// A member that is no longer COMMITTED leaves the group (and a group that
		// drops below MinGroupSize disappears).
		require.NoError(t, repo.Insert(ctx, member(230, "svc-group", baseUS+10*hourUS, baseUS+9_000)))
		require.NoError(t, repo.MarkExpired(ctx, []string{segID(202)}))
		got, err = lister.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
			Kind: domain.SegmentLog, BeforeBucketUS: baseUS + 11*hourUS, MinGroupSize: 2,
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(201), segID(200), segID(230)}, ids(got),
			"an EXPIRED member is not part of the group any more")
		got, err = lister.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
			Kind: domain.SegmentLog, BeforeBucketUS: baseUS + 11*hourUS, MinGroupSize: 4,
		})
		require.NoError(t, err)
		require.Empty(t, got, "a group below MinGroupSize is not eligible")

		// Groups of segments that are too big to merge any further (two 200-byte
		// segments against a 300-byte merge cap) must not stay eligible forever:
		// with MaxSegmentRawBytes = cap/2 they are neither counted nor returned,
		// so they cannot fill the LimitGroups window and starve the rest.
		big := func(id int, createdUS int64) domain.ChunkManifest {
			m := member(id, "svc-big", baseUS+8*hourUS, createdUS)
			m.RawBytes = 200
			return m
		}
		require.NoError(t, repo.Insert(ctx, big(330, baseUS+300)))
		require.NoError(t, repo.Insert(ctx, big(331, baseUS+400)))
		got, err = lister.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
			Kind: domain.SegmentLog, BeforeBucketUS: baseUS + 20*hourUS, MinGroupSize: 2, LimitGroups: 1,
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(330), segID(331)}, ids(got), "without the size filter the big group is eligible (and first)")
		got, err = lister.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
			Kind: domain.SegmentLog, BeforeBucketUS: baseUS + 20*hourUS, MinGroupSize: 2, LimitGroups: 1,
			MaxSegmentRawBytes: 150,
		})
		require.NoError(t, err)
		require.Equal(t, []string{segID(201), segID(200), segID(230)}, ids(got),
			"with the size filter the unmergeable big group is skipped and the next group is served")
		require.NoError(t, repo.MarkExpired(ctx, []string{segID(330), segID(331)}))

		// ---- C2 (perf/c2-streaming): tiered (open-hour) compaction ----------
		t.Run("ListCompactableGroupsOpenHours", func(t *testing.T) {
			// The early pass lists the level-0 members of the receive hours that
			// are still open (bucket >= OpenAfterUS), ignores every other level and
			// only returns groups whose OLDEST member is older than early_age.
			// Everything is inserted in the suite's own service and bucket.
			const earlySvc = "svc-early"
			openBucket := baseUS + 20*hourUS
			lvl := func(id int, level int, createdUS int64) domain.ChunkManifest {
				m := member(id, earlySvc, openBucket, createdUS)
				m.Level = level
				return m
			}
			// level-1/2 members of the same group (produced by an earlier early
			// merge) are not part of the early pass.
			require.NoError(t, repo.Insert(ctx, lvl(240, 2, openBucket+500)))
			require.NoError(t, repo.Insert(ctx, lvl(241, 1, openBucket+600)))
			for i := 0; i < 4; i++ {
				require.NoError(t, repo.Insert(ctx, lvl(250+i, 0, openBucket+1_000+int64(i)*1_000)))
			}
			openQuery := domain.CompactableGroupQuery{
				Kind:           domain.SegmentLog,
				OpenHours:      true,
				OpenAfterUS:    openBucket,
				NowUS:          openBucket + hourUS,
				MinOldestAgeUS: int64(20 * 60 * 1_000_000),
				MinGroupSize:   3,
			}
			got, err := lister.ListCompactableGroups(ctx, openQuery)
			require.NoError(t, err)
			require.Equal(t, []string{segID(250), segID(251), segID(252), segID(253)}, ids(got),
				"only the level-0 members of the open hour, oldest seal first")

			// A group whose oldest member is younger than early_age is not eligible.
			young := openQuery
			young.NowUS = openBucket + 10*60*1_000_000
			got, err = lister.ListCompactableGroups(ctx, young)
			require.NoError(t, err)
			require.Empty(t, got, "the oldest member must be older than early_age")

			// Too few level-0 members (the level-1/2 rows do not count).
			big := openQuery
			big.MinGroupSize = 5
			got, err = lister.ListCompactableGroups(ctx, big)
			require.NoError(t, err)
			require.Empty(t, got)

			// A bucket before OpenAfterUS belongs to the closed-hour pass, not here.
			closed := openQuery
			closed.OpenAfterUS = openBucket + hourUS
			got, err = lister.ListCompactableGroups(ctx, closed)
			require.NoError(t, err)
			require.Empty(t, got)

			// The final (closed-hour) pass treats level-1 and level-0 members as
			// ordinary members of the group: the hour gets one final merge.
			got, err = lister.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
				Kind: domain.SegmentLog, BeforeBucketUS: openBucket + hourUS, MinGroupSize: 2,
			})
			require.NoError(t, err)
			var earlyIDs []string
			for _, m := range got {
				if m.Service == earlySvc {
					earlyIDs = append(earlyIDs, m.SegmentID)
				}
			}
			require.Equal(t, []string{segID(240), segID(241), segID(250), segID(251), segID(252), segID(253)},
				earlyIDs, "the final pass merges all levels of the closed hour")

			// Level round-trips through Insert/Get.
			for _, id := range []int{240, 241, 250} {
				row, err := repo.Get(ctx, segID(id))
				require.NoError(t, err)
				want := 0
				switch id {
				case 240:
					want = 2
				case 241:
					want = 1
				}
				require.Equal(t, want, row.Level, "chunk_manifest.level must round-trip")
			}
			require.NoError(t, repo.MarkExpired(ctx, []string{
				segID(240), segID(241), segID(250), segID(251), segID(252), segID(253),
			}))
		})
	})

	// mergedID is the compaction target of the log fixtures.
	mergedID := segID(7)

	t.Run("CommitCompaction", func(t *testing.T) {
		merged := domain.ChunkManifest{
			SegmentID: mergedID, Kind: domain.SegmentLog, Service: "svc-a",
			BucketStartUS: baseUS, MinTsUS: logs[0].MinTsUS, MaxTsUS: logs[1].MaxTsUS,
			MinRecvUS: logs[0].MinRecvUS, MaxRecvUS: logs[1].MaxRecvUS,
			RowCount: 8, RawBytes: 800, StoredBytes: 250, FooterLen: 2048,
			S3Key:         "logs/svc-a/dt=2025-01-01/hh=03/" + mergedID + ".glseg",
			FormatVersion: 1, CreatedUS: baseUS + 10_000,
		}
		sources := []string{logs[0].SegmentID, logs[1].SegmentID}
		require.NoError(t, repo.CommitCompaction(ctx, merged, sources))

		got, err := repo.Get(ctx, merged.SegmentID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCommitted, got.State)
		require.Equal(t, int64(8), got.RowCount)
		require.Equal(t, int64(2048), got.FooterLen, "CommitCompaction must persist the merged footer length")

		for _, id := range sources {
			src, err := repo.Get(ctx, id)
			require.NoError(t, err)
			require.Equal(t, domain.ChunkCompacted, src.State)
			require.Equal(t, merged.SegmentID, src.SupersededBy)
		}
		// Segments that are not sources stay committed.
		untouched, err := repo.Get(ctx, logs[2].SegmentID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCommitted, untouched.State)

		// Only COMMITTED segments are visible to queries now.
		visible, err := repo.Find(ctx, domain.ManifestQuery{
			Kind:  domain.SegmentLog,
			Range: rangeUS(baseUS-hourUS, baseUS+3*hourUS),
		})
		require.NoError(t, err)
		require.Equal(t, []string{merged.SegmentID, logs[2].SegmentID}, ids(visible))

		// Replaying the compaction is a no-op (idempotent for the same ids).
		require.NoError(t, repo.CommitCompaction(ctx, merged, sources))
		got, err = repo.Get(ctx, merged.SegmentID)
		require.NoError(t, err)
		require.Equal(t, int64(8), got.RowCount, "the merged row must not be replaced")
		for _, id := range sources {
			src, err := repo.Get(ctx, id)
			require.NoError(t, err)
			require.Equal(t, domain.ChunkCompacted, src.State)
			require.Equal(t, merged.SegmentID, src.SupersededBy)
		}

		// Committing a compaction without sources inserts the merged segment.
		alone := merged
		alone.SegmentID = segID(8)
		alone.Service = "svc-e"
		alone.BucketStartUS = baseUS + 4*hourUS
		alone.MinTsUS = baseUS + 4*hourUS + 10
		alone.MaxTsUS = baseUS + 4*hourUS + 20
		alone.S3Key = "logs/svc-e/dt=2025-01-01/hh=07/" + alone.SegmentID + ".glseg"
		require.NoError(t, repo.CommitCompaction(ctx, alone, nil))
		got, err = repo.Get(ctx, alone.SegmentID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCommitted, got.State)
	})

	t.Run("ListExpired", func(t *testing.T) {
		got, err := repo.ListExpired(ctx, domain.SegmentLog, baseUS+3*hourUS, 0)
		require.NoError(t, err)
		// COMMITTED (merged, seg3) and COMPACTED (seg1, seg2) are all listed,
		// ordered by (service, bucket, created).
		require.Equal(t, []string{segID(1), mergedID, segID(2), segID(3)}, ids(got))

		got, err = repo.ListExpired(ctx, domain.SegmentLog, baseUS+3*hourUS, 2)
		require.NoError(t, err)
		require.Equal(t, []string{segID(1), mergedID}, ids(got))

		got, err = repo.ListExpired(ctx, domain.SegmentLog, baseUS, 0)
		require.NoError(t, err)
		require.Empty(t, got)

		got, err = repo.ListExpired(ctx, domain.SegmentSpan, baseUS+40*hourUS, 0)
		require.NoError(t, err)
		require.Equal(t, []string{segID(4), segID(6), segID(5)}, ids(got))

		// The retention Janitor pages with an offset when a whole page is inside
		// the compaction grace period (N-05). Memory does not implement the
		// extension; the production repository does.
		if pager, ok := repo.(interface {
			ListExpiredPage(context.Context, domain.SegmentKind, int64, int, int) ([]domain.ChunkManifest, error)
		}); ok {
			all, err := pager.ListExpiredPage(ctx, domain.SegmentLog, baseUS+3*hourUS, 0, 2)
			require.NoError(t, err)
			require.Equal(t, []string{segID(1), mergedID}, ids(all))
			next, err := pager.ListExpiredPage(ctx, domain.SegmentLog, baseUS+3*hourUS, 2, 2)
			require.NoError(t, err)
			require.Equal(t, []string{segID(2), segID(3)}, ids(next))
			past, err := pager.ListExpiredPage(ctx, domain.SegmentLog, baseUS+3*hourUS, 4, 2)
			require.NoError(t, err)
			require.Empty(t, past)
		}
	})

	t.Run("ListCompactedBefore", func(t *testing.T) {
		src, err := repo.Get(ctx, logs[0].SegmentID)
		require.NoError(t, err)
		cutoff := src.UpdatedUS

		got, err := repo.ListCompactedBefore(ctx, cutoff+1, 0)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{segID(1), segID(2)}, ids(got))

		got, err = repo.ListCompactedBefore(ctx, cutoff, 0)
		require.NoError(t, err)
		require.Empty(t, got, "updated_us < updatedBeforeUS is strict")

		got, err = repo.ListCompactedBefore(ctx, cutoff+1, 1)
		require.NoError(t, err)
		require.Len(t, got, 1)

		got, err = repo.ListCompactedBefore(ctx, 0, 0)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("MarkExpired", func(t *testing.T) {
		require.NoError(t, repo.MarkExpired(ctx, nil), "an empty batch must be a no-op")
		require.NoError(t, repo.MarkExpired(ctx, []string{logs[2].SegmentID, segID(98)}),
			"unknown ids must be ignored")

		got, err := repo.Get(ctx, logs[2].SegmentID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkExpired, got.State)

		// EXPIRED segments disappear from every list and query.
		listed, err := repo.ListExpired(ctx, domain.SegmentLog, baseUS+3*hourUS, 0)
		require.NoError(t, err)
		require.Equal(t, []string{segID(1), mergedID, segID(2)}, ids(listed))

		visible, err := repo.Find(ctx, domain.ManifestQuery{
			Kind:  domain.SegmentLog,
			Range: rangeUS(baseUS-hourUS, baseUS+3*hourUS),
		})
		require.NoError(t, err)
		require.Equal(t, []string{mergedID}, ids(visible))

		compactable, err := repo.ListCompactable(ctx, domain.SegmentLog, baseUS+3*hourUS, 0)
		require.NoError(t, err)
		require.Equal(t, []string{mergedID}, ids(compactable),
			"the merged segment is committed again and may be re-compacted")
	})

	t.Run("MarkExpiredBatches", func(t *testing.T) {
		// More ids than one UPDATE statement carries (markExpiredBatch = 500).
		const n = 700
		many := make([]domain.ChunkManifest, n)
		for i := range many {
			many[i] = domain.ChunkManifest{
				SegmentID:     segID(100_000 + i),
				Kind:          domain.SegmentLog,
				Service:       "svc-batch",
				BucketStartUS: baseUS,
				MinTsUS:       baseUS + int64(i),
				MaxTsUS:       baseUS + int64(i),
				MinRecvUS:     baseUS,
				MaxRecvUS:     baseUS,
				RowCount:      1,
				RawBytes:      10,
				StoredBytes:   10,
				S3Key:         "logs/svc-batch/dt=2025-01-01/hh=03/" + segID(100_000+i) + ".glseg",
				FormatVersion: 1,
				CreatedUS:     baseUS,
			}
			require.NoError(t, repo.Insert(ctx, many[i]))
		}
		got, err := repo.ListExpired(ctx, domain.SegmentLog, baseUS+hourUS, 0)
		require.NoError(t, err)
		require.Len(t, got, n+2, "the 700 new rows plus the two remaining fixture rows")

		batchIDs := make([]string, n)
		for i := range many {
			batchIDs[i] = many[i].SegmentID
		}
		require.NoError(t, repo.MarkExpired(ctx, batchIDs))
		for _, i := range []int{0, 499, 500, n - 1} {
			row, err := repo.Get(ctx, many[i].SegmentID)
			require.NoError(t, err)
			require.Equal(t, domain.ChunkExpired, row.State, "row %d", i)
		}
	})

	t.Run("CommitCompactionRejectsStaleSources", func(t *testing.T) {
		// R1-026: a merge that lost a race against the retention Janitor (or that
		// references a vanished segment) must abort atomically and never publish
		// the merged row — otherwise expired data reappears in the query path.
		stale := domain.ChunkManifest{
			SegmentID: segID(300), Kind: domain.SegmentLog, Service: "svc-a",
			BucketStartUS: baseUS, MinTsUS: logs[0].MinTsUS, MaxTsUS: logs[1].MaxTsUS,
			MinRecvUS: logs[0].MinRecvUS, MaxRecvUS: logs[1].MaxRecvUS,
			RowCount: 8, RawBytes: 800, StoredBytes: 250,
			S3Key:         "logs/svc-a/dt=2025-01-01/hh=03/" + segID(300) + ".glseg",
			FormatVersion: 1, CreatedUS: baseUS + 20_000,
		}

		// logs[2] was expired by the MarkExpired stage above.
		require.ErrorIs(t, repo.CommitCompaction(ctx, stale, []string{logs[2].SegmentID}),
			domain.ErrSourcesChanged)
		_, err := repo.Get(ctx, stale.SegmentID)
		require.ErrorIs(t, err, domain.ErrNotFound, "a rejected merge must not insert the merged segment")

		// A source that does not exist at all is rejected the same way.
		require.ErrorIs(t, repo.CommitCompaction(ctx, stale, []string{segID(97)}), domain.ErrSourcesChanged)
		_, err = repo.Get(ctx, stale.SegmentID)
		require.ErrorIs(t, err, domain.ErrNotFound)

		// Mixed batches are all-or-nothing: one live source is not enough.
		require.ErrorIs(t, repo.CommitCompaction(ctx, stale,
			[]string{mergedID, logs[2].SegmentID}), domain.ErrSourcesChanged)
		_, err = repo.Get(ctx, stale.SegmentID)
		require.ErrorIs(t, err, domain.ErrNotFound)
		src, err := repo.Get(ctx, mergedID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCommitted, src.State, "the live source must stay COMMITTED")

		// A merge of live sources still succeeds, and replaying that exact merge is
		// an idempotent no-op instead of ErrSourcesChanged.
		require.NoError(t, repo.CommitCompaction(ctx, stale, []string{mergedID}))
		got, err := repo.Get(ctx, stale.SegmentID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCommitted, got.State)
		src, err = repo.Get(ctx, mergedID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCompacted, src.State)
		require.Equal(t, stale.SegmentID, src.SupersededBy)
		require.NoError(t, repo.CommitCompaction(ctx, stale, []string{mergedID}),
			"replaying the same merge is a no-op success")
	})

	t.Run("ClaimRevertExpired", func(t *testing.T) {
		// The Janitor claims a row with a conditional UPDATE before deleting its
		// object, and reverts the claim when the object delete fails (N-05).
		claimBucket := baseUS + 40*hourUS
		listed := domain.ChunkManifest{
			SegmentID: segID(400), Kind: domain.SegmentLog, Service: "svc-claim",
			BucketStartUS: claimBucket, MinTsUS: claimBucket + 10, MaxTsUS: claimBucket + 20,
			MinRecvUS: claimBucket, MaxRecvUS: claimBucket + 1,
			RowCount: 1, RawBytes: 10, StoredBytes: 10,
			S3Key:         "logs/svc-claim/dt=2025-01-02/hh=19/" + segID(400) + ".glseg",
			FormatVersion: 1, CreatedUS: baseUS + 1,
		}
		require.NoError(t, repo.Insert(ctx, listed))
		got, err := repo.Get(ctx, listed.SegmentID)
		require.NoError(t, err)
		listed = *got

		claimedUS := baseUS + 50*hourUS
		cutoff := baseUS + 45*hourUS
		claim, ok, err := repo.ClaimExpired(ctx, listed, cutoff, claimedUS)
		require.NoError(t, err)
		require.True(t, ok, "a COMMITTED segment inside the grace rules is claimable")
		require.Equal(t, domain.ChunkCommitted, claim.PreviousState)
		require.Equal(t, listed.UpdatedUS, claim.PreviousUpdatedUS)

		got, err = repo.Get(ctx, listed.SegmentID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkExpired, got.State)
		require.Equal(t, claimedUS, got.UpdatedUS)

		// The claim is a compare-and-swap: the same listed row cannot be
		// claimed twice (another Janitor lost the race).
		_, ok, err = repo.ClaimExpired(ctx, listed, cutoff, claimedUS+1)
		require.NoError(t, err)
		require.False(t, ok)

		// A compaction that tries to commit these sources after the claim must
		// lose the race (CommitCompaction requires every source COMMITTED).
		afterClaim := listed
		afterClaim.SegmentID = segID(403)
		afterClaim.CreatedUS = baseUS + 4
		require.ErrorIs(t, repo.CommitCompaction(ctx, afterClaim, []string{listed.SegmentID}),
			domain.ErrSourcesChanged)
		_, err = repo.Get(ctx, afterClaim.SegmentID)
		require.ErrorIs(t, err, domain.ErrNotFound)

		// Reverting restores the previous state/updated_us, so the next run
		// retries the row.
		require.NoError(t, repo.RevertExpired(ctx, claim))
		got, err = repo.Get(ctx, listed.SegmentID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCommitted, got.State)
		require.Equal(t, listed.UpdatedUS, got.UpdatedUS)
		// A stale revert (different claim) is a no-op.
		require.NoError(t, repo.RevertExpired(ctx, claim))
		got, err = repo.Get(ctx, listed.SegmentID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCommitted, got.State)

		// A COMPACTED source is only expirable after its grace period, and a
		// compaction commit after the listing makes the claim fail.
		src := domain.ChunkManifest{
			SegmentID: segID(401), Kind: domain.SegmentLog, Service: "svc-claim",
			BucketStartUS: claimBucket, MinTsUS: claimBucket + 30, MaxTsUS: claimBucket + 40,
			MinRecvUS: claimBucket, MaxRecvUS: claimBucket + 1,
			RowCount: 1, RawBytes: 10, StoredBytes: 10,
			S3Key:         "logs/svc-claim/dt=2025-01-02/hh=19/" + segID(401) + ".glseg",
			FormatVersion: 1, CreatedUS: baseUS + 2,
		}
		require.NoError(t, repo.Insert(ctx, src))
		srcRow, err := repo.Get(ctx, src.SegmentID)
		require.NoError(t, err)
		staleListed := *srcRow
		merged := src
		merged.SegmentID = segID(402)
		merged.CreatedUS = baseUS + 3
		require.NoError(t, repo.CommitCompaction(ctx, merged, []string{src.SegmentID}))
		_, ok, err = repo.ClaimExpired(ctx, staleListed, cutoff, claimedUS)
		require.NoError(t, err)
		require.False(t, ok, "a source compacted after the listing must not be claimed")
		got, err = repo.Get(ctx, src.SegmentID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCompacted, got.State)

		compacted := *got
		_, ok, err = repo.ClaimExpired(ctx, compacted, compacted.UpdatedUS-1, claimedUS)
		require.NoError(t, err)
		require.False(t, ok, "a COMPACTED row inside its grace period is not claimable")
		claim, ok, err = repo.ClaimExpired(ctx, compacted, max(compacted.UpdatedUS, compacted.CreatedUS)+1, claimedUS)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, domain.ChunkCompacted, claim.PreviousState)
		require.NoError(t, repo.RevertExpired(ctx, claim))
		got, err = repo.Get(ctx, src.SegmentID)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCompacted, got.State)
		require.Equal(t, compacted.UpdatedUS, got.UpdatedUS)
	})

	// ListCommittedSince is the footer prewarmer's listing (docs/perf-design.md §2
	// F2). It is optional on the repository interface but mandatory for the
	// production and the in-memory implementation.
	t.Run("ListCommittedSince", func(t *testing.T) {
		since, ok := repo.(domain.CommittedSinceLister)
		require.True(t, ok, "the repository must implement domain.CommittedSinceLister")
		// Two fresh log segments plus one span segment, unique to this stage.
		base := baseUS + 500*hourUS
		fresh := []domain.ChunkManifest{
			{
				SegmentID: segID(900), Kind: domain.SegmentLog, Service: "svc-since",
				BucketStartUS: base, MinTsUS: base + 10, MaxTsUS: base + 20,
				MinRecvUS: base + 11, MaxRecvUS: base + 12,
				RowCount: 1, RawBytes: 10, StoredBytes: 9, FooterLen: 111,
				S3Key: "logs/svc-since/" + segID(900) + ".glseg", FormatVersion: 1, CreatedUS: base + 1,
			},
			{
				SegmentID: segID(901), Kind: domain.SegmentLog, Service: "svc-since",
				BucketStartUS: base, MinTsUS: base + 30, MaxTsUS: base + 40,
				MinRecvUS: base + 31, MaxRecvUS: base + 32,
				RowCount: 1, RawBytes: 11, StoredBytes: 10, FooterLen: 112,
				S3Key: "logs/svc-since/" + segID(901) + ".glseg", FormatVersion: 1, CreatedUS: base + 2,
			},
			{
				SegmentID: segID(902), Kind: domain.SegmentSpan, Service: "svc-since",
				BucketStartUS: base, MinTsUS: base + 50, MaxTsUS: base + 60,
				MinRecvUS: base + 51, MaxRecvUS: base + 52,
				RowCount: 1, RawBytes: 12, StoredBytes: 11, FooterLen: 113,
				S3Key: "spans/svc-since/" + segID(902) + ".glseg", FormatVersion: 1, CreatedUS: base + 3,
			},
		}
		for _, m := range fresh {
			require.NoError(t, repo.Insert(ctx, m))
		}

		all, err := since.ListCommittedSince(ctx, domain.SegmentLog, 0, 0)
		require.NoError(t, err)
		ids := make(map[string]domain.ChunkManifest, len(all))
		var maxUpdated int64
		for i, m := range all {
			require.Equal(t, domain.SegmentLog, m.Kind, "the listing is filtered by kind")
			require.Equal(t, domain.ChunkCommitted, m.State, "only COMMITTED rows are listed")
			ids[m.SegmentID] = m
			if i > 0 {
				prev := all[i-1]
				require.True(t, prev.UpdatedUS < m.UpdatedUS ||
					(prev.UpdatedUS == m.UpdatedUS && prev.SegmentID < m.SegmentID),
					"rows must be ordered by (updated_us, segment_id)")
			}
			maxUpdated = m.UpdatedUS
		}
		require.Contains(t, ids, segID(900))
		require.Contains(t, ids, segID(901))
		require.NotContains(t, ids, segID(902), "span rows never appear in a log listing")

		// The limit bounds the result and returns a prefix of the unbounded one.
		firstTwo, err := since.ListCommittedSince(ctx, domain.SegmentLog, 0, 2)
		require.NoError(t, err)
		require.Len(t, firstTwo, 2)
		require.Equal(t, all[0].SegmentID, firstTwo[0].SegmentID)
		require.Equal(t, all[1].SegmentID, firstTwo[1].SegmentID)

		// The watermark is exclusive.
		after, err := since.ListCommittedSince(ctx, domain.SegmentLog, maxUpdated, 0)
		require.NoError(t, err)
		require.Empty(t, after, "nothing is newer than the newest row")
		tail, err := since.ListCommittedSince(ctx, domain.SegmentLog, maxUpdated-1, 0)
		require.NoError(t, err)
		for _, m := range tail {
			require.Greater(t, m.UpdatedUS, maxUpdated-1, "the watermark is exclusive")
		}

		spans, err := since.ListCommittedSince(ctx, domain.SegmentSpan, 0, 0)
		require.NoError(t, err)
		var spanIDs []string
		for _, m := range spans {
			require.Equal(t, domain.SegmentSpan, m.Kind)
			spanIDs = append(spanIDs, m.SegmentID)
		}
		require.Contains(t, spanIDs, segID(902))
		require.NotContains(t, spanIDs, segID(900))
	})

	t.Run("SegmentStates", func(t *testing.T) {
		lookup, ok := repo.(domain.SegmentStateLookup)
		require.True(t, ok, "the repository must implement domain.SegmentStateLookup")
		states, err := lookup.SegmentStates(ctx, []string{segID(400), segID(401), segID(9999)})
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCommitted, states[segID(400)])
		require.Equal(t, domain.ChunkCompacted, states[segID(401)])
		require.NotContains(t, states, segID(9999), "missing rows are absent, not a zero state")
		states, err = lookup.SegmentStates(ctx, nil)
		require.NoError(t, err)
		require.Empty(t, states)
	})
}
