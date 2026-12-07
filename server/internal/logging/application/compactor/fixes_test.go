package compactor

// Regression tests of the R1 review findings owned by this package:
//
//	R1-002  every group is a singleton, so nothing is ever merged; the
//	        (service, bucket, created) row window additionally starves the tail
//	R1-026  a merge committed after the retention Janitor expired a source
//	        re-publishes expired data as COMMITTED

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// TestRunOnceMergesGroupBehindSingletonHead pins R1-002: the Compactor's work
// window used to be the first BatchLimit rows in (service, bucket, created)
// order, which is permanently occupied by the unmergeable singletons of the
// alphabetically first services. A mergeable group further down that order was
// therefore never looked at. With the group-oriented listing it is merged in the
// first run.
func TestRunOnceMergesGroupBehindSingletonHead(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.BatchLimit = 50 })

	// 100 singleton groups whose services sort before the only mergeable group.
	for i := 0; i < 100; i++ {
		svc := fmt.Sprintf("aaa-%03d", i)
		f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{
			f.logRec(bucketUS+int64(i), kernel.LevelInfo, svc, fmt.Sprintf("record of %s", svc)),
		})
	}
	// One mergeable group of "zzz" in the same receive hour.
	for i := 0; i < 3; i++ {
		f.addLogSegment("zzz", bucketUS, []logdomain.LogRecord{
			f.logRec(bucketUS+int64(100+i), kernel.LevelInfo, "zzz", fmt.Sprintf("zzz record %d", i)),
		})
	}

	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, Stats{Groups: 1, Merged: 1, SegmentsIn: 3, SegmentsOut: 1}, stats,
		"the only mergeable group is merged although its service sorts last")

	visible := f.visible(t, logdomain.SegmentLog)
	require.Len(t, visible, 101, "100 untouched singletons plus one merged segment")
	var zzz int
	for _, m := range visible {
		if m.Service == "zzz" {
			zzz++
			require.Equal(t, int64(3), m.RowCount)
		}
	}
	require.Equal(t, 1, zzz)
}

// TestListCompactableGroupsOldestBucketFirst pins the fairness rule of R1-002:
// the groups are returned oldest receive bucket first (not alphabetically), so
// successive runs advance over the backlog instead of re-reading the head.
func TestListCompactableGroupsOldestBucketFirst(t *testing.T) {
	ctx := t.Context()
	man := memory.NewManifest(nil)
	insert := func(service string, bucket int64, n int) {
		for i := 0; i < n; i++ {
			require.NoError(t, man.Insert(ctx, logdomain.ChunkManifest{
				SegmentID:     fmt.Sprintf("%032x", int64(len(service))*1_000_000+bucket/1_000_000+int64(i)),
				Kind:          logdomain.SegmentLog,
				Service:       service,
				BucketStartUS: bucket,
				CreatedUS:     bucket + int64(i),
				MinTsUS:       bucket + int64(i),
				MaxTsUS:       bucket + int64(i) + 1,
			}))
		}
	}
	insert("aaa-new-hour", bucketUS+hourUS, 2) // alphabetically first, newer bucket
	insert("zzz-old-hour", bucketUS, 2)        // alphabetically last, older bucket
	insert("mmm-singleton", bucketUS, 1)       // below the minimum group size

	rows, err := man.ListCompactableGroups(ctx, logdomain.CompactableGroupQuery{
		Kind:           logdomain.SegmentLog,
		BeforeBucketUS: bucketUS + 3*hourUS,
		MinGroupSize:   2,
		LimitGroups:    1,
	})
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for _, m := range rows {
		require.Equal(t, "zzz-old-hour", m.Service, "the oldest bucket is served first")
		require.Equal(t, bucketUS, m.BucketStartUS)
	}

	// Without the group limit both eligible groups come back, the singleton never.
	rows, err = man.ListCompactableGroups(ctx, logdomain.CompactableGroupQuery{
		Kind:           logdomain.SegmentLog,
		BeforeBucketUS: bucketUS + 3*hourUS,
		MinGroupSize:   2,
	})
	require.NoError(t, err)
	require.Len(t, rows, 4)
	require.Equal(t, bucketUS, rows[0].BucketStartUS)
	require.Equal(t, bucketUS+hourUS, rows[2].BucketStartUS)
	for _, m := range rows {
		require.NotEqual(t, "mmm-singleton", m.Service)
	}
}

// TestRunOnceDrainsMoreThanOneGroupPage pins the paging half of R1-002: a backlog
// larger than BatchLimit groups is worked off within one run instead of one page
// per Interval.
func TestRunOnceDrainsMoreThanOneGroupPage(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.BatchLimit = 1 })
	for hour := 0; hour < 3; hour++ {
		bucket := bucketUS + int64(hour)*hourUS
		svc := fmt.Sprintf("svc-hour-%d", hour)
		for i := 0; i < 2; i++ {
			f.addLogSegment(svc, bucket, []logdomain.LogRecord{
				f.logRec(bucket+int64(i)*secUS, kernel.LevelInfo, svc, fmt.Sprintf("record %d-%d", hour, i)),
			})
		}
	}
	// Move the clock past the settle window of the newest bucket.
	f.clock.Advance(4 * time.Hour)
	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, Stats{Groups: 3, Merged: 3, SegmentsIn: 6, SegmentsOut: 3}, stats)
	require.Len(t, f.visible(t, logdomain.SegmentLog), 3, "one merged segment per group")
}

// TestRunOnceMergesRolledUpSegmentsOfOneServiceHour pins the design half of
// R1-002: a service lives on exactly one buffer partition, but its Chunker
// produces several segments for the same receive hour (one per builder rollover
// by size, max age or memory pressure, and possibly from different partitions
// after a re-shard). Those per-rollover segments are the members of the
// compaction group, so the group members differ only in their seal time — the
// merge must combine them.
func TestRunOnceMergesRolledUpSegmentsOfOneServiceHour(t *testing.T) {
	f := newFixture(t)
	var sources []logdomain.ChunkManifest
	for i := 0; i < 6; i++ {
		partition := i % 2
		// One seal every ten minutes of the receive hour.
		sealedUS := bucketUS + int64(i)*10*60*secUS
		rec := f.logRec(sealedUS, kernel.LevelInfo, svc, fmt.Sprintf("rolled up record %d", i))
		sources = append(sources, f.addLogSegmentSealedAt(svc, bucketUS, sealedUS, partition, []logdomain.LogRecord{rec}))
	}
	stats, err := f.c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, Stats{Groups: 1, Merged: 1, SegmentsIn: 6, SegmentsOut: 1}, stats)

	visible := f.visible(t, logdomain.SegmentLog)
	require.Len(t, visible, 1)
	require.Equal(t, int64(6), visible[0].RowCount)
	for _, src := range sources {
		state, supersededBy := f.stateOf(t, src.SegmentID)
		require.Equal(t, logdomain.ChunkCompacted, state)
		require.Equal(t, visible[0].SegmentID, supersededBy)
	}
}

// expiringManifest expires one source right before the first CommitCompaction,
// which is exactly the R1-026 race: the Janitor expires the sources between the
// compactor's read and its commit.
type expiringManifest struct {
	logdomain.ChunkManifestRepository
	once sync.Once
	id   string
}

func (m *expiringManifest) CommitCompaction(ctx context.Context, merged logdomain.ChunkManifest, sourceIDs []string) error {
	m.once.Do(func() { _ = m.ChunkManifestRepository.MarkExpired(ctx, []string{m.id}) })
	return m.ChunkManifestRepository.CommitCompaction(ctx, merged, sourceIDs)
}

// TestCompactionRejectedWhenSourceExpired pins R1-026: when a source was expired
// between the read and the commit, the merged row must not be published (it would
// make expired data visible again as COMMITTED) and the already uploaded merged
// object must be removed instead of lingering as an orphan.
func TestCompactionRejectedWhenSourceExpired(t *testing.T) {
	var sources []logdomain.ChunkManifest
	f := newFixture(t)
	for i := 0; i < 3; i++ {
		sources = append(sources, f.addLogSegment(svc, bucketUS, []logdomain.LogRecord{
			f.logRec(bucketUS+int64(i)*secUS, kernel.LevelInfo, svc, fmt.Sprintf("record %d", i)),
		}))
	}
	expiring := &expiringManifest{ChunkManifestRepository: f.manifest, id: sources[2].SegmentID}
	cfg := f.c.cfg
	cfg.Manifest = expiring
	c, err := New(cfg)
	require.NoError(t, err)
	f.c = c

	stats, err := c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, Stats{Groups: 1, Errors: 1}, stats, "the merge is rejected, not published")

	// The two remaining sources are still COMMITTED and visible; the expired one
	// stays expired; no merged row appeared.
	visible := f.visible(t, logdomain.SegmentLog)
	require.Len(t, visible, 2)
	for _, m := range visible {
		require.NotEqual(t, sources[2].SegmentID, m.SegmentID)
	}
	expired, err := f.manifest.Get(t.Context(), sources[2].SegmentID)
	require.NoError(t, err)
	require.Equal(t, logdomain.ChunkExpired, expired.State)
	require.Empty(t, expired.SupersededBy)

	// The uploaded merged object was deleted again (no orphan to collect).
	require.Len(t, f.store.deletedKeys(), 1)
	deletedKey := f.store.deletedKeys()[0]
	for _, src := range sources {
		require.NotEqual(t, src.S3Key, deletedKey)
	}
	var objects int
	require.NoError(t, f.store.List(t.Context(), "logs/", func(objstore.ObjectInfo) error {
		objects++
		return nil
	}))
	require.Equal(t, 3, objects, "exactly the three source objects remain")
}

// TestUnmergeableGroupDoesNotStarveLaterGroups pins item 4: with MinSegments > 2
// a group of segments that are each below MaxMergedRawBytes/2 may still never fit
// MinSegments rows under the merge cap. Such a group must not occupy the
// LimitGroups window forever; the selection bound is max/MinSegments so every
// returned group is guaranteed to yield a merge.
func TestUnmergeableGroupDoesNotStarveLaterGroups(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	long := strings.Repeat("x", 400)
	for i := 0; i < 3; i++ {
		f.addLogSegment("big-svc", bucketUS, []logdomain.LogRecord{
			f.logRec(fixtureTs(i), kernel.LevelInfo, "big-svc", long),
		})
	}
	for i := 0; i < 3; i++ {
		f.addLogSegment("small-svc", bucketUS, []logdomain.LogRecord{
			f.logRec(fixtureTs(i), kernel.LevelInfo, "small-svc", "x"),
		})
	}
	rows, err := f.manifest.ListCompactable(ctx, logdomain.SegmentLog, bucketUS+hourUS, 0)
	require.NoError(t, err)
	var rawBig, rawSmall int64
	for _, m := range rows {
		switch m.Service {
		case "big-svc":
			rawBig = max(rawBig, m.RawBytes)
		case "small-svc":
			rawSmall = max(rawSmall, m.RawBytes)
		}
	}
	require.Greater(t, rawBig, rawSmall)
	// cap = 2*rawBig: two big segments fit (old selection bound max/2+1 kept
	// them eligible) but three do not (unmergeable with MinSegments=3).
	cap := 2 * rawBig
	require.Greater(t, 3*rawBig, cap)
	require.LessOrEqual(t, 3*rawSmall, cap)

	c, err := New(Config{
		Manifest:          f.manifest,
		Store:             f.store,
		BucketLocation:    time.UTC,
		Clock:             f.clock,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		TempDir:           t.TempDir(),
		BlockRawBytes:     blockSize,
		MinSegments:       3,
		MaxMergedRawBytes: cap,
		BatchLimit:        1, // only the oldest/first group is selected per query
	})
	require.NoError(t, err)

	stats, err := c.RunOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, stats.Merged, "the mergeable group behind the unmergeable one must be merged")
	require.Zero(t, stats.Errors)

	visible, err := f.manifest.ListCompactable(ctx, logdomain.SegmentLog, bucketUS+hourUS, 0)
	require.NoError(t, err)
	var big, small int
	for _, m := range visible {
		switch m.Service {
		case "big-svc":
			big++
		case "small-svc":
			small++
		}
	}
	require.Equal(t, 3, big, "the unmergeable group stays untouched")
	require.Equal(t, 1, small, "the later group yielded one merged segment")
}

// fixtureTs returns the i-th event time of a fixture segment.
func fixtureTs(i int) int64 { return bucketUS + int64(i)*secUS }
