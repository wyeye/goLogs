package mysql

// Integration tests (MySQL 8.0 / GoldenDB compatible SQL) of the repository
// changes for R1-019 (bounded Find), R1-002 (group-oriented compactable listing)
// and R1-026 (a merge may not bypass the retention Janitor).
//
// They skip without GOLOG_TEST_MYSQL_ROOT_DSN (COMMON.md §3) and use their own
// database so they never collide with the shared manifest contract suite of this
// package or with another worker.

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// fixesDBName is this worker's isolated database (PERF-COMMON.md: task id).
const fixesDBName = "golog_test_perfb_fixes"

// newFixesTestDB creates fixesDBName, applies the static DDL and drops the
// database when the test ends.
func newFixesTestDB(t *testing.T) *sqldb.DB {
	t.Helper()
	root := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if root == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN not set; skipping MySQL integration test")
	}
	cfg, err := mysqldriver.ParseDSN(root)
	require.NoError(t, err)
	adminCfg := *cfg
	adminCfg.DBName = ""
	adminDSN := adminCfg.FormatDSN()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	admin, err := sql.Open("mysql", adminDSN)
	require.NoError(t, err)
	defer func() { _ = admin.Close() }()
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		admin2, aerr := sql.Open("mysql", adminDSN)
		if aerr != nil {
			return
		}
		defer func() { _ = admin2.Close() }()
		_, _ = admin2.ExecContext(cctx, "DROP DATABASE IF EXISTS "+fixesDBName)
	})
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+fixesDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+fixesDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)

	dbCfg := *cfg
	dbCfg.DBName = fixesDBName
	db, err := sqldb.Open(context.Background(), sqldb.Config{
		DSN:          dbCfg.FormatDSN(),
		Dialect:      "mysql",
		MaxOpenConns: 8,
		MaxIdleConns: 4,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, sqldb.ApplyStaticDDL(ctx, db))
	return db
}

// fixesHourUS is one hour in UTC microseconds.
const fixesHourUS = int64(3600) * 1_000_000

// fixesBaseUS is the receive bucket of the fixture rows (far in the past so the
// fixture never collides with live data).
var fixesBaseUS = time.Date(2025, 1, 1, 3, 0, 0, 0, time.UTC).UnixMicro()

// fixesRow builds a manifest row.
func fixesRow(n int, service string, bucketUS int64) domain.ChunkManifest {
	id := fmt.Sprintf("%032x", 5000+n)
	return domain.ChunkManifest{
		SegmentID:     id,
		Kind:          domain.SegmentLog,
		Service:       service,
		BucketStartUS: bucketUS,
		MinTsUS:       bucketUS + int64(n),
		MaxTsUS:       bucketUS + int64(n) + 10,
		MinRecvUS:     bucketUS,
		MaxRecvUS:     bucketUS + 1,
		RowCount:      1,
		RawBytes:      100,
		StoredBytes:   60,
		S3Key:         fmt.Sprintf("logs/%s/dt=2025-01-01/hh=03/%s.glseg", service, id),
		FormatVersion: 1,
		CreatedUS:     bucketUS + int64(n),
	}
}

// TestFindRespectsRowLimit pins R1-019 against a real database.
func TestFindRespectsRowLimit(t *testing.T) {
	db := newFixesTestDB(t)
	repo := NewManifestRepository(db, kernel.NewFakeClock(time.Date(2025, 2, 1, 12, 0, 0, 0, time.UTC)))
	ctx := t.Context()
	for i := 0; i < 6; i++ {
		require.NoError(t, repo.Insert(ctx, fixesRow(i, fmt.Sprintf("svc-limit-%d", i), fixesBaseUS)))
	}
	rng := kernel.MustTimeRange(fixesBaseUS-fixesHourUS, fixesBaseUS+2*fixesHourUS)

	all, err := repo.Find(ctx, domain.ManifestQuery{Kind: domain.SegmentLog, Range: rng})
	require.NoError(t, err)
	require.Len(t, all, 6)

	limited, err := repo.Find(ctx, domain.ManifestQuery{Kind: domain.SegmentLog, Range: rng, Limit: 2})
	require.NoError(t, err)
	require.Len(t, limited, 2, "the LIMIT bounds the rows the database returns")
	require.Equal(t, all[0].SegmentID, limited[0].SegmentID, "the LIMIT keeps the documented order")
	require.Equal(t, all[1].SegmentID, limited[1].SegmentID)

	// A limit of 0 falls back to the repository default instead of "everything".
	byDefault, err := repo.Find(ctx, domain.ManifestQuery{Kind: domain.SegmentLog, Range: rng, Limit: 0})
	require.NoError(t, err)
	require.Len(t, byDefault, 6)
}

// TestListCompactableGroupsAgainstMySQL pins R1-002 against a real database: the
// unmergeable singletons of the alphabetically first services no longer occupy
// the work window, and the oldest receive bucket is served first.
func TestListCompactableGroupsAgainstMySQL(t *testing.T) {
	db := newFixesTestDB(t)
	repo := NewManifestRepository(db, kernel.NewFakeClock(time.Date(2025, 2, 1, 12, 0, 0, 0, time.UTC)))
	ctx := t.Context()

	n := 0
	nextID := func() int { n++; return n }
	// 60 singleton groups of services that sort before the mergeable ones.
	for i := 0; i < 60; i++ {
		require.NoError(t, repo.Insert(ctx, fixesRow(nextID(), fmt.Sprintf("aaa-%03d", i), fixesBaseUS)))
	}
	// A mergeable group of 3 segments in the same bucket (service sorts last).
	for i := 0; i < 3; i++ {
		require.NoError(t, repo.Insert(ctx, fixesRow(nextID(), "zzz", fixesBaseUS)))
	}
	// A mergeable group of 2 segments in a younger bucket.
	for i := 0; i < 2; i++ {
		require.NoError(t, repo.Insert(ctx, fixesRow(nextID(), "yyy", fixesBaseUS+fixesHourUS)))
	}
	before := fixesBaseUS + 3*fixesHourUS

	rows, err := repo.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
		Kind:           domain.SegmentLog,
		BeforeBucketUS: before,
		MinGroupSize:   2,
		LimitGroups:    10,
	})
	require.NoError(t, err)
	require.Len(t, rows, 5, "only the members of the two mergeable groups")
	for _, m := range rows {
		require.Contains(t, []string{"zzz", "yyy"}, m.Service, "singletons must not be listed")
	}
	// Oldest bucket first, and every group's members ordered by created_us.
	require.Equal(t, "zzz", rows[0].Service)
	require.Equal(t, fixesBaseUS, rows[0].BucketStartUS)
	require.Equal(t, fixesBaseUS+fixesHourUS, rows[3].BucketStartUS)
	for i := 1; i < 3; i++ {
		require.LessOrEqual(t, rows[i-1].CreatedUS, rows[i].CreatedUS)
	}

	// The group limit pages fairly: the oldest group is returned alone.
	first, err := repo.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
		Kind:           domain.SegmentLog,
		BeforeBucketUS: before,
		MinGroupSize:   2,
		LimitGroups:    1,
	})
	require.NoError(t, err)
	require.Len(t, first, 3)
	for _, m := range first {
		require.Equal(t, "zzz", m.Service)
	}

	// Only the rows of the requested kind and out of the settle window.
	spans, err := repo.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
		Kind:           domain.SegmentSpan,
		BeforeBucketUS: before,
		MinGroupSize:   2,
	})
	require.NoError(t, err)
	require.Empty(t, spans)
	early, err := repo.ListCompactableGroups(ctx, domain.CompactableGroupQuery{
		Kind:           domain.SegmentLog,
		BeforeBucketUS: fixesBaseUS,
		MinGroupSize:   2,
	})
	require.NoError(t, err)
	require.Empty(t, early, "bucket_start_us < before is strict")
}

// TestCommitCompactionRejectsExpiredSources pins R1-026 against a real database:
// a merge that lost the race against the Janitor must roll back (so the expired
// data never becomes visible again) and a replay of a successful merge must stay
// a no-op.
func TestCommitCompactionRejectsExpiredSources(t *testing.T) {
	db := newFixesTestDB(t)
	repo := NewManifestRepository(db, kernel.NewFakeClock(time.Date(2025, 2, 1, 12, 0, 0, 0, time.UTC)))
	ctx := t.Context()

	var sources []domain.ChunkManifest
	for i := 0; i < 3; i++ {
		row := fixesRow(100+i, "svc-race", fixesBaseUS)
		require.NoError(t, repo.Insert(ctx, row))
		sources = append(sources, row)
	}
	// The Janitor expires one source while the merge is in flight.
	require.NoError(t, repo.MarkExpired(ctx, []string{sources[2].SegmentID}))

	merged := fixesRow(200, "svc-race", fixesBaseUS)
	merged.SegmentID = fmt.Sprintf("%032x", 6200)
	merged.S3Key = "logs/svc-race/dt=2025-01-01/hh=03/" + merged.SegmentID + ".glseg"

	ids := []string{sources[0].SegmentID, sources[1].SegmentID, sources[2].SegmentID}
	err := repo.CommitCompaction(ctx, merged, ids)
	require.ErrorIs(t, err, domain.ErrSourcesChanged)

	// The merged row was rolled back and the non-expired sources stay COMMITTED.
	_, err = repo.Get(ctx, merged.SegmentID)
	require.ErrorIs(t, err, domain.ErrNotFound, "expired data must not be re-published")
	for _, id := range ids[:2] {
		row, err := repo.Get(ctx, id)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCommitted, row.State)
		require.Empty(t, row.SupersededBy)
	}

	// A successful merge of the two remaining sources is visible and its replay is
	// a no-op (not an ErrSourcesChanged).
	okMerged := merged
	okMerged.SegmentID = fmt.Sprintf("%032x", 6300)
	okMerged.S3Key = "logs/svc-race/dt=2025-01-01/hh=03/" + okMerged.SegmentID + ".glseg"
	okSources := ids[:2]
	require.NoError(t, repo.CommitCompaction(ctx, okMerged, okSources))
	visible, err := repo.Find(ctx, domain.ManifestQuery{
		Kind:     domain.SegmentLog,
		Services: []string{"svc-race"},
		Range:    kernel.MustTimeRange(fixesBaseUS, fixesBaseUS+fixesHourUS),
	})
	require.NoError(t, err)
	require.Equal(t, []string{okMerged.SegmentID}, segmentIDs(visible))
	require.NoError(t, repo.CommitCompaction(ctx, okMerged, okSources), "a replayed merge is a no-op")
	for _, id := range okSources {
		row, err := repo.Get(ctx, id)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCompacted, row.State)
		require.Equal(t, okMerged.SegmentID, row.SupersededBy)
	}
}

// segmentIDs returns the ids of rows in order.
func segmentIDs(rows []domain.ChunkManifest) []string {
	out := make([]string, len(rows))
	for i := range rows {
		out[i] = rows[i].SegmentID
	}
	return out
}
