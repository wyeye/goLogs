package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/mysql/manifesttest"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testDBName is this worker's isolated database for the manifest contract
// (PERF-COMMON.md: integration names use the task id, e.g. golog_test_perfc2).
// Parallel workers run their own databases, so they must not share one.
const testDBName = "golog_test_perfc2"

// newManifestTestDB creates golog_test_perfc2, applies the static DDL and drops the
// database again when the test ends. It skips when no MySQL DSN is configured so
// that `go test ./...` works without infrastructure.
func newManifestTestDB(t *testing.T) *sqldb.DB {
	t.Helper()
	root := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if root == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN not set; skipping MySQL integration test")
	}
	adminDSN := dsnWithSchema(t, root, "")
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	admin, err := sql.Open("mysql", adminDSN)
	require.NoError(t, err)
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		admin2, aerr := sql.Open("mysql", adminDSN)
		if aerr != nil {
			return
		}
		defer func() { _ = admin2.Close() }()
		_, _ = admin2.ExecContext(cctx, "DROP DATABASE IF EXISTS "+testDBName)
	})
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+testDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+testDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	_ = admin.Close()

	db, err := sqldb.Open(context.Background(), sqldb.Config{
		DSN:          dsnWithSchema(t, root, testDBName),
		Dialect:      "mysql",
		MaxOpenConns: 8,
		MaxIdleConns: 4,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.Equal(t, testDBName, db.Schema())
	require.NoError(t, sqldb.ApplyStaticDDL(ctx, db))
	return db
}

// dsnWithSchema returns dsn pointed at schema ("" = none).
func dsnWithSchema(t *testing.T, dsn, schema string) string {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(dsn)
	require.NoError(t, err)
	cfg.DBName = schema
	return cfg.FormatDSN()
}

// TestManifestRepositoryContract runs the shared repository contract against a
// real MySQL 8.0 instance (skip without GOLOG_TEST_MYSQL_ROOT_DSN).
func TestManifestRepositoryContract(t *testing.T) {
	db := newManifestTestDB(t)
	clock := kernel.NewFakeClock(time.Date(2025, 2, 1, 12, 0, 0, 0, time.UTC))
	repo := NewManifestRepository(db, clock)
	manifesttest.RunManifestContract(t, repo)
}

// TestManifestConcurrentInsertAndCompaction exercises the idempotent write paths
// from several goroutines (run with -race).
func TestManifestConcurrentInsertAndCompaction(t *testing.T) {
	db := newManifestTestDB(t)
	repo := NewManifestRepository(db, kernel.SystemClock{})
	ctx := t.Context()
	base := int64(1735689600000000)

	mk := func(i int) domain.ChunkManifest {
		partition := 1
		return domain.ChunkManifest{
			SegmentID:       fmt.Sprintf("%032x", 1000+i),
			Kind:            domain.SegmentLog,
			Service:         "svc-conc",
			BucketStartUS:   base,
			MinTsUS:         base + int64(i),
			MaxTsUS:         base + int64(i) + 1,
			MinRecvUS:       base,
			MaxRecvUS:       base,
			RowCount:        int64(i + 1),
			RawBytes:        100,
			StoredBytes:     50,
			S3Key:           fmt.Sprintf("logs/svc-conc/dt=2025-01-01/hh=00/%032x.glseg", 1000+i),
			FormatVersion:   1,
			CreatedUS:       base,
			SourcePartition: &partition,
		}
	}

	const workers = 8
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	record := func(err error) {
		if err == nil {
			return
		}
		mu.Lock()
		errs = append(errs, err)
		mu.Unlock()
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				record(repo.Insert(ctx, mk(i)))
			}
		}()
	}
	wg.Wait()
	require.Empty(t, errs, "concurrent duplicate inserts must all succeed")

	rows, err := repo.ListCompactable(ctx, domain.SegmentLog, base+3600_000_000, 0)
	require.NoError(t, err)
	require.Len(t, rows, 20, "every distinct segment must exist exactly once")

	merged := mk(100)
	sources := make([]string, 0, 20)
	for i := 0; i < 20; i++ {
		sources = append(sources, mk(i).SegmentID)
	}
	// Concurrent identical compactions must all be safe (idempotent).
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			record(repo.CommitCompaction(ctx, merged, sources))
		}()
	}
	wg.Wait()
	require.Empty(t, errs)

	for _, id := range sources {
		src, err := repo.Get(ctx, id)
		require.NoError(t, err)
		require.Equal(t, domain.ChunkCompacted, src.State)
		require.Equal(t, merged.SegmentID, src.SupersededBy)
	}
}

// TestManifestRepositoryRequiresInit documents the nil-db guard.
func TestManifestRepositoryRequiresInit(t *testing.T) {
	repo := NewManifestRepository(nil, kernel.SystemClock{})
	ctx := t.Context()
	require.Error(t, repo.Insert(ctx, domain.ChunkManifest{SegmentID: "x"}), "nil db must be rejected")
	_, err := repo.Get(ctx, "x")
	require.Error(t, err)
	_, err = repo.Find(ctx, domain.ManifestQuery{Kind: domain.SegmentLog})
	require.Error(t, err)
}
