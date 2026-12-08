package infrastructure_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	logmysql "github.com/wyeye/goLogs/server/internal/logging/infrastructure/mysql"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/internal/platform/sqldbtest"
	"github.com/wyeye/goLogs/server/internal/storageusage/application"
	"github.com/wyeye/goLogs/server/internal/storageusage/infrastructure"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// The test runs the real statistics SQL, the manifest aggregate and the report
// builder on MySQL (default) or PostgreSQL (GOLOG_TEST_DB_DRIVER=postgres). It
// is skipped when no test database is configured.
func TestIntegrationStorageUsage(t *testing.T) {
	db := sqldbtest.New(t, "storageusage").DB
	ctx := context.Background()
	day := time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC)
	require.NoError(t, sqldb.CreateDayTables(ctx, db, day, time.UTC))

	table := sqldb.DayTableName(sqldb.PrefixLogHot, day, time.UTC)
	ins := fmt.Sprintf("INSERT INTO %s (id, ts_us, recv_us, level, service, message) VALUES (?, 1, 1, 30, ?, 'm')",
		db.Dialect.QuoteIdent(table))
	for i, svc := range []string{"a-web", "a-web", "a-web", "b-api"} {
		_, err := db.ExecContext(ctx, ins, i+1, svc)
		require.NoError(t, err)
	}

	repo := logmysql.NewManifestRepository(db, kernel.SystemClock{})
	base := day.UnixMicro()
	for i, st := range []int64{100, 40} {
		require.NoError(t, repo.Insert(ctx, logdomain.ChunkManifest{
			SegmentID: fmt.Sprintf("%032x", i+1), Kind: logdomain.SegmentLog, Service: "a-web",
			BucketStartUS: base, MinTsUS: base, MaxTsUS: base, MinRecvUS: base, MaxRecvUS: base,
			RowCount: 10, RawBytes: 1000, StoredBytes: st, S3Key: fmt.Sprintf("logs/a-web/%d.glseg", i),
			FormatVersion: 1, State: logdomain.ChunkCommitted, CreatedUS: base,
		}))
	}

	database, err := infrastructure.NewDatabase(db)
	require.NoError(t, err)

	tables, err := database.TableSizes(ctx)
	require.NoError(t, err)
	byName := map[string]application.TableStat{}
	for _, ts := range tables {
		byName[ts.Name] = ts
	}
	require.Contains(t, byName, "chunk_manifest")
	require.Contains(t, byName, table)
	require.Positive(t, byName[table].DataBytes+byName[table].IndexBytes, "hot table has a size")

	rows, err := database.ServiceRows(ctx, table)
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"a-web": 3, "b-api": 1}, rows)

	gone, err := database.ServiceRows(ctx, "log_hot_19990101")
	require.NoError(t, err, "a dropped day table is not an error")
	require.Empty(t, gone)

	segs, err := repo.SumSegmentUsage(ctx)
	require.NoError(t, err)
	require.Equal(t, []logdomain.SegmentUsage{{
		Kind: logdomain.SegmentLog, Service: "a-web", State: logdomain.ChunkCommitted,
		Segments: 2, Rows: 20, RawBytes: 2000, StoredBytes: 140,
	}}, segs)

	svc, err := application.New(application.Config{
		Database: database, Segments: repo,
		Catalog: staticCatalog{},
	})
	require.NoError(t, err)
	rep, err := svc.Report(ctx, false)
	require.NoError(t, err)
	require.True(t, rep.Database.Available)
	require.EqualValues(t, 140, rep.ObjectStore.StoredBytes)
	require.Len(t, rep.Apps, 1)
	require.Equal(t, "alpha", rep.Apps[0].Name)
	require.EqualValues(t, 140, rep.Apps[0].ObjectBytes)
	require.Positive(t, rep.Apps[0].DBBytes)
	// b-api is in no application.
	require.Len(t, rep.Unattributed.Services, 1)
	require.Equal(t, "b-api", rep.Unattributed.Services[0].Service)
}

type staticCatalog struct{}

func (staticCatalog) Apps(context.Context) ([]application.AppRef, error) {
	return []application.AppRef{{ID: 1, Name: "alpha"}}, nil
}

func (staticCatalog) Services(context.Context) ([]application.ServiceRef, error) {
	return []application.ServiceRef{{AppID: 1, Name: "a-web"}}, nil
}
