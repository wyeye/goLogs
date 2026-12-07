// Integration tests of the Catalog repositories against a real MySQL 8.0.
// They are skipped unless GOLOG_TEST_MYSQL_ROOT_DSN is set (COMMON.md §3).
package mysql

import (
	"context"
	"database/sql"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	catapp "github.com/wyeye/goLogs/server/internal/catalog/application"
	catalog "github.com/wyeye/goLogs/server/internal/catalog/domain"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testDBName is this worker's isolated database (COMMON.md §3). The task owns
// three test databases so the parallel test binaries of this worker do not drop
// each other's schema.
const testDBName = "golog_test_t8b_catalog"

// newTestDB creates golog_test_t8b_catalog from scratch, applies the static DDL
// and drops the database when the test ends.
func newTestDB(t *testing.T) *sqldb.DB {
	t.Helper()
	root := os.Getenv("GOLOG_TEST_MYSQL_ROOT_DSN")
	if root == "" {
		t.Skip("GOLOG_TEST_MYSQL_ROOT_DSN not set; skipping MySQL integration test")
	}
	adminCfg, err := mysql.ParseDSN(root)
	require.NoError(t, err)
	adminCfg.DBName = ""
	adminCfg.MultiStatements = true
	admin, err := sql.Open("mysql", adminCfg.FormatDSN())
	require.NoError(t, err)
	defer func() { _ = admin.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, err = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+testDBName)
	require.NoError(t, err)
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+testDBName+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
	require.NoError(t, err)
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer ccancel()
		admin2, aerr := sql.Open("mysql", adminCfg.FormatDSN())
		if aerr != nil {
			return
		}
		defer func() { _ = admin2.Close() }()
		_, _ = admin2.ExecContext(cctx, "DROP DATABASE IF EXISTS "+testDBName)
	})

	userCfg, err := mysql.ParseDSN(root)
	require.NoError(t, err)
	userCfg.DBName = testDBName
	db, err := sqldb.Open(ctx, sqldb.Config{DSN: userCfg.FormatDSN(), Dialect: "mysql", MaxOpenConns: 8, MaxIdleConns: 4})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, sqldb.ApplyStaticDDL(ctx, db))
	return db
}

func newRepos(t *testing.T, db *sqldb.DB) (*ServiceRepository, *UsageRepository) {
	t.Helper()
	ids, err := kernel.NewSnowflake(3)
	require.NoError(t, err)
	clock := kernel.NewFakeClock(time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC))
	svc, err := NewServiceRepository(db, ids, clock)
	require.NoError(t, err)
	usage, err := NewUsageRepository(db, time.UTC)
	require.NoError(t, err)
	return svc, usage
}

func TestIntegrationServiceRepository(t *testing.T) {
	db := newTestDB(t)
	svc, _ := newRepos(t, db)
	ctx := context.Background()
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC).UnixMicro()

	id, err := svc.UpsertService(ctx, 7, "order-svc", base)
	require.NoError(t, err)
	require.NotZero(t, id)

	// Idempotent: same (app, name) returns the same id, newer sighting moves
	// last_seen, older sighting does not move it back.
	again, err := svc.UpsertService(ctx, 7, "order-svc", base+time.Minute.Microseconds())
	require.NoError(t, err)
	require.Equal(t, id, again)
	again, err = svc.UpsertService(ctx, 7, "order-svc", base-3600*1_000_000)
	require.NoError(t, err)
	require.Equal(t, id, again)
	got, err := svc.GetService(ctx, 7, "order-svc")
	require.NoError(t, err)
	require.Equal(t, id, got.ID)
	require.Equal(t, int64(7), got.AppID)
	require.Equal(t, base-3600*1_000_000, got.FirstSeenUS, "first_seen keeps the earliest sighting")
	require.Equal(t, base+time.Minute.Microseconds(), got.LastSeenUS)

	// Same name in another app is a different service.
	other, err := svc.UpsertService(ctx, 8, "order-svc", base)
	require.NoError(t, err)
	require.NotEqual(t, id, other)

	_, err = svc.GetService(ctx, 9, "order-svc")
	require.ErrorIs(t, err, catalog.ErrNotFound)
	_, err = svc.UpsertService(ctx, 7, "", base)
	require.Error(t, err)

	all, err := svc.ListServices(ctx, nil)
	require.NoError(t, err)
	require.Len(t, all, 2)
	appID := int64(8)
	only, err := svc.ListServices(ctx, &appID)
	require.NoError(t, err)
	require.Len(t, only, 1)
	require.Equal(t, other, only[0].ID)
}

func TestIntegrationInstanceRepository(t *testing.T) {
	db := newTestDB(t)
	svc, _ := newRepos(t, db)
	ctx := context.Background()
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC).UnixMicro()
	serviceID, err := svc.UpsertService(ctx, 7, "order-svc", base)
	require.NoError(t, err)

	created, err := svc.UpsertInstance(ctx, catalog.Instance{
		ServiceID: serviceID, Instance: "pod-1", Version: "1.0.0", Env: "prod",
		Host: "node-1", Lang: "go", SDK: "golog-go/0.1",
		FirstSeenUS: base, LastSeenUS: base,
	})
	require.NoError(t, err)
	require.True(t, created)

	// Second sighting: no duplicate row, last_seen advances (monotonically),
	// a new version replaces the old one and an empty one keeps the known value.
	created, err = svc.UpsertInstance(ctx, catalog.Instance{
		ServiceID: serviceID, Instance: "pod-1", Version: "1.0.1", Env: "",
		Host: "", Lang: "", SDK: "",
		FirstSeenUS: base + 60*1_000_000, LastSeenUS: base + 60*1_000_000,
	})
	require.NoError(t, err)
	require.False(t, created)

	// An out-of-order (older) sighting only lowers first_seen; empty attributes
	// never overwrite known ones.
	created, err = svc.UpsertInstance(ctx, catalog.Instance{
		ServiceID: serviceID, Instance: "pod-1", Version: "",
		FirstSeenUS: base - 60*1_000_000, LastSeenUS: base - 60*1_000_000,
	})
	require.NoError(t, err)
	require.False(t, created)

	list, err := svc.ListInstances(ctx, serviceID)
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, "1.0.1", list[0].Version)
	require.Equal(t, "prod", list[0].Env, "empty update keeps the stored value")
	require.Equal(t, "node-1", list[0].Host)
	require.Equal(t, "go", list[0].Lang)
	require.Equal(t, "golog-go/0.1", list[0].SDK)
	require.Equal(t, base-60*1_000_000, list[0].FirstSeenUS)
	require.Equal(t, base+60*1_000_000, list[0].LastSeenUS)

	// Multiple instances, ordered by last_seen desc then name.
	created, err = svc.UpsertInstance(ctx, catalog.Instance{
		ServiceID: serviceID, Instance: "pod-2", Lang: "java",
		FirstSeenUS: base, LastSeenUS: base,
	})
	require.NoError(t, err)
	require.True(t, created)
	byServices, err := svc.ListInstancesByServices(ctx, []int64{serviceID})
	require.NoError(t, err)
	require.Len(t, byServices, 2)
	require.Equal(t, "pod-1", byServices[0].Instance)
	require.Equal(t, "pod-2", byServices[1].Instance)
	none, err := svc.ListInstancesByServices(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, none)
}

func TestIntegrationInstanceCap(t *testing.T) {
	db := newTestDB(t)
	svc, _ := newRepos(t, db)
	ctx := context.Background()
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC).UnixMicro()
	serviceID, err := svc.UpsertService(ctx, 7, "capped-svc", base)
	require.NoError(t, err)

	rows := make([][]any, 0, catalog.MaxInstancesPerService)
	for i := 0; i < catalog.MaxInstancesPerService; i++ {
		rows = append(rows, []any{
			serviceID, "inst-" + strconv.Itoa(i), "", "", "", "", "", base, base,
		})
	}
	cols := []string{"service_id", "instance", "version", "env", "host", "lang", "sdk", "first_seen_us", "last_seen_us"}
	n, err := db.BatchInsert(ctx, "service_instance", cols, rows, sqldb.InsertIgnore)
	require.NoError(t, err)
	require.Equal(t, int64(catalog.MaxInstancesPerService), n)

	created, err := svc.UpsertInstance(ctx, catalog.Instance{
		ServiceID: serviceID, Instance: "inst-overflow", FirstSeenUS: base, LastSeenUS: base,
	})
	require.NoError(t, err)
	require.False(t, created, "sightings beyond the cap are ignored")
	list, err := svc.ListInstances(ctx, serviceID)
	require.NoError(t, err)
	require.Len(t, list, catalog.MaxInstancesPerService)

	// An existing instance still updates when the cap is reached.
	created, err = svc.UpsertInstance(ctx, catalog.Instance{
		ServiceID: serviceID, Instance: "inst-7", Version: "2.0",
		FirstSeenUS: base, LastSeenUS: base + 1,
	})
	require.NoError(t, err)
	require.False(t, created)
	list, err = svc.ListInstances(ctx, serviceID)
	require.NoError(t, err)
	var found bool
	for _, in := range list {
		if in.Instance == "inst-7" {
			found = true
			require.Equal(t, "2.0", in.Version)
		}
	}
	require.True(t, found)
}

func TestIntegrationUsageRepository(t *testing.T) {
	db := newTestDB(t)
	svc, usage := newRepos(t, db)
	ctx := context.Background()
	hour := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC).UnixMicro()

	svcA, err := svc.UpsertService(ctx, 7, "order-svc", hour)
	require.NoError(t, err)
	svcB, err := svc.UpsertService(ctx, 8, "pay-svc", hour)
	require.NoError(t, err)

	rows := []catalog.UsageRow{
		{ServiceID: svcA, HourUS: hour, NodeID: "n1", AppID: 7, Records: 100, Bytes: 1000, WarnCount: 1, ErrorCount: 2, DroppedRecords: 3, DroppedBytes: 4, UpdatedUS: hour},
		{ServiceID: svcA, HourUS: hour, NodeID: "n2", AppID: 7, Records: 50, Bytes: 500, WarnCount: 2, ErrorCount: 1, UpdatedUS: hour},
		{ServiceID: svcA, HourUS: hour + catalog.HourUS, NodeID: "n1", AppID: 7, Records: 10, Bytes: 100, UpdatedUS: hour},
		{ServiceID: svcB, HourUS: hour, NodeID: "n1", AppID: 8, Records: 7, Bytes: 70, UpdatedUS: hour},
	}
	require.NoError(t, usage.UpsertNodeHourly(ctx, rows))

	// Absolute overwrite: the same key is replaced, not accumulated.
	rows[0].Records = 111
	rows[0].UpdatedUS = hour + 1
	require.NoError(t, usage.UpsertNodeHourly(ctx, rows[:1]))

	rng := kernel.MustTimeRange(hour, hour+catalog.HourUS)
	totals, err := usage.SumByService(ctx, rng, nil)
	require.NoError(t, err)
	require.Equal(t, int64(111+50), totals[svcA].Records)
	require.Equal(t, int64(1000+500), totals[svcA].Bytes)
	require.Equal(t, int64(3), totals[svcA].WarnCount)
	require.Equal(t, int64(3), totals[svcA].ErrorCount)
	require.Equal(t, int64(3), totals[svcA].DroppedRecords)
	require.Equal(t, int64(7), totals[svcB].Records)

	app := int64(8)
	totals, err = usage.SumByService(ctx, rng, &app)
	require.NoError(t, err)
	require.Len(t, totals, 1)
	require.Equal(t, int64(7), totals[svcB].Records)

	// Hour series: the second hour is included when the window covers it.
	points, err := usage.SumByHour(ctx, kernel.MustTimeRange(hour, hour+2*catalog.HourUS), nil)
	require.NoError(t, err)
	require.Len(t, points, 2)
	require.Equal(t, hour, points[0].HourUS)
	require.Equal(t, int64(111+50+7), points[0].Records)
	require.Equal(t, hour+catalog.HourUS, points[1].HourUS)
	require.Equal(t, int64(10), points[1].Records)

	points, err = usage.SumByHour(ctx, rng, []int64{svcB})
	require.NoError(t, err)
	require.Len(t, points, 1)
	require.Equal(t, int64(7), points[0].Records)

	points, err = usage.SumByHour(ctx, rng, []int64{})
	require.NoError(t, err)
	require.Empty(t, points)

	require.Error(t, usage.UpsertNodeHourly(ctx, []catalog.UsageRow{{HourUS: hour, NodeID: "n1"}}))
	require.Error(t, usage.UpsertNodeHourly(ctx, []catalog.UsageRow{{ServiceID: 1, HourUS: hour}}))
}

func TestIntegrationQueries(t *testing.T) {
	db := newTestDB(t)
	repos, usage := newRepos(t, db)
	ctx := context.Background()
	hour := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC).UnixMicro()

	orderID, err := repos.UpsertService(ctx, 7, "order-svc", hour+1000)
	require.NoError(t, err)
	payID, err := repos.UpsertService(ctx, 7, "pay-svc", hour+2000)
	require.NoError(t, err)
	_, err = repos.UpsertInstance(ctx, catalog.Instance{ServiceID: orderID, Instance: "pod-1", Lang: "go", Version: "1", FirstSeenUS: hour, LastSeenUS: hour + 1000})
	require.NoError(t, err)
	_, err = repos.UpsertInstance(ctx, catalog.Instance{ServiceID: orderID, Instance: "pod-2", Lang: "java", Version: "1", FirstSeenUS: hour, LastSeenUS: hour + 2000})
	require.NoError(t, err)
	_, err = repos.UpsertInstance(ctx, catalog.Instance{ServiceID: payID, Instance: "pod-9", Lang: "python", Version: "1", FirstSeenUS: hour, LastSeenUS: hour + 3000})
	require.NoError(t, err)

	require.NoError(t, usage.UpsertNodeHourly(ctx, []catalog.UsageRow{
		{ServiceID: orderID, HourUS: hour, NodeID: "n1", AppID: 7, Records: 100, Bytes: 1000, WarnCount: 1, ErrorCount: 2, UpdatedUS: hour},
		{ServiceID: orderID, HourUS: hour, NodeID: "n2", AppID: 7, Records: 50, Bytes: 500, WarnCount: 2, ErrorCount: 1, UpdatedUS: hour},
		{ServiceID: payID, HourUS: hour + catalog.HourUS, NodeID: "n1", AppID: 7, Records: 10, Bytes: 100, UpdatedUS: hour},
	}))

	// Use the application layer through the real repositories.
	app, err := catapp.NewQueries(repos, usage, time.UTC)
	require.NoError(t, err)
	rng := kernel.MustTimeRange(hour, hour+2*catalog.HourUS)
	appID := int64(7)
	items, err := app.ListServices(ctx, rng, &appID)
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Equal(t, "order-svc", items[0].Name)
	require.Equal(t, int64(150), items[0].Records)
	require.Equal(t, int64(1500), items[0].Bytes)
	require.Equal(t, int64(3), items[0].WarnCount)
	require.Equal(t, int64(3), items[0].ErrorCount)
	require.Equal(t, 2, items[0].InstanceCount)
	require.Equal(t, []string{"go", "java"}, items[0].Langs)
	require.Equal(t, int64(hour+2000), items[0].LastSeenUS)
	require.Equal(t, "pay-svc", items[1].Name)
	require.Equal(t, int64(10), items[1].Records)

	instances, err := app.ListInstances(ctx, "order-svc")
	require.NoError(t, err)
	require.Len(t, instances, 2)
	require.Equal(t, "pod-2", instances[0].Name)

	points, err := app.StatsOverview(ctx, rng, "order-svc", time.Hour)
	require.NoError(t, err)
	require.Len(t, points, 2)
	require.Equal(t, int64(150), points[0].Records)
	require.Zero(t, points[1].Records)

	points, err = app.StatsOverview(ctx, rng, "", time.Hour)
	require.NoError(t, err)
	require.Len(t, points, 2)
	require.Equal(t, int64(150), points[0].Records)
	require.Equal(t, int64(10), points[1].Records)
}
