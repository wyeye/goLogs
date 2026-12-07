// Integration tests of the Retention repository and TablePlanner against a real
// MySQL 8.0. They are skipped unless GOLOG_TEST_MYSQL_ROOT_DSN is set
// (COMMON.md §3).
package mysql

import (
	"context"
	"database/sql"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	rapp "github.com/wyeye/goLogs/server/internal/retention/application"
	"github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testDBName is this worker's isolated database (COMMON.md §3); the task owns
// one database per test binary so parallel packages do not drop each other.
const testDBName = "golog_test_t8b_retention"

// newTestDB creates golog_test_t8b_retention from scratch, applies the static
// DDL and drops the database when the test ends.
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

func newRepo(t *testing.T, db *sqldb.DB) (*PolicyRepository, *kernel.FakeClock) {
	t.Helper()
	ids, err := kernel.NewSnowflake(4)
	require.NoError(t, err)
	clock := kernel.NewFakeClock(time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC))
	repo, err := NewPolicyRepository(db, ids, clock)
	require.NoError(t, err)
	return repo, clock
}

func TestIntegrationPolicyRepository(t *testing.T) {
	db := newTestDB(t)
	repo, clock := newRepo(t, db)
	ctx := context.Background()

	global, err := repo.Upsert(ctx, domain.RetentionPolicy{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn})
	require.NoError(t, err)
	require.NotZero(t, global.ID)
	require.Equal(t, int64(0), global.AppID)
	require.Equal(t, "", global.Service)
	require.NotZero(t, global.CreatedUS)
	require.Equal(t, global.CreatedUS, global.UpdatedUS)

	clock.Advance(time.Minute)
	app, err := repo.Upsert(ctx, domain.RetentionPolicy{AppID: 7, HotDays: 30, ColdDays: 90, HotMinLevel: kernel.LevelInfo})
	require.NoError(t, err)
	require.NotEqual(t, global.ID, app.ID)

	// Same scope keeps id/created_us and updates the values.
	clock.Advance(time.Minute)
	app2, err := repo.Upsert(ctx, domain.RetentionPolicy{AppID: 7, HotDays: 31, ColdDays: 91, HotMinLevel: kernel.LevelError})
	require.NoError(t, err)
	require.Equal(t, app.ID, app2.ID)
	require.Equal(t, app.CreatedUS, app2.CreatedUS)
	require.Greater(t, app2.UpdatedUS, app2.CreatedUS)
	require.Equal(t, 31, app2.HotDays)
	require.Equal(t, kernel.LevelError, app2.HotMinLevel)

	ps, err := repo.List(ctx)
	require.NoError(t, err)
	require.Len(t, ps, 2)
	require.Equal(t, int64(0), ps[0].AppID)
	require.Equal(t, int64(7), ps[1].AppID)
	require.Equal(t, kernel.LevelError, ps[1].HotMinLevel)

	// Replace: existing scopes keep id/created_us, new ones are inserted,
	// missing ones are deleted.
	clock.Advance(time.Minute)
	replaced, err := repo.Replace(ctx, []domain.RetentionPolicy{
		{AppID: 7, HotDays: 7, ColdDays: 70, HotMinLevel: kernel.LevelWarn},
		{Service: "report-svc", HotDays: 3, ColdDays: 30, HotMinLevel: kernel.LevelDebug},
	})
	require.NoError(t, err)
	require.Len(t, replaced, 2)
	byScope := map[string]domain.RetentionPolicy{}
	for _, p := range replaced {
		byScope[p.Scope()] = p
	}
	require.Equal(t, app.ID, byScope["app:7"].ID)
	require.Equal(t, app.CreatedUS, byScope["app:7"].CreatedUS)
	require.NotZero(t, byScope["service:report-svc"].ID)
	require.NotEqual(t, global.ID, byScope["service:report-svc"].ID)

	ps, err = repo.List(ctx)
	require.NoError(t, err)
	require.Len(t, ps, 2)
	for _, p := range ps {
		require.False(t, p.IsGlobal())
	}

	// Replace with an empty set clears the table.
	replaced, err = repo.Replace(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, replaced)
	ps, err = repo.List(ctx)
	require.NoError(t, err)
	require.Empty(t, ps)

	// Replace is atomic: an invalid (duplicate scope) set is rejected by the
	// service layer, but even a direct duplicate INSERT must not corrupt state.
	_, err = repo.Replace(ctx, []domain.RetentionPolicy{
		{AppID: 1, HotDays: 1, ColdDays: 2, HotMinLevel: kernel.LevelWarn},
		{AppID: 1, HotDays: 1, ColdDays: 2, HotMinLevel: kernel.LevelWarn},
	})
	require.Error(t, err)
	ps, err = repo.List(ctx)
	require.NoError(t, err)
	require.Empty(t, ps, "the failed transaction must be rolled back")
}

func TestIntegrationServiceThroughRepository(t *testing.T) {
	db := newTestDB(t)
	repo, _ := newRepo(t, db)
	ctx := context.Background()
	svc, err := rapp.NewService(rapp.ServiceConfig{}, repo)
	require.NoError(t, err)

	saved, err := svc.Replace(ctx, []domain.RetentionPolicy{
		{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn},
		{AppID: 7, Service: "order-svc", HotDays: 5, ColdDays: 50, HotMinLevel: kernel.LevelDebug},
	})
	require.NoError(t, err)
	require.Len(t, saved, 2)

	p, err := svc.Resolve(ctx, 7, "order-svc")
	require.NoError(t, err)
	require.Equal(t, 5, p.HotDays)
	p, err = svc.Resolve(ctx, 7, "pay-svc")
	require.NoError(t, err)
	require.Equal(t, 15, p.HotDays)
	p, err = svc.Resolve(ctx, 9, "order-svc")
	require.NoError(t, err)
	require.Equal(t, 15, p.HotDays)

	// Invalid policies are rejected with the UI violation list.
	_, err = svc.Replace(ctx, []domain.RetentionPolicy{{HotDays: 90, ColdDays: 30, HotMinLevel: kernel.LevelWarn}})
	require.ErrorIs(t, err, domain.ErrInvalidPolicy)
	var ve *domain.ValidationError
	require.ErrorAs(t, err, &ve)
	require.NotEmpty(t, ve.Violations)

	// The stored set is unchanged.
	ps, err := svc.List(ctx)
	require.NoError(t, err)
	require.Len(t, ps, 2)
}

// listTables returns every table name of the test schema (DBA-style inventory).
func listTables(t *testing.T, db *sqldb.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		"SELECT table_name FROM information_schema.tables WHERE table_schema = ?", db.Schema())
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		out = append(out, name)
	}
	require.NoError(t, rows.Err())
	return out
}

func TestIntegrationTablePlanner(t *testing.T) {
	db := newTestDB(t)
	repo, _ := newRepo(t, db)
	ctx := context.Background()
	svc, err := rapp.NewService(rapp.ServiceConfig{}, repo)
	require.NoError(t, err)
	_, err = svc.Replace(ctx, []domain.RetentionPolicy{{HotDays: 3, ColdDays: 30, HotMinLevel: kernel.LevelWarn}})
	require.NoError(t, err)

	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	planner, err := rapp.NewTablePlanner(rapp.TablePlannerConfig{
		DB:       db,
		Dialect:  "mysql",
		Location: shanghai,
		Policies: svc,
		Clock:    kernel.NewFakeClock(time.Date(2025, 3, 10, 10, 0, 0, 0, time.UTC)),
	})
	require.NoError(t, err)
	now := time.Date(2025, 3, 10, 10, 0, 0, 0, time.UTC)
	today := time.Date(2025, 3, 10, 0, 0, 0, 0, shanghai)

	// Create today's tables and one expired table.
	for _, day := range []time.Time{today, today.AddDate(0, 0, -4)} {
		require.NoError(t, sqldb.CreateDayTables(ctx, db, day, shanghai))
	}

	missing, err := planner.MissingTables(ctx, now, 2, shanghai)
	require.NoError(t, err)
	require.Equal(t, []string{
		"log_hot_20250311", "span_hot_20250311",
		"log_hot_20250312", "span_hot_20250312",
	}, missing)

	// The DDL plan is executable and makes the missing tables appear.
	plan, err := planner.DDLPlan(ctx, now, 3, shanghai)
	require.NoError(t, err)
	require.NotEmpty(t, plan.Items)
	for _, sqlText := range plan.Statements {
		if len(sqlText) > 6 && sqlText[:6] == "DROP T" {
			continue // never drop in this test
		}
		_, err := db.ExecContext(ctx, sqlText)
		require.NoError(t, err, sqlText)
	}
	missing, err = planner.MissingTables(ctx, now, 2, shanghai)
	require.NoError(t, err)
	require.Empty(t, missing)

	// Expired detection on the real inventory.
	existing := listTables(t, db)
	expired, err := planner.ExpiredTables(ctx, now, 3, shanghai, existing)
	require.NoError(t, err)
	require.Contains(t, expired, "log_hot_20250306")
	require.Contains(t, expired, "span_hot_20250306")
	require.NotContains(t, expired, "log_hot_20250310")
	require.NotContains(t, expired, "log_hot_20250307")
	require.NotContains(t, expired, "service", "non day tables are ignored")
}

// TestIntegrationReplaceConcurrent pins item 9: concurrent PUTs must serialize
// (sys_meta replace lock + upsert) instead of failing on the
// uk_retention_scope unique key, and the final set must be one complete replace.
func TestIntegrationReplaceConcurrent(t *testing.T) {
	db := newTestDB(t)
	repo, _ := newRepo(t, db)
	ctx := context.Background()

	setA := []domain.RetentionPolicy{
		{AppID: 1, Service: "order-svc", HotDays: 3, ColdDays: 30, HotMinLevel: kernel.LevelWarn},
		{AppID: 2, HotDays: 5, ColdDays: 50, HotMinLevel: kernel.LevelInfo},
	}
	setB := []domain.RetentionPolicy{
		{AppID: 1, Service: "order-svc", HotDays: 7, ColdDays: 70, HotMinLevel: kernel.LevelError},
		{Service: "report-svc", HotDays: 2, ColdDays: 20, HotMinLevel: kernel.LevelDebug},
	}

	const workers = 12
	var wg sync.WaitGroup
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		set := setA
		if i%2 == 1 {
			set = setB
		}
		wg.Add(1)
		go func(i int, ps []domain.RetentionPolicy) {
			defer wg.Done()
			_, errs[i] = repo.Replace(ctx, ps)
		}(i, set)
	}
	wg.Wait()
	for i, err := range errs {
		require.NoErrorf(t, err, "replace worker %d", i)
	}

	stored, err := repo.List(ctx)
	require.NoError(t, err)
	require.True(t, samePolicySet(stored, setA) || samePolicySet(stored, setB),
		"the table must hold one complete replace, got %+v", stored)
}

// samePolicySet compares two sets by scope and retention values (ids differ per
// run).
func samePolicySet(a, b []domain.RetentionPolicy) bool {
	if len(a) != len(b) {
		return false
	}
	byScope := make(map[string]domain.RetentionPolicy, len(a))
	for _, p := range a {
		byScope[p.Scope()] = p
	}
	for _, p := range b {
		got, ok := byScope[p.Scope()]
		if !ok || got.HotDays != p.HotDays || got.ColdDays != p.ColdDays || got.HotMinLevel != p.HotMinLevel {
			return false
		}
	}
	return true
}
