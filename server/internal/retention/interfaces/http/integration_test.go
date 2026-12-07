// Integration test of the retention HTTP endpoints end to end: real MySQL
// repositories, the real application services, the real TablePlanner and
// httptest. Skipped unless GOLOG_TEST_MYSQL_ROOT_DSN is set (COMMON.md §3).
package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/internal/retention/application"
	mysqlrepo "github.com/wyeye/goLogs/server/internal/retention/infrastructure/mysql"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testDBName is this worker's isolated database (COMMON.md §3); one database per
// test binary so parallel packages do not drop each other.
const testDBName = "golog_test_t8b_http"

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

func TestIntegrationHTTPEndToEnd(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	ids, err := kernel.NewSnowflake(5)
	require.NoError(t, err)
	clock := kernel.NewFakeClock(time.Date(2025, 3, 10, 10, 0, 0, 0, time.UTC))

	repo, err := mysqlrepo.NewPolicyRepository(db, ids, clock)
	require.NoError(t, err)
	svc, err := application.NewService(application.ServiceConfig{Clock: clock}, repo)
	require.NoError(t, err)

	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	planner, err := application.NewTablePlanner(application.TablePlannerConfig{
		DB: db, Dialect: "mysql", Location: shanghai, Policies: svc, Clock: clock,
	})
	require.NoError(t, err)

	h, err := New(Config{Policies: svc, Planner: planner, Location: shanghai, Clock: clock})
	require.NoError(t, err)
	mux := http.NewServeMux()
	h.Routes(mux)

	// PUT: the UI shape (app_id as a string) is accepted and persisted.
	putBody := `{"items":[
		{"scope":{},"hot_days":15,"cold_days":180,"hot_min_level":"WARN"},
		{"scope":{"app_id":"7","service":"report-svc"},"hot_days":3,"cold_days":30,"hot_min_level":"DEBUG"}
	]}`
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, PathRetentionPolicies, strings.NewReader(putBody))
	req.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var put policiesResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &put))
	require.Len(t, put.Items, 2)
	require.NotEmpty(t, put.Items[0].ID)
	require.Equal(t, "7", put.Items[1].Scope.AppID)
	require.Equal(t, "report-svc", put.Items[1].Scope.Service)
	require.Equal(t, "DEBUG", put.Items[1].HotMinLevel)

	// The policies are visible through the application service.
	p, err := svc.Resolve(ctx, 7, "report-svc")
	require.NoError(t, err)
	require.Equal(t, 3, p.HotDays)
	require.Equal(t, kernel.LevelDebug, p.HotMinLevel)
	p, err = svc.Resolve(ctx, 9, "other-svc")
	require.NoError(t, err)
	require.Equal(t, 15, p.HotDays)

	// GET returns the stored set in the contract shape.
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, PathRetentionPolicies, nil))
	require.Equal(t, http.StatusOK, w.Code)
	var got policiesResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.Len(t, got.Items, 2)
	require.Equal(t, put.Items[0].ID, got.Items[0].ID, "ids are stable across reads")
	require.Equal(t, "", got.Items[0].Scope.AppID)
	require.Equal(t, "", got.Items[0].Scope.Service)

	// An invalid PUT does not change the stored set.
	badBody := `{"items":[{"scope":{},"hot_days":90,"cold_days":30,"hot_min_level":"WARN"}]}`
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPut, PathRetentionPolicies, strings.NewReader(badBody))
	req.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(w, req)
	require.Equal(t, http.StatusBadRequest, w.Code)
	var apiErr errorEnvelope
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &apiErr))
	require.Equal(t, "INVALID_PARAM", apiErr.Error.Code)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, PathRetentionPolicies, nil))
	var after policiesResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &after))
	require.Len(t, after.Items, 2)

	// GET /ops/ddl-plan: the plan is executable and covers today..today+1.
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, PathDDLPlan+"?days=2", nil))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var plan ddlPlanResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &plan))
	require.Equal(t, 2, plan.Days)
	require.Equal(t, "2025-03-10", plan.FromDate)
	require.Equal(t, "2025-03-11", plan.ToDate)
	require.NotEmpty(t, plan.Statements)

	now := clock.Now()
	missing, err := planner.MissingTables(ctx, now, 1, shanghai)
	require.NoError(t, err)
	require.Len(t, missing, 4, "no day table exists yet in the fresh schema")

	createCount := 0
	for _, st := range plan.Statements {
		if st.Action != "CREATE" {
			continue
		}
		createCount++
		_, err := db.ExecContext(ctx, st.SQL)
		require.NoError(t, err, st.SQL)
	}
	require.Equal(t, 4, createCount)
	missing, err = planner.MissingTables(ctx, now, 1, shanghai)
	require.NoError(t, err)
	require.Empty(t, missing, "the plan must create exactly the missing tables")

	// Dropping a table is detected again (retention/DBA removed it by mistake).
	_, err = db.ExecContext(ctx, "DROP TABLE log_hot_20250311")
	require.NoError(t, err)
	missing, err = planner.MissingTables(ctx, now, 1, shanghai)
	require.NoError(t, err)
	require.Equal(t, []string{"log_hot_20250311"}, missing)
}
