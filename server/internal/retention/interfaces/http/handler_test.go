package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/retention/application"
	"github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// fakePolicyService is an in-memory PolicyService.
type fakePolicyService struct {
	policies   []domain.RetentionPolicy
	listErr    error
	replaceErr error
	replaced   []domain.RetentionPolicy
}

func (f *fakePolicyService) List(context.Context) ([]domain.RetentionPolicy, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return copyPolicies(f.policies), nil
}

// copyPolicies copies a policy slice.
func copyPolicies(ps []domain.RetentionPolicy) []domain.RetentionPolicy {
	out := make([]domain.RetentionPolicy, len(ps))
	copy(out, ps)
	return out
}

func (f *fakePolicyService) Replace(_ context.Context, ps []domain.RetentionPolicy) ([]domain.RetentionPolicy, error) {
	if f.replaceErr != nil {
		return nil, f.replaceErr
	}
	f.replaced = copyPolicies(ps)
	out := copyPolicies(ps)
	for i := range out {
		out[i].ID = int64(100 + i)
	}
	f.policies = out
	return out, nil
}

// fakePlanner returns a fixed plan and records the arguments.
type fakePlanner struct {
	plan application.DDLPlan
	err  error
	days int
	now  time.Time
	loc  *time.Location
}

func (f *fakePlanner) DDLPlan(_ context.Context, now time.Time, days int, loc *time.Location) (application.DDLPlan, error) {
	f.days = days
	f.now = now
	f.loc = loc
	if f.err != nil {
		return application.DDLPlan{}, f.err
	}
	return f.plan, nil
}

func newTestHandler(t *testing.T, svc PolicyService, planner Planner) *http.ServeMux {
	t.Helper()
	h, err := New(Config{Policies: svc, Planner: planner, Clock: kernel.NewFakeClock(time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC))})
	require.NoError(t, err)
	mux := http.NewServeMux()
	h.Routes(mux)
	return mux
}

func do(t *testing.T, mux *http.ServeMux, method, target, body string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	var r *http.Request
	if body == "" {
		r = httptest.NewRequest(method, target, nil)
	} else {
		r = httptest.NewRequest(method, target, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	require.Equal(t, "application/json", w.Header().Get("Content-Type"), target)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &decoded), w.Body.String())
	return w, decoded
}

func TestNewValidation(t *testing.T) {
	svc := &fakePolicyService{}
	planner := &fakePlanner{}
	if _, err := New(Config{Planner: planner}); err == nil {
		t.Fatal("nil PolicyService must be rejected")
	}
	if _, err := New(Config{Policies: svc}); err == nil {
		t.Fatal("nil Planner must be rejected")
	}
	if err := Routes(nil, nil, nil); err == nil {
		t.Fatal("Routes must validate its dependencies")
	}
	if err := Routes(http.NewServeMux(), svc, planner); err != nil {
		t.Fatalf("Routes: %v", err)
	}
}

func TestGetRetentionPoliciesShape(t *testing.T) {
	svc := &fakePolicyService{policies: []domain.RetentionPolicy{
		{ID: 1, HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn},
		{ID: 2, AppID: 7, HotDays: 30, ColdDays: 90, HotMinLevel: kernel.LevelInfo},
		{ID: 3, Service: "report-svc", HotDays: 7, ColdDays: 60, HotMinLevel: kernel.LevelDebug},
	}}
	mux := newTestHandler(t, svc, &fakePlanner{})
	w, body := do(t, mux, http.MethodGet, PathRetentionPolicies, "")
	require.Equal(t, http.StatusOK, w.Code)

	items, ok := body["items"].([]any)
	require.True(t, ok)
	require.Len(t, items, 3)

	global := items[0].(map[string]any)
	require.Equal(t, "1", global["id"])
	require.Equal(t, map[string]any{}, global["scope"])
	require.EqualValues(t, 15, global["hot_days"])
	require.EqualValues(t, 180, global["cold_days"])
	require.Equal(t, "WARN", global["hot_min_level"])

	app := items[1].(map[string]any)
	scope := app["scope"].(map[string]any)
	require.Equal(t, "7", scope["app_id"])
	require.NotContains(t, scope, "service")
	require.Equal(t, "INFO", app["hot_min_level"])

	service := items[2].(map[string]any)
	scope = service["scope"].(map[string]any)
	require.Equal(t, "report-svc", scope["service"])
	require.NotContains(t, scope, "app_id")
	require.Equal(t, "DEBUG", service["hot_min_level"])
}

func TestGetRetentionPoliciesBackendError(t *testing.T) {
	svc := &fakePolicyService{listErr: errors.New("db down")}
	mux := newTestHandler(t, svc, &fakePlanner{})
	w, body := do(t, mux, http.MethodGet, PathRetentionPolicies, "")
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	requireErrorEnvelope(t, body, "BACKEND_UNAVAILABLE")
}

func TestPutRetentionPolicies(t *testing.T) {
	svc := &fakePolicyService{}
	mux := newTestHandler(t, svc, &fakePlanner{})
	body := `{"items":[
		{"scope":{},"hot_days":15,"cold_days":180,"hot_min_level":"WARN"},
		{"scope":{"app_id":"42"},"hot_days":30,"cold_days":90,"hot_min_level":"info"},
		{"scope":{"app_id":"app-43","service":"report-svc"},"hot_days":3,"cold_days":30,"hot_min_level":"DEBUG"}
	]}`
	w, resp := do(t, mux, http.MethodPut, PathRetentionPolicies, body)
	require.Equal(t, http.StatusOK, w.Code)
	items := resp["items"].([]any)
	require.Len(t, items, 3)
	require.NotEmpty(t, items[0].(map[string]any)["id"])

	require.Len(t, svc.replaced, 3)
	require.Equal(t, int64(0), svc.replaced[0].AppID)
	require.Equal(t, "", svc.replaced[0].Service)
	require.Equal(t, int64(42), svc.replaced[1].AppID)
	require.Equal(t, kernel.LevelInfo, svc.replaced[1].HotMinLevel, "levels are case-insensitive")
	require.Equal(t, int64(43), svc.replaced[2].AppID)
	require.Equal(t, "report-svc", svc.replaced[2].Service)

	// A bare JSON number is accepted as well.
	w, _ = do(t, mux, http.MethodPut, PathRetentionPolicies,
		`{"items":[{"scope":{"app_id":44},"hot_days":1,"cold_days":2,"hot_min_level":"WARN"}]}`)
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, int64(44), svc.replaced[0].AppID)
}

func TestPutRetentionPoliciesValidation(t *testing.T) {
	svc := &fakePolicyService{}
	mux := newTestHandler(t, svc, &fakePlanner{})

	cases := []struct {
		name string
		body string
	}{
		{"missing items", `{}`},
		{"items not an array", `{"items":{}}`},
		{"invalid json", `{"items":`},
		{"hot greater than cold", `{"items":[{"scope":{},"hot_days":90,"cold_days":30,"hot_min_level":"WARN"}]}`},
		{"missing hot_days", `{"items":[{"scope":{},"cold_days":30,"hot_min_level":"WARN"}]}`},
		{"missing level", `{"items":[{"scope":{},"hot_days":1,"cold_days":2}]}`},
		{"bad level", `{"items":[{"scope":{},"hot_days":1,"cold_days":2,"hot_min_level":"LOUD"}]}`},
		{"bad app id", `{"items":[{"scope":{"app_id":"abc"},"hot_days":1,"cold_days":2,"hot_min_level":"WARN"}]}`},
		{"duplicate scope", `{"items":[
			{"scope":{},"hot_days":1,"cold_days":2,"hot_min_level":"WARN"},
			{"scope":{},"hot_days":3,"cold_days":4,"hot_min_level":"WARN"}]}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w, body := do(t, mux, http.MethodPut, PathRetentionPolicies, c.body)
			require.Equal(t, http.StatusBadRequest, w.Code)
			requireErrorEnvelope(t, body, "INVALID_PARAM")
			details, ok := body["error"].(map[string]any)["details"].(map[string]any)
			require.True(t, ok)
			violations, ok := details["violations"].([]any)
			require.True(t, ok)
			require.NotEmpty(t, violations)
			first := violations[0].(map[string]any)
			require.Contains(t, first, "index")
			require.Contains(t, first, "field")
			require.Contains(t, first, "message")
		})
	}
	require.Empty(t, svc.replaced, "invalid requests must not reach the service")
}

func TestPutRetentionPoliciesDomainValidation(t *testing.T) {
	svc := &fakePolicyService{replaceErr: &domain.ValidationError{Violations: []domain.Violation{
		{Index: 0, Field: "hot_days", Message: "hot_days must be >= 1"},
	}}}
	mux := newTestHandler(t, svc, &fakePlanner{})
	w, body := do(t, mux, http.MethodPut, PathRetentionPolicies,
		`{"items":[{"scope":{},"hot_days":1,"cold_days":2,"hot_min_level":"WARN"}]}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	requireErrorEnvelope(t, body, "INVALID_PARAM")
	details := body["error"].(map[string]any)["details"].(map[string]any)
	require.NotEmpty(t, details["violations"])

	svc.replaceErr = errors.New("db down")
	w, body = do(t, mux, http.MethodPut, PathRetentionPolicies,
		`{"items":[{"scope":{},"hot_days":1,"cold_days":2,"hot_min_level":"WARN"}]}`)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	requireErrorEnvelope(t, body, "BACKEND_UNAVAILABLE")
}

func TestDDLPlan(t *testing.T) {
	planner := &fakePlanner{plan: application.DDLPlan{
		Days:     2,
		FromDate: "2025-03-01",
		ToDate:   "2025-03-02",
		Items: []application.DDLStatement{
			{Action: "CREATE", Kind: "log_hot", Table: "log_hot_20250301", SQL: "CREATE TABLE IF NOT EXISTS log_hot_20250301 (id BIGINT);"},
			{Action: "DROP", Kind: "span_hot", Table: "span_hot_20250214", SQL: "DROP TABLE IF EXISTS span_hot_20250214;"},
		},
		Statements: []string{"CREATE TABLE IF NOT EXISTS log_hot_20250301 (id BIGINT);", "DROP TABLE IF EXISTS span_hot_20250214;"},
	}}
	mux := newTestHandler(t, &fakePolicyService{}, planner)

	w, body := do(t, mux, http.MethodGet, PathDDLPlan, "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, DefaultPlanDays, planner.days, "days defaults to 3")
	require.NotNil(t, planner.loc)
	require.False(t, planner.now.IsZero())
	require.EqualValues(t, 2, body["days"])
	require.Equal(t, "2025-03-01", body["from_date"])
	require.Equal(t, "2025-03-02", body["to_date"])
	statements := body["statements"].([]any)
	require.Len(t, statements, 2)
	first := statements[0].(map[string]any)
	require.Equal(t, "CREATE", first["action"])
	require.Equal(t, "log_hot", first["kind"])
	require.Equal(t, "log_hot_20250301", first["table"])
	require.Contains(t, first["sql"], "CREATE TABLE IF NOT EXISTS")
	require.Equal(t, "DROP", statements[1].(map[string]any)["action"])

	// Explicit days.
	do(t, mux, http.MethodGet, PathDDLPlan+"?days=5", "")
	require.Equal(t, 5, planner.days)

	for _, days := range []string{"0", "-1", "31", "abc", "1.5"} {
		w, body := do(t, mux, http.MethodGet, PathDDLPlan+"?days="+days, "")
		require.Equal(t, http.StatusBadRequest, w.Code, days)
		requireErrorEnvelope(t, body, "INVALID_PARAM")
	}

	planner.err = errors.New("render failed")
	w, body = do(t, mux, http.MethodGet, PathDDLPlan, "")
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	requireErrorEnvelope(t, body, "BACKEND_UNAVAILABLE")
}

func TestDDLPlanFallbackStatements(t *testing.T) {
	planner := &fakePlanner{plan: application.DDLPlan{
		Days: 1, FromDate: "2025-03-01", ToDate: "2025-03-01",
		Statements: []string{"CREATE TABLE IF NOT EXISTS log_hot_20250301 (id BIGINT);"},
	}}
	mux := newTestHandler(t, &fakePolicyService{}, planner)
	_, body := do(t, mux, http.MethodGet, PathDDLPlan, "")
	statements := body["statements"].([]any)
	require.Len(t, statements, 1)
	require.NotEmpty(t, statements[0].(map[string]any)["sql"])
	require.Equal(t, "SQL", statements[0].(map[string]any)["action"])
}

func TestMethodNotAllowed(t *testing.T) {
	mux := newTestHandler(t, &fakePolicyService{}, &fakePlanner{})
	r := httptest.NewRequest(http.MethodPost, PathRetentionPolicies, strings.NewReader(`{}`))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	require.Equal(t, http.StatusMethodNotAllowed, w.Code)
}

func requireErrorEnvelope(t *testing.T, body map[string]any, wantCode string) {
	t.Helper()
	e, ok := body["error"].(map[string]any)
	require.True(t, ok, "missing error envelope: %v", body)
	require.Equal(t, wantCode, e["code"])
	require.NotEmpty(t, e["message"])
}

// TestErrorsAreSanitizedAndNoStore: backend/timeout errors never echo internal
// driver/host details and every response carries Cache-Control: no-store.
func TestErrorsAreSanitizedAndNoStore(t *testing.T) {
	internalErr := errors.New("dial tcp 10.0.0.7:3306: driver: bad connection")
	svc := &fakePolicyService{listErr: internalErr}
	mux := newTestHandler(t, svc, &fakePlanner{})
	w, _ := do(t, mux, http.MethodGet, PathRetentionPolicies, "")
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.NotContains(t, w.Body.String(), "10.0.0.7")
	require.NotContains(t, w.Body.String(), "driver")

	svc.listErr = context.DeadlineExceeded
	w, _ = do(t, mux, http.MethodGet, PathRetentionPolicies, "")
	require.Equal(t, http.StatusGatewayTimeout, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.NotContains(t, w.Body.String(), "context deadline")

	planner := &fakePlanner{err: internalErr}
	w, _ = do(t, newTestHandler(t, &fakePolicyService{}, planner), http.MethodGet, PathDDLPlan, "")
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.NotContains(t, w.Body.String(), "10.0.0.7")
}
