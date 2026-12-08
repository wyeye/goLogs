package http

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/storageusage/application"
)

type fakeReporter struct {
	rep     application.Report
	err     error
	refresh bool
}

func (f *fakeReporter) Report(_ context.Context, refresh bool) (application.Report, error) {
	f.refresh = refresh
	return f.rep, f.err
}

func serve(t *testing.T, rep Reporter, target string) *httptest.ResponseRecorder {
	t.Helper()
	h, err := New(rep, nil)
	require.NoError(t, err)
	mux := http.NewServeMux()
	h.Routes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	return rec
}

func TestUsageOK(t *testing.T) {
	f := &fakeReporter{rep: application.Report{
		Totals: application.Totals{TotalBytes: 42},
		Apps:   []application.AppUsage{{AppID: "1", Name: "alpha", Services: []application.ServiceUsage{}}},
	}}
	rec := serve(t, f, Path+"?refresh=true")
	require.Equal(t, http.StatusOK, rec.Code)
	require.True(t, f.refresh)
	require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	var got map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.EqualValues(t, 42, got["totals"].(map[string]any)["total_bytes"])
	require.Contains(t, got, "database")
	require.Contains(t, got, "object_store")
	require.Contains(t, got, "unattributed")
}

func TestUsageBadRefresh(t *testing.T) {
	rec := serve(t, &fakeReporter{}, Path+"?refresh=maybe")
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "INVALID_PARAM")
}

func TestUsageErrors(t *testing.T) {
	rec := serve(t, &fakeReporter{err: errors.New("secret detail")}, Path)
	require.Equal(t, http.StatusInternalServerError, rec.Code)
	require.NotContains(t, rec.Body.String(), "secret")
	rec = serve(t, &fakeReporter{err: context.DeadlineExceeded}, Path)
	require.Equal(t, http.StatusGatewayTimeout, rec.Code)
	require.Contains(t, rec.Body.String(), "QUERY_TIMEOUT")
}

func TestNewRequiresReporter(t *testing.T) {
	_, err := New(nil, nil)
	require.Error(t, err)
}
