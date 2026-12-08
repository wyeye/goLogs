package httpapi

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
)

type fakeApps struct {
	byApp map[int64][]string
	err   error
}

func (f fakeApps) ServiceNames(_ context.Context, id int64) ([]string, error) {
	return f.byApp[id], f.err
}

func appTarget(path, extra string) string {
	from := strconv.FormatInt(fixedNow.Add(-time.Hour).UnixMilli(), 10)
	to := strconv.FormatInt(fixedNow.UnixMilli(), 10)
	return path + "?from=" + from + "&to=" + to + extra
}

func TestSearchLogsAppFilter(t *testing.T) {
	many := make([]string, MaxServeServices+1)
	for i := range many {
		many[i] = "svc" + strconv.Itoa(i)
	}
	apps := fakeApps{byApp: map[int64][]string{7: {"a", "b"}, 8: {}, 9: many}}

	tests := []struct {
		name         string
		extra        string
		wantStatus   int
		wantServices []string
		wantCalls    int
	}{
		{"expands to app services", "&app_id=7", http.StatusOK, []string{"a", "b"}, 1},
		{"intersects explicit services", "&app_id=7&service=b&service=zzz", http.StatusOK, []string{"b"}, 1},
		{"no intersection is empty without querying", "&app_id=7&service=zzz", http.StatusOK, nil, 0},
		{"app without services is empty without querying", "&app_id=8", http.StatusOK, nil, 0},
		{"too many services needs narrowing", "&app_id=9", http.StatusBadRequest, nil, 0},
		{"malformed app_id", "&app_id=abc", http.StatusBadRequest, nil, 0},
		{"zero app_id", "&app_id=0", http.StatusBadRequest, nil, 0},
		{"no app_id keeps services", "&service=x", http.StatusOK, []string{"x"}, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, logs := newLogsHandler(t, nil)
			h.deps.Apps = apps
			rec := serve(h, http.MethodGet, appTarget("/api/v1/logs", tc.extra))
			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
			require.Equal(t, tc.wantCalls, logs.searchCalls)
			if tc.wantCalls > 0 {
				require.Equal(t, tc.wantServices, logs.lastSearch.Services)
			}
			if tc.wantStatus == http.StatusOK && tc.wantCalls == 0 {
				require.Contains(t, rec.Body.String(), `"items":[]`)
			}
		})
	}
}

func TestAppFilterWithoutResolver(t *testing.T) {
	h, _ := newLogsHandler(t, nil)
	rec := serve(h, http.MethodGet, appTarget("/api/v1/logs", "&app_id=7"))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
}

func TestListTracesAppFilter(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	h.deps.Apps = fakeApps{byApp: map[int64][]string{7: {"a", "b"}}}
	var got queryapp.ListTracesRequest
	deps.traces.listFn = func(_ context.Context, req queryapp.ListTracesRequest) (queryapp.TraceListResponse, error) {
		got = req
		return queryapp.TraceListResponse{Warnings: []queryapp.WarningCode{}}, nil
	}
	rec := serve(h, http.MethodGet, appTarget("/api/v1/traces", "&app_id=7"))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, []string{"a", "b"}, got.Services)
	require.False(t, strings.Contains(rec.Body.String(), "error"))
}
