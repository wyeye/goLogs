package mcp

import (
	"context"
	"log/slog"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	appscope "github.com/wyeye/goLogs/server/internal/query/application/scope"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

type fakeAppServices map[int64][]string

func (f fakeAppServices) ServiceNames(_ context.Context, id int64) ([]string, error) {
	return f[id], nil
}

// appFilterHandler builds a handler with a scoped token (app-a = a1,a2) and an
// unrestricted one. The app_id expansion is the page API's; a scoped token is
// then checked like any explicit service list.
func appFilterHandler(t *testing.T, apps fakeAppServices) (*Handler, *fakeLogs, *fakeTraces, *fakeCatalog) {
	t.Helper()
	resolver := appResolver{byApp: map[string][]string{"app-a": {"a1", "a2"}}}
	logs, traces, catalog := &fakeLogs{}, &fakeTraces{}, &fakeCatalog{}
	deps := Deps{
		Logs:    appscope.NewLogs(logs, resolver, nil),
		Traces:  appscope.NewTraces(traces, resolver, nil),
		Catalog: appscope.NewCatalog(catalog, resolver, nil),
	}
	if apps != nil {
		deps.Apps = apps
	}
	h, err := New(Config{
		Tokens: []Token{
			{Name: "scoped", Token: scopedToken, Apps: []string{"app-a"}},
			{Name: "all", Token: allToken, Apps: []string{"*"}},
		},
		MaxLimit: 1000,
		Clock:    kernel.NewFakeClock(fixedNow),
		Logger:   slog.New(slog.DiscardHandler),
	}, deps)
	require.NoError(t, err)
	return h, logs, traces, catalog
}

func timeArgs() map[string]any {
	return map[string]any{"from": fromRFC(), "to": toRFC()}
}

func withArgs(extra map[string]any) map[string]any {
	args := timeArgs()
	for k, v := range extra {
		args[k] = v
	}
	return args
}

func TestSearchLogsAppFilter(t *testing.T) {
	many := make([]string, 11)
	for i := range many {
		many[i] = "svc" + strconv.Itoa(i)
	}
	apps := fakeAppServices{7: {"a1", "a2", "b1"}, 9: {}, 10: many, 11: {"a1", "a2"}}

	tests := []struct {
		name         string
		token        string
		args         map[string]any
		wantServices []string
		wantCalls    int
		wantErr      string
	}{
		{"unrestricted token gets all app services", allToken, map[string]any{"app_id": "7"},
			[]string{"a1", "a2", "b1"}, 1, ""},
		{"app_id accepts a JSON number", allToken, map[string]any{"app_id": 7},
			[]string{"a1", "a2", "b1"}, 1, ""},
		{"scoped token: app fully in scope", scopedToken, map[string]any{"app_id": "11"},
			[]string{"a1", "a2"}, 1, ""},
		{"scoped token: app with out-of-scope services is 403 like explicit service", scopedToken,
			map[string]any{"app_id": "7"}, nil, 0, "FORBIDDEN_SERVICE"},
		{"scoped token: narrowing with service makes it allowed", scopedToken,
			map[string]any{"app_id": "7", "service": []string{"a1"}}, []string{"a1"}, 1, ""},
		{"app without services is empty", allToken, map[string]any{"app_id": "9"}, nil, 0, ""},
		{"explicit service is intersected", allToken, map[string]any{"app_id": "7", "service": []string{"b1", "zzz"}},
			[]string{"b1"}, 1, ""},
		{"too many services must be narrowed", allToken, map[string]any{"app_id": "10"}, nil, 0, "INVALID_PARAM"},
		{"malformed app_id", allToken, map[string]any{"app_id": "abc"}, nil, 0, "INVALID_PARAM"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, logs, _, _ := appFilterHandler(t, apps)
			res := callToolAs(t, h, tc.token, "search_logs", withArgs(tc.args))
			if tc.wantErr != "" {
				require.Equal(t, tc.wantErr, decodeToolError(t, res).Error.Code)
				require.Zero(t, logs.searchCalls)
				return
			}
			require.False(t, res.IsError, res.Content[0].Text)
			require.Equal(t, tc.wantCalls, logs.searchCalls)
			if tc.wantCalls > 0 {
				require.Equal(t, tc.wantServices, logs.lastSearch.Services)
				return
			}
			var resp queryapp.SearchLogsResponse
			decodeToolJSON(t, res, &resp)
			require.Empty(t, resp.Items)
		})
	}
}

func TestAppFilterWithoutResolverIsUnavailable(t *testing.T) {
	h, logs, _, _ := appFilterHandler(t, nil)
	res := callToolAs(t, h, allToken, "search_logs", withArgs(map[string]any{"app_id": "7"}))
	require.Equal(t, "BACKEND_UNAVAILABLE", decodeToolError(t, res).Error.Code)
	require.Zero(t, logs.searchCalls)
}

func TestSearchTracesAppFilter(t *testing.T) {
	h, _, traces, _ := appFilterHandler(t, fakeAppServices{7: {"a1", "b1"}, 11: {"a1", "a2"}})
	res := callToolAs(t, h, scopedToken, "search_traces", withArgs(map[string]any{"app_id": "11"}))
	require.False(t, res.IsError, res.Content[0].Text)
	require.Equal(t, []string{"a1", "a2"}, traces.lastList.Services)

	traces.lastList = queryapp.ListTracesRequest{}
	res = callToolAs(t, h, scopedToken, "search_traces", withArgs(map[string]any{"app_id": "7"}))
	require.Equal(t, "FORBIDDEN_SERVICE", decodeToolError(t, res).Error.Code)
	require.Empty(t, traces.lastList.Services, "out-of-scope services must not reach the trace query")
}

func TestListServicesAppFilter(t *testing.T) {
	h, _, _, catalog := appFilterHandler(t, fakeAppServices{7: {"a1"}})
	var got *int64
	catalog.listServicesFn = func(_ context.Context, _ kernel.TimeRange, appID *int64) (queryapp.ServiceListResponse, error) {
		got = appID
		return queryapp.ServiceListResponse{Items: []queryapp.ServiceSummaryDTO{}, Warnings: []queryapp.WarningCode{}}, nil
	}
	res := callToolAs(t, h, allToken, "list_services", withArgs(map[string]any{"app_id": "7"}))
	require.False(t, res.IsError, res.Content[0].Text)
	require.NotNil(t, got)
	require.Equal(t, int64(7), *got)
}
