package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	queryhttp "github.com/wyeye/goLogs/server/internal/query/interfaces/http"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// logsFixture is a deterministic SearchLogsResponse.
func logsFixture() queryapp.SearchLogsResponse {
	return queryapp.SearchLogsResponse{
		Items: []queryapp.LogRecordDTO{
			{ID: "100", TsUS: 1_700_000_000_000_001, Level: "ERROR", Service: "svc-a", Instance: "p1", Msg: "boom", Flags: 0},
			{ID: "99", TsUS: 1_700_000_000_000_000, Level: "INFO", Service: "svc-a", Instance: "p1", Msg: "ok", Flags: 0},
		},
		Window:   queryapp.QueryWindow{FromUS: rngFromUS(), ToUS: rngToUS()},
		Stats:    queryapp.QueryStats{Path: "hot", ScannedSegments: 1, ElapsedMS: 3},
		Warnings: []queryapp.WarningCode{},
	}
}

// rngFromUS/rngToUS are the window used by the tests.
func rngFromUS() int64 { return fixedNow.Add(-time.Hour).UnixMicro() }
func rngToUS() int64   { return fixedNow.UnixMicro() }

// fromRFC/toRFC are the same window as RFC3339 (UTC), the other accepted form.
func fromRFC() string { return fixedNow.Add(-time.Hour).Format(time.RFC3339) }
func toRFC() string   { return fixedNow.Format(time.RFC3339) }

// pageHandler builds the HTTP page handler over the same fakes.
func pageHandler(t *testing.T, deps *testDeps) *queryhttp.Handler {
	t.Helper()
	h, err := queryhttp.New(queryhttp.Config{
		Clock:  kernel.NewFakeClock(fixedNow),
		Logger: slog.New(slog.DiscardHandler),
	}, queryhttp.Deps{Logs: deps.logs, Traces: deps.traces, Catalog: deps.catalog})
	require.NoError(t, err)
	return h
}

// pageJSON runs one page request and returns the decoded body.
func pageJSON(t *testing.T, h *queryhttp.Handler, target string) map[string]any {
	t.Helper()
	mux := http.NewServeMux()
	h.Routes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), "body: %s", rec.Body.String())
	return body
}

// jsonObject decodes structured content into a generic object.
func jsonObject(t *testing.T, res callResult) map[string]any {
	t.Helper()
	var out map[string]any
	decodeToolJSON(t, res, &out)
	return out
}

func TestSearchLogsMatchesPage(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.logs.searchFn = func(context.Context, queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
		return logsFixture(), nil
	}
	page := pageHandler(t, deps)

	from := fromRFC()
	to := toRFC()

	res := callTool(t, h, "search_logs", map[string]any{
		"from": from, "to": to, "service": []string{"svc-a"}, "level_min": "INFO", "q": "boom", "limit": 5, "order": "desc",
	})
	require.False(t, res.IsError)
	mcpBody := jsonObject(t, res)

	httpBody := pageJSON(t, page, "/api/v1/logs?from="+url.QueryEscape(from)+"&to="+url.QueryEscape(to)+
		"&service=svc-a&level_min=INFO&q=boom&limit=5&order=desc")
	require.Equal(t, httpBody, mcpBody, "MCP and the page must return the same object for the same input")

	// The arguments reached the use case unchanged.
	require.Equal(t, []string{"svc-a"}, deps.logs.lastSearch.Services)
	require.Equal(t, 5, deps.logs.lastSearch.Limit)
	require.Equal(t, kernel.LevelInfo, deps.logs.lastSearch.LevelMin)
	require.Equal(t, "boom", deps.logs.lastSearch.Q)
}

func TestSearchLogsEpochMillisecondsMatchPage(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.logs.searchFn = func(context.Context, queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
		return logsFixture(), nil
	}
	page := pageHandler(t, deps)
	fromMS := rngFromUS() / 1000
	toMS := rngToUS() / 1000

	res := callTool(t, h, "search_logs", map[string]any{"from": fromMS, "to": toMS, "limit": 5})
	require.Equal(t, pageJSON(t, page, "/api/v1/logs?from="+strconv.FormatInt(fromMS, 10)+"&to="+strconv.FormatInt(toMS, 10)+"&limit=5"), jsonObject(t, res))
	require.EqualValues(t, rngFromUS(), deps.logs.lastSearch.Range.FromUS())
}

func TestSearchLogsErrorMatchesPage(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	// A cold query without service hits the 6h window bound of the window policy.
	deps.logs.searchFn = func(_ context.Context, req queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
		return queryapp.SearchLogsResponse{}, &querydomain.WindowError{
			Code:      querydomain.CodeTimeRangeTooLarge,
			Kind:      querydomain.KindLogsCold,
			MaxWindow: 6 * time.Hour,
			Window:    24 * time.Hour,
		}
	}
	page := pageHandler(t, deps)
	from := fromRFC()
	to := toRFC()

	res := callTool(t, h, "search_logs", map[string]any{"from": from, "to": to})
	env := decodeToolError(t, res)
	require.Equal(t, "TIME_RANGE_TOO_LARGE", env.Error.Code)
	require.EqualValues(t, 21600, env.Error.Details["max_window_seconds"])

	httpBody := pageJSON(t, page, "/api/v1/logs?from="+url.QueryEscape(from)+"&to="+url.QueryEscape(to))
	require.Equal(t, httpBody, map[string]any{
		"error": map[string]any{
			"code":    env.Error.Code,
			"message": env.Error.Message,
			"details": env.Error.Details,
		},
	})
}

func TestSearchLogsDefaultLimit(t *testing.T) {
	h, deps := newTestHandler(t, func(c *Config) { c.DefaultLimit = 20 })
	res := callTool(t, h, "search_logs", map[string]any{"from": rngFromUS(), "to": rngToUS()})
	require.False(t, res.IsError)
	require.Equal(t, 20, deps.logs.lastSearch.Limit)

	callTool(t, h, "search_logs", map[string]any{"from": rngFromUS(), "to": rngToUS(), "limit": 7})
	require.Equal(t, 7, deps.logs.lastSearch.Limit)
}

func TestSearchLogsTimeRangeRequired(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	res := callTool(t, h, "search_logs", map[string]any{})
	env := decodeToolError(t, res)
	require.Equal(t, "TIME_RANGE_REQUIRED", env.Error.Code)
	require.Equal(t, 0, deps.logs.searchCalls, "invalid input must not reach the use case")
}

func TestTruncation(t *testing.T) {
	items := make([]queryapp.LogRecordDTO, 0, 50)
	for i := 0; i < 50; i++ {
		items = append(items, queryapp.LogRecordDTO{
			ID: strconv.Itoa(1000 + i), TsUS: int64(1_700_000_000_000_000 + i),
			Level: "INFO", Service: "svc-a", Instance: "pod-1", Msg: strings.Repeat("x", 80), Flags: 0,
		})
	}
	h, deps := newTestHandler(t, func(c *Config) { c.MaxResultBytes = 2048 })
	deps.logs.searchFn = func(context.Context, queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
		return queryapp.SearchLogsResponse{
			Items:    items,
			Window:   queryapp.QueryWindow{FromUS: rngFromUS(), ToUS: rngToUS()},
			Warnings: []queryapp.WarningCode{},
		}, nil
	}
	res := callTool(t, h, "search_logs", map[string]any{"from": rngFromUS(), "to": rngToUS()})
	body := jsonObject(t, res)
	require.Equal(t, true, body["truncated"])
	require.NotEmpty(t, body["hint"])
	list, ok := body["items"].([]any)
	require.True(t, ok)
	require.NotEmpty(t, list)
	require.Less(t, len(list), 50)
	require.LessOrEqual(t, len(res.StructuredContent), 2048)
}

// TestArgumentMapping is the table-driven check that JSON arguments become the
// exact url.Values fields the page parser consumes (strings, integers, epoch
// milliseconds, repeated service arrays).
func TestArgumentMapping(t *testing.T) {
	tests := []struct {
		name   string
		tool   string
		args   map[string]any
		verify func(t *testing.T, deps *testDeps)
	}{
		{
			name: "search_logs full filter set",
			tool: "search_logs",
			args: map[string]any{
				"from": 1_700_000_000_000, "to": 1_700_000_360_000,
				"service": []string{"a", "b"}, "instance": "pod-1", "level_min": "ERROR",
				"q": "timeout", "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
				"span_id": "00f067aa0ba902b7", "order": "asc", "limit": 3, "cursor": "c1",
			},
			verify: func(t *testing.T, deps *testDeps) {
				req := deps.logs.lastSearch
				require.EqualValues(t, 1_700_000_000_000_000, req.Range.FromUS())
				require.EqualValues(t, 1_700_000_360_000_000, req.Range.ToUS())
				require.Equal(t, []string{"a", "b"}, req.Services)
				require.Equal(t, "pod-1", req.Instance)
				require.Equal(t, kernel.LevelError, req.LevelMin)
				require.Equal(t, "timeout", req.Q)
				require.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", req.TraceID)
				require.Equal(t, "00f067aa0ba902b7", req.SpanID)
				require.Equal(t, "asc", req.Order)
				require.Equal(t, 3, req.Limit)
				require.Equal(t, "c1", req.Cursor)
			},
		},
		{
			name: "search_traces numeric and repeated arguments",
			tool: "search_traces",
			args: map[string]any{
				"from": "2025-01-01T00:00:00Z", "to": "2025-01-01T01:00:00Z",
				"service": []string{"root"}, "involved_service": []string{"a", "b"},
				"name": "GET /", "status": "ERROR", "min_duration_ms": 42,
				"sort": "duration_desc", "limit": "9",
			},
			verify: func(t *testing.T, deps *testDeps) {
				req := deps.traces.lastList
				require.Equal(t, []string{"root"}, req.Services)
				require.Equal(t, []string{"a", "b"}, req.InvolvedServices)
				require.Equal(t, "ERROR", req.Status)
				require.EqualValues(t, 42, req.MinDurationMS)
				require.Equal(t, "duration_desc", req.Sort)
				require.Equal(t, 9, req.Limit)
			},
		},
		{
			name: "get_log_context limits and scope",
			tool: "get_log_context",
			args: map[string]any{"id": "77", "before": 1, "after": "2", "scope": "service"},
			verify: func(t *testing.T, deps *testDeps) {
				req := deps.logs.lastContext
				require.EqualValues(t, 77, req.ID)
				require.Equal(t, 1, req.Before)
				require.Equal(t, 2, req.After)
				require.Equal(t, "service", req.Scope)
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, deps := newTestHandler(t, nil)
			res := callTool(t, h, tc.tool, tc.args)
			require.False(t, res.IsError, string(res.StructuredContent))
			tc.verify(t, deps)
		})
	}
}

func TestGetLogAndContext(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.logs.getByIDFn = func(_ context.Context, id kernel.RecordID, service string, tsUS int64) (queryapp.LogRecordDTO, error) {
		return queryapp.LogRecordDTO{ID: id.String(), Service: service, TsUS: tsUS, Level: "INFO", Msg: "m", Flags: 0}, nil
	}
	res := callTool(t, h, "get_log", map[string]any{"id": 12345, "service": "svc-a", "ts_us": 1_700_000_000_000_000})
	require.False(t, res.IsError)
	var rec queryapp.LogRecordDTO
	decodeToolJSON(t, res, &rec)
	require.Equal(t, "12345", rec.ID)
	require.Equal(t, "svc-a", rec.Service)
	require.EqualValues(t, 12345, deps.logs.lastID)

	callTool(t, h, "get_log_context", map[string]any{
		"id": "12345", "service": "svc-a", "ts_us": 1_700_000_000_000_000, "before": 3, "after": 4, "scope": "trace",
	})
	require.EqualValues(t, 12345, deps.logs.lastContext.ID)
	require.Equal(t, 3, deps.logs.lastContext.Before)
	require.Equal(t, 4, deps.logs.lastContext.After)
	require.Equal(t, queryapp.ScopeTrace, deps.logs.lastContext.Scope)
}

func TestGetLogHintRequired(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.logs.getByIDFn = func(context.Context, kernel.RecordID, string, int64) (queryapp.LogRecordDTO, error) {
		return queryapp.LogRecordDTO{}, queryapp.ErrHintRequired
	}
	res := callTool(t, h, "get_log", map[string]any{"id": "42"})
	env := decodeToolError(t, res)
	require.Equal(t, "INVALID_PARAM", env.Error.Code)
	require.Equal(t, []any{"service", "ts_us"}, env.Error.Details["required"])
}

func TestSearchTracesMatchesPage(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.traces.listFn = func(context.Context, queryapp.ListTracesRequest) (queryapp.TraceListResponse, error) {
		return queryapp.TraceListResponse{
			Items: []queryapp.TraceSummaryDTO{{
				TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", RootService: "gateway", RootName: "GET /",
				StartUS: 1, DurationUS: 2, Status: "OK",
			}},
			Window:   queryapp.QueryWindow{FromUS: rngFromUS(), ToUS: rngToUS()},
			Warnings: []queryapp.WarningCode{},
		}, nil
	}
	page := pageHandler(t, deps)
	from := fromRFC()
	to := toRFC()

	res := callTool(t, h, "search_traces", map[string]any{
		"from": from, "to": to, "service": []string{"gateway"}, "involved_service": []string{"inventory-svc"},
		"status": "OK", "min_duration_ms": 10, "sort": "duration_desc", "limit": 5,
	})
	require.False(t, res.IsError)
	require.Equal(t,
		pageJSON(t, page, "/api/v1/traces?from="+url.QueryEscape(from)+"&to="+url.QueryEscape(to)+
			"&service=gateway&involved_service=inventory-svc&status=OK&min_duration_ms=10&sort=duration_desc&limit=5"),
		jsonObject(t, res))
	require.Equal(t, []string{"inventory-svc"}, deps.traces.lastList.InvolvedServices)
	require.EqualValues(t, 10, deps.traces.lastList.MinDurationMS)
}

func TestGetTraceMatchesPage(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.traces.detailFn = func(context.Context, kernel.TraceID, kernel.TimeRange) (queryapp.TraceDetailResponse, error) {
		return queryapp.TraceDetailResponse{
			TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", StartUS: 1, DurationUS: 2, SpanCount: 1,
			Services: []string{"svc-a"}, Status: "OK", Spans: []queryapp.SpanDTO{{SpanID: "00f067aa0ba902b7", Service: "svc-a", StartUS: 1, DurationUS: 2}},
			ServiceStats: []queryapp.ServiceStatDTO{}, Edges: []queryapp.TraceEdgeDTO{}, UnreportedCalls: []queryapp.UnreportedCallDTO{},
		}, nil
	}
	page := pageHandler(t, deps)
	from := fromRFC()
	to := toRFC()
	res := callTool(t, h, "get_trace", map[string]any{
		"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "from": from, "to": to,
	})
	require.Equal(t,
		pageJSON(t, page, "/api/v1/traces/4bf92f3577b34da6a3ce929d0e0e4736?from="+url.QueryEscape(from)+"&to="+url.QueryEscape(to)),
		jsonObject(t, res))
}

func TestCatalogToolsMatchPage(t *testing.T) {
	h, deps := newTestHandler(t, nil)
	deps.catalog.listServicesFn = func(context.Context, kernel.TimeRange, *int64) (queryapp.ServiceListResponse, error) {
		return queryapp.ServiceListResponse{Items: []queryapp.ServiceSummaryDTO{{Name: "svc-a", LogCount: 1}}, Warnings: []queryapp.WarningCode{}}, nil
	}
	deps.catalog.listInstancesFn = func(context.Context, string) (queryapp.InstanceListResponse, error) {
		return queryapp.InstanceListResponse{Service: "svc-a", Items: []queryapp.InstanceSummaryDTO{{Name: "p1"}}}, nil
	}
	deps.catalog.statsFn = func(_ context.Context, _ kernel.TimeRange, service, step string) (queryapp.StatsOverviewResponse, error) {
		resp := queryapp.StatsOverviewResponse{Step: step, Series: []queryapp.StatsPointDTO{{TsUS: 1, LogCount: 2}}, Warnings: []queryapp.WarningCode{}}
		if service != "" {
			resp.Service = &service
		}
		return resp, nil
	}
	page := pageHandler(t, deps)
	from := fromRFC()
	to := toRFC()

	require.Equal(t, pageJSON(t, page, "/api/v1/services?from="+url.QueryEscape(from)+"&to="+url.QueryEscape(to)),
		jsonObject(t, callTool(t, h, "list_services", map[string]any{"from": from, "to": to})))

	require.Equal(t, pageJSON(t, page, "/api/v1/services/svc-a/instances"),
		jsonObject(t, callTool(t, h, "list_service_instances", map[string]any{"name": "svc-a"})))

	require.Equal(t, pageJSON(t, page, "/api/v1/stats/overview?from="+url.QueryEscape(from)+"&to="+url.QueryEscape(to)+"&service=svc-a&step=1h"),
		jsonObject(t, callTool(t, h, "stats_overview", map[string]any{"from": from, "to": to, "service": "svc-a", "step": "1h"})))
}

func TestServerTime(t *testing.T) {
	h, _ := newTestHandler(t, nil)
	res := callTool(t, h, "get_server_time", nil)
	require.False(t, res.IsError)
	var out struct {
		Now      string `json:"now"`
		NowMS    int64  `json:"now_ms"`
		Timezone string `json:"timezone"`
	}
	decodeToolJSON(t, res, &out)
	require.Equal(t, fixedNow.Format(time.RFC3339), out.Now)
	require.Equal(t, fixedNow.UnixMilli(), out.NowMS)
	require.Equal(t, "+00:00", out.Timezone)
}

func TestAuditFields(t *testing.T) {
	var buf bytes.Buffer
	h, _ := newTestHandler(t, func(c *Config) {
		c.Logger = slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	})
	callTool(t, h, "get_server_time", nil)
	var line map[string]any
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &line))
	require.Equal(t, "access audit: mcp tools/call", line["msg"])
	require.Equal(t, "tok", line["token"])
	require.Equal(t, "get_server_time", line["tool"])
	require.Equal(t, false, line["denied"])
	require.Contains(t, line, "items")
	require.Contains(t, line, "elapsed_ms")
	require.Contains(t, line, "args")
	require.NotContains(t, buf.String(), testToken, "the token must never be logged")
}
