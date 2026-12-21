package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// fixedNow is the fake clock of the tests.
var fixedNow = time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)

// testToken is the accepted token of the test handler.
const testToken = "mcp-test-token-0123456789"

// fakeLogs is a configurable LogsAPI that records the last request.
type fakeLogs struct {
	searchFn  func(context.Context, queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error)
	getByIDFn func(context.Context, kernel.RecordID, string, int64) (queryapp.LogRecordDTO, error)
	contextFn func(context.Context, queryapp.LogContextRequest) (queryapp.LogContextResponse, error)

	lastSearch  queryapp.SearchLogsRequest
	lastContext queryapp.LogContextRequest
	lastID      kernel.RecordID
	searchCalls int
}

func (f *fakeLogs) Search(ctx context.Context, req queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
	f.searchCalls++
	f.lastSearch = req
	if f.searchFn == nil {
		return queryapp.SearchLogsResponse{}, nil
	}
	return f.searchFn(ctx, req)
}

func (f *fakeLogs) GetByID(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (queryapp.LogRecordDTO, error) {
	f.lastID = id
	if f.getByIDFn == nil {
		return queryapp.LogRecordDTO{ID: id.String(), Service: service, TsUS: tsUS}, nil
	}
	return f.getByIDFn(ctx, id, service, tsUS)
}

func (f *fakeLogs) Context(ctx context.Context, req queryapp.LogContextRequest) (queryapp.LogContextResponse, error) {
	f.lastContext = req
	if f.contextFn == nil {
		return queryapp.LogContextResponse{AnchorID: req.ID.String(), Items: []queryapp.LogRecordDTO{}}, nil
	}
	return f.contextFn(ctx, req)
}

// fakeTraces is a configurable TracesAPI.
type fakeTraces struct {
	listFn   func(context.Context, queryapp.ListTracesRequest) (queryapp.TraceListResponse, error)
	detailFn func(context.Context, kernel.TraceID, kernel.TimeRange) (queryapp.TraceDetailResponse, error)

	lastList queryapp.ListTracesRequest
}

func (f *fakeTraces) List(ctx context.Context, req queryapp.ListTracesRequest) (queryapp.TraceListResponse, error) {
	f.lastList = req
	if f.listFn == nil {
		return queryapp.TraceListResponse{Warnings: []queryapp.WarningCode{}}, nil
	}
	return f.listFn(ctx, req)
}

func (f *fakeTraces) Detail(ctx context.Context, traceID kernel.TraceID, rng kernel.TimeRange) (queryapp.TraceDetailResponse, error) {
	if f.detailFn == nil {
		return queryapp.TraceDetailResponse{TraceID: string(traceID), Services: []string{}, Spans: []queryapp.SpanDTO{}}, nil
	}
	return f.detailFn(ctx, traceID, rng)
}

// fakeCatalog is a configurable CatalogAPI.
type fakeCatalog struct {
	listServicesFn  func(context.Context, kernel.TimeRange, *int64) (queryapp.ServiceListResponse, error)
	listInstancesFn func(context.Context, string) (queryapp.InstanceListResponse, error)
	statsFn         func(context.Context, kernel.TimeRange, string, string) (queryapp.StatsOverviewResponse, error)
}

func (f *fakeCatalog) ListServices(ctx context.Context, rng kernel.TimeRange, appID *int64) (queryapp.ServiceListResponse, error) {
	if f.listServicesFn == nil {
		return queryapp.ServiceListResponse{Items: []queryapp.ServiceSummaryDTO{}, Warnings: []queryapp.WarningCode{}}, nil
	}
	return f.listServicesFn(ctx, rng, appID)
}

func (f *fakeCatalog) ListInstances(ctx context.Context, name string) (queryapp.InstanceListResponse, error) {
	if f.listInstancesFn == nil {
		return queryapp.InstanceListResponse{Service: name, Items: []queryapp.InstanceSummaryDTO{}}, nil
	}
	return f.listInstancesFn(ctx, name)
}

func (f *fakeCatalog) StatsOverview(ctx context.Context, rng kernel.TimeRange, service, step string) (queryapp.StatsOverviewResponse, error) {
	if f.statsFn == nil {
		return queryapp.StatsOverviewResponse{Step: step, Series: []queryapp.StatsPointDTO{}, Warnings: []queryapp.WarningCode{}}, nil
	}
	return f.statsFn(ctx, rng, service, step)
}

// testDeps bundles the fakes of one handler.
type testDeps struct {
	logs    *fakeLogs
	traces  *fakeTraces
	catalog *fakeCatalog
}

// newTestHandler builds a handler over fakes; configure mutates the Config.
func newTestHandler(t *testing.T, configure func(*Config)) (*Handler, *testDeps) {
	t.Helper()
	deps := &testDeps{logs: &fakeLogs{}, traces: &fakeTraces{}, catalog: &fakeCatalog{}}
	cfg := Config{
		Tokens:          []Token{{Name: "tok", Token: testToken, Apps: []string{"*"}}},
		MaxLimit:        1000,
		RateLimitPerMin: 0,
		Clock:           kernel.NewFakeClock(fixedNow),
		Logger:          slog.New(slog.DiscardHandler),
	}
	if configure != nil {
		configure(&cfg)
	}
	h, err := New(cfg, Deps{Logs: deps.logs, Traces: deps.traces, Catalog: deps.catalog})
	require.NoError(t, err)
	return h, deps
}

// serve runs one HTTP request through the MCP handler.
func serve(h *Handler, r *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

// post sends one raw JSON-RPC payload with the given token ("" = no header).
func post(t *testing.T, h *Handler, token, payload string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, Path, bytes.NewReader([]byte(payload)))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return serve(h, req)
}

// rpcBody builds one JSON-RPC request body.
func rpcBody(id any, method string, params any) string {
	req := map[string]any{"jsonrpc": "2.0", "method": method}
	if id != nil {
		req["id"] = id
	}
	if params != nil {
		req["params"] = params
	}
	data, err := json.Marshal(req)
	if err != nil {
		panic(err)
	}
	return string(data)
}

// decodeResponse decodes one JSON-RPC response.
func decodeResponse(t *testing.T, rec *httptest.ResponseRecorder) rpcResponse {
	t.Helper()
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	var resp rpcResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	return resp
}

// decodeBatch decodes a JSON-RPC batch response.
func decodeBatch(t *testing.T, rec *httptest.ResponseRecorder) []rpcResponse {
	t.Helper()
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	var out []rpcResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
	return out
}

// decodeToolResult decodes the tools/call result of resp.
func decodeToolResult(t *testing.T, resp rpcResponse) callResult {
	t.Helper()
	require.Nil(t, resp.Error, "unexpected protocol error: %+v", resp.Error)
	var out callResult
	require.NoError(t, json.Unmarshal(resp.Result, &out))
	require.Len(t, out.Content, 1)
	require.Equal(t, "text", out.Content[0].Type)
	return out
}

// callTool runs one tools/call and returns the decoded result.
func callTool(t *testing.T, h *Handler, name string, args map[string]any) callResult {
	t.Helper()
	rec := post(t, h, testToken, rpcBody(1, "tools/call", map[string]any{"name": name, "arguments": args}))
	return decodeToolResult(t, decodeResponse(t, rec))
}

// decodeToolJSON decodes the structured content of a tool result.
func decodeToolJSON(t *testing.T, res callResult, v any) {
	t.Helper()
	require.NotEmpty(t, res.StructuredContent)
	require.Equal(t, string(res.StructuredContent), res.Content[0].Text, "content text and structuredContent must match")
	require.NoError(t, json.Unmarshal(res.StructuredContent, v))
}

// errorEnvelope is the decoded page error body.
type errorEnvelope struct {
	Error struct {
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Details map[string]any `json:"details"`
	} `json:"error"`
}

// decodeToolError decodes the error envelope of an isError tool result.
func decodeToolError(t *testing.T, res callResult) errorEnvelope {
	t.Helper()
	require.True(t, res.IsError)
	var env errorEnvelope
	decodeToolJSON(t, res, &env)
	require.NotEmpty(t, env.Error.Code)
	require.NotEmpty(t, env.Error.Message)
	return env
}

// ---- protocol -----------------------------------------------------------

func TestInitializeNegotiatesVersion(t *testing.T) {
	h, _ := newTestHandler(t, nil)
	for _, tc := range []struct{ asked, want string }{
		{ProtocolVersion20250618, ProtocolVersion20250618},
		{ProtocolVersion20250326, ProtocolVersion20250326},
		{"1999-01-01", LatestProtocolVersion},
		{"", LatestProtocolVersion},
	} {
		resp := decodeResponse(t, post(t, h, testToken, rpcBody(1, "initialize", map[string]any{
			"protocolVersion": tc.asked,
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]any{"name": "test", "version": "1"},
		})))
		require.Nil(t, resp.Error)
		var result initializeResult
		require.NoError(t, json.Unmarshal(resp.Result, &result))
		require.Equal(t, tc.want, result.ProtocolVersion)
		require.Contains(t, result.Capabilities, "tools")
		require.Equal(t, ServerName, result.ServerInfo.Name)
		require.Contains(t, result.Instructions, "get_server_time")
	}
}

func TestToolsList(t *testing.T) {
	h, _ := newTestHandler(t, nil)
	resp := decodeResponse(t, post(t, h, testToken, rpcBody(1, "tools/list", map[string]any{})))
	require.Nil(t, resp.Error)
	var body struct {
		Tools []toolDefinition `json:"tools"`
	}
	require.NoError(t, json.Unmarshal(resp.Result, &body))
	require.Len(t, body.Tools, 9)

	want := map[string][]string{
		"search_logs":            {"from", "to"},
		"get_log":                {"id"},
		"get_log_context":        {"id"},
		"search_traces":          {"from", "to"},
		"get_trace":              {"trace_id", "from", "to"},
		"list_services":          {"from", "to"},
		"list_service_instances": {"name"},
		"stats_overview":         {"from", "to"},
		"get_server_time":        nil,
	}
	for _, tool := range body.Tools {
		require.NotEmpty(t, tool.Description, tool.Name)
		require.Equal(t, true, tool.Annotations["readOnlyHint"], tool.Name)
		require.Equal(t, false, tool.Annotations["openWorldHint"], tool.Name)
		require.Equal(t, "object", tool.InputSchema["type"], tool.Name)
		props, ok := tool.InputSchema["properties"].(map[string]any)
		require.True(t, ok, tool.Name)
		required, _ := tool.InputSchema["required"].([]any)
		require.Equal(t, len(want[tool.Name]), len(required), "required of %s", tool.Name)
		for i, name := range want[tool.Name] {
			require.Equal(t, name, required[i], "required[%d] of %s", i, tool.Name)
			require.Contains(t, props, name, tool.Name)
		}
	}

	// search_logs documents q, level and the window/recent_gap semantics.
	search := findTool(t, body.Tools, "search_logs")
	require.Contains(t, search.Description, "recent_gap")
	props := search.InputSchema["properties"].(map[string]any)
	require.Contains(t, props, "q")
	require.Contains(t, props["q"].(map[string]any)["description"], "contains:")
	level := props["level_min"].(map[string]any)
	require.Equal(t, []any{"DEBUG", "INFO", "WARN", "ERROR", "FATAL"}, level["enum"])
}

// findTool returns the named tool definition.
func findTool(t *testing.T, tools []toolDefinition, name string) toolDefinition {
	t.Helper()
	for _, tool := range tools {
		if tool.Name == name {
			return tool
		}
	}
	t.Fatalf("tool %s not listed", name)
	return toolDefinition{}
}

func TestProtocolErrors(t *testing.T) {
	h, _ := newTestHandler(t, nil)

	t.Run("invalid JSON", func(t *testing.T) {
		resp := decodeResponse(t, post(t, h, testToken, `{"jsonrpc":`))
		require.NotNil(t, resp.Error)
		require.Equal(t, codeParseError, resp.Error.Code)
	})

	t.Run("not a 2.0 request", func(t *testing.T) {
		resp := decodeResponse(t, post(t, h, testToken, `{"jsonrpc":"1.0","id":1,"method":"ping"}`))
		require.Equal(t, codeInvalidRequest, resp.Error.Code)
	})

	t.Run("valid JSON with wrong field types is invalid request", func(t *testing.T) {
		resp := decodeResponse(t, post(t, h, testToken, `{"jsonrpc":2,"id":1,"method":"ping"}`))
		require.Equal(t, codeInvalidRequest, resp.Error.Code)
		resp = decodeResponse(t, post(t, h, testToken, `{"jsonrpc":"2.0","id":1,"method":123}`))
		require.Equal(t, codeInvalidRequest, resp.Error.Code)
	})

	t.Run("unknown method", func(t *testing.T) {
		resp := decodeResponse(t, post(t, h, testToken, rpcBody(1, "resources/list", nil)))
		require.Equal(t, codeMethodNotFound, resp.Error.Code)
	})

	t.Run("unknown tool", func(t *testing.T) {
		resp := decodeResponse(t, post(t, h, testToken, rpcBody(1, "tools/call", map[string]any{
			"name": "drop_database", "arguments": map[string]any{},
		})))
		require.Equal(t, codeInvalidParams, resp.Error.Code)
		require.Contains(t, resp.Error.Message, "unknown tool")
	})

	t.Run("unknown argument", func(t *testing.T) {
		res := callTool(t, h, "get_server_time", map[string]any{"token": "x"})
		env := decodeToolError(t, res)
		require.Equal(t, "INVALID_PARAM", env.Error.Code)
	})

	t.Run("notification has no response", func(t *testing.T) {
		rec := post(t, h, testToken, rpcBody(nil, "notifications/initialized", nil))
		require.Equal(t, http.StatusAccepted, rec.Code)
		require.Empty(t, rec.Body.String())
	})

	t.Run("ping", func(t *testing.T) {
		resp := decodeResponse(t, post(t, h, testToken, rpcBody(7, "ping", nil)))
		require.Nil(t, resp.Error)
		require.JSONEq(t, `{}`, string(resp.Result))
	})
}

func TestBatch(t *testing.T) {
	h, _ := newTestHandler(t, nil)
	one := rpcBody(1, "ping", nil)
	two := rpcBody(2, "tools/list", map[string]any{})
	note := rpcBody(nil, "notifications/initialized", nil)
	resps := decodeBatch(t, post(t, h, testToken, "["+one+","+two+","+note+"]"))
	require.Len(t, resps, 2, "notifications are omitted from a batch response")
	require.Equal(t, json.RawMessage("1"), resps[0].ID)
	require.Equal(t, json.RawMessage("2"), resps[1].ID)

	// A batch of notifications only answers 202.
	rec := post(t, h, testToken, "["+note+"]")
	require.Equal(t, http.StatusAccepted, rec.Code)

	// An empty batch is invalid.
	resp := decodeResponse(t, post(t, h, testToken, `[]`))
	require.Equal(t, codeInvalidRequest, resp.Error.Code)
}

func TestMethodNotAllowed(t *testing.T) {
	h, _ := newTestHandler(t, nil)
	req := httptest.NewRequest(http.MethodGet, Path, nil)
	req.Header.Set("Authorization", "Bearer "+testToken)
	rec := serve(h, req)
	require.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	require.Equal(t, http.MethodPost, rec.Header().Get("Allow"))
}

func TestOriginCheck(t *testing.T) {
	h, _ := newTestHandler(t, nil)
	body := rpcBody(1, "ping", nil)

	req := httptest.NewRequest(http.MethodPost, "http://logs.example/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Origin", "https://evil.example")
	req.Header.Set("Authorization", "Bearer "+testToken)
	rec := serve(h, req)
	require.Equal(t, http.StatusForbidden, rec.Code)

	req = httptest.NewRequest(http.MethodPost, "http://logs.example/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Origin", "http://logs.example")
	req.Header.Set("Authorization", "Bearer "+testToken)
	require.Equal(t, http.StatusOK, serve(h, req).Code)

	// The allow-list is honoured.
	h, _ = newTestHandler(t, func(c *Config) { c.AllowedOrigins = []string{"https://ui.example"} })
	req = httptest.NewRequest(http.MethodPost, "http://logs.example/mcp", bytes.NewReader([]byte(body)))
	req.Header.Set("Origin", "https://ui.example")
	req.Header.Set("Authorization", "Bearer "+testToken)
	require.Equal(t, http.StatusOK, serve(h, req).Code)
}

func TestAuthentication(t *testing.T) {
	h, _ := newTestHandler(t, nil)
	body := rpcBody(1, "ping", nil)

	rec := post(t, h, "", body)
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	require.Contains(t, rec.Header().Get("WWW-Authenticate"), "Bearer")
	var env errorEnvelope
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
	require.Equal(t, "UNAUTHORIZED", env.Error.Code)

	require.Equal(t, http.StatusUnauthorized, post(t, h, "wrong-token-0123456789", body).Code)
	require.Equal(t, http.StatusOK, post(t, h, testToken, body).Code)
}

func TestAuthDisabledIsUnrestricted(t *testing.T) {
	h, _ := newTestHandler(t, func(c *Config) {
		c.Tokens = nil
		c.AuthDisabled = true
	})
	require.Equal(t, http.StatusOK, post(t, h, "", rpcBody(1, "ping", nil)).Code)
}

func TestRateLimit(t *testing.T) {
	h, _ := newTestHandler(t, func(c *Config) { c.RateLimitPerMin = 1 })
	args := map[string]any{}
	first := callTool(t, h, "get_server_time", args)
	require.False(t, first.IsError)
	second := callTool(t, h, "get_server_time", args)
	env := decodeToolError(t, second)
	require.Equal(t, "RATE_LIMITED", env.Error.Code)
	require.Contains(t, env.Error.Details, "retry_after_seconds")
}

func TestToolsListSchemasAllowScalarAppID(t *testing.T) {
	h, _ := newTestHandler(t, nil)
	resp := decodeResponse(t, post(t, h, testToken, rpcBody(1, "tools/list", map[string]any{})))
	require.Nil(t, resp.Error)
	var body struct {
		Tools []toolDefinition `json:"tools"`
	}
	require.NoError(t, json.Unmarshal(resp.Result, &body))
	for _, name := range []string{"search_logs", "search_traces", "list_services"} {
		tool := findTool(t, body.Tools, name)
		props := tool.InputSchema["properties"].(map[string]any)
		appID := props["app_id"].(map[string]any)
		types, ok := appID["type"].([]any)
		require.True(t, ok, "%s app_id type must be a type array", name)
		require.Contains(t, types, "string")
		require.Contains(t, types, "integer")
	}
}

func TestBatchLimits(t *testing.T) {
	h, _ := newTestHandler(t, nil)

	// More than maxBatchItems members -> -32600 Invalid Request.
	members := make([]string, maxBatchItems+1)
	for i := range members {
		members[i] = rpcBody(i+1, "ping", nil)
	}
	resp := decodeResponse(t, post(t, h, testToken, "["+strings.Join(members, ",")+"]"))
	require.NotNil(t, resp.Error)
	require.Equal(t, codeInvalidRequest, resp.Error.Code)
	require.Contains(t, resp.Error.Message, "batch has")

	// Total response bytes are capped: 20 large get_log results exceed the cap.
	h2, deps := newTestHandler(t, nil)
	deps.logs.getByIDFn = func(_ context.Context, id kernel.RecordID, service string, tsUS int64) (queryapp.LogRecordDTO, error) {
		return queryapp.LogRecordDTO{
			ID: id.String(), Service: service, TsUS: tsUS,
			Msg: strings.Repeat("x", 65000),
		}, nil
	}
	members = members[:maxBatchItems]
	for i := range members {
		members[i] = rpcBody(i+1, "tools/call", map[string]any{
			"name": "get_log", "arguments": map[string]any{"id": "100"},
		})
	}
	rec := post(t, h2, testToken, "["+strings.Join(members, ",")+"]")
	require.Equal(t, http.StatusOK, rec.Code)
	var respErr rpcResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &respErr))
	require.NotNil(t, respErr.Error)
	require.Equal(t, codeInternalError, respErr.Error.Code)
	require.Contains(t, respErr.Error.Message, "batch response exceeds")
}

func TestRateLimitAppliesToEveryMethod(t *testing.T) {
	for _, method := range []string{"initialize", "tools/list", "ping"} {
		t.Run(method, func(t *testing.T) {
			h, _ := newTestHandler(t, func(c *Config) { c.RateLimitPerMin = 1 })
			var params any
			if method == "initialize" {
				params = map[string]any{"protocolVersion": LatestProtocolVersion}
			}
			require.Equal(t, http.StatusOK, post(t, h, testToken, rpcBody(1, method, params)).Code)
			resp := decodeResponse(t, post(t, h, testToken, rpcBody(2, method, params)))
			require.NotNil(t, resp.Error)
			require.Equal(t, codeRateLimited, resp.Error.Code)
		})
	}
}

func TestDefaultLimitValidation(t *testing.T) {
	deps := Deps{Logs: &fakeLogs{}, Traces: &fakeTraces{}, Catalog: &fakeCatalog{}}
	base := Config{
		Tokens:   []Token{{Name: "tok", Token: testToken, Apps: []string{"*"}}},
		MaxLimit: 10,
		Clock:    kernel.NewFakeClock(fixedNow),
		Logger:   slog.New(slog.DiscardHandler),
	}
	cfg := base
	cfg.DefaultLimit = 50
	_, err := New(cfg, deps)
	require.Error(t, err)
	require.Contains(t, err.Error(), "DefaultLimit must be in [1,10]")

	cfg = base
	cfg.DefaultLimit = 10
	_, err = New(cfg, deps)
	require.NoError(t, err)
}
