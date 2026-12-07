package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	appscope "github.com/wyeye/goLogs/server/internal/query/application/scope"
	queryhttp "github.com/wyeye/goLogs/server/internal/query/interfaces/http"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Tokens of the two-app fixture (docs/mcp.md §4): one restricted to app-a, one
// unrestricted.
const (
	scopedToken = "mcp-app-a-token-0123456789"
	allToken    = "mcp-all-token-0123456789"
)

// appResolver resolves an application name to its services (the shape of the
// infrastructure/scope adapter without the repositories).
type appResolver struct {
	byApp map[string][]string
}

func (r appResolver) AllowedServices(_ context.Context, p appscope.Principal) (map[string]struct{}, bool, error) {
	if p.All() {
		return nil, true, nil
	}
	allowed := make(map[string]struct{})
	for _, app := range p.Apps {
		for _, name := range r.byApp[app] {
			allowed[name] = struct{}{}
		}
	}
	for _, name := range p.Services {
		allowed[name] = struct{}{}
	}
	return allowed, false, nil
}

// spanRepo is an in-memory tracingdomain.HotSpanRepository plus
// TraceSummarizer over a fixed span list.
type spanRepo struct {
	spans []tracingdomain.Span
}

var (
	_ tracingdomain.HotSpanRepository = (*spanRepo)(nil)
	_ tracingdomain.TraceSummarizer   = (*spanRepo)(nil)
)

func (r *spanRepo) InsertBatch(context.Context, []tracingdomain.Span) error { return nil }

func (r *spanRepo) ByTrace(_ context.Context, traceID kernel.TraceID, rng kernel.TimeRange) ([]tracingdomain.Span, error) {
	var out []tracingdomain.Span
	for _, s := range r.spans {
		if s.TraceID == traceID && rng.Contains(s.StartUS) {
			out = append(out, s)
		}
	}
	tracingdomain.SortSpans(out)
	return out, nil
}

func (r *spanRepo) ListRoots(_ context.Context, q tracingdomain.SpanQuery) (tracingdomain.RootPage, error) {
	var roots []tracingdomain.Span
	for _, s := range r.spans {
		if !s.IsRoot() || !q.Range.Contains(s.StartUS) {
			continue
		}
		if q.Service != "" && s.Service != q.Service {
			continue
		}
		if len(q.InvolvedServices) > 0 && !r.involved(s.TraceID, q.InvolvedServices, q.Range) {
			continue
		}
		if q.Status != nil && s.Status != *q.Status {
			continue
		}
		if s.DurationUS < q.MinDurationUS {
			continue
		}
		if q.After != nil && !spanAfter(q.Sort, &s, q.After) {
			continue
		}
		roots = append(roots, s)
	}
	sort.Slice(roots, func(i, j int) bool {
		if q.Sort == tracingdomain.SortDurationDesc {
			return roots[i].DurationUS > roots[j].DurationUS
		}
		return roots[i].StartUS > roots[j].StartUS
	})
	limit := q.Limit
	if limit == 0 {
		limit = tracingdomain.DefaultSpanLimit
	}
	page := tracingdomain.RootPage{Items: roots}
	if len(roots) > limit {
		page.Items, page.HasMore = roots[:limit], true
	}
	return page, nil
}

func (r *spanRepo) involved(traceID kernel.TraceID, services []string, rng kernel.TimeRange) bool {
	for _, s := range r.spans {
		if s.TraceID != traceID || !rng.Contains(s.StartUS) {
			continue
		}
		for _, name := range services {
			if s.Service == name {
				return true
			}
		}
	}
	return false
}

func (r *spanRepo) SummarizeTraces(_ context.Context, ids []kernel.TraceID, rng kernel.TimeRange) (map[kernel.TraceID]tracingdomain.TraceSpanAggregate, error) {
	want := make(map[kernel.TraceID]struct{}, len(ids))
	for _, id := range ids {
		want[id] = struct{}{}
	}
	out := make(map[kernel.TraceID]tracingdomain.TraceSpanAggregate, len(ids))
	sets := make(map[kernel.TraceID]map[string]struct{}, len(ids))
	for _, s := range r.spans {
		if _, ok := want[s.TraceID]; !ok || !rng.Contains(s.StartUS) {
			continue
		}
		agg := out[s.TraceID]
		agg.SpanCount++
		if s.Status == tracingdomain.StatusError {
			agg.ErrorCount++
		}
		out[s.TraceID] = agg
		set := sets[s.TraceID]
		if set == nil {
			set = make(map[string]struct{}, 2)
			sets[s.TraceID] = set
		}
		set[s.Service] = struct{}{}
	}
	for id, set := range sets {
		agg := out[id]
		agg.Services = make([]string, 0, len(set))
		for name := range set {
			agg.Services = append(agg.Services, name)
		}
		sort.Strings(agg.Services)
		out[id] = agg
	}
	return out, nil
}

func spanAfter(s tracingdomain.SpanSort, s2 *tracingdomain.Span, pos *tracingdomain.SpanPosition) bool {
	if s == tracingdomain.SortDurationDesc {
		return s2.DurationUS < pos.DurationUS ||
			(s2.DurationUS == pos.DurationUS && s2.TraceID < pos.TraceID)
	}
	return s2.StartUS < pos.StartUS || (s2.StartUS == pos.StartUS && s2.TraceID < pos.TraceID)
}

// traceIDs of the fixture traces.
var (
	traceA = kernel.TraceID("11111111111111111111111111111111") // root gateway-a, downstream svc-b
	traceB = kernel.TraceID("22222222222222222222222222222222") // root svc-b, downstream gateway-a
)

// twoAppSpans builds the dual-app fixture: one trace whose root belongs to
// app-a's gateway-a and passes through app-b's svc-b, and the mirrored trace.
func twoAppSpans() []tracingdomain.Span {
	base := rngFromUS() + 1_000_000
	return []tracingdomain.Span{
		// trace A: root gateway-a, one ERROR span of svc-b, one OK span of gateway-a.
		{TraceID: traceA, SpanID: "00000000000000a1", Service: "gateway-a", Name: "GET /checkout",
			Kind: tracingdomain.KindServer, StartUS: base, DurationUS: 1000, Status: tracingdomain.StatusOK},
		{TraceID: traceA, SpanID: "00000000000000a2", ParentSpanID: "00000000000000a1", Service: "svc-b",
			Name: "charge", Kind: tracingdomain.KindClient, StartUS: base + 100, DurationUS: 400, Status: tracingdomain.StatusError},
		{TraceID: traceA, SpanID: "00000000000000a3", ParentSpanID: "00000000000000a1", Service: "gateway-a",
			Name: "render", Kind: tracingdomain.KindInternal, StartUS: base + 200, DurationUS: 100, Status: tracingdomain.StatusOK},
		// trace B: the mirrored cross-app trace.
		{TraceID: traceB, SpanID: "00000000000000b1", Service: "svc-b", Name: "POST /pay",
			Kind: tracingdomain.KindServer, StartUS: base + 5000, DurationUS: 800, Status: tracingdomain.StatusOK},
		{TraceID: traceB, SpanID: "00000000000000b2", ParentSpanID: "00000000000000b1", Service: "gateway-a",
			Name: "proxy", Kind: tracingdomain.KindClient, StartUS: base + 5100, DurationUS: 300, Status: tracingdomain.StatusOK},
	}
}

// scopedTraces builds the real trace use case decorated with the two-app scope.
func scopedTraces(t *testing.T) *appscope.Traces {
	t.Helper()
	traces := newTraceService(t)
	resolver := appResolver{byApp: map[string][]string{
		"app-a": {"gateway-a"},
		"app-b": {"svc-b"},
	}}
	return appscope.NewTraces(traces, resolver, slog.New(slog.DiscardHandler))
}

// newTraceService returns the undecorated trace use case of the fixture.
func newTraceService(t *testing.T) *queryapp.TraceService {
	t.Helper()
	svc, err := queryapp.NewTraceService(queryapp.Config{
		HotSpans:     &spanRepo{spans: twoAppSpans()},
		CursorSecret: []byte("scope-test-cursor-secret"),
		Clock:        kernel.NewFakeClock(fixedNow),
		Logger:       slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	return svc
}

// scopedHandlers builds the MCP handler and the page handler over the same
// decorated trace instance.
func scopedHandlers(t *testing.T) (*Handler, *queryhttp.Handler) {
	t.Helper()
	traces := scopedTraces(t)
	page, err := queryhttp.New(queryhttp.Config{
		Clock:  kernel.NewFakeClock(fixedNow),
		Logger: slog.New(slog.DiscardHandler),
	}, queryhttp.Deps{Logs: &fakeLogs{}, Traces: traces, Catalog: &fakeCatalog{}})
	require.NoError(t, err)
	h, err := New(Config{
		Tokens: []Token{
			{Name: "app-a", Token: scopedToken, Apps: []string{"app-a"}},
			{Name: "all", Token: allToken, Apps: []string{"*"}},
		},
		Clock:  kernel.NewFakeClock(fixedNow),
		Logger: slog.New(slog.DiscardHandler),
	}, Deps{Logs: &fakeLogs{}, Traces: traces, Catalog: &fakeCatalog{}})
	require.NoError(t, err)
	return h, page
}

// callToolAs runs one tools/call with token and returns the decoded result.
func callToolAs(t *testing.T, h *Handler, token, name string, args map[string]any) callResult {
	t.Helper()
	rec := post(t, h, token, rpcBody(1, "tools/call", map[string]any{"name": name, "arguments": args}))
	return decodeToolResult(t, decodeResponse(t, rec))
}

// pageBody runs one page request and returns the raw response body without the
// trailing newline of the JSON encoder.
func pageBody(t *testing.T, h *queryhttp.Handler, target string) []byte {
	t.Helper()
	mux := http.NewServeMux()
	h.Routes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	return bytes.TrimSuffix(rec.Body.Bytes(), []byte("\n"))
}

// traceListBody is the raw JSON of one search_traces result.
func traceListBody(t *testing.T, res callResult) []byte {
	t.Helper()
	require.False(t, res.IsError, "unexpected tool error: %s", res.Content[0].Text)
	return []byte(res.Content[0].Text)
}

func TestSearchTracesScopeListRedacts(t *testing.T) {
	h, _ := scopedHandlers(t)
	from, to := fromRFC(), toRFC()

	res := callToolAs(t, h, scopedToken, "search_traces", map[string]any{"from": from, "to": to})
	var list struct {
		Items []map[string]json.RawMessage `json:"items"`
	}
	decodeToolJSON(t, res, &list)
	require.Len(t, list.Items, 1, "only the trace whose root span is in app-a is listed")
	item := list.Items[0]

	var root string
	require.NoError(t, json.Unmarshal(item["root_service"], &root))
	require.Equal(t, "gateway-a", root)
	var services []string
	require.NoError(t, json.Unmarshal(item["services"], &services))
	require.Equal(t, []string{"gateway-a"}, services, "docs/mcp.md §4: services is cut to the scope")
	_, hasSpanCount := item["span_count"]
	_, hasErrorCount := item["error_count"]
	require.False(t, hasSpanCount, "span_count covers an out-of-scope span, so it is omitted")
	require.False(t, hasErrorCount, "error_count covers an out-of-scope span, so it is omitted")
	require.NotContains(t, string(traceListBody(t, res)), "svc-b", "no out-of-scope service name leaks")
	require.NotContains(t, string(traceListBody(t, res)), string(traceB), "the mirrored trace is not listed")

	// The scope also applies when the caller pins the involved service: a trace
	// passing through app-a but rooted in svc-b stays out.
	res = callToolAs(t, h, scopedToken, "search_traces", map[string]any{
		"from": from, "to": to, "involved_service": []string{"gateway-a"},
	})
	decodeToolJSON(t, res, &list)
	require.Len(t, list.Items, 1)
	require.NoError(t, json.Unmarshal(list.Items[0]["root_service"], &root))
	require.Equal(t, "gateway-a", root)

	// An explicit out-of-scope service is rejected before the query runs.
	res = callToolAs(t, h, scopedToken, "search_traces", map[string]any{"from": from, "to": to, "service": []string{"svc-b"}})
	env := decodeToolError(t, res)
	require.Equal(t, "FORBIDDEN_SERVICE", env.Error.Code)
	require.Equal(t, []any{"gateway-a"}, env.Error.Details["services"])

	// get_trace of the mirrored trace still answers, redacted (docs/mcp.md §7).
	res = callToolAs(t, h, scopedToken, "get_trace", map[string]any{
		"trace_id": string(traceB), "from": from, "to": to,
	})
	var detail struct {
		Services []string `json:"services"`
		Spans    []struct {
			Service string `json:"service"`
		} `json:"spans"`
		RedactedSpans int `json:"redacted_spans"`
	}
	decodeToolJSON(t, res, &detail)
	require.Equal(t, []string{"gateway-a"}, detail.Services)
	require.Len(t, detail.Spans, 1)
	require.Equal(t, 1, detail.RedactedSpans)
	require.NotContains(t, res.Content[0].Text, "svc-b")
}

func TestSearchTracesAllTokenMatchesPage(t *testing.T) {
	h, page := scopedHandlers(t)
	from, to := fromRFC(), toRFC()
	target := "/api/v1/traces?from=" + url.QueryEscape(from) + "&to=" + url.QueryEscape(to)

	// The unrestricted token and the page (no principal) both pass through the
	// decorator, and the undecorated use case is the reference: all three bodies
	// are identical apart from the wall-clock elapsed_ms metric.
	all := traceListBody(t, callToolAs(t, h, allToken, "search_traces", map[string]any{"from": from, "to": to}))
	plain, err := newTraceService(t).List(context.Background(), queryapp.ListTracesRequest{
		Range: kernel.MustTimeRange(rngFromUS(), rngToUS()),
	})
	require.NoError(t, err)
	plainBody, err := json.Marshal(plain)
	require.NoError(t, err)
	require.Equal(t, normalizeElapsed(plainBody), normalizeElapsed(all), "docs/mcp.md §4: apps [\"*\"] passes through unchanged")
	require.Equal(t, normalizeElapsed(pageBody(t, page, target)), normalizeElapsed(all), "the MCP all-token result equals the page result byte for byte")

	// Nothing was filtered on the all path: every trace and its full aggregate
	// are present, exactly like before the scope decorator.
	var list struct {
		Items []map[string]json.RawMessage `json:"items"`
	}
	require.NoError(t, json.Unmarshal(all, &list))
	require.Len(t, list.Items, 2)
	for _, item := range list.Items {
		require.Contains(t, item, "span_count")
		var services []string
		require.NoError(t, json.Unmarshal(item["services"], &services))
		require.Equal(t, []string{"gateway-a", "svc-b"}, services)
	}
}

// elapsedMS matches the wall-clock query duration, the only field that differs
// between two runs of the same query.
var elapsedMS = regexp.MustCompile(`"elapsed_ms":\d+`)

// normalizeElapsed zeroes elapsed_ms so two response bodies can be compared
// byte for byte.
func normalizeElapsed(body []byte) []byte {
	return elapsedMS.ReplaceAll(body, []byte(`"elapsed_ms":0`))
}

func TestSearchTracesCursorCannotCrossScopes(t *testing.T) {
	h, _ := scopedHandlers(t)
	from, to := fromRFC(), toRFC()

	// A one-row page of the all token carries a next_cursor signed for the
	// unfiltered query.
	res := callToolAs(t, h, allToken, "search_traces", map[string]any{"from": from, "to": to, "limit": 1})
	var page struct {
		NextCursor *string `json:"next_cursor"`
	}
	decodeToolJSON(t, res, &page)
	require.NotNil(t, page.NextCursor)

	// The scoped token injects its service filter, so the cursor does not match
	// and cannot be used to read past the scope.
	res = callToolAs(t, h, scopedToken, "search_traces", map[string]any{
		"from": from, "to": to, "limit": 1, "cursor": *page.NextCursor,
	})
	env := decodeToolError(t, res)
	require.Equal(t, "INVALID_CURSOR", env.Error.Code)
}
