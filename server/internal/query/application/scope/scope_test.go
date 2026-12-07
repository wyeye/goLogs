package scope

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// ---- fakes --------------------------------------------------------------

// fakeResolver returns a fixed scope.
type fakeResolver struct {
	allowed map[string]struct{}
	all     bool
	err     error
	calls   int
}

func (f *fakeResolver) AllowedServices(context.Context, Principal) (map[string]struct{}, bool, error) {
	f.calls++
	return f.allowed, f.all, f.err
}

// fakeLogs records the last request.
type fakeLogs struct {
	searchResp  queryapp.SearchLogsResponse
	searchErr   error
	lastSearch  queryapp.SearchLogsRequest
	searchCalls int
	rec         queryapp.LogRecordDTO
	recErr      error
	contextResp queryapp.LogContextResponse
	contextErr  error
}

func (f *fakeLogs) Search(_ context.Context, req queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
	f.searchCalls++
	f.lastSearch = req
	return f.searchResp, f.searchErr
}

func (f *fakeLogs) GetByID(context.Context, kernel.RecordID, string, int64) (queryapp.LogRecordDTO, error) {
	return f.rec, f.recErr
}

func (f *fakeLogs) Context(context.Context, queryapp.LogContextRequest) (queryapp.LogContextResponse, error) {
	return f.contextResp, f.contextErr
}

// fakeTraces records the last request.
type fakeTraces struct {
	listResp   queryapp.TraceListResponse
	listErr    error
	lastList   queryapp.ListTracesRequest
	listCalls  int
	detailResp queryapp.TraceDetailResponse
	detailErr  error
}

func (f *fakeTraces) List(_ context.Context, req queryapp.ListTracesRequest) (queryapp.TraceListResponse, error) {
	f.listCalls++
	f.lastList = req
	return f.listResp, f.listErr
}

func (f *fakeTraces) Detail(context.Context, kernel.TraceID, kernel.TimeRange) (queryapp.TraceDetailResponse, error) {
	return f.detailResp, f.detailErr
}

// fakeCatalog records the last request.
type fakeCatalog struct {
	servicesResp queryapp.ServiceListResponse
	instances    queryapp.InstanceListResponse
	instancesErr error
	statsFn      func(ctx context.Context, rng kernel.TimeRange, service, step string) (queryapp.StatsOverviewResponse, error)
	lastServices kernel.TimeRange
	lastInstance string
}

func (f *fakeCatalog) ListServices(_ context.Context, rng kernel.TimeRange, _ *int64) (queryapp.ServiceListResponse, error) {
	f.lastServices = rng
	return f.servicesResp, nil
}

func (f *fakeCatalog) ListInstances(_ context.Context, name string) (queryapp.InstanceListResponse, error) {
	f.lastInstance = name
	return f.instances, f.instancesErr
}

func (f *fakeCatalog) StatsOverview(ctx context.Context, rng kernel.TimeRange, service, step string) (queryapp.StatsOverviewResponse, error) {
	if f.statsFn == nil {
		return queryapp.StatsOverviewResponse{}, errors.New("no stats stub")
	}
	return f.statsFn(ctx, rng, service, step)
}

// set builds a service set.
func set(names ...string) map[string]struct{} {
	out := make(map[string]struct{}, len(names))
	for _, n := range names {
		out[n] = struct{}{}
	}
	return out
}

// scopedCtx is a context carrying the MCP principal.
func scopedCtx() context.Context {
	return WithPrincipal(context.Background(), Principal{Name: "tok", Apps: []string{"app"}})
}

// rng is a fixed time window.
var rng = kernel.MustTimeRange(1_700_000_000_000_000, 1_700_000_360_000_000)

// ---- logs ---------------------------------------------------------------

func TestLogsSearchInjectsScope(t *testing.T) {
	base := &fakeLogs{searchResp: queryapp.SearchLogsResponse{}}
	d := NewLogs(base, &fakeResolver{allowed: set("svc-a", "svc-b")}, slog.New(slog.DiscardHandler))
	_, err := d.Search(scopedCtx(), queryapp.SearchLogsRequest{Range: rng})
	require.NoError(t, err)
	require.Equal(t, []string{"svc-a", "svc-b"}, base.lastSearch.Services)
}

func TestLogsSearchValidatesExplicitServices(t *testing.T) {
	base := &fakeLogs{}
	d := NewLogs(base, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))

	_, err := d.Search(scopedCtx(), queryapp.SearchLogsRequest{Range: rng, Services: []string{"svc-a"}})
	require.NoError(t, err)
	require.Equal(t, 1, base.searchCalls)

	_, err = d.Search(scopedCtx(), queryapp.SearchLogsRequest{Range: rng, Services: []string{"svc-a", "svc-z"}})
	var forbidden *ForbiddenServiceError
	require.ErrorAs(t, err, &forbidden)
	require.Equal(t, "svc-z", forbidden.Requested)
	require.Equal(t, []string{"svc-a"}, forbidden.Services)
	require.Equal(t, 1, base.searchCalls, "an out-of-scope service must not reach the use case")
}

func TestLogsSearchRequiresServiceAboveLimit(t *testing.T) {
	many := make([]string, 0, 11)
	for _, n := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"} {
		many = append(many, "svc-"+n)
	}
	base := &fakeLogs{}
	d := NewLogs(base, &fakeResolver{allowed: set(many...)}, slog.New(slog.DiscardHandler))
	_, err := d.Search(scopedCtx(), queryapp.SearchLogsRequest{Range: rng})
	var need *ServiceRequiredError
	require.ErrorAs(t, err, &need)
	require.Len(t, need.Services, 11)
	require.Zero(t, base.searchCalls)

	// An explicit service is accepted.
	_, err = d.Search(scopedCtx(), queryapp.SearchLogsRequest{Range: rng, Services: []string{"svc-a"}})
	require.NoError(t, err)
}

func TestLogsSearchEmptyScopeIsForbidden(t *testing.T) {
	d := NewLogs(&fakeLogs{}, &fakeResolver{allowed: set()}, slog.New(slog.DiscardHandler))
	_, err := d.Search(scopedCtx(), queryapp.SearchLogsRequest{Range: rng})
	var forbidden *ForbiddenServiceError
	require.ErrorAs(t, err, &forbidden)
	require.Empty(t, forbidden.Services)
}

func TestLogsPassThroughForUnrestrictedPrincipal(t *testing.T) {
	base := &fakeLogs{}
	d := NewLogs(base, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))

	// No principal (the Web UI) and an all=true token both pass through.
	_, err := d.Search(context.Background(), queryapp.SearchLogsRequest{Range: rng, Services: []string{"other"}})
	require.NoError(t, err)
	allCtx := WithPrincipal(context.Background(), Principal{Name: "root", Apps: []string{"*"}})
	_, err = d.Search(allCtx, queryapp.SearchLogsRequest{Range: rng, Services: []string{"other"}})
	require.NoError(t, err)
	require.Equal(t, []string{"other"}, base.lastSearch.Services)
}

func TestLogsGetByIDHidesOutOfScopeRecord(t *testing.T) {
	base := &fakeLogs{rec: queryapp.LogRecordDTO{ID: "42", Service: "svc-z"}}
	d := NewLogs(base, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))
	_, err := d.GetByID(scopedCtx(), 42, "svc-z", 0)
	require.ErrorIs(t, err, queryapp.ErrNotFound)

	base.rec.Service = "svc-a"
	rec, err := d.GetByID(scopedCtx(), 42, "svc-a", 0)
	require.NoError(t, err)
	require.Equal(t, "42", rec.ID)
}

func TestLogsContextAnchorAndTraceScope(t *testing.T) {
	base := &fakeLogs{contextResp: queryapp.LogContextResponse{
		AnchorID: "7",
		Scope:    queryapp.ScopeTrace,
		Items: []queryapp.LogRecordDTO{
			{ID: "6", Service: "svc-a"},
			{ID: "7", Service: "svc-a"},
			{ID: "8", Service: "svc-z"},
		},
	}}
	d := NewLogs(base, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))
	resp, err := d.Context(scopedCtx(), queryapp.LogContextRequest{ID: 7})
	require.NoError(t, err)
	require.Len(t, resp.Items, 2, "records of other services are dropped")
	require.Equal(t, "7", resp.AnchorID)

	// Anchor out of scope: NOT_FOUND, no items leak.
	out := &fakeLogs{contextResp: queryapp.LogContextResponse{
		AnchorID: "9",
		Items:    []queryapp.LogRecordDTO{{ID: "9", Service: "svc-z"}},
	}}
	d = NewLogs(out, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))
	_, err = d.Context(scopedCtx(), queryapp.LogContextRequest{ID: 9})
	require.ErrorIs(t, err, queryapp.ErrNotFound)
}

// ---- traces -------------------------------------------------------------

func TestTracesListScope(t *testing.T) {
	base := &fakeTraces{}
	d := NewTraces(base, &fakeResolver{allowed: set("svc-a", "svc-b")}, slog.New(slog.DiscardHandler))

	// Without a service filter the scope becomes the root-span filter, not an
	// involved_service filter: the root must be in scope.
	_, err := d.List(scopedCtx(), queryapp.ListTracesRequest{Range: rng})
	require.NoError(t, err)
	require.Equal(t, []string{"svc-a", "svc-b"}, base.lastList.Services)
	require.Empty(t, base.lastList.InvolvedServices)

	// An explicit involved_service is validated but never injected implicitly.
	_, err = d.List(scopedCtx(), queryapp.ListTracesRequest{Range: rng, InvolvedServices: []string{"svc-a"}})
	require.NoError(t, err)
	require.Equal(t, []string{"svc-a", "svc-b"}, base.lastList.Services, "the scope still filters the root span")
	require.Equal(t, []string{"svc-a"}, base.lastList.InvolvedServices)

	_, err = d.List(scopedCtx(), queryapp.ListTracesRequest{Range: rng, Services: []string{"svc-z"}})
	var forbidden *ForbiddenServiceError
	require.ErrorAs(t, err, &forbidden)

	_, err = d.List(scopedCtx(), queryapp.ListTracesRequest{Range: rng, InvolvedServices: []string{"svc-z"}})
	require.ErrorAs(t, err, &forbidden)

	_, err = d.List(scopedCtx(), queryapp.ListTracesRequest{Range: rng, Services: []string{"svc-a"}, InvolvedServices: []string{"svc-b"}})
	require.NoError(t, err)
	require.Equal(t, []string{"svc-a"}, base.lastList.Services)
	require.Equal(t, []string{"svc-b"}, base.lastList.InvolvedServices)
}

func TestTracesListRequiresServiceAboveLimit(t *testing.T) {
	many := make([]string, 0, 11)
	for _, n := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"} {
		many = append(many, "svc-"+n)
	}
	base := &fakeTraces{}
	d := NewTraces(base, &fakeResolver{allowed: set(many...)}, slog.New(slog.DiscardHandler))
	_, err := d.List(scopedCtx(), queryapp.ListTracesRequest{Range: rng})
	var need *ServiceRequiredError
	require.ErrorAs(t, err, &need)
	require.Len(t, need.Services, 11)
	require.Zero(t, base.listCalls)

	// An explicit in-scope service is accepted.
	_, err = d.List(scopedCtx(), queryapp.ListTracesRequest{Range: rng, Services: []string{"svc-a"}})
	require.NoError(t, err)
	require.Equal(t, 1, base.listCalls)
}

func TestTracesListEmptyScopeIsForbidden(t *testing.T) {
	d := NewTraces(&fakeTraces{}, &fakeResolver{allowed: set()}, slog.New(slog.DiscardHandler))
	_, err := d.List(scopedCtx(), queryapp.ListTracesRequest{Range: rng})
	var forbidden *ForbiddenServiceError
	require.ErrorAs(t, err, &forbidden)
	require.Empty(t, forbidden.Services)
}

// listItem builds one list item with the additive aggregates present.
func listItem(traceID, root string, services ...string) queryapp.TraceSummaryDTO {
	spanCount, errorCount := len(services), 1
	listed := append([]string(nil), services...)
	return queryapp.TraceSummaryDTO{
		TraceID: traceID, RootService: root, RootName: "GET /" + traceID, StartUS: 1, DurationUS: 2,
		Status: "OK", SpanCount: &spanCount, Services: &listed, ErrorCount: &errorCount,
	}
}

func TestTracesListRedactsItemAggregates(t *testing.T) {
	base := &fakeTraces{listResp: queryapp.TraceListResponse{
		Items: []queryapp.TraceSummaryDTO{
			// Pure in-scope trace: everything stays.
			listItem("a1", "svc-a", "svc-a"),
			// Root in scope, downstream span out of scope: services filtered and
			// both aggregates omitted (they count the out-of-scope span).
			listItem("a2", "svc-a", "svc-a", "svc-z"),
			// Defensive: a root outside the scope never reaches the response.
			listItem("z1", "svc-z", "svc-z"),
		},
	}}
	d := NewTraces(base, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))
	resp, err := d.List(scopedCtx(), queryapp.ListTracesRequest{Range: rng})
	require.NoError(t, err)
	require.Len(t, resp.Items, 2, "an out-of-scope root is dropped")

	keep := resp.Items[0]
	require.Equal(t, "a1", keep.TraceID)
	require.Equal(t, []string{"svc-a"}, *keep.Services)
	require.NotNil(t, keep.SpanCount, "an untouched aggregate stays")
	require.NotNil(t, keep.ErrorCount)

	redacted := resp.Items[1]
	require.Equal(t, "a2", redacted.TraceID)
	require.Equal(t, []string{"svc-a"}, *redacted.Services)
	require.Nil(t, redacted.SpanCount, "span_count covers the out-of-scope span, so it is omitted")
	require.Nil(t, redacted.ErrorCount)
	require.Equal(t, "svc-a", redacted.RootService)

	// Items without the additive aggregate stay bare (nothing to filter).
	bare := &fakeTraces{listResp: queryapp.TraceListResponse{
		Items: []queryapp.TraceSummaryDTO{{TraceID: "a3", RootService: "svc-a"}},
	}}
	d = NewTraces(bare, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))
	resp, err = d.List(scopedCtx(), queryapp.ListTracesRequest{Range: rng})
	require.NoError(t, err)
	require.Nil(t, resp.Items[0].Services)
	require.Nil(t, resp.Items[0].SpanCount)

	// The listed services are capped at MaxTraceListedServices, so a full list
	// may hide an out-of-scope service: the aggregates are unverifiable and are
	// omitted too.
	capped := make([]string, 0, queryapp.MaxTraceListedServices)
	for i := 0; i < queryapp.MaxTraceListedServices; i++ {
		capped = append(capped, fmt.Sprintf("svc-%02d", i))
	}
	cappedBroad := &fakeTraces{listResp: queryapp.TraceListResponse{
		Items: []queryapp.TraceSummaryDTO{listItem("a4", "svc-00", capped...)},
	}}
	d = NewTraces(cappedBroad, &fakeResolver{allowed: set(capped...)}, slog.New(slog.DiscardHandler))
	resp, err = d.List(scopedCtx(), queryapp.ListTracesRequest{Range: rng, Services: []string{"svc-00"}})
	require.NoError(t, err)
	require.Len(t, *resp.Items[0].Services, queryapp.MaxTraceListedServices)
	require.Nil(t, resp.Items[0].SpanCount)
	require.Nil(t, resp.Items[0].ErrorCount)
}

func TestTracesListPassThroughForUnrestrictedPrincipal(t *testing.T) {
	base := &fakeTraces{listResp: queryapp.TraceListResponse{Items: []queryapp.TraceSummaryDTO{
		{TraceID: "z1", RootService: "svc-z"},
	}}}
	d := NewTraces(base, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))

	// No principal (the Web UI) and an all=true token both pass through with
	// the response untouched.
	for _, ctx := range []context.Context{
		context.Background(),
		WithPrincipal(context.Background(), Principal{Name: "root", Apps: []string{"*"}}),
	} {
		resp, err := d.List(ctx, queryapp.ListTracesRequest{Range: rng, Services: []string{"svc-z"}})
		require.NoError(t, err)
		require.Equal(t, []string{"svc-z"}, base.lastList.Services)
		require.Equal(t, "z1", resp.Items[0].TraceID, "no root filter and no redaction")
	}
}

func TestTracesDetailRedacts(t *testing.T) {
	base := &fakeTraces{detailResp: queryapp.TraceDetailResponse{
		TraceID:    string(traceID()),
		StartUS:    100,
		DurationUS: 900,
		SpanCount:  3,
		Services:   []string{"svc-a", "svc-z"},
		Status:     "ERROR",
		Spans: []queryapp.SpanDTO{
			{SpanID: "s1", Service: "svc-a", StartUS: 100, DurationUS: 800, SelfUS: 10, Status: "OK", Depth: 0},
			{SpanID: "s2", Service: "svc-z", StartUS: 200, DurationUS: 100, SelfUS: 5, Status: "ERROR", Depth: 1},
			{SpanID: "s3", Service: "svc-a", StartUS: 500, DurationUS: 100, SelfUS: 20, Status: "ERROR", Depth: 1},
		},
		ServiceStats: []queryapp.ServiceStatDTO{
			{Service: "svc-a", SpanCount: 2, ErrorCount: 1, BusyUS: 30},
			{Service: "svc-z", SpanCount: 1, ErrorCount: 1, BusyUS: 5},
		},
		Edges: []queryapp.TraceEdgeDTO{
			{From: "svc-a", To: "svc-z", Calls: 1, Errors: 1, TotalUS: 100},
		},
		UnreportedCalls: []queryapp.UnreportedCallDTO{{SpanID: "s2", Service: "svc-z"}},
	}}
	d := NewTraces(base, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))
	resp, err := d.Detail(scopedCtx(), traceID(), rng)
	require.NoError(t, err)
	require.Len(t, resp.Spans, 2)
	require.Equal(t, 1, resp.RedactedSpans)
	require.Equal(t, []string{"svc-a"}, resp.Services)
	require.Equal(t, 2, resp.SpanCount)
	require.Len(t, resp.ServiceStats, 1)
	require.Equal(t, 30, int(resp.ServiceStats[0].BusyUS))
	require.Empty(t, resp.Edges, "edges crossing the scope boundary are dropped")
	require.Empty(t, resp.UnreportedCalls)
	require.True(t, resp.Incomplete)

	// All spans out of scope: NOT_FOUND.
	out := &fakeTraces{detailResp: queryapp.TraceDetailResponse{
		TraceID: string(traceID()),
		Spans:   []queryapp.SpanDTO{{SpanID: "s2", Service: "svc-z"}},
	}}
	d = NewTraces(out, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))
	_, err = d.Detail(scopedCtx(), traceID(), rng)
	require.ErrorIs(t, err, queryapp.ErrNotFound)
}

// ---- catalog ------------------------------------------------------------

func TestCatalogListServicesFilters(t *testing.T) {
	base := &fakeCatalog{servicesResp: queryapp.ServiceListResponse{
		Items: []queryapp.ServiceSummaryDTO{{Name: "svc-a"}, {Name: "svc-z"}},
	}}
	d := NewCatalog(base, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))
	resp, err := d.ListServices(scopedCtx(), rng, nil)
	require.NoError(t, err)
	require.Len(t, resp.Items, 1)
	require.Equal(t, "svc-a", resp.Items[0].Name)
}

func TestCatalogListInstancesHidesOutOfScope(t *testing.T) {
	base := &fakeCatalog{instances: queryapp.InstanceListResponse{Service: "svc-z"}}
	d := NewCatalog(base, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))
	_, err := d.ListInstances(scopedCtx(), "svc-z")
	require.ErrorIs(t, err, queryapp.ErrNotFound)
	require.Empty(t, base.lastInstance, "the use case is not called for an out-of-scope service")
}

func TestCatalogStatsOverview(t *testing.T) {
	base := &fakeCatalog{statsFn: func(_ context.Context, _ kernel.TimeRange, service, step string) (queryapp.StatsOverviewResponse, error) {
		resp := queryapp.StatsOverviewResponse{Step: step}
		if service != "" {
			resp.Service = &service
		}
		switch service {
		case "svc-a":
			resp.Series = []queryapp.StatsPointDTO{{TsUS: 1, LogCount: 1, Bytes: 10, WarnCount: 1}, {TsUS: 2, LogCount: 2, Bytes: 20}}
		case "svc-b":
			resp.Series = []queryapp.StatsPointDTO{{TsUS: 1, LogCount: 3, Bytes: 30, ErrorCount: 1}}
		default:
			resp.Series = []queryapp.StatsPointDTO{}
		}
		return resp, nil
	}}

	one := NewCatalog(base, &fakeResolver{allowed: set("svc-a")}, slog.New(slog.DiscardHandler))
	resp, err := one.StatsOverview(scopedCtx(), rng, "", "1h")
	require.NoError(t, err)
	require.Equal(t, []queryapp.StatsPointDTO{{TsUS: 1, LogCount: 1, Bytes: 10, WarnCount: 1}, {TsUS: 2, LogCount: 2, Bytes: 20}}, resp.Series)

	two := NewCatalog(base, &fakeResolver{allowed: set("svc-a", "svc-b")}, slog.New(slog.DiscardHandler))
	resp, err = two.StatsOverview(scopedCtx(), rng, "", "1h")
	require.NoError(t, err)
	require.Nil(t, resp.Service, "a merged series names no service")
	require.Equal(t, []queryapp.StatsPointDTO{
		{TsUS: 1, LogCount: 4, Bytes: 40, WarnCount: 1, ErrorCount: 1},
		{TsUS: 2, LogCount: 2, Bytes: 20},
	}, resp.Series)

	// Explicit service outside scope.
	_, err = two.StatsOverview(scopedCtx(), rng, "svc-z", "1h")
	var forbidden *ForbiddenServiceError
	require.ErrorAs(t, err, &forbidden)

	// Empty scope asks for an impossible service and gets an empty series; the
	// internal sentinel is not echoed back.
	empty := NewCatalog(base, &fakeResolver{allowed: set()}, slog.New(slog.DiscardHandler))
	resp, err = empty.StatsOverview(scopedCtx(), rng, "", "1h")
	require.NoError(t, err)
	require.Empty(t, resp.Series)
	require.Nil(t, resp.Service)
}

func TestCatalogStatsOverviewTooManyServices(t *testing.T) {
	many := make([]string, 0, MaxStatsScopeServices+1)
	for i := 0; i <= MaxStatsScopeServices; i++ {
		many = append(many, "svc-"+string(rune('a'+i%26))+string(rune('a'+i/26)))
	}
	base := &fakeCatalog{statsFn: func(context.Context, kernel.TimeRange, string, string) (queryapp.StatsOverviewResponse, error) {
		return queryapp.StatsOverviewResponse{}, nil
	}}
	d := NewCatalog(base, &fakeResolver{allowed: set(many...)}, slog.New(slog.DiscardHandler))
	_, err := d.StatsOverview(scopedCtx(), rng, "", "1h")
	var need *ServiceRequiredError
	require.ErrorAs(t, err, &need)
}

// traceID is a fixed valid trace id.
func traceID() kernel.TraceID { return kernel.TraceID("4bf92f3577b34da6a3ce929d0e0e4736") }
