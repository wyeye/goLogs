package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// errUnexpectedCall is returned by a fake whose method was not configured; it
// surfaces as a 500 so a forgotten stub cannot silently pass.
var errUnexpectedCall = errors.New("fake: unexpected call")

// fakeLogsAPI is a configurable LogsAPI that records the last request.
type fakeLogsAPI struct {
	searchFn  func(context.Context, queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error)
	getByIDFn func(context.Context, kernel.RecordID, string, int64) (queryapp.LogRecordDTO, error)
	contextFn func(context.Context, queryapp.LogContextRequest) (queryapp.LogContextResponse, error)

	lastSearch  queryapp.SearchLogsRequest
	lastID      kernel.RecordID
	lastService string
	lastTsUS    int64
	lastContext queryapp.LogContextRequest
	searchCalls int
}

var _ LogsAPI = (*fakeLogsAPI)(nil)

func (f *fakeLogsAPI) Search(ctx context.Context, req queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
	f.searchCalls++
	f.lastSearch = req
	if f.searchFn == nil {
		return queryapp.SearchLogsResponse{}, errUnexpectedCall
	}
	return f.searchFn(ctx, req)
}

func (f *fakeLogsAPI) GetByID(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (queryapp.LogRecordDTO, error) {
	f.lastID, f.lastService, f.lastTsUS = id, service, tsUS
	if f.getByIDFn == nil {
		return queryapp.LogRecordDTO{}, errUnexpectedCall
	}
	return f.getByIDFn(ctx, id, service, tsUS)
}

func (f *fakeLogsAPI) Context(ctx context.Context, req queryapp.LogContextRequest) (queryapp.LogContextResponse, error) {
	f.lastContext = req
	if f.contextFn == nil {
		return queryapp.LogContextResponse{}, errUnexpectedCall
	}
	return f.contextFn(ctx, req)
}

// fakeTracesAPI is a configurable TracesAPI that records the last request.
type fakeTracesAPI struct {
	listFn   func(context.Context, queryapp.ListTracesRequest) (queryapp.TraceListResponse, error)
	detailFn func(context.Context, kernel.TraceID, kernel.TimeRange) (queryapp.TraceDetailResponse, error)

	lastList   queryapp.ListTracesRequest
	lastTrace  kernel.TraceID
	lastRange  kernel.TimeRange
	listCalls  int
	detailCall int
}

var _ TracesAPI = (*fakeTracesAPI)(nil)

func (f *fakeTracesAPI) List(ctx context.Context, req queryapp.ListTracesRequest) (queryapp.TraceListResponse, error) {
	f.listCalls++
	f.lastList = req
	if f.listFn == nil {
		return queryapp.TraceListResponse{}, errUnexpectedCall
	}
	return f.listFn(ctx, req)
}

func (f *fakeTracesAPI) Detail(ctx context.Context, traceID kernel.TraceID, rng kernel.TimeRange) (queryapp.TraceDetailResponse, error) {
	f.detailCall++
	f.lastTrace, f.lastRange = traceID, rng
	if f.detailFn == nil {
		return queryapp.TraceDetailResponse{}, errUnexpectedCall
	}
	return f.detailFn(ctx, traceID, rng)
}

// fakeCatalogAPI is a configurable CatalogAPI.
type fakeCatalogAPI struct {
	listServicesFn  func(context.Context, kernel.TimeRange, *int64) (queryapp.ServiceListResponse, error)
	listInstancesFn func(context.Context, string) (queryapp.InstanceListResponse, error)
	statsFn         func(context.Context, kernel.TimeRange, string, string) (queryapp.StatsOverviewResponse, error)

	lastService    string
	lastStep       string
	lastCatalogRng kernel.TimeRange
}

var _ CatalogAPI = (*fakeCatalogAPI)(nil)

func (f *fakeCatalogAPI) ListServices(ctx context.Context, rng kernel.TimeRange, appID *int64) (queryapp.ServiceListResponse, error) {
	f.lastCatalogRng = rng
	if f.listServicesFn == nil {
		return queryapp.ServiceListResponse{}, errUnexpectedCall
	}
	return f.listServicesFn(ctx, rng, appID)
}

func (f *fakeCatalogAPI) ListInstances(ctx context.Context, serviceName string) (queryapp.InstanceListResponse, error) {
	f.lastService = serviceName
	if f.listInstancesFn == nil {
		return queryapp.InstanceListResponse{}, errUnexpectedCall
	}
	return f.listInstancesFn(ctx, serviceName)
}

func (f *fakeCatalogAPI) StatsOverview(ctx context.Context, rng kernel.TimeRange, service, step string) (queryapp.StatsOverviewResponse, error) {
	f.lastCatalogRng, f.lastService, f.lastStep = rng, service, step
	if f.statsFn == nil {
		return queryapp.StatsOverviewResponse{}, errUnexpectedCall
	}
	return f.statsFn(ctx, rng, service, step)
}

// fakeTailAPI is a configurable TailAPI that records the subscription.
type fakeTailAPI struct {
	subscribeFn func(context.Context, []string, kernel.Level, string) (<-chan queryapp.TailEvent, func(), error)

	lastServices []string
	lastLevel    kernel.Level
	lastQ        string
	calls        int
}

var _ TailAPI = (*fakeTailAPI)(nil)

func (f *fakeTailAPI) Subscribe(ctx context.Context, services []string, levelMin kernel.Level, q string) (<-chan queryapp.TailEvent, func(), error) {
	f.calls++
	f.lastServices, f.lastLevel, f.lastQ = services, levelMin, q
	if f.subscribeFn == nil {
		return nil, nil, errUnexpectedCall
	}
	return f.subscribeFn(ctx, services, levelMin, q)
}

// fakeOpsAPI is a configurable OpsAPI.
type fakeOpsAPI struct {
	listFn func(context.Context, loggingdomain.SegmentKind, []string, kernel.TimeRange) ([]ChunkDTO, error)

	lastKind     loggingdomain.SegmentKind
	lastServices []string
	lastRange    kernel.TimeRange
	calls        int
}

var _ OpsAPI = (*fakeOpsAPI)(nil)

func (f *fakeOpsAPI) ListChunks(ctx context.Context, kind loggingdomain.SegmentKind, services []string, rng kernel.TimeRange) ([]ChunkDTO, error) {
	f.calls++
	f.lastKind, f.lastServices, f.lastRange = kind, services, rng
	if f.listFn == nil {
		return nil, errUnexpectedCall
	}
	return f.listFn(ctx, kind, services, rng)
}

// testDeps bundles the fakes of one handler.
type testDeps struct {
	logs    *fakeLogsAPI
	traces  *fakeTracesAPI
	catalog *fakeCatalogAPI
	tail    *fakeTailAPI
	ops     *fakeOpsAPI
}

// newTestHandler builds a Handler over fakes; configure mutates the Config.
func newTestHandler(t *testing.T, configure func(*Config)) (*Handler, *testDeps) {
	t.Helper()
	deps := &testDeps{
		logs:    &fakeLogsAPI{},
		traces:  &fakeTracesAPI{},
		catalog: &fakeCatalogAPI{},
	}
	cfg := Config{Clock: kernel.NewFakeClock(fixedNow), Logger: slog.New(slog.DiscardHandler)}
	if configure != nil {
		configure(&cfg)
	}
	h, err := New(cfg, Deps{
		Logs:    deps.logs,
		Traces:  deps.traces,
		Catalog: deps.catalog,
	})
	require.NoError(t, err)
	return h, deps
}

// serve runs one request through the handler's routes.
func serve(h *Handler, method, target string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	h.Routes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(method, target, nil))
	return rec
}

// apiErrorBody is the decoded error envelope.
type apiErrorBody struct {
	Error struct {
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Details map[string]any `json:"details"`
	} `json:"error"`
}

// requireAPIError asserts status, code and (optionally) one details field.
func requireAPIError(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) apiErrorBody {
	t.Helper()
	require.Equal(t, status, rec.Code, "body: %s", rec.Body.String())
	require.Equal(t, httpxContentTypeJSON, rec.Header().Get("Content-Type"))
	require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	var body apiErrorBody
	require.NoError(t, decodeJSON(rec, &body))
	require.Equal(t, code, body.Error.Code)
	require.NotEmpty(t, body.Error.Message)
	return body
}

// httpxContentTypeJSON mirrors httpx.ContentTypeJSON to keep the assertion short.
const httpxContentTypeJSON = "application/json; charset=utf-8"
