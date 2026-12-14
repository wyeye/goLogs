package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// The golden files under testdata/ were captured from web/mock/server.mjs
// (node web/mock/serve.mjs, one curl per endpoint) and trimmed to one sample row
// per array. They are the contract source of truth: the assertions below compare
// the *structure* (key sets and JSON kinds, never values) of the real handler
// output with these samples, for the same logical request.
//
// additiveKeys are fields the Go DTOs add on top of the mock samples. They are
// documented extensions, not drift:
//   - clamped: types.ts QueryWindow requires it; the mock omits it on the
//     context/chunks endpoints only by accident.
//   - scan_truncated: QueryStats always carries it (the UI must know whether a
//     result is complete); the mock omits it on the trace list.
//   - service_stats/edges/unreported_calls: the cross-service view of the trace
//     detail (docs/api.md §4.2), always emitted (empty for single-service
//     traces).
//   - error_count: the additive per-trace ERROR span count of the trace list
//     (docs/api.md §4.1).
//   - active_instance_count: the additive windowed instance count of the
//     service list (docs/api.md §5); instance_count stays the all-time total.
var additiveKeys = map[string]bool{
	"clamped": true, "scan_truncated": true,
	"service_stats": true, "edges": true, "unreported_calls": true,
	"error_count": true, "active_instance_count": true,
}

// jsonSchema is a value-agnostic shape of decoded JSON.
type jsonSchema struct {
	kind   string
	fields map[string]*jsonSchema
	elem   *jsonSchema
}

// schemaOf builds the schema of a decoded JSON value. Arrays are described by
// their first element (samples hold exactly one row).
func schemaOf(v any) *jsonSchema {
	switch x := v.(type) {
	case map[string]any:
		s := &jsonSchema{kind: "object", fields: make(map[string]*jsonSchema, len(x))}
		for k, v := range x {
			s.fields[k] = schemaOf(v)
		}
		return s
	case []any:
		s := &jsonSchema{kind: "array"}
		if len(x) > 0 {
			s.elem = schemaOf(x[0])
		}
		return s
	case string:
		return &jsonSchema{kind: "string"}
	case float64, json.Number:
		return &jsonSchema{kind: "number"}
	case bool:
		return &jsonSchema{kind: "bool"}
	case nil:
		return &jsonSchema{kind: "null"}
	default:
		return &jsonSchema{kind: fmt.Sprintf("%T", v)}
	}
}

// keySet renders the keys of an object schema in sorted order (for messages).
func (s *jsonSchema) keySet() []string {
	keys := make([]string, 0, len(s.fields))
	for k := range s.fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// compareSchemas appends one message per structural difference between the
// golden (reference) schema and the actual one.
func compareSchemas(path string, golden, actual *jsonSchema, additive map[string]bool, diffs *[]string) {
	if golden == nil || actual == nil {
		return
	}
	if golden.kind != actual.kind {
		*diffs = append(*diffs, fmt.Sprintf("%s: want JSON %s, got %s", path, golden.kind, actual.kind))
		return
	}
	switch golden.kind {
	case "object":
		for _, key := range golden.keySet() {
			child, ok := actual.fields[key]
			if !ok {
				*diffs = append(*diffs, fmt.Sprintf("%s.%s: key is missing (golden keys %v, actual keys %v)",
					path, key, golden.keySet(), actual.keySet()))
				continue
			}
			compareSchemas(path+"."+key, golden.fields[key], child, additive, diffs)
		}
		for _, key := range actual.keySet() {
			if _, ok := golden.fields[key]; ok || additive[key] {
				continue
			}
			*diffs = append(*diffs, fmt.Sprintf("%s.%s: unexpected key (golden keys %v, actual keys %v)",
				path, key, golden.keySet(), actual.keySet()))
		}
	case "array":
		if golden.elem == nil {
			return
		}
		if actual.elem == nil {
			*diffs = append(*diffs, fmt.Sprintf("%s: want at least one sample element, got an empty array", path))
			return
		}
		compareSchemas(path+"[]", golden.elem, actual.elem, additive, diffs)
	}
}

// loadGolden decodes one testdata file.
func loadGolden(t *testing.T, name string) any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", name))
	require.NoError(t, err)
	var v any
	require.NoError(t, json.Unmarshal(raw, &v))
	return v
}

// requireSameSchema compares the decoded actual body with the golden file.
func requireSameSchema(t *testing.T, goldenFile string, actual []byte) {
	t.Helper()
	golden := schemaOf(loadGolden(t, goldenFile))
	var decoded any
	require.NoError(t, json.Unmarshal(actual, &decoded))
	var diffs []string
	compareSchemas("$", golden, schemaOf(decoded), additiveKeys, &diffs)
	require.Empty(t, diffs, "response structure differs from %s:\n%s\nactual: %s",
		goldenFile, strings.Join(diffs, "\n"), string(actual))
}

// contractLog is the representative log record of the goldens.
func contractLog() queryapp.LogRecordDTO {
	return queryapp.LogRecordDTO{
		ID:       "404512121657037879",
		TsUS:     1796443205274530,
		RecvUS:   1796443205276264,
		Level:    "INFO",
		Service:  "order-svc",
		Instance: "order-svc-1e54-0f09c",
		TraceID:  "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:   "00f067aa0ba902b7",
		Logger:   "com.acme.order.OrderService",
		Thread:   "http-nio-8080-exec-3",
		Caller:   "OrderService.java:96",
		Msg:      "kafka offset committed topic=order-events partition=2 offset=78671",
		Fields: map[string]any{
			"order_id": float64(92854), "user_id": "u-3048", "latency_ms": float64(431),
			"path": "/internal/health", "method": "PUT", "env": "prod",
		},
		Flags: 0,
	}
}

// contractLogWithError is a record carrying a stack trace, as the context
// golden sample shows.
func contractLogWithError() queryapp.LogRecordDTO {
	rec := contractLog()
	rec.Error = &queryapp.LogErrorDTO{
		Type:    "java.lang.RuntimeException",
		Message: "order payment timeout after retries",
		Stack:   "java.lang.RuntimeException: ...",
	}
	return rec
}

// contractDeps wires the fakes that return the representative DTOs of the
// goldens.
func contractDeps() *testDeps {
	deps := &testDeps{logs: &fakeLogsAPI{}, traces: &fakeTracesAPI{}, catalog: &fakeCatalogAPI{}, ops: &fakeOpsAPI{}}

	deps.logs.searchFn = func(context.Context, queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
		return queryapp.SearchLogsResponse{
			Items:      []queryapp.LogRecordDTO{contractLog()},
			NextCursor: ptr("opaque-cursor"),
			Window:     queryapp.QueryWindow{FromUS: 1796433090405000, ToUS: 1796443290405000},
			Stats: queryapp.QueryStats{
				Path: "cold", ScannedSegments: 6, ScannedBytes: 130333333,
				PrunedSegments: 249, ElapsedMS: 13,
			},
			Warnings: []queryapp.WarningCode{},
		}, nil
	}
	deps.logs.getByIDFn = func(context.Context, kernel.RecordID, string, int64) (queryapp.LogRecordDTO, error) {
		return contractLog(), nil
	}
	deps.logs.contextFn = func(context.Context, queryapp.LogContextRequest) (queryapp.LogContextResponse, error) {
		return queryapp.LogContextResponse{
			AnchorID: "404512121657037879",
			Scope:    "instance",
			Window:   queryapp.QueryWindow{FromUS: 1796442905274530, ToUS: 1796443505274530},
			Items:    []queryapp.LogRecordDTO{contractLogWithError()},
		}, nil
	}

	deps.traces.listFn = func(context.Context, queryapp.ListTracesRequest) (queryapp.TraceListResponse, error) {
		return queryapp.TraceListResponse{
			Items: []queryapp.TraceSummaryDTO{{
				TraceID:     "928ef48cb3cf97471adbc7a8bdcd7a2f",
				RootService: "order-svc",
				RootName:    "GET /api/v1/reports/{id}",
				StartUS:     1796429172490407,
				DurationUS:  2135178,
				Status:      "OK",
			}},
			NextCursor: ptr("opaque-cursor"),
			Window:     queryapp.QueryWindow{FromUS: 1795925490405000, ToUS: 1796443890405000},
			Stats:      queryapp.QueryStats{Path: "hot", ScannedSegments: 1, ElapsedMS: 9},
			Warnings:   []queryapp.WarningCode{},
		}, nil
	}
	deps.traces.detailFn = func(context.Context, kernel.TraceID, kernel.TimeRange) (queryapp.TraceDetailResponse, error) {
		return queryapp.TraceDetailResponse{
			TraceID:    "928ef48cb3cf97471adbc7a8bdcd7a2f",
			StartUS:    1796429172490407,
			DurationUS: 2135178,
			SpanCount:  5,
			Services:   []string{"order-svc"},
			Status:     "OK",
			Spans: []queryapp.SpanDTO{{
				SpanID:        "db91622e663fb654",
				Service:       "order-svc",
				Instance:      "order-svc-6f7e-fffae",
				Name:          "GET /api/v1/reports/{id}",
				Kind:          "SERVER",
				StartUS:       1796429172490407,
				DurationUS:    2135178,
				SelfUS:        910552,
				Status:        "OK",
				StatusMessage: "root span",
				Attrs: map[string]any{
					"http.method": "POST", "http.status_code": float64(200), "net.peer.ip": "10.0.3.17",
				},
			}},
			Stats: queryapp.TraceStatsDTO{Path: "mixed", ScannedSegments: 17, ElapsedMS: 75},
		}, nil
	}

	deps.catalog.listServicesFn = func(context.Context, kernel.TimeRange, *int64) (queryapp.ServiceListResponse, error) {
		return queryapp.ServiceListResponse{
			Items: []queryapp.ServiceSummaryDTO{{
				Name: "order-svc", LogCount: 33103, ErrorCount: 1758, WarnCount: 3769,
				LastSeenUS: 1796443879153000, InstanceCount: 3, ActiveInstanceCount: 3, Langs: []string{"java"},
			}},
			Window:   queryapp.QueryWindow{FromUS: 1796422290405000, ToUS: 1796443890405000},
			Warnings: []queryapp.WarningCode{},
		}, nil
	}
	deps.catalog.listInstancesFn = func(context.Context, string) (queryapp.InstanceListResponse, error) {
		return queryapp.InstanceListResponse{
			Service: "order-svc",
			Items: []queryapp.InstanceSummaryDTO{{
				Name: "order-svc-1e54-0f09c", Host: "node-45", Version: "1.3.7",
				Lang: "java", SDK: "golog-java/0.1.0", LastSeenUS: 1796443513204608, LogCount: 3940,
			}},
		}, nil
	}
	deps.catalog.statsFn = func(context.Context, kernel.TimeRange, string, string) (queryapp.StatsOverviewResponse, error) {
		return queryapp.StatsOverviewResponse{
			Step: "1h",
			Series: []queryapp.StatsPointDTO{{
				TsUS: 1796421600000000, LogCount: 11845, Bytes: 9452331,
				WarnCount: 1360, ErrorCount: 620,
			}},
			Window:   queryapp.QueryWindow{FromUS: 1796422290405000, ToUS: 1796443890405000},
			Warnings: []queryapp.WarningCode{},
		}, nil
	}

	deps.ops.listFn = func(context.Context, loggingdomain.SegmentKind, []string, kernel.TimeRange) ([]ChunkDTO, error) {
		return []ChunkDTO{{
			SegmentID: "402b5c25-2398-0c94", Kind: "log", Service: "gateway",
			BucketStartUS: 1796432400000000, MinTsUS: 1796432400000000, MaxTsUS: 1796435999999999,
			Rows: 2827, RawBytes: 1947803, StoredBytes: 243475,
			S3Key: "logs/gateway/dt=2026-12-05/hh=01/402b5c2523980c941e71cfebff1953a2.glseg",
			State: "COMPACTED",
		}}, nil
	}
	return deps
}

// newContractHandler wires the contract fakes.
func newContractHandler(t *testing.T, deps *testDeps) *Handler {
	t.Helper()
	h, err := New(Config{Clock: kernel.NewFakeClock(fixedNow)}, Deps{
		Logs: deps.logs, Traces: deps.traces, Catalog: deps.catalog, Ops: deps.ops,
	})
	require.NoError(t, err)
	return h
}

// TestSchemaComparisonDetectsDrift proves the contract comparator has teeth in
// both directions (missing keys and unexpected keys).
func TestSchemaComparisonDetectsDrift(t *testing.T) {
	golden := schemaOf(map[string]any{
		"a": float64(1),
		"b": map[string]any{"c": "x", "d": []any{map[string]any{"e": true}}},
	})
	tests := []struct {
		name     string
		actual   any
		additive map[string]bool
		wantDiff bool
	}{
		{
			name:   "identical structure with different values",
			actual: map[string]any{"a": float64(99), "b": map[string]any{"c": "y", "d": []any{map[string]any{"e": false}}}},
		},
		{
			name:     "missing key",
			actual:   map[string]any{"a": float64(2)},
			wantDiff: true,
		},
		{
			name:     "unexpected key",
			actual:   map[string]any{"a": float64(2), "b": map[string]any{"c": "x", "d": []any{map[string]any{"e": true}}}, "z": nil},
			wantDiff: true,
		},
		{
			name:     "kind mismatch",
			actual:   map[string]any{"a": false, "b": map[string]any{"c": "x", "d": []any{map[string]any{"e": true}}}},
			wantDiff: true,
		},
		{
			name:     "empty array where a sample exists",
			actual:   map[string]any{"a": float64(2), "b": map[string]any{"c": "x", "d": []any{}}},
			wantDiff: true,
		},
		{
			name:     "additive key is accepted",
			actual:   map[string]any{"a": float64(2), "b": map[string]any{"c": "x", "d": []any{map[string]any{"e": true}}}, "clamped": false},
			additive: additiveKeys,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			additive := tc.additive
			if additive == nil {
				additive = map[string]bool{}
			}
			var diffs []string
			compareSchemas("$", golden, schemaOf(tc.actual), additive, &diffs)
			if tc.wantDiff {
				require.NotEmpty(t, diffs)
				return
			}
			require.Empty(t, diffs)
		})
	}
}

func TestContractJSONShapes(t *testing.T) {
	h := newContractHandler(t, contractDeps())
	// The handler decodes from/to as epoch milliseconds >= 1e11.
	from, to := int64(1796433090405), int64(1796443290405)
	window := fmt.Sprintf("from=%d&to=%d", from, to)

	tests := []struct {
		name   string
		target string
		golden string
	}{
		{"logs", "/api/v1/logs?" + window, "logs.json"},
		{"log point", "/api/v1/logs/404512121657037879?service=order-svc&ts_us=1796443205274530", "log.json"},
		{"log context", "/api/v1/logs/404512121657037879/context?service=order-svc&ts_us=1796443205274530&before=1&after=1&scope=instance", "context.json"},
		{"traces", "/api/v1/traces?" + window, "traces.json"},
		{"trace detail", "/api/v1/traces/928ef48cb3cf97471adbc7a8bdcd7a2f?" + window, "trace.json"},
		{"services", "/api/v1/services?" + window, "services.json"},
		{"instances", "/api/v1/services/order-svc/instances", "instances.json"},
		{"stats overview", "/api/v1/stats/overview?" + window, "stats_overview.json"},
		{"chunks", "/api/v1/ops/chunks?" + window, "chunks.json"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serve(h, http.MethodGet, tc.target)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
			require.Equal(t, httpx.ContentTypeJSON, rec.Header().Get("Content-Type"))
			requireSameSchema(t, tc.golden, rec.Body.Bytes())
		})
	}
}

func TestContractErrorEnvelope(t *testing.T) {
	h := newContractHandler(t, contractDeps())
	rec := serve(h, http.MethodGet, "/api/v1/logs")
	body := requireAPIError(t, rec, http.StatusBadRequest, httpx.CodeTimeRangeRequired)
	requireSameSchema(t, "error.json", rec.Body.Bytes())
	require.Equal(t, []any{"from", "to"}, body.Error.Details["required"])
}

func TestContractStreamEventShapes(t *testing.T) {
	tail := &fakeTailAPI{}
	tail.subscribeFn = func(context.Context, []string, kernel.Level, string) (<-chan queryapp.TailEvent, func(), error) {
		events := make(chan queryapp.TailEvent, 3)
		events <- queryapp.TailEvent{Kind: queryapp.TailEventLog, Log: &queryapp.LogRecordDTO{
			ID: "live-1796443908049-0", TsUS: 1796443908049000, Level: "DEBUG", Service: "order-svc",
			Instance: "order-svc-1e54-0f09c",
			TraceID:  "e5d42a0f9434a4b9a72748c5036fab5d", SpanID: "81be3dcb0628beab",
			Logger: "com.acme.order", Caller: "Handler.java:88",
			Msg:    "cache lookup key=sku:10000 hit=false",
			Fields: map[string]any{"latency_ms": float64(3), "env": "prod"},
			Flags:  0,
		}}
		events <- queryapp.TailEvent{Kind: queryapp.TailEventHeartbeat, NowUS: 1796443908049000}
		events <- queryapp.TailEvent{Kind: queryapp.TailEventLagged, Dropped: 3}
		close(events)
		return events, func() {}, nil
	}
	h, err := New(Config{}, Deps{
		Logs: &fakeLogsAPI{}, Traces: &fakeTracesAPI{}, Catalog: &fakeCatalogAPI{}, Tail: tail,
	})
	require.NoError(t, err)

	rec := serve(h, http.MethodGet, "/api/v1/logs/stream?service=order-svc&level_min=DEBUG")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	events := parseSSE(t, rec.Body.String())
	require.Len(t, events, 4)

	goldens := map[string]string{
		"log":       "stream_log.json",
		"heartbeat": "stream_heartbeat.json",
		"lagged":    "stream_lagged.json",
	}
	for _, ev := range events[1:] {
		golden, ok := goldens[ev.Kind]
		require.True(t, ok, "unexpected SSE event kind %q", ev.Kind)
		requireSameSchema(t, golden, []byte(ev.Data))
	}
}
