package otlp

import (
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	collectorlogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
)

const (
	testTraceHex = "4bf92f3577b34da6a3ce929d0e0e4736"
	testSpanHex  = "00f067aa0ba902b7"
	testTimeNS   = uint64(1_735_689_600_000_000_000) // 2025-01-01T00:00:00Z
)

func hexToBytes(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

func strVal(s string) *commonv1.AnyValue {
	return &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: s}}
}
func intVal(v int64) *commonv1.AnyValue {
	return &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: v}}
}
func dblVal(v float64) *commonv1.AnyValue {
	return &commonv1.AnyValue{Value: &commonv1.AnyValue_DoubleValue{DoubleValue: v}}
}
func boolVal(v bool) *commonv1.AnyValue {
	return &commonv1.AnyValue{Value: &commonv1.AnyValue_BoolValue{BoolValue: v}}
}
func arrayVal(vs ...*commonv1.AnyValue) *commonv1.AnyValue {
	return &commonv1.AnyValue{Value: &commonv1.AnyValue_ArrayValue{ArrayValue: &commonv1.ArrayValue{Values: vs}}}
}
func kvListVal(kvs ...*commonv1.KeyValue) *commonv1.AnyValue {
	return &commonv1.AnyValue{Value: &commonv1.AnyValue_KvlistValue{KvlistValue: &commonv1.KeyValueList{Values: kvs}}}
}
func kv(key string, v *commonv1.AnyValue) *commonv1.KeyValue {
	return &commonv1.KeyValue{Key: key, Value: v}
}

func logResource() *resourcev1.Resource {
	return &resourcev1.Resource{Attributes: []*commonv1.KeyValue{
		kv("service.name", strVal("order-svc")),
		kv("service.instance.id", strVal("pod-1")),
		kv("service.version", strVal("1.4.2")),
		kv("deployment.environment", strVal("prod")),
		kv("host.name", strVal("node-17")),
		kv("telemetry.sdk.language", strVal("java")),
		kv("telemetry.sdk.name", strVal("opentelemetry")),
		kv("telemetry.sdk.version", strVal("1.30.0")),
	}}
}

// decodeItems unmarshals the translated raw records into generic maps.
func decodeItems(t *testing.T, raws []json.RawMessage) []map[string]any {
	t.Helper()
	out := make([]map[string]any, len(raws))
	for i, raw := range raws {
		require.NoError(t, json.Unmarshal(raw, &out[i]), string(raw))
	}
	return out
}

func TestTranslateLogs(t *testing.T) {
	req := &collectorlogs.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			Resource: logResource(),
			ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{
				{
					TimeUnixNano:   testTimeNS,
					SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_ERROR,
					SeverityText:   "ERROR",
					Body:           strVal("create order failed"),
					TraceId:        hexToBytes(t, testTraceHex),
					SpanId:         hexToBytes(t, testSpanHex),
					Attributes: []*commonv1.KeyValue{
						kv("http.method", strVal("POST")),
						kv("http.status_code", intVal(500)),
						kv("ratio", dblVal(1.5)),
						kv("sampled", boolVal(true)),
						kv("obj", kvListVal(kv("a", intVal(1)))),
						kv("exception.type", strVal("java.sql.SQLTimeoutException")),
						kv("exception.message", strVal("query timed out")),
						kv("exception.stacktrace", strVal("at A.b(A.java:1)")),
						kv("code.filepath", strVal("OrderService.java")),
						kv("code.lineno", intVal(142)),
					},
				},
				{
					ObservedTimeUnixNano: testTimeNS + 1000,
					SeverityNumber:       logsv1.SeverityNumber_SEVERITY_NUMBER_WARN,
					Body:                 intVal(42),
				},
			}}},
		}},
	}
	batches, rejected, perr := TranslateLogs(req, domain.DefaultLimits())
	require.Nil(t, perr)
	require.Empty(t, rejected)
	require.Len(t, batches, 1)
	require.Equal(t, domain.Resource{
		Service: "order-svc", Instance: "pod-1", Version: "1.4.2", Env: "prod",
		Host: "node-17", Lang: "java", SDK: "opentelemetry/1.30.0",
	}, batches[0].Resource)
	require.Len(t, batches[0].Records, 2)

	items := decodeItems(t, batches[0].Records)
	first := items[0]
	require.EqualValues(t, testTimeNS/1000, first["ts_us"])
	require.Equal(t, "ERROR", first["level"])
	require.Equal(t, "create order failed", first["msg"])
	require.Equal(t, testTraceHex, first["trace_id"])
	require.Equal(t, testSpanHex, first["span_id"])
	require.Equal(t, "OrderService.java:142", first["caller"])
	require.Equal(t, map[string]any{
		"type":    "java.sql.SQLTimeoutException",
		"message": "query timed out",
		"stack":   "at A.b(A.java:1)",
	}, first["error"])
	require.Equal(t, map[string]any{
		"http.method":      "POST",
		"http.status_code": float64(500),
		"ratio":            1.5,
		"sampled":          true,
		"obj":              map[string]any{"a": float64(1)},
	}, first["fields"])

	second := items[1]
	require.EqualValues(t, testTimeNS/1000+1, second["ts_us"], "observed time is the fallback")
	require.Equal(t, "WARN", second["level"])
	require.Equal(t, "42", second["msg"], "non-string bodies are serialized as JSON")
}

func TestTranslateLogsSeverityMapping(t *testing.T) {
	tests := []struct {
		number logsv1.SeverityNumber
		text   string
		want   string
	}{
		{logsv1.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED, "", "INFO"},
		{logsv1.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED, "WARN", "WARN"},
		{logsv1.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED, "trace", "DEBUG"},
		{1, "", "DEBUG"},
		{8, "", "DEBUG"},
		{9, "", "INFO"},
		{12, "", "INFO"},
		{13, "", "WARN"},
		{16, "", "WARN"},
		{17, "", "ERROR"},
		{20, "", "ERROR"},
		{21, "", "FATAL"},
		{24, "", "FATAL"},
		{25, "", "FATAL"},
	}
	for _, tc := range tests {
		require.Equal(t, tc.want, severityLevel(tc.number, tc.text), "number=%d text=%q", tc.number, tc.text)
	}
}

func TestTranslateLogsBodyTypes(t *testing.T) {
	tests := []struct {
		body *commonv1.AnyValue
		want string
	}{
		{strVal("plain"), "plain"},
		{intVal(42), "42"},
		{dblVal(1.5), "1.5"},
		{boolVal(true), "true"},
		{arrayVal(intVal(1), strVal("x")), `[1,"x"]`},
		{kvListVal(kv("a", intVal(1))), `{"a":1}`},
		{nil, ""},
	}
	for _, tc := range tests {
		require.Equal(t, tc.want, bodyString(tc.body), "%v", tc.body)
	}
}

func TestTranslateLogsMissingServiceName(t *testing.T) {
	req := &collectorlogs.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{
			{
				Resource:  &resourcev1.Resource{Attributes: []*commonv1.KeyValue{kv("host.name", strVal("node-1"))}},
				ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{{Body: strVal("a")}, {Body: strVal("b")}}}},
			},
			{
				Resource:  &resourcev1.Resource{Attributes: []*commonv1.KeyValue{kv("service.name", strVal("svc"))}},
				ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{{Body: strVal("c")}}}},
			},
		},
	}
	batches, rejected, perr := TranslateLogs(req, domain.DefaultLimits())
	require.Nil(t, perr)
	require.Equal(t, 2, rejected[reasonMissingResource], "records of a resource without service.name are rejected")
	require.Len(t, batches, 1)
	require.Equal(t, "svc", batches[0].Resource.Service)
	require.Equal(t, "unknown", batches[0].Resource.Instance)
	require.Len(t, batches[0].Records, 1)

	// A request without any resource group is a batch-level error.
	_, _, perr = TranslateLogs(&collectorlogs.ExportLogsServiceRequest{}, domain.DefaultLimits())
	require.NotNil(t, perr)
	require.Equal(t, domain.CodeMissingResource, perr.Code)
}

func TestTranslateLogsZeroIDs(t *testing.T) {
	req := &collectorlogs.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{kv("service.name", strVal("svc"))}},
			ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{{
				Body: strVal("no trace"), TraceId: make([]byte, 16), SpanId: make([]byte, 8),
			}}}},
		}},
	}
	batches, _, perr := TranslateLogs(req, domain.DefaultLimits())
	require.Nil(t, perr)
	item := decodeItems(t, batches[0].Records)[0]
	require.NotContains(t, item, "trace_id", "all-zero trace ids mean absent")
	require.NotContains(t, item, "span_id")
	require.NotContains(t, item, "ts_us", "a missing timestamp stays missing so the normalizer rejects it")
}

func TestTranslateTraces(t *testing.T) {
	root := &tracev1.Span{
		TraceId:           hexToBytes(t, testTraceHex),
		SpanId:            hexToBytes(t, testSpanHex),
		Name:              "POST /orders",
		Kind:              tracev1.Span_SPAN_KIND_SERVER,
		StartTimeUnixNano: testTimeNS,
		EndTimeUnixNano:   testTimeNS + 53_456_000,
		Status:            &tracev1.Status{Code: tracev1.Status_STATUS_CODE_ERROR, Message: "SQLTimeoutException"},
		Attributes:        []*commonv1.KeyValue{kv("http.method", strVal("POST")), kv("http.status_code", intVal(500))},
	}
	child := &tracev1.Span{
		TraceId:           hexToBytes(t, testTraceHex),
		SpanId:            make([]byte, 8),
		ParentSpanId:      hexToBytes(t, testSpanHex),
		Name:              "db.query",
		Kind:              tracev1.Span_SPAN_KIND_CLIENT,
		StartTimeUnixNano: testTimeNS + 10_000_000,
		EndTimeUnixNano:   testTimeNS + 50_000_000,
		// Unset status; a zero span id is invalid in the protocol but the
		// translation keeps it so the normalizer rejects it.
	}
	child.SpanId[0] = 0x11
	req := &collectortrace.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource:   logResource(),
			ScopeSpans: []*tracev1.ScopeSpans{{Spans: []*tracev1.Span{root, child}}},
		}},
	}
	batches, rejected, perr := TranslateTraces(req, domain.DefaultLimits())
	require.Nil(t, perr)
	require.Empty(t, rejected)
	require.Len(t, batches, 1)
	items := decodeItems(t, batches[0].Records)
	require.Len(t, items, 2)
	require.Equal(t, map[string]any{
		"trace_id":       testTraceHex,
		"span_id":        testSpanHex,
		"name":           "POST /orders",
		"kind":           "SERVER",
		"status":         "ERROR",
		"status_message": "SQLTimeoutException",
		"start_us":       float64(testTimeNS / 1000),
		"duration_us":    float64(53456),
		"attrs": map[string]any{
			"http.method":      "POST",
			"http.status_code": float64(500),
		},
	}, items[0])
	require.Equal(t, "db.query", items[1]["name"])
	require.Equal(t, "CLIENT", items[1]["kind"])
	require.Equal(t, testSpanHex, items[1]["parent_span_id"])
	require.NotContains(t, items[1], "status", "an unspecified status is omitted so it defaults to UNSET")
	require.EqualValues(t, 40000, items[1]["duration_us"])

	// Missing start/end yields items the normalizer rejects.
	bad := &collectortrace.ExportTraceServiceRequest{ResourceSpans: []*tracev1.ResourceSpans{{
		Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{kv("service.name", strVal("svc"))}},
		ScopeSpans: []*tracev1.ScopeSpans{{Spans: []*tracev1.Span{{
			TraceId: hexToBytes(t, testTraceHex), SpanId: hexToBytes(t, testSpanHex), Name: "x",
			StartTimeUnixNano: 10, EndTimeUnixNano: 5, // end before start
		}}}},
	}}}
	batches, _, perr = TranslateTraces(bad, domain.DefaultLimits())
	require.Nil(t, perr)
	item := decodeItems(t, batches[0].Records)[0]
	require.NotContains(t, item, "duration_us")

	_, _, perr = TranslateTraces(&collectortrace.ExportTraceServiceRequest{}, domain.DefaultLimits())
	require.NotNil(t, perr)
	require.Equal(t, domain.CodeMissingResource, perr.Code)
}

func TestTranslateSpanKindAndStatus(t *testing.T) {
	require.Nil(t, kindName(tracev1.Span_SPAN_KIND_UNSPECIFIED))
	require.Equal(t, "INTERNAL", *kindName(tracev1.Span_SPAN_KIND_INTERNAL))
	require.Equal(t, "SERVER", *kindName(tracev1.Span_SPAN_KIND_SERVER))
	require.Equal(t, "CLIENT", *kindName(tracev1.Span_SPAN_KIND_CLIENT))
	require.Equal(t, "PRODUCER", *kindName(tracev1.Span_SPAN_KIND_PRODUCER))
	require.Equal(t, "CONSUMER", *kindName(tracev1.Span_SPAN_KIND_CONSUMER))

	require.Nil(t, statusName(tracev1.Status_STATUS_CODE_UNSET))
	require.Equal(t, "OK", *statusName(tracev1.Status_STATUS_CODE_OK))
	require.Equal(t, "ERROR", *statusName(tracev1.Status_STATUS_CODE_ERROR))
}

func TestNanoToUS(t *testing.T) {
	require.Nil(t, nanoToUS(0))
	require.EqualValues(t, 1_735_689_600_000_000, *nanoToUS(testTimeNS))
	require.EqualValues(t, testTimeNS/1000+1, *nanoToUS(testTimeNS + 1000))
}
