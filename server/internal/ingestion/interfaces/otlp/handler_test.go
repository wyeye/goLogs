package otlp

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	collectorlogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/wyeye/goLogs/server/internal/ingestion/application"
	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/internal/ingestion/internal/testfakes"
	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

var testNow = time.UnixMicro(int64(testTimeNS / 1000)).UTC()

type env struct {
	t      *testing.T
	auth   *testfakes.Auth
	buf    *testfakes.Buffer
	svc    *application.Service
	srv    *httptest.Server
	client *http.Client
}

func newEnv(t *testing.T) *env { return newEnvWith(t, nil, nil) }

// newEnvWith builds the test environment, letting a test override the service
// configuration and/or dependencies (e.g. a usage sink recorder).
func newEnvWith(t *testing.T, cfgFn func(*application.Config), depsFn func(*application.Deps)) *env {
	t.Helper()
	clock := kernel.NewFakeClock(testNow)
	snow, err := kernel.NewSnowflake(5)
	require.NoError(t, err)
	e := &env{
		t:    t,
		auth: &testfakes.Auth{Identity: domain.AppIdentity{AppID: 9, AppName: "acme"}},
		buf:  testfakes.NewBuffer(4),
	}
	deps := application.Deps{
		Auth:    e.auth,
		Buffer:  e.buf,
		IDs:     snow,
		Clock:   clock,
		Deduper: testfakes.NewDeduper(),
	}
	if depsFn != nil {
		depsFn(&deps)
	}
	cfg := application.Config{}
	if cfgFn != nil {
		cfgFn(&cfg)
	}
	svc, err := application.NewService(cfg, deps)
	require.NoError(t, err)
	e.svc = svc
	mux := http.NewServeMux()
	NewHandler(svc).Routes(mux)
	e.srv = httptest.NewServer(mux)
	t.Cleanup(e.srv.Close)
	e.client = e.srv.Client()
	return e
}

func (e *env) post(path string, body []byte, contentType string, headers map[string]string) (*http.Response, []byte) {
	e.t.Helper()
	req, err := http.NewRequest(http.MethodPost, e.srv.URL+path, bytes.NewReader(body))
	require.NoError(e.t, err)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("Authorization", "Bearer "+testfakes.Key)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req)
	require.NoError(e.t, err)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	require.NoError(e.t, err)
	return resp, out
}

// logsRequest builds an OTLP logs export with the standard resource.
func logsRequest(records ...*logsv1.LogRecord) *collectorlogs.ExportLogsServiceRequest {
	return &collectorlogs.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			Resource:  logResource(),
			ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: records}},
		}},
	}
}

// recordsFromEntries decodes the buffer payloads of the log kind.
func recordsFromEntries(t *testing.T, e *env) []logdomain.LogRecord {
	t.Helper()
	var out []logdomain.LogRecord
	for _, entry := range e.buf.Entries() {
		for _, line := range strings.Split(strings.TrimSuffix(string(entry.Payload), "\n"), "\n") {
			if line == "" {
				continue
			}
			var r logdomain.LogRecord
			require.NoError(t, json.Unmarshal([]byte(line), &r))
			out = append(out, r)
		}
	}
	return out
}

func TestServeLogsProtobuf(t *testing.T) {
	e := newEnv(t)
	req := logsRequest(
		&logsv1.LogRecord{
			TimeUnixNano:   testTimeNS,
			SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_ERROR,
			Body:           strVal("create order failed"),
			TraceId:        hexToBytes(t, testTraceHex),
			SpanId:         hexToBytes(t, testSpanHex),
			Attributes: []*commonv1.KeyValue{
				kv("http.method", strVal("POST")),
				kv("exception.type", strVal("SQLTimeoutException")),
				kv("exception.message", strVal("query timed out")),
				kv("code.filepath", strVal("OrderService.java")),
				kv("code.lineno", intVal(142)),
			},
		},
		&logsv1.LogRecord{
			TimeUnixNano:   testTimeNS,
			SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_INFO,
			Body:           strVal("second"),
		},
	)
	body, err := proto.Marshal(req)
	require.NoError(t, err)

	resp, out := e.post("/v1/logs", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "application/x-protobuf", resp.Header.Get("Content-Type"))
	var exportResp collectorlogs.ExportLogsServiceResponse
	require.NoError(t, proto.Unmarshal(out, &exportResp))
	require.Nil(t, exportResp.GetPartialSuccess())

	recs := recordsFromEntries(t, e)
	require.Len(t, recs, 2)
	require.Equal(t, "order-svc", recs[0].Service)
	require.Equal(t, "pod-1", recs[0].Instance)
	require.Equal(t, kernel.LevelError, recs[0].Level)
	require.Equal(t, "create order failed", recs[0].Msg)
	require.Equal(t, int64(testTimeNS/1000), recs[0].TsUS)
	require.Equal(t, kernel.TraceID(testTraceHex), recs[0].TraceID)
	require.Equal(t, kernel.SpanID(testSpanHex), recs[0].SpanID)
	require.Equal(t, "POST", recs[0].Fields["http.method"])
	require.Equal(t, "SQLTimeoutException", recs[0].Error.Type)
	require.Equal(t, "query timed out", recs[0].Error.Message)
	require.Equal(t, "OrderService.java:142", recs[0].Caller)
	require.NotContains(t, recs[0].Fields, "code.filepath")
	require.NotContains(t, recs[0].Fields, "exception.type")
	require.Equal(t, kernel.LevelInfo, recs[1].Level)
	require.NotZero(t, recs[0].ID)

	// The same request with Content-Type application/json answers in JSON.
	jsonBody, err := protojson.Marshal(req)
	require.NoError(t, err)
	resp, out = e.post("/v1/logs", jsonBody, "application/json", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "application/json", resp.Header.Get("Content-Type"))
	var asMap map[string]any
	require.NoError(t, json.Unmarshal(out, &asMap))
	require.Empty(t, asMap, "a fully accepted export has an empty response")
	require.Len(t, recordsFromEntries(t, e), 4)
}

// TestServeLogsExporterRetryIsIdempotent is the R1-008 regression test: OTLP has
// no batch id, so the ACL derives one from the request body; an exporter retry of
// the very same export must not duplicate the records.
func TestServeLogsExporterRetryIsIdempotent(t *testing.T) {
	e := newEnv(t)
	body, err := proto.Marshal(logsRequest(
		&logsv1.LogRecord{TimeUnixNano: testTimeNS, SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_INFO, Body: strVal("retry-me")},
	))
	require.NoError(t, err)

	resp, _ := e.post("/v1/logs", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Len(t, recordsFromEntries(t, e), 1)

	// The exporter retries after a network timeout: same bytes, same ids.
	resp, _ = e.post("/v1/logs", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Len(t, recordsFromEntries(t, e), 1, "a retried export must not duplicate records")

	// A different export is still accepted.
	other, err := proto.Marshal(logsRequest(
		&logsv1.LogRecord{TimeUnixNano: testTimeNS, SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_INFO, Body: strVal("other")},
	))
	require.NoError(t, err)
	resp, _ = e.post("/v1/logs", other, "application/x-protobuf", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Len(t, recordsFromEntries(t, e), 2)
}

// TestRequestBatchIDDerivation checks the derived id shape and the header
// override.
func TestRequestBatchIDDerivation(t *testing.T) {
	body := []byte("payload")
	id0 := requestBatchID("", body, 0)
	id1 := requestBatchID("", body, 1)
	require.NotEqual(t, id0, id1, "the translated batches of one request need distinct ids")
	require.Equal(t, id0, requestBatchID("", body, 0), "derivation is deterministic")
	require.Nil(t, domain.ValidateBatchID(id0))
	require.Nil(t, domain.ValidateBatchID(id1))
	require.Equal(t, "client-id", requestBatchID("client-id", body, 0), "an explicit header wins")
}

func TestServeLogsGzip(t *testing.T) {
	e := newEnv(t)
	body, err := proto.Marshal(logsRequest(&logsv1.LogRecord{
		TimeUnixNano: testTimeNS, SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_INFO, Body: strVal("zipped"),
	}))
	require.NoError(t, err)
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, err = zw.Write(body)
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	resp, _ := e.post("/v1/logs", buf.Bytes(), "application/x-protobuf", map[string]string{"Content-Encoding": "gzip"})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	recs := recordsFromEntries(t, e)
	require.Len(t, recs, 1)
	require.Equal(t, "zipped", recs[0].Msg)
}

func TestServeLogsPartialSuccess(t *testing.T) {
	e := newEnv(t)
	req := logsRequest(
		&logsv1.LogRecord{TimeUnixNano: testTimeNS, SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_INFO, Body: strVal("ok")},
		// No timestamp at all -> invalid_ts.
		&logsv1.LogRecord{SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_INFO, Body: strVal("no time")},
	)
	req.ResourceLogs = append(req.ResourceLogs, &logsv1.ResourceLogs{
		// No service.name -> the whole group is rejected.
		Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{kv("host.name", strVal("n1"))}},
		ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{
			{TimeUnixNano: testTimeNS, Body: strVal("a")},
			{TimeUnixNano: testTimeNS, Body: strVal("b")},
		}}},
	})
	body, err := proto.Marshal(req)
	require.NoError(t, err)
	resp, out := e.post("/v1/logs", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var exportResp collectorlogs.ExportLogsServiceResponse
	require.NoError(t, proto.Unmarshal(out, &exportResp))
	require.Equal(t, int64(3), exportResp.GetPartialSuccess().GetRejectedLogRecords())
	require.Contains(t, exportResp.GetPartialSuccess().GetErrorMessage(), "invalid_ts=1")
	require.Contains(t, exportResp.GetPartialSuccess().GetErrorMessage(), "missing_resource=2")
	require.Len(t, recordsFromEntries(t, e), 1)
}

func TestServeLogsErrors(t *testing.T) {
	e := newEnv(t)
	body, err := proto.Marshal(logsRequest(&logsv1.LogRecord{TimeUnixNano: testTimeNS, Body: strVal("x")}))
	require.NoError(t, err)

	// Missing bearer token.
	req, err := http.NewRequest(http.MethodPost, e.srv.URL+"/v1/logs", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-protobuf")
	resp, err := e.client.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	// Unsupported content type.
	resp, out := e.post("/v1/logs", body, "text/plain", nil)
	require.Equal(t, http.StatusUnsupportedMediaType, resp.StatusCode)
	var errResp struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeUnsupportedEncoding, errResp.Error.Code)

	// Malformed protobuf.
	resp, out = e.post("/v1/logs", []byte{0xff, 0x01, 0x02}, "application/x-protobuf", nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeInvalidJSON, errResp.Error.Code)

	// Malformed JSON.
	resp, out = e.post("/v1/logs", []byte("{"), "application/json", nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeInvalidJSON, errResp.Error.Code)

	// A request with no resource groups cannot be attributed.
	resp, out = e.post("/v1/logs", nil, "application/x-protobuf", nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeMissingResource, errResp.Error.Code)
}

func TestServeTraces(t *testing.T) {
	e := newEnv(t)
	req := &collectortrace.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource: logResource(),
			ScopeSpans: []*tracev1.ScopeSpans{{Spans: []*tracev1.Span{{
				TraceId:           hexToBytes(t, testTraceHex),
				SpanId:            hexToBytes(t, testSpanHex),
				Name:              "POST /orders",
				Kind:              tracev1.Span_SPAN_KIND_SERVER,
				StartTimeUnixNano: testTimeNS,
				EndTimeUnixNano:   testTimeNS + 53_456_000,
				Status:            &tracev1.Status{Code: tracev1.Status_STATUS_CODE_ERROR, Message: "boom"},
				Attributes:        []*commonv1.KeyValue{kv("http.method", strVal("POST"))},
			}}}},
		}},
	}
	body, err := proto.Marshal(req)
	require.NoError(t, err)
	resp, out := e.post("/v1/traces", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var exportResp collectortrace.ExportTraceServiceResponse
	require.NoError(t, proto.Unmarshal(out, &exportResp))
	require.Nil(t, exportResp.GetPartialSuccess())

	entries := e.buf.Entries()
	require.Len(t, entries, 1)
	require.Equal(t, buffer.KindSpan, entries[0].Kind)
	require.Equal(t, 1, entries[0].Count)
	var sp map[string]any
	line := strings.TrimSuffix(string(entries[0].Payload), "\n")
	require.NoError(t, json.Unmarshal([]byte(line), &sp))
	require.Equal(t, "SERVER", sp["kind"])
	require.Equal(t, "ERROR", sp["status"])
	require.Equal(t, "boom", sp["status_message"])
	require.Equal(t, float64(53456), sp["duration_us"])
	require.Equal(t, "order-svc", sp["service"])

	// The same export sent as OTLP JSON is accepted and answered in JSON.
	jsonBody, err := protojson.Marshal(req)
	require.NoError(t, err)
	resp, out = e.post("/v1/traces", jsonBody, "application/json", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "application/json", resp.Header.Get("Content-Type"))
	var jsonResp map[string]any
	require.NoError(t, json.Unmarshal(out, &jsonResp))
	require.Empty(t, jsonResp)
	require.Len(t, e.buf.Entries(), 2)
	require.Equal(t, 1, e.buf.Entries()[1].Count)

	// Partial success for invalid spans.
	badReq := &collectortrace.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource: logResource(),
			ScopeSpans: []*tracev1.ScopeSpans{{Spans: []*tracev1.Span{{
				TraceId: hexToBytes(t, testTraceHex), SpanId: hexToBytes(t, testSpanHex), Name: "x",
				StartTimeUnixNano: testTimeNS, EndTimeUnixNano: testTimeNS, // zero duration is fine
				Status: &tracev1.Status{Code: tracev1.Status_STATUS_CODE_UNSET},
			}}}},
		}},
	}
	body, err = proto.Marshal(badReq)
	require.NoError(t, err)
	resp, _ = e.post("/v1/traces", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Len(t, e.buf.Entries(), 3)
}

// resourceLogs builds one OTLP resource group with the given service.name and
// records (an empty service omits the attribute).
func resourceLogs(service string, records ...*logsv1.LogRecord) *logsv1.ResourceLogs {
	var attrs []*commonv1.KeyValue
	if service != "" {
		attrs = append(attrs, kv("service.name", strVal(service)))
	}
	attrs = append(attrs, kv("service.instance.id", strVal("pod-1")))
	return &logsv1.ResourceLogs{
		Resource:  &resourcev1.Resource{Attributes: attrs},
		ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: records}},
	}
}

func infoRecord(msg string) *logsv1.LogRecord {
	return &logsv1.LogRecord{
		TimeUnixNano:   testTimeNS,
		SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_INFO,
		Body:           strVal(msg),
	}
}

// TestServeLogsHeaderBatchIDStoresEveryResource is the HI-01 regression test: an
// export carrying several resources and an X-Golog-Batch-Id header must store
// every translated batch. Deriving the same id for all of them made every batch
// after the first hit the dedupe marker and get dropped with a 200.
func TestServeLogsHeaderBatchIDStoresEveryResource(t *testing.T) {
	e := newEnv(t)
	req := &collectorlogs.ExportLogsServiceRequest{ResourceLogs: []*logsv1.ResourceLogs{
		resourceLogs("svc-a", infoRecord("a1"), infoRecord("a2")),
		resourceLogs("svc-b", infoRecord("b1")),
	}}
	body, err := proto.Marshal(req)
	require.NoError(t, err)
	headers := map[string]string{"X-Golog-Batch-Id": "export-1"}

	resp, out := e.post("/v1/logs", body, "application/x-protobuf", headers)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var exportResp collectorlogs.ExportLogsServiceResponse
	require.NoError(t, proto.Unmarshal(out, &exportResp))
	require.Nil(t, exportResp.GetPartialSuccess())

	recs := recordsFromEntries(t, e)
	require.Len(t, recs, 3, "both resources must be stored")
	services := map[string]int{}
	for _, r := range recs {
		services[r.Service]++
	}
	require.Equal(t, map[string]int{"svc-a": 2, "svc-b": 1}, services)

	// The retry of the same export is still idempotent.
	resp, _ = e.post("/v1/logs", body, "application/x-protobuf", headers)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Len(t, recordsFromEntries(t, e), 3)
}

// TestRequestBatchIDMixesIndexWithHeader is the HI-01 regression test for the id
// derivation itself: an explicit header only wins for the first translated batch.
func TestRequestBatchIDMixesIndexWithHeader(t *testing.T) {
	body := []byte("payload")
	require.Equal(t, "client-id", requestBatchID("client-id", body, 0))
	for _, idx := range []int{1, 2, 17} {
		id := requestBatchID("client-id", body, idx)
		require.NotEqual(t, "client-id", id)
		require.Nil(t, domain.ValidateBatchID(id))
	}
	require.NotEqual(t, requestBatchID("client-id", body, 1), requestBatchID("client-id", body, 2))

	// A header at the length limit has no room for the suffix; the derived id
	// must still fit the protocol limit and stay distinct per batch.
	long := strings.Repeat("a", domain.MaxBatchIDLen)
	first := requestBatchID(long, body, 0)
	require.Equal(t, long, first)
	second := requestBatchID(long, body, 1)
	require.NotEqual(t, first, second)
	require.LessOrEqual(t, len(second), domain.MaxBatchIDLen)
	require.Nil(t, domain.ValidateBatchID(second))
}

// TestServeLogsRejectsInvalidResource is the HI-02 regression test: a resource
// that fails the native resource rules (charset, "." / "..", length) must be
// counted in partial_success and never stored.
func TestServeLogsRejectsInvalidResource(t *testing.T) {
	e := newEnv(t)
	req := &collectorlogs.ExportLogsServiceRequest{ResourceLogs: []*logsv1.ResourceLogs{
		resourceLogs("order-svc", infoRecord("ok")),
		resourceLogs("..", infoRecord("escape-1"), infoRecord("escape-2")),
		resourceLogs("bad service", infoRecord("space")),
		resourceLogs(strings.Repeat("x", domain.DefaultMaxServiceNameBytes+1), infoRecord("long")),
	}}
	body, err := proto.Marshal(req)
	require.NoError(t, err)
	resp, out := e.post("/v1/logs", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var exportResp collectorlogs.ExportLogsServiceResponse
	require.NoError(t, proto.Unmarshal(out, &exportResp))
	require.Equal(t, int64(4), exportResp.GetPartialSuccess().GetRejectedLogRecords())
	require.Contains(t, exportResp.GetPartialSuccess().GetErrorMessage(), "invalid_resource=4")

	recs := recordsFromEntries(t, e)
	require.Len(t, recs, 1)
	require.Equal(t, "order-svc", recs[0].Service)
}

// TestAdmissionTicketHeldUntilExportProcessed is the M3 regression test: the
// in-flight budget must stay reserved while the translated batches are appended,
// not only while the body is decoded.
func TestAdmissionTicketHeldUntilExportProcessed(t *testing.T) {
	e := newEnvWith(t, func(c *application.Config) { c.MaxInflightBytes = 1 << 20 }, nil)
	e.buf.AppendGate = make(chan struct{})
	e.buf.AppendRunning = make(chan struct{}, 1)

	body, err := proto.Marshal(logsRequest(infoRecord("blocked")))
	require.NoError(t, err)

	done := make(chan struct{})
	go func() {
		defer close(done)
		req, rerr := http.NewRequest(http.MethodPost, e.srv.URL+"/v1/logs", bytes.NewReader(body))
		if rerr != nil {
			return
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("Authorization", "Bearer "+testfakes.Key)
		resp, rerr := e.client.Do(req)
		if rerr == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	<-e.buf.AppendRunning
	require.Positive(t, e.svc.InflightBytes(),
		"the admission ticket must still be held while the export is processed")
	close(e.buf.AppendGate)
	<-done
	require.Zero(t, e.svc.InflightBytes(), "the ticket must be released after the export finished")
}

// usageRecorder collects the usage deltas of the ingestion service.
type usageRecorder struct {
	mu     sync.Mutex
	deltas []domain.UsageDelta
}

func (u *usageRecorder) Record(d domain.UsageDelta) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.deltas = append(u.deltas, d)
}

func (u *usageRecorder) all() []domain.UsageDelta {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]domain.UsageDelta(nil), u.deltas...)
}

// TestServeLogsSplitsBytesAcrossResources is the N-11 regression test: the
// request size is split over the translated batches in proportion to their
// record count, so every service's usage is charged and refunds are non-zero.
func TestServeLogsSplitsBytesAcrossResources(t *testing.T) {
	usage := &usageRecorder{}
	e := newEnvWith(t, nil, func(d *application.Deps) { d.Usage = usage })
	req := &collectorlogs.ExportLogsServiceRequest{ResourceLogs: []*logsv1.ResourceLogs{
		resourceLogs("svc-a", infoRecord("a1"), infoRecord("a2")),
		resourceLogs("svc-b", infoRecord("b1")),
	}}
	body, err := proto.Marshal(req)
	require.NoError(t, err)
	resp, _ := e.post("/v1/logs", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	byService := map[string]int64{}
	for _, d := range usage.all() {
		byService[d.Service] += d.Bytes
	}
	require.Len(t, byService, 2)
	total := int64(len(body))
	require.Equal(t, total, byService["svc-a"]+byService["svc-b"], "the shares must sum to the request size")
	require.Positive(t, byService["svc-b"], "the second resource must not be charged 0 bytes")
	require.Equal(t, total*2/3, byService["svc-a"])
	require.Equal(t, total-total*2/3, byService["svc-b"])
}

// TestSplitBytes checks the proportional split for edge cases.
func TestSplitBytes(t *testing.T) {
	require.Empty(t, splitBytes(100, nil))
	require.Equal(t, []int64{100}, splitBytes(100, []int{0}))
	require.Equal(t, []int64{100, 0}, splitBytes(100, []int{5, 0}))
	shares := splitBytes(10, []int{1, 1, 1})
	require.Equal(t, []int64{3, 3, 4}, shares)
	require.EqualValues(t, 10, shares[0]+shares[1]+shares[2])
	require.Equal(t, []int64{0, 0}, splitBytes(0, []int{1, 1}))
}

// TestServeLogsRecordCountLimitBeforeTranslation covers the P0 OOM guard: a
// request whose total/per-resource record count exceeds MaxRecordsPerBatch is
// rejected with 413 before any record is translated/marshalled or enqueued.
func TestServeLogsRecordCountLimitBeforeTranslation(t *testing.T) {
	e := newEnvWith(t, func(c *application.Config) { c.Limits.MaxRecordsPerBatch = 2 }, nil)

	// Three records in one resource -> 413.
	body, err := proto.Marshal(logsRequest(infoRecord("a"), infoRecord("b"), infoRecord("c")))
	require.NoError(t, err)
	resp, out := e.post("/v1/logs", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	var errResp struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(out, &errResp))
	require.Equal(t, domain.CodeBatchTooLarge, errResp.Error.Code)
	require.Empty(t, e.buf.Entries(), "an over-limit export must not enqueue any batch")

	// Total across resources also counts toward the limit: 2 + 1 = 3 > 2.
	multi := &collectorlogs.ExportLogsServiceRequest{ResourceLogs: []*logsv1.ResourceLogs{
		resourceLogs("svc-a", infoRecord("a1"), infoRecord("a2")),
		resourceLogs("svc-b", infoRecord("b1")),
	}}
	body, err = proto.Marshal(multi)
	require.NoError(t, err)
	resp, _ = e.post("/v1/logs", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	require.Empty(t, e.buf.Entries())

	// The same limit applies to traces.
	traceReq := &collectortrace.ExportTraceServiceRequest{ResourceSpans: []*tracev1.ResourceSpans{{
		Resource: logResource(),
		ScopeSpans: []*tracev1.ScopeSpans{{Spans: []*tracev1.Span{
			{TraceId: hexToBytes(t, testTraceHex), SpanId: hexToBytes(t, testSpanHex), Name: "1"},
			{TraceId: hexToBytes(t, testTraceHex), SpanId: hexToBytes(t, testSpanHex), Name: "2"},
			{TraceId: hexToBytes(t, testTraceHex), SpanId: hexToBytes(t, testSpanHex), Name: "3"},
		}}},
	}}}
	body, err = proto.Marshal(traceReq)
	require.NoError(t, err)
	resp, _ = e.post("/v1/traces", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	require.Empty(t, e.buf.Entries())
}

// TestServeLogsRejectsExcessiveNestingAndDuplicateAttributes covers the OTLP
// AnyValue depth/size and duplicate-attribute protections.
func TestServeLogsRejectsExcessiveNestingAndDuplicateAttributes(t *testing.T) {
	e := newEnv(t)

	// Deeply nested AnyValue array chain (> maxOTLPNestingDepth) -> 400.
	nested := strVal("leaf")
	for i := 0; i < maxOTLPNestingDepth+3; i++ {
		nested = arrayVal(nested)
	}
	rec := infoRecord("deep")
	rec.Body = nested
	body, err := proto.Marshal(logsRequest(rec))
	require.NoError(t, err)
	resp, out := e.post("/v1/logs", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Contains(t, string(out), domain.CodeInvalidEncoding)
	require.Empty(t, e.buf.Entries())

	// Duplicate attribute keys -> 400.
	rec = infoRecord("dup")
	rec.Attributes = []*commonv1.KeyValue{kv("dupkey", strVal("1")), kv("dupkey", strVal("2"))}
	body, err = proto.Marshal(logsRequest(rec))
	require.NoError(t, err)
	resp, out = e.post("/v1/logs", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Contains(t, string(out), "duplicate attribute")
	require.Empty(t, e.buf.Entries())

	// A hostile nested key/value list with too many entries -> 400.
	items := make([]*commonv1.KeyValue, maxOTLPCollectionItems+1)
	for i := range items {
		items[i] = kv("k", intVal(int64(i)))
	}
	rec = infoRecord("wide")
	rec.Body = kvListVal(items...)
	body, err = proto.Marshal(logsRequest(rec))
	require.NoError(t, err)
	resp, _ = e.post("/v1/logs", body, "application/x-protobuf", nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Empty(t, e.buf.Entries())
}
