// Package otlp is the anti-corruption layer for OTLP/HTTP ingestion
// (docs/protocol.md §8). It translates OTLP logs and traces into the native
// request model and feeds them through the same application use case as the
// native endpoints, so validation, normalization, quota and buffering behave
// identically.
package otlp

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"

	collectorlogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Attribute keys used by the protocol mapping (docs/protocol.md §8).
const (
	attrServiceName           = "service.name"
	attrServiceInstanceID     = "service.instance.id"
	attrServiceVersion        = "service.version"
	attrDeploymentEnvironment = "deployment.environment"
	attrDeploymentEnvName     = "deployment.environment.name"
	attrHostName              = "host.name"
	attrTelemetrySDKLanguage  = "telemetry.sdk.language"
	attrTelemetrySDKName      = "telemetry.sdk.name"
	attrTelemetrySDKVersion   = "telemetry.sdk.version"
	attrExceptionType         = "exception.type"
	attrExceptionMessage      = "exception.message"
	attrExceptionStacktrace   = "exception.stacktrace"
	attrCodeFilepath          = "code.filepath"
	attrCodeLineno            = "code.lineno"
)

// Rejection reasons reported in the OTLP partial-success message for whole
// resources that could not be translated (docs/protocol.md §8).
const (
	reasonMissingResource = "missing_resource"
	reasonInvalidResource = "invalid_resource"
)

// Bounds on OTLP AnyValue nesting/widths and attribute maps. OTLP bypasses the
// native JSON decoder, so these keep a malicious payload from turning into
// unbounded recursion or memory amplification during translation.
const (
	maxOTLPNestingDepth     = 32
	maxOTLPValueNodes       = 10_000
	maxOTLPCollectionItems  = 1024
	maxOTLPAttributesPerRec = 1024
)

// logResourcePlan is one validated resource group ready to be translated. It
// holds only the resource metadata and record count, never the translated JSON
// records, so the handler can translate and enqueue one batch at a time.
type logResourcePlan struct {
	rl       *logsv1.ResourceLogs
	resource domain.Resource
	records  int
}

// traceResourcePlan is the span counterpart of logResourcePlan.
type traceResourcePlan struct {
	rs       *tracev1.ResourceSpans
	resource domain.Resource
	records  int
}

// planLogs validates the request-level shape, enforces the record-count limit
// before any record is marshalled and returns one plan per accepted resource.
func planLogs(req *collectorlogs.ExportLogsServiceRequest, lim domain.Limits) ([]logResourcePlan, map[string]int, *domain.ProtocolError) {
	if req == nil || len(req.GetResourceLogs()) == 0 {
		return nil, nil, domain.BadRequest(domain.CodeMissingResource, "OTLP request has no resourceLogs")
	}
	maxRecords := lim.WithDefaults().MaxRecordsPerBatch
	total := 0
	counts := make([]int, len(req.GetResourceLogs()))
	for i, rl := range req.GetResourceLogs() {
		n := 0
		for _, sl := range rl.GetScopeLogs() {
			n += len(sl.GetLogRecords())
		}
		counts[i] = n
		total += n
		if n > maxRecords || total > maxRecords {
			return nil, nil, domain.TooLarge(domain.CodeBatchTooLarge,
				"OTLP logs export has %d records in one request/resource, limit is %d", total, maxRecords)
		}
	}
	plans := make([]logResourcePlan, 0, len(req.GetResourceLogs()))
	var rejected map[string]int
	for i, rl := range req.GetResourceLogs() {
		attrs := rl.GetResource().GetAttributes()
		if err := validateOTLPAttributes("resource", attrs); err != nil {
			return nil, rejected, domain.BadRequest(domain.CodeInvalidEncoding, "%v", err)
		}
		res, reason := translateResource(attrs, lim)
		if reason != "" {
			if counts[i] > 0 {
				if rejected == nil {
					rejected = make(map[string]int, 2)
				}
				rejected[reason] += counts[i]
			}
			continue
		}
		plans = append(plans, logResourcePlan{rl: rl, resource: res, records: counts[i]})
	}
	return plans, rejected, nil
}

// planTraces is the span counterpart of planLogs.
func planTraces(req *collectortrace.ExportTraceServiceRequest, lim domain.Limits) ([]traceResourcePlan, map[string]int, *domain.ProtocolError) {
	if req == nil || len(req.GetResourceSpans()) == 0 {
		return nil, nil, domain.BadRequest(domain.CodeMissingResource, "OTLP request has no resourceSpans")
	}
	maxRecords := lim.WithDefaults().MaxRecordsPerBatch
	total := 0
	counts := make([]int, len(req.GetResourceSpans()))
	for i, rs := range req.GetResourceSpans() {
		n := 0
		for _, ss := range rs.GetScopeSpans() {
			n += len(ss.GetSpans())
		}
		counts[i] = n
		total += n
		if n > maxRecords || total > maxRecords {
			return nil, nil, domain.TooLarge(domain.CodeBatchTooLarge,
				"OTLP traces export has %d records in one request/resource, limit is %d", total, maxRecords)
		}
	}
	plans := make([]traceResourcePlan, 0, len(req.GetResourceSpans()))
	var rejected map[string]int
	for i, rs := range req.GetResourceSpans() {
		attrs := rs.GetResource().GetAttributes()
		if err := validateOTLPAttributes("resource", attrs); err != nil {
			return nil, rejected, domain.BadRequest(domain.CodeInvalidEncoding, "%v", err)
		}
		res, reason := translateResource(attrs, lim)
		if reason != "" {
			if counts[i] > 0 {
				if rejected == nil {
					rejected = make(map[string]int, 2)
				}
				rejected[reason] += counts[i]
			}
			continue
		}
		plans = append(plans, traceResourcePlan{rs: rs, resource: res, records: counts[i]})
	}
	return plans, rejected, nil
}

// translateLogPlan translates one planned resource group into a native batch.
func translateLogPlan(p logResourcePlan) (*domain.LogBatch, *domain.ProtocolError) {
	records := make([]json.RawMessage, 0, p.records)
	for _, sl := range p.rl.GetScopeLogs() {
		for _, lr := range sl.GetLogRecords() {
			if err := validateLogRecordShape(lr); err != nil {
				return nil, domain.BadRequest(domain.CodeInvalidEncoding, "%v", err)
			}
			raw, err := json.Marshal(translateLogRecord(lr))
			if err != nil {
				return nil, domain.BadRequest(domain.CodeInvalidEncoding,
					"translating OTLP log record: %v", err)
			}
			records = append(records, raw)
		}
	}
	return &domain.LogBatch{Version: 1, Resource: p.resource, Records: records}, nil
}

// translateTracePlan translates one planned resource group into a native span
// batch.
func translateTracePlan(p traceResourcePlan) (*domain.SpanBatch, *domain.ProtocolError) {
	records := make([]json.RawMessage, 0, p.records)
	for _, ss := range p.rs.GetScopeSpans() {
		for _, sp := range ss.GetSpans() {
			if err := validateSpanShape(sp); err != nil {
				return nil, domain.BadRequest(domain.CodeInvalidEncoding, "%v", err)
			}
			raw, err := json.Marshal(translateSpan(sp))
			if err != nil {
				return nil, domain.BadRequest(domain.CodeInvalidEncoding,
					"translating OTLP span: %v", err)
			}
			records = append(records, raw)
		}
	}
	return &domain.SpanBatch{Version: 1, Resource: p.resource, Records: records}, nil
}

// TranslateLogs converts one OTLP logs export into native log batches: one
// batch per target service, so an OTLP request carrying several resources stays
// split by service. Records of a resource without a usable `service.name` are
// reported as rejected, keyed by reason (docs/protocol.md §8).
//
// The HTTP handler uses planLogs/translateLogPlan to process and enqueue one
// batch at a time; TranslateLogs is the compatible collecting form for callers
// that need the whole result (tests and small tools).
func TranslateLogs(req *collectorlogs.ExportLogsServiceRequest, lim domain.Limits) (batches []*domain.LogBatch, rejected map[string]int, perr *domain.ProtocolError) {
	plans, rejected, perr := planLogs(req, lim)
	if perr != nil {
		return nil, rejected, perr
	}
	batches = make([]*domain.LogBatch, 0, len(plans))
	for _, p := range plans {
		b, perr := translateLogPlan(p)
		if perr != nil {
			return nil, rejected, perr
		}
		batches = append(batches, b)
	}
	return batches, rejected, nil
}

// TranslateTraces converts one OTLP traces export into native span batches, one
// per target service. The HTTP handler uses planTraces/translateTracePlan for
// streamed per-batch processing.
func TranslateTraces(req *collectortrace.ExportTraceServiceRequest, lim domain.Limits) (batches []*domain.SpanBatch, rejected map[string]int, perr *domain.ProtocolError) {
	plans, rejected, perr := planTraces(req, lim)
	if perr != nil {
		return nil, rejected, perr
	}
	batches = make([]*domain.SpanBatch, 0, len(plans))
	for _, p := range plans {
		b, perr := translateTracePlan(p)
		if perr != nil {
			return nil, rejected, perr
		}
		batches = append(batches, b)
	}
	return batches, rejected, nil
}

// validateOTLPAttributes bounds one attribute list and rejects duplicate keys
// (OTLP attribute maps are keyed by name; duplicates are malformed input).
func validateOTLPAttributes(scope string, attrs []*commonv1.KeyValue) error {
	if len(attrs) > maxOTLPAttributesPerRec {
		return fmt.Errorf("OTLP %s has %d attributes, limit is %d", scope, len(attrs), maxOTLPAttributesPerRec)
	}
	seen := make(map[string]struct{}, len(attrs))
	nodes := 0
	for _, kv := range attrs {
		if kv == nil {
			continue
		}
		key := kv.GetKey()
		if _, dup := seen[key]; dup {
			return fmt.Errorf("OTLP %s has duplicate attribute key %q", scope, key)
		}
		seen[key] = struct{}{}
		if err := validateAnyValue(kv.GetValue(), 1, &nodes); err != nil {
			return fmt.Errorf("OTLP %s attribute %q: %w", scope, key, err)
		}
	}
	return nil
}

func validateLogRecordShape(lr *logsv1.LogRecord) error {
	if lr == nil {
		return nil
	}
	nodes := 0
	if err := validateAnyValue(lr.GetBody(), 1, &nodes); err != nil {
		return fmt.Errorf("OTLP log body: %w", err)
	}
	return validateOTLPAttributes("log record", lr.GetAttributes())
}

func validateSpanShape(sp *tracev1.Span) error {
	if sp == nil {
		return nil
	}
	return validateOTLPAttributes("span", sp.GetAttributes())
}

// validateAnyValue walks an OTLP AnyValue with hard depth/size/node budgets.
func validateAnyValue(v *commonv1.AnyValue, depth int, nodes *int) error {
	if v == nil {
		return nil
	}
	if depth > maxOTLPNestingDepth {
		return fmt.Errorf("nesting depth exceeds %d", maxOTLPNestingDepth)
	}
	*nodes++
	if *nodes > maxOTLPValueNodes {
		return fmt.Errorf("value exceeds %d nodes", maxOTLPValueNodes)
	}
	switch val := v.GetValue().(type) {
	case *commonv1.AnyValue_ArrayValue:
		arr := val.ArrayValue.GetValues()
		if len(arr) > maxOTLPCollectionItems {
			return fmt.Errorf("array has %d items, limit is %d", len(arr), maxOTLPCollectionItems)
		}
		for _, e := range arr {
			if err := validateAnyValue(e, depth+1, nodes); err != nil {
				return err
			}
		}
	case *commonv1.AnyValue_KvlistValue:
		kvs := val.KvlistValue.GetValues()
		if len(kvs) > maxOTLPCollectionItems {
			return fmt.Errorf("key/value list has %d items, limit is %d", len(kvs), maxOTLPCollectionItems)
		}
		seen := make(map[string]struct{}, len(kvs))
		for _, kv := range kvs {
			if kv == nil {
				continue
			}
			key := kv.GetKey()
			if _, dup := seen[key]; dup {
				return fmt.Errorf("key/value list has duplicate key %q", key)
			}
			seen[key] = struct{}{}
			if err := validateAnyValue(kv.GetValue(), depth+1, nodes); err != nil {
				return err
			}
		}
	}
	return nil
}

// translateResource maps the OTLP resource attributes onto the protocol
// resource (docs/protocol.md §8 table). It returns the rejection reason when the
// resource cannot be stored: OTLP bypasses the native JSON decoder, so the
// service-name charset/length and the instance length must be validated here
// too, otherwise an over-long name overflows chunk_manifest and wedges the
// chunker (HI-02).
func translateResource(attrs []*commonv1.KeyValue, lim domain.Limits) (domain.Resource, string) {
	vals := make(map[string]any, len(attrs))
	for _, kv := range attrs {
		vals[kv.GetKey()] = anyValue(kv.GetValue())
	}
	service, _ := vals[attrServiceName].(string)
	if service == "" {
		return domain.Resource{}, reasonMissingResource
	}
	instance, _ := vals[attrServiceInstanceID].(string)
	if instance == "" {
		instance, _ = vals[attrHostName].(string)
	}
	if instance == "" {
		instance = "unknown"
	}
	env, _ := vals[attrDeploymentEnvironment].(string)
	if env == "" {
		env, _ = vals[attrDeploymentEnvName].(string)
	}
	lang, _ := vals[attrTelemetrySDKLanguage].(string)
	sdkName, _ := vals[attrTelemetrySDKName].(string)
	sdkVersion, _ := vals[attrTelemetrySDKVersion].(string)
	sdk := sdkName
	if sdkName != "" && sdkVersion != "" {
		sdk = sdkName + "/" + sdkVersion
	}
	host, _ := vals[attrHostName].(string)
	version, _ := vals[attrServiceVersion].(string)
	// Fill in the protocol defaults before validating, so a truncated resource
	// is what the rest of the pipeline sees.
	res, perr := domain.ValidateResource(domain.Resource{
		Service:  service,
		Instance: instance,
		Version:  version,
		Env:      env,
		Host:     host,
		Lang:     lang,
		SDK:      sdk,
	}, lim)
	if perr != nil {
		return domain.Resource{}, reasonInvalidResource
	}
	return res, ""
}

// translateLogRecord maps one OTLP log record onto the protocol log item.
func translateLogRecord(lr *logsv1.LogRecord) domain.LogItem {
	item := domain.LogItem{
		Msg:     pointer(bodyString(lr.GetBody())),
		Level:   pointer(severityLevel(lr.GetSeverityNumber(), lr.GetSeverityText())),
		TraceID: hexID(lr.GetTraceId()),
		SpanID:  hexID(lr.GetSpanId()),
	}
	nano := lr.GetTimeUnixNano()
	if nano == 0 {
		nano = lr.GetObservedTimeUnixNano()
	}
	if us := nanoToUS(nano); us != nil {
		item.TsUS = us
	}
	item.Fields, item.Error, item.Caller = fieldsFromAttributes(lr.GetAttributes())
	return item
}

// translateSpan maps one OTLP span onto the protocol span item.
func translateSpan(sp *tracev1.Span) domain.SpanItem {
	item := domain.SpanItem{
		TraceID:       hexID(sp.GetTraceId()),
		SpanID:        hexID(sp.GetSpanId()),
		ParentSpanID:  hexID(sp.GetParentSpanId()),
		Name:          pointer(sp.GetName()),
		Kind:          kindName(sp.GetKind()),
		Status:        statusName(sp.GetStatus().GetCode()),
		StatusMessage: sp.GetStatus().GetMessage(),
	}
	if us := nanoToUS(sp.GetStartTimeUnixNano()); us != nil {
		item.StartUS = us
	}
	if start, end := sp.GetStartTimeUnixNano(), sp.GetEndTimeUnixNano(); start > 0 && end >= start {
		item.DurationUS = pointer(int64((end - start) / 1000))
	} else if start == 0 && end == 0 {
		item.DurationUS = pointer(int64(0))
	}
	attrs, _, _ := fieldsFromAttributes(sp.GetAttributes())
	item.Attrs = attrs
	return item
}

// fieldsFromAttributes converts OTLP attributes into protocol fields, pulling
// out the exception.* and code.filepath/code.lineno conventions
// (docs/protocol.md §8).
func fieldsFromAttributes(attrs []*commonv1.KeyValue) (fields map[string]any, errInfo *domain.ErrorItem, caller string) {
	if len(attrs) == 0 {
		return nil, nil, ""
	}
	fields = make(map[string]any, len(attrs))
	var filepath, lineno string
	for _, kv := range attrs {
		key := kv.GetKey()
		val := anyValue(kv.GetValue())
		switch key {
		case attrExceptionType, attrExceptionMessage, attrExceptionStacktrace:
			if errInfo == nil {
				errInfo = &domain.ErrorItem{}
			}
			s, _ := val.(string)
			switch key {
			case attrExceptionType:
				errInfo.Type = s
			case attrExceptionMessage:
				errInfo.Message = s
			case attrExceptionStacktrace:
				errInfo.Stack = s
			}
		case attrCodeFilepath:
			filepath, _ = val.(string)
		case attrCodeLineno:
			lineno = anyToString(val)
		default:
			fields[key] = val
		}
	}
	if filepath != "" {
		caller = filepath
		if lineno != "" {
			caller += ":" + lineno
		}
	}
	if len(fields) == 0 {
		fields = nil
	}
	if errInfo != nil && errInfo.Type == "" && errInfo.Message == "" && errInfo.Stack == "" {
		errInfo = nil
	}
	return fields, errInfo, caller
}

// anyValue converts an OTLP AnyValue into a JSON-friendly Go value: scalars
// stay scalars, arrays and key/value lists stay nested and are serialized to a
// JSON string by the normalizer (docs/protocol.md §2.2).
func anyValue(v *commonv1.AnyValue) any {
	if v == nil {
		return nil
	}
	switch val := v.GetValue().(type) {
	case *commonv1.AnyValue_StringValue:
		return val.StringValue
	case *commonv1.AnyValue_BoolValue:
		return val.BoolValue
	case *commonv1.AnyValue_IntValue:
		return json.Number(strconv.FormatInt(val.IntValue, 10))
	case *commonv1.AnyValue_DoubleValue:
		if math.IsNaN(val.DoubleValue) || math.IsInf(val.DoubleValue, 0) {
			return strconv.FormatFloat(val.DoubleValue, 'g', -1, 64)
		}
		return val.DoubleValue
	case *commonv1.AnyValue_BytesValue:
		return base64.StdEncoding.EncodeToString(val.BytesValue)
	case *commonv1.AnyValue_ArrayValue:
		arr := val.ArrayValue.GetValues()
		out := make([]any, len(arr))
		for i, e := range arr {
			out[i] = anyValue(e)
		}
		return out
	case *commonv1.AnyValue_KvlistValue:
		kvs := val.KvlistValue.GetValues()
		out := make(map[string]any, len(kvs))
		for _, kv := range kvs {
			out[kv.GetKey()] = anyValue(kv.GetValue())
		}
		return out
	default:
		return nil
	}
}

// bodyString renders an OTLP body: strings as they are, everything else as
// JSON (docs/protocol.md §8 "body（string）→ msg（非 string 序列化为 JSON）").
func bodyString(v *commonv1.AnyValue) string {
	val := anyValue(v)
	if s, ok := val.(string); ok {
		return s
	}
	return anyToString(val)
}

// anyToString renders a converted attribute value as a string (compact JSON for
// nested values).
func anyToString(v any) string {
	switch val := v.(type) {
	case nil:
		return ""
	case string:
		return val
	case json.Number:
		return val.String()
	case bool:
		return strconv.FormatBool(val)
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64)
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

// severityLevel maps an OTLP severity to a protocol level
// (docs/protocol.md §8 table).
func severityLevel(n logsv1.SeverityNumber, text string) string {
	switch {
	case n >= 21:
		return kernel.LevelFatal.String()
	case n >= 17:
		return kernel.LevelError.String()
	case n >= 13:
		return kernel.LevelWarn.String()
	case n >= 9:
		return kernel.LevelInfo.String()
	case n >= 1:
		return kernel.LevelDebug.String()
	}
	if lvl, ok := kernel.ParseLevel(text); ok {
		return lvl.String()
	}
	return kernel.LevelInfo.String()
}

// kindName maps an OTLP span kind to its protocol name; nil means "use the
// protocol default" (INTERNAL).
func kindName(k tracev1.Span_SpanKind) *string {
	switch k {
	case tracev1.Span_SPAN_KIND_INTERNAL:
		return pointer("INTERNAL")
	case tracev1.Span_SPAN_KIND_SERVER:
		return pointer("SERVER")
	case tracev1.Span_SPAN_KIND_CLIENT:
		return pointer("CLIENT")
	case tracev1.Span_SPAN_KIND_PRODUCER:
		return pointer("PRODUCER")
	case tracev1.Span_SPAN_KIND_CONSUMER:
		return pointer("CONSUMER")
	default: // SPAN_KIND_UNSPECIFIED
		return nil
	}
}

// statusName maps an OTLP status code to its protocol name; nil means "use the
// protocol default" (UNSET).
func statusName(c tracev1.Status_StatusCode) *string {
	switch c {
	case tracev1.Status_STATUS_CODE_OK:
		return pointer("OK")
	case tracev1.Status_STATUS_CODE_ERROR:
		return pointer("ERROR")
	default:
		return nil
	}
}

// nanoToUS converts epoch nanoseconds to the protocol's microseconds, nil when
// the timestamp is missing or out of range.
func nanoToUS(ns uint64) *int64 {
	if ns == 0 || ns/1000 > math.MaxInt64 {
		return nil
	}
	us := int64(ns / 1000)
	return &us
}

// hexID renders an OTLP trace/span id; all-zero ids mean "absent"
// (docs/protocol.md §8).
func hexID(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	nonZero := false
	for _, c := range b {
		if c != 0 {
			nonZero = true
			break
		}
	}
	if !nonZero {
		return ""
	}
	return hex.EncodeToString(b)
}

// pointer returns a pointer to v.
func pointer[T any](v T) *T { return &v }
