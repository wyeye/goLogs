package domain

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

const (
	testRecvUS = int64(1_735_689_600_000_000) // 2025-01-01T00:00:00Z
	testTrace  = "4bf92f3577b34da6a3ce929d0e0e4736"
	testSpan   = "00f067aa0ba902b7"
)

func testResource() Resource { return Resource{Service: "order-svc", Instance: "pod-1"} }

func normalizeLog(t *testing.T, raw string) (jsonReady, string) {
	t.Helper()
	rec, reason := NewNormalizer(DefaultLimits()).NormalizeLog([]byte(raw), testResource(), testRecvUS)
	return jsonReady{rec}, reason
}

// jsonReady makes failure output readable.
type jsonReady struct{ rec any }

func (j jsonReady) String() string {
	b, err := json.Marshal(j.rec)
	if err != nil {
		return "<unmarshalable>"
	}
	return string(b)
}

func TestNormalizeLogValid(t *testing.T) {
	rec, reason := NewNormalizer(DefaultLimits()).NormalizeLog([]byte(`{
		"ts_us": 1735689600123456,
		"level": "ERROR",
		"msg": "create order failed",
		"trace_id": "`+testTrace+`",
		"span_id": "`+testSpan+`",
		"logger": "com.acme.order.OrderService",
		"thread": "http-nio-8080-exec-3",
		"caller": "OrderService.java:142",
		"fields": {"order_id": 10086, "user": "u-1"},
		"error": {"type": "java.sql.SQLTimeoutException", "message": "query timed out", "stack": "at A.b(A.java:1)"}
	}`), testResource(), testRecvUS)
	require.Empty(t, reason)
	require.Equal(t, int64(1735689600123456), rec.TsUS)
	require.Equal(t, testRecvUS, rec.RecvUS)
	require.Equal(t, kernel.LevelError, rec.Level)
	require.Equal(t, "order-svc", rec.Service)
	require.Equal(t, "pod-1", rec.Instance)
	require.Equal(t, kernel.TraceID(testTrace), rec.TraceID)
	require.Equal(t, kernel.SpanID(testSpan), rec.SpanID)
	require.Equal(t, "create order failed", rec.Msg)
	require.Equal(t, "com.acme.order.OrderService", rec.Logger)
	require.Equal(t, "http-nio-8080-exec-3", rec.Thread)
	require.Equal(t, "OrderService.java:142", rec.Caller)
	require.Equal(t, map[string]any{"order_id": json.Number("10086"), "user": "u-1"}, rec.Fields)
	require.Equal(t, &logdomain.ErrorInfo{Type: "java.sql.SQLTimeoutException", Message: "query timed out", Stack: "at A.b(A.java:1)"}, rec.Error)
	require.Equal(t, kernel.Flags(0), rec.Flags)
	require.Zero(t, rec.ID) // the pipeline assigns it
}

func TestNormalizeLogRejections(t *testing.T) {
	tests := []struct {
		name   string
		raw    string
		reason string
	}{
		{"not_json", `{`, ReasonInvalidField},
		{"not_an_object", `5`, ReasonInvalidField},
		{"ts_string", `{"ts_us":"1","level":"INFO","msg":"m"}`, ReasonInvalidField},
		{"missing_ts", `{"level":"INFO","msg":"m"}`, ReasonInvalidTS},
		{"null_ts", `{"ts_us":null,"level":"INFO","msg":"m"}`, ReasonInvalidTS},
		{"missing_level", `{"ts_us":1,"msg":"m"}`, ReasonInvalidLevel},
		{"empty_level", `{"ts_us":1,"level":"","msg":"m"}`, ReasonInvalidLevel},
		{"unknown_level", `{"ts_us":1,"level":"NOTICE","msg":"m"}`, ReasonInvalidLevel},
		{"missing_msg", `{"ts_us":1,"level":"INFO"}`, ReasonMissingMsg},
		{"null_msg", `{"ts_us":1,"level":"INFO","msg":null}`, ReasonMissingMsg},
		{"msg_number", `{"ts_us":1,"level":"INFO","msg":5}`, ReasonInvalidField},
		{"bad_trace_upper", `{"ts_us":1,"level":"INFO","msg":"m","trace_id":"4BF92F3577B34DA6A3CE929D0E0E4736"}`, ReasonInvalidTraceID},
		{"bad_trace_short", `{"ts_us":1,"level":"INFO","msg":"m","trace_id":"abc"}`, ReasonInvalidTraceID},
		{"zero_trace", `{"ts_us":1,"level":"INFO","msg":"m","trace_id":"00000000000000000000000000000000"}`, ReasonInvalidTraceID},
		{"bad_span", `{"ts_us":1,"level":"INFO","msg":"m","trace_id":"` + testTrace + `","span_id":"xyz"}`, ReasonInvalidSpanID},
		{"zero_span", `{"ts_us":1,"level":"INFO","msg":"m","trace_id":"` + testTrace + `","span_id":"0000000000000000"}`, ReasonInvalidSpanID},
		{"span_without_trace", `{"ts_us":1,"level":"INFO","msg":"m","span_id":"` + testSpan + `"}`, ReasonSpanWithoutTrace},
		{"fields_array", `{"ts_us":1,"level":"INFO","msg":"m","fields":[1]}`, ReasonInvalidField},
		// logger length is truncated, not rejected; msg length likewise.
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, reason := normalizeLog(t, tc.raw)
			require.Equal(t, tc.reason, reason)
		})
	}
}

func TestNormalizeLogLevelMapping(t *testing.T) {
	tests := map[string]kernel.Level{
		"DEBUG":    kernel.LevelDebug,
		"debug":    kernel.LevelDebug,
		"TRACE":    kernel.LevelDebug,
		"trace":    kernel.LevelDebug,
		" debug ":  kernel.LevelDebug,
		"INFO":     kernel.LevelInfo,
		"Warn":     kernel.LevelWarn,
		"WARNING":  kernel.LevelWarn,
		"ERROR":    kernel.LevelError,
		"FATAL":    kernel.LevelFatal,
		"critical": kernel.LevelFatal,
	}
	for in, want := range tests {
		rec, reason := NewNormalizer(DefaultLimits()).NormalizeLog(
			[]byte(`{"ts_us":1,"level":"`+in+`","msg":"m"}`), testResource(), testRecvUS)
		require.Empty(t, reason, in)
		require.Equal(t, want, rec.Level, in)
	}
}

func TestNormalizeLogEmptyMsgAccepted(t *testing.T) {
	rec, reason := NewNormalizer(DefaultLimits()).NormalizeLog([]byte(`{"ts_us":1,"level":"INFO","msg":""}`), testResource(), testRecvUS)
	require.Empty(t, reason)
	require.Equal(t, "", rec.Msg)
}

func TestCorrectTSBoundaries(t *testing.T) {
	n := NewNormalizer(DefaultLimits())
	past := testRecvUS - DefaultPastSkewUS
	future := testRecvUS + DefaultFutureSkewUS
	tests := []struct {
		ts   int64
		want int64
		skew bool
	}{
		{past, past, false},             // exactly 24h in the past: fine
		{past - 1, testRecvUS, true},    // 1µs older: corrected
		{future, future, false},         // exactly +5min: fine
		{future + 1, testRecvUS, true},  // 1µs further: corrected
		{testRecvUS, testRecvUS, false}, // now
		{testRecvUS + 3_600_000_000, testRecvUS, true},
		{testRecvUS - 90_000_000_000, testRecvUS, true},
	}
	for _, tc := range tests {
		got, skew := n.CorrectTS(tc.ts, testRecvUS)
		require.Equal(t, tc.want, got, "ts=%d", tc.ts-testRecvUS)
		require.Equal(t, tc.skew, skew, "ts=%d", tc.ts-testRecvUS)
		rec, reason := NewNormalizer(DefaultLimits()).NormalizeLog(
			[]byte(`{"ts_us":`+itoa(tc.ts)+`,"level":"INFO","msg":"m"}`), testResource(), testRecvUS)
		require.Empty(t, reason)
		require.Equal(t, tc.want, rec.TsUS)
		require.Equal(t, tc.skew, rec.Flags.Has(kernel.FlagTsSkewed))
	}
}

func itoa(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestNormalizeLogTruncation(t *testing.T) {
	n := NewNormalizer(DefaultLimits())
	rec, reason := n.NormalizeLog([]byte(`{
		"ts_us": `+itoa(testRecvUS)+`, "level": "INFO", "msg": "`+strings.Repeat("m", 40<<10)+`",
		"logger": "`+strings.Repeat("l", 300)+`",
		"thread": "`+strings.Repeat("t", 200)+`",
		"caller": "`+strings.Repeat("c", 300)+`",
		"error": {"message": "boom", "stack": "`+strings.Repeat("s", 40<<10)+`"}
	}`), testResource(), testRecvUS)
	require.Empty(t, reason)
	require.Len(t, rec.Msg, DefaultMaxMsgBytes)
	require.Len(t, rec.Logger, DefaultMaxLoggerBytes)
	require.Len(t, rec.Thread, DefaultMaxThreadBytes)
	require.Len(t, rec.Caller, DefaultMaxCallerBytes)
	require.Len(t, rec.Error.Stack, DefaultMaxStackBytes)
	require.True(t, rec.Flags.Has(kernel.FlagTruncated))
	require.False(t, rec.Flags.Has(kernel.FlagTsSkewed))

	// Truncation keeps UTF-8 valid.
	rec, reason = n.NormalizeLog([]byte(`{"ts_us":`+itoa(testRecvUS)+`,"level":"INFO","msg":"`+strings.Repeat("中", 20<<10)+`"}`), testResource(), testRecvUS)
	require.Empty(t, reason)
	require.True(t, rec.Flags.Has(kernel.FlagTruncated))
	require.LessOrEqual(t, len(rec.Msg), DefaultMaxMsgBytes)
	require.True(t, utf8Valid(rec.Msg))

	// No truncation flag when everything fits.
	rec, _ = n.NormalizeLog([]byte(`{"ts_us":1,"level":"INFO","msg":"ok"}`), testResource(), testRecvUS)
	require.False(t, rec.Flags.Has(kernel.FlagTruncated))
}

func utf8Valid(s string) bool {
	for _, r := range s {
		if r == '\uFFFD' {
			return false
		}
	}
	return true
}

func TestNormalizeLogFields(t *testing.T) {
	n := NewNormalizer(DefaultLimits())

	t.Run("nested_values_become_json_strings", func(t *testing.T) {
		rec, reason := n.NormalizeLog([]byte(`{"ts_us":1,"level":"WARN","msg":"m","fields":{
			"i":42,"f":1.5,"t":true,"n":null,"s":"text",
			"obj":{"a":{"b":1},"c":[1,2]},"arr":[1,"x",null]}}`), testResource(), testRecvUS)
		require.Empty(t, reason)
		require.Equal(t, "{\"a\":{\"b\":1},\"c\":[1,2]}", rec.Fields["obj"])
		require.Equal(t, "[1,\"x\",null]", rec.Fields["arr"])
		require.Equal(t, json.Number("42"), rec.Fields["i"])
		require.Equal(t, json.Number("1.5"), rec.Fields["f"])
		require.Equal(t, true, rec.Fields["t"])
		require.Nil(t, rec.Fields["n"])
		require.Equal(t, "text", rec.Fields["s"])
		require.False(t, rec.Flags.Has(kernel.FlagTruncated))
		b, err := json.Marshal(rec.Fields)
		require.NoError(t, err)
		require.Contains(t, string(b), `"i":42`)
		require.Contains(t, string(b), `"f":1.5`)
	})

	t.Run("large_integers_keep_precision", func(t *testing.T) {
		rec, reason := n.NormalizeLog([]byte(`{"ts_us":1,"level":"INFO","msg":"m","fields":{"big":9007199254740993}}`), testResource(), testRecvUS)
		require.Empty(t, reason)
		b, err := json.Marshal(rec.Fields)
		require.NoError(t, err)
		require.JSONEq(t, `{"big":9007199254740993}`, string(b))
	})

	t.Run("field_count_limit", func(t *testing.T) {
		obj := map[string]any{}
		for i := 0; i < DefaultMaxFields+5; i++ {
			obj[strings.Repeat("k", 5)+itoa(int64(i))] = i
		}
		b, err := json.Marshal(obj)
		require.NoError(t, err)
		rec, reason := n.NormalizeLog([]byte(`{"ts_us":1,"level":"INFO","msg":"m","fields":`+string(b)+`}`), testResource(), testRecvUS)
		require.Empty(t, reason)
		require.Len(t, rec.Fields, DefaultMaxFields)
		require.True(t, rec.Flags.Has(kernel.FlagTruncated))
	})

	t.Run("long_field_name_dropped", func(t *testing.T) {
		longKey := strings.Repeat("k", DefaultMaxFieldNameBytes+1)
		rec, reason := n.NormalizeLog([]byte(`{"ts_us":1,"level":"INFO","msg":"m","fields":{"ok":1,"`+longKey+`":2}}`), testResource(), testRecvUS)
		require.Empty(t, reason)
		require.Equal(t, map[string]any{"ok": json.Number("1")}, rec.Fields)
		require.True(t, rec.Flags.Has(kernel.FlagTruncated))
	})

	t.Run("serialized_size_limit", func(t *testing.T) {
		obj := map[string]any{}
		for i := 0; i < 40; i++ {
			obj["k"+itoa(int64(i))] = strings.Repeat("v", 1024)
		}
		b, err := json.Marshal(obj)
		require.NoError(t, err)
		rec, reason := n.NormalizeLog([]byte(`{"ts_us":1,"level":"INFO","msg":"m","fields":`+string(b)+`}`), testResource(), testRecvUS)
		require.Empty(t, reason)
		require.True(t, rec.Flags.Has(kernel.FlagTruncated))
		require.Less(t, len(rec.Fields), 40)
		out, err := json.Marshal(rec.Fields)
		require.NoError(t, err)
		require.LessOrEqual(t, len(out), DefaultMaxFieldsBytes+64)
	})

	t.Run("empty_error_object_is_dropped", func(t *testing.T) {
		rec, reason := n.NormalizeLog([]byte(`{"ts_us":1,"level":"INFO","msg":"m","error":{}}`), testResource(), testRecvUS)
		require.Empty(t, reason)
		require.Nil(t, rec.Error)
	})
}

func TestNormalizeSpan(t *testing.T) {
	n := NewNormalizer(DefaultLimits())
	root := `{"trace_id":"` + testTrace + `","span_id":"` + testSpan + `","parent_span_id":"","name":"POST /orders",
		"kind":"SERVER","start_us":1735689600100000,"duration_us":53456,"status":"ERROR","status_message":"SQLTimeoutException",
		"attrs":{"http.method":"POST","http.status_code":500}}`
	sp, reason := n.NormalizeSpan([]byte(root), testResource(), testRecvUS)
	require.Empty(t, reason)
	require.True(t, sp.IsRoot())
	require.Equal(t, "POST /orders", sp.Name)
	require.Equal(t, "SERVER", sp.Kind.String())
	require.Equal(t, int64(53456), sp.DurationUS)
	require.Equal(t, "ERROR", sp.Status.String())
	require.Equal(t, "SQLTimeoutException", sp.StatusMessage)
	require.Equal(t, "POST", sp.Attrs["http.method"])
	require.Equal(t, json.Number("500"), sp.Attrs["http.status_code"])
	require.Equal(t, testRecvUS, sp.RecvUS)
	require.Equal(t, "order-svc", sp.Service)

	// Defaults: kind INTERNAL, status UNSET, empty parent = root.
	sp, reason = n.NormalizeSpan([]byte(`{"trace_id":"`+testTrace+`","span_id":"`+testSpan+`","name":"n","start_us":1,"duration_us":0}`), testResource(), testRecvUS)
	require.Empty(t, reason)
	require.Equal(t, "INTERNAL", sp.Kind.String())
	require.Equal(t, "UNSET", sp.Status.String())
	require.True(t, sp.IsRoot())

	rejections := []struct {
		name   string
		raw    string
		reason string
	}{
		{"bad_json", `{`, ReasonInvalidField},
		{"missing_trace", `{"span_id":"` + testSpan + `","name":"n","start_us":1,"duration_us":1}`, ReasonInvalidTraceID},
		{"zero_trace", `{"trace_id":"00000000000000000000000000000000","span_id":"` + testSpan + `","name":"n","start_us":1,"duration_us":1}`, ReasonInvalidTraceID},
		{"missing_span", `{"trace_id":"` + testTrace + `","name":"n","start_us":1,"duration_us":1}`, ReasonInvalidSpanID},
		{"bad_parent", `{"trace_id":"` + testTrace + `","span_id":"` + testSpan + `","parent_span_id":"x","name":"n","start_us":1,"duration_us":1}`, ReasonInvalidSpanID},
		{"missing_name", `{"trace_id":"` + testTrace + `","span_id":"` + testSpan + `","start_us":1,"duration_us":1}`, ReasonInvalidName},
		{"empty_name", `{"trace_id":"` + testTrace + `","span_id":"` + testSpan + `","name":"","start_us":1,"duration_us":1}`, ReasonInvalidName},
		{"long_name", `{"trace_id":"` + testTrace + `","span_id":"` + testSpan + `","name":"` + strings.Repeat("n", 256) + `","start_us":1,"duration_us":1}`, ReasonInvalidName},
		{"bad_kind", `{"trace_id":"` + testTrace + `","span_id":"` + testSpan + `","name":"n","kind":"NOPE","start_us":1,"duration_us":1}`, ReasonInvalidKind},
		{"missing_start", `{"trace_id":"` + testTrace + `","span_id":"` + testSpan + `","name":"n","duration_us":1}`, ReasonInvalidTS},
		{"missing_duration", `{"trace_id":"` + testTrace + `","span_id":"` + testSpan + `","name":"n","start_us":1}`, ReasonInvalidDuration},
		{"negative_duration", `{"trace_id":"` + testTrace + `","span_id":"` + testSpan + `","name":"n","start_us":1,"duration_us":-1}`, ReasonInvalidDuration},
		{"bad_status", `{"trace_id":"` + testTrace + `","span_id":"` + testSpan + `","name":"n","start_us":1,"duration_us":1,"status":"FAIL"}`, ReasonInvalidStatus},
	}
	for _, tc := range rejections {
		t.Run(tc.name, func(t *testing.T) {
			_, reason := n.NormalizeSpan([]byte(tc.raw), testResource(), testRecvUS)
			require.Equal(t, tc.reason, reason)
		})
	}

	t.Run("status_message_truncated", func(t *testing.T) {
		sp, reason := n.NormalizeSpan([]byte(`{"trace_id":"`+testTrace+`","span_id":"`+testSpan+`","name":"n","start_us":1,"duration_us":1,"status_message":"`+strings.Repeat("s", 600)+`"}`), testResource(), testRecvUS)
		require.Empty(t, reason)
		require.Len(t, sp.StatusMessage, DefaultMaxStatusMessageBytes)
		require.True(t, sp.Flags.Has(kernel.FlagTruncated))
	})

	t.Run("start_time_skew_corrected", func(t *testing.T) {
		sp, reason := n.NormalizeSpan([]byte(`{"trace_id":"`+testTrace+`","span_id":"`+testSpan+`","name":"n","start_us":1,"duration_us":1}`), testResource(), testRecvUS)
		require.Empty(t, reason)
		require.Equal(t, testRecvUS, sp.StartUS)
		require.True(t, sp.Flags.Has(kernel.FlagTsSkewed))
	})

	t.Run("attrs_limits", func(t *testing.T) {
		sp, reason := n.NormalizeSpan([]byte(`{"trace_id":"`+testTrace+`","span_id":"`+testSpan+`","name":"n","start_us":`+itoa(testRecvUS)+`,"duration_us":1,"attrs":{"nested":{"x":1}}}`), testResource(), testRecvUS)
		require.Empty(t, reason)
		require.Equal(t, "{\"x\":1}", sp.Attrs["nested"])
	})
}

func TestSanitizeFieldsDeterministic(t *testing.T) {
	// With a count limit the same subset must be kept on every call.
	obj := map[string]any{}
	for i := 0; i < 70; i++ {
		obj["k"+itoa(int64(i))] = i
	}
	raw, err := json.Marshal(map[string]any{"ts_us": 1, "level": "INFO", "msg": "m", "fields": obj})
	require.NoError(t, err)
	n := NewNormalizer(DefaultLimits())
	var first map[string]any
	for i := 0; i < 5; i++ {
		rec, reason := n.NormalizeLog(raw, testResource(), testRecvUS)
		require.Empty(t, reason)
		if i == 0 {
			first = rec.Fields
			continue
		}
		require.Equal(t, first, rec.Fields)
	}
}

// TestNormalizeLogBoundsErrorFields is the M4/C2 regression test: a huge
// error.message used to make the record larger than buffer.MaxEntryBytes, the
// append failed with ErrEntryTooLarge and the batch was retried forever.
func TestNormalizeLogBoundsErrorFields(t *testing.T) {
	n := NewNormalizer(DefaultLimits())
	body := `{"ts_us":` + itoa(testRecvUS) + `,"level":"ERROR","msg":"m","error":{` +
		`"type":"` + strings.Repeat("t", 1000) + `",` +
		`"message":"` + strings.Repeat("m", 5<<20) + `"}}`
	rec, reason := n.NormalizeLog([]byte(body), testResource(), testRecvUS)
	require.Empty(t, reason)
	require.NotNil(t, rec.Error)
	require.Len(t, rec.Error.Type, DefaultMaxErrorTypeBytes)
	require.Len(t, rec.Error.Message, DefaultMaxMsgBytes)
	require.True(t, rec.Flags.Has(kernel.FlagTruncated))

	// Truncation is UTF-8 safe.
	body = `{"ts_us":1,"level":"INFO","msg":"m","error":{"message":"` + strings.Repeat("中", DefaultMaxMsgBytes) + `"}}`
	rec, reason = n.NormalizeLog([]byte(body), testResource(), testRecvUS)
	require.Empty(t, reason)
	require.LessOrEqual(t, len(rec.Error.Message), DefaultMaxMsgBytes)
	require.True(t, utf8Valid(rec.Error.Message))
}

// TestFieldBudgetCountsJSONEscaping checks that the fields budget uses the
// serialized size: a string of '<' expands sixfold on the wire, so counting the
// raw length would let the record outgrow the configured field budget.
func TestFieldBudgetCountsJSONEscaping(t *testing.T) {
	n := NewNormalizer(DefaultLimits())
	body := `{"ts_us":1,"level":"INFO","msg":"m","fields":{"k":"` +
		strings.Repeat("<", DefaultMaxFieldsBytes/6+100) + `"}}`
	rec, reason := n.NormalizeLog([]byte(body), testResource(), testRecvUS)
	require.Empty(t, reason)
	require.True(t, rec.Flags.Has(kernel.FlagTruncated))
	out, err := json.Marshal(rec.Fields)
	require.NoError(t, err)
	require.LessOrEqual(t, len(out), DefaultMaxFieldsBytes)
}
