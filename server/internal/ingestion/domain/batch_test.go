package domain

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseLogBatchErrors(t *testing.T) {
	lim := DefaultLimits()
	big := func(n int) []byte {
		recs := make([]string, n)
		for i := range recs {
			recs[i] = `{"ts_us":1,"level":"INFO","msg":"x"}`
		}
		return []byte(`{"v":1,"resource":{"service":"s","instance":"i"},"logs":[` + strings.Join(recs, ",") + `]}`)
	}

	tests := []struct {
		name   string
		body   []byte
		status int
		code   string
	}{
		{"malformed", []byte(`{`), 400, CodeInvalidJSON},
		{"not_an_object", []byte(`[1,2]`), 400, CodeInvalidJSON},
		{"missing_version", []byte(`{"resource":{"service":"s","instance":"i"},"logs":[]}`), 400, CodeUnsupportedVersion},
		{"version_zero", []byte(`{"v":0,"resource":{"service":"s","instance":"i"},"logs":[]}`), 400, CodeUnsupportedVersion},
		{"version_2", []byte(`{"v":2,"resource":{"service":"s","instance":"i"},"logs":[]}`), 400, CodeUnsupportedVersion},
		{"missing_resource", []byte(`{"v":1,"logs":[]}`), 400, CodeMissingResource},
		{"missing_service", []byte(`{"v":1,"resource":{"instance":"i"},"logs":[]}`), 400, CodeMissingResource},
		{"missing_instance", []byte(`{"v":1,"resource":{"service":"s"},"logs":[]}`), 400, CodeMissingResource},
		{"bad_service_chars", []byte(`{"v":1,"resource":{"service":"order svc","instance":"i"},"logs":[]}`), 400, CodeInvalidResource},
		{"service_too_long", []byte(`{"v":1,"resource":{"service":"` + strings.Repeat("a", 129) + `","instance":"i"},"logs":[]}`), 400, CodeInvalidResource},
		{"instance_too_long", []byte(`{"v":1,"resource":{"service":"s","instance":"` + strings.Repeat("i", 129) + `"},"logs":[]}`), 400, CodeInvalidResource},
		{"logs_not_array", []byte(`{"v":1,"resource":{"service":"s","instance":"i"},"logs":{}}`), 400, CodeInvalidJSON},
		{"too_many_records", big(lim.MaxRecordsPerBatch + 1), 413, CodeBatchTooLarge},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, perr := ParseLogBatch(tc.body, lim)
			require.NotNil(t, perr)
			require.Equal(t, tc.status, perr.Status)
			require.Equal(t, tc.code, perr.Code)
			require.NotEmpty(t, perr.Message)
		})
	}
}

func TestParseLogBatchOK(t *testing.T) {
	body := []byte(`{
		"v": 1, "batch_id": "b-1", "unknown_future_field": {"ignored": true},
		"resource": {"service":"order-svc","instance":"pod-1","version":"1.4.2","env":"prod","host":"node-17","lang":"java","sdk":"golog-java/0.1.0"},
		"logs": [{"ts_us": 1, "level": "INFO", "msg": "x"}, 5]
	}`)
	b, perr := ParseLogBatch(body, DefaultLimits())
	require.Nil(t, perr)
	require.Equal(t, 1, b.Version)
	require.Equal(t, "b-1", b.BatchID)
	require.Equal(t, Resource{Service: "order-svc", Instance: "pod-1", Version: "1.4.2", Env: "prod", Host: "node-17", Lang: "java", SDK: "golog-java/0.1.0"}, b.Resource)
	require.Len(t, b.Records, 2) // the scalar record stays raw; the normalizer rejects it

	// An empty (or missing) logs array is an empty batch, not an error.
	b, perr = ParseLogBatch([]byte(`{"v":1,"resource":{"service":"s","instance":"i"}}`), DefaultLimits())
	require.Nil(t, perr)
	require.Empty(t, b.Records)
}

func TestParseLogBatchTruncatesResourceFields(t *testing.T) {
	long := strings.Repeat("v", 300)
	body, err := json.Marshal(map[string]any{
		"v":        1,
		"resource": map[string]string{"service": "s", "instance": "i", "version": long, "env": long, "host": long, "lang": long, "sdk": long},
		"logs":     []any{},
	})
	require.NoError(t, err)
	b, perr := ParseLogBatch(body, DefaultLimits())
	require.Nil(t, perr)
	require.Len(t, b.Resource.Version, DefaultMaxResourceFieldBytes)
	require.Len(t, b.Resource.Env, DefaultMaxResourceFieldBytes)
	require.Len(t, b.Resource.Host, DefaultMaxResourceFieldBytes)
	require.Len(t, b.Resource.Lang, DefaultMaxResourceFieldBytes)
	require.Len(t, b.Resource.SDK, DefaultMaxResourceFieldBytes)
}

func TestParseSpanBatch(t *testing.T) {
	lim := DefaultLimits()
	body := []byte(`{"v":1,"batch_id":"b-2","resource":{"service":"s","instance":"i"},"spans":[{"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","name":"n","start_us":1,"duration_us":0}]}`)
	b, perr := ParseSpanBatch(body, lim)
	require.Nil(t, perr)
	require.Len(t, b.Records, 1)
	require.Equal(t, "b-2", b.BatchID)

	_, perr = ParseSpanBatch([]byte(`{"v":1,"resource":{"service":"s","instance":"i"},"spans":[]}`), lim)
	require.Nil(t, perr)

	_, perr = ParseSpanBatch([]byte(`{"v":2,"resource":{"service":"s","instance":"i"},"spans":[]}`), lim)
	require.Equal(t, CodeUnsupportedVersion, perr.Code)
}

func TestTruncateUTF8(t *testing.T) {
	tests := []struct {
		in   string
		max  int
		want string
		cut  bool
	}{
		{"abc", 5, "abc", false},
		{"abc", 3, "abc", false},
		{"abcdef", 3, "abc", true},
		{"中文字", 4, "中", true},
		{"中文字", 9, "中文字", false},
		{"中文字", 6, "中文", true},
		{"", 0, "", false},
	}
	for _, tc := range tests {
		got, cut := truncateUTF8(tc.in, tc.max)
		require.Equal(t, tc.want, got, "input %q max %d", tc.in, tc.max)
		require.Equal(t, tc.cut, cut, "input %q max %d", tc.in, tc.max)
	}
}

func TestValidServiceName(t *testing.T) {
	for _, s := range []string{"s", "order-svc", "a.b_c-D9"} {
		require.True(t, validServiceName(s), s)
	}
	for _, s := range []string{"", "a b", "a/b", "服务", "a:b", "a\n"} {
		require.False(t, validServiceName(s), s)
	}
}

// TestValidServiceNameRejectsDotSegments is the HI-02 regression test: "." and
// ".." satisfy the charset but make glseg.ObjectKey's path.Join escape the
// logs/ spans/ prefix.
func TestValidServiceNameRejectsDotSegments(t *testing.T) {
	for _, s := range []string{".", ".."} {
		require.False(t, validServiceName(s), "%q must be rejected", s)
		_, perr := ParseLogBatch([]byte(`{"v":1,"resource":{"service":"`+s+`","instance":"i"},"logs":[]}`), DefaultLimits())
		require.NotNil(t, perr)
		require.Equal(t, 400, perr.Status)
		require.Equal(t, CodeInvalidResource, perr.Code)
	}
	// "a.", ".b", "a..b" stay valid: only the bare dot segments are dangerous.
	for _, s := range []string{"a.", ".b", "a..b"} {
		require.True(t, validServiceName(s), "%q must be accepted", s)
	}
}

// TestValidateResourceSameRulesAsNative is the HI-02 regression test: the OTLP
// ACL builds Resource values directly, so ValidateResource must apply the exact
// charset/length rules of the JSON decoder and truncate the optional fields.
func TestValidateResourceSameRulesAsNative(t *testing.T) {
	lim := DefaultLimits()

	okRes, perr := ValidateResource(Resource{Service: "order-svc", Instance: "pod-1"}, lim)
	require.Nil(t, perr)
	require.Equal(t, "order-svc", okRes.Service)

	cases := []struct {
		name   string
		res    Resource
		status int
		code   string
	}{
		{"missing_service", Resource{Instance: "i"}, 400, CodeMissingResource},
		{"missing_instance", Resource{Service: "s"}, 400, CodeMissingResource},
		{"bad_chars", Resource{Service: "order svc", Instance: "i"}, 400, CodeInvalidResource},
		{"dot", Resource{Service: ".", Instance: "i"}, 400, CodeInvalidResource},
		{"dotdot", Resource{Service: "..", Instance: "i"}, 400, CodeInvalidResource},
		{"service_too_long", Resource{Service: strings.Repeat("a", lim.MaxServiceNameBytes+1), Instance: "i"}, 400, CodeInvalidResource},
		{"instance_too_long", Resource{Service: "s", Instance: strings.Repeat("i", lim.MaxInstanceNameBytes+1)}, 400, CodeInvalidResource},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, perr := ValidateResource(tc.res, lim)
			require.NotNil(t, perr)
			require.Equal(t, tc.status, perr.Status)
			require.Equal(t, tc.code, perr.Code)
		})
	}

	// The optional resource fields are truncated like the native decoder, so an
	// OTLP resource cannot overflow the chunk_manifest columns either.
	long := strings.Repeat("v", lim.MaxResourceFieldBytes+50)
	res, perr := ValidateResource(Resource{
		Service: "s", Instance: "i",
		Version: long, Env: long, Host: long, Lang: long, SDK: long,
	}, lim)
	require.Nil(t, perr)
	for name, got := range map[string]string{
		"version": res.Version, "env": res.Env, "host": res.Host, "lang": res.Lang, "sdk": res.SDK,
	} {
		require.LessOrEqual(t, len(got), lim.MaxResourceFieldBytes, name)
	}
}

// TestParseLogBatchRejectsOversizedArrayOnFallbackPath: an unknown top-level
// field forces the reference decoder path; the streaming pre-count still stops
// an oversized logs array before json.Unmarshal materialises it.
func TestParseLogBatchRejectsOversizedArrayOnFallbackPath(t *testing.T) {
	lim := DefaultLimits()
	lim.MaxRecordsPerBatch = 2
	recs := `{"ts_us":1,"level":"INFO","msg":"a"},{"ts_us":2,"level":"INFO","msg":"b"},{"ts_us":3,"level":"INFO","msg":"c"}`
	// "unknown" appears before "logs", so fastDecodeBatch bails out immediately.
	body := []byte(`{"v":1,"unknown":true,"resource":{"service":"s","instance":"i"},"logs":[` + recs + `]}`)
	_, perr := ParseLogBatch(body, lim)
	require.NotNil(t, perr)
	require.Equal(t, 413, perr.Status)
	require.Equal(t, CodeBatchTooLarge, perr.Code)

	// The span entry has the same protection.
	spanRecs := `{"name":"a"},{"name":"b"},{"name":"c"}`
	body = []byte(`{"v":1,"unknown":true,"resource":{"service":"s","instance":"i"},"spans":[` + spanRecs + `]}`)
	_, perr = ParseSpanBatch(body, lim)
	require.NotNil(t, perr)
	require.Equal(t, 413, perr.Status)
	require.Equal(t, CodeBatchTooLarge, perr.Code)
}
