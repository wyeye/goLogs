package golog

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"testing"
)

// The conformance vectors are shared by all SDKs (docs/sdk-design.md §1.9).

type vectorFile struct {
	Comment  string       `json:"_comment"`
	Cases    []vectorCase `json:"cases"`
	Levels   levelVectors `json:"level_mapping"`
	Tracing  traceVectors `json:"traceparent"`
	Omission []string     `json:"omission_rules"`
}

type vectorResource struct {
	Service  string `json:"service"`
	Instance string `json:"instance"`
	Version  string `json:"version"`
	Env      string `json:"env"`
	Host     string `json:"host"`
	Lang     string `json:"lang"`
	Sdk      string `json:"sdk"`
}

type vectorCase struct {
	Name         string          `json:"name"`
	Kind         string          `json:"kind"`
	BatchID      string          `json:"batch_id"`
	Resource     vectorResource  `json:"resource"`
	Records      json.RawMessage `json:"records"`
	ExpectedBody map[string]any  `json:"expected_body"`
}

type vectorLog struct {
	TsUs    int64          `json:"ts_us"`
	Level   string         `json:"level"`
	Msg     string         `json:"msg"`
	TraceID string         `json:"trace_id"`
	SpanID  string         `json:"span_id"`
	Logger  string         `json:"logger"`
	Thread  string         `json:"thread"`
	Caller  string         `json:"caller"`
	Fields  map[string]any `json:"fields"`
	Error   *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
		Stack   string `json:"stack"`
	} `json:"error"`
}

type vectorSpan struct {
	TraceID       string         `json:"trace_id"`
	SpanID        string         `json:"span_id"`
	ParentSpanID  string         `json:"parent_span_id"`
	Name          string         `json:"name"`
	Kind          string         `json:"kind"`
	StartUs       int64          `json:"start_us"`
	DurationUs    int64          `json:"duration_us"`
	Status        string         `json:"status"`
	StatusMessage string         `json:"status_message"`
	Attrs         map[string]any `json:"attrs"`
}

type levelVectors struct {
	LogbackLog4j2       map[string]string `json:"logback_log4j2"`
	PythonLoggingNumber map[string]string `json:"python_logging_numeric"`
	GoSlogNumeric       map[string]string `json:"go_slog_numeric"`
}

type traceVectors struct {
	Valid []struct {
		Header  string `json:"header"`
		TraceID string `json:"trace_id"`
		SpanID  string `json:"span_id"`
		Sampled bool   `json:"sampled"`
	} `json:"valid"`
	Invalid []string `json:"invalid"`
}

func loadVectors(t *testing.T) *vectorFile {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot determine the test file path")
	}
	path := filepath.Join(filepath.Dir(file), "..", "testdata", "protocol", "serialization.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read vectors: %v", err)
	}
	var vf vectorFile
	if err := decodeUseNumber(raw, &vf); err != nil {
		t.Fatalf("decode vectors: %v", err)
	}
	if len(vf.Cases) == 0 {
		t.Fatal("no conformance cases")
	}
	return &vf
}

// decodeUseNumber decodes JSON keeping numbers exact (json.Number).
func decodeUseNumber(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	return dec.Decode(v)
}

// TestConformanceEncoding feeds the vector records through the SDK encoder and
// compares the produced request body with the expected body.
func TestConformanceEncoding(t *testing.T) {
	vf := loadVectors(t)
	for _, tc := range vf.Cases {
		tc := tc
		t.Run(tc.Name, func(t *testing.T) {
			res := resource{
				service:  tc.Resource.Service,
				instance: tc.Resource.Instance,
				version:  tc.Resource.Version,
				env:      tc.Resource.Env,
				host:     tc.Resource.Host,
				lang:     tc.Resource.Lang,
				sdk:      tc.Resource.Sdk,
			}
			var kind entryKind
			var items [][]byte
			switch tc.Kind {
			case "logs":
				var recs []vectorLog
				if err := json.Unmarshal(tc.Records, &recs); err != nil {
					t.Fatalf("decode records: %v", err)
				}
				for _, vr := range recs {
					rec := logRecord{
						tsUs:    vr.TsUs,
						level:   vr.Level,
						msg:     vr.Msg,
						traceID: vr.TraceID,
						spanID:  vr.SpanID,
						logger:  vr.Logger,
						thread:  vr.Thread,
						caller:  vr.Caller,
					}
					for k, v := range vr.Fields {
						rec.fields = append(rec.fields, field{key: k, val: v})
					}
					if vr.Error != nil {
						rec.err = &errorInfo{typ: vr.Error.Type, message: vr.Error.Message, stack: vr.Error.Stack}
					}
					items = append(items, encodeLog(nil, &rec))
				}
				kind = entryLog
			case "spans":
				var recs []vectorSpan
				if err := json.Unmarshal(tc.Records, &recs); err != nil {
					t.Fatalf("decode records: %v", err)
				}
				for _, vr := range recs {
					rec := spanRecord{
						traceID:       vr.TraceID,
						spanID:        vr.SpanID,
						parentSpanID:  vr.ParentSpanID,
						name:          vr.Name,
						kind:          Kind(vr.Kind),
						startUs:       vr.StartUs,
						durationUs:    vr.DurationUs,
						status:        Status(vr.Status),
						statusMessage: vr.StatusMessage,
					}
					for k, v := range vr.Attrs {
						rec.attrs = append(rec.attrs, field{key: k, val: v})
					}
					items = append(items, encodeSpan(nil, &rec))
				}
				kind = entrySpan
			default:
				t.Fatalf("unknown case kind %q", tc.Kind)
			}

			body := encodeBody(nil, tc.BatchID, &res, kind, items)
			var got map[string]any
			if err := decodeUseNumber(body, &got); err != nil {
				t.Fatalf("encoded body is not valid JSON: %v\n%s", err, body)
			}
			want := tc.ExpectedBody
			if tc.Kind == "spans" {
				normalizeSpanDefaults(want)
				normalizeSpanDefaults(got)
			}
			assertJSONEqual(t, "", want, got)
		})
	}
}

// normalizeSpanDefaults applies the vector's tolerant comparison rule: a
// missing "status" equals UNSET and a missing "kind" equals INTERNAL.
func normalizeSpanDefaults(m map[string]any) {
	arr, ok := m["spans"].([]any)
	if !ok {
		return
	}
	for _, el := range arr {
		span, ok := el.(map[string]any)
		if !ok {
			continue
		}
		if _, ok := span["status"]; !ok {
			span["status"] = "UNSET"
		}
		if _, ok := span["kind"]; !ok {
			span["kind"] = "INTERNAL"
		}
	}
}

func assertJSONEqual(t *testing.T, path string, want, got any) {
	t.Helper()
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			t.Errorf("%s: want object, got %T", path, got)
			return
		}
		for k, wv := range w {
			gv, ok := g[k]
			if !ok {
				t.Errorf("%s: missing key %q", path, k)
				continue
			}
			assertJSONEqual(t, path+"."+k, wv, gv)
		}
		for k := range g {
			if _, ok := w[k]; !ok {
				t.Errorf("%s: unexpected key %q (value %v)", path, k, g[k])
			}
		}
	case []any:
		g, ok := got.([]any)
		if !ok {
			t.Errorf("%s: want array, got %T", path, got)
			return
		}
		if len(w) != len(g) {
			t.Errorf("%s: want %d elements, got %d", path, len(w), len(g))
			return
		}
		for i := range w {
			assertJSONEqual(t, path+"["+strconv.Itoa(i)+"]", w[i], g[i])
		}
	case json.Number:
		g, ok := got.(json.Number)
		if !ok {
			gf, gok := got.(float64)
			if !gok {
				t.Errorf("%s: want number %v, got %T", path, w, got)
				return
			}
			g = json.Number(strconv.FormatFloat(gf, 'g', -1, 64))
		}
		if w.String() != g.String() {
			t.Errorf("%s: want number %s, got %s", path, w.String(), g.String())
		}
	default:
		if !reflect.DeepEqual(want, got) {
			t.Errorf("%s: want %#v, got %#v", path, want, got)
		}
	}
}

// TestConformanceTraceparent checks the strict traceparent parser.
func TestConformanceTraceparent(t *testing.T) {
	vf := loadVectors(t)
	for _, v := range vf.Tracing.Valid {
		tc, ok := ParseTraceparent(v.Header)
		if !ok {
			t.Errorf("valid traceparent %q rejected", v.Header)
			continue
		}
		if tc.TraceID != v.TraceID || tc.SpanID != v.SpanID || tc.Sampled != v.Sampled {
			t.Errorf("traceparent %q parsed as %+v", v.Header, tc)
		}
		if got := FormatTraceparent(tc); got != v.Header {
			t.Errorf("FormatTraceparent(%+v) = %q, want %q", tc, got, v.Header)
		}
		if !tc.IsValid() {
			t.Errorf("IsValid() = false for %+v", tc)
		}
	}
	for _, h := range vf.Tracing.Invalid {
		if tc, ok := ParseTraceparent(h); ok {
			t.Errorf("invalid traceparent %q accepted as %+v", h, tc)
		}
	}
}

// TestConformanceLevelMapping checks the slog numeric to canonical level table.
func TestConformanceLevelMapping(t *testing.T) {
	vf := loadVectors(t)
	for num, want := range vf.Levels.GoSlogNumeric {
		n, err := strconv.Atoi(num)
		if err != nil {
			t.Fatalf("bad level key %q", num)
		}
		if got := levelName(slog.Level(n)); got != want {
			t.Errorf("levelName(%d) = %q, want %q", n, got, want)
		}
	}
	// Ranges between the named levels map to the lower level.
	for n, want := range map[int]string{
		-100: "DEBUG", -8: "DEBUG", -4: "DEBUG", -1: "DEBUG",
		0: "INFO", 1: "INFO", 3: "INFO",
		4: "WARN", 7: "WARN",
		8: "ERROR", 11: "ERROR",
		12: "FATAL", 100: "FATAL",
	} {
		if got := levelName(slog.Level(n)); got != want {
			t.Errorf("levelName(%d) = %q, want %q", n, got, want)
		}
	}
}
