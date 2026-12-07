package domain

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
)

// semanticEqual reports whether two JSON documents decode to the same value
// (numbers kept as json.Number).
func semanticEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var x, y any
	for _, p := range []struct {
		in  []byte
		out *any
	}{{a, &x}, {b, &y}} {
		d := json.NewDecoder(bytes.NewReader(p.in))
		d.UseNumber()
		if err := d.Decode(p.out); err != nil {
			t.Fatalf("invalid JSON %q: %v", p.in, err)
		}
	}
	return reflect.DeepEqual(x, y)
}

// checkPipeline runs the full collector path for one raw record (fast decode ->
// normalize -> fast encode) and compares it with the reference path (encoding/json
// decode -> same normalize -> json.Marshal).
func checkPipeline(t *testing.T, raw []byte) {
	t.Helper()
	n := NewNormalizer(Limits{})
	res := Resource{Service: "svc", Instance: "i"}
	const recv = 1_700_000_000_000_000

	rec, reason := n.NormalizeLog(raw, res, recv)
	if reason == "" {
		want, err := json.Marshal(&rec)
		if err != nil {
			t.Fatalf("%q: reference marshal: %v", raw, err)
		}
		got, err := rec.AppendJSON(nil)
		if err != nil {
			t.Fatalf("%q: AppendJSON: %v", raw, err)
		}
		if !semanticEqual(t, want, got) {
			t.Fatalf("%q:\nwant %s\ngot  %s", raw, want, got)
		}
	}

	sp, reason := n.NormalizeSpan(raw, res, recv)
	if reason == "" {
		want, err := json.Marshal(&sp)
		if err != nil {
			t.Fatalf("%q: reference marshal span: %v", raw, err)
		}
		got, err := sp.AppendJSON(nil)
		if err != nil {
			t.Fatalf("%q: span AppendJSON: %v", raw, err)
		}
		if !semanticEqual(t, want, got) {
			t.Fatalf("%q:\nwant %s\ngot  %s", raw, want, got)
		}
	}
}

func FuzzCollectorPipeline(f *testing.F) {
	for _, c := range fastLogCases {
		f.Add([]byte(c))
	}
	for _, c := range fastSpanCases {
		f.Add([]byte(c))
	}
	f.Add([]byte(`{"ts_us":1700000000000000,"level":"ERROR","msg":"<b>&\u2028</b>","trace_id":"0123456789abcdef0123456789abcdef","span_id":"0123456789abcdef","fields":{"z":1.5,"a":"x\"y","m":123456789012345678901234567890,"b":false,"n":null,"s":"\u00e9"},"error":{"type":"T","message":"m","stack":"s\nt"}}`))
	f.Add([]byte(`{"trace_id":"0123456789abcdef0123456789abcdef","span_id":"0123456789abcdef","parent_span_id":"fedcba9876543210","name":"n","kind":"CLIENT","start_us":1700000000000000,"duration_us":5,"status":"ERROR","status_message":"<x>","attrs":{"k":"v","n":2}}`))
	f.Fuzz(func(t *testing.T, raw []byte) { checkPipeline(t, raw) })
}
