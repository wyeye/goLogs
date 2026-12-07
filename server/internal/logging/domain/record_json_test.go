package domain

import (
	"encoding/json"
	"github.com/wyeye/goLogs/server/pkg/fastjson"
	"io"
	"math"
	"reflect"
	"testing"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func sameJSON(t *testing.T, r *LogRecord) {
	t.Helper()
	want, err := json.Marshal(r)
	if err != nil {
		t.Skipf("reference marshal failed: %v", err)
	}
	got, err := r.AppendJSON([]byte("prefix:"))
	if err != nil {
		t.Fatalf("AppendJSON: %v", err)
	}
	if string(got[:7]) != "prefix:" {
		t.Fatalf("dst prefix clobbered")
	}
	got = got[7:]
	var a, b any
	dec := func(in []byte, out *any) {
		d := json.NewDecoder(bytesReader(in))
		d.UseNumber()
		if err := d.Decode(out); err != nil {
			t.Fatalf("invalid JSON %q: %v", in, err)
		}
	}
	dec(want, &a)
	dec(got, &b)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("mismatch\nwant %s\ngot  %s", want, got)
	}
}

func TestAppendJSONMatchesMarshal(t *testing.T) {
	recs := []LogRecord{
		{},
		{ID: 123456789, TsUS: 1, RecvUS: 2, Level: kernel.LevelInfo, Service: "svc", Msg: "hi"},
		{ID: 1, Level: kernel.LevelFatal, Service: "s", Instance: "i", TraceID: "0123456789abcdef0123456789abcdef", SpanID: "0123456789abcdef",
			Logger: "l", Thread: "t", Caller: "c", Msg: "<a href=\"x\">&amp;</a>\n\t\\ \x01\x1f \u2028\u2029 中文😀 \xff bad", Flags: kernel.FlagTsSkewed | kernel.FlagTruncated},
		{Msg: "x", Flags: kernel.FlagTruncated},
		{Msg: "x", Flags: 1 << 5},
		{Msg: "x", Level: kernel.Level(99)},
		{Msg: "x", Error: &ErrorInfo{}},
		{Msg: "x", Error: &ErrorInfo{Type: "T"}},
		{Msg: "x", Error: &ErrorInfo{Message: "M", Stack: "a\nb"}},
		{Msg: "x", Error: &ErrorInfo{Type: "T", Message: "M", Stack: "S"}},
		{Msg: "x", Fields: map[string]any{}},
		{Msg: "x", Fields: map[string]any{"b": "s", "a": json.Number("12345678901234567890"), "c": true, "d": nil, "e": int64(-5), "f": 7, "g<": "v&", "z": json.Number("1.5e-3")}},
		{Msg: "x", Fields: map[string]any{"f": 1.5, "g": 0.25, "h": float64(7), "i": 1e21, "j": 1e-7, "k": 1e-9, "l": 123456789.125, "m": -0.0, "n": float32(0.1), "o": float32(1e-9), "p": 1e20, "q": 5e-324}},
		{Msg: "x", Fields: map[string]any{"f": math.MaxFloat64, "g": float32(2)}},
		{Msg: "x", Fields: map[string]any{"f": math.NaN()}},
		{Msg: "x", Fields: map[string]any{"n": []any{1, "a"}, "m": map[string]any{"k": "v"}}},
		{Msg: "x", Fields: map[string]any{"bad": json.Number("abc")}},
		{Msg: "x", Fields: map[string]any{"bad": json.Number("")}},
	}
	for i := range recs {
		sameJSON(t, &recs[i])
	}
}

func TestAppendJSONManyFields(t *testing.T) {
	m := map[string]any{}
	for i := 0; i < 40; i++ {
		m[string(rune('a'+i%26))+string(rune('a'+i/26))] = i
	}
	sameJSON(t, &LogRecord{Msg: "x", Fields: m})
}

func FuzzAppendString(f *testing.F) {
	for _, s := range []string{"", "a", "\"\\", "<>&", "\u2028", "\xff", "中文", "\x00\x1f"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		want, _ := json.Marshal(s)
		got := fastjson.AppendString(nil, s)
		var a, b string
		if err := json.Unmarshal(want, &a); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(got, &b); err != nil {
			t.Fatalf("invalid %q: %v", got, err)
		}
		if a != b {
			t.Fatalf("%q: want %q got %q", s, a, b)
		}
	})
}

func bytesReader(b []byte) *bytesRd { return &bytesRd{b: b} }

type bytesRd struct {
	b []byte
	i int
}

func (r *bytesRd) Read(p []byte) (int, error) {
	if r.i >= len(r.b) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.i:])
	r.i += n
	return n, nil
}

func FuzzAppendJSONFloat(f *testing.F) {
	for _, v := range []float64{0, 1, -1, 0.1, 1e-7, 1e21, 1e20, 123456.789, 5e-324, math.MaxFloat64} {
		f.Add(v)
	}
	f.Fuzz(func(t *testing.T, v float64) {
		want, err := json.Marshal(v)
		got, ok := fastjson.AppendFloat(nil, v, 64)
		if err != nil {
			if ok {
				t.Fatalf("%v: reference errors, fast accepted", v)
			}
			return
		}
		if !ok || string(got) != string(want) {
			t.Fatalf("%v: want %s got %s", v, want, got)
		}
		w32, err := json.Marshal(float32(v))
		g32, ok := fastjson.AppendFloat(nil, float64(float32(v)), 32)
		if err == nil && (!ok || string(g32) != string(w32)) {
			t.Fatalf("f32 %v: want %s got %s", float32(v), w32, g32)
		}
	})
}
