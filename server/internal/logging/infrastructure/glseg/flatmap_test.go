package glseg

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestFlatMapMatchesEncodingJSON(t *testing.T) {
	maps := []map[string]any{
		{"a": 1.5, "b": "x<y>&\"\n", "c": true, "d": nil, "e": float64(7), "f": 1e-9, "g": 1e21, "h": "中文\u2028"},
		{"n": json.Number("12345678901234567890"), "i": int64(-3), "j": 4},
		{"nested": map[string]any{"k": []any{1, "a"}}}, // delegated to encoding/json
		{"bad": json.Number("abc")}, // invalid number: encoding/json error
	}
	for _, m := range maps {
		want, werr := json.Marshal(m)
		got, gerr := marshalFlatMap(m)
		if (werr == nil) != (gerr == nil) {
			t.Fatalf("%v: error mismatch: %v vs %v", m, werr, gerr)
		}
		if werr != nil {
			continue
		}
		if string(want) != string(got) {
			t.Fatalf("%v:\nwant %s\ngot  %s", m, want, got)
		}
		var a, b map[string]any
		if err := json.Unmarshal(want, &a); err != nil {
			t.Fatal(err)
		}
		b, err := unmarshalFlatMap(want)
		if err != nil {
			t.Fatalf("unmarshalFlatMap(%s): %v", want, err)
		}
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("%s:\nwant %#v\ngot  %#v", want, a, b)
		}
	}
	if _, err := unmarshalFlatMap([]byte(`{"a":`)); err == nil {
		t.Fatal("truncated JSON must be an error")
	}
}
