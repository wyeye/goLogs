package domain

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func TestSpanAppendJSONMatchesMarshal(t *testing.T) {
	spans := []Span{
		{},
		{TraceID: "0123456789abcdef0123456789abcdef", SpanID: "0123456789abcdef", Service: "s", Name: "GET /x", Kind: KindServer, StartUS: 1, DurationUS: 2, Status: StatusError, RecvUS: 3},
		{TraceID: "a", SpanID: "b", ParentSpanID: "c", Service: "s", Instance: "i", Name: "<n>&\n\xff\u2028", Kind: SpanKind(77), Status: SpanStatus(77),
			StatusMessage: "m \"q\"", Attrs: map[string]any{"b": "x", "a": json.Number("12"), "c": true, "d": nil, "e": 1.5, "f": 1e-9},
			Flags: kernel.FlagTsSkewed | kernel.FlagTruncated},
		{Name: "n", Attrs: map[string]any{"n": []any{1}}},
		{Name: "n", Attrs: map[string]any{}},
		{Name: "n", Flags: kernel.FlagTruncated},
	}
	for i := range spans {
		want, err := json.Marshal(&spans[i])
		if err != nil {
			t.Fatal(err)
		}
		got, err := spans[i].AppendJSON([]byte("p:"))
		if err != nil {
			t.Fatal(err)
		}
		got = got[2:]
		var a, b any
		for _, p := range []struct {
			in  []byte
			out *any
		}{{want, &a}, {got, &b}} {
			d := json.NewDecoder(bytes.NewReader(p.in))
			d.UseNumber()
			if err := d.Decode(p.out); err != nil {
				t.Fatalf("%d invalid json %q: %v", i, p.in, err)
			}
		}
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("%d mismatch\nwant %s\ngot  %s", i, want, got)
		}
	}
}
