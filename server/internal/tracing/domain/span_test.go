package domain

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSpanJSONShape(t *testing.T) {
	s := Span{TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", SpanID: "00f067aa0ba902b7", Service: "s", Name: "n",
		Kind: KindServer, Status: StatusError, StartUS: 1, DurationUS: 2}
	b, _ := json.Marshal(s)
	str := string(b)
	for _, want := range []string{`"kind":"SERVER"`, `"status":"ERROR"`} {
		if !strings.Contains(str, want) {
			t.Errorf("missing %s in %s", want, str)
		}
	}
	if strings.Contains(str, "parent_span_id") {
		t.Error("empty parent must be omitted")
	}
	var back Span
	if err := json.Unmarshal(b, &back); err != nil || back.Kind != KindServer || back.Status != StatusError || !back.IsRoot() {
		t.Fatalf("roundtrip: %v %+v", err, back)
	}
	if _, ok := ParseSpanKind("bogus"); ok {
		t.Error("bogus kind accepted")
	}
}
