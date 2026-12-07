package domain

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func TestLogRecordJSONShape(t *testing.T) {
	r := LogRecord{ID: 7280000000000001, TsUS: 2, RecvUS: 1, Level: kernel.LevelError, Service: "s", Msg: "m",
		TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", Flags: kernel.FlagTsSkewed}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	for _, want := range []string{`"id":"7280000000000001"`, `"level":"ERROR"`, `"flags":{"ts_skewed":true}`, `"msg":"m"`} {
		if !strings.Contains(s, want) {
			t.Errorf("missing %s in %s", want, s)
		}
	}
	if strings.Contains(s, "instance") || strings.Contains(s, "fields") || strings.Contains(s, "error") {
		t.Errorf("empty fields must be omitted: %s", s)
	}
	var back LogRecord
	if err := json.Unmarshal(b, &back); err != nil || back.ID != r.ID || back.Flags != r.Flags {
		t.Fatalf("roundtrip failed: %v %+v", err, back)
	}
}

func TestSortRecords(t *testing.T) {
	recs := []LogRecord{{ID: 3, TsUS: 5}, {ID: 1, TsUS: 5}, {ID: 2, TsUS: 1}}
	SortRecords(recs)
	if recs[0].ID != 2 || recs[1].ID != 1 || recs[2].ID != 3 {
		t.Fatalf("bad order: %+v", recs)
	}
}
