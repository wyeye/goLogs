package domain

import (
	"reflect"
	"testing"
)

var fastLogCases = []string{
	`{"ts_us":1700000000000000,"level":"INFO","msg":"hello"}`,
	` { "ts_us" : 1 , "level" : "WARN" , "msg" : "" } `,
	`{"ts_us":1,"level":"ERROR","msg":"x","trace_id":"0123456789abcdef0123456789abcdef","span_id":"0123456789abcdef","logger":"l","thread":"t","caller":"c.go:1"}`,
	`{"ts_us":1,"level":"INFO","msg":"a\nb\t\"q\"\\ \/ \u00e9 \u4e2d \b\f\r"}`,
	`{"ts_us":1,"level":"INFO","msg":"中文 😀 ok"}`,
	`{"ts_us":1,"level":"INFO","msg":"\ud83d\ude00"}`,
	`{"ts_us":1,"level":"INFO","msg":"\ud83d"}`,
	`{"ts_us":1,"level":"INFO","msg":"bad\xff"}`,
	"{\"ts_us\":1,\"level\":\"INFO\",\"msg\":\"ctl\x01\"}",
	`{"ts_us":1,"level":"INFO","msg":"x","fields":{"a":1,"b":"s","c":true,"d":false,"e":null,"f":1.5,"g":-2e3,"h":12345678901234567890}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","fields":{}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","fields":null}`,
	`{"ts_us":1,"level":"INFO","msg":"x","fields":{"a":{"n":1},"b":[1,2]}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","fields":{"a":1,"a":2}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","fields":{"a":01}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","fields":{"a":-}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","fields":{"a":1.}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","fields":{"a\u0062":"v"}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","error":{"type":"E","message":"m","stack":"s\nt"}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","error":{}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","error":null}`,
	`{"ts_us":1,"level":"INFO","msg":"x","error":{"type":"E","extra":1}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","error":{"Type":"E"}}`,
	`{"ts_us":1,"level":"INFO","msg":"x","unknown":1}`,
	`{"ts_us":1,"level":"INFO","Msg":"y","msg":"x"}`,
	`{"TS_US":1,"level":"INFO","msg":"x"}`,
	`{"ts_us":1,"ts_us":2,"level":"INFO","msg":"x"}`,
	`{"ts_us":1.0,"level":"INFO","msg":"x"}`,
	`{"ts_us":1e3,"level":"INFO","msg":"x"}`,
	`{"ts_us":"1","level":"INFO","msg":"x"}`,
	`{"ts_us":null,"level":"INFO","msg":"x"}`,
	`{"ts_us":9223372036854775808,"level":"INFO","msg":"x"}`,
	`{"ts_us":-0,"level":"INFO","msg":"x"}`,
	`{"level":"INFO","msg":"x"}`,
	`{"ts_us":1,"level":null,"msg":"x"}`,
	`{"ts_us":1,"level":"INFO","msg":null}`,
	`{"ts_us":1,"level":"INFO","msg":5}`,
	`{"ts_us":1,"level":"INFO","msg":"x",}`,
	`{"ts_us":1,"level":"INFO","msg":"x"} trailing`,
	`{"ts_us":1,"level":"INFO","msg":"x"`,
	`{"ts_us":1 "level":"INFO"}`,
	`{}`,
	`{ }`,
	`null`,
	`[]`,
	`"str"`,
	`123`,
	``,
	`{`,
	`{"ts_us":1,"level":"INFO","msg":"x\`,
	`{"ts_us":1,"level":"INFO","msg":"\q"}`,
	`{"ts_us":1,"level":"INFO","msg":"\u12"}`,
	`{"ts_us":1,"level":"INFO","msg":"\uzzzz"}`,
	`{"ts_us":1,"level":"INFO","msg":"x","trace_id":5}`,
	`{"ts_us":1,"level":"INFO","msg":"x","trace_id":null}`,
}

func checkSameDecode(t *testing.T, raw []byte) {
	t.Helper()
	var want, got LogItem
	werr := decodeItem(raw, &want)
	gerr := decodeLogItem(raw, &got)
	if (werr == nil) != (gerr == nil) {
		t.Fatalf("%q: error mismatch: reference=%v fast=%v", raw, werr, gerr)
	}
	if werr != nil {
		return
	}
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("%q:\nreference=%#v\nfast     =%#v", raw, want, got)
	}
}

func TestDecodeLogItemMatchesReference(t *testing.T) {
	for _, c := range fastLogCases {
		checkSameDecode(t, []byte(c))
	}
}

func TestFastDecodeLogItemTakesCommonPath(t *testing.T) {
	var it LogItem
	if !fastDecodeLogItem([]byte(`{"ts_us":1,"level":"INFO","msg":"hi","fields":{"a":1,"b":"x"},"error":{"type":"E"}}`), &it) {
		t.Fatal("common record must use the fast path")
	}
}

func FuzzDecodeLogItem(f *testing.F) {
	for _, c := range fastLogCases {
		f.Add([]byte(c))
	}
	f.Fuzz(func(t *testing.T, raw []byte) { checkSameDecode(t, raw) })
}

var fastSpanCases = []string{
	`{"trace_id":"0123456789abcdef0123456789abcdef","span_id":"0123456789abcdef","parent_span_id":"fedcba9876543210","name":"GET /x","kind":"SERVER","start_us":1,"duration_us":2,"status":"OK","status_message":"m","attrs":{"a":1,"b":"x","c":true}}`,
	`{"trace_id":"a","span_id":"b","name":"n","start_us":1,"duration_us":0}`,
	`{"trace_id":"a","span_id":"b","name":"n","start_us":1.5,"duration_us":0}`,
	`{"trace_id":"a","span_id":"b","name":"n","start_us":1,"duration_us":-1}`,
	`{"trace_id":"a","span_id":"b","name":null,"start_us":1,"duration_us":0}`,
	`{"trace_id":"a","span_id":"b","name":"n","name":"m"}`,
	`{"trace_id":"a","Span_ID":"b"}`,
	`{"attrs":{"a":{"b":1}}}`, `{"attrs":null}`, `{"attrs":{}}`, `{}`, `null`, `[]`, ``, `{"name":"\ud83d"}`,
	`{"name":"x"} y`, `{"name":"x",}`,
}

func checkSameSpanDecode(t *testing.T, raw []byte) {
	t.Helper()
	var want, got SpanItem
	werr := decodeItem(raw, &want)
	gerr := decodeSpanItem(raw, &got)
	if (werr == nil) != (gerr == nil) {
		t.Fatalf("%q: error mismatch: reference=%v fast=%v", raw, werr, gerr)
	}
	if werr == nil && !reflect.DeepEqual(want, got) {
		t.Fatalf("%q:\nreference=%#v\nfast     =%#v", raw, want, got)
	}
}

func TestDecodeSpanItemMatchesReference(t *testing.T) {
	for _, c := range fastSpanCases {
		checkSameSpanDecode(t, []byte(c))
	}
	var it SpanItem
	if !fastDecodeSpanItem([]byte(fastSpanCases[0]), &it) {
		t.Fatal("common span must use the fast path")
	}
}

func FuzzDecodeSpanItem(f *testing.F) {
	for _, c := range fastSpanCases {
		f.Add([]byte(c))
	}
	f.Fuzz(func(t *testing.T, raw []byte) { checkSameSpanDecode(t, raw) })
}
