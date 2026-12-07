package domain

import (
	"encoding/json"
	"reflect"
	"testing"
)

var fastBatchCases = []string{
	`{"v":1,"batch_id":"b-1","resource":{"service":"svc","instance":"i","version":"1","env":"prod","host":"h","lang":"go","sdk":"x"},"logs":[{"ts_us":1,"level":"INFO","msg":"a"},{"ts_us":2,"level":"INFO","msg":"b\"}"}]}`,
	` { "v" : 1 , "resource" : { "service" : "s" , "instance" : "i" } , "logs" : [ { "a" : [ 1 , 2.5e3 , -0 , true , false , null , "x" ] } , 7 , "s" , null , [ ] , { } ] } `,
	`{"v":1,"resource":{"service":"s","instance":"i"},"logs":[]}`,
	`{"v":1,"resource":{"service":"s","instance":"i"}}`,
	`{"v":1,"resource":{"service":"s","instance":"i"},"logs":null}`,
	`{"v":1,"resource":null,"logs":[]}`,
	`{"v":1,"resource":{},"logs":[]}`,
	`{"v":1.0,"resource":{"service":"s"},"logs":[]}`,
	`{"v":"1","resource":{"service":"s"},"logs":[]}`,
	`{"v":2,"resource":{"service":"s"},"logs":[]}`,
	`{"v":1,"v":1,"logs":[]}`,
	`{"V":1,"Logs":[]}`,
	`{"v":1,"extra":{"a":1},"logs":[]}`,
	`{"v":1,"resource":{"service":"s","extra":1},"logs":[]}`,
	`{"v":1,"logs":[{"a":1},]}`,
	`{"v":1,"logs":[{"a":1}`,
	`{"v":1,"logs":[{"a":01}]}`,
	`{"v":1,"logs":[{"a":"\q"}]}`,
	`{"v":1,"logs":[{"a":"\u12"}]}`,
	"{\"v\":1,\"logs\":[{\"a\":\"\x01\"}]}",
	"{\"v\":1,\"logs\":[{\"a\":\"\xff\"}]}",
	`{"v":1,"logs":[{"a":tru}]}`,
	`{"v":1,"logs":[{"a":1} x]}`,
	`{"v":1,"logs":{}}`,
	`{"v":1,"logs":[1]} trailing`,
	`{}`, ` `, ``, `null`, `[]`, `{`, `{"v"`, `{"v":}`,
	`{"v":1,"logs":[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[1]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]}`,
}

func checkSameBatch(t *testing.T, body []byte, key string) {
	t.Helper()
	var want logBatchJSON
	if key == "spans" {
		var sw spanBatchJSON
		if err := json.Unmarshal(body, &sw); err != nil {
			if _, _, _, _, ok := fastDecodeBatch(body, key); ok {
				t.Fatalf("%q: fast path accepted input the reference rejects: %v", body, err)
			}
			return
		}
		want = logBatchJSON{V: sw.V, BatchID: sw.BatchID, Resource: sw.Resource, Logs: sw.Spans}
	} else if err := json.Unmarshal(body, &want); err != nil {
		if _, _, _, _, ok := fastDecodeBatch(body, key); ok {
			t.Fatalf("%q: fast path accepted input the reference rejects: %v", body, err)
		}
		return
	}
	v, id, res, recs, ok := fastDecodeBatch(body, key)
	if !ok {
		return
	}
	got := logBatchJSON{V: v, BatchID: id, Resource: res, Logs: recs}
	// An absent array is nil for the reference and may be nil or empty here.
	if len(want.Logs) == 0 && len(got.Logs) == 0 {
		want.Logs, got.Logs = nil, nil
	}
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("%q:\nreference=%+v\nfast     =%+v", body, want, got)
	}
}

func TestFastDecodeBatchMatchesReference(t *testing.T) {
	for _, c := range fastBatchCases {
		checkSameBatch(t, []byte(c), "logs")
		checkSameBatch(t, []byte(c), "spans")
	}
	if _, _, _, _, ok := fastDecodeBatch([]byte(fastBatchCases[0]), "logs"); !ok {
		t.Fatal("common batch must use the fast path")
	}
}

func FuzzFastDecodeBatch(f *testing.F) {
	for _, c := range fastBatchCases {
		f.Add([]byte(c))
	}
	f.Fuzz(func(t *testing.T, body []byte) { checkSameBatch(t, body, "logs") })
}
