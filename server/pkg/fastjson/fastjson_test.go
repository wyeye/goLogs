package fastjson

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
)

var cases = []string{
	`{}`, ` { } `, `{"a":1}`, `{"a":1.5,"b":"x","c":true,"d":false,"e":null,"f":-0,"g":1e2,"h":12345678901234567890}`,
	`{"a":"\n\t\"\\\/\u00e9\u4e2d"}`, `{"a":"\ud83d\ude00"}`, `{"a":"\ud83d"}`, "{\"a\":\"\xff\"}", "{\"a\":\"\x01\"}",
	`{"a":{"b":1}}`, `{"a":[1]}`, `{"a":1,"a":2}`, `{"a":01}`, `{"a":1.}`, `{"a":-}`, `{"a":1e}`, `{"a":1e999}`,
	`{"a":1,}`, `{"a":1`, `{"a"`, `{`, ``, `null`, `[]`, `{"a":1} x`, `{"a":tru}`, `{"a":nul}`, `{"a":"\q"}`,
	`{"k\u0041":1}`, `{"中":"文"}`,
}

func check(t *testing.T, in []byte, useNumber bool) {
	t.Helper()
	got, ok := DecodeFlatObject(in, useNumber)
	if !ok {
		return // fallback: always safe
	}
	var want map[string]any
	d := json.NewDecoder(bytes.NewReader(in))
	if useNumber {
		d.UseNumber()
	}
	if err := d.Decode(&want); err != nil {
		t.Fatalf("%q: fast path accepted input the reference rejects: %v", in, err)
	}
	// Decoder ignores trailing data; the fast path must not have accepted any.
	if !json.Valid(in) {
		t.Fatalf("%q: accepted invalid JSON", in)
	}
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("%q (useNumber=%v):\nwant %#v\ngot  %#v", in, useNumber, want, got)
	}
}

func TestDecodeFlatObject(t *testing.T) {
	for _, c := range cases {
		check(t, []byte(c), true)
		check(t, []byte(c), false)
	}
	if _, ok := DecodeFlatObject([]byte(`{"a":1,"b":"x"}`), false); !ok {
		t.Fatal("simple object must be handled")
	}
}

func FuzzDecodeFlatObject(f *testing.F) {
	for _, c := range cases {
		f.Add([]byte(c))
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		check(t, in, true)
		check(t, in, false)
	})
}
