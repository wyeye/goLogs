package glseg

import (
	"encoding/json"

	"github.com/wyeye/goLogs/server/pkg/fastjson"
)

// marshalFlatMap encodes a fields/attrs map for a row. Maps of scalar values
// (what the collector stores) take a reflection-free path; anything else is
// delegated to encoding/json. The result is always a fresh slice.
func marshalFlatMap(m map[string]any) ([]byte, error) {
	var stack [512]byte
	if b, ok := fastjson.AppendFlatMap(stack[:0], m); ok {
		return append([]byte(nil), b...), nil
	}
	return json.Marshal(m)
}

// unmarshalFlatMap decodes a stored fields/attrs object like json.Unmarshal
// into a map[string]any (numbers become float64).
func unmarshalFlatMap(b []byte) (map[string]any, error) {
	if m, ok := fastjson.DecodeFlatObject(b, false); ok {
		return m, nil
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return m, nil
}

func unmarshalFlatMapInto(b []byte, dst *map[string]any) error {
	m, err := unmarshalFlatMap(b)
	if err != nil {
		return err
	}
	*dst = m
	return nil
}
