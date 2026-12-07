package httpapi

import (
	"encoding/json"
	"net/http/httptest"
	"time"
)

// fixedNow is the fake clock of the handler tests.
var fixedNow = time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)

// decodeJSON decodes the recorder body into v.
func decodeJSON(rec *httptest.ResponseRecorder, v any) error {
	return json.Unmarshal(rec.Body.Bytes(), v)
}

// ptr returns a pointer to v (for optional DTO fields).
func ptr[T any](v T) *T { return &v }
