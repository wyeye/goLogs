package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestHasBearerConstantTimeDigest pins the token comparison helper used by
// /metrics and the detailed /readyz: equal tokens of any length match, different
// tokens (including a different length) do not, and no length pre-check is
// needed because both sides are hashed first.
func TestHasBearerConstantTimeDigest(t *testing.T) {
	const want = "metrics-token-0123456789"
	for _, tc := range []struct {
		name   string
		header string
		want   bool
	}{
		{"exact", "Bearer " + want, true},
		{"case and spaces", "  bearer   " + want + "  ", true},
		{"shorter", "Bearer short", false},
		{"longer", "Bearer " + want + "-extra", false},
		{"empty", "Bearer ", false},
		{"wrong scheme", "Basic " + want, false},
		{"missing", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			require.Equal(t, tc.want, hasBearer(req, want))
		})
	}
}

// TestTokenRequiredRejectsWrongLength: the length leak fix must not change the
// endpoint's behaviour.
func TestTokenRequiredRejectsWrongLength(t *testing.T) {
	const token = "metrics-token-0123456789"
	h := tokenRequired(token, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	for header, status := range map[string]int{
		"Bearer " + token:                           http.StatusOK,
		"Bearer " + token + "suffix":                http.StatusUnauthorized,
		"Bearer " + token[:len(token)-1]:            http.StatusUnauthorized,
		"Bearer " + strings.Repeat("x", len(token)): http.StatusUnauthorized,
	} {
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set("Authorization", header)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		require.Equal(t, status, rec.Code, header)
	}
}
