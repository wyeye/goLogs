package sysinfo_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	"github.com/wyeye/goLogs/server/internal/platform/sysinfo"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

var fixedNow = time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)

func newServer(t *testing.T) *httptest.Server {
	t.Helper()
	h := sysinfo.New(sysinfo.Config{
		Version:       "1.2.3",
		NodeID:        "node-a",
		Roles:         []string{"collector", "query"},
		BucketTZ:      "Asia/Shanghai",
		HotDays:       15,
		ColdDays:      180,
		HotMinLevel:   "WARN",
		SealLag:       5 * time.Minute,
		SegmentMaxAge: 5 * time.Minute,
		Clock:         kernel.NewFakeClock(fixedNow),
	})
	mux := http.NewServeMux()
	h.Routes(mux)
	srv := httptest.NewServer(httpx.ConsoleAuth([]string{"console-token"})(mux))
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, url, token string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp, body
}

func TestSystemInfoRequiresConsoleToken(t *testing.T) {
	srv := newServer(t)

	resp, body := get(t, srv.URL+sysinfo.Path, "")
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	require.Contains(t, string(body), httpx.CodeUnauthorized)

	resp, _ = get(t, srv.URL+sysinfo.Path, "wrong-token")
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	resp, body = get(t, srv.URL+sysinfo.Path, "console-token")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
	require.JSONEq(t, `{
	  "version": "1.2.3",
	  "node_id": "node-a",
	  "roles": ["collector", "query"],
	  "server_time_us": 1748779200000000,
	  "bucket_tz": "Asia/Shanghai",
	  "retention": {"hot_days": 15, "cold_days": 180, "hot_min_level": "WARN"},
	  "query": {"seal_lag_seconds": 300},
	  "chunker": {"segment_max_age_seconds": 300}
	}`, string(body))

	// No secret material of the process is part of the response.
	for _, secret := range []string{"console-token", "password", "dsn", "secret", "access_key"} {
		require.NotContains(t, string(body), secret)
	}
}

func TestSystemInfoEmptyRolesIsArray(t *testing.T) {
	h := sysinfo.New(sysinfo.Config{Clock: kernel.NewFakeClock(fixedNow)})
	var resp sysinfo.Response
	resp = h.Info()
	roles, err := json.Marshal(resp.Roles)
	require.NoError(t, err)
	require.JSONEq(t, `[]`, string(roles))
}
