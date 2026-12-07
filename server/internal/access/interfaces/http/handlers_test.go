package http_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/internal/access/infrastructure/memory"
	accesshttp "github.com/wyeye/goLogs/server/internal/access/interfaces/http"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

var (
	baseTime = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	baseUS   = baseTime.UnixMicro()
)

// seqIDs is a deterministic ID generator starting at 1000.
type seqIDs struct {
	mu sync.Mutex
	n  int64
}

func (g *seqIDs) Next(time.Time) kernel.RecordID {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.n++
	return kernel.RecordID(1000 + g.n)
}

type env struct {
	t     *testing.T
	srv   *httptest.Server
	store *memory.Store
	clock *kernel.FakeClock
	ids   *seqIDs
}

func newEnv(t *testing.T, opts ...accesshttp.Option) *env {
	return newEnvWith(t, nil, nil, opts...)
}

// newEnvWith builds the env over an optional application repository wrapper and
// an optional id generator (both default to the in-memory store and seqIDs).
func newEnvWith(t *testing.T, repo domain.ApplicationRepository, ids kernel.IDGenerator, opts ...accesshttp.Option) *env {
	t.Helper()
	e := &env{
		t:     t,
		store: memory.New(),
		clock: kernel.NewFakeClock(baseTime),
		ids:   &seqIDs{},
	}
	applications := repo
	if applications == nil {
		applications = e.store
	}
	generator := ids
	if generator == nil {
		generator = e.ids
	}
	svc, err := application.NewService(application.ServiceConfig{
		Applications: applications,
		Rules:        e.store,
		Clock:        e.clock,
		IDs:          generator,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	mux := http.NewServeMux()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	all := append([]accesshttp.Option{accesshttp.WithLogger(logger)}, opts...)
	accesshttp.Routes(mux, svc, all...)
	e.srv = httptest.NewServer(mux)
	t.Cleanup(e.srv.Close)
	return e
}

// request performs one HTTP call and returns status, body and headers.
func (e *env) request(method, path string, body string) (int, []byte, http.Header) {
	e.t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, e.srv.URL+path, rdr)
	require.NoError(e.t, err)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(e.t, err)
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(e.t, err)
	return resp.StatusCode, data, resp.Header
}

// mustCreateApp creates an app through the API and returns its id as a string.
func (e *env) mustCreateApp(name, body string) string {
	e.t.Helper()
	if body == "" {
		body = `{"name":"` + name + `"}`
	}
	status, data, _ := e.request(http.MethodPost, "/api/v1/apps", body)
	require.Equal(e.t, http.StatusCreated, status, string(data))
	var app struct {
		ID string `json:"id"`
	}
	require.NoError(e.t, json.Unmarshal(data, &app))
	return app.ID
}

func TestCreateAndListApps(t *testing.T) {
	e := newEnv(t)
	status, data, hdr := e.request(http.MethodPost, "/api/v1/apps",
		`{"name":"acme-mall","quota":{"daily_bytes":5368709120,"rate_bps":2097152}}`)
	require.Equal(t, http.StatusCreated, status, string(data))
	require.Equal(t, "application/json", hdr.Get("Content-Type"))
	require.JSONEq(t, `{
		"id":"1001",
		"name":"acme-mall",
		"status":"ACTIVE",
		"quota":{"daily_bytes":5368709120,"rate_bps":2097152},
		"created_us":1735689600000000,
		"keys":[]
	}`, string(data))

	status, data, _ = e.request(http.MethodGet, "/api/v1/apps", "")
	require.Equal(t, http.StatusOK, status)
	require.JSONEq(t, `{"items":[{
		"id":"1001",
		"name":"acme-mall",
		"status":"ACTIVE",
		"quota":{"daily_bytes":5368709120,"rate_bps":2097152},
		"created_us":1735689600000000,
		"keys":[]
	}]}`, string(data))

	status, data, _ = e.request(http.MethodGet, "/api/v1/apps/1001", "")
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, string(data), `"id":"1001"`)

	// Unlimited quota and a disabled app with a description.
	status, data, _ = e.request(http.MethodPost, "/api/v1/apps",
		`{"name":"legacy-crm","status":"DISABLED","description":"old system","quota":null}`)
	require.Equal(t, http.StatusCreated, status, string(data))
	require.JSONEq(t, `{
		"id":"1002",
		"name":"legacy-crm",
		"description":"old system",
		"status":"DISABLED",
		"quota":{"daily_bytes":null,"rate_bps":null},
		"created_us":1735689600000000,
		"keys":[]
	}`, string(data))

	status, data, _ = e.request(http.MethodGet, "/api/v1/apps?limit=1&offset=1", "")
	require.Equal(t, http.StatusOK, status)
	var list struct {
		Items []struct {
			ID string `json:"id"`
		} `json:"items"`
	}
	require.NoError(t, json.Unmarshal(data, &list))
	require.Len(t, list.Items, 1)
	require.Equal(t, "1002", list.Items[0].ID)
}

func TestPatchApp(t *testing.T) {
	e := newEnv(t)
	id := e.mustCreateApp("acme-mall", "")

	status, data, _ := e.request(http.MethodPatch, "/api/v1/apps/"+id,
		`{"status":"DISABLED","description":"legacy","quota":{"daily_bytes":1024,"rate_bps":null}}`)
	require.Equal(t, http.StatusOK, status, string(data))
	require.JSONEq(t, `{
		"id":"1001","name":"acme-mall","description":"legacy","status":"DISABLED",
		"quota":{"daily_bytes":1024,"rate_bps":null},
		"created_us":1735689600000000,"keys":[]
	}`, string(data))

	// Explicit quota null means unlimited for both fields.
	e.clock.Advance(time.Second)
	status, data, _ = e.request(http.MethodPatch, "/api/v1/apps/"+id, `{"quota":null,"status":"ACTIVE"}`)
	require.Equal(t, http.StatusOK, status, string(data))
	require.JSONEq(t, `{
		"id":"1001","name":"acme-mall","description":"legacy","status":"ACTIVE",
		"quota":{"daily_bytes":null,"rate_bps":null},
		"created_us":1735689600000000,"keys":[]
	}`, string(data))

	// Rename.
	status, data, _ = e.request(http.MethodPatch, "/api/v1/apps/"+id, `{"name":"acme-mall-2"}`)
	require.Equal(t, http.StatusOK, status, string(data))
	require.Contains(t, string(data), `"name":"acme-mall-2"`)

	// Empty body is a no-op.
	status, data, _ = e.request(http.MethodPatch, "/api/v1/apps/"+id, "")
	require.Equal(t, http.StatusOK, status, string(data))

	// Validation failures.
	for _, tc := range []struct {
		body string
		want string
	}{
		{`{"status":"PAUSED"}`, "status must be ACTIVE or DISABLED"},
		{`{"quota":{"daily_bytes":0}}`, "quota values must be null (unlimited)"},
		{`{"quota":{"daily_bytes":-1}}`, "quota values must be null (unlimited)"},
		{`{"quota":{"unknown":1}}`, "invalid quota object"},
		{`{"name":"bad name"}`, "application name must be 1..64 chars"},
		{`{"bogus":1}`, "invalid JSON body"},
	} {
		status, data, _ = e.request(http.MethodPatch, "/api/v1/apps/"+id, tc.body)
		require.Equal(t, http.StatusBadRequest, status, tc.body)
		require.Contains(t, string(data), `"code":"INVALID_PARAM"`, string(data))
		require.Contains(t, string(data), tc.want, string(data))
	}

	// Rename conflict.
	e.mustCreateApp("taken", "")
	status, data, _ = e.request(http.MethodPatch, "/api/v1/apps/"+id, `{"name":"taken"}`)
	require.Equal(t, http.StatusConflict, status)
	require.Contains(t, string(data), `"code":"CONFLICT"`)
}

func TestIssueAndRevokeKey(t *testing.T) {
	e := newEnv(t)
	id := e.mustCreateApp("acme-mall", "")

	status, data, headers := e.request(http.MethodPost, "/api/v1/apps/"+id+"/keys", "")
	require.Equal(t, http.StatusCreated, status, string(data))
	// The body carries the one-time plaintext key: it must not be cached.
	require.Equal(t, "no-store", headers.Get("Cache-Control"))
	var created struct {
		Key struct {
			ID        string `json:"id"`
			AppID     string `json:"app_id"`
			Prefix    string `json:"prefix"`
			Status    string `json:"status"`
			CreatedUS int64  `json:"created_us"`
		} `json:"key"`
		Plaintext string `json:"plaintext"`
	}
	require.NoError(t, json.Unmarshal(data, &created))
	require.Equal(t, "1002", created.Key.ID)
	require.Equal(t, "1001", created.Key.AppID)
	require.Equal(t, "gl_prod_", created.Plaintext[:8])
	require.Regexp(t, `^gl_prod_[0-9A-Za-z]{32}$`, created.Plaintext)
	require.Equal(t, created.Plaintext[:12], created.Key.Prefix)
	require.Regexp(t, `^gl_prod_[0-9A-Za-z]{4}$`, created.Key.Prefix)
	require.Equal(t, "ACTIVE", created.Key.Status)
	require.Equal(t, baseUS, created.Key.CreatedUS)
	// Response contains exactly the documented fields.
	require.JSONEq(t, `{
		"key":{"id":"1002","app_id":"1001","prefix":"`+created.Key.Prefix+`","status":"ACTIVE","expires_us":null,"created_us":1735689600000000},
		"plaintext":"`+created.Plaintext+`"
	}`, string(data))
	// Only the hash is stored.
	_, _, err := e.store.FindKeyByHash(t.Context(), domain.HashAPIKey(created.Plaintext))
	require.NoError(t, err)

	// Environment selector.
	status, data, _ = e.request(http.MethodPost, "/api/v1/apps/"+id+"/keys", `{"env":"test"}`)
	require.Equal(t, http.StatusCreated, status, string(data))
	require.Contains(t, string(data), `"prefix":"gl_test_`)

	// The app view lists both keys.
	status, data, _ = e.request(http.MethodGet, "/api/v1/apps/"+id, "")
	require.Equal(t, http.StatusOK, status)
	var app struct {
		Keys []struct {
			ID     string `json:"id"`
			AppID  string `json:"app_id"`
			Status string `json:"status"`
		} `json:"keys"`
	}
	require.NoError(t, json.Unmarshal(data, &app))
	require.Len(t, app.Keys, 2)
	require.Equal(t, "1002", app.Keys[0].ID)
	require.Equal(t, "1003", app.Keys[1].ID)
	require.Equal(t, "ACTIVE", app.Keys[0].Status)

	// Revoke, idempotency and unknown keys.
	status, data, _ = e.request(http.MethodDelete, "/api/v1/apps/"+id+"/keys/1002", "")
	require.Equal(t, http.StatusNoContent, status)
	require.Empty(t, data)
	status, data, _ = e.request(http.MethodDelete, "/api/v1/apps/"+id+"/keys/1002", "")
	require.Equal(t, http.StatusBadRequest, status)
	require.Contains(t, string(data), "already revoked")
	status, data, _ = e.request(http.MethodDelete, "/api/v1/apps/"+id+"/keys/9999", "")
	require.Equal(t, http.StatusNotFound, status)
	require.Contains(t, string(data), `"code":"NOT_FOUND"`)

	// Revoked key is shown with revoked_us.
	status, data, _ = e.request(http.MethodGet, "/api/v1/apps/"+id, "")
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, string(data), `"status":"REVOKED"`)
	require.Contains(t, string(data), `"revoked_us":1735689600000000`)
}

func TestAppViewReturnsLastUsedUS(t *testing.T) {
	e := newEnv(t)
	id := e.mustCreateApp("acme-mall", "")

	status, data, _ := e.request(http.MethodPost, "/api/v1/apps/"+id+"/keys", "")
	require.Equal(t, http.StatusCreated, status, string(data))
	var created struct {
		Key struct {
			ID string `json:"id"`
		} `json:"key"`
	}
	require.NoError(t, json.Unmarshal(data, &created))
	keyID, err := strconv.ParseInt(created.Key.ID, 10, 64)
	require.NoError(t, err)

	// A key that never authenticated omits last_used_us (omitempty / null).
	status, data, _ = e.request(http.MethodGet, "/api/v1/apps/"+id, "")
	require.Equal(t, http.StatusOK, status, string(data))
	require.NotContains(t, string(data), "last_used_us")

	// The authenticator's usage flusher writes it through TouchKeys; the admin
	// view and the application list expose the value in microseconds.
	usedUS := baseUS + 42
	require.NoError(t, e.store.TouchKeys(context.Background(), map[int64]int64{keyID: usedUS}))
	status, data, _ = e.request(http.MethodGet, "/api/v1/apps/"+id, "")
	require.Equal(t, http.StatusOK, status, string(data))
	require.Contains(t, string(data), `"last_used_us":`+strconv.FormatInt(usedUS, 10))

	status, data, _ = e.request(http.MethodGet, "/api/v1/apps", "")
	require.Equal(t, http.StatusOK, status, string(data))
	require.Contains(t, string(data), `"last_used_us":`+strconv.FormatInt(usedUS, 10))
}

func TestIssueKeyExpiresUSJSON(t *testing.T) {
	e := newEnv(t)
	id := e.mustCreateApp("acme-mall", "")
	expires := baseUS + 3600*1_000_000

	status, data, _ := e.request(http.MethodPost, "/api/v1/apps/"+id+"/keys",
		`{"expires_us":`+strconv.FormatInt(expires, 10)+`}`)
	require.Equal(t, http.StatusCreated, status, string(data))
	var created struct {
		Key struct {
			Prefix    string `json:"prefix"`
			ExpiresUS *int64 `json:"expires_us"`
		} `json:"key"`
		Plaintext string `json:"plaintext"`
	}
	require.NoError(t, json.Unmarshal(data, &created))
	require.NotNil(t, created.Key.ExpiresUS)
	require.Equal(t, expires, *created.Key.ExpiresUS)
	require.JSONEq(t, `{
		"key":{"id":"1002","app_id":"1001","prefix":"`+created.Key.Prefix+`","status":"ACTIVE","expires_us":`+strconv.FormatInt(expires, 10)+`,"created_us":1735689600000000},
		"plaintext":"`+created.Plaintext+`"
	}`, string(data))

	// The application view carries the same expiry.
	status, data, _ = e.request(http.MethodGet, "/api/v1/apps/"+id, "")
	require.Equal(t, http.StatusOK, status, string(data))
	require.Contains(t, string(data), `"expires_us":`+strconv.FormatInt(expires, 10))

	// A key without expiry serialises it as null (the field is always present).
	status, data, _ = e.request(http.MethodPost, "/api/v1/apps/"+id+"/keys", "")
	require.Equal(t, http.StatusCreated, status, string(data))
	require.Contains(t, string(data), `"expires_us":null`)
}

func TestIssueKeyValidation(t *testing.T) {
	e := newEnv(t)
	id := e.mustCreateApp("acme-mall", "")

	for _, tc := range []struct{ body, want string }{
		{`{"env":"PROD"}`, "key environment must be 1..8 chars"},
		{`{"env":"p-1"}`, "key environment must be 1..8 chars"},
		{`{"expires_us":1735689500000000}`, "expiry must be in the future"},
		{`{"bogus":true}`, "invalid JSON body"},
	} {
		status, data, _ := e.request(http.MethodPost, "/api/v1/apps/"+id+"/keys", tc.body)
		require.Equal(t, http.StatusBadRequest, status, tc.body)
		require.Contains(t, string(data), tc.want, string(data))
	}

	// Unknown app.
	status, data, _ := e.request(http.MethodPost, "/api/v1/apps/999/keys", "")
	require.Equal(t, http.StatusNotFound, status, string(data))

	// Six keys: the sixth violates the 5-active-key invariant.
	for i := 0; i < 5; i++ {
		status, data, _ = e.request(http.MethodPost, "/api/v1/apps/"+id+"/keys", "")
		require.Equal(t, http.StatusCreated, status, string(data))
	}
	status, data, _ = e.request(http.MethodPost, "/api/v1/apps/"+id+"/keys", "")
	require.Equal(t, http.StatusBadRequest, status)
	require.Contains(t, string(data), `"code":"INVALID_PARAM"`)
	require.Contains(t, string(data), "at most 5 active keys", string(data))
}

func TestSamplingRules(t *testing.T) {
	e := newEnv(t)
	id := e.mustCreateApp("acme-mall", "")

	status, data, _ := e.request(http.MethodGet, "/api/v1/apps/"+id+"/sampling-rules", "")
	require.Equal(t, http.StatusOK, status)
	require.JSONEq(t, `{"rules":[]}`, string(data))

	putBody := `{"rules":[
		{"priority":10,"service":"search-svc","level_range":{"min":"DEBUG","max":"WARN"},"action":"SAMPLE","ratio_ppm":100000},
		{"priority":20,"level_range":{"min":"DEBUG","max":"INFO"},"action":"DROP"},
		{"priority":30,"level_range":{"min":"WARN","max":"FATAL"},"action":"KEEP"}
	]}`
	status, data, _ = e.request(http.MethodPut, "/api/v1/apps/"+id+"/sampling-rules", putBody)
	require.Equal(t, http.StatusOK, status, string(data))
	require.JSONEq(t, `{"rules":[
		{"id":"1002","priority":10,"service":"search-svc","level_range":{"min":"DEBUG","max":"WARN"},"action":"SAMPLE","ratio_ppm":100000},
		{"id":"1003","priority":20,"level_range":{"min":"DEBUG","max":"INFO"},"action":"DROP"},
		{"id":"1004","priority":30,"level_range":{"min":"WARN","max":"FATAL"},"action":"KEEP"}
	]}`, string(data))

	// GET returns the same shape.
	status, data, _ = e.request(http.MethodGet, "/api/v1/apps/"+id+"/sampling-rules", "")
	require.Equal(t, http.StatusOK, status)
	require.JSONEq(t, `{"rules":[
		{"id":"1002","priority":10,"service":"search-svc","level_range":{"min":"DEBUG","max":"WARN"},"action":"SAMPLE","ratio_ppm":100000},
		{"id":"1003","priority":20,"level_range":{"min":"DEBUG","max":"INFO"},"action":"DROP"},
		{"id":"1004","priority":30,"level_range":{"min":"WARN","max":"FATAL"},"action":"KEEP"}
	]}`, string(data))

	// Round trip keeps ids.
	status, data, _ = e.request(http.MethodPut, "/api/v1/apps/"+id+"/sampling-rules", string(data))
	require.Equal(t, http.StatusOK, status, string(data))
	require.Contains(t, string(data), `"id":"1002"`)

	// Disabled rules are preserved and flagged.
	status, data, _ = e.request(http.MethodPut, "/api/v1/apps/"+id+"/sampling-rules",
		`{"rules":[{"id":"1002","priority":10,"level_range":{"min":"INFO","max":"INFO"},"action":"KEEP","enabled":false}]}`)
	require.Equal(t, http.StatusOK, status, string(data))
	require.JSONEq(t, `{"rules":[{"id":"1002","priority":10,"level_range":{"min":"INFO","max":"INFO"},"action":"KEEP","enabled":false}]}`, string(data))
}

func TestSamplingRulesValidation(t *testing.T) {
	e := newEnv(t)
	id := e.mustCreateApp("acme-mall", "")

	// DROP at WARN+ is forbidden and reported as structured violations.
	status, data, _ := e.request(http.MethodPut, "/api/v1/apps/"+id+"/sampling-rules",
		`{"rules":[
			{"priority":10,"service":"svc","level_range":{"min":"WARN","max":"FATAL"},"action":"DROP"},
			{"priority":10,"level_range":{"min":"INFO","max":"INFO"},"action":"SAMPLE"}
		]}`)
	require.Equal(t, http.StatusBadRequest, status, string(data))
	require.Contains(t, string(data), `"code":"INVALID_PARAM"`)
	require.Contains(t, string(data), `"message":"domain invariants violated"`)
	var envelope struct {
		Error struct {
			Code    string `json:"code"`
			Details struct {
				Violations []struct {
					Index   int    `json:"index"`
					Field   string `json:"field"`
					Message string `json:"message"`
				} `json:"violations"`
			} `json:"details"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(data, &envelope))
	require.Equal(t, "INVALID_PARAM", envelope.Error.Code)
	require.Len(t, envelope.Error.Details.Violations, 2)
	require.Equal(t, 0, envelope.Error.Details.Violations[0].Index)
	require.Equal(t, "level_range", envelope.Error.Details.Violations[0].Field)
	require.Contains(t, envelope.Error.Details.Violations[0].Message, "WARN and above must not be dropped")
	require.Equal(t, 1, envelope.Error.Details.Violations[1].Index)
	require.Equal(t, "ratio_ppm", envelope.Error.Details.Violations[1].Field)

	// Request-shape problems are reported by the HTTP layer.
	for _, tc := range []struct{ body, want string }{
		{`{"rules":[{"priority":1,"level_range":{"min":"NOPE","max":"INFO"},"action":"KEEP"}]}`, "level_range.min must be a valid level"},
		{`{"rules":[{"priority":1,"level_range":{"min":"INFO","max":"NOPE"},"action":"KEEP"}]}`, "level_range.max must be a valid level"},
		{`{"rules":[{"priority":1,"level_range":{"min":"INFO","max":"INFO"},"action":"NOPE"}]}`, "action must be KEEP, DROP or SAMPLE"},
		{`{"rules":[{"priority":1,"action":"KEEP"}]}`, "level_range is required"},
		{`{"rules":[{"priority":-1,"level_range":{"min":"INFO","max":"INFO"},"action":"KEEP"}]}`, "priority must be"},
		// Sampling rule priority is a MySQL INT: an out-of-range value is an input
		// error (400), not an INSERT overflow (500).
		{`{"rules":[{"priority":2147483648,"level_range":{"min":"INFO","max":"INFO"},"action":"KEEP"}]}`, "priority must be"},
		{`{"rules":[{"priority":1,"level_range":{"min":"INFO","max":"INFO"},"action":"KEEP"},{"priority":1,"level_range":{"min":"INFO","max":"INFO"},"action":"KEEP"}]}`, "priority 1 is not unique"},
		{`{"rules":[{"priority":1,"level_range":{"min":"ERROR","max":"INFO"},"action":"KEEP"}]}`, "level_min must be a valid level"},
		{`{"bogus":[]}`, "invalid JSON body"},
		{`not json`, "invalid JSON body"},
	} {
		status, data, _ = e.request(http.MethodPut, "/api/v1/apps/"+id+"/sampling-rules", tc.body)
		require.Equal(t, http.StatusBadRequest, status, tc.body)
		require.Contains(t, string(data), tc.want, string(data))
	}

	// Too many rules.
	var b strings.Builder
	b.WriteString(`{"rules":[`)
	for i := 0; i <= 200; i++ {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(`{"priority":` + strconv.Itoa(i) + `,"level_range":{"min":"INFO","max":"INFO"},"action":"KEEP"}`)
	}
	b.WriteString(`]}`)
	status, data, _ = e.request(http.MethodPut, "/api/v1/apps/"+id+"/sampling-rules", b.String())
	require.Equal(t, http.StatusBadRequest, status)
	require.Contains(t, string(data), "at most 200 sampling rules")

	// Unknown app.
	status, data, _ = e.request(http.MethodPut, "/api/v1/apps/999/sampling-rules", `{"rules":[]}`)
	require.Equal(t, http.StatusNotFound, status, string(data))
	status, data, _ = e.request(http.MethodGet, "/api/v1/apps/999/sampling-rules", "")
	require.Equal(t, http.StatusNotFound, status, string(data))
}

func TestErrorEnvelopeAndLimits(t *testing.T) {
	e := newEnv(t)
	id := e.mustCreateApp("acme-mall", "")

	// Unknown app.
	status, data, _ := e.request(http.MethodGet, "/api/v1/apps/999", "")
	require.Equal(t, http.StatusNotFound, status)
	require.Contains(t, string(data), `"code":"NOT_FOUND"`)
	require.Contains(t, string(data), `"message":`)

	// Malformed path ids.
	for _, path := range []string{"/api/v1/apps/abc", "/api/v1/apps/0", "/api/v1/apps/-1", "/api/v1/apps/1.5"} {
		status, data, _ = e.request(http.MethodGet, path, "")
		require.Equal(t, http.StatusBadRequest, status, path)
		require.Contains(t, string(data), `"code":"INVALID_PARAM"`, string(data))
	}
	status, data, _ = e.request(http.MethodDelete, "/api/v1/apps/"+id+"/keys/nope", "")
	require.Equal(t, http.StatusBadRequest, status, string(data))

	// Duplicate name -> 409.
	status, data, _ = e.request(http.MethodPost, "/api/v1/apps", `{"name":"acme-mall"}`)
	require.Equal(t, http.StatusConflict, status, string(data))
	require.Contains(t, string(data), `"code":"CONFLICT"`)

	// Missing body.
	status, data, _ = e.request(http.MethodPost, "/api/v1/apps", "")
	require.Equal(t, http.StatusBadRequest, status, string(data))
	require.Contains(t, string(data), "invalid JSON body")

	// Unknown field.
	status, data, _ = e.request(http.MethodPost, "/api/v1/apps", `{"name":"x","bogus":1}`)
	require.Equal(t, http.StatusBadRequest, status, string(data))
	require.Contains(t, string(data), "invalid JSON body")

	// Paging parameters.
	for _, q := range []string{"?limit=abc", "?limit=-1", "?limit=1001", "?offset=-1", "?offset=x"} {
		status, data, _ = e.request(http.MethodGet, "/api/v1/apps"+q, "")
		require.Equal(t, http.StatusBadRequest, status, q)
		require.Contains(t, string(data), `"code":"INVALID_PARAM"`, string(data))
	}

	// Wrong method on a registered pattern is answered by net/http (405).
	status, _, _ = e.request(http.MethodPut, "/api/v1/apps", "{}")
	require.Equal(t, http.StatusMethodNotAllowed, status)

	// id in path is a decimal string; verify paging filters work.
	status, data, _ = e.request(http.MethodGet, "/api/v1/apps?limit=0", "")
	require.Equal(t, http.StatusOK, status, string(data))
}

func TestBodyLimit(t *testing.T) {
	// The limit is configurable so the test keeps its buffer small (COMMON.md
	// §2b: large contiguous copies can corrupt on this host).
	const limit = 64 << 10
	e := newEnv(t, accesshttp.WithMaxBodyBytes(limit))
	big := `{"name":"` + strings.Repeat("a", limit+16) + `"}`
	status, data, _ := e.request(http.MethodPost, "/api/v1/apps", big)
	require.Equal(t, http.StatusBadRequest, status)
	require.Contains(t, string(data), "request body exceeds")
	require.Contains(t, string(data), `"code":"INVALID_PARAM"`)

	// A body just under the limit is accepted (well-formed request).
	small := `{"name":"` + strings.Repeat("a", 100) + `"}`
	status, data, _ = e.request(http.MethodPost, "/api/v1/apps", small)
	require.Equal(t, http.StatusBadRequest, status, "name is too long, but the body was read")
	require.Contains(t, string(data), "application name must be 1..64 chars")
}

func TestRoutesValidateArguments(t *testing.T) {
	require.Panics(t, func() { accesshttp.Routes(http.NewServeMux(), nil) })
	require.Panics(t, func() { accesshttp.Routes(nil, nil) })
}

// racingUpdateRepo makes the first UpdateIfUnchanged see a row that another
// admin changed after the service read it.
type racingUpdateRepo struct {
	domain.ApplicationRepository
	once sync.Once
}

func (r *racingUpdateRepo) UpdateIfUnchanged(ctx context.Context, app domain.Application, expectedUpdatedUS int64) error {
	r.once.Do(func() {
		cur, err := r.ApplicationRepository.GetByID(ctx, app.ID)
		if err != nil {
			return
		}
		cur.Disable(expectedUpdatedUS + 1)
		_ = r.ApplicationRepository.Update(ctx, cur)
	})
	return r.ApplicationRepository.UpdateIfUnchanged(ctx, app, expectedUpdatedUS)
}

// TestUpdateAppConcurrentModificationReturns409 is the A3 HTTP-level test: the
// optimistic-concurrency conflict of the service is mapped to 409 CONFLICT.
func TestUpdateAppConcurrentModificationReturns409(t *testing.T) {
	store := memory.New()
	e := newEnvWith(t, &racingUpdateRepo{ApplicationRepository: store}, nil)
	id := e.mustCreateApp("acme-mall", "")

	status, data, _ := e.request(http.MethodPatch, "/api/v1/apps/"+id, `{"name":"acme-mall-2"}`)
	require.Equal(t, http.StatusConflict, status, string(data))
	require.Contains(t, string(data), `"code":"CONFLICT"`)
	require.Contains(t, string(data), "concurrently")

	// The concurrent writer's DISABLE survived.
	status, data, _ = e.request(http.MethodGet, "/api/v1/apps/"+id, "")
	require.Equal(t, http.StatusOK, status, string(data))
	require.Contains(t, string(data), `"status":"DISABLED"`)
	require.Contains(t, string(data), `"name":"acme-mall"`)

	// A retry on fresh state succeeds.
	status, data, _ = e.request(http.MethodPatch, "/api/v1/apps/"+id, `{"name":"acme-mall-2"}`)
	require.Equal(t, http.StatusOK, status, string(data))
	require.Contains(t, string(data), `"name":"acme-mall-2"`)
}

// TestIDAllocationUnavailableReturns503 is the A4 HTTP-level test: a revoked id
// generator (lost node-id lease) must answer 503 BACKEND_UNAVAILABLE with a
// generic, retryable message instead of 400 INVALID_PARAM.
func TestIDAllocationUnavailableReturns503(t *testing.T) {
	snow, err := kernel.NewSnowflake(3)
	require.NoError(t, err)
	snow.Revoke()
	e := newEnvWith(t, nil, snow)

	status, data, _ := e.request(http.MethodPost, "/api/v1/apps", `{"name":"acme-mall"}`)
	require.Equal(t, http.StatusServiceUnavailable, status, string(data))
	require.Contains(t, string(data), `"code":"BACKEND_UNAVAILABLE"`)
	require.Contains(t, string(data), "cannot allocate ids right now")
	require.NotContains(t, string(data), "lease lost", "internals must not leak into the response")

	// Nothing was created.
	status, data, _ = e.request(http.MethodGet, "/api/v1/apps", "")
	require.Equal(t, http.StatusOK, status, string(data))
	require.JSONEq(t, `{"items":[]}`, strings.TrimSpace(string(data)))
}
