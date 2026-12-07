package application_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// newAuditFixture builds a fixture whose service logs to an in-memory buffer.
func newAuditFixture(t *testing.T) (*fixture, *bytes.Buffer) {
	t.Helper()
	buf := &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	return newFixture(t, withLogger(logger)), buf
}

// auditLines decodes the JSON audit lines of buf.
func auditLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &rec), line)
		require.Contains(t, rec["msg"], "access audit", line)
		out = append(out, rec)
	}
	return out
}

// TestAuditLogsSuccessfulMutations asserts that every admin mutation emits one
// structured audit line with the documented fields.
func TestAuditLogsSuccessfulMutations(t *testing.T) {
	f, buf := newAuditFixture(t)
	app := f.register(t)

	name := "acme-mall-2"
	status := domain.StatusDisabled
	_, err := f.svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{
		Name:   &name,
		Status: &status,
	})
	require.NoError(t, err)

	key, plaintext, err := f.svc.IssueKey(f.ctx, app.ID, "prod", nil)
	require.NoError(t, err)
	require.NoError(t, f.svc.RevokeKey(f.ctx, app.ID, key.ID))

	_, err = f.svc.SetSamplingRules(f.ctx, app.ID, []domain.SamplingRule{{
		Priority: 1, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo,
		Action: domain.SamplingKeep, Enabled: true,
	}})
	require.NoError(t, err)

	recs := auditLines(t, buf)
	require.Len(t, recs, 5)

	registered := recs[0]
	require.Equal(t, "register application", registered["op"])
	require.Equal(t, float64(app.ID), registered["app_id"])
	require.Equal(t, app.Name, registered["app_name"])

	updated := recs[1]
	require.Equal(t, "update application", updated["op"])
	require.Equal(t, float64(app.ID), updated["app_id"])
	require.Equal(t, "name,status", updated["fields"], "only the changed field names, never values")

	issued := recs[2]
	require.Equal(t, "issue api key", issued["op"])
	require.Equal(t, float64(app.ID), issued["app_id"])
	require.Equal(t, float64(key.ID), issued["key_id"])
	require.Equal(t, key.Prefix, issued["key_prefix"])
	require.Equal(t, "prod", issued["env"])
	expires, ok := issued["expires_us"]
	require.True(t, ok, "expires_us must be logged (null when unlimited)")
	require.Nil(t, expires)

	revoked := recs[3]
	require.Equal(t, "revoke api key", revoked["op"])
	require.Equal(t, float64(app.ID), revoked["app_id"])
	require.Equal(t, float64(key.ID), revoked["key_id"])

	rules := recs[4]
	require.Equal(t, "set sampling rules", rules["op"])
	require.Equal(t, float64(app.ID), rules["app_id"])
	require.Equal(t, float64(1), rules["rule_count"])

	// No key material beyond the display prefix: the plaintext, its random part
	// and the hash must never appear. The prefix necessarily starts with "gl_"
	// (domain.KeyPrefixTag), so every "gl_" occurrence must be that prefix.
	out := buf.String()
	require.NotContains(t, out, plaintext)
	require.NotContains(t, out, key.Hash)
	require.NotContains(t, out, plaintext[domain.KeyPrefixLen:])
	require.Equal(t, strings.Count(out, key.Prefix), strings.Count(out, "gl_"))
}

// TestAuditLogsKeyExpiry checks that a bounded key logs its expiry as a plain
// epoch-microsecond value (not a pointer, which would be useless in a log).
func TestAuditLogsKeyExpiry(t *testing.T) {
	f, buf := newAuditFixture(t)
	app := f.register(t)
	expires := nowUS(t, f) + 60_000_000
	_, _, err := f.svc.IssueKey(f.ctx, app.ID, "test", &expires)
	require.NoError(t, err)

	recs := auditLines(t, buf)
	require.Len(t, recs, 2)
	require.Equal(t, float64(expires), recs[1]["expires_us"])
}

// TestAuditLogsOnlySuccessfulMutations asserts that nothing is logged when the
// mutation failed: the audit trail must not claim changes that did not happen.
func TestAuditLogsOnlySuccessfulMutations(t *testing.T) {
	f, buf := newAuditFixture(t)

	_, err := f.svc.RegisterApplication(f.ctx, application.RegisterApplicationInput{Name: "bad name"})
	require.Error(t, err)
	_, err = f.svc.UpdateApplication(f.ctx, 999, application.UpdateApplicationInput{})
	require.Error(t, err)
	_, _, err = f.svc.IssueKey(f.ctx, 999, "prod", nil)
	require.Error(t, err)
	require.Error(t, f.svc.RevokeKey(f.ctx, 999, 1))
	_, err = f.svc.SetSamplingRules(f.ctx, 999, nil)
	require.Error(t, err)

	require.Empty(t, strings.TrimSpace(buf.String()), "failed mutations must not be audited")
}
