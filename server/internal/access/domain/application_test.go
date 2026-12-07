package domain_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/domain"
)

const nowUS = int64(1_735_689_600_000_000) // 2025-01-01T00:00:00Z

func ptr(v int64) *int64 { return &v }

func newApp(t *testing.T, name string) domain.Application {
	t.Helper()
	app, err := domain.NewApplication(1, name, "", 0, nil, nil, nowUS)
	require.NoError(t, err)
	return app
}

func keyArgs(n int) (id int64, prefix, hash string) {
	return int64(100 + n), "gl_prod_aaaa", domain.HashAPIKey(fmt.Sprintf("gl_prod_key_%d", n))
}

func TestNewApplicationValidates(t *testing.T) {
	tests := []struct {
		name    string
		appName string
		desc    string
		status  domain.Status
		daily   *int64
		rate    *int64
		wantErr error
	}{
		{name: "ok", appName: "acme-mall", status: domain.StatusActive},
		{name: "ok punctuation", appName: "A.b_c-9", status: domain.StatusDisabled},
		{name: "empty name", appName: "", wantErr: domain.ErrInvalidName},
		{name: "long name", appName: strings.Repeat("a", 65), wantErr: domain.ErrInvalidName},
		{name: "space in name", appName: "acme mall", wantErr: domain.ErrInvalidName},
		{name: "unicode name", appName: "acmé", wantErr: domain.ErrInvalidName},
		{name: "slash name", appName: "a/b", wantErr: domain.ErrInvalidName},
		{name: "long description", appName: "abc", desc: strings.Repeat("x", 256), wantErr: domain.ErrInvalidDescription},
		{name: "invalid status", appName: "abc", status: 9, wantErr: domain.ErrInvalidStatus},
		{name: "zero daily quota", appName: "abc", daily: ptr(0), wantErr: domain.ErrInvalidQuota},
		{name: "negative rate", appName: "abc", rate: ptr(-5), wantErr: domain.ErrInvalidQuota},
		{name: "positive quotas", appName: "abc", daily: ptr(1), rate: ptr(1)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			app, err := domain.NewApplication(1, tc.appName, tc.desc, tc.status, tc.daily, tc.rate, nowUS)
			if tc.wantErr != nil {
				require.Error(t, err)
				require.ErrorIs(t, err, tc.wantErr)
				require.ErrorIs(t, err, domain.ErrInvalid)
				return
			}
			require.NoError(t, err)
			require.Equal(t, nowUS, app.CreatedUS)
			require.Equal(t, nowUS, app.UpdatedUS)
			if tc.status != 0 {
				require.Equal(t, tc.status, app.Status)
			} else {
				require.Equal(t, domain.StatusActive, app.Status)
			}
		})
	}
}

func TestNewApplicationCopiesQuota(t *testing.T) {
	daily, rate := int64(100), int64(200)
	app, err := domain.NewApplication(1, "abc", "", 0, &daily, &rate, nowUS)
	require.NoError(t, err)
	daily, rate = 1, 2
	require.Equal(t, int64(100), *app.QuotaDailyBytes)
	require.Equal(t, int64(200), *app.RateLimitBps)

	require.NoError(t, app.ChangeQuota(nil, nil, nowUS+1))
	require.Nil(t, app.QuotaDailyBytes)
	require.Nil(t, app.RateLimitBps)
}

func TestIssueKey(t *testing.T) {
	app := newApp(t, "acme")

	var keys []domain.ApiKey
	for i := 0; i < domain.MaxActiveKeys; i++ {
		id, prefix, hash := keyArgs(i)
		k, err := app.IssueKey(nowUS, id, prefix, hash, nil)
		require.NoError(t, err)
		require.Equal(t, domain.KeyActive, k.Status)
		require.Equal(t, app.ID, k.AppID)
		keys = append(keys, k)
	}
	require.Len(t, app.Keys, domain.MaxActiveKeys)
	require.Equal(t, domain.MaxActiveKeys, app.ActiveKeyCount(nowUS))

	_, err := app.IssueKey(nowUS, 999, "gl_prod_aaaa", domain.HashAPIKey("other"), nil)
	require.ErrorIs(t, err, domain.ErrTooManyKeys)

	// A revoked key frees a slot.
	require.NoError(t, app.RevokeKey(keys[0].ID, nowUS+1))
	require.Equal(t, domain.MaxActiveKeys-1, app.ActiveKeyCount(nowUS+1))
	_, err = app.IssueKey(nowUS+2, 1000, "gl_prod_bbbb", domain.HashAPIKey("replacement"), nil)
	require.NoError(t, err)
}

func TestIssueKeyExpiry(t *testing.T) {
	app := newApp(t, "acme")

	expired := nowUS - 1
	_, err := app.IssueKey(nowUS, 2, "gl_prod_aaaa", domain.HashAPIKey("k1"), &expired)
	require.ErrorIs(t, err, domain.ErrInvalidKeyExpiry)

	future := nowUS + 1000
	_, err = app.IssueKey(nowUS, 2, "gl_prod_aaaa", domain.HashAPIKey("k1"), &future)
	require.NoError(t, err)
	// The expiry pointer is copied.
	future = 0
	require.Equal(t, nowUS+1000, *app.Keys[0].ExpiresUS)

	// Expired keys do not count as active, so they do not consume a slot.
	app.Keys[0].ExpiresUS = ptr(nowUS + 10)
	require.Equal(t, 1, app.ActiveKeyCount(nowUS+5))
	require.Equal(t, 0, app.ActiveKeyCount(nowUS+10))
	require.True(t, app.Keys[0].Expired(nowUS+10))
	require.False(t, app.Keys[0].Active(nowUS+10))
}

func TestIssueKeyBadArguments(t *testing.T) {
	app := newApp(t, "acme")
	hash := domain.HashAPIKey("k")

	_, err := app.IssueKey(nowUS, 0, "gl_prod_aaaa", hash, nil)
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = app.IssueKey(nowUS, 1, "", hash, nil)
	require.ErrorIs(t, err, domain.ErrInvalidKeyPrefix)
	_, err = app.IssueKey(nowUS, 1, strings.Repeat("p", 17), hash, nil)
	require.ErrorIs(t, err, domain.ErrInvalidKeyPrefix)
	_, err = app.IssueKey(nowUS, 1, "gl_prod_aaaa", "deadbeef", nil)
	require.ErrorIs(t, err, domain.ErrInvalidKeyHash)
	_, err = app.IssueKey(nowUS, 1, "gl_prod_aaaa", strings.ToUpper(hash), nil)
	require.ErrorIs(t, err, domain.ErrInvalidKeyHash)
}

func TestRevokeKey(t *testing.T) {
	app := newApp(t, "acme")
	k, err := app.IssueKey(nowUS, 7, "gl_prod_aaaa", domain.HashAPIKey("k"), nil)
	require.NoError(t, err)

	require.NoError(t, app.RevokeKey(k.ID, nowUS+5))
	require.Equal(t, domain.KeyRevoked, app.Keys[0].Status)
	require.Equal(t, ptr(nowUS+5), app.Keys[0].RevokedUS)
	require.Equal(t, nowUS+5, app.UpdatedUS)

	err = app.RevokeKey(k.ID, nowUS+6)
	require.ErrorIs(t, err, domain.ErrKeyRevoked)
	require.ErrorIs(t, err, domain.ErrInvalid)

	err = app.RevokeKey(12345, nowUS+6)
	require.ErrorIs(t, err, domain.ErrKeyNotFound)
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestLifecycleAndQuota(t *testing.T) {
	app := newApp(t, "acme")

	app.Disable(nowUS + 1)
	require.Equal(t, domain.StatusDisabled, app.Status)
	require.Equal(t, nowUS+1, app.UpdatedUS)
	app.Enable(nowUS + 2)
	require.Equal(t, domain.StatusActive, app.Status)

	require.ErrorIs(t, app.SetStatus(domain.Status(7), nowUS), domain.ErrInvalidStatus)
	require.NoError(t, app.SetStatus(domain.StatusDisabled, nowUS+3))

	require.ErrorIs(t, app.ChangeQuota(ptr(0), nil, nowUS), domain.ErrInvalidQuota)
	require.NoError(t, app.ChangeQuota(ptr(10), ptr(20), nowUS+4))

	require.NoError(t, app.Rename("acme-2", nowUS+5))
	require.Equal(t, "acme-2", app.Name)
	require.ErrorIs(t, app.Rename("bad name", nowUS), domain.ErrInvalidName)

	require.NoError(t, app.ChangeDescription("hello", nowUS+6))
	require.ErrorIs(t, app.ChangeDescription(strings.Repeat("x", 256), nowUS), domain.ErrInvalidDescription)
}

func TestCanAuthenticate(t *testing.T) {
	app := newApp(t, "acme")
	app.Enable(nowUS)
	k, err := app.IssueKey(nowUS, 7, "gl_prod_aaaa", domain.HashAPIKey("k"), nil)
	require.NoError(t, err)
	require.NoError(t, app.CanAuthenticate(k, nowUS))

	other, err := domain.NewApplication(2, "other", "", 0, nil, nil, nowUS)
	require.NoError(t, err)
	require.ErrorIs(t, other.CanAuthenticate(k, nowUS), domain.ErrKeyNotFound)

	app.Disable(nowUS + 1)
	require.ErrorIs(t, app.CanAuthenticate(k, nowUS+1), domain.ErrAppDisabled)
	app.Enable(nowUS + 2)

	require.NoError(t, app.RevokeKey(k.ID, nowUS+3))
	err = app.CanAuthenticate(app.Keys[0], nowUS+3)
	require.ErrorIs(t, err, domain.ErrKeyRevoked)

	exp := nowUS + 10
	k2, err := app.IssueKey(nowUS+4, 8, "gl_prod_bbbb", domain.HashAPIKey("k2"), &exp)
	require.NoError(t, err)
	require.NoError(t, app.CanAuthenticate(k2, nowUS+9))
	require.ErrorIs(t, app.CanAuthenticate(k2, nowUS+10), domain.ErrKeyExpired)
}

func TestValidateAggregateRejectsDuplicateKeyIDs(t *testing.T) {
	app := newApp(t, "acme")
	_, err := app.IssueKey(nowUS, 7, "gl_prod_aaaa", domain.HashAPIKey("k"), nil)
	require.NoError(t, err)
	app.Keys = append(app.Keys, app.Keys[0])
	err = app.Validate()
	require.ErrorIs(t, err, domain.ErrInvalid)
	require.False(t, errors.Is(err, domain.ErrNotFound))
}
