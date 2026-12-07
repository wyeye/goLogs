package domain

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func validPolicy() RetentionPolicy {
	return RetentionPolicy{AppID: 7, Service: "order-svc", HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn}
}

func TestRetentionPolicyValidate(t *testing.T) {
	require.NoError(t, validPolicy().Validate())
	require.NoError(t, DefaultPolicy().Validate())
	require.NoError(t, RetentionPolicy{Service: "svc", HotDays: 1, ColdDays: 1, HotMinLevel: kernel.LevelDebug}.Validate())

	cases := []struct {
		name  string
		mut   func(p *RetentionPolicy)
		field string
	}{
		{"hot days zero", func(p *RetentionPolicy) { p.HotDays = 0 }, "hot_days"},
		{"hot days negative", func(p *RetentionPolicy) { p.HotDays = -1 }, "hot_days"},
		{"hot greater than cold", func(p *RetentionPolicy) { p.HotDays = 200 }, "cold_days"},
		{"cold zero", func(p *RetentionPolicy) { p.ColdDays = 0 }, "cold_days"},
		{"cold too large", func(p *RetentionPolicy) { p.ColdDays = MaxRetentionDays + 1 }, "cold_days"},
		{"hot too large", func(p *RetentionPolicy) { p.HotDays = MaxRetentionDays + 1; p.ColdDays = MaxRetentionDays + 2 }, "hot_days"},
		{"invalid level", func(p *RetentionPolicy) { p.HotMinLevel = 0 }, "hot_min_level"},
		{"level below debug", func(p *RetentionPolicy) { p.HotMinLevel = 5 }, "hot_min_level"},
		{"negative app", func(p *RetentionPolicy) { p.AppID = -1 }, "scope.app_id"},
		{"control chars in service", func(p *RetentionPolicy) { p.Service = "a\x01b" }, "scope.service"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := validPolicy()
			c.mut(&p)
			err := p.Validate()
			require.ErrorIs(t, err, ErrInvalidPolicy)
			var ve *ValidationError
			require.True(t, errors.As(err, &ve))
			var fields []string
			for _, v := range ve.Violations {
				fields = append(fields, v.Field)
				require.NotEmpty(t, v.Message)
			}
			require.Contains(t, fields, c.field)
		})
	}

	longName := make([]byte, MaxServiceLen+1)
	for i := range longName {
		longName[i] = 's'
	}
	p := validPolicy()
	p.Service = string(longName)
	require.ErrorIs(t, p.Validate(), ErrInvalidPolicy)
}

func TestValidatePoliciesFillsIndexes(t *testing.T) {
	good := validPolicy()
	bad := validPolicy()
	bad.Service = "pay-svc"
	bad.HotDays = 0
	bad.HotMinLevel = 0
	err := ValidatePolicies([]RetentionPolicy{good, bad})
	require.ErrorIs(t, err, ErrInvalidPolicy)
	var ve *ValidationError
	require.True(t, errors.As(err, &ve))
	require.Len(t, ve.Violations, 2)
	for _, v := range ve.Violations {
		require.Equal(t, 1, v.Index)
	}

	// Duplicate scopes are rejected: (app_id, service) is unique.
	other := validPolicy()
	other.HotDays = 2
	err = ValidatePolicies([]RetentionPolicy{good, other})
	require.ErrorIs(t, err, ErrInvalidPolicy)
	require.True(t, errors.As(err, &ve))
	require.Len(t, ve.Violations, 1)
	require.Equal(t, 1, ve.Violations[0].Index)
	require.Equal(t, "scope", ve.Violations[0].Field)

	// Distinct scopes are fine.
	appWide := good
	appWide.Service = ""
	require.NoError(t, ValidatePolicies([]RetentionPolicy{good, appWide}))
}

func TestResolvePrecedence(t *testing.T) {
	global := RetentionPolicy{ID: 1, HotDays: 20, ColdDays: 200, HotMinLevel: kernel.LevelWarn}
	globalService := RetentionPolicy{ID: 2, Service: "order-svc", HotDays: 40, ColdDays: 400, HotMinLevel: kernel.LevelError}
	app := RetentionPolicy{ID: 3, AppID: 7, HotDays: 25, ColdDays: 250, HotMinLevel: kernel.LevelInfo}
	appService := RetentionPolicy{ID: 4, AppID: 7, Service: "order-svc", HotDays: 30, ColdDays: 300, HotMinLevel: kernel.LevelDebug}
	all := []RetentionPolicy{global, globalService, app, appService}

	require.Equal(t, int64(4), Resolve(all, 7, "order-svc").ID, "app+service is the most specific")
	require.Equal(t, int64(3), Resolve(all, 7, "other-svc").ID, "the app-wide policy beats the global ones")
	require.Equal(t, int64(2), Resolve(all, 8, "order-svc").ID, "a service-scoped global policy applies to every app")
	require.Equal(t, int64(1), Resolve(all, 8, "pay-svc").ID)
	require.Equal(t, int64(3), Resolve(all, 7, "").ID)
	require.Equal(t, int64(1), Resolve(all, 8, "").ID)

	// Only a global policy: everything resolves to it.
	require.Equal(t, int64(1), Resolve([]RetentionPolicy{global}, 7, "order-svc").ID)

	// Nothing configured: built-in defaults.
	def := Resolve(nil, 7, "order-svc")
	require.Zero(t, def.ID)
	require.Equal(t, DefaultHotDays, def.HotDays)
	require.Equal(t, DefaultColdDays, def.ColdDays)
	require.Equal(t, kernel.LevelWarn, def.HotMinLevel)

	// An app-scoped policy never applies to another app.
	require.Equal(t, DefaultHotDays, Resolve([]RetentionPolicy{appService}, 8, "order-svc").HotDays)
	// A service policy in another service does not match.
	require.Equal(t, DefaultHotDays, Resolve([]RetentionPolicy{globalService}, 7, "pay-svc").HotDays)
}

func TestResolveDuplicateScopeIsDeterministic(t *testing.T) {
	a := RetentionPolicy{ID: 1, AppID: 7, HotDays: 10, ColdDays: 100, HotMinLevel: kernel.LevelWarn, UpdatedUS: 100}
	b := RetentionPolicy{ID: 2, AppID: 7, HotDays: 11, ColdDays: 110, HotMinLevel: kernel.LevelWarn, UpdatedUS: 200}
	require.Equal(t, int64(2), Resolve([]RetentionPolicy{a, b}, 7, "x").ID)
	require.Equal(t, int64(2), Resolve([]RetentionPolicy{b, a}, 7, "x").ID)
}

func TestPolicyScopeAndSort(t *testing.T) {
	require.Equal(t, "global", DefaultPolicy().Scope())
	require.Equal(t, "app:7", RetentionPolicy{AppID: 7}.Scope())
	require.Equal(t, "service:svc", RetentionPolicy{Service: "svc"}.Scope())
	require.Equal(t, "app:7/service:svc", RetentionPolicy{AppID: 7, Service: "svc"}.Scope())

	ps := []RetentionPolicy{
		{ID: 3, AppID: 7, Service: "b"},
		{ID: 1, AppID: 0, Service: ""},
		{ID: 2, AppID: 7},
		{ID: 4, AppID: 7, Service: "a"},
	}
	Sort(ps)
	ids := []int64{ps[0].ID, ps[1].ID, ps[2].ID, ps[3].ID}
	require.Equal(t, []int64{1, 2, 4, 3}, ids)
}

func TestCutoffs(t *testing.T) {
	p := RetentionPolicy{HotDays: 15, ColdDays: 180}
	now := int64(1_000 * DayUS)
	require.Equal(t, now-180*DayUS, p.ColdCutoffUS(now))
	require.Equal(t, now-15*DayUS, p.HotCutoffUS(now))
	// Invalid days fall back to the built-in defaults instead of a zero cutoff.
	require.Equal(t, now-DefaultColdDays*DayUS, RetentionPolicy{}.ColdCutoffUS(now))
	require.Equal(t, now-DefaultHotDays*DayUS, RetentionPolicy{}.HotCutoffUS(now))
	require.Equal(t, 15*24*time.Hour, time.Duration(now-p.HotCutoffUS(now))*time.Microsecond)
}
