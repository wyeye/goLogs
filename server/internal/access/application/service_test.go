package application_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/internal/access/infrastructure/memory"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func TestNewServiceValidatesConfig(t *testing.T) {
	store := memory.New()
	_, err := application.NewService(application.ServiceConfig{})
	require.Error(t, err)
	_, err = application.NewService(application.ServiceConfig{Applications: store})
	require.Error(t, err)
	_, err = application.NewService(application.ServiceConfig{Applications: store, Rules: store})
	require.Error(t, err)
}

func TestRegisterApplication(t *testing.T) {
	f := newFixture(t)
	app, err := f.svc.RegisterApplication(f.ctx, f.sample)
	require.NoError(t, err)
	require.NotZero(t, app.ID)
	require.Equal(t, "acme-mall", app.Name)
	require.Equal(t, domain.StatusActive, app.Status)
	require.Equal(t, nowUS(t, f), app.CreatedUS)
	require.Equal(t, nowUS(t, f), app.UpdatedUS)
	require.Equal(t, int64(5<<30), *app.QuotaDailyBytes)
	require.Empty(t, app.Keys)
	require.Equal(t, 1, f.inv.count())

	// Duplicate name -> conflict.
	_, err = f.svc.RegisterApplication(f.ctx, f.sample)
	require.ErrorIs(t, err, application.ErrConflict)

	// Invalid name -> invalid.
	f.sample.Name = "bad name"
	_, err = f.svc.RegisterApplication(f.ctx, f.sample)
	require.ErrorIs(t, err, application.ErrInvalid)
	require.ErrorIs(t, err, domain.ErrInvalidName)

	// Invalid quota.
	f.sample.Name = "other"
	f.sample.DailyBytes = int64Ptr(0)
	_, err = f.svc.RegisterApplication(f.ctx, f.sample)
	require.ErrorIs(t, err, domain.ErrInvalidQuota)
}

func TestGetAndListApplications(t *testing.T) {
	f := newFixture(t)
	var created []domain.Application
	for _, name := range []string{"a", "b", "c"} {
		in := f.sample
		in.Name = name
		app, err := f.svc.RegisterApplication(f.ctx, in)
		require.NoError(t, err)
		created = append(created, app)
	}

	got, err := f.svc.GetApplication(f.ctx, created[1].ID)
	require.NoError(t, err)
	require.Equal(t, "b", got.Name)

	_, err = f.svc.GetApplication(f.ctx, 12345)
	require.ErrorIs(t, err, application.ErrNotFound)

	all, err := f.svc.ListApplications(f.ctx, domain.ListOptions{})
	require.NoError(t, err)
	require.Len(t, all, 3)
	require.Equal(t, created[0].ID, all[0].ID)
	require.Equal(t, created[2].ID, all[2].ID)

	page, err := f.svc.ListApplications(f.ctx, domain.ListOptions{Limit: 1, Offset: 1})
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, created[1].ID, page[0].ID)
}

func TestUpdateApplication(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	before := f.inv.count()

	name := "acme-mall-2"
	desc := "renamed"
	status := domain.StatusDisabled
	quota := &application.Quota{DailyBytes: int64Ptr(10), RateBps: int64Ptr(20)}
	upd, err := f.svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{
		Name:        &name,
		Description: &desc,
		Status:      &status,
		Quota:       quota,
	})
	require.NoError(t, err)
	require.Equal(t, "acme-mall-2", upd.Name)
	require.Equal(t, "renamed", upd.Description)
	require.Equal(t, domain.StatusDisabled, upd.Status)
	require.Equal(t, int64(10), *upd.QuotaDailyBytes)
	// The fake clock did not advance since registration, and updated_us doubles as
	// the optimistic-lock version, so it still advances by one microsecond.
	require.Equal(t, app.UpdatedUS+1, upd.UpdatedUS)
	require.Equal(t, before+1, f.inv.count())

	// Persisted.
	stored, err := f.svc.GetApplication(f.ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, "acme-mall-2", stored.Name)
	require.Equal(t, "renamed", stored.Description)
	require.Equal(t, domain.StatusDisabled, stored.Status)

	// Unlimited quota via nil pointers.
	upd, err = f.svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Quota: &application.Quota{}})
	require.NoError(t, err)
	require.Nil(t, upd.QuotaDailyBytes)
	require.Nil(t, upd.RateLimitBps)

	// Unknown id.
	_, err = f.svc.UpdateApplication(f.ctx, 999, application.UpdateApplicationInput{})
	require.ErrorIs(t, err, application.ErrNotFound)

	// Validation errors surface before the write.
	bad := int64(-1)
	_, err = f.svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Quota: &application.Quota{DailyBytes: &bad}})
	require.ErrorIs(t, err, domain.ErrInvalidQuota)
	badStatus := domain.Status(42)
	_, err = f.svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Status: &badStatus})
	require.ErrorIs(t, err, domain.ErrInvalidStatus)
	badName := "not valid!"
	_, err = f.svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Name: &badName})
	require.ErrorIs(t, err, domain.ErrInvalidName)

	// Renaming onto another application's name is a conflict.
	in := f.sample
	in.Name = "taken"
	_, err = f.svc.RegisterApplication(f.ctx, in)
	require.NoError(t, err)
	taken := "taken"
	_, err = f.svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Name: &taken})
	require.ErrorIs(t, err, application.ErrConflict)
}

func TestIssueKeyConcurrentMaxActiveKeys(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)

	const attempts = domain.MaxActiveKeys + 10
	start := make(chan struct{})
	errs := make(chan error, attempts)
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, _, err := f.svc.IssueKey(f.ctx, app.ID, "prod", nil)
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	issued, tooMany := 0, 0
	for err := range errs {
		switch {
		case err == nil:
			issued++
		case errors.Is(err, domain.ErrTooManyKeys):
			tooMany++
		default:
			t.Fatalf("unexpected concurrent IssueKey error: %v", err)
		}
	}
	require.Equal(t, domain.MaxActiveKeys, issued, "concurrent issuers must not exceed the active-key cap")
	require.Equal(t, attempts-domain.MaxActiveKeys, tooMany)

	stored, err := f.svc.GetApplication(f.ctx, app.ID)
	require.NoError(t, err)
	require.Len(t, stored.Keys, domain.MaxActiveKeys)
}

func TestIssueAndRevokeKey(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	before := f.inv.count()

	key, plaintext, err := f.svc.IssueKey(f.ctx, app.ID, "prod", nil)
	require.NoError(t, err)
	require.NotZero(t, key.ID)
	require.Equal(t, app.ID, key.AppID)
	require.Equal(t, domain.KeyActive, key.Status)
	require.Equal(t, plaintext[:domain.KeyPrefixLen], key.Prefix)
	require.Equal(t, domain.HashAPIKey(plaintext), key.Hash)
	require.Equal(t, nowUS(t, f), key.CreatedUS)
	require.Nil(t, key.ExpiresUS)
	require.Equal(t, before+1, f.inv.count())

	stored, err := f.svc.GetApplication(f.ctx, app.ID)
	require.NoError(t, err)
	require.Len(t, stored.Keys, 1)
	require.Equal(t, key.Hash, stored.Keys[0].Hash)

	// At most 5 active keys.
	for i := 0; i < domain.MaxActiveKeys-1; i++ {
		_, _, err = f.svc.IssueKey(f.ctx, app.ID, "prod", nil)
		require.NoError(t, err)
	}
	_, _, err = f.svc.IssueKey(f.ctx, app.ID, "prod", nil)
	require.ErrorIs(t, err, domain.ErrTooManyKeys)
	require.ErrorIs(t, err, application.ErrInvalid)

	// Revoke frees a slot, and double revocation fails.
	require.NoError(t, f.svc.RevokeKey(f.ctx, app.ID, key.ID))
	err = f.svc.RevokeKey(f.ctx, app.ID, key.ID)
	require.ErrorIs(t, err, domain.ErrKeyRevoked)
	err = f.svc.RevokeKey(f.ctx, app.ID, 777777)
	require.ErrorIs(t, err, domain.ErrKeyNotFound)
	require.ErrorIs(t, err, application.ErrNotFound)
	testKey, _, err := f.svc.IssueKey(f.ctx, app.ID, "test", nil)
	require.NoError(t, err)
	require.NoError(t, f.svc.RevokeKey(f.ctx, app.ID, testKey.ID))

	// Unknown application.
	_, _, err = f.svc.IssueKey(f.ctx, 999, "prod", nil)
	require.ErrorIs(t, err, application.ErrNotFound)
	err = f.svc.RevokeKey(f.ctx, 999, key.ID)
	require.ErrorIs(t, err, application.ErrNotFound)

	// Invalid environment / expiry.
	_, _, err = f.svc.IssueKey(f.ctx, app.ID, "PROD", nil)
	require.ErrorIs(t, err, domain.ErrInvalidKeyEnv)
	past := nowUS(t, f) - 1
	_, _, err = f.svc.IssueKey(f.ctx, app.ID, "prod", &past)
	require.ErrorIs(t, err, domain.ErrInvalidKeyExpiry)
	future := nowUS(t, f) + 60_000_000
	_, _, err = f.svc.IssueKey(f.ctx, app.ID, "prod", &future)
	require.NoError(t, err)
}

func TestGetSamplingRules(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)

	p, err := f.svc.GetSamplingRules(f.ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, app.ID, p.AppID)
	require.Empty(t, p.Rules)

	_, err = f.svc.GetSamplingRules(f.ctx, 999)
	require.ErrorIs(t, err, application.ErrNotFound)
}

func TestSetSamplingRules(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	before := f.inv.count()

	input := []domain.SamplingRule{
		{Service: "search-svc", Priority: 10, LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelWarn,
			Action: domain.SamplingSample, RatioPPM: intPtr(100_000), Enabled: true},
		{Priority: 20, LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo,
			Action: domain.SamplingDrop, Enabled: true},
		{Priority: 30, LevelMin: kernel.LevelWarn, LevelMax: kernel.LevelFatal,
			Action: domain.SamplingKeep, Enabled: true},
	}
	p, err := f.svc.SetSamplingRules(f.ctx, app.ID, input)
	require.NoError(t, err)
	require.Len(t, p.Rules, 3)
	for _, r := range p.Rules {
		require.NotZero(t, r.ID)
		require.Equal(t, app.ID, r.AppID)
		require.Equal(t, nowUS(t, f), r.CreatedUS)
		require.Equal(t, nowUS(t, f), r.UpdatedUS)
	}
	require.Equal(t, before+1, f.inv.count())

	// Rule order follows the input; ids are stable across a round trip.
	firstIDs := []int64{p.Rules[0].ID, p.Rules[1].ID, p.Rules[2].ID}
	f.clock.Advance(60 * time.Second)
	roundTrip, err := f.svc.SetSamplingRules(f.ctx, app.ID, p.Rules)
	require.NoError(t, err)
	require.Equal(t, firstIDs, []int64{roundTrip.Rules[0].ID, roundTrip.Rules[1].ID, roundTrip.Rules[2].ID})
	for _, r := range roundTrip.Rules {
		require.Equal(t, nowUS(t, f)-60_000_000, r.CreatedUS, "created_us must be preserved")
		require.Equal(t, nowUS(t, f), r.UpdatedUS)
	}

	// Unknown incoming ids are replaced by fresh ones (never cross-app ids).
	foreign := []domain.SamplingRule{
		{ID: 1, Priority: 1, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo, Action: domain.SamplingKeep, Enabled: true},
		{ID: 1, Priority: 2, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo, Action: domain.SamplingKeep, Enabled: true},
	}
	p, err = f.svc.SetSamplingRules(f.ctx, app.ID, foreign)
	require.NoError(t, err)
	require.NotEqual(t, int64(1), p.Rules[0].ID)
	require.NotEqual(t, p.Rules[0].ID, p.Rules[1].ID)

	// Replace-all: the previous rules are gone.
	stored, err := f.svc.GetSamplingRules(f.ctx, app.ID)
	require.NoError(t, err)
	require.Len(t, stored.Rules, 2)

	// Empty list clears.
	_, err = f.svc.SetSamplingRules(f.ctx, app.ID, nil)
	require.NoError(t, err)
	stored, err = f.svc.GetSamplingRules(f.ctx, app.ID)
	require.NoError(t, err)
	require.Empty(t, stored.Rules)

	// Unknown application.
	_, err = f.svc.SetSamplingRules(f.ctx, 999, nil)
	require.ErrorIs(t, err, application.ErrNotFound)
}

func TestSetSamplingRulesValidationDetails(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	before := f.inv.count()

	bad := []domain.SamplingRule{
		{Service: "svc", Priority: 10, LevelMin: kernel.LevelWarn, LevelMax: kernel.LevelFatal,
			Action: domain.SamplingDrop, Enabled: true},
		{Priority: 10, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo,
			Action: domain.SamplingSample, Enabled: true},
	}
	_, err := f.svc.SetSamplingRules(f.ctx, app.ID, bad)
	require.ErrorIs(t, err, application.ErrInvalid)
	require.ErrorIs(t, err, domain.ErrDropWarnForbidden)
	require.ErrorIs(t, err, domain.ErrInvalidRatio)

	var ve *application.ValidationError
	require.ErrorAs(t, err, &ve)
	require.Equal(t, "domain invariants violated", ve.Message)
	violations, ok := ve.Details["violations"].([]domain.RuleViolation)
	require.True(t, ok)
	require.Len(t, violations, 2)
	require.Equal(t, 0, violations[0].Index)
	require.Equal(t, "level_range", violations[0].Field)
	require.Equal(t, 1, violations[1].Index)
	require.Equal(t, "ratio_ppm", violations[1].Field)

	// Nothing was persisted and no cache was invalidated.
	stored, gerr := f.svc.GetSamplingRules(f.ctx, app.ID)
	require.NoError(t, gerr)
	require.Empty(t, stored.Rules)
	require.Equal(t, before, f.inv.count())
}

func TestSetSamplingRulesRejectsTooMany(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	rules := make([]domain.SamplingRule, domain.MaxRulesPerApp+1)
	for i := range rules {
		rules[i] = domain.SamplingRule{Priority: i, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo, Action: domain.SamplingKeep, Enabled: true}
	}
	_, err := f.svc.SetSamplingRules(f.ctx, app.ID, rules)
	require.ErrorIs(t, err, domain.ErrTooManyRules)
	var ve *application.ValidationError
	require.ErrorAs(t, err, &ve)
	require.NotNil(t, ve.Details["violations"])
}

func TestServiceErrorClassification(t *testing.T) {
	f := newFixture(t)
	_, err := f.svc.GetApplication(f.ctx, 1)
	require.True(t, errors.Is(err, application.ErrNotFound))
	require.False(t, errors.Is(err, application.ErrConflict))
	require.False(t, errors.Is(err, application.ErrInvalid))
}
