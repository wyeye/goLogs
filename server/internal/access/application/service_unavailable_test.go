package application_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// sampleRule is a valid single sampling rule used by the unavailability tests.
func sampleRule() []domain.SamplingRule {
	return []domain.SamplingRule{{
		Priority: 1, LevelMin: kernel.LevelInfo, LevelMax: kernel.LevelInfo,
		Action: domain.SamplingKeep, Enabled: true,
	}}
}

// TestServiceIDGeneratorUnavailable is the A4 regression test: a revoked
// snowflake generator (lost node-id lease) returns the zero id, which must not
// look like a client error. Every id-allocating use case reports ErrUnavailable.
func TestServiceIDGeneratorUnavailable(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)

	snow, err := kernel.NewSnowflake(7)
	require.NoError(t, err)
	snow.Revoke()
	svc, err := application.NewService(application.ServiceConfig{
		Applications: f.store,
		Rules:        f.store,
		Clock:        f.clock,
		IDs:          snow,
	})
	require.NoError(t, err)

	in := f.sample
	in.Name = "other-app"
	_, err = svc.RegisterApplication(f.ctx, in)
	require.ErrorIs(t, err, application.ErrUnavailable)
	require.ErrorIs(t, err, kernel.ErrNodeLeaseLost)
	require.NotErrorIs(t, err, application.ErrInvalid, "an unavailable backend is not a client error")

	_, _, err = svc.IssueKey(f.ctx, app.ID, "prod", nil)
	require.ErrorIs(t, err, application.ErrUnavailable)
	require.NotErrorIs(t, err, application.ErrInvalid)

	// A rule with id 0 forces a fresh id allocation.
	_, err = svc.SetSamplingRules(f.ctx, app.ID, sampleRule())
	require.ErrorIs(t, err, application.ErrUnavailable)
	require.NotErrorIs(t, err, application.ErrInvalid)

	// Nothing was persisted by the failed mutations.
	stored, err := f.store.GetByID(f.ctx, app.ID)
	require.NoError(t, err)
	require.Empty(t, stored.Keys)
	rules, err := f.store.ListByApp(f.ctx, app.ID)
	require.NoError(t, err)
	require.Empty(t, rules)
}

// TestServiceIDGeneratorZeroWithoutRevocable checks the fallback path: a plain
// kernel.IDGenerator that returns the zero id is unavailable as well.
func TestServiceIDGeneratorZeroWithoutRevocable(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	svc, err := application.NewService(application.ServiceConfig{
		Applications: f.store,
		Rules:        f.store,
		Clock:        f.clock,
		IDs:          zeroIDs{},
	})
	require.NoError(t, err)

	in := f.sample
	in.Name = "other-app"
	_, err = svc.RegisterApplication(f.ctx, in)
	require.ErrorIs(t, err, application.ErrUnavailable)
	require.NotErrorIs(t, err, application.ErrInvalid)
	require.Contains(t, err.Error(), "zero id")

	_, _, err = svc.IssueKey(f.ctx, app.ID, "prod", nil)
	require.ErrorIs(t, err, application.ErrUnavailable)
	_, err = svc.SetSamplingRules(f.ctx, app.ID, sampleRule())
	require.ErrorIs(t, err, application.ErrUnavailable)
}
