package application_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// racingRepo simulates another admin committing an update between the service's
// read (GetByID) and its conditional write (UpdateIfUnchanged).
type racingRepo struct {
	domain.ApplicationRepository
	clock *kernel.FakeClock
	raced bool
}

func (r *racingRepo) UpdateIfUnchanged(ctx context.Context, app domain.Application, expectedUpdatedUS int64) error {
	if !r.raced {
		r.raced = true
		// The concurrent writer's updated_us differs, as it always does after a
		// domain mutation on a later clock reading.
		r.clock.Advance(time.Second)
		cur, err := r.ApplicationRepository.GetByID(ctx, app.ID)
		if err != nil {
			return err
		}
		cur.Disable(r.clock.Now().UnixMicro())
		if err := r.ApplicationRepository.Update(ctx, cur); err != nil {
			return err
		}
	}
	return r.ApplicationRepository.UpdateIfUnchanged(ctx, app, expectedUpdatedUS)
}

// TestUpdateApplicationConcurrentModificationConflicts is the A3 regression test:
// a DISABLE committed by another admin between our read and our write must win,
// and our stale write must fail with ErrConflict (HTTP 409) instead of silently
// resurrecting the application.
func TestUpdateApplicationConcurrentModificationConflicts(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	repo := &racingRepo{ApplicationRepository: f.store, clock: f.clock}
	svc, err := application.NewService(application.ServiceConfig{
		Applications: repo,
		Rules:        f.store,
		Clock:        f.clock,
		IDs:          f.ids,
		Invalidators: []application.Invalidator{f.inv},
	})
	require.NoError(t, err)

	name := "acme-mall-renamed"
	_, err = svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Name: &name})
	require.ErrorIs(t, err, application.ErrConflict)
	require.ErrorIs(t, err, domain.ErrConflict, "the application layer must classify the new error")
	require.Contains(t, err.Error(), "concurrently")

	// The concurrent update survived: neither the name nor the status changed.
	stored, err := f.store.GetByID(f.ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, domain.StatusDisabled, stored.Status)
	require.Equal(t, app.Name, stored.Name)
	require.Equal(t, 1, f.inv.count(), "a failed update must not invalidate the cache")

	// A retry on fresh state succeeds.
	name = "acme-mall-renamed"
	upd, err := svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Name: &name})
	require.NoError(t, err)
	require.Equal(t, "acme-mall-renamed", upd.Name)
	require.Equal(t, 2, f.inv.count())
}

// TestUpdateApplicationIfUnchangedNoOp checks that an update that changes
// nothing is not treated as a conflict (the stored updated_us still matches).
func TestUpdateApplicationIfUnchangedNoOp(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	sameStatus := app.Status
	desc := app.Description
	upd, err := f.svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{
		Status:      &sameStatus,
		Description: &desc,
	})
	require.NoError(t, err)
	require.Equal(t, app.Status, upd.Status)
	require.Equal(t, app.Name, upd.Name)
}

// staleReadRepo serves one pre-seeded snapshot from GetByID, as if the admin's
// read happened before a concurrent update was committed.
type staleReadRepo struct {
	domain.ApplicationRepository
	mu    sync.Mutex
	stale *domain.Application
}

func (r *staleReadRepo) GetByID(ctx context.Context, id int64) (domain.Application, error) {
	r.mu.Lock()
	stale := r.stale
	r.stale = nil
	r.mu.Unlock()
	if stale != nil {
		return *stale, nil
	}
	return r.ApplicationRepository.GetByID(ctx, id)
}

// TestUpdateApplicationUpdatedUSStrictlyIncreases is the lost-update regression
// test for the optimistic guard that uses updated_us as version: wall-clock
// microseconds can repeat (a clock that does not advance) or step backwards
// (NTP), which used to produce a second write carrying the version of the first
// one, letting a stale writer win.
func TestUpdateApplicationUpdatedUSStrictlyIncreases(t *testing.T) {
	f := newFixture(t)
	app := f.register(t)
	repo := &staleReadRepo{ApplicationRepository: f.store}
	svc, err := application.NewService(application.ServiceConfig{
		Applications: repo,
		Rules:        f.store,
		Clock:        f.clock,
		IDs:          f.ids,
		Invalidators: []application.Invalidator{f.inv},
	})
	require.NoError(t, err)

	firstName := "acme-mall-1"
	first, err := svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Name: &firstName})
	require.NoError(t, err)
	require.Greater(t, first.UpdatedUS, app.UpdatedUS)

	// The clock does not advance, then steps backwards: the version must still
	// strictly increase, otherwise the guard compares equal versions.
	secondName := "acme-mall-2"
	second, err := svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Name: &secondName})
	require.NoError(t, err)
	require.Greater(t, second.UpdatedUS, first.UpdatedUS)

	f.clock.Set(baseTime.Add(-time.Hour))
	thirdName := "acme-mall-3"
	third, err := svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Name: &thirdName})
	require.NoError(t, err)
	require.Greater(t, third.UpdatedUS, second.UpdatedUS)

	// A writer whose read predates the latest commit is stale and must conflict
	// instead of resurrecting the older version (with a repeated version its
	// conditional write would have succeeded).
	stale := second
	repo.mu.Lock()
	repo.stale = &stale
	repo.mu.Unlock()
	thirdName = "acme-mall-stale"
	_, err = svc.UpdateApplication(f.ctx, app.ID, application.UpdateApplicationInput{Name: &thirdName})
	require.ErrorIs(t, err, application.ErrConflict)
	require.ErrorIs(t, err, domain.ErrConflict)

	stored, err := f.store.GetByID(f.ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, "acme-mall-3", stored.Name)
	require.Equal(t, third.UpdatedUS, stored.UpdatedUS)
}
