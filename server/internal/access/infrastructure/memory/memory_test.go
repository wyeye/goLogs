package memory_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/internal/access/infrastructure/memory"
)

const startUS int64 = 1_700_000_000_000_000

// TestUpdateIfUnchanged covers the optimistic-concurrency contract of the memory
// repository: matching updated_us succeeds, a stale one is a conflict, a missing
// row is not found and a no-op update is not a conflict.
func TestUpdateIfUnchanged(t *testing.T) {
	ctx := context.Background()
	store := memory.New()

	app, err := domain.NewApplication(1, "acme", "", 0, nil, nil, startUS)
	require.NoError(t, err)
	require.NoError(t, store.Create(ctx, app))

	// Matching updated_us: the update lands.
	disabled, err := store.GetByID(ctx, 1)
	require.NoError(t, err)
	expected := disabled.UpdatedUS
	disabled.Disable(startUS + 1)
	require.NoError(t, store.UpdateIfUnchanged(ctx, disabled, expected))
	stored, err := store.GetByID(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, domain.StatusDisabled, stored.Status)
	require.Equal(t, startUS+1, stored.UpdatedUS)

	// An unchanged write with a matching updated_us is a success, not a conflict.
	require.NoError(t, store.UpdateIfUnchanged(ctx, stored, stored.UpdatedUS))

	// Simulate a concurrent admin update that commits first.
	stale, err := store.GetByID(ctx, 1)
	require.NoError(t, err)
	staleExpected := stale.UpdatedUS
	concurrent, err := store.GetByID(ctx, 1)
	require.NoError(t, err)
	require.NoError(t, concurrent.ChangeDescription("other admin", startUS+2))
	require.NoError(t, store.Update(ctx, concurrent))

	current, err := store.GetByID(ctx, 1)
	require.NoError(t, err)
	stale.Enable(startUS + 3)
	err = store.UpdateIfUnchanged(ctx, stale, staleExpected)
	require.ErrorIs(t, err, domain.ErrConflict)
	require.Contains(t, err.Error(), "was modified concurrently")

	// The concurrent writer's row is untouched.
	after, err := store.GetByID(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, current, after)
	require.Equal(t, "other admin", after.Description)
	require.Equal(t, domain.StatusDisabled, after.Status)

	// Unknown id -> not found.
	missing, err := domain.NewApplication(2, "ghost", "", 0, nil, nil, startUS)
	require.NoError(t, err)
	err = store.UpdateIfUnchanged(ctx, missing, startUS)
	require.ErrorIs(t, err, domain.ErrNotFound)

	// A unique-name violation is still reported as a conflict.
	other, err := domain.NewApplication(3, "taken", "", 0, nil, nil, startUS)
	require.NoError(t, err)
	require.NoError(t, store.Create(ctx, other))
	renaming, err := store.GetByID(ctx, 1)
	require.NoError(t, err)
	expected = renaming.UpdatedUS
	require.NoError(t, renaming.Rename("taken", startUS+4))
	err = store.UpdateIfUnchanged(ctx, renaming, expected)
	require.ErrorIs(t, err, domain.ErrConflict)
	require.Contains(t, err.Error(), "already exists")
}

// TestUpdateRemainsUnconditional documents that the old Update keeps its
// unconditional overwrite semantics for existing callers.
func TestUpdateRemainsUnconditional(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	app, err := domain.NewApplication(1, "acme", "", 0, nil, nil, startUS)
	require.NoError(t, err)
	require.NoError(t, store.Create(ctx, app))

	// A writer that read the row long ago still overwrites the newer state.
	stale := app
	require.NoError(t, store.Update(ctx, stale))
	stored, err := store.GetByID(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, app.UpdatedUS, stored.UpdatedUS)
}

// TestTouchKeys covers the last_used_us batch update contract of the memory
// repository: it raises the stored value, never lowers a newer one and ignores
// unknown key ids.
func TestTouchKeys(t *testing.T) {
	ctx := context.Background()
	store := memory.New()

	app, err := domain.NewApplication(1, "acme", "", 0, nil, nil, startUS)
	require.NoError(t, err)
	require.NoError(t, store.Create(ctx, app))
	_, _, hash := domain.GenerateAPIKey("prod")
	key, err := app.IssueKey(startUS, 2, "gl_prod_aaaa", hash, nil)
	require.NoError(t, err)
	require.NoError(t, store.AddKey(ctx, app.ID, key))

	require.NoError(t, store.TouchKeys(ctx, map[int64]int64{key.ID: startUS + 10, 999: startUS + 10}))
	stored, err := store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.NotNil(t, stored.Keys[0].LastUsedUS)
	require.Equal(t, startUS+10, *stored.Keys[0].LastUsedUS)

	// An older timestamp (e.g. a delayed flusher) must not lower the value.
	require.NoError(t, store.TouchKeys(ctx, map[int64]int64{key.ID: startUS + 5}))
	stored, err = store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, startUS+10, *stored.Keys[0].LastUsedUS)

	// A newer timestamp wins and an empty map is a no-op.
	require.NoError(t, store.TouchKeys(ctx, map[int64]int64{key.ID: startUS + 20}))
	require.NoError(t, store.TouchKeys(ctx, nil))
	stored, err = store.GetByID(ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, startUS+20, *stored.Keys[0].LastUsedUS)
}
