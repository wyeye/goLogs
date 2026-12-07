package redisx

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestQuotaAddUnlimited(t *testing.T) {
	client, keys := testEnv(t)
	quota := NewQuota(client, keys)
	ctx := t.Context()
	const day = "20250101"

	used, allowed, err := quota.Add(ctx, 3, day, 1000, nil)
	require.NoError(t, err)
	require.True(t, allowed)
	require.EqualValues(t, 1000, used)

	used, allowed, err = quota.Add(ctx, 3, day, 250, nil)
	require.NoError(t, err)
	require.True(t, allowed)
	require.EqualValues(t, 1250, used)

	got, err := quota.Used(ctx, 3, day)
	require.NoError(t, err)
	require.EqualValues(t, 1250, got)

	// Counters are scoped per app and per day.
	got, err = quota.Used(ctx, 4, day)
	require.NoError(t, err)
	require.Zero(t, got)
	got, err = quota.Used(ctx, 3, "20250102")
	require.NoError(t, err)
	require.Zero(t, got)

	// The counter expires after two days.
	ttl, err := client.TTL(ctx, quota.Key(3, day)).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, 47*time.Hour)
	require.LessOrEqual(t, ttl, DefaultQuotaTTL)
}

func TestQuotaAddLimitAndRollback(t *testing.T) {
	client, keys := testEnv(t)
	quota := NewQuota(client, keys)
	ctx := t.Context()
	const day = "20250101"
	limit := int64(100)

	used, allowed, err := quota.Add(ctx, 1, day, 60, &limit)
	require.NoError(t, err)
	require.True(t, allowed)
	require.EqualValues(t, 60, used)

	// 60+50 > 100: rejected and rolled back.
	used, allowed, err = quota.Add(ctx, 1, day, 50, &limit)
	require.NoError(t, err)
	require.False(t, allowed)
	require.EqualValues(t, 60, used)
	got, err := quota.Used(ctx, 1, day)
	require.NoError(t, err)
	require.EqualValues(t, 60, got, "rejected bytes must not be counted")

	// Reaching the limit exactly is allowed.
	used, allowed, err = quota.Add(ctx, 1, day, 40, &limit)
	require.NoError(t, err)
	require.True(t, allowed)
	require.EqualValues(t, 100, used)

	// One byte over is not.
	used, allowed, err = quota.Add(ctx, 1, day, 1, &limit)
	require.NoError(t, err)
	require.False(t, allowed)
	require.EqualValues(t, 100, used)

	// A zero limit rejects any traffic and keeps the counter at zero.
	zero := int64(0)
	used, allowed, err = quota.Add(ctx, 2, day, 5, &zero)
	require.NoError(t, err)
	require.False(t, allowed)
	require.Zero(t, used)
	used, allowed, err = quota.Add(ctx, 2, day, 0, &zero)
	require.NoError(t, err)
	require.True(t, allowed)
	require.Zero(t, used)

	// A negative limit behaves like "unlimited".
	negative := int64(-1)
	used, allowed, err = quota.Add(ctx, 5, day, 10_000, &negative)
	require.NoError(t, err)
	require.True(t, allowed)
	require.EqualValues(t, 10_000, used)

	// Invalid arguments.
	_, _, err = quota.Add(ctx, 1, day, -1, nil)
	require.Error(t, err)
	_, _, err = quota.Add(ctx, 1, "", 1, nil)
	require.Error(t, err)
	_, err = quota.Used(ctx, 1, "")
	require.Error(t, err)
	var nilQuota *Quota
	_, _, err = nilQuota.Add(ctx, 1, day, 1, nil)
	require.Error(t, err)
	_, err = nilQuota.Used(ctx, 1, day)
	require.Error(t, err)
}

// TestQuotaRefund is the R1-018 regression test: bytes charged before a failed
// append can be given back, and a refund never makes the counter negative.
func TestQuotaRefund(t *testing.T) {
	client, keys := testEnv(t)
	quota := NewQuota(client, keys)
	ctx := t.Context()
	const day = "20250101"

	lim := int64(1000)
	used, allowed, err := quota.Add(ctx, 3, day, 400, &lim)
	require.NoError(t, err)
	require.True(t, allowed)
	require.EqualValues(t, 400, used)

	used, err = quota.Refund(ctx, 3, day, 400)
	require.NoError(t, err)
	require.Zero(t, used, "a full refund empties the counter")

	// Refunding more than was counted never goes negative.
	_, _, err = quota.Add(ctx, 3, day, 100, &lim)
	require.NoError(t, err)
	used, err = quota.Refund(ctx, 3, day, 5000)
	require.NoError(t, err)
	require.Zero(t, used)

	// Refunding a missing counter is a no-op.
	used, err = quota.Refund(ctx, 4, day, 10)
	require.NoError(t, err)
	require.Zero(t, used)

	// A partial refund keeps the rest.
	_, _, err = quota.Add(ctx, 5, day, 300, &lim)
	require.NoError(t, err)
	used, err = quota.Refund(ctx, 5, day, 100)
	require.NoError(t, err)
	require.EqualValues(t, 200, used)

	_, err = quota.Refund(ctx, 5, "", 1)
	require.Error(t, err)
	var nilQuota *Quota
	_, err = nilQuota.Refund(ctx, 5, day, 1)
	require.Error(t, err)
}

func TestQuotaConcurrentDoesNotOvershoot(t *testing.T) {
	client, keys := testEnv(t)
	quota := NewQuota(client, keys)
	ctx := t.Context()
	const day = "20250101"
	const limit = 100
	const chunk = 10
	const callers = 20
	lim := int64(limit)

	var allowedCount atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, allowed, err := quota.Add(ctx, 9, day, chunk, &lim)
			require.NoError(t, err)
			if allowed {
				allowedCount.Add(1)
			}
		}()
	}
	wg.Wait()

	require.LessOrEqual(t, allowedCount.Load()*chunk, int64(limit))
	require.EqualValues(t, limit, allowedCount.Load()*chunk, "the limit must be filled exactly")

	used, err := quota.Used(ctx, 9, day)
	require.NoError(t, err)
	require.EqualValues(t, allowedCount.Load()*chunk, used)
}
