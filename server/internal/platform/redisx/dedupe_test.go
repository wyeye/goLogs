package redisx

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// testPrefixRoot is this task's isolated Redis prefix (COMMON.md §3).
const testPrefixRoot = "golog:test:f3:redisx:"

// testEnv connects to the shared test Redis and returns a key builder whose
// prefix is unique to the calling test; all keys with that prefix are deleted
// when the test finishes. Tests skip when no Redis is configured.
func testEnv(t *testing.T) (redis.UniversalClient, Keys) {
	t.Helper()
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set; skipping Redis integration test")
	}
	prefix := testPrefixRoot + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-")) + ":"
	client, err := New(Config{
		Addrs:        []string{addr},
		Prefix:       prefix,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx := context.Background()
		iter := client.Scan(ctx, 0, prefix+"*", 200).Iterator()
		for iter.Next(ctx) {
			_ = client.Del(ctx, iter.Val()).Err()
		}
		require.NoError(t, iter.Err())
		_ = client.Close()
	})
	return client, NewKeys(prefix)
}

func TestDeduperStateMachine(t *testing.T) {
	client, keys := testEnv(t)
	deduper := NewDeduper(client, keys, time.Minute)
	ctx := t.Context()

	st, err := deduper.Begin(ctx, 7, "batch-1", 0, "token-a")
	require.NoError(t, err)
	require.Equal(t, BatchNew, st, "the first attempt claims the part")

	// A concurrent second attempt sees pending, not done: it must not be
	// answered as a duplicate while the first attempt may still fail.
	st, err = deduper.Begin(ctx, 7, "batch-1", 0, "token-b")
	require.NoError(t, err)
	require.Equal(t, BatchPending, st)

	// Marking it done requires the owning token.
	require.NoError(t, deduper.Complete(ctx, 7, "batch-1", 0, "token-b"))
	st, err = deduper.Begin(ctx, 7, "batch-1", 0, "token-c")
	require.NoError(t, err)
	require.Equal(t, BatchPending, st, "a foreign token must not complete the part")

	require.NoError(t, deduper.Complete(ctx, 7, "batch-1", 0, "token-a"))
	st, err = deduper.Begin(ctx, 7, "batch-1", 0, "token-c")
	require.NoError(t, err)
	require.Equal(t, BatchDone, st, "a stored part is a duplicate")

	// Parts are independent, batch ids are scoped per application.
	st, err = deduper.Begin(ctx, 7, "batch-1", 1, "token-c")
	require.NoError(t, err)
	require.Equal(t, BatchNew, st)
	st, err = deduper.Begin(ctx, 8, "batch-1", 0, "token-c")
	require.NoError(t, err)
	require.Equal(t, BatchNew, st, "batch ids are scoped per application")

	ttl, err := client.TTL(ctx, deduper.Key(7, "batch-1", 0)).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, time.Duration(0))
	require.LessOrEqual(t, ttl, time.Minute)

	_, err = deduper.Begin(ctx, 7, "", 0, "token")
	require.Error(t, err, "empty batch id must be rejected")
	_, err = deduper.Begin(ctx, 7, "b", 0, "")
	require.Error(t, err, "empty attempt token must be rejected")
	_, err = deduper.Begin(ctx, 7, "b", -1, "token")
	require.Error(t, err, "negative part must be rejected")

	var nilDeduper *Deduper
	_, err = nilDeduper.Begin(ctx, 1, "b", 0, "token")
	require.Error(t, err)
	require.Error(t, nilDeduper.Complete(ctx, 1, "b", 0, "token"))
	require.Error(t, nilDeduper.Forget(ctx, 1, "b", 0, "token"))
}

// TestDeduperForgetOnlyOwnToken is the R1-007 regression test: the rollback of a
// failed attempt must not delete the marker of a later attempt.
func TestDeduperForgetOnlyOwnToken(t *testing.T) {
	client, keys := testEnv(t)
	deduper := NewDeduper(client, keys, time.Minute)
	ctx := t.Context()

	st, err := deduper.Begin(ctx, 1, "race", 0, "attempt-a")
	require.NoError(t, err)
	require.Equal(t, BatchNew, st)

	// attempt-a fails and rolls back; attempt-b claims the part afterwards.
	require.NoError(t, deduper.Forget(ctx, 1, "race", 0, "attempt-a"))
	st, err = deduper.Begin(ctx, 1, "race", 0, "attempt-b")
	require.NoError(t, err)
	require.Equal(t, BatchNew, st)

	// A late rollback of attempt-a must not delete attempt-b's marker.
	require.NoError(t, deduper.Forget(ctx, 1, "race", 0, "attempt-a"))
	st, err = deduper.Begin(ctx, 1, "race", 0, "attempt-c")
	require.NoError(t, err)
	require.Equal(t, BatchPending, st, "the marker of the newer attempt must survive")

	// The key is bounded regardless of the input batch id length.
	require.Less(t, len(deduper.Key(1, strings.Repeat("x", 64), 3)), 128)
}

func TestDeduperExpires(t *testing.T) {
	client, keys := testEnv(t)
	deduper := NewDeduper(client, keys, 50*time.Millisecond)
	ctx := t.Context()

	st, err := deduper.Begin(ctx, 1, "expiring", 0, "tok")
	require.NoError(t, err)
	require.Equal(t, BatchNew, st)
	require.NoError(t, deduper.Complete(ctx, 1, "expiring", 0, "tok"))

	time.Sleep(120 * time.Millisecond)

	st, err = deduper.Begin(ctx, 1, "expiring", 0, "tok-2")
	require.NoError(t, err)
	require.Equal(t, BatchNew, st, "the part must be claimable again after the TTL")
}

func TestDeduperConcurrent(t *testing.T) {
	client, keys := testEnv(t)
	deduper := NewDeduper(client, keys, time.Minute)
	ctx := t.Context()

	const callers = 12
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			st, err := deduper.Begin(ctx, 42, "race-batch", 0, fmt.Sprintf("token-%d", i))
			require.NoError(t, err)
			if st == BatchNew {
				wins.Add(1)
			}
		}(i)
	}
	wg.Wait()
	require.EqualValues(t, 1, wins.Load(), "exactly one caller may win the batch part")
}

func TestDeduperDefaultTTL(t *testing.T) {
	if got := NewDeduper(nil, Keys{}, 0).TTL(); got != DefaultBatchTTL {
		t.Fatalf("default ttl = %v, want %v", got, DefaultBatchTTL)
	}
}

// A crashed attempt (Begin without Complete/Forget) must only block retries for
// the short pending TTL, while a completed part is remembered for the full TTL.
func TestDeduperPendingUsesShortTTL(t *testing.T) {
	client, keys := testEnv(t)
	deduper := NewDeduper(client, keys, DefaultBatchTTL)
	ctx := t.Context()

	st, err := deduper.Begin(ctx, 7, "crashed", 0, "tok")
	require.NoError(t, err)
	require.Equal(t, BatchNew, st)
	pttl, err := client.PTTL(ctx, deduper.Key(7, "crashed", 0)).Result()
	require.NoError(t, err)
	require.LessOrEqual(t, pttl, DefaultPendingTTL, "pending marker TTL")
	require.Positive(t, pttl)

	require.NoError(t, deduper.Complete(ctx, 7, "crashed", 0, "tok"))
	pttl, err = client.PTTL(ctx, deduper.Key(7, "crashed", 0)).Result()
	require.NoError(t, err)
	require.Greater(t, pttl, DefaultPendingTTL, "done marker keeps the full TTL")
}
