package redisx

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func TestTailPublishSubscribe(t *testing.T) {
	client, keys := testEnv(t)
	tail := NewTail(client, keys)
	ctx := t.Context()

	ch, closeSub, err := tail.Subscribe(ctx, []string{"svc-a", "svc-b"})
	require.NoError(t, err)
	defer func() { require.NoError(t, closeSub()) }()

	require.NoError(t, tail.Publish(ctx, "svc-a", []byte("a1")))
	require.NoError(t, tail.Publish(ctx, "svc-b", []byte("b1")))
	require.NoError(t, tail.Publish(ctx, "svc-b", []byte("b2")))
	// Publishing to a service nobody subscribed to must not error.
	require.NoError(t, tail.Publish(ctx, "svc-c", []byte("c1")))

	got := map[string][]string{}
	deadline := time.After(5 * time.Second)
	for received := 0; received < 3; received++ {
		select {
		case msg, ok := <-ch:
			require.True(t, ok, "subscriber channel closed early")
			got[msg.Service] = append(got[msg.Service], string(msg.Payload))
		case <-deadline:
			t.Fatalf("timed out waiting for tail messages, got %v", got)
		}
	}
	require.Equal(t, []string{"a1"}, got["svc-a"])
	require.Equal(t, []string{"b1", "b2"}, got["svc-b"], "messages keep per-channel order")

	// svc-c was not subscribed; nothing must arrive.
	select {
	case msg := <-ch:
		t.Fatalf("unexpected message for service %q: %q", msg.Service, msg.Payload)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestTailSubscribeClose(t *testing.T) {
	client, keys := testEnv(t)
	tail := NewTail(client, keys)
	ctx := t.Context()

	ch, closeSub, err := tail.Subscribe(ctx, []string{"svc"})
	require.NoError(t, err)
	require.NoError(t, closeSub())
	require.NoError(t, closeSub(), "close must be idempotent")

	select {
	case _, ok := <-ch:
		require.False(t, ok, "the message channel must be closed")
	case <-time.After(5 * time.Second):
		t.Fatal("message channel was not closed")
	}
}

func TestTailSubscribeErrors(t *testing.T) {
	client, keys := testEnv(t)
	tail := NewTail(client, keys)
	ctx := t.Context()

	_, _, err := tail.Subscribe(ctx, nil)
	require.Error(t, err)
	_, _, err = tail.Subscribe(ctx, []string{""})
	require.Error(t, err)

	require.Error(t, tail.Publish(ctx, "", []byte("x")))
	require.False(t, tail.IsWatched(ctx, ""))
	require.Error(t, tail.MarkWatched(ctx, "", time.Second))

	var nilTail *Tail
	require.Error(t, nilTail.Publish(ctx, "svc", nil))
	_, _, err = nilTail.Subscribe(ctx, []string{"svc"})
	require.Error(t, err)
	require.False(t, nilTail.IsWatched(ctx, "svc"))
}

func TestTailSubscribeUnreachableRedis(t *testing.T) {
	client, err := New(Config{
		Addrs:        []string{"127.0.0.1:1"},
		Prefix:       testPrefixRoot + "unreachable:",
		DialTimeout:  100 * time.Millisecond,
		ReadTimeout:  100 * time.Millisecond,
		WriteTimeout: 100 * time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	tail := NewTail(client, NewKeys(testPrefixRoot+"unreachable:"))
	start := time.Now()
	_, _, err = tail.Subscribe(t.Context(), []string{"svc"})
	require.Error(t, err, "subscribing must report connection failures")
	require.Less(t, time.Since(start), 10*time.Second)
}

func TestTailMarkWatched(t *testing.T) {
	client, keys := testEnv(t)
	tail := NewTail(client, keys)
	ctx := t.Context()

	require.False(t, tail.IsWatched(ctx, "svc-mark"))

	require.NoError(t, tail.MarkWatched(ctx, "svc-mark", 2*time.Second))
	require.True(t, tail.IsWatched(ctx, "svc-mark"))

	ttl, err := client.TTL(ctx, tail.WatchKey("svc-mark")).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, time.Duration(0))
	require.LessOrEqual(t, ttl, 2*time.Second)

	// A non-positive ttl falls back to the default watch TTL.
	require.NoError(t, tail.MarkWatched(ctx, "svc-default", 0))
	ttl, err = client.TTL(ctx, tail.WatchKey("svc-default")).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, time.Duration(0))
	require.LessOrEqual(t, ttl, DefaultWatchTTL)

	// The marker expires like any Redis key; a fresh Tail has no cached answer.
	require.NoError(t, tail.MarkWatched(ctx, "svc-short", 40*time.Millisecond))
	time.Sleep(120 * time.Millisecond)
	fresh := NewTail(client, keys)
	require.False(t, fresh.IsWatched(ctx, "svc-short"))
}

// TestTailWatchCacheBounded is the R1-004 cache-bound regression test: a stream
// of ever new service names must not grow the watch cache without bound.
func TestTailWatchCacheBounded(t *testing.T) {
	client, keys := testEnv(t)
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	tail := NewTailWithClock(client, keys, clock)
	tail.SetWatchCacheEntries(8)
	ctx := t.Context()

	for i := 0; i < 200; i++ {
		tail.IsWatched(ctx, fmt.Sprintf("svc-%d", i))
		require.LessOrEqual(t, tail.WatchCacheLen(), 8, "the watch cache must stay bounded")
	}
	require.LessOrEqual(t, tail.WatchCacheLen(), 8)
	// A watched service is still answerable after the eviction storm.
	require.NoError(t, tail.MarkWatched(ctx, "hot", time.Minute))
	require.True(t, tail.IsWatched(ctx, "hot"))
	require.LessOrEqual(t, tail.WatchCacheLen(), 8)
}

func TestTailIsWatchedLocalCache(t *testing.T) {
	client, keys := testEnv(t)
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	tail := NewTailWithClock(client, keys, clock)
	ctx := t.Context()
	const service = "svc-cached"

	// 1. A miss is cached, even after the marker appears in Redis.
	require.False(t, tail.IsWatched(ctx, service))
	require.NoError(t, client.Set(ctx, tail.WatchKey(service), 1, time.Minute).Err())
	require.False(t, tail.IsWatched(ctx, service), "negative answers are cached for 1s")

	clock.Advance(DefaultWatchCacheTTL + 50*time.Millisecond)
	require.True(t, tail.IsWatched(ctx, service), "the cache must be refreshed after 1s")

	// 2. The positive answer is cached too, even after the marker is gone.
	require.NoError(t, client.Del(ctx, tail.WatchKey(service)).Err())
	require.True(t, tail.IsWatched(ctx, service), "positive answers are cached for 1s")

	clock.Advance(DefaultWatchCacheTTL + 50*time.Millisecond)
	require.False(t, tail.IsWatched(ctx, service))

	// 3. MarkWatched refreshes the local cache immediately.
	require.NoError(t, tail.MarkWatched(ctx, service, time.Minute))
	require.True(t, tail.IsWatched(ctx, service))
}

func TestTailPublishMany(t *testing.T) {
	client, keys := testEnv(t)
	tail := NewTail(client, keys)
	ctx := t.Context()

	ch, closeSub, err := tail.Subscribe(ctx, []string{"svc-many"})
	require.NoError(t, err)
	defer func() { require.NoError(t, closeSub()) }()

	// More than one pipeline chunk: order must be preserved across chunks.
	const n = publishChunk + 25
	payloads := make([][]byte, n)
	for i := range payloads {
		payloads[i] = []byte(fmt.Sprintf("m%04d", i))
	}
	require.NoError(t, tail.PublishMany(ctx, "svc-many", payloads))
	require.NoError(t, tail.PublishMany(ctx, "svc-many", nil))
	require.Error(t, tail.PublishMany(ctx, "", payloads))

	deadline := time.After(5 * time.Second)
	for i := 0; i < n; i++ {
		select {
		case msg, ok := <-ch:
			require.True(t, ok)
			require.Equal(t, string(payloads[i]), string(msg.Payload))
		case <-deadline:
			t.Fatalf("timed out after %d of %d messages", i, n)
		}
	}
}
