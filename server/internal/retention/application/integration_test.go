// Integration test of the janitor's singleton lease against the shared Redis.
// Skipped unless GOLOG_TEST_REDIS_ADDR is set (COMMON.md §3).
package application

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdom "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/lease"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testRedisPrefix is this worker's isolated keyspace (COMMON.md §3).
const testRedisPrefix = "golog:test:t8b:"

func TestIntegrationJanitorRunWithLease(t *testing.T) {
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set; skipping Redis integration test")
	}
	client, err := redisx.New(redisx.Config{Addrs: []string{addr}, Prefix: testRedisPrefix})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	ctx := context.Background()
	// Remove only our own keys, before and after the test.
	cleanup := func() {
		iter := client.Scan(context.Background(), 0, testRedisPrefix+"*", 100).Iterator()
		for iter.Next(context.Background()) {
			require.NoError(t, client.Del(context.Background(), iter.Val()).Err())
		}
	}
	cleanup()
	t.Cleanup(cleanup)

	keys := redisx.NewKeys(testRedisPrefix)
	mgr := lease.NewManager(client, keys, nil)
	require.Equal(t, testRedisPrefix+"lease:{retention:janitor}", mgr.LeaseKey("retention:janitor"))

	now := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)
	nowUS := now.UnixMicro()
	store := objstore.NewMemory()
	m := memory.NewManifest(func() int64 { return nowUS })
	res := newFakePolicyResolver()
	res.set(domain.RetentionPolicy{HotDays: 15, ColdDays: 180, HotMinLevel: kernel.LevelWarn})
	key := "logs/svc/old.glseg"
	putObject(t, store, key)
	require.NoError(t, m.Insert(ctx, logdom.ChunkManifest{
		SegmentID: "old", Kind: logdom.SegmentLog, Service: "svc", BucketStartUS: nowUS - 300*dayUS,
		MinTsUS: 1, MaxTsUS: 2, S3Key: key, RowCount: 1,
	}))

	j, err := NewJanitor(JanitorConfig{
		Clock:       kernel.NewFakeClock(now),
		Interval:    20 * time.Millisecond,
		Jitter:      func(time.Duration) time.Duration { return 0 },
		Leases:      mgr,
		Owner:       "t8b-node",
		LeaseTTL:    5 * time.Second,
		GracePeriod: time.Hour,
	}, m, store, res)
	require.NoError(t, err)

	runCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- j.Run(runCtx) }()

	require.Eventually(t, func() bool {
		got, gerr := m.Get(ctx, "old")
		return gerr == nil && got.State == logdom.ChunkExpired
	}, 5*time.Second, 10*time.Millisecond, "the janitor runs under the lease")

	owner, err := client.Get(ctx, mgr.LeaseKey("retention:janitor")).Result()
	require.NoError(t, err)
	require.Equal(t, "t8b-node", owner)

	cancel()
	require.NoError(t, <-errCh)
	_, err = client.Get(ctx, mgr.LeaseKey("retention:janitor")).Result()
	require.Error(t, err, "the lease is released on shutdown")

	// A second janitor contends for the lease instead of running concurrently.
	first, err := mgr.Acquire(ctx, "retention:janitor", "other-node", 5*time.Second)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(first.Key(), testRedisPrefix))
	require.NoError(t, first.Release(ctx))
}
