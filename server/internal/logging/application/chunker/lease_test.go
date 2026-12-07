package chunker

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/memory"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/lease"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// redisTestPrefix is this worker's isolated Redis keyspace (COMMON.md §3).
const redisTestPrefix = "golog:test:t9a:"

// redisTestClient connects to the shared test Redis and deletes every key of
// our prefix on cleanup. It skips when no address is configured.
func redisTestClient(t *testing.T) redis.UniversalClient {
	t.Helper()
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set; skipping Redis integration test")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, client.Ping(ctx).Err())
	clearRedisKeys(t, client)
	t.Cleanup(func() {
		clearRedisKeys(t, client)
		_ = client.Close()
	})
	return client
}

// clearRedisKeys deletes every key with our test prefix (never FLUSHDB).
func clearRedisKeys(t *testing.T, client redis.UniversalClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var cursor uint64
	for {
		keys, next, err := client.Scan(ctx, cursor, redisTestPrefix+"*", 100).Result()
		if err != nil {
			return
		}
		if len(keys) > 0 {
			_ = client.Del(ctx, keys...).Err()
		}
		if next == 0 {
			return
		}
		cursor = next
	}
}

// startChunkerAt builds cfg and runs the chunker until the test ends.
func startChunkerAt(t *testing.T, cfg Config) (*Chunker, func() error) {
	t.Helper()
	c, err := New(cfg)
	require.NoError(t, err)
	return runChunker(t, c)
}

// waitLeaseOwner waits until the lease of name is held by owner.
func waitLeaseOwner(t *testing.T, client redis.UniversalClient, mgr *lease.Manager, name, owner string) {
	t.Helper()
	waitFor(t, "the lease "+name+" to be held by "+owner, func() bool {
		got, err := client.Get(context.Background(), mgr.LeaseKey(name)).Result()
		return err == nil && got == owner
	})
}

// TestLeaseContentionAndTakeover checks that exactly one chunker consumes a
// partition at a time and that the standby takes over (and recovers the pending
// entries) when the owner dies.
func TestLeaseContentionAndTakeover(t *testing.T) {
	client := redisTestClient(t)
	mgr := lease.NewManager(client, redisx.NewKeys(redisTestPrefix), kernel.SystemClock{})

	clock := kernel.NewFakeClock(testStart)
	buf := buffer.NewMemory(1)
	man := memory.NewManifest(func() int64 { return clock.Now().UnixMicro() })
	events := &eventLog{}
	// The owner's object store never accepts anything, so its entries stay
	// unacknowledged: this is what a crashed chunker looks like.
	faultyStore := newHookStore(objstore.NewMemory(), events)
	faultyStore.failPuts = 1 << 30
	standbyStore := objstore.NewMemory()
	ownerMetrics := &metricsRec{}
	standbyMetrics := &metricsRec{}

	base := Config{
		Buffer:                buf,
		Manifest:              man,
		Leases:                mgr,
		BucketLocation:        testTZ,
		SegmentTargetRawBytes: 1 << 20,
		SegmentMaxAge:         time.Hour,
		BlockRawBytes:         32 << 10,
		MaxOpenRawBytes:       8 << 20,
		ReadBatch:             64,
		ReadBlock:             10 * time.Millisecond,
		LeaseTTL:              300 * time.Millisecond,
		TempDir:               t.TempDir(),
		UploadRetries:         2,
		UploadBackoff:         time.Millisecond,
		Clock:                 clock,
		Logger:                testLogger(),
	}
	ownerCfg := base
	ownerCfg.NodeID = "owner"
	ownerCfg.Store = faultyStore
	ownerCfg.Metrics = ownerMetrics
	standbyCfg := base
	standbyCfg.NodeID = "standby"
	standbyCfg.Store = standbyStore
	standbyCfg.Metrics = standbyMetrics

	owner, stopOwner := startChunkerAt(t, ownerCfg)
	waitLeaseOwner(t, client, mgr, LeaseName(0), "owner")

	standby, stopStandby := startChunkerAt(t, standbyCfg)
	// The standby keeps retrying the acquisition; it must not read anything.
	time.Sleep(50 * time.Millisecond)
	require.Zero(t, standbyMetrics.readCount(), "only the lease owner may consume")
	require.Zero(t, standby.OpenBuilders())

	recv := testStart.UnixMicro()
	payload := marshalNDJSON(t, []domain.LogRecord{
		mkLog(1, "svc-lease", recv, recv),
		mkLog(2, "svc-lease", recv, recv),
	})
	_, err := buf.Append(context.Background(), 0, buffer.Entry{
		Kind: buffer.KindLog, Service: "svc-lease", RecvUS: recv, Count: 2, Payload: payload,
	})
	require.NoError(t, err)

	waitFor(t, "the owner to buffer the entries", func() bool {
		st, err := buf.Stats(context.Background())
		require.NoError(t, err)
		pending := st.Partitions[0].Groups[GroupName].Pending
		return owner.OpenBuilders() == 1 && pending == 1
	})
	require.Zero(t, standbyMetrics.readCount())
	visible, err := man.Find(context.Background(), domain.ManifestQuery{Kind: domain.SegmentLog, Range: wideRange})
	require.NoError(t, err)
	require.Empty(t, visible, "the owner's store never accepted the segment")

	// Kill the owner: its shutdown flush fails, so the entries stay pending.
	require.Error(t, stopOwner())
	require.Zero(t, ownerMetrics.commitCount())

	// The standby takes over the lease and recovers the unacknowledged entries.
	waitLeaseOwner(t, client, mgr, LeaseName(0), "standby")
	waitFor(t, "the standby to recover the entry", func() bool {
		return standbyMetrics.readCount() == 1 && standby.OpenBuilders() == 1
	})
	require.NoError(t, standby.FlushAll(context.Background()))
	waitFor(t, "the standby to commit the recovered entries", func() bool {
		st, err := buf.Stats(context.Background())
		if err != nil {
			return false
		}
		return standby.OpenBuilders() == 0 && st.Partitions[0].Groups[GroupName].Pending == 0 &&
			standbyMetrics.commitCount() == 1
	})

	rows, err := man.Find(context.Background(), domain.ManifestQuery{Kind: domain.SegmentLog, Range: wideRange})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, int64(2), rows[0].RowCount)
	require.ErrorIs(t, stopStandby(), context.Canceled)
}

// TestLostPartitionLeaseDoesNotStopTheChunker pins the failure isolation of
// the partition leases: losing ONE lease must not end Run (which would take the
// whole process down); the partition re-acquires its lease, and the entries it
// held are committed.
func TestLostPartitionLeaseDoesNotStopTheChunker(t *testing.T) {
	client := redisTestClient(t)
	mgr := lease.NewManager(client, redisx.NewKeys(redisTestPrefix), kernel.SystemClock{})

	clock := kernel.NewFakeClock(testStart)
	buf := buffer.NewMemory(2)
	man := memory.NewManifest(func() int64 { return clock.Now().UnixMicro() })
	cfg := Config{
		NodeID: "solo", Buffer: buf, Manifest: man, Leases: mgr, Store: objstore.NewMemory(),
		BucketLocation: testTZ, SegmentTargetRawBytes: 1 << 20, SegmentMaxAge: time.Hour,
		BlockRawBytes: 32 << 10, MaxOpenRawBytes: 8 << 20, ReadBatch: 64,
		ReadBlock: 10 * time.Millisecond, LeaseTTL: 300 * time.Millisecond,
		TempDir: t.TempDir(), UploadRetries: 2, UploadBackoff: time.Millisecond,
		Clock: clock, Logger: testLogger(), Metrics: &metricsRec{},
	}
	c, err := New(cfg)
	require.NoError(t, err)
	c, stop := runChunker(t, c)
	waitLeaseOwner(t, client, mgr, LeaseName(0), "solo")
	waitLeaseOwner(t, client, mgr, LeaseName(1), "solo")

	recv := testStart.UnixMicro()
	payload := marshalNDJSON(t, []domain.LogRecord{mkLog(1, "svc-a", recv, recv)})
	_, err = buf.Append(context.Background(), 0, buffer.Entry{
		Kind: buffer.KindLog, Service: "svc-a", RecvUS: recv, Count: 1, Payload: payload,
	})
	require.NoError(t, err)
	waitFor(t, "partition 0 to buffer the entry", func() bool { return c.OpenBuilders() == 1 })

	// The lease of partition 0 vanishes (Redis failover, long GC pause, ...).
	require.NoError(t, client.Del(context.Background(), mgr.LeaseKey(LeaseName(0))).Err())

	// The worker flushes what it holds and acquires the lease again; partition
	// 1 never notices and Run keeps going.
	waitFor(t, "the lost partition to commit its entry", func() bool {
		rows, err := man.Find(context.Background(), domain.ManifestQuery{Kind: domain.SegmentLog, Range: wideRange})
		return err == nil && len(rows) == 1
	})
	waitLeaseOwner(t, client, mgr, LeaseName(0), "solo")
	got, err := client.Get(context.Background(), mgr.LeaseKey(LeaseName(1))).Result()
	require.NoError(t, err)
	require.Equal(t, "solo", got)

	payload2 := marshalNDJSON(t, []domain.LogRecord{mkLog(2, "svc-b", recv, recv)})
	_, err = buf.Append(context.Background(), 0, buffer.Entry{
		Kind: buffer.KindLog, Service: "svc-b", RecvUS: recv, Count: 1, Payload: payload2,
	})
	require.NoError(t, err)
	waitFor(t, "the re-acquired partition to consume again", func() bool { return c.OpenBuilders() == 1 })
	require.ErrorIs(t, stop(), context.Canceled)
}
