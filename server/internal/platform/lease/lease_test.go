package lease

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testPrefix is this worker's isolated Redis keyspace (COMMON.md §3).
const testPrefix = "golog:test:f3:lease:"

// testClient connects to the shared test Redis and removes every key of our
// prefix when the test ends. It skips when the address is not configured.
func testClient(t *testing.T) redis.UniversalClient {
	t.Helper()
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set; skipping Redis integration test")
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, c.Ping(ctx).Err())
	clearTestKeys(c)
	t.Cleanup(func() {
		clearTestKeys(c)
		_ = c.Close()
	})
	return c
}

func clearTestKeys(c redis.UniversalClient) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var cursor uint64
	for {
		keys, next, err := c.Scan(ctx, cursor, testPrefix+"*", 100).Result()
		if err != nil {
			return
		}
		if len(keys) > 0 {
			_ = c.Del(ctx, keys...).Err()
		}
		cursor = next
		if cursor == 0 {
			return
		}
	}
}

func testManager(t *testing.T, clock kernel.Clock) (*Manager, redis.UniversalClient) {
	t.Helper()
	c := testClient(t)
	return NewManager(c, redisx.NewKeys(testPrefix), clock), c
}

func TestLeaseKeyLayout(t *testing.T) {
	m := NewManager(nil, redisx.NewKeys(testPrefix), nil)
	require.Equal(t, testPrefix+"lease:{chunker:3}", m.LeaseKey("chunker:3"))
	require.Equal(t, testPrefix+"node:{17}", m.NodeKey(17))
	require.IsType(t, kernel.SystemClock{}, m.Clock())
}

// crc16 is the CRC-16/XMODEM that Redis Cluster uses for its key hash slots.
func crc16(data []byte) uint16 {
	var crc uint16
	for _, b := range data {
		crc ^= uint16(b) << 8
		for i := 0; i < 8; i++ {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

// redisClusterSlot returns the Redis Cluster slot of key (hash-tag aware).
func redisClusterSlot(key string) int {
	if i := strings.IndexByte(key, '{'); i >= 0 {
		if j := strings.IndexByte(key[i+1:], '}'); j > 0 {
			key = key[i+1 : i+1+j]
		}
	}
	return int(crc16([]byte(key)) % 16384)
}

// TestLeaseKeysShareHashSlot is the HI-06 regression test: the lease key and its
// instance-token key are used together in one Lua script, so they must map to the
// same Redis Cluster slot or the script fails with CROSSSLOT (the documented
// cluster deployment would break every renew and release).
func TestLeaseKeysShareHashSlot(t *testing.T) {
	c := testClient(t)
	m := NewManager(c, redisx.NewKeys(testPrefix), nil)
	ctx := context.Background()

	l, err := m.Acquire(ctx, "chunker:3", "node-a", time.Second)
	require.NoError(t, err)
	require.Equal(t, testPrefix+"lease:{chunker:3}", l.Key())
	require.Equal(t, testPrefix+"lease:{chunker:3}:i", l.InstanceKey())
	require.Equal(t, redisClusterSlot(l.Key()), redisClusterSlot(l.InstanceKey()),
		"a lease and its instance token must live in one hash slot")
	require.NoError(t, l.Release(ctx))

	// The node-id lease is used by the same scripts, so it needs the same property.
	id, release, err := m.AllocateNodeID(ctx, "node-a", time.Second, nil)
	require.NoError(t, err)
	defer release()
	nodeKey := m.NodeKey(id)
	require.Equal(t, "node-a", c.Get(ctx, nodeKey).Val())
	require.Equal(t, redisClusterSlot(nodeKey), redisClusterSlot(nodeKey+instanceSuffix))
}

func TestValidation(t *testing.T) {
	m := NewManager(nil, redisx.NewKeys(testPrefix), nil)
	ctx := context.Background()
	_, err := m.Acquire(ctx, "", "owner", time.Second)
	require.Error(t, err)
	_, err = m.Acquire(ctx, "name", "", time.Second)
	require.Error(t, err)
	_, err = m.Acquire(ctx, "name", "owner", 0)
	require.Error(t, err)
	require.Error(t, m.RunWithLease(ctx, "name", "owner", time.Second, nil))
	_, _, err = m.AllocateNodeID(ctx, "", time.Second, nil)
	require.Error(t, err)
	_, _, err = m.AllocateNodeID(ctx, "owner", 0, nil)
	require.Error(t, err)
}

func TestAcquireRenewRelease(t *testing.T) {
	m, c := testManager(t, nil)
	ctx := context.Background()

	l, err := m.Acquire(ctx, "singleton", "owner-a", 500*time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, "singleton", l.Name())
	require.Equal(t, "owner-a", l.Owner())
	require.Equal(t, m.LeaseKey("singleton"), l.Key())
	require.Equal(t, 500*time.Millisecond, l.TTL())

	pttl := c.PTTL(ctx, l.Key()).Val()
	require.Greater(t, pttl, time.Duration(0))
	require.LessOrEqual(t, pttl, 500*time.Millisecond)

	require.NoError(t, l.Renew(ctx))

	_, err = m.Acquire(ctx, "singleton", "owner-b", 500*time.Millisecond)
	require.ErrorIs(t, err, ErrNotAcquired)

	require.NoError(t, l.Release(ctx))
	require.Zero(t, c.Exists(ctx, l.Key()).Val())
	// Releasing twice reports the lost lease instead of panicking.
	require.ErrorIs(t, l.Release(ctx), ErrLost)

	l2, err := m.Acquire(ctx, "singleton", "owner-b", 500*time.Millisecond)
	require.NoError(t, err)
	require.NoError(t, l2.Release(ctx))
}

func TestAcquireSameOwnerRenews(t *testing.T) {
	m, c := testManager(t, nil)
	ctx := context.Background()

	_, err := m.Acquire(ctx, "reacquire", "owner-a", 400*time.Millisecond)
	require.NoError(t, err)
	time.Sleep(150 * time.Millisecond)
	require.Less(t, c.PTTL(ctx, m.LeaseKey("reacquire")).Val(), 400*time.Millisecond)

	l, err := m.Acquire(ctx, "reacquire", "owner-a", 400*time.Millisecond)
	require.NoError(t, err)
	require.Greater(t, c.PTTL(ctx, m.LeaseKey("reacquire")).Val(), 250*time.Millisecond)
	require.NoError(t, l.Release(ctx))
}

func TestAcquireMutualExclusion(t *testing.T) {
	m, _ := testManager(t, nil)
	ctx := context.Background()

	const n = 8
	var (
		wg      sync.WaitGroup
		start   = make(chan struct{})
		mu      sync.Mutex
		got     []*Lease
		errs    []error
		errNotA int
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			l, err := m.Acquire(ctx, "exclusive", fmt.Sprintf("owner-%d", i), 5*time.Second)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				got = append(got, l)
			case errors.Is(err, ErrNotAcquired):
				errNotA++
			default:
				errs = append(errs, err)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	require.Empty(t, errs)
	require.Len(t, got, 1)
	require.Equal(t, n-1, errNotA)
	require.NoError(t, got[0].Release(ctx))
}

func TestTTLExpiryTakeover(t *testing.T) {
	m, c := testManager(t, nil)
	ctx := context.Background()

	dead, err := m.Acquire(ctx, "expiring", "dead-owner", 200*time.Millisecond)
	require.NoError(t, err)
	time.Sleep(300 * time.Millisecond)

	// The old handle must not be able to renew or delete the key any more.
	require.ErrorIs(t, dead.Renew(ctx), ErrLost)
	require.ErrorIs(t, dead.Release(ctx), ErrLost)

	alive, err := m.Acquire(ctx, "expiring", "alive-owner", 500*time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, "alive-owner", c.Get(ctx, m.LeaseKey("expiring")).Val())
	require.ErrorIs(t, dead.Renew(ctx), ErrLost)
	require.NoError(t, alive.Release(ctx))
}

func TestRunWithLeaseReturnsErrLostOnLeaseLoss(t *testing.T) {
	m, c := testManager(t, nil)
	ctx := context.Background()

	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- m.RunWithLease(ctx, "job", "owner-a", 300*time.Millisecond, func(fctx context.Context) error {
			close(started)
			select {
			case <-fctx.Done():
				return fctx.Err()
			case <-time.After(5 * time.Second):
				return errors.New("fn context was not cancelled")
			}
		})
	}()

	<-started
	require.NoError(t, c.Del(ctx, m.LeaseKey("job")).Err())

	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrLost)
	case <-time.After(3 * time.Second):
		t.Fatal("RunWithLease did not return after the lease was lost")
	}
}

func TestRunWithLeaseWaitsForLease(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	m, _ := testManager(t, clock)
	ctx := context.Background()

	held, err := m.Acquire(ctx, "contended", "holder", 400*time.Millisecond)
	require.NoError(t, err)
	go func() {
		time.Sleep(100 * time.Millisecond)
		_ = held.Release(context.Background())
	}()

	start := time.Now()
	err = m.RunWithLease(ctx, "contended", "waiter", 400*time.Millisecond, func(context.Context) error { return nil })
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(start), 100*time.Millisecond)
}

func TestRunWithLeaseCtxCancelledWhileWaiting(t *testing.T) {
	m, _ := testManager(t, nil)
	ctx := context.Background()

	held, err := m.Acquire(ctx, "busy", "holder", 2*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = held.Release(context.Background()) })

	wctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	err = m.RunWithLease(wctx, "busy", "waiter", 2*time.Second, func(context.Context) error {
		t.Error("fn must not run")
		return nil
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestRunWithLeaseFnErrorReleases(t *testing.T) {
	m, c := testManager(t, nil)
	ctx := context.Background()

	boom := errors.New("boom")
	err := m.RunWithLease(ctx, "fnerr", "owner-a", 500*time.Millisecond, func(fctx context.Context) error {
		require.NoError(t, fctx.Err())
		return boom
	})
	require.ErrorIs(t, err, boom)
	require.Zero(t, c.Exists(ctx, m.LeaseKey("fnerr")).Val())

	l, err := m.Acquire(ctx, "fnerr", "owner-b", 500*time.Millisecond)
	require.NoError(t, err)
	require.NoError(t, l.Release(ctx))
}

func TestRunWithLeaseRemovesKeyWhenCtxCancelled(t *testing.T) {
	m, c := testManager(t, nil)
	ctx, cancel := context.WithCancel(context.Background())

	err := m.RunWithLease(ctx, "shutdown", "owner-a", 500*time.Millisecond, func(fctx context.Context) error {
		cancel()
		<-fctx.Done()
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, c.Exists(context.Background(), m.LeaseKey("shutdown")).Val())
}

func TestAllocateNodeIDDistinct(t *testing.T) {
	m, c := testManager(t, nil)
	ctx := context.Background()

	const n = 6
	type result struct {
		id      uint16
		release func()
		err     error
	}
	results := make([]result, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id, release, err := m.AllocateNodeID(ctx, fmt.Sprintf("node-owner-%d", i), 2*time.Second, nil)
			results[i] = result{id: id, release: release, err: err}
		}(i)
	}
	wg.Wait()

	seen := make(map[uint16]bool, n)
	for _, r := range results {
		require.NoError(t, r.err)
		require.False(t, seen[r.id], "duplicate node id %d", r.id)
		seen[r.id] = true
		require.LessOrEqual(t, r.id, uint16(kernel.MaxNodeID))
		require.Equal(t, int64(1), c.Exists(ctx, m.NodeKey(r.id)).Val())
	}
	for _, r := range results {
		r.release()
	}
	for id := range seen {
		require.Zero(t, c.Exists(ctx, m.NodeKey(id)).Val())
	}

	// The lowest id is free again and is handed out first.
	id, release, err := m.AllocateNodeID(ctx, "reuser", 2*time.Second, nil)
	require.NoError(t, err)
	require.Equal(t, uint16(0), id)
	release()
	require.Zero(t, c.Exists(ctx, m.NodeKey(id)).Val())
}

// TestAcquireRefusesSameOwnerOtherInstance is the partition/singleton half of
// R1-014: two processes that share a node.id must not both believe they own the
// same consumer lease (that would consume a partition twice).
func TestAcquireRefusesSameOwnerOtherInstance(t *testing.T) {
	c := testClient(t)
	keys := redisx.NewKeys(testPrefix)
	ctx := context.Background()
	first := NewManagerWithInstance(c, keys, nil, "instance-a")
	second := NewManagerWithInstance(c, keys, nil, "instance-b")

	l, err := first.Acquire(ctx, "chunker:3", "node-a", time.Second)
	require.NoError(t, err)
	require.Equal(t, "node-a", l.Owner())

	_, err = second.Acquire(ctx, "chunker:3", "node-a", time.Second)
	require.ErrorIs(t, err, ErrNotAcquired, "the same owner from another instance must not take the partition")

	// Another owner is refused as well, and the holder can still renew.
	_, err = second.Acquire(ctx, "chunker:3", "node-b", time.Second)
	require.ErrorIs(t, err, ErrNotAcquired)
	require.NoError(t, l.Renew(ctx))
	require.NoError(t, l.Release(ctx))

	// A lease value left by an older version (owner key without an instance token,
	// e.g. after a crash between the two SETs) is not resumable: it is refused
	// until the TTL expires.
	require.NoError(t, c.Set(ctx, first.LeaseKey("chunker:4"), "node-a", time.Second).Err())
	_, err = second.Acquire(ctx, "chunker:4", "node-a", time.Second)
	require.ErrorIs(t, err, ErrNotAcquired)
}

// TestAllocateNodeIDRefusesSameOwnerOtherInstance is the R1-014 regression test:
// a second process (same node.id, different instance token) must not get the
// same snowflake node id while the first one is alive.
func TestAllocateNodeIDRefusesSameOwnerOtherInstance(t *testing.T) {
	c := testClient(t)
	keys := redisx.NewKeys(testPrefix)
	ctx := context.Background()

	first := NewManagerWithInstance(c, keys, nil, "instance-a")
	second := NewManagerWithInstance(c, keys, nil, "instance-b")
	require.NotEqual(t, first.Instance(), second.Instance())

	id1, release1, err := first.AllocateNodeID(ctx, "statefulset-0", 2*time.Second, nil)
	require.NoError(t, err)
	require.Equal(t, uint16(0), id1)
	defer release1()

	id2, release2, err := second.AllocateNodeID(ctx, "statefulset-0", 2*time.Second, nil)
	require.NoError(t, err)
	require.NotEqual(t, id1, id2, "two processes with the same node.id must not share a snowflake node")
	require.Equal(t, uint16(1), id2)
	release2()

	// Both keys share the lease's hash tag; the owner key holds the logical owner
	// and the instance key the per-process token, so a renewal by another process
	// instance is impossible.
	require.Equal(t, "statefulset-0", c.Get(ctx, first.NodeKey(id1)).Val())
	instanceKey := first.NodeKey(id1) + instanceSuffix
	require.Equal(t, "instance-a", c.Get(ctx, instanceKey).Val())

	foreign := &Lease{
		c: c, key: first.NodeKey(id1), instanceKey: instanceKey, name: "node:0",
		owner: "statefulset-0", instance: "instance-b", ttl: time.Second,
	}
	require.ErrorIs(t, foreign.Renew(ctx), ErrLost)
	require.ErrorIs(t, foreign.Release(ctx), ErrLost)
	require.Equal(t, "statefulset-0", c.Get(ctx, first.NodeKey(id1)).Val(), "a foreign instance must not release the lease")

	// The same process re-acquiring its own node works (identical instance).
	again, release3, err := first.AllocateNodeID(ctx, "statefulset-0", 2*time.Second, nil)
	require.NoError(t, err)
	require.Equal(t, id1, again)
	release3()
}

func TestAllocateNodeIDOnLost(t *testing.T) {
	m, c := testManager(t, nil)
	ctx := context.Background()

	lost := make(chan struct{}, 1)
	id, release, err := m.AllocateNodeID(ctx, "lonely", 300*time.Millisecond, func() { lost <- struct{}{} })
	require.NoError(t, err)
	require.Equal(t, int64(1), c.Exists(ctx, m.NodeKey(id)).Val())

	require.NoError(t, c.Del(ctx, m.NodeKey(id)).Err())
	select {
	case <-lost:
	case <-time.After(3 * time.Second):
		t.Fatal("onLost was not called after the node id lease disappeared")
	}

	release()
	release() // idempotent
}

// flakyHook fails every command while failing is set, simulating a Redis
// blip/failover seen by the renewer.
type flakyHook struct{ failing atomic.Bool }

func (h *flakyHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *flakyHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.failing.Load() {
			return errors.New("injected: connection reset")
		}
		return next(ctx, cmd)
	}
}
func (h *flakyHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// A transient renewal failure must not drop the lease: the renewer retries
// until the lease would have expired anyway.
func TestRenewerSurvivesTransientRedisErrors(t *testing.T) {
	m, c := testManager(t, nil)
	ctx := context.Background()
	l, err := m.Acquire(ctx, "blip", "owner-a", 3*time.Second)
	require.NoError(t, err)

	hook := &flakyHook{}
	c.AddHook(hook)
	lost := make(chan error, 1)
	r := startRenewer(l, func(err error) { lost <- err })
	defer r.Stop()

	time.Sleep(900 * time.Millisecond) // just before the first renewal tick (1s)
	hook.failing.Store(true)
	time.Sleep(1200 * time.Millisecond) // first tick fails and keeps retrying
	hook.failing.Store(false)

	select {
	case err := <-lost:
		t.Fatalf("lease reported lost after a transient error: %v", err)
	case <-time.After(2 * time.Second):
	}
	require.NoError(t, l.Renew(ctx), "the lease key is still ours")
}

// A lasting outage still ends in a lost lease once the TTL window has passed.
func TestRenewerGivesUpAfterTTL(t *testing.T) {
	m, c := testManager(t, nil)
	l, err := m.Acquire(context.Background(), "outage", "owner-a", 600*time.Millisecond)
	require.NoError(t, err)
	hook := &flakyHook{}
	c.AddHook(hook)
	hook.failing.Store(true)
	lost := make(chan error, 1)
	r := startRenewer(l, func(err error) { lost <- err })
	defer r.Stop()
	select {
	case err := <-lost:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("renewer did not give up during a lasting outage")
	}
}

func TestRunWithLeaseLoopReacquiresAfterLoss(t *testing.T) {
	m, c := testManager(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	starts := make(chan struct{}, 4)
	done := make(chan error, 1)
	go func() {
		done <- m.RunWithLeaseLoop(ctx, "loop", "owner-a", 300*time.Millisecond, func(runCtx context.Context) error {
			starts <- struct{}{}
			<-runCtx.Done()
			return runCtx.Err()
		})
	}()
	<-starts
	require.NoError(t, c.Del(ctx, m.LeaseKey("loop")).Err()) // lost
	select {
	case <-starts:
	case err := <-done:
		t.Fatalf("RunWithLeaseLoop returned instead of re-acquiring: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("fn was not restarted after the lease was lost")
	}
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

// TestRenewerStopDuringBlipIsNotLost is the M6 regression test: a clean
// shutdown (Stop) that happens while Redis is unavailable must not report the
// lease as lost. Reporting it called onLost, which stopped the process with a
// fatal "node id lease lost" and exit code 1 on a SIGTERM.
func TestRenewerStopDuringBlipIsNotLost(t *testing.T) {
	m, c := testManager(t, nil)
	ctx := context.Background()
	l, err := m.Acquire(ctx, "stopblip", "owner-a", 3*time.Second)
	require.NoError(t, err)

	hook := &flakyHook{}
	c.AddHook(hook)
	hook.failing.Store(true) // Redis is down from now on

	lost := make(chan error, 1)
	r := startRenewer(l, func(err error) { lost <- err })
	// Wait for the first renewal tick (ttl/3 = 1s) to fail and the retry loop to
	// be running, then shut down while it is still retrying.
	time.Sleep(1200 * time.Millisecond)
	r.Stop()

	select {
	case err := <-lost:
		t.Fatalf("Stop during a transient outage reported a lost lease: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	hook.failing.Store(false)
	require.NoError(t, l.Renew(ctx), "the lease is still ours after the blip")
	require.NoError(t, l.Release(ctx))
}

// TestRunWithLeaseLoopSurvivesAcquireTransientError covers the other half of M6:
// a Redis blip while acquiring the lease is retried with backoff instead of
// ending RunWithLeaseLoop (which the supervisor would turn into a fatal error).
func TestRunWithLeaseLoopSurvivesAcquireTransientError(t *testing.T) {
	m, c := testManager(t, nil)
	hook := &flakyHook{}
	c.AddHook(hook)
	hook.failing.Store(true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ran := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		done <- m.RunWithLeaseLoop(ctx, "startup-blip", "owner-a", 200*time.Millisecond,
			func(runCtx context.Context) error {
				select {
				case ran <- struct{}{}:
				default:
				}
				<-runCtx.Done()
				return runCtx.Err()
			})
	}()

	// Redis recovers: the loop must acquire the lease and run fn instead of
	// returning the transient error.
	time.Sleep(300 * time.Millisecond)
	hook.failing.Store(false)
	select {
	case <-ran:
	case err := <-done:
		t.Fatalf("RunWithLeaseLoop gave up on a transient Redis error: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("RunWithLeaseLoop never acquired the lease after Redis recovered")
	}

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}
