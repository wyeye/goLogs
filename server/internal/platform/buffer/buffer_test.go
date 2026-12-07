package buffer

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/redisx"
)

// factory builds a fresh, isolated Buffer with the given partitions/groups.
type factory func(t *testing.T, partitions int, claimMinIdle time.Duration, groups ...string) Buffer

func memoryFactory(t *testing.T, partitions int, claimMinIdle time.Duration, groups ...string) Buffer {
	m := NewMemory(partitions, groups...)
	m.SetClaimMinIdle(claimMinIdle)
	return m
}

func redisFactory(t *testing.T, partitions int, claimMinIdle time.Duration, groups ...string) Buffer {
	t.Helper()
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set")
	}
	c := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
	prefix := fmt.Sprintf("golog:test:f3:buf:%d:", time.Now().UnixNano())
	cleanup := func() {
		ctx := context.Background()
		iter := c.Scan(ctx, 0, prefix+"*", 200).Iterator()
		for iter.Next(ctx) {
			c.Del(ctx, iter.Val())
		}
		_ = c.Close()
	}
	t.Cleanup(cleanup)
	b, err := NewRedis(c, redisx.NewKeys(prefix), Config{Partitions: partitions, Groups: groups, ClaimMinIdle: claimMinIdle})
	require.NoError(t, err)
	return b
}

func TestBufferSuite(t *testing.T) {
	for name, f := range map[string]factory{"memory": memoryFactory, "redis": redisFactory} {
		f := f
		t.Run(name, func(t *testing.T) { runSuite(t, f) })
	}
}

func entry(i int) Entry {
	return Entry{Kind: KindLog, Service: "svc", RecvUS: int64(1000 + i), Count: i + 1, Payload: []byte(fmt.Sprintf("{\"n\":%d}\n", i))}
}

func readAll(t *testing.T, c Consumer, want int, within time.Duration) []Entry {
	t.Helper()
	var out []Entry
	deadline := time.Now().Add(within)
	for len(out) < want && time.Now().Before(deadline) {
		es, err := c.Read(context.Background(), 100, 100*time.Millisecond)
		require.NoError(t, err)
		out = append(out, es...)
	}
	return out
}

func runSuite(t *testing.T, f factory) {
	ctx := context.Background()

	t.Run("append_read_order_and_fields", func(t *testing.T) {
		b := f(t, 2, 0, "g")
		weird := []byte("a\x00b\nc\r\n\xff\xfe end")
		var ids []string
		for i := 0; i < 5; i++ {
			e := entry(i)
			if i == 2 {
				e.Payload = weird
				e.Kind = KindSpan
				e.Service = "svc with space/ü"
			}
			id, err := b.Append(ctx, 1, e)
			require.NoError(t, err)
			require.NotEmpty(t, id)
			ids = append(ids, id)
		}
		c, err := b.NewConsumer("g", 1, "c1")
		require.NoError(t, err)
		got := readAll(t, c, 5, 3*time.Second)
		require.Len(t, got, 5)
		for i, e := range got {
			require.Equal(t, ids[i], e.ID)
			require.Equal(t, 1, e.Partition)
			require.Equal(t, int64(1000+i), e.RecvUS)
			require.Equal(t, i+1, e.Count)
		}
		require.Equal(t, KindSpan, got[2].Kind)
		require.Equal(t, "svc with space/ü", got[2].Service)
		require.True(t, bytes.Equal(weird, got[2].Payload), "binary payload must round-trip")
		// Partition 0 stays empty.
		c0, err := b.NewConsumer("g", 0, "c1")
		require.NoError(t, err)
		es, err := c0.Read(ctx, 10, 50*time.Millisecond)
		require.NoError(t, err)
		require.Empty(t, es)
	})

	t.Run("groups_are_independent", func(t *testing.T) {
		b := f(t, 1, 0, "chunker", "indexer")
		for i := 0; i < 3; i++ {
			_, err := b.Append(ctx, 0, entry(i))
			require.NoError(t, err)
		}
		a, _ := b.NewConsumer("chunker", 0, "a")
		x, _ := b.NewConsumer("indexer", 0, "x")
		require.Len(t, readAll(t, a, 3, 3*time.Second), 3)
		require.Len(t, readAll(t, x, 3, 3*time.Second), 3)
	})

	t.Run("read_honours_max", func(t *testing.T) {
		b := f(t, 1, 0, "g")
		for i := 0; i < 10; i++ {
			_, err := b.Append(ctx, 0, entry(i))
			require.NoError(t, err)
		}
		c, _ := b.NewConsumer("g", 0, "c")
		es, err := c.Read(ctx, 4, time.Second)
		require.NoError(t, err)
		require.Len(t, es, 4)
		es, err = c.Read(ctx, 100, time.Second)
		require.NoError(t, err)
		require.Len(t, es, 6, "unacked entries are not redelivered to a live consumer")
	})

	t.Run("ack_clears_pending_and_stats", func(t *testing.T) {
		b := f(t, 1, 0, "g")
		for i := 0; i < 4; i++ {
			_, err := b.Append(ctx, 0, entry(i))
			require.NoError(t, err)
		}
		c, _ := b.NewConsumer("g", 0, "c")
		es := readAll(t, c, 4, 3*time.Second)
		require.Len(t, es, 4)
		st, err := b.Stats(ctx)
		require.NoError(t, err)
		require.Equal(t, int64(4), st.Partitions[0].Len)
		require.Equal(t, int64(4), st.Partitions[0].Groups["g"].Pending)
		require.NoError(t, c.Ack(ctx, es[0].ID, es[1].ID))
		require.NoError(t, c.Ack(ctx))
		st, err = b.Stats(ctx)
		require.NoError(t, err)
		require.Equal(t, int64(2), st.Partitions[0].Groups["g"].Pending)
		require.True(t, st.UsedMemoryBytes > 0)
		// Lag: one new entry not yet delivered.
		_, err = b.Append(ctx, 0, entry(9))
		require.NoError(t, err)
		st, err = b.Stats(ctx)
		require.NoError(t, err)
		require.Equal(t, int64(1), st.Partitions[0].Groups["g"].Lag)
	})

	t.Run("recovery_after_restart_delivers_pending_once_then_new", func(t *testing.T) {
		b := f(t, 1, 0, "g")
		var ids []string
		for i := 0; i < 6; i++ {
			id, err := b.Append(ctx, 0, entry(i))
			require.NoError(t, err)
			ids = append(ids, id)
		}
		a, _ := b.NewConsumer("g", 0, "owner-1")
		es := readAll(t, a, 6, 3*time.Second)
		require.Len(t, es, 6)
		require.NoError(t, a.Ack(ctx, ids[0], ids[1])) // 4 remain pending
		require.NoError(t, a.Close())
		_, err := a.Read(ctx, 1, 0)
		require.ErrorIs(t, err, ErrClosed)
		require.ErrorIs(t, a.Ack(ctx, ids[2]), ErrClosed)

		// New entry arrives while no consumer is alive.
		newID, err := b.Append(ctx, 0, entry(6))
		require.NoError(t, err)

		nb, _ := b.NewConsumer("g", 0, "owner-2")
		var got []string
		for len(got) < 5 { // 4 recovered + 1 new, read in small pages
			es, err := nb.Read(ctx, 2, 200*time.Millisecond)
			require.NoError(t, err)
			for _, e := range es {
				got = append(got, e.ID)
			}
			require.Less(t, len(got), 6, "no duplicates")
		}
		require.ElementsMatch(t, append(append([]string{}, ids[2:]...), newID), got)
		// Nothing more is delivered.
		es, err = nb.Read(ctx, 10, 100*time.Millisecond)
		require.NoError(t, err)
		require.Empty(t, es)
	})

	t.Run("recovery_respects_min_idle", func(t *testing.T) {
		b := f(t, 1, 300*time.Millisecond, "g")
		for i := 0; i < 2; i++ {
			_, err := b.Append(ctx, 0, entry(i))
			require.NoError(t, err)
		}
		a, _ := b.NewConsumer("g", 0, "owner-1")
		require.Len(t, readAll(t, a, 2, 3*time.Second), 2)
		// Immediately: entries were delivered < ClaimMinIdle ago, so a new consumer does not claim them.
		nb, _ := b.NewConsumer("g", 0, "owner-2")
		es, err := nb.Read(ctx, 10, 50*time.Millisecond)
		require.NoError(t, err)
		require.Empty(t, es)
		// After the idle time a fresh consumer claims them.
		time.Sleep(350 * time.Millisecond)
		nc, _ := b.NewConsumer("g", 0, "owner-3")
		require.Len(t, readAll(t, nc, 2, 3*time.Second), 2)
	})

	t.Run("blocking_read_wakes_and_times_out", func(t *testing.T) {
		b := f(t, 1, 0, "g")
		c, _ := b.NewConsumer("g", 0, "c")
		start := time.Now()
		es, err := c.Read(ctx, 5, 150*time.Millisecond)
		require.NoError(t, err)
		require.Empty(t, es)
		require.GreaterOrEqual(t, time.Since(start), 100*time.Millisecond)

		done := make(chan []Entry, 1)
		go func() {
			es, _ := c.Read(ctx, 5, 5*time.Second)
			done <- es
		}()
		time.Sleep(100 * time.Millisecond)
		_, err = b.Append(ctx, 0, entry(1))
		require.NoError(t, err)
		select {
		case es := <-done:
			require.Len(t, es, 1)
		case <-time.After(3 * time.Second):
			t.Fatal("blocked read did not wake on append")
		}
	})

	t.Run("read_respects_context_cancel", func(t *testing.T) {
		b := f(t, 1, 0, "g")
		c, _ := b.NewConsumer("g", 0, "c")
		cctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		_, err := c.Read(cctx, 5, 5*time.Second)
		require.Error(t, err)
	})

	t.Run("concurrent_appenders", func(t *testing.T) {
		b := f(t, 2, 0, "g")
		const writers, per = 8, 50
		var wg sync.WaitGroup
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; i < per; i++ {
					_, err := b.Append(ctx, w%2, entry(w*per+i))
					if err != nil {
						t.Errorf("append: %v", err)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		total := 0
		seen := map[string]bool{}
		for p := 0; p < 2; p++ {
			c, _ := b.NewConsumer("g", p, "c")
			for _, e := range readAll(t, c, writers*per/2, 5*time.Second) {
				key := fmt.Sprintf("%d/%s", p, e.ID)
				require.False(t, seen[key], "duplicate id")
				seen[key] = true
				total++
			}
		}
		require.Equal(t, writers*per, total)
	})

	t.Run("trim_never_removes_unacked", func(t *testing.T) {
		b := f(t, 1, 0, "chunker", "indexer")
		var ids []string
		for i := 0; i < 5; i++ {
			id, err := b.Append(ctx, 0, entry(i))
			require.NoError(t, err)
			ids = append(ids, id)
		}
		length := func() int64 {
			st, err := b.Stats(ctx)
			require.NoError(t, err)
			return st.Partitions[0].Len
		}
		// Nobody has read: nothing may be trimmed.
		require.NoError(t, b.Trim(ctx))
		require.Equal(t, int64(5), length())

		ck, _ := b.NewConsumer("chunker", 0, "ck")
		ix, _ := b.NewConsumer("indexer", 0, "ix")
		all := readAll(t, ck, 5, 3*time.Second)
		require.Len(t, all, 5)
		require.NoError(t, ck.Ack(ctx, ids...))
		part, err := ix.Read(ctx, 3, time.Second)
		require.NoError(t, err)
		require.Len(t, part, 3)
		require.NoError(t, ix.Ack(ctx, ids[0], ids[1])) // ids[2] still pending in indexer

		require.NoError(t, b.Trim(ctx))
		// The regular trim is approximate (XTRIM MINID ~): it removes whole listpack
		// nodes only, so an already acknowledged entry may survive next to one a
		// group still needs. What must never happen is the opposite: an entry a
		// group has not acknowledged (2 pending, 3 and 4 undelivered in the
		// indexer) is never removed.
		require.LessOrEqual(t, length(), int64(5), "no entry above the floor may be removed")
		require.GreaterOrEqual(t, length(), int64(3), "entries 2,3,4 are still needed by the indexer")

		require.NoError(t, ix.Ack(ctx, ids[2]))
		require.NoError(t, b.Trim(ctx))
		require.GreaterOrEqual(t, length(), int64(2), "3,4 not yet delivered to indexer")

		rest := readAll(t, ix, 2, 3*time.Second)
		require.Len(t, rest, 2)
		require.NoError(t, ix.Ack(ctx, rest[0].ID, rest[1].ID))
		require.NoError(t, b.Trim(ctx))
		require.Equal(t, int64(0), length())
		// Trimming restricted to one group only considers that group.
		_, err = b.Append(ctx, 0, entry(9))
		require.NoError(t, err)
		e1 := readAll(t, ck, 1, 3*time.Second)
		require.Len(t, e1, 1)
		require.NoError(t, ck.Ack(ctx, e1[0].ID))
		require.NoError(t, b.Trim(ctx, "chunker"))
		require.Equal(t, int64(0), length())
	})

	t.Run("oversize_and_bad_partition", func(t *testing.T) {
		b := f(t, 2, 0, "g")
		_, err := b.Append(ctx, 0, Entry{Kind: KindLog, Payload: make([]byte, MaxEntryBytes+1)})
		require.ErrorIs(t, err, ErrEntryTooLarge)
		_, err = b.Append(ctx, 0, Entry{Kind: KindLog, Payload: make([]byte, MaxEntryBytes)})
		require.NoError(t, err, "exactly MaxEntryBytes is allowed")
		_, err = b.Append(ctx, 5, entry(1))
		require.Error(t, err)
		_, err = b.NewConsumer("g", -1, "c")
		require.Error(t, err)
		_, err = b.NewConsumer("", 0, "c")
		require.Error(t, err)
		require.Equal(t, 2, b.Partitions())
	})
}

func TestPartitionFor(t *testing.T) {
	const parts = 16
	require.Equal(t, 0, PartitionFor("x", "y", 1, true))
	require.Equal(t, 0, PartitionFor("x", "y", 0, false))
	// Stable across calls (and, being xxhash, across processes).
	require.Equal(t, PartitionFor("order-svc", "", parts, false), PartitionFor("order-svc", "pod-1", parts, false))
	counts := make([]int, parts)
	for i := 0; i < 10000; i++ {
		p := PartitionFor(fmt.Sprintf("service-%d", i), "", parts, false)
		require.True(t, p >= 0 && p < parts)
		counts[p]++
	}
	mean := 10000 / parts
	for p, n := range counts {
		require.Less(t, n, 2*mean, "partition %d overloaded", p)
		require.Greater(t, n, mean/2, "partition %d starved", p)
	}
	// Spread mode distributes one hot service over many partitions.
	seen := map[int]bool{}
	for i := 0; i < 200; i++ {
		seen[PartitionFor("hot", fmt.Sprintf("pod-%d", i), parts, true)] = true
	}
	require.Greater(t, len(seen), parts/2)
	// Non-spread mode keeps a service on a single partition.
	single := map[int]bool{}
	for i := 0; i < 200; i++ {
		single[PartitionFor("hot", fmt.Sprintf("pod-%d", i), parts, false)] = true
	}
	require.Len(t, single, 1)
}

func TestConfigNormalize(t *testing.T) {
	c, err := Config{}.normalize()
	require.NoError(t, err)
	require.Equal(t, DefaultPartitions, c.Partitions)
	require.Equal(t, DefaultGroups, c.Groups)
	for _, bad := range []Config{{Partitions: -1}, {Groups: []string{""}}, {Groups: []string{"a", "a"}}, {ClaimMinIdle: -1}} {
		_, err := bad.normalize()
		require.Error(t, err, "%+v", bad)
	}
}

func TestStreamIDHelpers(t *testing.T) {
	require.Equal(t, "5-1", nextStreamID("5-0"))
	require.Equal(t, "6-0", nextStreamID("5-18446744073709551615"))
	require.Equal(t, 0, compareStreamID("1-1", "1-1"))
	require.Equal(t, -1, compareStreamID("1-9", "2-0"))
	require.Equal(t, 1, compareStreamID("10-0", "9-99"))
	require.Equal(t, 0, compareStreamID("junk", "0-0"))
}

func TestMemoryTrimHardCap(t *testing.T) {
	ctx := context.Background()
	b := NewMemory(1, "chunker", "indexer")
	var ids []string
	for i := 0; i < 10; i++ {
		id, err := b.Append(ctx, 0, entry(i))
		require.NoError(t, err)
		ids = append(ids, id)
	}
	// Deliver 1..4 to both groups and ack nothing: they are pending.
	ck, err := b.NewConsumer("chunker", 0, "ck")
	require.NoError(t, err)
	ix, err := b.NewConsumer("indexer", 0, "ix")
	require.NoError(t, err)
	gotC, err := ck.Read(ctx, 4, 2*time.Second)
	require.NoError(t, err)
	gotI, err := ix.Read(ctx, 4, 2*time.Second)
	require.NoError(t, err)
	require.Len(t, gotC, 4)
	require.Len(t, gotI, 4)

	// The ack-floor trim keeps everything (nothing was acknowledged).
	require.NoError(t, b.Trim(ctx))
	st, err := b.Stats(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(10), st.Partitions[0].Len)

	// The hard cap drops the 5 oldest entries, 4 of which are still pending.
	dropped, unacked, err := b.TrimHard(ctx, 5)
	require.NoError(t, err)
	require.Equal(t, int64(5), dropped)
	require.Equal(t, int64(4), unacked)
	st, err = b.Stats(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(5), st.Partitions[0].Len)

	// A second call with nothing to do is a no-op.
	dropped, unacked, err = b.TrimHard(ctx, 5)
	require.NoError(t, err)
	require.Zero(t, dropped)
	require.Zero(t, unacked)
	// maxEntries <= 0 disables the cap.
	dropped, _, err = b.TrimHard(ctx, 0)
	require.NoError(t, err)
	require.Zero(t, dropped)
}

func TestTrimmerNeverDropsPending(t *testing.T) {
	for name, f := range map[string]factory{"memory": memoryFactory, "redis": redisFactory} {
		f := f
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			b := f(t, 1, 0, "chunker", "indexer")
			var ids []string
			for i := 0; i < 10; i++ {
				id, err := b.Append(ctx, 0, entry(i))
				require.NoError(t, err)
				ids = append(ids, id)
			}
			ck, err := b.NewConsumer("chunker", 0, "ck")
			require.NoError(t, err)
			ix, err := b.NewConsumer("indexer", 0, "ix")
			require.NoError(t, err)
			gotC, rerr := ck.Read(ctx, 10, 3*time.Second)
			require.NoError(t, rerr)
			gotI, rerr := ix.Read(ctx, 2, 3*time.Second)
			require.NoError(t, rerr)
			require.Len(t, gotC, 10)
			require.Len(t, gotI, 2)
			// chunker acknowledges everything, indexer only the first of its two.
			require.NoError(t, ck.Ack(ctx, ids...))
			require.NoError(t, ix.Ack(ctx, gotI[0].ID))

			tr, err := NewTrimmer(b, TrimmerConfig{Groups: []string{"chunker", "indexer"}, Interval: time.Second})
			require.NoError(t, err)
			require.NoError(t, tr.TrimOnce(ctx))

			st, err := b.Stats(ctx)
			require.NoError(t, err)
			// The regular trim is approximate (XTRIM MINID ~ removes whole listpack
			// nodes), so entry 0 may survive inside the node that still holds entry
			// 1. It must never remove entry 1 (pending) or the undelivered tail.
			require.GreaterOrEqual(t, st.Partitions[0].Len, int64(8),
				"entry 1 is still pending for the indexer and entries 2..9 are undelivered, so nothing below 8 entries may be trimmed")
			// The pending entry of the indexer is still ackable and the not yet
			// delivered tail is still readable.
			require.NoError(t, ix.Ack(ctx, gotI[1].ID))
			rest := readAll(t, ix, 8, 3*time.Second)
			require.Len(t, rest, 8)
		})
	}
}

// TestTrimmerRunLoop checks the supervised loop itself: it trims on its interval
// until the context is cancelled.
func TestTrimmerRunLoop(t *testing.T) {
	ctx := context.Background()
	b := NewMemory(1, "chunker", "indexer")
	ck, err := b.NewConsumer("chunker", 0, "ck")
	require.NoError(t, err)
	ix, err := b.NewConsumer("indexer", 0, "ix")
	require.NoError(t, err)
	for i := 0; i < 3; i++ {
		id, aerr := b.Append(ctx, 0, entry(i))
		require.NoError(t, aerr)
		require.NoError(t, ck.Ack(ctx, readOne(t, ck)))
		require.NoError(t, ix.Ack(ctx, readOne(t, ix)))
		_ = id
	}
	tr, err := NewTrimmer(b, TrimmerConfig{Groups: []string{"chunker", "indexer"}, Interval: 20 * time.Millisecond})
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- tr.Run(runCtx) }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		st, serr := b.Stats(ctx)
		require.NoError(t, serr)
		if st.Partitions[0].Len == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the trimmer did not empty the stream, len=%d", st.Partitions[0].Len)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	require.NoError(t, <-done, "Run returns nil on a clean cancellation")
}

// readOne reads exactly one entry with a deadline.
func readOne(t *testing.T, c Consumer) string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		es, err := c.Read(context.Background(), 1, 50*time.Millisecond)
		require.NoError(t, err)
		if len(es) > 0 {
			return es[0].ID
		}
	}
	t.Fatal("no entry within 3s")
	return ""
}

// TestTrimmerBoundsStreamLength is the R1-001/R1-012 regression test: a
// produce/consume/ack loop must keep the stream bounded instead of growing
// forever, without ever losing an entry a group still needs.
func TestTrimmerBoundsStreamLength(t *testing.T) {
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set")
	}
	ctx := context.Background()
	c := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
	prefix := fmt.Sprintf("golog:test:f3:trim:%d:", time.Now().UnixNano())
	t.Cleanup(func() {
		iter := c.Scan(context.Background(), 0, prefix+"*", 200).Iterator()
		for iter.Next(context.Background()) {
			_ = c.Del(context.Background(), iter.Val()).Err()
		}
		_ = c.Close()
	})
	b, err := NewRedis(c, redisx.NewKeys(prefix), Config{Partitions: 1, Groups: []string{"chunker", "indexer"}})
	require.NoError(t, err)

	// One producer entry per round, both consumers read + ack it, then trim.
	ck, err := b.NewConsumer("chunker", 0, "ck")
	require.NoError(t, err)
	ix, err := b.NewConsumer("indexer", 0, "ix")
	require.NoError(t, err)
	tr, err := NewTrimmer(b, TrimmerConfig{Groups: []string{"chunker", "indexer"}, HardCap: 100})
	require.NoError(t, err)

	const rounds = 60
	maxLen := int64(0)
	for i := 0; i < rounds; i++ {
		_, err := b.Append(ctx, 0, entry(i))
		require.NoError(t, err)
		gotC, rerr := ck.Read(ctx, 1, 3*time.Second)
		require.NoError(t, rerr)
		gotI, rerr := ix.Read(ctx, 1, 3*time.Second)
		require.NoError(t, rerr)
		require.Len(t, gotC, 1, "round %d chunker", i)
		require.Len(t, gotI, 1, "round %d indexer", i)
		require.NoError(t, ck.Ack(ctx, gotC[0].ID))
		require.NoError(t, ix.Ack(ctx, gotI[0].ID))
		require.NoError(t, tr.TrimOnce(ctx))
		st, err := b.Stats(ctx)
		require.NoError(t, err)
		if st.Partitions[0].Len > maxLen {
			maxLen = st.Partitions[0].Len
		}
	}
	require.LessOrEqual(t, maxLen, int64(1), "the trimmer must keep an acked stream empty, max length was %d", maxLen)

	// An entry that only one group acknowledged survives a trim cycle.
	id, err := b.Append(ctx, 0, entry(rounds))
	require.NoError(t, err)
	lastC, err := ck.Read(ctx, 1, 3*time.Second)
	require.NoError(t, err)
	require.Len(t, lastC, 1)
	require.NoError(t, ck.Ack(ctx, lastC[0].ID))
	require.NoError(t, tr.TrimOnce(ctx))
	st, err := b.Stats(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), st.Partitions[0].Len, "unchacked entry of the indexer must be kept (id %s)", id)

	// 0 disables the hard cap entirely.
	dropped, unacked, err := b.TrimHard(ctx, 0)
	require.NoError(t, err)
	require.Zero(t, dropped)
	require.Zero(t, unacked)
	// One entry is within the cap: nothing to do.
	dropped, unacked, err = b.TrimHard(ctx, 1)
	require.NoError(t, err)
	require.Zero(t, dropped)
	require.Zero(t, unacked)

	// The indexer delivers the entry but does not ack it; the ack-floor trim
	// keeps it, the emergency cap is the only thing that may drop it - and it
	// reports that an unacknowledged entry was lost.
	pend, err := ix.Read(ctx, 1, 3*time.Second)
	require.NoError(t, err)
	require.Len(t, pend, 1)
	_, err = b.Append(ctx, 0, entry(rounds+1))
	require.NoError(t, err)
	dropped, unacked, err = b.TrimHard(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, int64(1), dropped)
	require.Equal(t, int64(1), unacked, "the dropped entry was still pending for the indexer")
	_ = id
}

// negativeTrimBuffer simulates a hard trim whose naive length delta went
// negative (a producer XADDed between the two XLENs).
type negativeTrimBuffer struct{ *Memory }

func (b negativeTrimBuffer) TrimHard(context.Context, int64) (int64, int64, error) {
	return -3, -2, nil
}

type trimMetricsRecorder struct {
	mu       sync.Mutex
	trims    int
	failures int
	hard     [][2]int64
}

func (m *trimMetricsRecorder) Trimmed()    { m.mu.Lock(); m.trims++; m.mu.Unlock() }
func (m *trimMetricsRecorder) TrimFailed() { m.mu.Lock(); m.failures++; m.mu.Unlock() }
func (m *trimMetricsRecorder) HardTrimmed(dropped, unacked int64) {
	m.mu.Lock()
	m.hard = append(m.hard, [2]int64{dropped, unacked})
	m.mu.Unlock()
}

// TestTrimmerIgnoresNonPositiveHardTrimCounts is the CR-04 regression test: a
// negative removed count must not reach the metrics (a prometheus counter panics
// on a negative Add, and the trimmer runs without a recover).
func TestTrimmerIgnoresNonPositiveHardTrimCounts(t *testing.T) {
	rec := &trimMetricsRecorder{}
	tr, err := NewTrimmer(negativeTrimBuffer{NewMemory(1, "g")}, TrimmerConfig{HardCap: 10, Metrics: rec})
	require.NoError(t, err)
	require.NoError(t, tr.TrimOnce(context.Background()))
	require.Equal(t, 1, rec.trims)
	require.Empty(t, rec.hard, "non-positive hard trim counts must not be reported")
}
