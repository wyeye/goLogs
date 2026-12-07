package buffer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/redisx"
)

// hotSplitRedisPrefix is this task's isolated Redis namespace (COMMON.md §3);
// every test adds a unique suffix so a missed key can never leak into the next
// test.
const hotSplitRedisPrefix = "golog:test:perfr2:"

// hotSplitFixture is one test's Redis namespace plus a raw client to inspect the
// streams directly.
type hotSplitFixture struct {
	prefix string
	keys   redisx.Keys
	raw    redis.UniversalClient
}

// newHotSplitFixture connects to the dev Redis under a fresh suffix and removes
// every key of the fixture when the test ends.
func newHotSplitFixture(t *testing.T) *hotSplitFixture {
	t.Helper()
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set")
	}
	prefix := fmt.Sprintf("%s%d:", hotSplitRedisPrefix, time.Now().UnixNano())
	c := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		iter := c.Scan(cctx, 0, prefix+"*", 200).Iterator()
		for iter.Next(cctx) {
			_ = c.Del(cctx, iter.Val()).Err()
		}
		_ = c.Close()
	})
	return &hotSplitFixture{prefix: prefix, keys: redisx.NewKeys(prefix), raw: c}
}

// key returns the Redis key of one stream of a partition.
func (f *hotSplitFixture) key(stream string, partition int) string {
	return streamKey(f.keys, stream, partition)
}

// buffer builds a Redis-backed buffer of the fixture. mutate adapts the config;
// wrap adapts the client (used to record/break commands).
func (f *hotSplitFixture) buffer(t *testing.T, mutate func(*Config), wrap func(redis.UniversalClient) redis.UniversalClient) Buffer {
	t.Helper()
	cfg := Config{Partitions: 1, Groups: []string{GroupChunker, GroupIndexer}}
	if mutate != nil {
		mutate(&cfg)
	}
	var uc redis.UniversalClient = f.raw
	if wrap != nil {
		uc = wrap(f.raw)
	}
	b, err := NewRedis(uc, f.keys, cfg)
	require.NoError(t, err)
	return b
}

// hotEntry is an entry with n total records of which the first hotCount are hot.
func hotEntry(i, count, hotCount int) Entry {
	var payload, hot bytes.Buffer
	for j := 0; j < count; j++ {
		line := fmt.Sprintf("{\"n\":%d,\"j\":%d}\n", i, j)
		payload.WriteString(line)
		if j < hotCount {
			hot.WriteString(line)
		}
	}
	return Entry{
		Kind: KindLog, Service: "svc", RecvUS: int64(1000 + i), Count: count,
		Payload: payload.Bytes(), HotCount: hotCount, HotPayload: hot.Bytes(),
	}
}

// TestStreamKeyHashTag: both streams of a partition share one Redis Cluster hash
// tag, and the tag contains the partition so different partitions stay in
// different slots.
func TestStreamKeyHashTag(t *testing.T) {
	k := redisx.NewKeys("golog:test:perfr2:")
	full := streamKey(k, StreamBuf, 7)
	hot := streamKey(k, StreamHot, 7)
	require.Equal(t, "golog:test:perfr2:buf:{7}", full)
	require.Equal(t, "golog:test:perfr2:hot:{7}", hot)
	require.Equal(t, "7", clusterSlotTag(full))
	require.Equal(t, clusterSlotTag(full), clusterSlotTag(hot),
		"the two streams of a partition must hash to the same Redis Cluster slot")
	require.NotEqual(t, clusterSlotTag(streamKey(k, StreamBuf, 8)), clusterSlotTag(full))
}

// clusterSlotTag returns the hash tag of a key, i.e. the text between the first
// '{' and the first '}' after it.
func clusterSlotTag(key string) string {
	start := strings.IndexByte(key, '{')
	if start < 0 {
		return ""
	}
	rest := key[start+1:]
	end := strings.IndexByte(rest, '}')
	if end < 0 {
		return ""
	}
	return rest[:end]
}

// TestStreamKeysAreBuiltInOnePlace guards the hash-tag invariant mechanically:
// every stream key of the package goes through streamKey(), so no code path can
// build an untagged key (which would silently split a partition across cluster
// slots and break the hot-split transaction).
func TestStreamKeysAreBuiltInOnePlace(t *testing.T) {
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	markers := []string{`Join("buf"`, `Join("hot"`, `"buf:"`, `"hot:"`}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		require.NoError(t, err)
		for _, marker := range markers {
			if bytes.Contains(src, []byte(marker)) {
				t.Errorf("%s contains %s: stream keys must only be built by streamKey() in buffer.go", name, marker)
			}
		}
	}
}

// TestRedisHotSplitAppendAndConsume: the chunker reads the full entry from
// buf:{p}, the indexer only the hot subset from hot:{p}, with matching ids and
// count/fields.
func TestRedisHotSplitAppendAndConsume(t *testing.T) {
	ctx := context.Background()
	f := newHotSplitFixture(t)
	b := f.buffer(t, func(c *Config) { c.HotSplit = true }, nil)
	id, err := b.Append(ctx, 0, hotEntry(1, 4, 2))
	require.NoError(t, err)

	ck, err := b.NewConsumer(GroupChunker, 0, "ck")
	require.NoError(t, err)
	full := readAll(t, ck, 1, 3*time.Second)
	require.Len(t, full, 1)
	require.Equal(t, id, full[0].ID)
	require.Equal(t, 4, full[0].Count)
	require.Len(t, strings.Split(strings.TrimSuffix(string(full[0].Payload), "\n"), "\n"), 4)

	ix, err := b.NewConsumer(GroupIndexer, 0, "ix")
	require.NoError(t, err)
	hot := readAll(t, ix, 1, 3*time.Second)
	require.Len(t, hot, 1)
	require.Equal(t, 2, hot[0].Count, "the indexer sees only the hot subset")
	lines := strings.Split(strings.TrimSuffix(string(hot[0].Payload), "\n"), "\n")
	require.Len(t, lines, 2)
	require.Equal(t, `{"n":1,"j":0}`, lines[0])
	require.Equal(t, `{"n":1,"j":1}`, lines[1])
	require.Equal(t, "svc", hot[0].Service)
	require.Equal(t, int64(1001), hot[0].RecvUS)

	st, err := b.Stats(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), st.Partitions[0].Len, "backpressure measures the full stream")
	require.Equal(t, int64(1), st.Partitions[0].Streams[StreamBuf].Len)
	require.Equal(t, int64(1), st.Partitions[0].Streams[StreamHot].Len)
	require.Contains(t, st.Partitions[0].Streams[StreamBuf].Groups, GroupChunker)
	require.NotContains(t, st.Partitions[0].Streams[StreamBuf].Groups, GroupIndexer)
	require.Contains(t, st.Partitions[0].Streams[StreamHot].Groups, GroupIndexer)
}

// TestRedisHotSplitEntryWithoutHotRows: an entry with no hot records is written
// to the full stream only - no empty hot entry, no second XADD.
func TestRedisHotSplitEntryWithoutHotRows(t *testing.T) {
	ctx := context.Background()
	f := newHotSplitFixture(t)
	rec := &recordingClient{}
	b := f.buffer(t, func(c *Config) { c.HotSplit = true }, rec.wrap)
	_, err := b.Append(ctx, 0, hotEntry(1, 3, 0))
	require.NoError(t, err)
	require.Equal(t, []string{f.key(StreamBuf, 0)}, rec.appendStreams(),
		"only the full stream is written")
	require.Zero(t, rec.txPipelines(), "no transaction is needed when the entry has no hot subset")

	require.EqualValues(t, 1, f.raw.XLen(ctx, f.key(StreamBuf, 0)).Val())
	require.EqualValues(t, 0, f.raw.XLen(ctx, f.key(StreamHot, 0)).Val())
}

// TestRedisHotSplitUsesOneTransaction: the full entry and its hot subset are
// written by a single MULTI/EXEC, so the two streams cannot diverge.
func TestRedisHotSplitUsesOneTransaction(t *testing.T) {
	ctx := context.Background()
	f := newHotSplitFixture(t)
	rec := &recordingClient{}
	b := f.buffer(t, func(c *Config) { c.HotSplit = true }, rec.wrap)
	_, err := b.Append(ctx, 0, hotEntry(1, 3, 2))
	require.NoError(t, err)
	require.Equal(t, 1, rec.txPipelines(), "both XADDs must go through one TxPipeline")
	require.Equal(t, []string{f.key(StreamBuf, 0), f.key(StreamHot, 0)},
		rec.appendStreams(), "the full stream first, then the hot stream, in one transaction")
}

// TestRedisHotSplitTransactionFailureWritesNothing simulates a lost connection
// during EXEC: neither stream may keep the entry, and Append must return the
// error so the collector answers 503 and the SDK retries.
func TestRedisHotSplitTransactionFailureWritesNothing(t *testing.T) {
	ctx := context.Background()
	f := newHotSplitFixture(t)
	rec := &recordingClient{failTx: true}
	b := f.buffer(t, func(c *Config) { c.HotSplit = true }, rec.wrap)
	_, err := b.Append(ctx, 0, hotEntry(1, 3, 2))
	require.Error(t, err)
	require.Contains(t, err.Error(), "hot split")

	require.EqualValues(t, 0, f.raw.XLen(ctx, f.key(StreamBuf, 0)).Val())
	require.EqualValues(t, 0, f.raw.XLen(ctx, f.key(StreamHot, 0)).Val())
}

// TestRedisHotSplitOffIgnoresHotPayload: with the switch off the buffer behaves
// exactly like before (one XADD, HotPayload ignored).
func TestRedisHotSplitOffIgnoresHotPayload(t *testing.T) {
	ctx := context.Background()
	f := newHotSplitFixture(t)
	rec := &recordingClient{}
	b := f.buffer(t, nil, rec.wrap)
	_, err := b.Append(ctx, 0, hotEntry(1, 3, 2))
	require.NoError(t, err)
	require.Len(t, rec.appendStreams(), 1, "one XADD, no transaction")
	require.Zero(t, rec.txPipelines())

	ck, err := b.NewConsumer(GroupChunker, 0, "ck")
	require.NoError(t, err)
	full := readAll(t, ck, 1, 3*time.Second)
	require.Len(t, full, 1)
	require.Equal(t, 3, full[0].Count, "the full payload is written even though HotPayload was set")

	// The indexer group reads the full stream when the split is off.
	ix, err := b.NewConsumer(GroupIndexer, 0, "ix")
	require.NoError(t, err)
	all := readAll(t, ix, 1, 3*time.Second)
	require.Len(t, all, 1)
	require.Equal(t, 3, all[0].Count)

	st, err := b.Stats(ctx)
	require.NoError(t, err)
	_, hasHot := st.Partitions[0].Stream(StreamHot)
	require.False(t, hasHot, "no hot stream exists with the split off")
	require.Empty(t, st.ModeSwitch)
}

// TestRedisHotSplitCompressed writes both streams with the R1 zstd codec and
// reads them back decompressed.
func TestRedisHotSplitCompressed(t *testing.T) {
	ctx := context.Background()
	f := newHotSplitFixture(t)
	b := f.buffer(t, func(c *Config) {
		c.HotSplit = true
		c.Compression = CompressionZstd
		c.CompressMinBytes = 1 // the test payloads are tiny
	}, nil)
	in := hotEntry(1, 40, 5)
	_, err := b.Append(ctx, 0, in)
	require.NoError(t, err)

	for _, stream := range []string{StreamBuf, StreamHot} {
		msgs, err := f.raw.XRange(ctx, f.key(stream, 0), "-", "+").Result()
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		require.Equal(t, CodecZstd, fmt.Sprint(msgs[0].Values[fieldCodec]), "stream %s must be stored compressed", stream)
	}

	ck, err := b.NewConsumer(GroupChunker, 0, "ck")
	require.NoError(t, err)
	require.Equal(t, in.Payload, readAll(t, ck, 1, 3*time.Second)[0].Payload)
	ix, err := b.NewConsumer(GroupIndexer, 0, "ix")
	require.NoError(t, err)
	require.Equal(t, in.HotPayload, readAll(t, ix, 1, 3*time.Second)[0].Payload)
}

// TestRedisHotSplitModeSwitchGuard covers both directions of the guard, the
// retirement of a drained legacy group and the remediation text.
func TestRedisHotSplitModeSwitchGuard(t *testing.T) {
	ctx := context.Background()
	f := newHotSplitFixture(t)
	// Mode A (split off): the indexer group of the full stream still has work.
	off := f.buffer(t, nil, nil)
	for i := 0; i < 2; i++ {
		_, err := off.Append(ctx, 0, hotEntry(i, 2, 1))
		require.NoError(t, err)
	}
	ix, err := off.NewConsumer(GroupIndexer, 0, "ix")
	require.NoError(t, err)
	got := readAll(t, ix, 2, 3*time.Second)
	require.Len(t, got, 2) // delivered but deliberately not acknowledged

	// Switching the split on must refuse to start the indexer: the pending entries
	// on buf: would never be indexed.
	on := f.buffer(t, func(c *Config) { c.HotSplit = true }, nil)
	_, err = on.NewConsumer(GroupIndexer, 0, "ix")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrStreamModeSwitch)
	require.Contains(t, err.Error(), "pending")
	require.Contains(t, err.Error(), "docs/operations.md", "the error must carry the drain procedure")
	st, err := on.Stats(ctx)
	require.NoError(t, err)
	require.Len(t, st.ModeSwitch, 1)
	require.Equal(t, StreamBuf, st.ModeSwitch[0].Stream)
	require.EqualValues(t, 2, st.ModeSwitch[0].Pending)

	// An undelivered (lagging) entry blocks the switch just as a pending one does.
	require.NoError(t, ix.Ack(ctx, got[0].ID, got[1].ID))
	_, err = off.Append(ctx, 0, hotEntry(7, 2, 1))
	require.NoError(t, err)
	_, err = on.NewConsumer(GroupIndexer, 0, "ix-lag")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrStreamModeSwitch)
	require.Contains(t, err.Error(), "lag=1")

	// Fully drained: the switch succeeds and the vestigial group is retired, so
	// the new mode's entries cannot make it lag again.
	lagging := readAll(t, ix, 1, 3*time.Second)
	require.Len(t, lagging, 1)
	require.NoError(t, ix.Ack(ctx, lagging[0].ID))
	_, err = on.NewConsumer(GroupIndexer, 0, "ix2")
	require.NoError(t, err, "a drained legacy group must not block the switch")
	groups, err := f.raw.XInfoGroups(ctx, f.key(StreamBuf, 0)).Result()
	require.NoError(t, err)
	for _, g := range groups {
		require.NotEqual(t, GroupIndexer, g.Name, "the drained legacy group must be retired")
	}
	st, err = on.Stats(ctx)
	require.NoError(t, err)
	require.Empty(t, st.ModeSwitch)

	// Mode B (split on): write through the hot stream, leave it pending.
	_, err = on.Append(ctx, 0, hotEntry(2, 2, 1))
	require.NoError(t, err)
	onIx, err := on.NewConsumer(GroupIndexer, 0, "ix3")
	require.NoError(t, err)
	hotGot := readAll(t, onIx, 1, 3*time.Second)
	require.Len(t, hotGot, 1) // delivered but deliberately not acknowledged
	st, err = on.Stats(ctx)
	require.NoError(t, err)
	require.Empty(t, st.ModeSwitch, "entries of the active mode are not a mode switch")

	// Switching the split off must refuse to start the indexer as well: the
	// pending entry lives on hot: and would be orphaned.
	_, err = off.NewConsumer(GroupIndexer, 0, "ix4")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrStreamModeSwitch)
	require.Contains(t, err.Error(), f.key(StreamHot, 0))

	// The chunker is never blocked by the guard.
	_, err = off.NewConsumer(GroupChunker, 0, "ck")
	require.NoError(t, err)

	// Draining the hot group clears it in that direction too (and retires it).
	require.NoError(t, onIx.Ack(ctx, hotGot[0].ID))
	_, err = off.NewConsumer(GroupIndexer, 0, "ix6")
	require.NoError(t, err)

	// Sanity: the hot stream really exists in Redis under its tagged key.
	require.EqualValues(t, 1, f.raw.XLen(ctx, f.key(StreamHot, 0)).Val())
}

// TestRedisHotSplitTrimFloors is the point of the split: a stuck indexer no
// longer pins the full stream in Redis, and a stuck chunker keeps it.
func TestRedisHotSplitTrimFloors(t *testing.T) {
	ctx := context.Background()
	f := newHotSplitFixture(t)
	b := f.buffer(t, func(c *Config) { c.HotSplit = true }, nil)
	for i := 0; i < 4; i++ {
		_, err := b.Append(ctx, 0, hotEntry(i, 2, 1))
		require.NoError(t, err)
	}
	chunker, err := b.NewConsumer(GroupChunker, 0, "ck")
	require.NoError(t, err)
	indexer, err := b.NewConsumer(GroupIndexer, 0, "ix")
	require.NoError(t, err)

	lengths := func() (full, hot int64) {
		st, err := b.Stats(ctx)
		require.NoError(t, err)
		return st.Partitions[0].Streams[StreamBuf].Len, st.Partitions[0].Streams[StreamHot].Len
	}

	// The indexer is stuck (never reads), the chunker is up to date.
	ckEntries := readAll(t, chunker, 4, 3*time.Second)
	require.Len(t, ckEntries, 4)
	ids := make([]string, 0, len(ckEntries))
	for _, e := range ckEntries {
		ids = append(ids, e.ID)
	}
	require.NoError(t, chunker.Ack(ctx, ids...))
	require.NoError(t, b.Trim(ctx, GroupChunker, GroupIndexer))
	full, hot := lengths()
	require.Zero(t, full, "a stuck indexer must not pin the full stream any more")
	require.EqualValues(t, 4, hot, "the indexer has not read anything: its stream keeps everything")

	// The indexer catches up; the chunker is now stuck (nothing new acked by it).
	hotEntries := readAll(t, indexer, 4, 3*time.Second)
	require.Len(t, hotEntries, 4)
	hotIDs := make([]string, 0, len(hotEntries))
	for _, e := range hotEntries {
		hotIDs = append(hotIDs, e.ID)
	}
	require.NoError(t, indexer.Ack(ctx, hotIDs...))

	// New entries the chunker has not read yet: the full stream must keep them
	// while the (already caught up) hot stream is trimmed away.
	_, err = b.Append(ctx, 0, hotEntry(9, 2, 1))
	require.NoError(t, err)
	restIx := readAll(t, indexer, 1, 3*time.Second)
	require.Len(t, restIx, 1)
	require.NoError(t, indexer.Ack(ctx, restIx[0].ID))
	require.NoError(t, b.Trim(ctx, GroupChunker, GroupIndexer))
	full, hot = lengths()
	require.EqualValues(t, 1, full, "the full stream is trimmed by the chunker floor only")
	require.Zero(t, hot, "the hot stream is trimmed by the indexer floor only")

	// Both groups catch up: everything goes away.
	restCk := readAll(t, chunker, 1, 3*time.Second)
	require.Len(t, restCk, 1)
	require.NoError(t, chunker.Ack(ctx, restCk[0].ID))
	require.NoError(t, b.Trim(ctx, GroupChunker, GroupIndexer))
	full, hot = lengths()
	require.Zero(t, full)
	require.Zero(t, hot)
}

// TestRedisHotSplitTrimHardPerStream: the emergency cap applies to both streams,
// the hot stream with its own (proportionally smaller) cap.
func TestRedisHotSplitTrimHardPerStream(t *testing.T) {
	ctx := context.Background()
	f := newHotSplitFixture(t)
	b := f.buffer(t, func(c *Config) {
		c.HotSplit = true
		c.HotMaxLenApprox = 1
	}, nil)
	for i := 0; i < 5; i++ {
		_, err := b.Append(ctx, 0, hotEntry(i, 2, 1))
		require.NoError(t, err)
	}
	dropped, unacked, err := b.TrimHard(ctx, 3)
	require.NoError(t, err)
	require.Zero(t, unacked)
	require.EqualValues(t, 2+4, dropped, "2 removed from the full stream (5->3) and 4 from the hot stream (5->1)")
	st, err := b.Stats(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 3, st.Partitions[0].Streams[StreamBuf].Len)
	require.EqualValues(t, 1, st.Partitions[0].Streams[StreamHot].Len)

	// Default (HotMaxLenApprox unset) caps the hot stream at maxEntries as well.
	b2 := f.buffer(t, func(c *Config) { c.HotSplit = true }, nil)
	for i := 0; i < 4; i++ {
		_, err := b2.Append(ctx, 0, hotEntry(i, 2, 1))
		require.NoError(t, err)
	}
	_, _, err = b2.TrimHard(ctx, 2)
	require.NoError(t, err)
	st, err = b2.Stats(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, st.Partitions[0].Streams[StreamBuf].Len)
	require.EqualValues(t, 2, st.Partitions[0].Streams[StreamHot].Len)
}

// TestRedisHotSplitTrimConcurrentPartitionsErrorHandling: partition trims run in
// parallel; the first error is returned and the other partitions' trims still
// ran (idempotent, no panic under -race).
func TestRedisHotSplitTrimConcurrentPartitionsErrorHandling(t *testing.T) {
	ctx := context.Background()
	f := newHotSplitFixture(t)
	b := f.buffer(t, func(c *Config) {
		c.HotSplit = true
		c.Partitions = 8
	}, nil)
	for p := 0; p < 8; p++ {
		_, err := b.Append(ctx, p, hotEntry(p, 2, 1))
		require.NoError(t, err)
	}
	// No group has read anything: nothing may be trimmed, and the concurrent
	// cycle must be clean.
	require.NoError(t, b.Trim(ctx, GroupChunker, GroupIndexer))
	st, err := b.Stats(ctx)
	require.NoError(t, err)
	for _, p := range st.Partitions {
		require.EqualValues(t, 1, p.Len)
	}
	// A cancelled context surfaces as an error instead of hanging.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	require.Error(t, b.Trim(cancelled, GroupChunker, GroupIndexer))
}

// recordingClient records XADD commands and TxPipeline usage; failTx makes every
// transaction fail (a lost connection during EXEC).
type recordingClient struct {
	mu      sync.Mutex
	streams []string
	txs     int
	failTx  bool
}

// wrap returns c as a UniversalClient that records what the buffer does.
func (c *recordingClient) wrap(inner redis.UniversalClient) redis.UniversalClient {
	return &recordingUniversal{UniversalClient: inner, rec: c}
}

func (c *recordingClient) appendStreams() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.streams...)
}

func (c *recordingClient) txPipelines() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.txs
}

func (c *recordingClient) recordAdd(stream string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.streams = append(c.streams, stream)
}

// recordingUniversal embeds the real client so only the two methods the buffer
// uses are intercepted.
type recordingUniversal struct {
	redis.UniversalClient
	rec *recordingClient
}

func (r *recordingUniversal) XAdd(ctx context.Context, args *redis.XAddArgs) *redis.StringCmd {
	r.rec.recordAdd(args.Stream)
	return r.UniversalClient.XAdd(ctx, args)
}

func (r *recordingUniversal) TxPipeline() redis.Pipeliner {
	r.rec.mu.Lock()
	r.rec.txs++
	r.rec.mu.Unlock()
	return &recordingPipeliner{Pipeliner: r.UniversalClient.TxPipeline(), rec: r.rec}
}

// recordingPipeliner records the XADDs of a transaction and can make Exec fail.
type recordingPipeliner struct {
	redis.Pipeliner
	rec *recordingClient
}

func (p *recordingPipeliner) XAdd(ctx context.Context, args *redis.XAddArgs) *redis.StringCmd {
	p.rec.recordAdd(args.Stream)
	return p.Pipeliner.XAdd(ctx, args)
}

func (p *recordingPipeliner) Exec(ctx context.Context) ([]redis.Cmder, error) {
	if p.rec.failTx {
		return nil, errors.New("simulated connection loss during EXEC")
	}
	return p.Pipeliner.Exec(ctx)
}

// TestHotSplitMemoryFakeIndexerSeesOnlyHotSubset: the in-memory fake models the
// split for consumer unit tests.
func TestHotSplitMemoryFakeIndexerSeesOnlyHotSubset(t *testing.T) {
	ctx := context.Background()
	m, err := NewMemoryWithConfig(Config{Partitions: 1, HotSplit: true, Groups: []string{GroupChunker, GroupIndexer}})
	require.NoError(t, err)
	in := hotEntry(1, 4, 2)
	_, err = m.Append(ctx, 0, in)
	require.NoError(t, err)
	ck, err := m.NewConsumer(GroupChunker, 0, "ck")
	require.NoError(t, err)
	require.Equal(t, in.Payload, readAll(t, ck, 1, time.Second)[0].Payload)
	ix, err := m.NewConsumer(GroupIndexer, 0, "ix")
	require.NoError(t, err)
	hot := readAll(t, ix, 1, time.Second)[0]
	require.Equal(t, 2, hot.Count)
	require.Equal(t, in.HotPayload, hot.Payload)
}
