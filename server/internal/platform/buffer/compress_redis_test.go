package buffer

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/redisx"
)

// perfR1RedisPrefix is this task's isolated Redis namespace (PERF-COMMON).
const perfR1RedisPrefix = "golog:test:perfr1:"

// newPerfR1Buffer builds a Redis-backed buffer in the task's namespace and
// removes every key when the test ends. Compression tests skip without
// GOLOG_TEST_REDIS_ADDR.
func newPerfR1Buffer(t *testing.T, cfg Config) (Buffer, redis.UniversalClient, redisx.Keys) {
	t.Helper()
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set; skipping the Redis compression test")
	}
	c := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
	prefix := fmt.Sprintf("%s%s:%d:", perfR1RedisPrefix, sanitizeRedisName(t.Name()), time.Now().UnixNano())
	k := redisx.NewKeys(prefix)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		iter := c.Scan(ctx, 0, prefix+"*", 200).Iterator()
		for iter.Next(ctx) {
			c.Del(ctx, iter.Val())
		}
		_ = c.Close()
	})
	if cfg.Partitions == 0 {
		cfg.Partitions = 1
	}
	if len(cfg.Groups) == 0 {
		cfg.Groups = []string{"g"}
	}
	b, err := NewRedis(c, k, cfg)
	require.NoError(t, err)
	return b, c, k
}

func sanitizeRedisName(name string) string {
	return strings.NewReplacer("/", "_", " ", "_").Replace(name)
}

func zstdTestConfig(metrics PayloadMetrics) Config {
	return Config{
		Partitions:       1,
		Groups:           []string{"g"},
		Compression:      CompressionZstd,
		CompressMinBytes: DefaultCompressMinBytes,
		ZstdLevel:        1,
		Metrics:          metrics,
	}
}

func readEntries(t *testing.T, c Consumer, want int, within time.Duration) []Entry {
	t.Helper()
	var out []Entry
	deadline := time.Now().Add(within)
	for len(out) < want && time.Now().Before(deadline) {
		es, err := c.Read(context.Background(), want-len(out), 100*time.Millisecond)
		require.NoError(t, err)
		out = append(out, es...)
	}
	return out
}

// TestRedisCompressionRoundTrip is the required size matrix over a real Redis
// stream: raw below the threshold, zstd above it, exact bytes back for every
// size, and the on-wire fields (codec, rawlen) as documented.
func TestRedisCompressionRoundTrip(t *testing.T) {
	b, c, k := newPerfR1Buffer(t, zstdTestConfig(nil))
	ctx := context.Background()
	stream := streamKey(k, StreamBuf, 0)

	sizes := []int{0, 1, 4095, 4096, 100 << 10, 256 << 10}
	if os.Getenv("GOLOG_TEST_LARGE") == "1" {
		sizes = append(sizes, MaxEntryBytes-1024) // near the 4MiB raw limit
	}
	type want struct {
		id    string
		raw   []byte
		codec string
	}
	wants := make([]want, 0, len(sizes))
	for _, n := range sizes {
		raw := compressiblePayload(n)
		id, err := b.Append(ctx, 0, Entry{Kind: KindLog, Service: "svc", Count: 1, Payload: raw})
		require.NoError(t, err)
		codec := ""
		if n >= DefaultCompressMinBytes {
			codec = CodecZstd
		}
		wants = append(wants, want{id: id, raw: raw, codec: codec})
	}

	cons, err := b.NewConsumer("g", 0, "roundtrip")
	require.NoError(t, err)
	got := readEntries(t, cons, len(wants), 10*time.Second)
	require.Len(t, got, len(wants))
	for i, w := range wants {
		require.Equal(t, w.id, got[i].ID)
		require.False(t, got[i].CodecError)
		require.True(t, bytes.Equal(w.raw, got[i].Payload), "size %d must round-trip byte-for-byte", len(w.raw))
	}

	// Inspect the stored fields: the compressed sizes carry codec+rawlen and
	// fewer bytes than raw, the small ones are the pre-R1 format (no codec).
	msgs, err := c.XRange(ctx, stream, "-", "+").Result()
	require.NoError(t, err)
	require.Len(t, msgs, len(wants))
	for i, m := range msgs {
		stored := toBytes(m.Values[fieldPayload])
		codec, hasCodec := m.Values[fieldCodec]
		if wants[i].codec == "" {
			require.False(t, hasCodec, "size %d must not write a codec field", len(wants[i].raw))
			require.True(t, bytes.Equal(wants[i].raw, stored), "the small payload is stored raw")
			continue
		}
		require.True(t, hasCodec)
		require.Equal(t, CodecZstd, toString(codec))
		require.Equal(t, fmt.Sprint(len(wants[i].raw)), toString(m.Values[fieldRawLen]))
		require.Less(t, len(stored), len(wants[i].raw), "the stored frame must be smaller than raw")
	}
}

// TestRedisCompressionIncompressibleStaysRaw: random payloads are stored raw
// (no codec field), so compression never inflates an entry.
func TestRedisCompressionIncompressibleStaysRaw(t *testing.T) {
	b, c, k := newPerfR1Buffer(t, zstdTestConfig(nil))
	ctx := context.Background()
	raw := incompressiblePayload(t, 64<<10)
	id, err := b.Append(ctx, 0, Entry{Kind: KindLog, Service: "svc", Count: 1, Payload: raw})
	require.NoError(t, err)

	msgs, err := c.XRange(ctx, streamKey(k, StreamBuf, 0), id, id).Result()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.NotContains(t, msgs[0].Values, fieldCodec)
	require.Equal(t, raw, toBytes(msgs[0].Values[fieldPayload]))

	cons, err := b.NewConsumer("g", 0, "c")
	require.NoError(t, err)
	got := readEntries(t, cons, 1, 5*time.Second)
	require.Len(t, got, 1)
	require.False(t, got[0].CodecError)
	require.True(t, bytes.Equal(raw, got[0].Payload))
}

// TestRedisCompressionMixedStreamOrdering reads raw and zstd entries written in
// any order (pre-R1 entries with no codec field and post-R1 frames) and keeps
// the stream order.
func TestRedisCompressionMixedStreamOrdering(t *testing.T) {
	b, c, k := newPerfR1Buffer(t, zstdTestConfig(nil))
	ctx := context.Background()
	cons, err := b.NewConsumer("g", 0, "c")
	require.NoError(t, err)

	// A pre-R1 entry: no codec field, raw payload.
	preR1 := []byte(`{"pre":"r1"}` + "\n")
	preID, err := c.XAdd(ctx, &redis.XAddArgs{Stream: streamKey(k, StreamBuf, 0), Values: []any{
		fieldKind, int(KindLog), fieldService, "svc", fieldRecvUS, int64(1), fieldCount, 1, fieldPayload, preR1,
	}}).Result()
	require.NoError(t, err)

	type want struct {
		id  string
		raw []byte
	}
	wants := []want{{id: preID, raw: preR1}}
	for i := 0; i < 3; i++ {
		var raw []byte
		if i%2 == 0 {
			raw = compressiblePayload(8 << 10)
		} else {
			raw = []byte(`{"small":true}` + "\n") // below the compression threshold
		}
		id, err := b.Append(ctx, 0, Entry{Kind: KindLog, Service: "svc", Count: 1, Payload: raw})
		require.NoError(t, err)
		wants = append(wants, want{id: id, raw: raw})
	}

	got := readEntries(t, cons, len(wants), 10*time.Second)
	require.Len(t, got, len(wants))
	for i := range wants {
		require.Equal(t, wants[i].id, got[i].ID, "mixed raw/zstd entries keep the stream order")
		require.False(t, got[i].CodecError)
		require.True(t, bytes.Equal(wants[i].raw, got[i].Payload))
	}
}

// TestRedisCompressionXAutoClaimRecovery covers the recovery path: pending
// compressed entries left by a dead consumer are claimed via XAUTOCLAIM and
// decoded.
func TestRedisCompressionXAutoClaimRecovery(t *testing.T) {
	b, _, _ := newPerfR1Buffer(t, zstdTestConfig(nil))
	ctx := context.Background()
	type want struct {
		id  string
		raw []byte
	}
	var wants []want
	for i := 0; i < 4; i++ {
		raw := compressiblePayload(4 << 10)
		id, err := b.Append(ctx, 0, Entry{Kind: KindLog, Service: "svc", Count: 1, Payload: raw})
		require.NoError(t, err)
		wants = append(wants, want{id: id, raw: raw})
	}

	// owner-1 reads (the entries become pending for the group) and dies.
	owner1, err := b.NewConsumer("g", 0, "owner-1")
	require.NoError(t, err)
	first := readEntries(t, owner1, len(wants), 10*time.Second)
	require.Len(t, first, len(wants))
	require.NoError(t, owner1.Close())

	// owner-2 recovers them through XAUTOCLAIM and gets the decoded payloads.
	owner2, err := b.NewConsumer("g", 0, "owner-2")
	require.NoError(t, err)
	got := readEntries(t, owner2, len(wants), 10*time.Second)
	require.Len(t, got, len(wants))
	for i := range wants {
		require.Equal(t, wants[i].id, got[i].ID)
		require.False(t, got[i].CodecError)
		require.True(t, bytes.Equal(wants[i].raw, got[i].Payload))
	}
	ids := make([]string, 0, len(got))
	for _, e := range got {
		ids = append(ids, e.ID)
	}
	require.NoError(t, owner2.Ack(ctx, ids...))
}

// TestRedisCompressionMaxEntryBytesUsesRawSize pins that the 4MiB limit is
// checked against the raw payload, not the compressed frame.
func TestRedisCompressionMaxEntryBytesUsesRawSize(t *testing.T) {
	b, _, _ := newPerfR1Buffer(t, zstdTestConfig(nil))
	ctx := context.Background()
	// The check runs before any compression or copy, so this allocation stays a
	// single 4MiB zero page range (no large memcpy, COMMON §2b).
	tooBig := make([]byte, MaxEntryBytes+1)
	_, err := b.Append(ctx, 0, Entry{Kind: KindLog, Service: "svc", Count: 1, Payload: tooBig})
	require.ErrorIs(t, err, ErrEntryTooLarge)
}

// TestRedisCompressionDecodeFailures reads hand-crafted corrupt entries through
// a real stream: each is delivered with the stored bytes and CodecError set, the
// decompress-error metric is incremented, the consumer keeps working and no
// goroutine is leaked.
func TestRedisCompressionDecodeFailures(t *testing.T) {
	metrics := newPayloadMetricsRec()
	b, c, k := newPerfR1Buffer(t, zstdTestConfig(metrics))
	ctx := context.Background()
	stream := streamKey(k, StreamBuf, 0)
	cons, err := b.NewConsumer("g", 0, "c")
	require.NoError(t, err)

	// A healthy compressed entry first, so the stream and group are real.
	raw := compressiblePayload(8 << 10)
	goodID, err := b.Append(ctx, 0, Entry{Kind: KindLog, Service: "svc", Count: 1, Payload: raw})
	require.NoError(t, err)

	on := zstdCodec(t, DefaultCompressMinBytes, nil)
	compressed, codec := on.encode(raw)
	require.Equal(t, CodecZstd, codec)
	truncated := append([]byte(nil), compressed[:len(compressed)/2]...)

	type corrupt struct {
		payload []byte
		codec   string
		rawLen  string // field value; "" = omit
	}
	corrupts := []corrupt{
		{payload: truncated, codec: CodecZstd, rawLen: fmt.Sprint(len(raw))},      // truncated frame
		{payload: compressed, codec: CodecZstd, rawLen: fmt.Sprint(len(raw) + 1)}, // rawlen mismatch
		{payload: zstdBombFrame(), codec: CodecZstd, rawLen: "1024"},              // bomb
		{payload: []byte("opaque"), codec: "lz4", rawLen: "6"},                    // future codec
	}
	var corruptIDs []string
	for _, ce := range corrupts {
		values := []any{
			fieldKind, int(KindLog), fieldService, "svc", fieldRecvUS, int64(1),
			fieldCount, 1, fieldPayload, ce.payload, fieldCodec, ce.codec,
		}
		if ce.rawLen != "" {
			values = append(values, fieldRawLen, ce.rawLen)
		}
		id, err := c.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: values}).Result()
		require.NoError(t, err)
		corruptIDs = append(corruptIDs, id)
	}

	before := runtime.NumGoroutine()
	got := readEntries(t, cons, 1+len(corrupts), 10*time.Second)
	require.Len(t, got, 1+len(corrupts))
	require.Equal(t, goodID, got[0].ID)
	require.False(t, got[0].CodecError)
	require.True(t, bytes.Equal(raw, got[0].Payload))
	for i, ce := range corrupts {
		e := got[i+1]
		require.Equal(t, corruptIDs[i], e.ID)
		require.True(t, e.CodecError, "corrupt entry %d must be flagged, not dropped", i)
		require.Equal(t, ce.payload, e.Payload, "the stored bytes are preserved for the dead-letter path")
	}
	require.Equal(t, len(corrupts), metrics.failureCount(), "every decode failure is counted")
	for _, ce := range corrupts {
		require.NotZero(t, metrics.failures[ce.codec])
	}

	// The consumer keeps working: new healthy entries are still decoded.
	id, err := b.Append(ctx, 0, Entry{Kind: KindLog, Service: "svc", Count: 1, Payload: raw})
	require.NoError(t, err)
	next := readEntries(t, cons, 1, 10*time.Second)
	require.Len(t, next, 1)
	require.Equal(t, id, next[0].ID)
	require.False(t, next[0].CodecError)

	after := runtime.NumGoroutine()
	require.LessOrEqual(t, after, before+10, "decode failures must not leak goroutines")
}

// TestRedisCompressionConcurrentAppendRead runs Appends and Reads at the same
// time under -race and verifies every payload comes back byte-identical.
func TestRedisCompressionConcurrentAppendRead(t *testing.T) {
	b, _, _ := newPerfR1Buffer(t, zstdTestConfig(nil))
	ctx := context.Background()
	cons, err := b.NewConsumer("g", 0, "c")
	require.NoError(t, err)

	const producers = 4
	const perProducer = 10
	var wg sync.WaitGroup
	errs := make(chan error, producers)
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < perProducer; i++ {
				raw := compressiblePayload(4096 + p*31 + i)
				if _, err := b.Append(ctx, 0, Entry{Kind: KindLog, Service: "svc", Count: 1, Payload: raw}); err != nil {
					errs <- err
					return
				}
			}
		}(p)
	}
	appended := make(chan struct{})
	go func() { wg.Wait(); close(appended) }()

	got := make([][]byte, 0, producers*perProducer)
	deadline := time.Now().Add(20 * time.Second)
	for len(got) < producers*perProducer && time.Now().Before(deadline) {
		es, err := cons.Read(ctx, 16, 100*time.Millisecond)
		require.NoError(t, err)
		for _, e := range es {
			require.False(t, e.CodecError)
			got = append(got, e.Payload)
		}
		if len(es) > 0 {
			ids := make([]string, 0, len(es))
			for _, e := range es {
				ids = append(ids, e.ID)
			}
			require.NoError(t, cons.Ack(ctx, ids...))
		}
	}
	<-appended
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Len(t, got, producers*perProducer, "every concurrent entry is delivered")
	seen := make(map[string]bool, len(got))
	for _, p := range got {
		seen[string(p)] = true
	}
	for p := 0; p < producers; p++ {
		for i := 0; i < perProducer; i++ {
			raw := compressiblePayload(4096 + p*31 + i)
			require.True(t, seen[string(raw)], "payload of producer %d entry %d must round-trip", p, i)
		}
	}
}
