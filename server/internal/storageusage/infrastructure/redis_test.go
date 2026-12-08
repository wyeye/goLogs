package infrastructure

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
)

func TestInfoParsing(t *testing.T) {
	section := "# Memory\r\nused_memory:1048576\r\nused_memory_rss:2097152\r\nmaxmemory:0\r\n"
	require.EqualValues(t, 1048576, infoInt(section, "used_memory"))
	require.EqualValues(t, 2097152, infoInt(section, "used_memory_rss"))
	require.EqualValues(t, 0, infoInt(section, "maxmemory"))
	require.EqualValues(t, 0, infoInt(section, "absent"))
	// used_memory must not match used_memory_rss by prefix.
	require.EqualValues(t, 0, infoInt("used_memory_rss:5\n", "used_memory"))

	ks := "# Keyspace\r\ndb0:keys=12,expires=3,avg_ttl=100\r\ndb2:keys=8,expires=0,avg_ttl=0\r\n"
	require.EqualValues(t, 20, keyspaceKeys(ks))
	require.EqualValues(t, 0, keyspaceKeys("# Keyspace\r\n"))
}

func TestNewRedisRequiresClient(t *testing.T) {
	_, err := NewRedis(nil, nil)
	require.Error(t, err)
}

// cmdRecorder records the name of every command the client sends.
type cmdRecorder struct {
	mu   sync.Mutex
	cmds []string
}

func (r *cmdRecorder) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (r *cmdRecorder) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		r.mu.Lock()
		r.cmds = append(r.cmds, strings.ToLower(cmd.Name()))
		r.mu.Unlock()
		return next(ctx, cmd)
	}
}

func (r *cmdRecorder) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		r.mu.Lock()
		for _, c := range cmds {
			r.cmds = append(r.cmds, strings.ToLower(c.Name()))
		}
		r.mu.Unlock()
		return next(ctx, cmds)
	}
}

func TestIntegrationRedisUsage(t *testing.T) {
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set")
	}
	ctx := context.Background()
	c := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = c.Close() })
	rec := &cmdRecorder{}
	c.AddHook(rec)

	keys := redisx.NewKeys(fmt.Sprintf("golog:test:storageusage:%d:", time.Now().UnixNano()))
	refs := buffer.StreamRefs(keys, 2)
	require.Len(t, refs, 4) // buf and hot of two partitions
	t.Cleanup(func() {
		for _, r := range refs { // known keys only, no SCAN
			c.Del(ctx, r.Key)
		}
	})
	// Fill buf:{0} with entries; the other three streams stay absent.
	payload := strings.Repeat("x", 1024)
	for i := 0; i < 50; i++ {
		require.NoError(t, c.XAdd(ctx, &redis.XAddArgs{
			Stream: refs[0].Key, Values: map[string]any{"p": payload},
		}).Err())
	}

	r, err := NewRedis(c, refs)
	require.NoError(t, err)
	rec.mu.Lock()
	rec.cmds = nil
	rec.mu.Unlock()

	mem, err := r.Memory(ctx)
	require.NoError(t, err)
	require.Positive(t, mem.UsedBytes)
	require.Positive(t, mem.Keys)

	streams, err := r.Streams(ctx)
	require.NoError(t, err)
	require.Len(t, streams, 1, "absent streams are skipped")
	require.Equal(t, "buf", streams[0].Stream)
	require.Equal(t, 0, streams[0].Partition)
	require.EqualValues(t, 50, streams[0].Entries)
	require.Greater(t, streams[0].Bytes, int64(50*1024), "payload bytes are counted")

	rec.mu.Lock()
	defer rec.mu.Unlock()
	require.NotEmpty(t, rec.cmds)
	for _, cmd := range rec.cmds {
		require.NotContains(t, []string{"keys", "scan", "sscan", "hscan", "zscan", "flushall", "flushdb"}, cmd,
			"the keyspace must never be enumerated")
	}
}
