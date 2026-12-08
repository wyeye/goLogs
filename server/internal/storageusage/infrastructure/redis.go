package infrastructure

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/storageusage/application"
)

// Redis implements application.Redis. It only runs O(1) or per-known-key
// commands: INFO, XLEN and MEMORY USAGE on the buffer stream keys, which are
// computed from the naming scheme. It never uses KEYS or SCAN, which walk the
// whole keyspace of a (possibly shared and large) instance.
type Redis struct {
	c       redis.UniversalClient
	streams []buffer.StreamRef
}

var _ application.Redis = (*Redis)(nil)

// NewRedis returns the reader. streams are the buffer stream keys to measure
// (buffer.StreamRefs); nil measures instance memory only.
func NewRedis(c redis.UniversalClient, streams []buffer.StreamRef) (*Redis, error) {
	if c == nil {
		return nil, errors.New("storageusage: nil redis client")
	}
	return &Redis{c: c, streams: streams}, nil
}

// Memory implements application.Redis. On a Redis Cluster the figures are summed
// over the masters.
func (r *Redis) Memory(ctx context.Context) (application.RedisMemory, error) {
	mem, err := r.info(ctx, "memory")
	if err != nil {
		return application.RedisMemory{}, fmt.Errorf("info memory: %w", err)
	}
	ks, err := r.info(ctx, "keyspace")
	if err != nil {
		return application.RedisMemory{}, fmt.Errorf("info keyspace: %w", err)
	}
	var out application.RedisMemory
	for _, section := range mem {
		out.UsedBytes += infoInt(section, "used_memory")
		out.RSSBytes += infoInt(section, "used_memory_rss")
		out.PeakBytes += infoInt(section, "used_memory_peak")
		out.MaxBytes += infoInt(section, "maxmemory")
	}
	for _, section := range ks {
		out.Keys += keyspaceKeys(section)
	}
	return out, nil
}

// Streams implements application.Redis.
func (r *Redis) Streams(ctx context.Context) ([]application.StreamStat, error) {
	var out []application.StreamStat
	for _, ref := range r.streams {
		n, err := r.c.XLen(ctx, ref.Key).Result()
		if err != nil {
			return nil, fmt.Errorf("xlen %s: %w", ref.Key, err)
		}
		if n == 0 {
			// Missing (e.g. no hot stream without hot_split) or empty: it
			// holds no data worth a MEMORY USAGE round trip.
			continue
		}
		// MEMORY USAGE samples a few stream nodes (Redis default SAMPLES 5) and
		// extrapolates, so it stays cheap on a large stream; SAMPLES 0 would walk
		// every node.
		b, err := r.c.MemoryUsage(ctx, ref.Key).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
			}
			return nil, fmt.Errorf("memory usage %s: %w", ref.Key, err)
		}
		out = append(out, application.StreamStat{
			Stream: ref.Stream, Partition: ref.Partition, Entries: n, Bytes: b,
		})
	}
	return out, nil
}

// info returns the INFO <section> text of the instance, or of every master of a
// cluster.
func (r *Redis) info(ctx context.Context, section string) ([]string, error) {
	if cc, ok := r.c.(*redis.ClusterClient); ok {
		var (
			mu  sync.Mutex
			out []string
		)
		err := cc.ForEachMaster(ctx, func(ctx context.Context, n *redis.Client) error {
			s, err := n.Info(ctx, section).Result()
			if err != nil {
				return err
			}
			mu.Lock()
			out = append(out, s)
			mu.Unlock()
			return nil
		})
		return out, err
	}
	s, err := r.c.Info(ctx, section).Result()
	if err != nil {
		return nil, err
	}
	return []string{s}, nil
}

// infoInt returns the integer value of key in an INFO section (0 when absent).
func infoInt(section, key string) int64 {
	for _, line := range strings.Split(section, "\n") {
		k, v, ok := strings.Cut(strings.TrimSpace(line), ":")
		if ok && k == key {
			n, _ := strconv.ParseInt(v, 10, 64)
			return n
		}
	}
	return 0
}

// keyspaceKeys sums keys= over the "dbN:keys=..,expires=.." lines.
func keyspaceKeys(section string) int64 {
	var total int64
	for _, line := range strings.Split(section, "\n") {
		name, rest, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok || !strings.HasPrefix(name, "db") {
			continue
		}
		for _, kv := range strings.Split(rest, ",") {
			if v, ok := strings.CutPrefix(kv, "keys="); ok {
				n, _ := strconv.ParseInt(v, 10, 64)
				total += n
			}
		}
	}
	return total
}
