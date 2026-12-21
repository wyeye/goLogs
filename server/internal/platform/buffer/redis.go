package buffer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/wyeye/goLogs/server/internal/platform/redisx"
)

// noBlock tells go-redis to omit the BLOCK argument (a negative duration).
const noBlock = time.Duration(-1)

// Stream entry field names. They are part of the on-the-wire format
// (docs/architecture.md §3.1) and must not change.
const (
	fieldKind    = "k"
	fieldService = "s"
	fieldRecvUS  = "r"
	fieldCount   = "c"
	fieldPayload = "d"
	// fieldCodec and fieldRawLen are optional (R1 payload compression): absent
	// or "raw" means d is the raw NDJSON, "zstd" means d is a zstd frame and
	// fieldRawLen is the decompressed byte length.
	fieldCodec  = "codec"
	fieldRawLen = "rawlen"
)

// partitionState caches whether the streams/groups of a partition exist.
type partitionState struct {
	mu sync.Mutex
	// readyPerStream marks the streams whose configured groups were created.
	ready map[string]bool
}

// redisBuffer is the Redis Streams implementation of Buffer.
type redisBuffer struct {
	c     redis.UniversalClient
	k     redisx.Keys
	cfg   Config
	parts []partitionState
	codec *payloadCodec
	log   *slog.Logger
	// modeSwitchLogged makes the mode-switch ERROR line appear once per process
	// instead of on every Stats sample.
	modeSwitchLogged atomic.Bool
}

// NewRedis returns a Buffer backed by Redis Streams. Streams and consumer groups
// are created lazily (on first Append/NewConsumer) and idempotently
// (XGROUP CREATE ... MKSTREAM, BUSYGROUP ignored), so NewRedis performs no I/O.
func NewRedis(c redis.UniversalClient, k redisx.Keys, cfg Config) (Buffer, error) {
	if c == nil {
		return nil, errors.New("buffer: nil redis client")
	}
	norm, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	parts := make([]partitionState, norm.Partitions)
	for i := range parts {
		parts[i].ready = make(map[string]bool, 2)
	}
	logger := norm.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &redisBuffer{
		c:     c,
		k:     k,
		cfg:   norm,
		parts: parts,
		codec: newPayloadCodec(norm),
		log:   logger,
	}, nil
}

// Partitions implements Buffer.
func (b *redisBuffer) Partitions() int { return b.cfg.Partitions }

func (b *redisBuffer) key(partition int) string {
	return streamKey(b.k, StreamBuf, partition)
}

// hotKey returns the key of the hot stream of a partition.
func (b *redisBuffer) hotKey(partition int) string {
	return streamKey(b.k, StreamHot, partition)
}

// keyFor returns the key of one stream of a partition.
func (b *redisBuffer) keyFor(stream string, partition int) string {
	return streamKey(b.k, stream, partition)
}

// groupStream returns the stream the consumer group reads: the indexer group
// reads the hot stream when hot split is enabled (docs/perf-design.md §5 R2),
// every other group the full stream (docs/architecture.md §3.1).
func (b *redisBuffer) groupStream(group string) string {
	if group == GroupIndexer && b.cfg.HotSplit {
		return StreamHot
	}
	return StreamBuf
}

// indexerStream returns the stream the indexer group reads in the current mode.
func (b *redisBuffer) indexerStream() string { return b.groupStream(GroupIndexer) }

// groupsForStream filters groups to the ones that read stream.
func (b *redisBuffer) groupsForStream(stream string, groups []string) []string {
	out := make([]string, 0, len(groups))
	for _, g := range groups {
		if b.groupStream(g) == stream {
			out = append(out, g)
		}
	}
	return out
}

// trimStreams returns the streams the buffer manages in the current mode: the
// full stream always, the hot stream only with hot split enabled. A hot stream
// left over from a previous mode is deliberately not trimmed: the indexer does
// not read it, so removing entries would destroy unindexed records (the mode
// switch guard reports it instead).
func (b *redisBuffer) trimStreams() []string {
	if b.cfg.HotSplit {
		return []string{StreamBuf, StreamHot}
	}
	return []string{StreamBuf}
}

func (b *redisBuffer) checkPartition(partition int) error {
	if partition < 0 || partition >= len(b.parts) {
		return fmt.Errorf("buffer: partition %d out of range [0,%d)", partition, len(b.parts))
	}
	return nil
}

// ensure creates the configured streams/groups of a partition once per process.
// With hot split enabled the full stream gets the groups that read it (chunker)
// and the hot stream the indexer group (R2).
func (b *redisBuffer) ensure(ctx context.Context, partition int) error {
	for _, stream := range b.trimStreams() {
		if err := b.ensureGroups(ctx, partition, stream, b.groupsForStream(stream, b.cfg.Groups), true); err != nil {
			return err
		}
	}
	return nil
}

// ensureGroups creates the groups of one stream idempotently. cache=true
// remembers success for the configured groups of that stream; cache=false always
// issues the command (used for one-off consumer groups).
func (b *redisBuffer) ensureGroups(ctx context.Context, partition int, stream string, groups []string, cache bool) error {
	return b.ensureGroupsMode(ctx, partition, stream, groups, cache, false)
}

// ensureGroupsMode is ensureGroups with an optional force flag. force skips the
// ready cache check even when cache is true, so a recovery path always issues
// the XGROUP CREATE commands (another goroutine may have repopulated the cache
// with a different group set between invalidation and this call).
func (b *redisBuffer) ensureGroupsMode(ctx context.Context, partition int, stream string, groups []string, cache, force bool) error {
	if err := b.checkPartition(partition); err != nil {
		return err
	}
	st := &b.parts[partition]
	st.mu.Lock()
	defer st.mu.Unlock()
	if cache && !force && st.ready[stream] {
		return nil
	}
	key := b.keyFor(stream, partition)
	for _, g := range groups {
		if err := b.c.XGroupCreateMkStream(ctx, key, g, "0").Err(); err != nil && !isBusyGroup(err) {
			return fmt.Errorf("buffer: create group %q on %s: %w", g, key, err)
		}
	}
	if cache {
		st.ready[stream] = true
	}
	return nil
}

// invalidateReady clears the cached creation state of one stream so the next
// ensure/NewConsumer recreates its stream and consumer groups. It is used when
// Redis reports NOGROUP / missing key (failover or FLUSHDB): keeping the cache
// would otherwise make every subsequent read fail forever.
func (b *redisBuffer) invalidateReady(partition int, stream string) {
	if partition < 0 || partition >= len(b.parts) {
		return
	}
	st := &b.parts[partition]
	st.mu.Lock()
	delete(st.ready, stream)
	st.mu.Unlock()
}

// rebuildStreamGroup drops the ready cache of stream and recreates the stream
// and its configured groups plus group (which may be a one-off consumer group).
func (b *redisBuffer) rebuildStreamGroup(ctx context.Context, partition int, stream, group string) error {
	b.invalidateReady(partition, stream)
	groups := b.groupsForStream(stream, b.cfg.Groups)
	found := false
	for _, g := range groups {
		if g == group {
			found = true
			break
		}
	}
	if !found {
		groups = append(append([]string(nil), groups...), group)
	}
	return b.ensureGroupsMode(ctx, partition, stream, groups, true, true)
}

// Append implements Buffer. With hot split enabled and a non-empty hot subset
// (HotCount > 0) the full entry and the hot entry are written in one MULTI/EXEC:
// either both streams have the entry or neither does, so the chunker (full
// stream) and the indexer (hot stream) can never disagree about which entries
// exist (docs/perf-design.md §5 R2).
func (b *redisBuffer) Append(ctx context.Context, partition int, e Entry) (string, error) {
	// The limit is always checked against the RAW payload: compression must not
	// let an oversized batch into the buffer (and MaxEntryBytes bounds the
	// decompressed size as well).
	if len(e.Payload) > MaxEntryBytes {
		return "", fmt.Errorf("%w: %d payload bytes > %d", ErrEntryTooLarge, len(e.Payload), MaxEntryBytes)
	}
	if b.cfg.HotSplit && len(e.HotPayload) > MaxEntryBytes {
		return "", fmt.Errorf("%w: %d hot payload bytes > %d", ErrEntryTooLarge, len(e.HotPayload), MaxEntryBytes)
	}
	if err := b.ensure(ctx, partition); err != nil {
		return "", err
	}
	stored, codec := b.codec.encode(e.Payload)
	// No MAXLEN here: XADD MAXLEN removes the oldest entries regardless of the
	// consumer groups' pending lists, which silently loses records a Chunker or
	// Indexer still has to process (R1-012). Removal is done by Trim/
	// TrimHard instead.
	full := &redis.XAddArgs{
		Stream: b.key(partition),
		Values: entryValues(e.Kind, e.Service, e.RecvUS, e.Count, stored, codec, len(e.Payload)),
	}
	rawBytes, storedBytes := len(e.Payload), len(stored)
	hot := e.HotCount > 0 && b.cfg.HotSplit
	var hotArgs *redis.XAddArgs
	if hot {
		hotStored, hotCodec := b.codec.encode(e.HotPayload)
		hotArgs = &redis.XAddArgs{
			Stream: b.hotKey(partition),
			Values: entryValues(e.Kind, e.Service, e.RecvUS, e.HotCount, hotStored, hotCodec, len(e.HotPayload)),
		}
		rawBytes += len(e.HotPayload)
		storedBytes += len(hotStored)
	}

	var id string
	if hotArgs == nil {
		gotID, err := b.c.XAdd(ctx, full).Result()
		if err != nil {
			return "", fmt.Errorf("buffer: append to partition %d: %w", partition, err)
		}
		id = gotID
	} else {
		// One transaction for both streams: they share the partition's hash tag,
		// so a Redis Cluster accepts the MULTI/EXEC (CROSSSLOT would reject it).
		pipe := b.c.TxPipeline()
		fullCmd := pipe.XAdd(ctx, full)
		pipe.XAdd(ctx, hotArgs)
		if _, err := pipe.Exec(ctx); err != nil {
			return "", fmt.Errorf("buffer: append to partition %d (hot split): %w", partition, err)
		}
		id = fullCmd.Val()
	}
	b.codec.countBytes(PayloadStageRaw, rawBytes)
	b.codec.countBytes(PayloadStageStored, storedBytes)
	return id, nil
}

// entryValues renders the stream fields of one entry (docs/architecture.md §3.1).
func entryValues(kind Kind, service string, recvUS int64, count int, stored []byte, codec string, rawLen int) []any {
	values := []any{
		fieldKind, int(kind),
		fieldService, service,
		fieldRecvUS, recvUS,
		fieldCount, count,
		fieldPayload, stored,
	}
	if codec != "" {
		values = append(values, fieldCodec, codec, fieldRawLen, strconv.Itoa(rawLen))
	}
	return values
}

// NewConsumer implements Buffer. The stream is chosen by the group (indexer ->
// hot when hot split is enabled); the indexer additionally refuses to start
// while the other stream still holds unindexed entries (ErrStreamModeSwitch).
func (b *redisBuffer) NewConsumer(group string, partition int, name string) (Consumer, error) {
	if group == "" || name == "" {
		return nil, errors.New("buffer: empty consumer group or consumer name")
	}
	if err := b.checkPartition(partition); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := b.groupStream(group)
	if group == GroupIndexer {
		if err := b.checkModeSwitch(ctx, partition); err != nil {
			return nil, err
		}
	}
	if err := b.ensureGroups(ctx, partition, stream, []string{group}, false); err != nil {
		return nil, err
	}
	return &redisConsumer{
		b:         b,
		group:     group,
		partition: partition,
		name:      name,
		stream:    stream,
		key:       b.keyFor(stream, partition),
	}, nil
}

// checkModeSwitch refuses to start the indexer when the stream the current mode
// does NOT read still holds entries it has to index (pending or lag > 0). Those
// entries would otherwise never be indexed and would pin the trim floor of that
// stream forever, so the caller must drain the stream first
// (docs/operations.md "hot_split").
//
// A fully drained legacy group is retired (XGROUP DESTROY): with the new mode
// nothing reads that stream with the indexer group any more, so keeping the group
// would make its lag grow with every new entry of the new mode and trip this very
// guard on the next restart. The entries themselves are untouched - the new mode
// covers them (the hot stream carries the hot subset of every entry written after
// the switch) or they need no indexing at all.
func (b *redisBuffer) checkModeSwitch(ctx context.Context, partition int) error {
	inactive := StreamHot
	if b.cfg.HotSplit {
		inactive = StreamBuf // the pre-split stream the indexer no longer reads
	}
	key := b.keyFor(inactive, partition)
	pending, lag, exists, err := b.groupState(ctx, key, GroupIndexer)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if pending <= 0 && lag <= 0 {
		if _, err := b.c.XGroupDestroy(ctx, key, GroupIndexer).Result(); err != nil && !isNoSuchKey(err) {
			return fmt.Errorf("buffer: retire drained indexer group on %s: %w", key, err)
		}
		b.log.Info("buffer: retired the drained indexer group of the stream this mode does not read",
			"stream", key, "partition", partition, "hot_split", b.cfg.HotSplit)
		return nil
	}
	err = fmt.Errorf("%w: indexer group on %s (hot_split=%t) has pending=%d lag=%d; "+
		"drain it by running the indexer with hot_split=%t until the group is empty, then switch "+
		"(docs/operations.md \"hot_split\")",
		ErrStreamModeSwitch, key, b.cfg.HotSplit, pending, lag, !b.cfg.HotSplit)
	b.log.Error("buffer: refusing to start the indexer role: the other stream still holds unindexed entries",
		"stream", key, "partition", partition, "hot_split", b.cfg.HotSplit,
		"pending", pending, "lag", lag,
		"remediation", "drain the indexer group of that stream first (run with the matching hot_split mode), see docs/operations.md \"hot_split\"")
	return err
}

// groupState returns the pending count and lag of one group. exists is false when
// the stream or the group does not exist (nothing to drain).
func (b *redisBuffer) groupState(ctx context.Context, key, group string) (pending, lag int64, exists bool, err error) {
	infos, err := b.c.XInfoGroups(ctx, key).Result()
	if err != nil {
		if isNoSuchKey(err) {
			return 0, 0, false, nil
		}
		return 0, 0, false, fmt.Errorf("buffer: xinfo groups %s: %w", key, err)
	}
	for _, gi := range infos {
		if gi.Name != group {
			continue
		}
		// A negative lag means "unknown": treat it as 0 here, the pending list is
		// the authoritative signal whether anything is still unprocessed.
		if gi.Lag < 0 {
			gi.Lag = 0
		}
		return gi.Pending, gi.Lag, true, nil
	}
	return 0, 0, false, nil
}

// trimPartitionConcurrency bounds the concurrent per-partition trim rounds: a
// trim cycle costs a few round trips per partition, and trimming 16 partitions
// serially made one cycle as slow as 16 sequential XINFO/XPENDING chains.
const trimPartitionConcurrency = 4

// ackTrimLimit caps how many entries XTRIM MINID ~ may remove per stream and
// cycle. The approximate trim is bounded work on the Redis event loop; the
// regular cycle (default every 60s) catches up with any backlog. TrimHard stays
// exact and unlimited.
const ackTrimLimit = 10_000

// Trim implements Buffer: every partition (and, with hot split, every stream of
// it) is trimmed to its own group floor, partitions in parallel.
func (b *redisBuffer) Trim(ctx context.Context, groups ...string) error {
	if len(groups) == 0 {
		groups = b.cfg.Groups
	}
	// The first error is returned (like before); the other partitions are
	// cancelled by ctx or simply finish, so a transient Redis error on one
	// partition does not stop the trim of the rest (XTRIM is idempotent).
	var (
		mu       sync.Mutex
		firstErr error
		stopped  atomic.Bool
		next     atomic.Int64
		wg       sync.WaitGroup
	)
	partitions := b.cfg.Partitions
	workers := min(trimPartitionConcurrency, partitions)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stopped.Load() {
				p := int(next.Add(1)) - 1
				if p >= partitions {
					return
				}
				if err := b.trimPartition(ctx, p, groups); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					stopped.Store(true)
					return
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

// trimPartition trims every stream of one partition to its own group floor.
func (b *redisBuffer) trimPartition(ctx context.Context, partition int, groups []string) error {
	for _, stream := range b.trimStreams() {
		streamGroups := b.groupsForStream(stream, groups)
		if len(streamGroups) == 0 {
			continue
		}
		if err := b.trimStream(ctx, stream, partition, streamGroups); err != nil {
			return err
		}
	}
	return nil
}

// trimStream removes entries below the lowest floor of the listed groups, i.e.
// entries no group reading this stream still needs (docs/architecture.md §3.1).
func (b *redisBuffer) trimStream(ctx context.Context, stream string, partition int, groups []string) error {
	key := b.keyFor(stream, partition)
	infos, err := b.c.XInfoGroups(ctx, key).Result()
	if err != nil {
		if isNoSuchKey(err) {
			return nil // the stream was never created / already trimmed away
		}
		return fmt.Errorf("buffer: xinfo groups %s: %w", key, err)
	}
	byName := make(map[string]redis.XInfoGroup, len(infos))
	for _, gi := range infos {
		byName[gi.Name] = gi
	}

	floor := ""
	for _, g := range groups {
		gi, ok := byName[g]
		if !ok {
			return nil // group not created yet: keep everything
		}
		last := gi.LastDeliveredID
		if last == "" || compareStreamID(last, "0-0") <= 0 {
			return nil // this group has not read anything yet: keep everything
		}
		f := nextStreamID(last)
		if gi.Pending > 0 {
			oldest, err := b.oldestPending(ctx, key, g)
			if err != nil {
				return err
			}
			if oldest != "" {
				f = oldest
			}
		}
		if floor == "" || compareStreamID(f, floor) < 0 {
			floor = f
		}
	}
	if floor == "" || compareStreamID(floor, "0-0") <= 0 {
		return nil
	}
	// Approximate (~) with LIMIT: Redis trims whole macro nodes instead of
	// scanning exactly to the floor, which is much cheaper on the single-threaded
	// event loop, and it never removes an entry at or above the floor - so it
	// still cannot delete what a group needs. TrimHard stays exact (it is the
	// emergency valve and must reach the cap).
	if _, err := b.c.XTrimMinIDApprox(ctx, key, floor, ackTrimLimit).Result(); err != nil {
		return fmt.Errorf("buffer: xtrim %s minid ~ %s limit %d: %w", key, floor, ackTrimLimit, err)
	}
	return nil
}

// oldestPending returns the lowest pending entry id of a group.
func (b *redisBuffer) oldestPending(ctx context.Context, key, group string) (string, error) {
	pending, err := b.c.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: key,
		Group:  group,
		Start:  "-",
		End:    "+",
		Count:  1,
	}).Result()
	if err != nil {
		if isNoGroup(err) || isNoSuchKey(err) {
			return "", nil
		}
		return "", fmt.Errorf("buffer: xpending %s %s: %w", key, group, err)
	}
	if len(pending) == 0 {
		return "", nil
	}
	return pending[0].ID, nil
}

// TrimHard implements Buffer. It trims every managed stream to at most maxEntries
// entries with XTRIM MAXLEN (the hot stream to Config.HotMaxLenApprox when set),
// and reports how many entries (and how many of those still pending for some
// group) were removed. maxEntries <= 0 disables the cap.
func (b *redisBuffer) TrimHard(ctx context.Context, maxEntries int64) (dropped, unacked int64, err error) {
	if maxEntries <= 0 {
		return 0, 0, nil
	}
	hotCap := b.cfg.HotMaxLenApprox
	if hotCap <= 0 {
		hotCap = maxEntries
	}
	for p := 0; p < b.cfg.Partitions; p++ {
		for _, stream := range b.trimStreams() {
			cap := maxEntries
			if stream == StreamHot {
				cap = hotCap
			}
			d, u, perr := b.trimHardStream(ctx, stream, p, cap)
			dropped += d
			unacked += u
			if perr != nil {
				return dropped, unacked, perr
			}
		}
	}
	return dropped, unacked, nil
}

// trimHardStream applies the hard cap to one stream of one partition.
func (b *redisBuffer) trimHardStream(ctx context.Context, stream string, partition int, maxEntries int64) (dropped, unacked int64, err error) {
	key := b.keyFor(stream, partition)
	length, err := b.c.XLen(ctx, key).Result()
	if err != nil {
		if isNoSuchKey(err) {
			return 0, 0, nil
		}
		return 0, 0, fmt.Errorf("buffer: xlen %s: %w", key, err)
	}
	if length <= maxEntries {
		return 0, 0, nil
	}
	// Trim first, then look for pending entries below the surviving floor: this
	// needs no full PEL dump (when the hard cap fires the groups are usually tens
	// of thousands of entries behind, and XPENDING with COUNT=<all> would block
	// the single-threaded Redis exactly when it is already struggling).
	//
	// The number of removed entries is the XTRIM reply itself. length-newLength
	// would be wrong (and can be negative) when a producer XADDs between the two
	// XLENs, and a negative value makes the prometheus counter panic in the
	// trimmer goroutine, crashing the process (CR-04).
	removed, err := b.c.XTrimMaxLen(ctx, key, maxEntries).Result()
	if err != nil {
		return 0, 0, fmt.Errorf("buffer: xtrim %s maxlen %d: %w", key, maxEntries, err)
	}
	if removed <= 0 {
		return 0, 0, nil
	}
	dropped = removed
	newLength, err := b.c.XLen(ctx, key).Result()
	end := "+"
	if newLength > 0 {
		first, err := b.c.XRangeN(ctx, key, "-", "+", 1).Result()
		if err != nil {
			return dropped, 0, fmt.Errorf("buffer: xrange %s: %w", key, err)
		}
		if len(first) > 0 {
			end = "(" + first[0].ID // exclusive: ids strictly below the surviving floor
		}
	}
	unacked, err = b.unackedBelow(ctx, key, end)
	if err != nil {
		return dropped, 0, err
	}
	return dropped, unacked, nil
}

// unackedSampleCap bounds the pending entries one XPENDING call returns when the
// hard trim counts the unacknowledged entries it destroyed; the result is a
// lower bound ("at least this many"), which is all the alert needs.
const unackedSampleCap = 1000

// unackedBelow counts (up to unackedSampleCap per group) the entries that a
// consumer group has delivered but not acknowledged and whose id is below end
// (an XPENDING end bound: "(id" = exclusive, "+" = no bound), across all groups.
func (b *redisBuffer) unackedBelow(ctx context.Context, key, end string) (int64, error) {
	infos, err := b.c.XInfoGroups(ctx, key).Result()
	if err != nil {
		if isNoSuchKey(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("buffer: xinfo groups %s: %w", key, err)
	}
	seen := make(map[string]struct{})
	for _, gi := range infos {
		if gi.Pending == 0 {
			continue
		}
		pending, err := b.c.XPendingExt(ctx, &redis.XPendingExtArgs{
			Stream: key, Group: gi.Name, Start: "-", End: end, Count: unackedSampleCap,
		}).Result()
		if err != nil {
			if isNoGroup(err) || isNoSuchKey(err) {
				continue
			}
			return 0, fmt.Errorf("buffer: xpending %s %s: %w", key, gi.Name, err)
		}
		for _, pe := range pending {
			seen[pe.ID] = struct{}{}
		}
	}
	return int64(len(seen)), nil
}

// Stats implements Buffer. Both streams of a partition are reported: the full
// stream keeps the legacy PartitionStats.Len/Groups fields (ingest backpressure
// measures Len), and Streams carries the per-stream detail that the
// golog_buffer_*{stream} metrics and the mode-switch guard need.
func (b *redisBuffer) Stats(ctx context.Context) (Stats, error) {
	st := Stats{Partitions: make([]PartitionStats, 0, b.cfg.Partitions)}
	indexerStream := b.indexerStream()
	for p := 0; p < b.cfg.Partitions; p++ {
		ps := PartitionStats{Partition: p, Groups: map[string]GroupStats{}, Streams: map[string]StreamStats{}}
		for _, stream := range []string{StreamBuf, StreamHot} {
			ss, exists, err := b.streamStats(ctx, stream, p)
			if err != nil {
				return Stats{}, err
			}
			if stream == StreamHot && !b.cfg.HotSplit && !exists {
				// No hot stream (the default): keep the reported label sets of the
				// single-stream mode unchanged rather than emitting empty series.
				continue
			}
			ps.Streams[stream] = ss
			if stream == StreamBuf {
				ps.Len, ps.Groups = ss.Len, ss.Groups
			}
			gi, ok := ss.Groups[GroupIndexer]
			if !ok || stream == indexerStream || (gi.Pending <= 0 && gi.Lag <= 0) {
				continue
			}
			st.ModeSwitch = append(st.ModeSwitch, StreamModeSwitch{
				Partition: p, Stream: stream, Pending: gi.Pending, Lag: gi.Lag,
			})
		}
		st.Partitions = append(st.Partitions, ps)
	}
	if len(st.ModeSwitch) > 0 && b.modeSwitchLogged.CompareAndSwap(false, true) {
		first := st.ModeSwitch[0]
		b.log.Error("buffer: the indexer group of a stream the current mode does not read still holds unindexed entries",
			"partitions", len(st.ModeSwitch), "stream", first.Stream, "partition", first.Partition,
			"pending", first.Pending, "lag", first.Lag, "hot_split", b.cfg.HotSplit,
			"remediation", "drain that stream with the matching hot_split mode before switching (docs/operations.md \"hot_split\")")
	}
	used, max, err := b.memory(ctx)
	if err != nil {
		return Stats{}, err
	}
	st.UsedMemoryBytes, st.MaxMemoryBytes = used, max
	return st, nil
}

// streamStats reads the length and group state of one stream. exists is false
// when the stream (or its group metadata) does not exist yet.
func (b *redisBuffer) streamStats(ctx context.Context, stream string, partition int) (ss StreamStats, exists bool, err error) {
	key := b.keyFor(stream, partition)
	n, err := b.c.XLen(ctx, key).Result()
	if err != nil {
		return StreamStats{}, false, fmt.Errorf("buffer: xlen %s: %w", key, err)
	}
	ss = StreamStats{Stream: stream, Len: n, Groups: map[string]GroupStats{}}
	infos, err := b.c.XInfoGroups(ctx, key).Result()
	switch {
	case isNoSuchKey(err):
		return ss, n > 0, nil
	case err != nil:
		return StreamStats{}, false, fmt.Errorf("buffer: xinfo groups %s: %w", key, err)
	}
	for _, gi := range infos {
		lag := gi.Lag
		if lag < 0 {
			lag = -1
		}
		ss.Groups[gi.Name] = GroupStats{Pending: gi.Pending, Lag: lag}
	}
	return ss, true, nil
}

// memory reads used_memory / maxmemory from INFO memory.
func (b *redisBuffer) memory(ctx context.Context) (used, max int64, err error) {
	info, err := b.c.Info(ctx, "memory").Result()
	if err != nil {
		return 0, 0, fmt.Errorf("buffer: info memory: %w", err)
	}
	for _, line := range strings.Split(info, "\n") {
		key, val, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok {
			continue
		}
		switch key {
		case "used_memory":
			used, _ = strconv.ParseInt(val, 10, 64)
		case "maxmemory":
			max, _ = strconv.ParseInt(val, 10, 64)
		}
	}
	return used, max, nil
}

// redisConsumer is the Redis Streams implementation of Consumer.
type redisConsumer struct {
	b         *redisBuffer
	group     string
	partition int
	name      string
	// stream is the stream the consumer reads (StreamBuf or StreamHot).
	stream string
	key    string
	closed atomic.Bool

	mu         sync.Mutex // guards the recovery state below
	recovered  bool       // true once all pending entries of the group were claimed
	claimStart string     // XAUTOCLAIM cursor ("0-0" = start)
}

// Read implements Consumer. Recovery phase: claim the group's pending entries
// (XAUTOCLAIM, paged by a cursor, each entry returned once); afterwards only new
// entries (XREADGROUP >) so unacknowledged entries are not redelivered.
//
// A Redis failover or FLUSHDB can drop the stream and its groups while this
// process still has them cached as ready. Every read error carrying NOGROUP or
// "no such key" clears that cache and recreates the stream/group, then retries
// the read once, so the consumer self-heals instead of spinning on errors.
func (c *redisConsumer) Read(ctx context.Context, max int, block time.Duration) ([]Entry, error) {
	if c.closed.Load() {
		return nil, ErrClosed
	}
	if max <= 0 {
		max = 1
	}
	for attempt := 0; ; attempt++ {
		c.mu.Lock()
		recovering := !c.recovered
		start := c.claimStart
		c.mu.Unlock()
		if recovering {
			if start == "" {
				start = "0-0"
			}
			claimed, next, err := c.b.c.XAutoClaim(ctx, &redis.XAutoClaimArgs{
				Stream:   c.key,
				Group:    c.group,
				Consumer: c.name,
				MinIdle:  c.b.cfg.ClaimMinIdle,
				Start:    start,
				Count:    int64(max),
			}).Result()
			if err != nil && (isNoGroup(err) || isNoSuchKey(err)) {
				if attempt > 0 {
					return nil, fmt.Errorf("buffer: xautoclaim %s %s: %w", c.key, c.group, err)
				}
				if rerr := c.b.rebuildStreamGroup(ctx, c.partition, c.stream, c.group); rerr != nil {
					return nil, fmt.Errorf("buffer: recover group %s on %s: %w", c.group, c.key, rerr)
				}
				c.mu.Lock()
				c.recovered = false
				c.claimStart = ""
				c.mu.Unlock()
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("buffer: xautoclaim %s %s: %w", c.key, c.group, err)
			}
			c.mu.Lock()
			if next == "" || next == "0-0" {
				c.recovered = true // scan finished (or nothing to scan)
			} else {
				c.claimStart = next
			}
			c.mu.Unlock()
			if out := c.b.decodeMessages(claimed, c.partition); len(out) > 0 {
				return out, nil
			}
			// An empty page with a continuing cursor (e.g. only tombstones) loops via
			// the next Read; an exhausted cursor falls through to new entries.
			c.mu.Lock()
			stillRecovering := !c.recovered
			c.mu.Unlock()
			if stillRecovering {
				return []Entry{}, nil
			}
		}

		blockArg := noBlock
		if block > 0 {
			blockArg = block
		}
		streams, err := c.b.c.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.group,
			Consumer: c.name,
			Streams:  []string{c.key, ">"},
			Count:    int64(max),
			Block:    blockArg,
		}).Result()
		if errors.Is(err, redis.Nil) {
			return []Entry{}, nil
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			if isNoGroup(err) || isNoSuchKey(err) {
				if attempt > 0 {
					return nil, fmt.Errorf("buffer: xreadgroup %s %s: %w", c.key, c.group, err)
				}
				if rerr := c.b.rebuildStreamGroup(ctx, c.partition, c.stream, c.group); rerr != nil {
					return nil, fmt.Errorf("buffer: recover group %s on %s: %w", c.group, c.key, rerr)
				}
				c.mu.Lock()
				c.recovered = false
				c.claimStart = ""
				c.mu.Unlock()
				continue
			}
			return nil, fmt.Errorf("buffer: xreadgroup %s %s: %w", c.key, c.group, err)
		}
		return c.b.decodeStreams(streams, c.partition), nil
	}
}

// Ack implements Consumer.
func (c *redisConsumer) Ack(ctx context.Context, ids ...string) error {
	if c.closed.Load() {
		return ErrClosed
	}
	if len(ids) == 0 {
		return nil
	}
	if _, err := c.b.c.XAck(ctx, c.key, c.group, ids...).Result(); err != nil {
		if isNoGroup(err) || isNoSuchKey(err) {
			// The stream or group vanished (failover/FLUSHDB): clear the ready
			// cache and recreate it right away so the next read resumes instead of
			// failing with NOGROUP as well.
			if rerr := c.b.rebuildStreamGroup(ctx, c.partition, c.stream, c.group); rerr != nil {
				c.b.log.Warn("buffer: recover group after xack failure",
					"key", c.key, "group", c.group, "error", rerr)
			}
		}
		return fmt.Errorf("buffer: xack %s %s: %w", c.key, c.group, err)
	}
	return nil
}

// Close implements Consumer. It only marks the consumer closed: the group and
// its pending list live in Redis and are taken over by the next consumer.
func (c *redisConsumer) Close() error {
	c.closed.Store(true)
	return nil
}

// decodeMessages converts stream messages of one partition to entries, skipping
// tombstones (entries removed from the stream but still in a PEL).
func (b *redisBuffer) decodeMessages(msgs []redis.XMessage, partition int) []Entry {
	out := make([]Entry, 0, len(msgs))
	for _, m := range msgs {
		if len(m.Values) == 0 {
			continue
		}
		out = append(out, b.decodeMessage(m, partition))
	}
	return out
}

// decodeStreams flattens the XReadGroup reply of one stream.
func (b *redisBuffer) decodeStreams(streams []redis.XStream, partition int) []Entry {
	out := make([]Entry, 0, len(streams))
	for _, s := range streams {
		out = append(out, b.decodeMessages(s.Messages, partition)...)
	}
	return out
}

func (b *redisBuffer) decodeMessage(m redis.XMessage, partition int) Entry {
	e := Entry{ID: m.ID, Partition: partition}
	if v, ok := m.Values[fieldKind]; ok {
		e.Kind = Kind(toInt64(v))
	}
	if v, ok := m.Values[fieldService]; ok {
		e.Service = toString(v)
	}
	if v, ok := m.Values[fieldRecvUS]; ok {
		e.RecvUS = toInt64(v)
	}
	if v, ok := m.Values[fieldCount]; ok {
		e.Count = int(toInt64(v))
	}
	if v, ok := m.Values[fieldPayload]; ok {
		stored := toBytes(v)
		codec := ""
		if cv, ok := m.Values[fieldCodec]; ok {
			codec = strings.ToLower(strings.TrimSpace(toString(cv)))
		}
		rawLen, hasRawLen := 0, false
		if rv, ok := m.Values[fieldRawLen]; ok {
			if n, err := strconv.Atoi(strings.TrimSpace(toString(rv))); err == nil {
				rawLen, hasRawLen = n, true
			}
		}
		payload, codecErr := b.codec.decode(stored, codec, rawLen, hasRawLen)
		e.Payload = payload
		e.CodecError = codecErr
	}
	return e
}

func toInt64(v any) int64 {
	switch t := v.(type) {
	case int64:
		return t
	case int:
		return int64(t)
	case uint64:
		return int64(t)
	case string:
		n, _ := strconv.ParseInt(t, 10, 64)
		return n
	case []byte:
		n, _ := strconv.ParseInt(string(t), 10, 64)
		return n
	}
	return 0
}

func toString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []byte:
		return string(t)
	}
	return fmt.Sprint(v)
}

func toBytes(v any) []byte {
	switch t := v.(type) {
	case []byte:
		return t
	case string:
		return []byte(t)
	}
	return []byte(fmt.Sprint(v))
}

func isBusyGroup(err error) bool {
	return err != nil && strings.Contains(strings.ToUpper(err.Error()), "BUSYGROUP")
}
func isNoGroup(err error) bool {
	return err != nil && strings.Contains(strings.ToUpper(err.Error()), "NOGROUP")
}
func isNoSuchKey(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "no such key")
}
