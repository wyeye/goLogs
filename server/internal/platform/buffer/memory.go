package buffer

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Memory is an in-memory Buffer with the same consumer semantics as the Redis
// implementation (pending list per group, recovery of pending entries, ack,
// trim floors). It is meant for unit tests of consumers (chunker, indexer) that
// must not require Redis. It is goroutine-safe.
type Memory struct {
	mu           sync.Mutex
	parts        []*memPartition
	groups       []string
	claimMinIdle time.Duration
	// wake is closed and replaced on every Append to wake blocked readers.
	wake chan struct{}
	// metrics receives the raw/stored payload counters (R1): the memory buffer
	// stores raw payloads, so both stages see the same bytes. Optional.
	metrics PayloadMetrics
	// hotSplit models the R2 hot stream split: the indexer group only sees the
	// hot subset of an entry (HotPayload/HotCount) instead of the full payload.
	// The fake keeps one list, so unlike the Redis implementation it cannot show
	// two independent trim floors; that difference is covered by the Redis tests.
	hotSplit bool
}

type memPartition struct {
	entries []memEntry
	groups  map[string]*memGroup
	seq     uint64 // last assigned ordering sequence
	lastMS  int64  // timestamp part of the last id
	msSeq   uint64 // sequence part within lastMS
}

type memEntry struct {
	id    string
	seq   uint64 // ordering/trim position, starts at 1
	entry Entry
}

type memGroup struct {
	lastSeq uint64                 // seq of the last delivered entry (0 = none)
	pending map[string]*memPending // entry id -> delivery state
}

type memPending struct {
	seq         uint64
	consumer    string
	deliveredAt time.Time
}

// NewMemoryWithConfig builds an in-memory Buffer from a buffer.Config. The
// compression knobs are validated and then deliberately ignored: this buffer
// keeps the raw payload (it has no wire format, so there is nothing to save),
// but accepting the same config keeps tests and wiring uniform with NewRedis.
func NewMemoryWithConfig(cfg Config) (*Memory, error) {
	norm, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	m := NewMemory(norm.Partitions, norm.Groups...)
	m.metrics = norm.Metrics
	m.hotSplit = norm.HotSplit
	return m, nil
}

// NewMemory returns an in-memory Buffer with the given number of partitions and
// consumer groups. partitions <= 0 means DefaultPartitions, no groups means
// DefaultGroups.
//
// The result is a *Memory so tests can tweak the take-over idle time with
// SetClaimMinIdle; it satisfies Buffer.
func NewMemory(partitions int, groups ...string) *Memory {
	if partitions <= 0 {
		partitions = DefaultPartitions
	}
	if len(groups) == 0 {
		groups = DefaultGroups
	}
	seen := make(map[string]bool, len(groups))
	names := make([]string, 0, len(groups))
	for _, g := range groups {
		if g == "" || seen[g] {
			continue
		}
		seen[g] = true
		names = append(names, g)
	}
	m := &Memory{
		parts:        make([]*memPartition, partitions),
		groups:       names,
		claimMinIdle: DefaultClaimMinIdle,
		wake:         make(chan struct{}),
	}
	for i := range m.parts {
		p := &memPartition{groups: make(map[string]*memGroup, len(names))}
		for _, g := range names {
			p.groups[g] = &memGroup{pending: make(map[string]*memPending)}
		}
		m.parts[i] = p
	}
	return m
}

// SetClaimMinIdle sets the idle time after which another consumer takes over a
// pending entry. Tests use short values; the default is DefaultClaimMinIdle.
func (m *Memory) SetClaimMinIdle(d time.Duration) {
	m.mu.Lock()
	m.claimMinIdle = d
	m.mu.Unlock()
}

// Partitions implements Buffer.
func (m *Memory) Partitions() int { return len(m.parts) }

func (m *Memory) checkPartition(partition int) error {
	if partition < 0 || partition >= len(m.parts) {
		return fmt.Errorf("buffer: partition %d out of range [0,%d)", partition, len(m.parts))
	}
	return nil
}

// Append implements Buffer.
func (m *Memory) Append(ctx context.Context, partition int, e Entry) (string, error) {
	if len(e.Payload) > MaxEntryBytes {
		return "", fmt.Errorf("%w: %d payload bytes > %d", ErrEntryTooLarge, len(e.Payload), MaxEntryBytes)
	}
	if err := m.checkPartition(partition); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	p := m.parts[partition]
	ms := time.Now().UnixMilli()
	switch {
	case ms < p.lastMS:
		ms = p.lastMS
		p.msSeq++
	case ms == p.lastMS:
		p.msSeq++
	default:
		p.lastMS = ms
		p.msSeq = 0
	}
	p.seq++
	id := fmt.Sprintf("%d-%d", ms, p.msSeq)

	e.ID = id
	e.Partition = partition
	e.Payload = append([]byte(nil), e.Payload...)
	p.entries = append(p.entries, memEntry{id: id, seq: p.seq, entry: e})

	if m.metrics != nil {
		m.metrics.PayloadBytes(PayloadStageRaw, len(e.Payload))
		m.metrics.PayloadBytes(PayloadStageStored, len(e.Payload))
	}

	close(m.wake)
	m.wake = make(chan struct{})
	return id, nil
}

// NewConsumer implements Buffer.
func (m *Memory) NewConsumer(group string, partition int, name string) (Consumer, error) {
	if group == "" || name == "" {
		return nil, fmt.Errorf("buffer: empty consumer group or consumer name")
	}
	if err := m.checkPartition(partition); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.parts[partition].groups[group]; !ok {
		return nil, fmt.Errorf("buffer: unknown consumer group %q", group)
	}
	return &memConsumer{m: m, group: group, partition: partition, name: name}, nil
}

// Stats implements Buffer. UsedMemoryBytes is the sum of buffered payload bytes
// and MaxMemoryBytes is always 0 (no limit).
func (m *Memory) Stats(ctx context.Context) (Stats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := Stats{Partitions: make([]PartitionStats, 0, len(m.parts))}
	for i, p := range m.parts {
		ps := PartitionStats{Partition: i, Len: int64(len(p.entries)), Groups: map[string]GroupStats{},
			Streams: map[string]StreamStats{}}
		for _, e := range p.entries {
			st.UsedMemoryBytes += int64(len(e.entry.Payload))
		}
		names := make([]string, 0, len(p.groups))
		for name := range p.groups {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			g := p.groups[name]
			var lag int64
			for _, e := range p.entries {
				if e.seq > g.lastSeq {
					lag++
				}
			}
			ps.Groups[name] = GroupStats{Pending: int64(len(g.pending)), Lag: lag}
		}
		// The fake has a single stream: report it under the full-stream name (the
		// metrics then keep one "stream=buf" series, exactly like Redis with hot
		// split disabled).
		ps.Streams[StreamBuf] = StreamStats{Stream: StreamBuf, Len: ps.Len, Groups: ps.Groups}
		st.Partitions = append(st.Partitions, ps)
	}
	return st, nil
}

// Trim implements Buffer.
func (m *Memory) Trim(ctx context.Context, groups ...string) error {
	if len(groups) == 0 {
		groups = m.groups
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range m.parts {
		floor := -1 // unset
		for _, name := range groups {
			g, ok := p.groups[name]
			if !ok {
				floor = 0
				break
			}
			f := 0
			if len(g.pending) > 0 {
				lowest := ^uint64(0)
				for _, pend := range g.pending {
					if pend.seq < lowest {
						lowest = pend.seq
					}
				}
				f = int(lowest)
			} else if g.lastSeq > 0 {
				f = int(g.lastSeq + 1)
			}
			if f == 0 { // this group still needs everything
				floor = 0
				break
			}
			if floor < 0 || f < floor {
				floor = f
			}
		}
		if floor <= 0 {
			continue
		}
		cut := 0
		for cut < len(p.entries) && p.entries[cut].seq < uint64(floor) {
			cut++
		}
		p.entries = p.entries[cut:]
	}
	return nil
}

// TrimHard implements Buffer. It keeps the newest maxEntries entries of every
// partition and reports how many entries were removed and how many of those were
// still pending (delivered but unacked) for some group.
func (m *Memory) TrimHard(ctx context.Context, maxEntries int64) (dropped, unacked int64, err error) {
	if maxEntries <= 0 {
		return 0, 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range m.parts {
		cut := len(p.entries) - int(maxEntries)
		if cut <= 0 {
			continue
		}
		removed := make(map[string]bool, cut)
		for _, e := range p.entries[:cut] {
			removed[e.id] = true
			dropped++
		}
		seen := make(map[string]bool, len(removed))
		for _, g := range p.groups {
			for id := range g.pending {
				if removed[id] && !seen[id] {
					seen[id] = true
					unacked++
				}
			}
		}
		p.entries = append([]memEntry(nil), p.entries[cut:]...)
	}
	// Defence in depth: the counters must never go backwards (CR-04).
	if dropped < 0 {
		dropped = 0
	}
	if unacked < 0 {
		unacked = 0
	}
	return dropped, unacked, nil
}

// memConsumer is the in-memory Consumer implementation.
type memConsumer struct {
	m         *Memory
	group     string
	partition int
	name      string
	closed    atomic.Bool

	// recovery state, guarded by m.mu
	recovered bool
	cursorSeq uint64 // last pending seq already handed out during recovery
}

// Read implements Consumer.
func (c *memConsumer) Read(ctx context.Context, max int, block time.Duration) ([]Entry, error) {
	if c.closed.Load() {
		return nil, ErrClosed
	}
	if max <= 0 {
		max = 1
	}
	var deadline time.Time
	if block > 0 {
		deadline = time.Now().Add(block)
	}
	for {
		m := c.m
		m.mu.Lock()
		g := m.parts[c.partition].groups[c.group]
		if g == nil {
			m.mu.Unlock()
			return nil, fmt.Errorf("buffer: unknown consumer group %q", c.group)
		}
		out := c.takeLocked(m.parts[c.partition], g, max)
		wake := m.wake
		m.mu.Unlock()
		if len(out) > 0 {
			return out, nil
		}
		if block <= 0 {
			return []Entry{}, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return []Entry{}, nil
		}
		t := time.NewTimer(remaining)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-wake:
			t.Stop()
		case <-t.C:
			// Re-check once before reporting a timeout.
		}
	}
}

// takeLocked returns up to max entries. During the consumer's recovery phase it
// claims the group's pending entries (idle >= claimMinIdle) in sequence order,
// each exactly once; afterwards only never-delivered entries. Caller holds m.mu.
func (c *memConsumer) takeLocked(p *memPartition, g *memGroup, max int) []Entry {
	now := time.Now()
	out := make([]Entry, 0, max)

	if !c.recovered {
		for _, e := range p.entries {
			if len(out) >= max {
				break
			}
			if e.seq <= c.cursorSeq {
				continue
			}
			pend := g.pending[e.id]
			if pend == nil || now.Sub(pend.deliveredAt) < c.m.claimMinIdle {
				continue
			}
			pend.consumer = c.name
			pend.deliveredAt = now
			c.cursorSeq = e.seq
			out = append(out, c.entryFor(e.entry))
		}
		if len(out) > 0 {
			return out
		}
		c.recovered = true
	}

	for _, e := range p.entries {
		if len(out) >= max {
			break
		}
		if e.seq <= g.lastSeq {
			continue
		}
		g.pending[e.id] = &memPending{seq: e.seq, consumer: c.name, deliveredAt: now}
		g.lastSeq = e.seq
		out = append(out, c.entryFor(e.entry))
	}
	return out
}

// entryFor returns the entry as this consumer's group sees it: with hot split
// enabled the indexer group receives only the hot subset, exactly like a consumer
// of the Redis hot stream.
func (c *memConsumer) entryFor(e Entry) Entry {
	if c.m.hotSplit && c.group == GroupIndexer && e.HotCount > 0 {
		e.Payload = e.HotPayload
		e.Count = e.HotCount
	}
	return copyEntry(e)
}

func copyEntry(e Entry) Entry {
	e.Payload = append([]byte(nil), e.Payload...)
	e.HotPayload = append([]byte(nil), e.HotPayload...)
	return e
}

// Ack implements Consumer.
func (c *memConsumer) Ack(ctx context.Context, ids ...string) error {
	if c.closed.Load() {
		return ErrClosed
	}
	if len(ids) == 0 {
		return nil
	}
	m := c.m
	m.mu.Lock()
	defer m.mu.Unlock()
	g := m.parts[c.partition].groups[c.group]
	if g == nil {
		return fmt.Errorf("buffer: unknown consumer group %q", c.group)
	}
	for _, id := range ids {
		delete(g.pending, id)
	}
	return nil
}

// Close implements Consumer.
func (c *memConsumer) Close() error {
	c.closed.Store(true)
	return nil
}
