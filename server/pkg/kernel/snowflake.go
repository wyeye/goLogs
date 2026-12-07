package kernel

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const (
	snowflakeNodeBits = 10
	snowflakeSeqBits  = 12
	// MaxNodeID is the largest node id a Snowflake can use.
	MaxNodeID = 1<<snowflakeNodeBits - 1
	maxSeq    = 1<<snowflakeSeqBits - 1
)

// ErrNodeLeaseLost is returned by Snowflake.NextID after the generator was
// revoked: the process no longer owns its snowflake node id, so any id it would
// mint could collide with the new owner's ids (docs/architecture.md §2.2).
var ErrNodeLeaseLost = errors.New("kernel: snowflake node id lease lost")

// IDGenerator allocates record ids. at is the *receive time* of the record.
type IDGenerator interface {
	Next(at time.Time) RecordID
}

// RevocableIDGenerator is an IDGenerator that can refuse to allocate after
// losing the right to do so (e.g. a lost node-id lease). Callers that must not
// silently mint colliding ids should type-assert to it and use NextID.
type RevocableIDGenerator interface {
	IDGenerator
	// NextID is Next with an error: it returns ErrNodeLeaseLost (and a zero id)
	// once Revoke was called.
	NextID(at time.Time) (RecordID, error)
	// Revoked reports whether the generator was revoked.
	Revoked() bool
}

// Snowflake is a goroutine-safe IDGenerator. IDs are strictly increasing per
// generator even if `at` goes backwards or one millisecond runs out of
// sequence numbers (the logical millisecond is then advanced).
type Snowflake struct {
	revoked atomic.Bool

	mu     sync.Mutex
	node   int64
	lastMS int64
	seq    int64
}

var _ RevocableIDGenerator = (*Snowflake)(nil)

// NewSnowflake creates a generator for the given node id (0..MaxNodeID).
func NewSnowflake(node uint16) (*Snowflake, error) {
	if node > MaxNodeID {
		return nil, errors.New("kernel: snowflake node id out of range")
	}
	return &Snowflake{node: int64(node)}, nil
}

// Next returns a new id whose embedded time is max(at, last used ms), or the
// zero id once the generator was revoked. Use NextID to observe the revocation.
func (s *Snowflake) Next(at time.Time) RecordID {
	id, _ := s.NextID(at)
	return id
}

// NextID returns a new id whose embedded time is max(at, last used ms). It fails
// with ErrNodeLeaseLost after Revoke: a process that lost its snowflake node id
// must stop allocating (another process may already mint ids for the same node).
func (s *Snowflake) NextID(at time.Time) (RecordID, error) {
	if s == nil {
		return 0, ErrNodeLeaseLost
	}
	if s.revoked.Load() {
		return 0, ErrNodeLeaseLost
	}
	ms := at.UnixMilli() - SnowflakeEpochMS
	if ms < 0 {
		ms = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Re-check under the lock: a Revoke that races with an allocation must win
	// (no id may be minted after Revoke returned).
	if s.revoked.Load() {
		return 0, ErrNodeLeaseLost
	}
	if ms < s.lastMS {
		ms = s.lastMS
	}
	if ms == s.lastMS {
		s.seq++
		if s.seq > maxSeq {
			ms++
			s.seq = 0
		}
	} else {
		s.seq = 0
	}
	s.lastMS = ms
	return RecordID(ms<<(snowflakeNodeBits+snowflakeSeqBits) | s.node<<snowflakeSeqBits | s.seq), nil
}

// Revoke permanently stops the generator: every later NextID returns
// ErrNodeLeaseLost and Next the zero id. It is idempotent and safe for
// concurrent use; the Collector calls it from the node-lease onLost callback
// before it starts draining.
func (s *Snowflake) Revoke() {
	if s == nil {
		return
	}
	// Taking the lock makes Revoke a barrier: an allocation that already passed
	// the revoked check finishes inside the critical section before Revoke
	// returns, and every later one fails the re-check.
	s.mu.Lock()
	s.revoked.Store(true)
	s.mu.Unlock()
}

// Revoked reports whether Revoke was called.
func (s *Snowflake) Revoked() bool {
	if s == nil {
		return true
	}
	return s.revoked.Load()
}
