package lease

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// AllocateNodeID claims a free snowflake node id in [0, kernel.MaxNodeID]
// (docs/architecture.md §2.2, docs/decisions.md D-05).
//
// Node n is claimed as the lease "node:<n>" (key "<prefix>node:{<n>}") and renewed
// in the background every ttl/3. ctx only bounds the initial claim: renewal
// keeps running until the returned release function is called, so passing a
// startup context with a deadline is safe.
//
// If the id is lost (renewal fails, e.g. Redis was unavailable long enough for
// the TTL to expire) onLost is called once from a background goroutine; the
// process must stop issuing ids at that point. release stops renewal and frees
// the id; it is idempotent and safe to call from any goroutine.
//
// The node lease is instance-scoped: only this process instance may renew or
// re-acquire it, so two processes that are configured with the same node.id get
// different node ids instead of sharing one node's bits (R1-014).
func (m *Manager) AllocateNodeID(ctx context.Context, owner string, ttl time.Duration, onLost func()) (uint16, func(), error) {
	if owner == "" {
		return 0, nil, errors.New("lease: empty owner")
	}
	if err := validateTTL(ttl); err != nil {
		return 0, nil, err
	}
	for n := 0; n <= kernel.MaxNodeID; n++ {
		id := uint16(n)
		l := m.newNodeLease(id, owner, ttl)
		err := m.tryAcquire(ctx, l)
		if err == nil {
			return id, holdNodeID(l, onLost), nil
		}
		if !errors.Is(err, ErrNotAcquired) {
			return 0, nil, err
		}
		if cerr := ctx.Err(); cerr != nil {
			return 0, nil, cerr
		}
	}
	return 0, nil, ErrNoFreeNodeID
}

// holdNodeID keeps renewing a claimed node id and returns the release func.
func holdNodeID(l *Lease, onLost func()) func() {
	r := startRenewer(l, func(error) {
		if onLost != nil {
			onLost()
		}
	})
	var once sync.Once
	return func() {
		once.Do(func() {
			r.Stop()
			rctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
			defer cancel()
			_ = l.Release(rctx)
		})
	}
}
