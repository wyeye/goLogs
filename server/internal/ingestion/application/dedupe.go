package application

import (
	"context"
	"github.com/redis/go-redis/v9"

	"github.com/wyeye/goLogs/server/internal/platform/redisx"
)

// redisDeduper adapts *redisx.Deduper (which already is a token-checked state
// machine per batch part, docs/protocol.md §5) to the BatchDeduper port.
type redisDeduper struct {
	d *redisx.Deduper
}

// defaultDeduper returns the Redis-backed batch deduper.
func defaultDeduper(c redis.UniversalClient, keys redisx.Keys) *redisDeduper {
	return &redisDeduper{d: redisx.NewDeduper(c, keys, 0)}
}

// Begin implements BatchDeduper.
func (r *redisDeduper) Begin(ctx context.Context, app int64, batchID string, part int, token string) (BatchState, error) {
	state, err := r.d.Begin(ctx, app, batchID, part, token)
	if err != nil {
		return 0, err
	}
	switch state {
	case redisx.BatchDone:
		return BatchDone, nil
	case redisx.BatchPending:
		return BatchPending, nil
	default:
		return BatchNew, nil
	}
}

// Complete implements BatchDeduper.
func (r *redisDeduper) Complete(ctx context.Context, app int64, batchID string, part int, token string) error {
	return r.d.Complete(ctx, app, batchID, part, token)
}

// Forget implements BatchDeduper.
func (r *redisDeduper) Forget(ctx context.Context, app int64, batchID string, part int, token string) error {
	return r.d.Forget(ctx, app, batchID, part, token)
}

// Key returns the dedupe key of a batch part (exposed for tests and
// diagnostics).
func (r *redisDeduper) Key(app int64, batchID string, part int) string {
	return r.d.Key(app, batchID, part)
}

var _ BatchDeduper = (*redisDeduper)(nil)
