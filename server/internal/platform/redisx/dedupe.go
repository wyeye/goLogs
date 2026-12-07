package redisx

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultBatchTTL is the batch dedupe retention; a batch id is remembered for
// ten minutes, which covers SDK retries and collector restarts
// (docs/architecture.md §3.1.1).
const DefaultBatchTTL = 10 * time.Minute

// DefaultPendingTTL is how long an unfinished attempt owns a dedupe key. It is
// deliberately short: if the Collector dies between Begin and Complete/Forget
// the pending marker would otherwise make every SDK retry answer "pending" for
// the whole DefaultBatchTTL and the batch would be given up. Complete extends
// the key to the full TTL once the records are durable.
const DefaultPendingTTL = 60 * time.Second

// BatchState is the outcome of claiming a (app, batch_id, part) dedupe key.
type BatchState int

const (
	// BatchNew means the caller is the first attempt for this part: it must
	// append the records and then report Complete.
	BatchNew BatchState = iota + 1
	// BatchPending means another attempt of the same batch part is still in
	// flight. Its outcome is unknown, so the caller must NOT answer "duplicate"
	// (the first attempt may still fail and store nothing) but a retryable
	// error instead (docs/protocol.md §5, R1-007).
	BatchPending
	// BatchDone means the part is already durably stored: the caller skips it
	// and answers 202 with duplicate=true once every part is done.
	BatchDone
)

// String implements fmt.Stringer (logs, tests).
func (s BatchState) String() string {
	switch s {
	case BatchNew:
		return "new"
	case BatchPending:
		return "pending"
	case BatchDone:
		return "done"
	default:
		return "unknown"
	}
}

// Redis key values of the dedupe state machine. A pending key carries the token
// of the attempt that owns it, so a failed attempt can only roll back its own
// key (compare-and-delete) and never the marker of a later, successful attempt.
const (
	dedupeDone    = "d"
	dedupePending = "p:"
)

// beginScript claims a dedupe key.
// KEYS[1] = key, ARGV[1] = attempt token, ARGV[2] = ttl in milliseconds.
// Returns 1 (new), 2 (done) or 3 (pending by another attempt).
var beginScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if not cur then
  redis.call('SET', KEYS[1], ARGV[3] .. ARGV[1], 'PX', ARGV[2])
  return 1
end
if cur == ARGV[4] then
  return 2
end
if cur == ARGV[3] .. ARGV[1] then
  return 1
end
return 3
`)

// completeScript marks the caller's pending key as done.
// KEYS[1] = key, ARGV[1] = attempt token, ARGV[2] = ttl in milliseconds.
var completeScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[3] .. ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[4], 'PX', ARGV[2])
  return 1
end
return 0
`)

// forgetScript deletes the caller's pending key (compare-and-delete).
// KEYS[1] = key, ARGV[1] = attempt token.
var forgetScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[2] .. ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`)

// Deduper implements batch deduplication as a small state machine per
// (application, batch_id, part): the first attempt claims the key as
// "pending:<token>", marks it "done" after the records are durable, and can only
// roll back its own pending key. A retry of a part that is already done is a
// duplicate, a retry of a part that is still pending is a retryable conflict.
//
// "part" is the index of the DurableBuffer entry the batch was split into
// (docs/architecture.md §3.1): a batch bigger than one entry is appended in
// several parts, and a retry after a partial append must not duplicate the parts
// that already made it (R1-008).
type Deduper struct {
	client redis.UniversalClient
	keys   Keys
	ttl    time.Duration
	// pendingTTL bounds an unfinished attempt (min(DefaultPendingTTL, ttl)).
	pendingTTL time.Duration
}

// NewDeduper returns a Deduper. A non-positive ttl means DefaultBatchTTL.
func NewDeduper(client redis.UniversalClient, keys Keys, ttl time.Duration) *Deduper {
	if ttl <= 0 {
		ttl = DefaultBatchTTL
	}
	pending := DefaultPendingTTL
	if ttl < pending {
		pending = ttl
	}
	return &Deduper{client: client, keys: keys, ttl: ttl, pendingTTL: pending}
}

// TTL returns the retention of a dedupe key.
func (d *Deduper) TTL() time.Duration { return d.ttl }

// Key returns the Redis key of one batch part
// (`<prefix>batch:<app>:<batch_id>:<part>`). The batch id is validated and
// bounded by the Collector (docs/protocol.md §5), so the key length is bounded
// by a constant.
func (d *Deduper) Key(app int64, batchID string, part int) string {
	return d.keys.Join("batch", strconv.FormatInt(app, 10), batchID, strconv.Itoa(part))
}

// Begin claims the part for this attempt and reports its state. token must be
// unique per attempt; reusing the token of a failed attempt is harmless.
func (d *Deduper) Begin(ctx context.Context, app int64, batchID string, part int, token string) (BatchState, error) {
	if d == nil || d.client == nil {
		return 0, errors.New("redisx: deduper has no redis client")
	}
	if batchID == "" {
		return 0, errors.New("redisx: empty batch id")
	}
	if token == "" {
		return 0, errors.New("redisx: empty attempt token")
	}
	if part < 0 {
		return 0, fmt.Errorf("redisx: negative batch part %d", part)
	}
	reply, err := beginScript.Run(ctx, d.client, []string{d.Key(app, batchID, part)},
		token, d.pendingTTL.Milliseconds(), dedupePending, dedupeDone).Int64()
	if err != nil {
		return 0, fmt.Errorf("redisx: batch dedupe app=%d part=%d: %w", app, part, err)
	}
	switch reply {
	case 1:
		return BatchNew, nil
	case 2:
		return BatchDone, nil
	case 3:
		return BatchPending, nil
	default:
		return 0, fmt.Errorf("redisx: batch dedupe app=%d part=%d: unexpected reply %d", app, part, reply)
	}
}

// Complete marks the part as durably stored. It is a no-op when this attempt no
// longer owns the key (its TTL expired and another attempt took over).
func (d *Deduper) Complete(ctx context.Context, app int64, batchID string, part int, token string) error {
	if d == nil || d.client == nil {
		return errors.New("redisx: deduper has no redis client")
	}
	if _, err := completeScript.Run(ctx, d.client, []string{d.Key(app, batchID, part)},
		token, d.ttl.Milliseconds(), dedupePending, dedupeDone).Result(); err != nil {
		return fmt.Errorf("redisx: batch dedupe complete app=%d part=%d: %w", app, part, err)
	}
	return nil
}

// Forget rolls back the part after a failed append, but only when this attempt
// still owns it (compare-and-delete on the attempt token), so a concurrent later
// attempt's marker is never deleted (R1-007).
func (d *Deduper) Forget(ctx context.Context, app int64, batchID string, part int, token string) error {
	if d == nil || d.client == nil {
		return errors.New("redisx: deduper has no redis client")
	}
	if _, err := forgetScript.Run(ctx, d.client, []string{d.Key(app, batchID, part)},
		token, dedupePending).Result(); err != nil {
		return fmt.Errorf("redisx: batch dedupe forget app=%d part=%d: %w", app, part, err)
	}
	return nil
}
