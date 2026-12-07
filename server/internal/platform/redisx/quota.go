package redisx

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultQuotaTTL is how long a daily quota counter is kept: two days, so that
// late retries crossing midnight still see the counter (docs/decisions.md D-11).
const DefaultQuotaTTL = 48 * time.Hour

// Quota counts ingested bytes per application and day. Counting is exact across
// collector nodes because it happens inside Redis (docs/architecture.md §3.2).
type Quota struct {
	client redis.UniversalClient
	keys   Keys
	ttl    time.Duration
}

// quotaAddScript increments the counter, sets the TTL on the first increment and
// rolls the increment back when it would exceed the limit. It is atomic, so
// concurrent collectors can never overshoot the quota.
//
// KEYS[1]: counter key
// ARGV[1]: delta in bytes, ARGV[2]: limit (-1 = unlimited), ARGV[3]: ttl seconds
// Returns {used, allowed} where allowed is 1 or 0.
var quotaAddScript = redis.NewScript(`
local key = KEYS[1]
local delta = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])
local used = redis.call('INCRBY', key, delta)
if redis.call('TTL', key) < 0 then
  redis.call('EXPIRE', key, ttl)
end
if limit >= 0 and used > limit then
  used = redis.call('DECRBY', key, delta)
  return {used, 0}
end
return {used, 1}
`)

// NewQuota returns a quota counter. Counters live for DefaultQuotaTTL.
func NewQuota(client redis.UniversalClient, keys Keys) *Quota {
	return &Quota{client: client, keys: keys, ttl: DefaultQuotaTTL}
}

// Key returns the counter key for one application and day (`<prefix>quota:<app>:<yyyymmdd>`).
func (q *Quota) Key(app int64, day string) string {
	return q.keys.Join("quota", strconv.FormatInt(app, 10), day)
}

// Add adds n bytes to the day's counter and reports the resulting usage. When
// limit is non-nil and the addition would exceed it, the increment is rolled
// back and allowed is false (used then reports the pre-existing usage).
// A negative limit is treated as "no limit" like a nil limit.
func (q *Quota) Add(ctx context.Context, app int64, day string, n int64, limit *int64) (used int64, allowed bool, err error) {
	if q == nil || q.client == nil {
		return 0, false, errors.New("redisx: quota has no redis client")
	}
	if day == "" {
		return 0, false, errors.New("redisx: empty quota day")
	}
	if n < 0 {
		return 0, false, fmt.Errorf("redisx: negative quota delta %d", n)
	}
	lim := int64(-1)
	if limit != nil {
		lim = *limit
	}
	reply, err := quotaAddScript.Run(ctx, q.client, []string{q.Key(app, day)},
		n, lim, int64(q.ttl/time.Second)).Slice()
	if err != nil {
		return 0, false, fmt.Errorf("redisx: quota add app=%d day=%s: %w", app, day, err)
	}
	if len(reply) != 2 {
		return 0, false, fmt.Errorf("redisx: quota add app=%d day=%s: unexpected reply %v", app, day, reply)
	}
	used, err = replyInt64(reply[0])
	if err != nil {
		return 0, false, fmt.Errorf("redisx: quota add app=%d day=%s: %w", app, day, err)
	}
	flag, err := replyInt64(reply[1])
	if err != nil {
		return 0, false, fmt.Errorf("redisx: quota add app=%d day=%s: %w", app, day, err)
	}
	return used, flag == 1, nil
}

// Used returns the bytes counted for the application and day, 0 when the
// counter does not exist yet.
func (q *Quota) Used(ctx context.Context, app int64, day string) (int64, error) {
	if q == nil || q.client == nil {
		return 0, errors.New("redisx: quota has no redis client")
	}
	if day == "" {
		return 0, errors.New("redisx: empty quota day")
	}
	used, err := q.client.Get(ctx, q.Key(app, day)).Int64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("redisx: quota used app=%d day=%s: %w", app, day, err)
	}
	return used, nil
}

// Refund subtracts n bytes from the day's counter (never below zero) and
// reports the resulting usage. The Collector charges the quota before appending
// to the buffer so an over-quota batch is rejected early; when the append fails
// or only part of the batch is stored, the unused bytes are refunded here so a
// run of transient failures cannot exhaust the daily quota (R1-018).
func (q *Quota) Refund(ctx context.Context, app int64, day string, n int64) (int64, error) {
	if q == nil || q.client == nil {
		return 0, errors.New("redisx: quota has no redis client")
	}
	if day == "" {
		return 0, errors.New("redisx: empty quota day")
	}
	if n <= 0 {
		return q.Used(ctx, app, day)
	}
	reply, err := quotaRefundScript.Run(ctx, q.client, []string{q.Key(app, day)}, n).Int64()
	if err != nil {
		return 0, fmt.Errorf("redisx: quota refund app=%d day=%s: %w", app, day, err)
	}
	return reply, nil
}

// quotaRefundScript subtracts at most the current value, so a refund can never
// make the counter negative (e.g. after its key expired).
//
// KEYS[1]: counter key, ARGV[1]: bytes to refund
// Returns the resulting usage.
var quotaRefundScript = redis.NewScript(`
local key = KEYS[1]
local delta = tonumber(ARGV[1])
local used = tonumber(redis.call('GET', key) or '0')
if used <= 0 then
  return 0
end
if delta > used then
  delta = used
end
return redis.call('DECRBY', key, delta)
`)

// replyInt64 converts an integer element of a Lua reply.
func replyInt64(v any) (int64, error) {
	switch n := v.(type) {
	case int64:
		return n, nil
	case string:
		parsed, err := strconv.ParseInt(n, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("parse script reply %q: %w", n, err)
		}
		return parsed, nil
	case []byte:
		parsed, err := strconv.ParseInt(string(n), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("parse script reply %q: %w", n, err)
		}
		return parsed, nil
	default:
		return 0, fmt.Errorf("unexpected script reply type %T", v)
	}
}
