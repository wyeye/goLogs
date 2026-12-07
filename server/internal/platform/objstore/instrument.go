package objstore

import (
	"context"
	"errors"
	"io"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// CountSnapshot is a point-in-time snapshot of a [CountingStore]'s counters.
type CountSnapshot struct {
	// Gets is the number of GetRange calls (successful and failed).
	Gets int64
	// GetBytes is the number of bytes actually read from the readers returned
	// by GetRange. A caller that reads only part of a range is only counted for
	// the bytes it read.
	GetBytes int64
	// Puts is the number of Put calls.
	Puts int64
	// PutBytes is the number of body bytes the store consumed during Put.
	PutBytes int64
	// Heads is the number of Head calls.
	Heads int64
	// Lists is the number of List calls.
	Lists int64
	// Deletes is the number of Delete calls.
	Deletes int64
}

// CountingStore wraps a [Store] and counts requests and bytes. It is used to
// measure how many object-store operations a code path really performs
// (docs/perf-design.md §6: GETs per cold footer load, GETs/PUTs per merge).
//
// All methods are safe for concurrent use. A nil *CountingStore counts nothing
// and returns an error from every request.
type CountingStore struct {
	inner Store

	gets     atomic.Int64
	getBytes atomic.Int64
	puts     atomic.Int64
	putBytes atomic.Int64
	heads    atomic.Int64
	lists    atomic.Int64
	deletes  atomic.Int64
}

var _ Store = (*CountingStore)(nil)

// errNoInnerStore is returned when a wrapper has no inner store (a nil argument
// to NewCounting/NewLatency).
var errNoInnerStore = errors.New("objstore: instrumented store has no inner store")

// NewCounting returns a Store that delegates to inner and counts its
// operations. inner must not be nil.
func NewCounting(inner Store) *CountingStore { return &CountingStore{inner: inner} }

// GetRanges returns the number of GetRange calls since the last Reset.
func (c *CountingStore) GetRanges() int64 {
	if c == nil {
		return 0
	}
	return c.gets.Load()
}

// GetBytes returns the number of bytes read from range readers since the last
// Reset.
func (c *CountingStore) GetBytes() int64 {
	if c == nil {
		return 0
	}
	return c.getBytes.Load()
}

// Puts returns the number of Put calls since the last Reset.
func (c *CountingStore) Puts() int64 {
	if c == nil {
		return 0
	}
	return c.puts.Load()
}

// PutBytes returns the number of body bytes consumed by Put since the last
// Reset.
func (c *CountingStore) PutBytes() int64 {
	if c == nil {
		return 0
	}
	return c.putBytes.Load()
}

// Heads returns the number of Head calls since the last Reset.
func (c *CountingStore) Heads() int64 {
	if c == nil {
		return 0
	}
	return c.heads.Load()
}

// Lists returns the number of List calls since the last Reset.
func (c *CountingStore) Lists() int64 {
	if c == nil {
		return 0
	}
	return c.lists.Load()
}

// Deletes returns the number of Delete calls since the last Reset.
func (c *CountingStore) Deletes() int64 {
	if c == nil {
		return 0
	}
	return c.deletes.Load()
}

// Reset zeroes every counter. The wrapped store is untouched.
func (c *CountingStore) Reset() {
	if c == nil {
		return
	}
	c.gets.Store(0)
	c.getBytes.Store(0)
	c.puts.Store(0)
	c.putBytes.Store(0)
	c.heads.Store(0)
	c.lists.Store(0)
	c.deletes.Store(0)
}

// Snapshot returns all counters at once, so a report cannot mix values read
// before and after a concurrent operation.
func (c *CountingStore) Snapshot() CountSnapshot {
	if c == nil {
		return CountSnapshot{}
	}
	return CountSnapshot{
		Gets:     c.gets.Load(),
		GetBytes: c.getBytes.Load(),
		Puts:     c.puts.Load(),
		PutBytes: c.putBytes.Load(),
		Heads:    c.heads.Load(),
		Lists:    c.lists.Load(),
		Deletes:  c.deletes.Load(),
	}
}

// Put implements Store.
func (c *CountingStore) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	if c == nil || c.inner == nil {
		return errNoInnerStore
	}
	c.puts.Add(1)
	if body != nil {
		body = &countingReader{r: body, n: &c.putBytes}
	}
	return c.inner.Put(ctx, key, body, size, meta)
}

// Head implements Store.
func (c *CountingStore) Head(ctx context.Context, key string) (ObjectInfo, error) {
	if c == nil || c.inner == nil {
		return ObjectInfo{}, errNoInnerStore
	}
	c.heads.Add(1)
	return c.inner.Head(ctx, key)
}

// GetRange implements Store.
func (c *CountingStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	if c == nil || c.inner == nil {
		return nil, errNoInnerStore
	}
	c.gets.Add(1)
	rc, err := c.inner.GetRange(ctx, key, off, length)
	if err != nil {
		return nil, err
	}
	if rc == nil {
		return nil, nil
	}
	return &countingReadCloser{rc: rc, n: &c.getBytes}, nil
}

// Delete implements Store.
func (c *CountingStore) Delete(ctx context.Context, key string) error {
	if c == nil || c.inner == nil {
		return errNoInnerStore
	}
	c.deletes.Add(1)
	return c.inner.Delete(ctx, key)
}

// List implements Store.
func (c *CountingStore) List(ctx context.Context, prefix string, fn func(ObjectInfo) error) error {
	if c == nil || c.inner == nil {
		return errNoInnerStore
	}
	c.lists.Add(1)
	return c.inner.List(ctx, prefix, fn)
}

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n *atomic.Int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		r.n.Add(int64(n))
	}
	return n, err
}

// countingReadCloser counts the bytes read from a range reader.
type countingReadCloser struct {
	rc io.ReadCloser
	n  *atomic.Int64
}

func (r *countingReadCloser) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	if n > 0 {
		r.n.Add(int64(n))
	}
	return n, err
}

func (r *countingReadCloser) Close() error { return r.rc.Close() }

// LatencyConfig configures the simulated network round-trip of [NewLatency].
//
// The delay of one request is Base + rand[0,Jitter) + PerMiB*size, where size
// is the request size in bytes: the range length for GetRange, the object size
// for Put and 0 for Head. It models a remote object store whose latency is
// dominated by the round-trip time plus a transfer time proportional to the
// payload.
type LatencyConfig struct {
	// Base is the fixed part of the delay (e.g. 30ms for S3 first-byte latency).
	Base time.Duration
	// Jitter widens Base by a uniformly random [0,Jitter) amount.
	Jitter time.Duration
	// PerMiB is the additional delay per MiB transferred.
	PerMiB time.Duration
	// Seed makes the jitter sequence reproducible: two stores built with the
	// same Seed and driven by the same sequence of calls return the same
	// delays. Concurrent callers draw in lock order, so only a
	// single-goroutine call sequence is exactly reproducible.
	Seed int64
}

// miB is one mebibyte in bytes, the unit of LatencyConfig.PerMiB.
const miB = int64(1 << 20)

// maxLatencySize caps the size used for the PerMiB term so a hostile or buggy
// caller cannot overflow the duration arithmetic.
const maxLatencySize = int64(1) << 40 // 1 TiB

// latencyStore is the Store returned by NewLatency.
type latencyStore struct {
	inner Store
	cfg   LatencyConfig

	mu  sync.Mutex
	rng *rand.Rand
}

var _ Store = (*latencyStore)(nil)

// NewLatency returns a Store that delegates to inner but sleeps the simulated
// request latency before every GetRange, Put and Head, honouring the context
// while it waits (context.Canceled / context.DeadlineExceeded are returned
// instead of the inner store's result). inner must not be nil.
//
// It is meant for benchmarks and tests that need realistic object-store
// round-trip times (docs/perf-design.md §6): wrap objstore.Memory with
// NewLatency(mem, LatencyConfig{Base: 30*time.Millisecond, Jitter: 15*time.Millisecond,
// PerMiB: 5*time.Millisecond, Seed: 1}).
func NewLatency(inner Store, cfg LatencyConfig) Store {
	return &latencyStore{inner: inner, cfg: cfg, rng: rand.New(rand.NewSource(cfg.Seed))}
}

// nextDelay returns (and consumes) the delay of one request of size bytes.
func (l *latencyStore) nextDelay(size int64) time.Duration {
	d := l.cfg.Base
	if l.cfg.Jitter > 0 {
		l.mu.Lock()
		j := l.rng.Int63n(int64(l.cfg.Jitter))
		l.mu.Unlock()
		d += time.Duration(j)
	}
	if l.cfg.PerMiB > 0 && size > 0 {
		if size > maxLatencySize {
			size = maxLatencySize
		}
		whole, rem := size/miB, size%miB
		d += time.Duration(whole)*l.cfg.PerMiB + time.Duration(int64(l.cfg.PerMiB)*rem/miB)
	}
	return d
}

// sleep waits for d or until ctx is done.
func sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Put implements Store.
func (l *latencyStore) Put(ctx context.Context, key string, body io.Reader, size int64, meta map[string]string) error {
	if l.inner == nil {
		return errNoInnerStore
	}
	if err := sleep(ctx, l.nextDelay(size)); err != nil {
		return err
	}
	return l.inner.Put(ctx, key, body, size, meta)
}

// Head implements Store.
func (l *latencyStore) Head(ctx context.Context, key string) (ObjectInfo, error) {
	if l.inner == nil {
		return ObjectInfo{}, errNoInnerStore
	}
	if err := sleep(ctx, l.nextDelay(0)); err != nil {
		return ObjectInfo{}, err
	}
	return l.inner.Head(ctx, key)
}

// GetRange implements Store. A negative length ("until the end of the object")
// contributes no PerMiB term because the size is not known before the read.
func (l *latencyStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	if l.inner == nil {
		return nil, errNoInnerStore
	}
	if err := sleep(ctx, l.nextDelay(length)); err != nil {
		return nil, err
	}
	return l.inner.GetRange(ctx, key, off, length)
}

// Delete implements Store.
func (l *latencyStore) Delete(ctx context.Context, key string) error {
	if l.inner == nil {
		return errNoInnerStore
	}
	return l.inner.Delete(ctx, key)
}

// List implements Store.
func (l *latencyStore) List(ctx context.Context, prefix string, fn func(ObjectInfo) error) error {
	if l.inner == nil {
		return errNoInnerStore
	}
	return l.inner.List(ctx, prefix, fn)
}
