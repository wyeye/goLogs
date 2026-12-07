// Package testfakes provides in-memory implementations of the Ingestion ports
// for the interface (HTTP/OTLP) tests. It is imported from _test files only and
// is not part of the production pipeline.
package testfakes

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/wyeye/goLogs/server/internal/ingestion/application"
	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
)

// Key is the API key accepted by Auth.
const Key = "gl_test_key"

// Auth is an AppAuthenticator fake.
type Auth struct {
	// Identity is returned for Key.
	Identity domain.AppIdentity
	// Err, when set, is returned for every key.
	Err   error
	Calls int
}

// Authenticate implements domain.AppAuthenticator.
func (a *Auth) Authenticate(_ context.Context, apiKey string) (domain.AppIdentity, error) {
	a.Calls++
	if a.Err != nil {
		return domain.AppIdentity{}, a.Err
	}
	if apiKey != Key {
		return domain.AppIdentity{}, domain.ErrUnauthorized
	}
	return a.Identity, nil
}

// Buffer is a buffer.Buffer fake that records appended entries.
type Buffer struct {
	mu             sync.Mutex
	entries        []buffer.Entry
	PartitionsN    int
	AppendErr      error
	StatsValue     *buffer.Stats
	StatsErr       error
	StatsCalls     int
	AppendAttempts int
	// AppendGate, when non-nil, blocks every Append until a value is received (or
	// the channel is closed). AppendRunning, when non-nil, is signalled once per
	// Append call as soon as it starts.
	AppendGate    chan struct{}
	AppendRunning chan struct{}
}

// NewBuffer returns a fake buffer with the given number of partitions.
func NewBuffer(partitions int) *Buffer { return &Buffer{PartitionsN: partitions} }

// Partitions implements buffer.Buffer.
func (b *Buffer) Partitions() int { return b.PartitionsN }

// Append implements buffer.Buffer.
func (b *Buffer) Append(_ context.Context, partition int, e buffer.Entry) (string, error) {
	if b.AppendRunning != nil {
		select {
		case b.AppendRunning <- struct{}{}:
		default:
		}
	}
	if b.AppendGate != nil {
		<-b.AppendGate
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.AppendAttempts++
	if b.AppendErr != nil {
		return "", b.AppendErr
	}
	e.Partition = partition
	e.Payload = append([]byte(nil), e.Payload...)
	b.entries = append(b.entries, e)
	return fmt.Sprintf("%d-0", len(b.entries)), nil
}

// NewConsumer implements buffer.Buffer.
func (b *Buffer) NewConsumer(string, int, string) (buffer.Consumer, error) {
	return nil, errors.New("testfakes.Buffer: no consumers")
}

// Stats implements buffer.Buffer.
func (b *Buffer) Stats(context.Context) (buffer.Stats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.StatsCalls++
	if b.StatsErr != nil {
		return buffer.Stats{}, b.StatsErr
	}
	if b.StatsValue != nil {
		return *b.StatsValue, nil
	}
	return buffer.Stats{}, nil
}

// Trim implements buffer.Buffer.
func (b *Buffer) Trim(context.Context, ...string) error { return nil }

// TrimHard implements buffer.Buffer (the fake never trims).
func (b *Buffer) TrimHard(context.Context, int64) (int64, int64, error) { return 0, 0, nil }

// Reset drops the recorded entries (used by benchmarks).
func (b *Buffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.entries = nil
}

// Entries returns the recorded entries.
func (b *Buffer) Entries() []buffer.Entry {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]buffer.Entry, len(b.entries))
	for i := range b.entries {
		e := b.entries[i]
		e.Payload = append([]byte(nil), e.Payload...)
		out[i] = e
	}
	return out
}

// SetAppendErr sets the error Append returns ("" clears it).
func (b *Buffer) SetAppendErr(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.AppendErr = err
}

// Deduper is a BatchDeduper fake implementing the same token-checked state
// machine as the Redis one.
type Deduper struct {
	mu     sync.Mutex
	state  map[string]string // key -> "p:<token>" or "d"
	Err    error
	Forgot []string
}

// NewDeduper returns an empty fake deduper.
func NewDeduper() *Deduper { return &Deduper{state: map[string]string{}} }

func dedupeKey(app int64, batchID string, part int) string {
	return fmt.Sprintf("%d/%s/%d", app, batchID, part)
}

// Begin implements application.BatchDeduper.
func (d *Deduper) Begin(_ context.Context, app int64, batchID string, part int, token string) (application.BatchState, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Err != nil {
		return 0, d.Err
	}
	k := dedupeKey(app, batchID, part)
	switch cur := d.state[k]; {
	case cur == "":
		d.state[k] = "p:" + token
		return application.BatchNew, nil
	case cur == "d":
		return application.BatchDone, nil
	case cur == "p:"+token:
		return application.BatchNew, nil
	default:
		return application.BatchPending, nil
	}
}

// Complete implements application.BatchDeduper.
func (d *Deduper) Complete(_ context.Context, app int64, batchID string, part int, token string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := dedupeKey(app, batchID, part)
	if d.state[k] == "p:"+token {
		d.state[k] = "d"
	}
	return nil
}

// Forget implements application.BatchDeduper.
func (d *Deduper) Forget(_ context.Context, app int64, batchID string, part int, token string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := dedupeKey(app, batchID, part)
	d.Forgot = append(d.Forgot, k)
	if d.state[k] == "p:"+token {
		delete(d.state, k)
	}
	return nil
}

// Done marks a part as stored (tests that pre-seed an already accepted batch).
func (d *Deduper) Done(app int64, batchID string, part int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.state[dedupeKey(app, batchID, part)] = "d"
}

// Quota is a QuotaCounter fake.
type Quota struct {
	mu   sync.Mutex
	Used int64
	Day  string
	Err  error
}

// Add implements application.QuotaCounter.
func (q *Quota) Add(_ context.Context, _ int64, day string, n int64, limit *int64) (int64, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.Day = day
	if q.Err != nil {
		return 0, false, q.Err
	}
	if limit != nil && *limit > 0 && q.Used+n > *limit {
		return q.Used, false, nil
	}
	q.Used += n
	return q.Used, true, nil
}

// Refund implements application.QuotaCounter.
func (q *Quota) Refund(_ context.Context, _ int64, _ string, n int64) (int64, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.Err != nil {
		return q.Used, q.Err
	}
	q.Used -= n
	if q.Used < 0 {
		q.Used = 0
	}
	return q.Used, nil
}

// Tail is a Tail fake.
type Tail struct {
	mu        sync.Mutex
	watched   map[string]bool
	published map[string][][]byte
	Err       error
}

// NewTail returns a tail fake with nothing watched.
func NewTail() *Tail {
	return &Tail{watched: map[string]bool{}, published: map[string][][]byte{}}
}

// Watch marks a service as watched.
func (t *Tail) Watch(service string, watched bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.watched[service] = watched
}

// IsWatched implements application.Tail.
func (t *Tail) IsWatched(_ context.Context, service string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.watched[service]
}

// Publish implements application.Tail.
func (t *Tail) Publish(_ context.Context, service string, payload []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.Err != nil {
		return t.Err
	}
	t.published[service] = append(t.published[service], append([]byte(nil), payload...))
	return nil
}

// Published returns the payloads published for a service.
func (t *Tail) Published(service string) [][]byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([][]byte(nil), t.published[service]...)
}
