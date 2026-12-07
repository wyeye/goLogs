package application

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testAPIKey is the only API key the fake authenticator accepts.
const testAPIKey = "gl_test_key"

var testNow = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

// fakeAuth resolves one key and maps the reserved keys to errors. It is safe for
// concurrent use (the group-commit tests ingest from several goroutines).
type fakeAuth struct {
	mu       sync.Mutex
	identity domain.AppIdentity
	err      error
	calls    int
}

func (a *fakeAuth) Authenticate(_ context.Context, apiKey string) (domain.AppIdentity, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	if a.err != nil {
		return domain.AppIdentity{}, a.err
	}
	if apiKey != testAPIKey {
		return domain.AppIdentity{}, domain.ErrUnauthorized
	}
	return a.identity, nil
}

// fakeRules returns a fixed rule list.
type fakeRules struct {
	rules []domain.SamplingRule
	err   error
}

func (r *fakeRules) Rules(context.Context, int64) ([]domain.SamplingRule, error) {
	return r.rules, r.err
}

// fakeObserver records sightings.
type fakeObserver struct {
	mu   sync.Mutex
	seen []domain.Resource
	err  error
}

func (o *fakeObserver) Observe(_ context.Context, _ int64, res domain.Resource, _ int64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.seen = append(o.seen, res)
	return o.err
}

// fakeUsage records usage deltas.
type fakeUsage struct {
	mu     sync.Mutex
	deltas []domain.UsageDelta
}

func (u *fakeUsage) Record(d domain.UsageDelta) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.deltas = append(u.deltas, d)
}

func (u *fakeUsage) all() []domain.UsageDelta {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]domain.UsageDelta(nil), u.deltas...)
}

// fakeBuffer is an in-memory Buffer fake.
type fakeBuffer struct {
	mu         sync.Mutex
	entries    []buffer.Entry
	partitions int
	appendErr  error
	stats      *buffer.Stats
	statsErr   error
	appends    int
}

func newFakeBuffer() *fakeBuffer { return &fakeBuffer{partitions: 4} }

func (b *fakeBuffer) Partitions() int { return b.partitions }

func (b *fakeBuffer) Append(_ context.Context, partition int, e buffer.Entry) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.appends++
	if b.appendErr != nil {
		return "", b.appendErr
	}
	e.Partition = partition
	e.Payload = append([]byte(nil), e.Payload...)
	e.HotPayload = append([]byte(nil), e.HotPayload...)
	b.entries = append(b.entries, e)
	return fmt.Sprintf("%d-0", len(b.entries)), nil
}

func (b *fakeBuffer) NewConsumer(string, int, string) (buffer.Consumer, error) {
	return nil, errors.New("fakeBuffer: no consumers")
}

func (b *fakeBuffer) Stats(context.Context) (buffer.Stats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.statsErr != nil {
		return buffer.Stats{}, b.statsErr
	}
	if b.stats != nil {
		return *b.stats, nil
	}
	return buffer.Stats{Partitions: []buffer.PartitionStats{{Partition: 0}}}, nil
}

func (b *fakeBuffer) Trim(context.Context, ...string) error { return nil }

func (b *fakeBuffer) TrimHard(context.Context, int64) (int64, int64, error) { return 0, 0, nil }

// counts returns the number of Append calls and the entries stored so far.
func (b *fakeBuffer) counts() (int, []buffer.Entry) {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]buffer.Entry, len(b.entries))
	copy(out, b.entries)
	return b.appends, out
}

func (b *fakeBuffer) snapshot() []buffer.Entry {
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

// fakeDeduper is an in-memory BatchDeduper with the same token-checked state
// machine as the Redis implementation.
type fakeDeduper struct {
	mu     sync.Mutex
	state  map[string]string // key -> "p:<token>" or "d"
	err    error
	forgot []string
}

func newFakeDeduper() *fakeDeduper { return &fakeDeduper{state: map[string]string{}} }

func (d *fakeDeduper) key(app int64, batchID string, part int) string {
	return fmt.Sprintf("%d/%s/%d", app, batchID, part)
}

func (d *fakeDeduper) Begin(_ context.Context, app int64, batchID string, part int, token string) (BatchState, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return 0, d.err
	}
	k := d.key(app, batchID, part)
	switch cur := d.state[k]; {
	case cur == "":
		d.state[k] = "p:" + token
		return BatchNew, nil
	case cur == "d":
		return BatchDone, nil
	case cur == "p:"+token:
		return BatchNew, nil
	default:
		return BatchPending, nil
	}
}

func (d *fakeDeduper) Complete(_ context.Context, app int64, batchID string, part int, token string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := d.key(app, batchID, part)
	if d.state[k] == "p:"+token {
		d.state[k] = "d"
	}
	return nil
}

func (d *fakeDeduper) Forget(_ context.Context, app int64, batchID string, part int, token string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := d.key(app, batchID, part)
	d.forgot = append(d.forgot, k)
	if d.state[k] == "p:"+token {
		delete(d.state, k)
	}
	return nil
}

// markDone seeds an already stored part.
func (d *fakeDeduper) markDone(app int64, batchID string, part int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.state[d.key(app, batchID, part)] = "d"
}

// markPending seeds a part owned by another in-flight attempt.
func (d *fakeDeduper) markPending(app int64, batchID string, part int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.state[d.key(app, batchID, part)] = "p:other-attempt"
}

// fakeQuota is an in-memory QuotaCounter.
type fakeQuota struct {
	mu    sync.Mutex
	used  int64
	day   string
	err   error
	calls int
}

func (q *fakeQuota) Refund(_ context.Context, _ int64, _ string, n int64) (int64, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.used -= n
	if q.used < 0 {
		q.used = 0
	}
	return q.used, nil
}

func (q *fakeQuota) Add(_ context.Context, _ int64, day string, n int64, limit *int64) (int64, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.calls++
	q.day = day
	if q.err != nil {
		return 0, false, q.err
	}
	if limit != nil && *limit > 0 && q.used+n > *limit {
		return q.used, false, nil
	}
	q.used += n
	return q.used, true, nil
}

// fakeTail records published live-tail payloads per service.
type fakeTail struct {
	mu        sync.Mutex
	watched   map[string]bool
	published map[string][][]byte
	err       error
}

func newFakeTail() *fakeTail {
	return &fakeTail{watched: map[string]bool{}, published: map[string][][]byte{}}
}

func (t *fakeTail) IsWatched(_ context.Context, service string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.watched[service]
}

func (t *fakeTail) Publish(_ context.Context, service string, payload []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return t.err
	}
	t.published[service] = append(t.published[service], append([]byte(nil), payload...))
	return nil
}

func (t *fakeTail) count(service string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.published[service])
}

// metricsRecorder records Metrics calls.
type metricsRecorder struct {
	mu                sync.Mutex
	bytes             map[string]int64
	records           map[string]int64
	dropped           map[string]int64
	rejected          map[string]int64
	requests          int
	inflight          int64
	admissionRejected int
	// group commit histograms (GroupCommitMetrics)
	groupCommitFlushes int
	groupCommitEntries int
	groupCommitWait    time.Duration
}

func newMetricsRecorder() *metricsRecorder {
	return &metricsRecorder{
		bytes: map[string]int64{}, records: map[string]int64{},
		dropped: map[string]int64{}, rejected: map[string]int64{},
	}
}

func (m *metricsRecorder) AddIngestBytes(app string, n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bytes[app] += n
}

func (m *metricsRecorder) AddIngestRecords(kind string, n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records[kind] += n
}

func (m *metricsRecorder) AddIngestDropped(reason string, n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dropped[reason] += n
}

func (m *metricsRecorder) AddIngestRejected(reason string, n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rejected[reason] += n
}

func (m *metricsRecorder) ObserveRequest(string, int, time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests++
}

func (m *metricsRecorder) SetInflightBytes(n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inflight = n
}

func (m *metricsRecorder) AddIngestAdmissionRejected() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.admissionRejected++
}

// GroupCommitFlushed implements GroupCommitMetrics.
func (m *metricsRecorder) GroupCommitFlushed(entries int, wait time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.groupCommitFlushes++
	m.groupCommitEntries += entries
	if wait > m.groupCommitWait {
		m.groupCommitWait = wait
	}
}

// testDeps builds a Deps with all fakes plus a fake clock/snowflake.
type testDeps struct {
	deps     Deps
	auth     *fakeAuth
	rules    *fakeRules
	observer *fakeObserver
	usage    *fakeUsage
	buffer   *fakeBuffer
	deduper  *fakeDeduper
	quota    *fakeQuota
	tail     *fakeTail
	metrics  *metricsRecorder
	clock    *kernel.FakeClock
}

func newTestDeps(t *testing.T) *testDeps {
	t.Helper()
	clock := kernel.NewFakeClock(testNow)
	snow, err := kernel.NewSnowflake(7)
	require.NoError(t, err)
	td := &testDeps{
		auth:     &fakeAuth{identity: domain.AppIdentity{AppID: 42, AppName: "acme"}},
		rules:    &fakeRules{},
		observer: &fakeObserver{},
		usage:    &fakeUsage{},
		buffer:   newFakeBuffer(),
		deduper:  newFakeDeduper(),
		quota:    &fakeQuota{},
		tail:     newFakeTail(),
		metrics:  newMetricsRecorder(),
		clock:    clock,
	}
	td.deps = Deps{
		Auth:     td.auth,
		Rules:    td.rules,
		Observer: td.observer,
		Usage:    td.usage,
		Buffer:   td.buffer,
		IDs:      snow,
		Clock:    clock,
		Metrics:  td.metrics,
		Deduper:  td.deduper,
		Quota:    td.quota,
		Tail:     td.tail,
	}
	return td
}

// newTestService builds a service with the test dependencies and a Config
// mutated by the caller.
func newTestService(t *testing.T, td *testDeps, mutate func(*Config)) *Service {
	t.Helper()
	cfg := Config{
		RateLimitEnabled:    false,
		QuotaEnabled:        true,
		TailEnabled:         true,
		BackpressureEnabled: false,
		SpreadServices:      nil,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	s, err := NewService(cfg, td.deps)
	require.NoError(t, err)
	return s
}

// batchTail is a fakeTail that also implements BatchTail and counts round trips.
type batchTail struct {
	*fakeTail
	batches int
}

func (t *batchTail) PublishMany(_ context.Context, service string, payloads [][]byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.batches++
	for _, p := range payloads {
		t.published[service] = append(t.published[service], append([]byte(nil), p...))
	}
	return nil
}
