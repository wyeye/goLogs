package application

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// TestDeterministicRecordIDPerBatchRetry: retrying the same batch_id (even at a
// later receive time and after the dedupe cache was lost) must generate the
// exact same record ids, so the hot INSERT IGNORE and cold segment dedupe work.
func TestDeterministicRecordIDPerBatchRetry(t *testing.T) {
	body := logBody(t, "b-deterministic",
		rec(testNow.UnixMicro(), "INFO", "m0"),
		rec(testNow.UnixMicro(), "WARN", "m1"),
		rec(testNow.UnixMicro(), "ERROR", "m2"),
	)

	run := func(advance time.Duration) []kernel.RecordID {
		td := newTestDeps(t)
		td.clock.Advance(advance)
		td.rules.rules = []domain.SamplingRule{{Service: "", LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo, Action: domain.SamplingDrop, Priority: 1}}
		// Disable the fast-path dedupe so the retry reaches the append path.
		td.deps.Deduper = nil
		s := newTestService(t, td, nil)
		res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-deterministic")
		require.Nil(t, perr)
		require.Equal(t, 2, res.Accepted)
		recs := decodeEntries(t, td.buffer.snapshot())
		require.Len(t, recs, 2)
		ids := make([]kernel.RecordID, len(recs))
		for i := range recs {
			ids[i] = recs[i].ID
			require.Positive(t, int64(ids[i]))
		}
		require.Less(t, int64(ids[0]), int64(ids[1]), "ids stay strictly increasing within the batch")
		return ids
	}

	first := run(0)
	retry := run(2 * time.Hour)
	require.Equal(t, first, retry, "same batch_id and record index must reproduce identical ids")

	// A different batch id produces different ids.
	td := newTestDeps(t)
	td.deps.Deduper = nil
	s := newTestService(t, td, nil)
	otherBody := logBody(t, "b-other", rec(testNow.UnixMicro(), "WARN", "m1"))
	_, perr := s.IngestLogs(context.Background(), testAPIKey, otherBody, "b-other")
	require.Nil(t, perr)
	other := decodeEntries(t, td.buffer.snapshot())[0].ID
	require.NotEqual(t, first[1], other)
}

// gatedFakeBuffer blocks Append until release is closed and signals started.
type gatedFakeBuffer struct {
	*fakeBuffer
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *gatedFakeBuffer) Append(ctx context.Context, partition int, e buffer.Entry) (string, error) {
	b.once.Do(func() { close(b.started) })
	select {
	case <-b.release:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	return b.fakeBuffer.Append(ctx, partition, e)
}

// TestGroupCommitCancelKeepsDedupeMarkerAndNoDuplicateWrite: cancelling after a
// group-commit request was accepted must not roll back its dedupe marker while
// the flush may still write the entry. The flush outcome then completes the
// marker so a retry is a duplicate instead of appending the records again.
func TestGroupCommitCancelKeepsDedupeMarkerAndNoDuplicateWrite(t *testing.T) {
	td := newTestDeps(t)
	gate := &gatedFakeBuffer{
		fakeBuffer: td.buffer,
		started:    make(chan struct{}),
		release:    make(chan struct{}),
	}
	td.deps.Buffer = gate
	s := newTestService(t, td, nil)
	s.group = newGroupCommit(10*time.Millisecond, 1<<20, gate, kernel.SystemClock{}, td.metrics, gcLogger())
	nowUS := testNow.UnixMicro()
	body := logBody(t, "b-cancel-gc", rec(nowUS, "WARN", "m0"), rec(nowUS, "ERROR", "m1"))

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan *domain.ProtocolError, 1)
	go func() {
		_, perr := s.IngestLogs(ctx, testAPIKey, body, "b-cancel-gc")
		result <- perr
	}()

	<-gate.started // the group commit flush is now in Append
	cancel()
	var perr *domain.ProtocolError
	select {
	case perr = <-result:
	case <-time.After(3 * time.Second):
		t.Fatal("cancelled ingest did not return")
	}
	require.NotNil(t, perr)
	require.Equal(t, 503, perr.Status)

	// The marker must not have been released on the cancellation path.
	td.deduper.mu.Lock()
	forgot := append([]string(nil), td.deduper.forgot...)
	td.deduper.mu.Unlock()
	require.Empty(t, forgot, "an accepted group-commit request must not forget its dedupe marker")

	close(gate.release)
	require.Eventually(t, func() bool {
		td.deduper.mu.Lock()
		defer td.deduper.mu.Unlock()
		return td.deduper.state[td.deduper.key(42, "b-cancel-gc", 0)] == "d"
	}, 3*time.Second, time.Millisecond, "the async flush completes the dedupe marker")

	calls, appended := td.buffer.counts()
	require.Equal(t, 1, calls)
	require.Equal(t, 2, appended[0].Count)

	// A retry is now a pure duplicate: no second buffer write.
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-cancel-gc")
	require.Nil(t, perr)
	require.True(t, res.Duplicate)
	require.Zero(t, res.Accepted)
	calls2, _ := td.buffer.counts()
	require.Equal(t, calls, calls2, "no duplicate write on retry")
}

// TestQuotaRejectionRefundsRateTokens: the rate limit is charged before the
// quota check; a quota rejection must give those tokens back.
func TestQuotaRejectionRefundsRateTokens(t *testing.T) {
	td := newTestDeps(t)
	td.auth.identity.QuotaDailyBytes = ptr[int64](1)
	td.auth.identity.RateLimitBps = ptr[int64](1000)
	s := newTestService(t, td, func(c *Config) { c.RateLimitEnabled = true })

	padded := strings.Repeat("x", 3000)
	body := logBody(t, "b-quota-rate", rec(testNow.UnixMicro(), "INFO", padded))
	_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.NotNil(t, perr)
	require.Equal(t, 429, perr.Status)
	require.Equal(t, domain.CodeQuotaExceeded, perr.Code)

	// Without the refund the bucket (4 KiB capacity) would still be exhausted by
	// the first ~3 KiB request; with it the same request fits.
	td.auth.identity.QuotaDailyBytes = nil
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr, "quota rejection must refund the rate tokens")
	require.Equal(t, 1, res.Accepted)
}

// TestPartialAppendUsageAndMetrics: records appended before a failure are
// accounted exactly once, and Warn/Error counts only include the appended
// records (not the ones that failed to append).
func TestPartialAppendUsageAndMetrics(t *testing.T) {
	td := newTestDeps(t)
	nowUS := testNow.UnixMicro()
	body := logBody(t, "b-partial-metrics",
		rec(nowUS, "WARN", "warn-first"),
		rec(nowUS, "ERROR", "error-second"),
	)
	failing := &failingPartBuffer{fakeBuffer: td.buffer, failAt: 1}
	td.deps.Buffer = failing
	s := newTestService(t, td, func(c *Config) { c.EntryTargetBytes = 1 })

	_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-partial-metrics")
	require.NotNil(t, perr)
	require.Equal(t, 503, perr.Status)

	deltas := td.usage.all()
	require.Len(t, deltas, 1, "the appended part must still be accounted on failure")
	require.EqualValues(t, 1, deltas[0].Records)
	require.EqualValues(t, 1, deltas[0].WarnCount)
	require.Zero(t, deltas[0].ErrorCount, "the unappended ERROR record must not be counted")
	require.Positive(t, deltas[0].Bytes)
	require.Less(t, deltas[0].Bytes, int64(len(body)), "only the appended share of bytes is counted")
	require.EqualValues(t, 1, td.metrics.records["log"])

	failing.mu.Lock()
	failing.failAt = -1
	failing.mu.Unlock()
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-partial-metrics")
	require.Nil(t, perr)
	require.Equal(t, 1, res.Accepted)

	deltas = td.usage.all()
	require.Len(t, deltas, 2)
	require.EqualValues(t, 1, deltas[1].Records)
	require.Zero(t, deltas[1].WarnCount)
	require.EqualValues(t, 1, deltas[1].ErrorCount, "only the retried ERROR record is counted")
	require.EqualValues(t, 2, td.metrics.records["log"])
	diff := td.metrics.bytes["acme"] - int64(len(body))
	if diff < 0 {
		diff = -diff
	}
	require.LessOrEqual(t, diff, int64(2), "bytes across both attempts sum to the request size")
}

// TestPartialAppendCancelledContextUsage: a request cancelled after the first
// part was appended still accounts for that part and accounts it once.
func TestPartialAppendCancelledContextUsage(t *testing.T) {
	td := newTestDeps(t)
	nowUS := testNow.UnixMicro()
	body := logBody(t, "b-cancel-partial",
		rec(nowUS, "ERROR", "err-first"),
		rec(nowUS, "WARN", "warn-second"),
	)
	ctx, cancel := context.WithCancel(context.Background())
	buf := &cancelOnCallBuffer{fakeBuffer: td.buffer, cancelAt: 1, cancel: cancel}
	td.deps.Buffer = buf
	s := newTestService(t, td, func(c *Config) { c.EntryTargetBytes = 1 })

	_, perr := s.IngestLogs(ctx, testAPIKey, body, "b-cancel-partial")
	require.NotNil(t, perr)
	deltas := td.usage.all()
	require.Len(t, deltas, 1)
	require.EqualValues(t, 1, deltas[0].Records)
	require.EqualValues(t, 1, deltas[0].ErrorCount)
	require.Zero(t, deltas[0].WarnCount)
}

// cancelOnCallBuffer cancels the request context during the Append call whose
// zero-based index equals cancelAt, then returns the context error.
type cancelOnCallBuffer struct {
	*fakeBuffer
	cancelAt int
	cancel   context.CancelFunc
	calls    int
	mu       sync.Mutex
}

func (b *cancelOnCallBuffer) Append(ctx context.Context, partition int, e buffer.Entry) (string, error) {
	b.mu.Lock()
	n := b.calls
	b.calls++
	b.mu.Unlock()
	if n == b.cancelAt {
		b.cancel()
		return "", ctx.Err()
	}
	return b.fakeBuffer.Append(ctx, partition, e)
}

