package application

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// failingPartBuffer fails the Append of the n-th part (0-based) only.
type failingPartBuffer struct {
	*fakeBuffer
	failAt int
	calls  int
	mu     sync.Mutex
}

func (b *failingPartBuffer) Append(ctx context.Context, partition int, e buffer.Entry) (string, error) {
	b.mu.Lock()
	n := b.calls
	b.calls++
	b.mu.Unlock()
	if n == b.failAt {
		return "", errors.New("redis append failed")
	}
	return b.fakeBuffer.Append(ctx, partition, e)
}

// TestIngestRetryAfterPartialAppendHasNoDuplicates is the R1-008 regression test:
// when the second buffer part of a batch fails, the SDK retry of the whole batch
// must append only the missing part, not duplicate the records that already made
// it into the buffer.
func TestIngestRetryAfterPartialAppendHasNoDuplicates(t *testing.T) {
	td := newTestDeps(t)
	// Small entries force several parts per batch.
	s := newTestService(t, td, func(c *Config) { c.EntryTargetBytes = 200 })
	nowUS := testNow.UnixMicro()
	body := logBody(t, "b-partial",
		rec(nowUS, "INFO", "m0"), rec(nowUS, "INFO", "m1"), rec(nowUS, "INFO", "m2"),
		rec(nowUS, "INFO", "m3"), rec(nowUS, "INFO", "m4"), rec(nowUS, "INFO", "m5"),
	)

	failing := &failingPartBuffer{fakeBuffer: td.buffer, failAt: 1}
	td.deps.Buffer = failing
	s = newTestService(t, td, func(c *Config) { c.EntryTargetBytes = 200 })

	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-partial")
	require.NotNil(t, perr)
	require.Equal(t, 503, perr.Status)
	require.Equal(t, domain.CodeBackendUnavailable, perr.Code)
	firstAttempt := td.buffer.snapshot()
	require.NotEmpty(t, firstAttempt, "the parts before the failure are stored")
	accepted := 0
	for _, e := range firstAttempt {
		accepted += e.Count
	}
	require.Greater(t, accepted, 0)
	require.Less(t, accepted, 6)

	// The retry: the parts that already made it are recognised as stored, only
	// the tail is appended.
	failing.mu.Lock()
	failing.failAt = -1
	failing.mu.Unlock()
	res, perr = s.IngestLogs(context.Background(), testAPIKey, body, "b-partial")
	require.Nil(t, perr)
	require.False(t, res.Duplicate, "a partially stored batch is not a duplicate")
	require.Equal(t, 6-accepted, res.Accepted)

	// Every record is in the buffer exactly once, with the same ids as a single
	// successful delivery would have produced (no duplicate records).
	recs := decodeEntries(t, td.buffer.snapshot())
	require.Len(t, recs, 6)
	seen := map[kernel.RecordID]bool{}
	for _, r := range recs {
		require.False(t, seen[r.ID], "record %d duplicated", r.TsUS)
		seen[r.ID] = true
	}

	// A third delivery of the same batch is a pure duplicate.
	dropped := len(td.buffer.snapshot())
	res, perr = s.IngestLogs(context.Background(), testAPIKey, body, "b-partial")
	require.Nil(t, perr)
	require.True(t, res.Duplicate)
	require.Zero(t, res.Accepted)
	require.Len(t, td.buffer.snapshot(), dropped)
}

// TestIngestConcurrentDuplicateIsNotAnsweredAsDuplicate is the R1-007 regression
// test: a second delivery of the same batch that arrives while the first attempt
// is still in flight must not be answered 202 duplicate (the first attempt may
// still fail and store nothing); after the first attempt stored the batch the
// duplicate answer is correct.
func TestIngestConcurrentDuplicateIsNotAnsweredAsDuplicate(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	nowUS := testNow.UnixMicro()
	body := logBody(t, "b-race", rec(nowUS, "INFO", "m"))

	// The part is owned by another in-flight attempt.
	td.deduper.markPending(42, "b-race", 0)
	_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-race")
	require.NotNil(t, perr)
	require.Equal(t, 503, perr.Status, "in-flight must be retryable, not a duplicate")
	require.Empty(t, td.buffer.snapshot())

	// Once the first attempt stored it, the same delivery is a duplicate.
	td.deduper.markDone(42, "b-race", 0)
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-race")
	require.Nil(t, perr)
	require.True(t, res.Duplicate)
	require.Zero(t, res.Accepted)
	require.Empty(t, td.buffer.snapshot())
}

// TestIngestQuotaRefundedOnFailedAppend is the R1-018 regression test: quota (and
// rate-limit) bytes are charged before the append but given back when the append
// fails, so a run of transient failures cannot exhaust the daily quota.
func TestIngestQuotaRefundedOnFailedAppend(t *testing.T) {
	td := newTestDeps(t)
	td.auth.identity.QuotaDailyBytes = ptr[int64](1 << 20)
	s := newTestService(t, td, func(c *Config) { c.RateLimitEnabled = true })
	td.auth.identity.RateLimitBps = ptr[int64](1 << 20)
	body := logBody(t, "", rec(testNow.UnixMicro(), "INFO", "m"))

	td.buffer.appendErr = errors.New("redis down")
	for i := 0; i < 3; i++ {
		_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
		require.NotNil(t, perr)
		require.Equal(t, 503, perr.Status)
	}
	td.quota.mu.Lock()
	used := td.quota.used
	td.quota.mu.Unlock()
	require.Zero(t, used, "failed appends must not consume quota")

	// A successful append charges exactly once.
	td.buffer.appendErr = nil
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "")
	require.Nil(t, perr)
	require.Equal(t, 1, res.Accepted)
	td.quota.mu.Lock()
	used = td.quota.used
	td.quota.mu.Unlock()
	require.EqualValues(t, len(body), used)
}

// revocableIDs simulates a snowflake generator whose node-id lease was lost.
type revocableIDs struct {
	mu      sync.Mutex
	lost    bool
	minted  int
	wrapped *kernel.Snowflake
}

func (g *revocableIDs) Next(at time.Time) kernel.RecordID {
	id, _ := g.NextID(at)
	return id
}

func (g *revocableIDs) NextID(at time.Time) (kernel.RecordID, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.lost {
		return 0, kernel.ErrNodeLeaseLost
	}
	g.minted++
	return g.wrapped.Next(at), nil
}

func (g *revocableIDs) Revoked() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lost
}

// TestIngestRefusedAfterNodeLeaseLost is the R1-005 regression test: once the
// snowflake node-id lease is gone the collector answers 503 and writes nothing
// instead of minting ids that collide with the new owner of the node.
func TestIngestRefusedAfterNodeLeaseLost(t *testing.T) {
	td := newTestDeps(t)
	snow, err := kernel.NewSnowflake(5)
	require.NoError(t, err)
	ids := &revocableIDs{wrapped: snow}
	td.deps.IDs = ids
	s := newTestService(t, td, nil)
	body := logBody(t, "b-lease", rec(testNow.UnixMicro(), "INFO", "m"))

	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-lease")
	require.Nil(t, perr)
	require.Equal(t, 1, res.Accepted)

	ids.mu.Lock()
	ids.lost = true
	ids.mu.Unlock()
	before := len(td.buffer.snapshot())

	_, perr = s.IngestLogs(context.Background(), testAPIKey, body, "b-lease-2")
	require.NotNil(t, perr)
	require.Equal(t, 503, perr.Status)
	require.Equal(t, domain.CodeBackendUnavailable, perr.Code)
	require.Len(t, td.buffer.snapshot(), before, "no records may be appended without ids")
}

// TestIngestBatchIDValidated is the R1-011 regression test: a huge or malformed
// batch id is rejected with 400 instead of becoming a Redis key and a log line.
func TestIngestBatchIDValidated(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	body := logBody(t, "", rec(testNow.UnixMicro(), "INFO", "m"))

	// 100 KiB header id and 100 KiB body id are both rejected.
	_, perr := s.IngestLogs(context.Background(), testAPIKey, body, fmt.Sprintf("%0100d", 0)+string(make([]byte, 100<<10)))
	require.NotNil(t, perr)
	require.Equal(t, 400, perr.Status)
	require.Equal(t, domain.CodeInvalidParam, perr.Code)

	_, perr = s.IngestLogs(context.Background(), testAPIKey, logBody(t, repeat('x', 100<<10), rec(testNow.UnixMicro(), "INFO", "m")), "")
	require.NotNil(t, perr)
	require.Equal(t, 400, perr.Status)
	require.Equal(t, domain.CodeInvalidParam, perr.Code)

	// A 64 character id and a ULID are accepted.
	for _, id := range []string{repeat('a', 64), "01J8Z3Q9X4V6M2N7P1R5T8W0YB"} {
		res, perr := s.IngestLogs(context.Background(), testAPIKey, logBody(t, id, rec(testNow.UnixMicro(), "INFO", "m")), id)
		require.Nil(t, perr, "batch id %q must be accepted", id)
		require.Equal(t, 1, res.Accepted)
	}
	// An id with a character outside [A-Za-z0-9_-] is rejected.
	_, perr = s.IngestLogs(context.Background(), testAPIKey, body, "bad id/../x")
	require.NotNil(t, perr)
	require.Equal(t, 400, perr.Status)
}

func repeat(c byte, n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = c
	}
	return string(b)
}

// limitingObserver reports the service-name limit for one service.
type limitingObserver struct {
	limit string
}

func (o *limitingObserver) Observe(_ context.Context, _ int64, res domain.Resource, _ int64) error {
	if res.Service == o.limit {
		return fmt.Errorf("%w: %s", domain.ErrServiceLimitReached, res.Service)
	}
	return nil
}

// TestIngestServiceLimitReturns422 is the R1-004 regression test: a new service
// name beyond ingest.max_services_per_app is rejected with 422 before anything
// reaches the buffer.
func TestIngestServiceLimitReturns422(t *testing.T) {
	td := newTestDeps(t)
	td.deps.Observer = &limitingObserver{limit: "flood-svc"}
	s := newTestService(t, td, func(c *Config) { c.MaxServicesPerApp = 500 })

	_, perr := s.IngestLogs(context.Background(), testAPIKey,
		logBody(t, "b-limit", rec(testNow.UnixMicro(), "INFO", "m")), "b-limit")
	require.Nil(t, perr, "an existing service name is fine")
	require.Len(t, td.buffer.snapshot(), 1)

	// The same body with the over-limit service name: the resource is part of the
	// batch, so build it by hand.
	body := logBody(t, "b-limit-2", rec(testNow.UnixMicro(), "INFO", "m"))
	body = replaceService(body, "flood-svc")
	_, perr = s.IngestLogs(context.Background(), testAPIKey, body, "b-limit-2")
	require.NotNil(t, perr)
	require.Equal(t, 422, perr.Status)
	require.Equal(t, domain.CodeServiceLimitExceeded, perr.Code)
	require.Len(t, td.buffer.snapshot(), 1, "a rejected batch must not reach the buffer")
}

// replaceService rewrites resource.service of a native batch body.
func replaceService(body []byte, service string) []byte {
	out := []byte(string(body))
	old := []byte(`"service":"order-svc"`)
	idx := indexBytes(out, old)
	if idx < 0 {
		return body
	}
	repl := []byte(`"service":"` + service + `"`)
	res := append([]byte{}, out[:idx]...)
	res = append(res, repl...)
	res = append(res, out[idx+len(old):]...)
	return res
}

func indexBytes(haystack, needle []byte) int {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		match := true
		for j := range needle {
			if haystack[i+j] != needle[j] {
				match = false
				break
			}
		}
		if match {
			return i
		}
	}
	return -1
}

// TestAdmissionBudgetRejectsConcurrentRequests is the R1-010 regression test: the
// collector's in-flight byte budget answers 429 with a Retry-After hint instead
// of holding every request's body in memory.
func TestAdmissionBudgetRejectsConcurrentRequests(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, func(c *Config) { c.MaxInflightBytes = 1000 })

	release, perr := s.Admit(400)
	require.Nil(t, perr)
	release2, perr := s.Admit(400)
	require.Nil(t, perr)
	require.EqualValues(t, 800, s.InflightBytes())

	_, perr = s.Admit(400)
	require.NotNil(t, perr, "the third 400 byte request exceeds the 1000 byte budget")
	require.Equal(t, 429, perr.Status)
	require.Equal(t, domain.CodeBackpressure, perr.Code)
	require.Positive(t, perr.RetryAfter)
	require.Equal(t, 1, td.metrics.admissionRejected)

	// Releasing is idempotent and frees the budget again.
	release()
	release()
	require.EqualValues(t, 400, s.InflightBytes())
	release3, perr := s.Admit(400)
	require.Nil(t, perr)
	release2()
	release3()
	require.Zero(t, s.InflightBytes())

	// A single request larger than the whole budget is still admitted once.
	big, perr := s.Admit(1 << 20)
	require.Nil(t, perr)
	big()
	require.Zero(t, s.InflightBytes())

	// A disabled budget admits everything.
	td2 := newTestDeps(t)
	s2 := newTestService(t, td2, func(c *Config) { c.MaxInflightBytes = -1 })
	for i := 0; i < 100; i++ {
		r, perr := s2.Admit(1 << 20)
		require.Nil(t, perr)
		defer r()
	}
}

// TestServiceLimitErrorMapping checks the 422 message names the limit.
func TestServiceLimitErrorMapping(t *testing.T) {
	perr := domain.Unprocessable(domain.CodeServiceLimitExceeded, "application %q has reached the limit of %d service names", "acme", 500)
	require.Equal(t, 422, perr.Status)
	require.Contains(t, perr.Message, "500")
}

// TestIngestOversizedRecordMapsTo413 is the C2/M4 regression test: a record that
// cannot fit into one buffer entry is a non-retryable 413 BATCH_TOO_LARGE, not a
// 503 that makes the SDK retry the poison batch forever.
func TestIngestOversizedRecordMapsTo413(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	td.buffer.appendErr = fmt.Errorf("%w: payload bigger than MaxEntryBytes", buffer.ErrEntryTooLarge)
	body := logBody(t, "b-too-big", rec(testNow.UnixMicro(), "INFO", "m"))

	_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-too-big")
	require.NotNil(t, perr)
	require.Equal(t, 413, perr.Status)
	require.Equal(t, domain.CodeBatchTooLarge, perr.Code)
	require.NotEmpty(t, td.deduper.forgot, "the dedupe part must be released so a split retry is accepted")
}

// TestIngestHugeErrorMessageIsTruncated is the M4 regression test: a 5 MiB
// error.message must be truncated during normalization, so the record fits one
// buffer entry and the batch is accepted instead of poisoning the queue.
func TestIngestHugeErrorMessageIsTruncated(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	body := []byte(`{"v":1,"batch_id":"b-poison","resource":{"service":"order-svc","instance":"pod-1"},` +
		`"logs":[{"ts_us":` + fmt.Sprint(testNow.UnixMicro()) + `,"level":"ERROR","msg":"m",` +
		`"error":{"type":"` + strings.Repeat("t", 1000) + `","message":"` + strings.Repeat("m", 5<<20) + `"}}]}`)
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-poison")
	require.Nil(t, perr)
	require.Equal(t, 1, res.Accepted)
	recs := decodeEntries(t, td.buffer.snapshot())
	require.Len(t, recs, 1)
	require.NotNil(t, recs[0].Error)
	require.Len(t, recs[0].Error.Type, domain.DefaultMaxErrorTypeBytes)
	require.Len(t, recs[0].Error.Message, domain.DefaultMaxMsgBytes)
	require.True(t, recs[0].Flags.Has(kernel.FlagTruncated))
}

// ctxTrackingDeduper records whether Complete/Forget were called with an already
// cancelled context.
type ctxTrackingDeduper struct {
	*fakeDeduper
	mu               sync.Mutex
	completeCanceled bool
	forgetCanceled   bool
}

func (d *ctxTrackingDeduper) Complete(ctx context.Context, app int64, batchID string, part int, token string) error {
	if ctx.Err() != nil {
		d.mu.Lock()
		d.completeCanceled = true
		d.mu.Unlock()
	}
	return d.fakeDeduper.Complete(ctx, app, batchID, part, token)
}

func (d *ctxTrackingDeduper) Forget(ctx context.Context, app int64, batchID string, part int, token string) error {
	if ctx.Err() != nil {
		d.mu.Lock()
		d.forgetCanceled = true
		d.mu.Unlock()
	}
	return d.fakeDeduper.Forget(ctx, app, batchID, part, token)
}

// ctxTrackingQuota records whether Refund ran with a cancelled context.
type ctxTrackingQuota struct {
	*fakeQuota
	mu             sync.Mutex
	refundCanceled bool
	refunds        int
}

func (q *ctxTrackingQuota) Refund(ctx context.Context, app int64, day string, n int64) (int64, error) {
	q.mu.Lock()
	q.refunds++
	if ctx.Err() != nil {
		q.refundCanceled = true
	}
	q.mu.Unlock()
	return q.fakeQuota.Refund(ctx, app, day, n)
}

// TestBookkeepingSurvivesCancelledRequestContext is the M5 regression test:
// after a client disconnect the dedupe marker is still completed/released and
// the quota still refunded, instead of waiting for the marker TTL.
func TestBookkeepingSurvivesCancelledRequestContext(t *testing.T) {
	t.Run("complete after success", func(t *testing.T) {
		td := newTestDeps(t)
		tracked := &ctxTrackingDeduper{fakeDeduper: td.deduper}
		td.deps.Deduper = tracked
		td.auth.identity.QuotaDailyBytes = ptr[int64](1 << 20)
		s := newTestService(t, td, nil)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		res, perr := s.IngestLogs(ctx, testAPIKey, logBody(t, "b-cancel-ok", rec(testNow.UnixMicro(), "INFO", "m")), "b-cancel-ok")
		require.Nil(t, perr)
		require.Equal(t, 1, res.Accepted)
		tracked.mu.Lock()
		canceled := tracked.completeCanceled
		tracked.mu.Unlock()
		require.False(t, canceled, "the dedupe marker must be completed with a usable context")
	})

	t.Run("forget and refund after append failure", func(t *testing.T) {
		td := newTestDeps(t)
		tracked := &ctxTrackingDeduper{fakeDeduper: td.deduper}
		quota := &ctxTrackingQuota{fakeQuota: td.quota}
		td.deps.Deduper = tracked
		td.deps.Quota = quota
		td.auth.identity.QuotaDailyBytes = ptr[int64](1 << 20)
		s := newTestService(t, td, nil)
		td.buffer.appendErr = errors.New("redis down")

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, perr := s.IngestLogs(ctx, testAPIKey, logBody(t, "b-cancel-fail", rec(testNow.UnixMicro(), "INFO", "m")), "b-cancel-fail")
		require.NotNil(t, perr)
		require.Equal(t, 503, perr.Status)

		tracked.mu.Lock()
		require.False(t, tracked.forgetCanceled, "the dedupe part must be released with a usable context")
		tracked.mu.Unlock()
		quota.mu.Lock()
		require.Equal(t, 1, quota.refunds)
		require.False(t, quota.refundCanceled, "the quota must be refunded with a usable context")
		quota.mu.Unlock()
		td.quota.mu.Lock()
		require.Zero(t, td.quota.used, "the charged bytes must be refunded")
		td.quota.mu.Unlock()
	})
}

// TestTailPublishesOnlyRecordsAppendedByThisAttempt is the N-12 regression test:
// a retry that finds some parts already stored must not publish those records to
// Live Tail again.
func TestTailPublishesOnlyRecordsAppendedByThisAttempt(t *testing.T) {
	td := newTestDeps(t)
	td.tail.watched["order-svc"] = true
	// Small entries force several parts per batch.
	s := newTestService(t, td, func(c *Config) { c.EntryTargetBytes = 200 })
	nowUS := testNow.UnixMicro()
	body := logBody(t, "b-tail",
		rec(nowUS, "INFO", "m0"), rec(nowUS, "INFO", "m1"), rec(nowUS, "INFO", "m2"),
		rec(nowUS, "INFO", "m3"), rec(nowUS, "INFO", "m4"), rec(nowUS, "INFO", "m5"),
	)
	// An earlier attempt already stored the first part.
	td.deduper.markDone(42, "b-tail", 0)

	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-tail")
	require.Nil(t, perr)
	require.Positive(t, res.Accepted)
	require.Less(t, res.Accepted, 6, "the first part must be skipped")
	require.Equal(t, res.Accepted, td.tail.count("order-svc"),
		"live tail must publish exactly the records appended by this attempt")
	require.Len(t, decodeEntries(t, td.buffer.snapshot()), res.Accepted)
}

// TestTailUsesOneBatchedPublish: a batch is published with one PublishMany call
// (one pipelined round trip) instead of one PUBLISH per record.
func TestTailUsesOneBatchedPublish(t *testing.T) {
	td := newTestDeps(t)
	bt := &batchTail{fakeTail: td.tail}
	bt.watched["order-svc"] = true
	td.deps.Tail = bt
	s := newTestService(t, td, nil)
	recs := make([]map[string]any, 0, 50)
	for i := 0; i < 50; i++ {
		recs = append(recs, rec(testNow.UnixMicro(), "INFO", fmt.Sprintf("m%d", i)))
	}
	res, perr := s.IngestLogs(context.Background(), testAPIKey, logBody(t, "b-batch", recs...), "")
	require.Nil(t, perr)
	require.Equal(t, 50, res.Accepted)
	require.Equal(t, 1, bt.batches)
	require.Equal(t, 50, bt.count("order-svc"))
}
