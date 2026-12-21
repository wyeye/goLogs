package application

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// gcLogger keeps the coalescer's diagnostics out of the test output.
func gcLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// gcBuffer is a Buffer fake that records the Appends the coalescer issues and can
// reject entries (errFor) or delay them.
type gcBuffer struct {
	mu       sync.Mutex
	calls    int
	appended []buffer.Entry
	errFor   func(buffer.Entry) error
	delay    time.Duration
	// inflight/maxInflight track concurrent Append calls.
	inflight, maxInflight int
}

func (b *gcBuffer) Partitions() int { return 1 }

func (b *gcBuffer) Append(ctx context.Context, partition int, e buffer.Entry) (string, error) {
	b.mu.Lock()
	b.inflight++
	if b.inflight > b.maxInflight {
		b.maxInflight = b.inflight
	}
	b.calls++
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.inflight--
		b.mu.Unlock()
	}()
	if b.delay > 0 {
		select {
		case <-time.After(b.delay):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	if b.errFor != nil {
		if err := b.errFor(e); err != nil {
			return "", err
		}
	}
	b.mu.Lock()
	b.appended = append(b.appended, e)
	id := fmt.Sprintf("%d-0", len(b.appended))
	b.mu.Unlock()
	return id, nil
}

func (b *gcBuffer) NewConsumer(string, int, string) (buffer.Consumer, error) {
	return nil, errors.New("gcBuffer: no consumers")
}

func (b *gcBuffer) Stats(context.Context) (buffer.Stats, error) { return buffer.Stats{}, nil }

func (b *gcBuffer) Trim(context.Context, ...string) error { return nil }

func (b *gcBuffer) TrimHard(context.Context, int64) (int64, int64, error) { return 0, 0, nil }

// counts returns the call count and the appended entries.
func (b *gcBuffer) counts() (int, []buffer.Entry) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls, append([]buffer.Entry(nil), b.appended...)
}

// entryOf builds an entry of n distinct NDJSON lines.
func entryOf(tag string, n, hot int) buffer.Entry {
	var payload, hotPayload strings.Builder
	for i := 0; i < n; i++ {
		line := fmt.Sprintf(`{"tag":%q,"i":%d}`+"\n", tag, i)
		payload.WriteString(line)
		if i < hot {
			hotPayload.WriteString(line)
		}
	}
	return buffer.Entry{
		Kind: buffer.KindLog, Service: "svc", RecvUS: 1000, Count: n,
		Payload: []byte(payload.String()), HotCount: hot, HotPayload: []byte(hotPayload.String()),
	}
}

// queueBarrier installs a groupCommit hook that closes the returned channel once
// n requests have been accepted into groups, so tests never depend on sleeps to
// know that all contributors joined the same window.
func queueBarrier(gc *groupCommit, n int) <-chan struct{} {
	done := make(chan struct{})
	var mu sync.Mutex
	seen := 0
	gc.onQueued = func(*groupCommitRequest) {
		mu.Lock()
		defer mu.Unlock()
		seen++
		if seen == n {
			close(done)
		}
	}
	return done
}

// TestGroupCommitCoalescesConcurrentAppends: concurrent appends of the same
// (partition, kind, service) become one buffer entry, every contributor gets the
// merged entry's id, and the records of each request keep their order.
func TestGroupCommitCoalescesConcurrentAppends(t *testing.T) {
	buf := &gcBuffer{}
	metrics := newMetricsRecorder()
	gc := newGroupCommit(100*time.Millisecond, 1<<20, buf, kernel.SystemClock{}, metrics, gcLogger())

	const contributors = 4
	queued := queueBarrier(gc, contributors)
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		ids   = map[int]string{}
		start = make(chan struct{})
	)
	for i := 0; i < contributors; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start // all contributors enter the window together
			id, err := gc.append(context.Background(), 0, entryOf(fmt.Sprintf("c%d", i), 3, 1))
			require.NoError(t, err)
			mu.Lock()
			ids[i] = id
			mu.Unlock()
		}(i)
	}
	close(start)
	<-queued
	wg.Wait()

	calls, appended := buf.counts()
	require.Equal(t, 1, calls, "all contributors must share one Append")
	require.Len(t, appended, 1)
	merged := appended[0]
	require.Equal(t, contributors*3, merged.Count)
	require.Equal(t, contributors, merged.HotCount)
	for i := 0; i < contributors; i++ {
		require.Equal(t, "1-0", ids[i], "every contributor gets the merged entry's id")
	}
	// Each contributor's three lines are contiguous and in order.
	lines := strings.Split(strings.TrimSuffix(string(merged.Payload), "\n"), "\n")
	require.Len(t, lines, contributors*3)
	pos := make(map[string]int, contributors)
	for _, tag := range []string{"c0", "c1", "c2", "c3"} {
		idx := -1
		for i, line := range lines {
			if strings.Contains(line, `"tag":"`+tag+`"`) {
				idx = i
				break
			}
		}
		require.GreaterOrEqual(t, idx, 0, "contributor %s is missing", tag)
		pos[tag] = idx
		for j := 0; j < 3; j++ {
			require.Contains(t, lines[idx+j], fmt.Sprintf(`"i":%d`, j))
		}
	}
	require.Equal(t, 1, metrics.groupCommitFlushes)
	require.Equal(t, contributors, metrics.groupCommitEntries)
	require.GreaterOrEqual(t, metrics.groupCommitWait, 50*time.Millisecond,
		"the wait histogram must see the coalescing window")
}

// TestGroupCommitFlushesWhenByteTargetReached: the window is a maximum, not a
// minimum - a batch that already fills the byte target is flushed immediately.
func TestGroupCommitFlushesWhenByteTargetReached(t *testing.T) {
	buf := &gcBuffer{}
	e := entryOf("a", 2, 1)
	// A window far longer than the test and a target the single entry fills:
	// only the byte target can end the collect.
	gc := newGroupCommit(5*time.Second, groupCommitEntryBytes(e), buf, kernel.SystemClock{}, nil, gcLogger())
	start := time.Now()
	_, err := gc.append(context.Background(), 0, e)
	require.NoError(t, err)
	require.Less(t, time.Since(start), time.Second, "a full batch must not wait the window")
	calls, appended := buf.counts()
	require.Equal(t, 1, calls)
	require.Equal(t, 2, appended[0].Count)
}

// TestGroupCommitFailureFanOut: one failed Append fails every contributor of the
// merged entry (each caller then rolls back its own dedupe marker).
func TestGroupCommitFailureFanOut(t *testing.T) {
	boom := errors.New("redis down")
	buf := &gcBuffer{errFor: func(buffer.Entry) error { return boom }}
	gc := newGroupCommit(100*time.Millisecond, 1<<20, buf, kernel.SystemClock{}, nil, gcLogger())

	const contributors = 3
	queued := queueBarrier(gc, contributors)
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, contributors)
	for i := 0; i < contributors; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = gc.append(context.Background(), 0, entryOf(fmt.Sprintf("c%d", i), 2, 1))
		}(i)
	}
	close(start)
	<-queued
	wg.Wait()
	for i := 0; i < contributors; i++ {
		require.ErrorIs(t, errs[i], boom, "every contributor must see the Append error")
	}
}

// TestGroupCommitOversizedSiblingIsolation: an ErrEntryTooLarge of the merged
// entry never rejects the siblings - it is retried entry by entry, so only the
// entry that is too large on its own is rejected.
func TestGroupCommitOversizedSiblingIsolation(t *testing.T) {
	buf := &gcBuffer{errFor: func(e buffer.Entry) error {
		if len(e.Payload) > 100 {
			return fmt.Errorf("%w: %d bytes", buffer.ErrEntryTooLarge, len(e.Payload))
		}
		return nil
	}}
	gc := newGroupCommit(100*time.Millisecond, 1<<20, buf, kernel.SystemClock{}, nil, gcLogger())
	queued := queueBarrier(gc, 2)

	var wg sync.WaitGroup
	start := make(chan struct{})
	var errSmall, errBig error
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, errSmall = gc.append(context.Background(), 0, entryOf("small", 2, 1))
	}()
	go func() {
		defer wg.Done()
		<-start
		// 6 lines of ~25 bytes: too large on its own.
		_, errBig = gc.append(context.Background(), 0, entryOf("big", 6, 3))
	}()
	close(start)
	<-queued
	wg.Wait()
	require.NoError(t, errSmall, "the small sibling must be appended on its own")
	require.ErrorIs(t, errBig, buffer.ErrEntryTooLarge, "only the offending entry is rejected")
	calls, appended := buf.counts()
	require.Equal(t, 3, calls, "one merged attempt + one retry per contributor")
	require.Equal(t, 2, appended[0].Count, "the small entry was written by its isolated retry")
}

// TestGroupCommitContributorCancelDoesNotCancelOthers: a cancelled request stops
// waiting, but the merged append still runs for the others.
func TestGroupCommitContributorCancelDoesNotCancelOthers(t *testing.T) {
	buf := &gcBuffer{delay: 10 * time.Millisecond}
	gc := newGroupCommit(100*time.Millisecond, 1<<20, buf, kernel.SystemClock{}, nil, gcLogger())
	queued := queueBarrier(gc, 2)

	cancelCtx, cancel := context.WithCancel(context.Background())
	cancelled := make(chan error, 1)
	start := make(chan struct{})
	go func() {
		<-start
		_, err := gc.append(cancelCtx, 0, entryOf("cancelled", 2, 1))
		cancelled <- err
	}()
	other := make(chan error, 1)
	go func() {
		<-start
		_, err := gc.append(context.Background(), 0, entryOf("other", 2, 1))
		other <- err
	}()
	close(start)
	<-queued // both requests joined the window; no timing assumption
	cancel()
	require.ErrorIs(t, <-cancelled, context.Canceled)
	require.NoError(t, <-other, "one cancelled contributor must not fail the others")
	calls, appended := buf.counts()
	require.Equal(t, 1, calls, "the merged entry is still written once")
	require.Equal(t, 4, appended[0].Count, "the cancelled contributor's records are not dropped from the batch")
}

// TestGroupCommitWindowLatencyBound: a single append waits about the window and
// never much longer.
func TestGroupCommitWindowLatencyBound(t *testing.T) {
	buf := &gcBuffer{}
	window := 50 * time.Millisecond
	gc := newGroupCommit(window, 1<<20, buf, kernel.SystemClock{}, nil, gcLogger())
	start := time.Now()
	_, err := gc.append(context.Background(), 0, entryOf("solo", 2, 1))
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.GreaterOrEqual(t, elapsed, window/4, "the coalescing window must be waited out")
	require.Less(t, elapsed, 10*window, "the window is a bound on the added latency")
}

// TestGroupCommitMergeOrdering unit-tests the merge itself.
func TestGroupCommitMergeOrdering(t *testing.T) {
	batch := []*groupCommitRequest{
		{entry: buffer.Entry{Kind: buffer.KindLog, Service: "s", RecvUS: 200, Count: 2, Payload: []byte("a\nb\n"), HotCount: 1, HotPayload: []byte("b\n")}},
		{entry: buffer.Entry{Kind: buffer.KindLog, Service: "s", RecvUS: 100, Count: 1, Payload: []byte("c"), HotCount: 0}},
	}
	merged := mergeGroupCommitEntries(batch)
	require.Equal(t, "a\nb\nc\n", string(merged.Payload), "order preserved and a missing newline is added")
	require.Equal(t, 3, merged.Count)
	require.Equal(t, 1, merged.HotCount)
	require.Equal(t, "b\n", string(merged.HotPayload))
	require.Equal(t, int64(100), merged.RecvUS, "the earliest receive time wins")
}

// gcService builds a service with micro-batching enabled on a fake buffer. The
// coalescer gets its own real-clock window (longer than the config maximum) so the
// merge assertions never depend on the two goroutines being scheduled within a few
// milliseconds: a request only has to arrive inside the window, and the flush
// happens at the deadline.
func gcService(t *testing.T, td *testDeps, maxBytes int) *Service {
	t.Helper()
	s := newTestService(t, td, func(c *Config) {
		c.GroupCommitWindow = DefaultGroupCommitMaxWindow
		c.GroupCommitMaxBytes = maxBytes
	})
	s.group = newGroupCommit(150*time.Millisecond, maxBytes, td.buffer, kernel.SystemClock{}, td.metrics, gcLogger())
	return s
}

// TestGroupCommitServiceMergesRequests runs two concurrent requests through the
// ingest pipeline: one Append for both, both answered 202, and each batch part
// marked done.
func TestGroupCommitServiceMergesRequests(t *testing.T) {
	td := newTestDeps(t)
	s := gcService(t, td, 1<<20)
	queued := queueBarrier(s.group, 2)
	nowUS := testNow.UnixMicro()

	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make([]Result, 2)
	perrs := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			body := logBody(t, fmt.Sprintf("b-gc-%d", i),
				rec(nowUS, "info", "m0"), rec(nowUS, "warn", "m1"))
			res, perr := s.IngestLogs(context.Background(), testAPIKey, body, fmt.Sprintf("b-gc-%d", i))
			results[i] = res
			if perr != nil {
				perrs[i] = perr
			}
		}(i)
	}
	close(start)
	<-queued
	wg.Wait()
	for i := 0; i < 2; i++ {
		require.NoError(t, perrs[i])
		require.Equal(t, 2, results[i].Accepted)
	}
	calls, appended := td.buffer.counts()
	require.Equal(t, 1, calls, "both requests must share one buffer entry")
	require.Equal(t, 4, appended[0].Count)
	for i := 0; i < 2; i++ {
		td.deduper.mu.Lock()
		state := td.deduper.state[td.deduper.key(42, fmt.Sprintf("b-gc-%d", i), 0)]
		td.deduper.mu.Unlock()
		require.Equal(t, "d", state, "the part marker must be completed once the merged entry is stored")
	}
}

// TestGroupCommitServiceFailureRollsBackEveryMarker: when the merged Append
// fails, every contributor answers 503 and releases its own dedupe marker so the
// SDK retry is not a duplicate.
func TestGroupCommitServiceFailureRollsBackEveryMarker(t *testing.T) {
	td := newTestDeps(t)
	s := gcService(t, td, 1<<20)
	queued := queueBarrier(s.group, 2)
	td.buffer.appendErr = errors.New("simulated redis failure")
	nowUS := testNow.UnixMicro()

	var wg sync.WaitGroup
	start := make(chan struct{})
	codes := make([]string, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			body := logBody(t, fmt.Sprintf("b-fail-%d", i), rec(nowUS, "warn", "m0"))
			_, perr := s.IngestLogs(context.Background(), testAPIKey, body, fmt.Sprintf("b-fail-%d", i))
			if perr != nil {
				codes[i] = perr.Code
			}
		}(i)
	}
	close(start)
	<-queued
	wg.Wait()
	for i := 0; i < 2; i++ {
		require.NotEmpty(t, codes[i], "both requests must fail")
	}
	td.deduper.mu.Lock()
	defer td.deduper.mu.Unlock()
	require.Len(t, td.deduper.forgot, 2, "every contributor must roll back its own marker")
	require.Empty(t, td.deduper.state)
}

// TestGroupCommitOffByDefault: with the default configuration every request is
// appended directly (one Append per part, no added latency).
func TestGroupCommitOffByDefault(t *testing.T) {
	td := newTestDeps(t)
	s := newTestService(t, td, nil)
	require.Nil(t, s.group, "no coalescer without ingest.group_commit_window")
	nowUS := testNow.UnixMicro()
	for i := 0; i < 3; i++ {
		body := logBody(t, fmt.Sprintf("b-off-%d", i), rec(nowUS, "info", "m0"))
		_, perr := s.IngestLogs(context.Background(), testAPIKey, body, fmt.Sprintf("b-off-%d", i))
		require.Nil(t, perr)
	}
	calls, appended := td.buffer.counts()
	require.Equal(t, 3, calls, "one Append per request")
	require.Len(t, appended, 3)
}

// TestGroupCommitConcurrentStress is the -race anchor: many concurrent requests
// of several services must all be stored exactly once with the right record
// counts.
func TestGroupCommitConcurrentStress(t *testing.T) {
	td := newTestDeps(t)
	td.buffer.partitions = 4
	s := gcService(t, td, 200)
	nowUS := testNow.UnixMicro()

	const workers, perWorker, records = 16, 4, 3
	var wg sync.WaitGroup
	var accepted int64
	var mu sync.Mutex
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for r := 0; r < perWorker; r++ {
				body := logBody(t, fmt.Sprintf("b-%d-%d", w, r),
					rec(nowUS, "info", "m0"), rec(nowUS, "warn", "m1"), rec(nowUS, "error", "m2"))
				res, perr := s.IngestLogs(context.Background(), testAPIKey, body, fmt.Sprintf("b-%d-%d", w, r))
				mu.Lock()
				if perr == nil {
					accepted += int64(res.Accepted)
				}
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	require.EqualValues(t, workers*perWorker*records, accepted)
	total := 0
	calls, appended := td.buffer.counts()
	for _, e := range appended {
		total += e.Count
	}
	require.EqualValues(t, workers*perWorker*records, total, "every record must be in exactly one entry")
	require.LessOrEqual(t, calls, workers*perWorker, "coalescing may merge but never duplicates appends")
}
