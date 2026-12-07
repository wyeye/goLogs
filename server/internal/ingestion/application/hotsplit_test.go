package application

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// fakeHotLevel is a HotLevelResolver that returns a fixed level and records how
// it was called.
type fakeHotLevel struct {
	level kernel.Level

	mu       sync.Mutex
	calls    int
	services []string
}

func (f *fakeHotLevel) HotMinLevel(_ context.Context, service string) kernel.Level {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.services = append(f.services, service)
	return f.level
}

// withHotSplit enables the hot split and injects a resolver at levelWarn.
func withHotSplit(td *testDeps) *fakeHotLevel {
	hl := &fakeHotLevel{level: kernel.LevelWarn}
	td.deps.HotLevel = hl
	return hl
}

// hotSubset parses the hot subset of an entry.
func hotSubset(t *testing.T, e buffer.Entry) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSuffix(string(e.HotPayload), "\n"), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &rec), line)
		out = append(out, rec)
	}
	require.Len(t, out, e.HotCount, "HotCount must match the number of hot lines")
	return out
}

// TestHotSplitLogSubset: only logs at or above the resolved hot level are part of
// the hot subset; the full payload still carries everything.
func TestHotSplitLogSubset(t *testing.T) {
	td := newTestDeps(t)
	hl := withHotSplit(td)
	s := newTestService(t, td, func(c *Config) { c.HotSplit = true })
	nowUS := testNow.UnixMicro()

	body := logBody(t, "b-hot",
		rec(nowUS, "info", "m0"),
		rec(nowUS, "WARN", "m1"),
		rec(nowUS, "error", "m2"),
	)
	res, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-hot")
	require.Nil(t, perr)
	require.Equal(t, 3, res.Accepted)

	entries := td.buffer.snapshot()
	require.Len(t, entries, 1)
	e := entries[0]
	require.Equal(t, 3, e.Count)
	require.Equal(t, 2, e.HotCount)
	require.Equal(t, buffer.KindLog, e.Kind)
	require.Equal(t, "order-svc", e.Service)

	hot := hotSubset(t, e)
	require.Equal(t, "m1", hot[0]["msg"])
	require.Equal(t, "m2", hot[1]["msg"])
	// The hot lines are literally a subset of the full payload, in request order.
	for _, line := range strings.Split(strings.TrimSuffix(string(e.HotPayload), "\n"), "\n") {
		require.Contains(t, string(e.Payload), line)
	}
	// The resolver is asked once per batch, with the batch's service, and it is
	// the same resolver the HotIndexer uses (wired in cmd/golog-server).
	require.Equal(t, 1, hl.calls)
	require.Equal(t, []string{"order-svc"}, hl.services)
}

// TestHotSplitLevelThreshold: a batch entirely below the hot level writes only
// the full stream (no hot subset at all).
func TestHotSplitLevelThreshold(t *testing.T) {
	td := newTestDeps(t)
	hl := &fakeHotLevel{level: kernel.LevelError}
	td.deps.HotLevel = hl
	s := newTestService(t, td, func(c *Config) { c.HotSplit = true })
	nowUS := testNow.UnixMicro()

	body := logBody(t, "b-cold", rec(nowUS, "info", "m0"), rec(nowUS, "warn", "m1"))
	_, perr := s.IngestLogs(context.Background(), testAPIKey, body, "b-cold")
	require.Nil(t, perr)
	e := td.buffer.snapshot()[0]
	require.Equal(t, 2, e.Count)
	require.Zero(t, e.HotCount)
	require.Empty(t, e.HotPayload)
}

// TestHotSplitEverySpanIsHot: the HotIndexer indexes every span, so every span
// written to the buffer is part of the hot subset.
func TestHotSplitEverySpanIsHot(t *testing.T) {
	td := newTestDeps(t)
	withHotSplit(td)
	s := newTestService(t, td, func(c *Config) { c.HotSplit = true })
	nowUS := testNow.UnixMicro()
	body := spanBody(t, "sp-hot", nowUS)

	res, perr := s.IngestSpans(context.Background(), testAPIKey, body, "sp-hot")
	require.Nil(t, perr)
	require.Equal(t, 2, res.Accepted)
	e := td.buffer.snapshot()[0]
	require.Equal(t, buffer.KindSpan, e.Kind)
	require.Equal(t, 2, e.Count)
	require.Equal(t, 2, e.HotCount)
	require.Equal(t, e.Payload, e.HotPayload, "every span is hot")
}

// TestHotSplitOffIgnoresSubset: with the switch off (the default) the collector
// produces exactly today's entries (no hot subset, no resolver call).
func TestHotSplitOffIgnoresSubset(t *testing.T) {
	td := newTestDeps(t)
	hl := withHotSplit(td)
	s := newTestService(t, td, nil)
	_, perr := s.IngestLogs(context.Background(), testAPIKey,
		logBody(t, "b-off", rec(testNow.UnixMicro(), "error", "m0")), "b-off")
	require.Nil(t, perr)
	e := td.buffer.snapshot()[0]
	require.Zero(t, e.HotCount)
	require.Empty(t, e.HotPayload)
	require.Zero(t, hl.calls, "the hot level must not be resolved when the split is off")
}

// TestHotSplitRequiresResolver: enabling the split without the resolver is a
// configuration error, not a silent loss of hot rows.
func TestHotSplitRequiresResolver(t *testing.T) {
	td := newTestDeps(t)
	_, err := NewService(Config{HotSplit: true}, td.deps)
	require.Error(t, err)
	require.Contains(t, err.Error(), "Deps.HotLevel")
}

// TestHotSplitAcrossEntryParts: the hot subset follows the entry splitting, so
// the sum of the parts' hot counts is the number of hot records.
func TestHotSplitAcrossEntryParts(t *testing.T) {
	td := newTestDeps(t)
	withHotSplit(td)
	s := newTestService(t, td, func(c *Config) {
		c.HotSplit = true
		c.EntryTargetBytes = 150 // force several parts
	})
	nowUS := testNow.UnixMicro()
	var recs []map[string]any
	for i := 0; i < 12; i++ {
		lvl := "info"
		if i%3 == 0 {
			lvl = "error"
		}
		recs = append(recs, rec(nowUS+int64(i), lvl, strings.Repeat("x", 40)))
	}
	_, perr := s.IngestLogs(context.Background(), testAPIKey, logBody(t, "b-parts", recs...), "b-parts")
	require.Nil(t, perr)
	entries := td.buffer.snapshot()
	require.Greater(t, len(entries), 1, "the batch must have been split into several parts")
	var full, hot int
	for _, e := range entries {
		full += e.Count
		hot += e.HotCount
		hotSubset(t, e)
	}
	require.Equal(t, 12, full)
	require.Equal(t, 4, hot)
}

// spanBody builds a span batch with two valid spans.
func spanBody(t *testing.T, batchID string, nowUS int64) []byte {
	t.Helper()
	return []byte(`{"v":1,"batch_id":"` + batchID + `","resource":{"service":"order-svc","instance":"pod-1"},` +
		`"spans":[` +
		`{"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","name":"POST /orders","kind":"SERVER","start_us":` +
		itoa(nowUS) + `,"duration_us":1000,"status":"OK"},` +
		`{"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"1111111111111111","name":"db.query","kind":"CLIENT","start_us":` +
		itoa(nowUS) + `,"duration_us":500,"status":"OK"}]}`)
}

// itoa renders a small non-negative int64 without importing strconv at the call
// sites of the span fixture.
func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

// TestHotSplitGroupCommitMergesSubsets checks the two R2 features together: the
// merged entry concatenates counts and hot subsets, preserving request order.
func TestHotSplitGroupCommitMergesSubsets(t *testing.T) {
	td := newTestDeps(t)
	withHotSplit(td)
	s := newTestService(t, td, func(c *Config) {
		c.HotSplit = true
		c.GroupCommitWindow = DefaultGroupCommitMaxWindow
	})
	// A real-clock window generous enough that the merge never depends on
	// goroutine scheduling (same trick as gcService in groupcommit_test.go).
	s.group = newGroupCommit(200*time.Millisecond, 1<<20, td.buffer, kernel.SystemClock{}, td.metrics, gcLogger())
	nowUS := testNow.UnixMicro()
	// Two concurrent requests of the same service are merged into one entry.
	done := make(chan error, 2)
	start := make(chan struct{})
	for i := 0; i < 2; i++ {
		go func(i int) {
			<-start
			_, perr := s.IngestLogs(context.Background(), testAPIKey,
				logBody(t, "b-gc-"+itoa(int64(i)), rec(nowUS, "error", "m"), rec(nowUS, "info", "m")),
				"b-gc-"+itoa(int64(i)))
			if perr != nil {
				done <- perr
				return
			}
			done <- nil
		}(i)
	}
	close(start)
	for i := 0; i < 2; i++ {
		require.NoError(t, <-done)
	}
	entries := td.buffer.snapshot()
	require.Len(t, entries, 1, "both requests must be merged into one entry")
	e := entries[0]
	require.Equal(t, 4, e.Count)
	require.Equal(t, 2, e.HotCount)
	require.Len(t, hotSubset(t, e), 2)
	require.Equal(t, int64(1), func() int64 {
		td.metrics.mu.Lock()
		defer td.metrics.mu.Unlock()
		return int64(td.metrics.groupCommitFlushes)
	}())
}
