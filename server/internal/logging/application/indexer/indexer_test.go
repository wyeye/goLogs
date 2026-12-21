package indexer

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func logRec(level kernel.Level, service, msg string) domain.LogRecord {
	id := kernel.RecordID(len(msg)+1) * 100
	return domain.LogRecord{
		ID:       id,
		TsUS:     testClockStart.UnixMicro(),
		RecvUS:   testClockStart.UnixMicro(),
		Level:    level,
		Service:  service,
		Instance: "pod-1",
		Msg:      msg,
	}
}

func spanRec(service, name string, start int64) tracingdomain.Span {
	return tracingdomain.Span{
		TraceID:    kernel.NewTraceID(),
		SpanID:     kernel.NewSpanID(),
		Service:    service,
		Name:       name,
		StartUS:    start,
		RecvUS:     testClockStart.UnixMicro(),
		DurationUS: 1000,
	}
}

func TestNewRequiresDependencies(t *testing.T) {
	t.Parallel()
	_, err := New(Config{})
	require.Error(t, err)

	mem := buffer.NewMemory(1, GroupName)
	_, err = New(Config{Buffer: mem})
	require.Error(t, err)

	_, err = New(Config{Buffer: mem, Logs: &fakeLogRepo{}})
	require.Error(t, err)
}

func TestNewValidatesConfig(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	mem := &recordingBuffer{Memory: buffer.NewMemory(1, GroupName), rec: rec}
	base := Config{Buffer: mem, Logs: &fakeLogRepo{}, Spans: &fakeSpanRepo{}}

	for name, mutate := range map[string]func(*Config){
		"negative batch rows": func(c *Config) { c.BatchRows = -1 },
		"negative batch wait": func(c *Config) { c.BatchWait = -time.Second },
		"negative read batch": func(c *Config) { c.ReadBatch = -1 },
		"negative read block": func(c *Config) { c.ReadBlock = -time.Second },
		"negative lease ttl":  func(c *Config) { c.LeaseTTL = -time.Second },
		"negative backoff":    func(c *Config) { c.InitialBackoff = -time.Second },
		"max below initial":   func(c *Config) { c.InitialBackoff = time.Second; c.MaxBackoff = time.Millisecond },
		"negative level ttl":  func(c *Config) { c.LevelCacheTTL = -time.Second },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := base
			mutate(&cfg)
			_, err := New(cfg)
			require.Error(t, err)
		})
	}
}

func TestNewDefaults(t *testing.T) {
	t.Parallel()
	ix, err := New(Config{
		Buffer: buffer.NewMemory(1, GroupName),
		Logs:   &fakeLogRepo{},
		Spans:  &fakeSpanRepo{},
	})
	require.NoError(t, err)
	require.Equal(t, DefaultBatchRows, ix.cfg.BatchRows)
	require.Equal(t, DefaultBatchWait, ix.cfg.BatchWait)
	require.Equal(t, DefaultReadBatch, ix.cfg.ReadBatch)
	require.Equal(t, DefaultReadBlock, ix.cfg.ReadBlock)
	require.Equal(t, DefaultLeaseTTL, ix.cfg.LeaseTTL)
	require.Equal(t, DefaultInitialBackoff, ix.cfg.InitialBackoff)
	require.Equal(t, DefaultMaxBackoff, ix.cfg.MaxBackoff)
	require.NotNil(t, ix.cfg.Clock)
	require.NotNil(t, ix.cfg.Logger)
	require.IsType(t, NoopMetrics{}, ix.cfg.Metrics)
	require.Equal(t, FixedHotLevel(kernel.LevelWarn), ix.cfg.HotLevel)
	require.NotEmpty(t, ix.cfg.NodeID)
	require.NotPanics(t, func() { ix.cfg.OnMissingTable("log_hot_20250101") })
	require.Equal(t, "indexer:3", LeaseName(3))
}

func TestRunRejectsNilContextAndDoubleRun(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	require.Error(t, h.ix.Run(nil))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.ix.Run(ctx) }()
	waitFor(t, "first Run to start", func() bool { return h.ix.running.Load() })
	require.Error(t, h.ix.Run(context.Background()))
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestHotLevelFiltering(t *testing.T) {
	t.Parallel()
	provider := newCountingLevelProvider(map[string]kernel.Level{"svc-info": kernel.LevelInfo})
	h := newHarness(t, func(c *Config) {
		c.BatchRows = 100
		c.BatchWait = 20 * time.Millisecond
		c.HotLevel = provider
	})
	defer h.run()()

	h.appendLogs("svc-info",
		logRec(kernel.LevelDebug, "svc-info", "debug"),
		logRec(kernel.LevelInfo, "svc-info", "info"),
		logRec(kernel.LevelWarn, "svc-info", "warn"),
	)
	h.appendLogs("svc-warn",
		logRec(kernel.LevelInfo, "svc-warn", "info"),
		logRec(kernel.LevelWarn, "svc-warn", "warn"),
		logRec(kernel.LevelError, "svc-warn", "error"),
	)
	h.appendLogs("svc-info", logRec(kernel.LevelWarn, "svc-info", "warn again"))

	waitFor(t, "entries read", func() bool { return h.pending() == 3 })
	// BatchWait expired: the batch is flushed.
	waitForFlush(t, h, "all hot rows inserted", func() bool { return len(h.logs.snapshot()) == 5 })
	waitFor(t, "entries acknowledged", func() bool { return h.pending() == 0 })

	levels := map[string][]kernel.Level{}
	for _, rec := range h.logs.snapshot() {
		levels[rec.Service] = append(levels[rec.Service], rec.Level)
	}
	require.ElementsMatch(t, []kernel.Level{kernel.LevelInfo, kernel.LevelWarn, kernel.LevelWarn}, levels["svc-info"])
	require.ElementsMatch(t, []kernel.Level{kernel.LevelWarn, kernel.LevelError}, levels["svc-warn"])
	// One lookup per service, cached for LevelCacheTTL.
	require.Equal(t, 1, provider.callCount("svc-info"))
	require.Equal(t, 1, provider.callCount("svc-warn"))
	require.Equal(t, 0, h.metrics.snapshot().insertFail)
}

func TestEmptyServiceFallsBackToEntryService(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *Config) { c.BatchRows = 1 })
	defer h.run()()

	rec := logRec(kernel.LevelError, "", "boom")
	h.appendLogs("fallback-svc", rec)
	waitFor(t, "record inserted", func() bool { return len(h.logs.snapshot()) == 1 })
	require.Equal(t, "fallback-svc", h.logs.snapshot()[0].Service)
}

func TestAckHappensAfterInsert(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *Config) { c.BatchRows = 2 })
	defer h.run()()

	id := h.appendLogs("svc",
		logRec(kernel.LevelError, "svc", "a"),
		logRec(kernel.LevelError, "svc", "b"),
	)
	waitForAck(t, h, id)

	events := h.rec.snapshot()
	insertAt, ackAt := -1, -1
	for i, e := range events {
		if strings.HasPrefix(e, "insert-logs:") {
			insertAt = i
		}
		if e == "ack:"+id {
			ackAt = i
		}
	}
	require.NotEqual(t, -1, insertAt, "insert event recorded")
	require.NotEqual(t, -1, ackAt, "ack event recorded")
	require.Less(t, insertAt, ackAt, "the entry must be acknowledged only after the insert succeeded")
}

func TestMissingTableRetriesWithoutAck(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *Config) { c.BatchRows = 1 })
	h.logs.tableOf = logDayTable
	h.logs.missing = map[string]bool{logDayTable(logRec(kernel.LevelError, "svc", "a")): true}
	id := h.appendLogs("svc", logRec(kernel.LevelError, "svc", "a"))
	defer h.run()()

	waitFor(t, "two missing-table reports", func() bool { return len(h.missing.snapshot()) >= 2 })
	require.GreaterOrEqual(t, h.metrics.snapshot().insertFail, 2)
	require.EqualValues(t, 1, h.pending(), "the entry must stay unacknowledged while the insert fails")
	require.Empty(t, h.logs.snapshot())

	// The DBA creates the table.
	table := h.logs.missingSnapshot()[0]
	h.logs.createTable(table)
	waitFor(t, "insert after the table appeared", func() bool { return len(h.logs.snapshot()) == 1 })
	waitFor(t, "entry acknowledged after the retry succeeded", func() bool { return h.pending() == 0 })
	events := h.rec.snapshot()
	require.NotEmpty(t, events)
	require.Equal(t, id, events[len(events)-1][len("ack:"):])
}

// logDayTable mimics the hotlog router for the fake repositories (UTC day of the
// receive time).
func logDayTable(rec domain.LogRecord) string {
	recv := rec.RecvUS
	if recv == 0 {
		recv = rec.TsUS
	}
	return "log_hot_" + time.UnixMicro(recv).UTC().Format("20060102")
}

// spanDayTable mimics the hotspan router for the fake repositories.
func spanDayTable(span tracingdomain.Span) string {
	recv := span.RecvUS
	if recv == 0 {
		recv = span.StartUS
	}
	return "span_hot_" + time.UnixMicro(recv).UTC().Format("20060102")
}

func TestSpanTableMissingRetries(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *Config) { c.BatchRows = 1 })
	sp := spanRec("svc", "GET /x", testClockStart.UnixMicro())
	h.spans.tableOf = spanDayTable
	h.spans.missing = map[string]bool{spanDayTable(sp): true}
	h.appendSpans("svc", sp)
	defer h.run()()

	waitFor(t, "missing span table reported", func() bool { return len(h.missing.snapshot()) >= 1 })
	require.Equal(t, []string{spanDayTable(sp)}, h.missing.snapshot())

	h.spans.mu.Lock()
	delete(h.spans.missing, spanDayTable(sp))
	h.spans.mu.Unlock()
	waitFor(t, "span insert after the table appeared", func() bool { return len(h.spans.snapshot()) == 1 })
	waitFor(t, "span entry acknowledged", func() bool { return h.pending() == 0 })
}

func TestPoisonEntryIsAckedAndCounted(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	defer h.run()()

	id := h.appendRaw(buffer.KindLog, "svc", []byte("this is not json\n"))
	waitForAck(t, h, id)

	id = h.appendRaw(buffer.KindSpan, "svc", []byte("{not json}\n"))
	waitForAck(t, h, id)

	id = h.appendRaw(buffer.Kind(9), "svc", []byte("{}"))
	waitForAck(t, h, id)
	require.Equal(t, 3, h.metrics.snapshot().poisonEntries)
	require.Empty(t, h.logs.snapshot())
	require.Empty(t, h.spans.snapshot())
}

func TestPartiallyMalformedEntryKeepsGoodLines(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *Config) { c.BatchRows = 1 })
	defer h.run()()

	good := ndjson(t, []domain.LogRecord{logRec(kernel.LevelError, "svc", "good")})
	payload := append([]byte("broken line\n"), good...)
	h.appendRaw(buffer.KindLog, "svc", payload)

	waitFor(t, "good line inserted", func() bool { return len(h.logs.snapshot()) == 1 })
	require.Equal(t, 1, h.metrics.snapshot().malformed)
	require.Equal(t, 0, h.metrics.snapshot().poisonEntries)
	require.Equal(t, "good", h.logs.snapshot()[0].Msg)
}

func TestBatchingByRowCount(t *testing.T) {
	t.Parallel()
	// ReadBatch=1 makes the read/flush interleaving deterministic: two entries of
	// three rows fill one batch.
	h := newHarness(t, func(c *Config) { c.BatchRows = 5; c.ReadBatch = 1 })
	defer h.run()()

	for i := 0; i < 4; i++ {
		h.appendLogs("svc",
			logRec(kernel.LevelError, "svc", "a"),
			logRec(kernel.LevelError, "svc", "b"),
			logRec(kernel.LevelError, "svc", "c"),
		)
	}
	waitFor(t, "all entries acknowledged", func() bool {
		return len(h.logs.snapshot()) == 12 && h.pending() == 0
	})

	batches := h.logs.batchSnapshot()
	require.Len(t, batches, 2, "two entries of three rows fill one batch each time")
	require.Len(t, batches[0], 6)
	require.Len(t, batches[1], 6)
}

func TestBatchingByWait(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *Config) { c.BatchWait = 20 * time.Millisecond })
	defer h.run()()

	h.appendLogs("svc",
		logRec(kernel.LevelError, "svc", "a"),
		logRec(kernel.LevelError, "svc", "b"),
	)
	waitFor(t, "entry read", func() bool { return h.pending() == 1 })
	require.Empty(t, h.logs.snapshot(), "the batch must wait for BatchWait")

	waitForFlush(t, h, "batch flushed after BatchWait", func() bool { return len(h.logs.snapshot()) == 2 })
	waitFor(t, "entry acknowledged", func() bool { return h.pending() == 0 })
}

func TestShutdownFlushesThePendingBatch(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil) // BatchWait is an hour: only the shutdown flush can write
	stop := h.run()

	h.appendLogs("svc",
		logRec(kernel.LevelError, "svc", "a"),
		logRec(kernel.LevelError, "svc", "b"),
	)
	h.appendLogs("svc", logRec(kernel.LevelError, "svc", "c"))
	waitFor(t, "entries read", func() bool { return h.pending() == 2 })
	require.Empty(t, h.logs.snapshot())

	err := stop()
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, h.logs.snapshot(), 3, "the in-flight batch is inserted on shutdown")
	require.EqualValues(t, 0, h.pending(), "and acknowledged")
}

func TestSpansAreIndexed(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *Config) { c.BatchRows = 1 })
	defer h.run()()

	start := testClockStart.UnixMicro()
	h.appendSpans("entry-svc",
		spanRec("svc-a", "GET /a", start),
		spanRec("", "GET /b", start+1),
		spanRec("svc-c", "GET /c", start+2),
	)
	waitFor(t, "spans inserted", func() bool { return len(h.spans.snapshot()) == 3 })
	waitFor(t, "span entry acknowledged", func() bool { return h.pending() == 0 })

	services := make([]string, 0, 3)
	for _, sp := range h.spans.snapshot() {
		services = append(services, sp.Service)
	}
	require.ElementsMatch(t, []string{"svc-a", "entry-svc", "svc-c"}, services)
	require.Equal(t, 3, h.metrics.snapshot().spanRows)
}

func TestLogsAndSpansShareOneBatch(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *Config) { c.BatchRows = 2; c.ReadBatch = 1 })
	defer h.run()()

	h.appendLogs("svc", logRec(kernel.LevelError, "svc", "a"))
	h.appendSpans("svc", spanRec("svc", "GET /x", testClockStart.UnixMicro()))
	waitFor(t, "log and span inserted", func() bool {
		return len(h.logs.snapshot()) == 1 && len(h.spans.snapshot()) == 1
	})
	waitFor(t, "entries acknowledged", func() bool { return h.pending() == 0 })
}

func TestLevelCacheExpires(t *testing.T) {
	t.Parallel()
	provider := newCountingLevelProvider(nil)
	h := newHarness(t, func(c *Config) {
		c.BatchRows = 1
		c.HotLevel = provider
		c.LevelCacheTTL = 30 * time.Second
	})
	defer h.run()()

	h.appendLogs("svc", logRec(kernel.LevelError, "svc", "a"))
	waitFor(t, "first insert", func() bool { return len(h.logs.snapshot()) == 1 })
	h.appendLogs("svc", logRec(kernel.LevelError, "svc", "b"))
	waitFor(t, "second insert", func() bool { return len(h.logs.snapshot()) == 2 })
	require.Equal(t, 1, provider.callCount("svc"))

	h.clock.Advance(31 * time.Second)
	h.appendLogs("svc", logRec(kernel.LevelError, "svc", "c"))
	waitFor(t, "third insert", func() bool { return len(h.logs.snapshot()) == 3 })
	require.Equal(t, 2, provider.callCount("svc"))
}

func TestMetricsCounters(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *Config) { c.BatchRows = 1 })
	defer h.run()()

	h.appendLogs("svc", logRec(kernel.LevelError, "svc", "a"), logRec(kernel.LevelInfo, "svc", "b"))
	h.appendSpans("svc", spanRec("svc", "GET /x", testClockStart.UnixMicro()))
	waitFor(t, "rows inserted", func() bool {
		return len(h.logs.snapshot()) == 1 && len(h.spans.snapshot()) == 1
	})
	waitFor(t, "acks done", func() bool { return h.pending() == 0 })

	m := h.metrics.snapshot()
	require.Equal(t, 2, m.entriesRead)
	require.Equal(t, 3, m.recordsRead)
	require.Equal(t, 1, m.logRows)
	require.Equal(t, 1, m.spanRows)
}

func TestErrorsAreRetriedAndEventuallySucceed(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *Config) { c.BatchRows = 1 })
	h.logs.errs = []error{errors.New("connection reset")}
	h.appendLogs("svc", logRec(kernel.LevelError, "svc", "a"))
	defer h.run()()

	waitFor(t, "eventual insert", func() bool { return len(h.logs.snapshot()) == 1 })
	waitFor(t, "ack", func() bool { return h.pending() == 0 })
	require.Equal(t, 1, h.metrics.snapshot().insertFail)
	require.Empty(t, h.missing.snapshot(), "a generic error is not reported as a missing table")
}

// waitForWithoutClock polls cond while advancing the harness' fake clock, until
// a BatchWait deadline has come (the clock must be advanced after the batch was
// started, so a single advance would be racy).
func waitForFlush(t *testing.T, h *harness, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s (pending=%d inserted=%d runErr=%v events=%v)",
				what, h.pending(), len(h.logs.snapshot()), h.error(), h.rec.snapshot())
		}
		h.clock.Advance(30 * time.Millisecond)
		runtime.Gosched()
	}
}

// waitForAck waits until the ack of id was recorded.
func waitForAck(t *testing.T, h *harness, id string) {
	t.Helper()
	waitFor(t, "ack of "+id, func() bool {
		for _, e := range h.rec.snapshot() {
			if e == "ack:"+id {
				return true
			}
		}
		return false
	})
}

func TestDecodeSkipsBlankLinesAndCRLF(t *testing.T) {
	t.Parallel()
	recs, malformed := decodeLogs([]byte("\r\n  \n{\"id\":\"1\",\"ts_us\":1,\"msg\":\"a\"}\r\n"))
	require.Equal(t, 0, malformed)
	require.Len(t, recs, 1)
	require.Equal(t, "a", recs[0].Msg)

	spans, malformed := decodeSpans([]byte("{\"trace_id\":\"4bf92f3577b34da6a3ce929d0e0e4736\",\"span_id\":\"00f067aa0ba902b7\"}\n"))
	require.Equal(t, 0, malformed)
	require.Len(t, spans, 1)
}

// K-01: a day table that stays missing must not stall the partition forever.
// After MissingTableSkipAfter the rows of the missing table are skipped and
// reported (so they can be replayed from S3 with backfill-hot), and the entry is
// acknowledged so the buffer trim and the ingest back-pressure are released.
func TestMissingTableIsSkippedAfterTheDeadline(t *testing.T) {
	t.Parallel()
	var (
		mu   sync.Mutex
		gaps []SkippedGap
	)
	h := newHarness(t, func(c *Config) {
		c.BatchRows = 1
		c.MissingTableSkipAfter = 10 * time.Minute
		c.OnSkipped = func(g SkippedGap) { mu.Lock(); gaps = append(gaps, g); mu.Unlock() }
	})
	h.logs.tableOf = logDayTable
	rec := logRec(kernel.LevelError, "svc", "a")
	h.logs.missing = map[string]bool{logDayTable(rec): true}
	h.appendLogs("svc", rec)
	defer h.run()()

	waitFor(t, "first missing-table report", func() bool { return len(h.missing.snapshot()) >= 1 })
	require.EqualValues(t, 1, h.pending(), "blocked while the deadline has not passed")

	h.clock.Advance(11 * time.Minute)
	waitFor(t, "the skip", func() bool { mu.Lock(); defer mu.Unlock(); return len(gaps) == 1 })
	waitFor(t, "the skipped entry to be acknowledged", func() bool { return h.pending() == 0 })
	mu.Lock()
	g := gaps[0]
	mu.Unlock()
	require.Equal(t, buffer.KindLog, g.Kind)
	require.Equal(t, 1, g.Rows)
	require.NotZero(t, g.FromUS)
	require.LessOrEqual(t, g.FromUS, g.ToUS)
	require.Empty(t, h.logs.snapshot(), "nothing was written for the missing table")

	// The partition is unblocked again: a later row is indexed normally.
	next := logRec(kernel.LevelError, "svc", "b")
	next.RecvUS = rec.RecvUS + 2*24*3600*1_000_000 // another day: its table exists
	next.TsUS = next.RecvUS
	h.appendLogs("svc", next)
	waitFor(t, "the following row to be inserted", func() bool { return len(h.logs.snapshot()) == 1 })
}

func TestMissingTableSkipCanBeDisabled(t *testing.T) {
	t.Parallel()
	var skips atomic.Int64
	h := newHarness(t, func(c *Config) {
		c.BatchRows = 1
		c.MissingTableSkipAfter = -1
		c.OnSkipped = func(SkippedGap) { skips.Add(1) }
	})
	h.logs.tableOf = logDayTable
	rec := logRec(kernel.LevelError, "svc", "a")
	h.logs.missing = map[string]bool{logDayTable(rec): true}
	h.appendLogs("svc", rec)
	defer h.run()()
	waitFor(t, "a missing-table report", func() bool { return len(h.missing.snapshot()) >= 1 })
	h.clock.Advance(48 * time.Hour)
	// Wait deterministically for the post-advance retry to be reported again:
	// that proves the worker evaluated the new clock and still kept the entry.
	waitFor(t, "another missing-table report after the clock advance", func() bool {
		return len(h.missing.snapshot()) >= 2
	})
	require.Zero(t, skips.Load(), "skipping is disabled")
	require.EqualValues(t, 1, h.pending(), "the entry stays pending when skipping is disabled")
}

// K-01: once a day table has been skipped, the next batch for the same table is
// skipped immediately instead of waiting another MissingTableSkipAfter (the skip
// state is per table and survives reset()).
func TestMissingTableSkipAppliesToTheNextBatchImmediately(t *testing.T) {
	t.Parallel()
	var (
		mu   sync.Mutex
		gaps []SkippedGap
	)
	h := newHarness(t, func(c *Config) {
		c.BatchRows = 1
		c.MissingTableSkipAfter = 10 * time.Minute
		// Large enough that the fake clock (which does not advance by itself)
		// cannot make the periodic probe due during the test.
		c.MaxBackoff = time.Hour
		c.OnSkipped = func(g SkippedGap) { mu.Lock(); gaps = append(gaps, g); mu.Unlock() }
	})
	h.logs.tableOf = logDayTable
	missing := logDayTable(logRec(kernel.LevelError, "svc", "a"))
	h.logs.missing = map[string]bool{missing: true}
	h.appendLogs("svc", logRec(kernel.LevelError, "svc", "a"))
	defer h.run()()

	waitFor(t, "first missing-table report", func() bool { return len(h.missing.snapshot()) >= 1 })
	h.clock.Advance(11 * time.Minute)
	waitFor(t, "the first skip", func() bool { mu.Lock(); defer mu.Unlock(); return len(gaps) == 1 })
	waitFor(t, "the first entry acknowledged", func() bool { return h.pending() == 0 })

	// A second batch for the same missing table must be dropped right away, with
	// no second 30-minute wait for this table.
	h.appendLogs("svc", logRec(kernel.LevelError, "svc", "b"))
	waitFor(t, "the second skip", func() bool { mu.Lock(); defer mu.Unlock(); return len(gaps) == 2 })
	waitFor(t, "the second entry acknowledged", func() bool { return h.pending() == 0 })
	require.Empty(t, h.logs.snapshot(), "no row of the missing table may be written")
}

// K-01: every missing table has its own deadline. A table that becomes missing
// later gets its own budget; it is neither skipped immediately because another
// table is already being skipped nor held to the other table's start time.
func TestMissingTableSkipDeadlinesArePerTable(t *testing.T) {
	t.Parallel()
	var (
		mu   sync.Mutex
		gaps []SkippedGap
	)
	h := newHarness(t, func(c *Config) {
		c.BatchRows = 1
		c.MissingTableSkipAfter = 10 * time.Minute
		c.MaxBackoff = 20 * time.Millisecond
		c.OnSkipped = func(g SkippedGap) { mu.Lock(); gaps = append(gaps, g); mu.Unlock() }
	})
	h.logs.tableOf = logDayTable
	recA := logRec(kernel.LevelError, "svc", "a")
	recB := logRec(kernel.LevelError, "svc", "bb")
	recB.RecvUS = recA.RecvUS + 2*24*3600*1_000_000 // another receive day: another table
	recB.TsUS = recB.RecvUS
	tableA, tableB := logDayTable(recA), logDayTable(recB)
	h.logs.missing = map[string]bool{tableA: true, tableB: true}

	h.appendLogs("svc", recA)
	defer h.run()()
	waitFor(t, "the first missing-table report", func() bool { return len(h.missing.snapshot()) >= 1 })
	h.clock.Advance(11 * time.Minute)
	waitFor(t, "table A skipped after its own deadline", func() bool {
		mu.Lock()
		defer mu.Unlock()
		if len(gaps) != 1 {
			return false
		}
		var tm *domain.TableMissingError
		return errors.As(gaps[0].MissingErr, &tm) && tm.Table == tableA
	})

	// Table B becomes missing now: its own deadline starts at this moment.
	h.appendLogs("svc", recB)
	waitFor(t, "table B reported missing", func() bool {
		for _, table := range h.missing.snapshot() {
			if table == tableB {
				return true
			}
		}
		return false
	})
	h.clock.Advance(2 * time.Minute) // B blocked for 2 of its 10 minutes
	// Wait until the worker has retried table B at the advanced clock (its
	// missing-table report callback fires again) and still has not skipped it.
	waitFor(t, "table B retried after 2 minutes without being skipped", func() bool {
		count := 0
		for _, table := range h.missing.snapshot() {
			if table == tableB {
				count++
			}
		}
		return count >= 2
	})
	mu.Lock()
	require.Len(t, gaps, 1, "table B must not inherit table A's skip state")
	mu.Unlock()
	require.EqualValues(t, 1, h.pending(), "the rows of table B stay pending for their own deadline")

	h.clock.Advance(9 * time.Minute) // B blocked for 11 minutes now
	waitFor(t, "table B skipped after its own deadline", func() bool {
		mu.Lock()
		defer mu.Unlock()
		if len(gaps) != 2 {
			return false
		}
		var tm *domain.TableMissingError
		return errors.As(gaps[1].MissingErr, &tm) && tm.Table == tableB
	})
}

// N-14: grouping is by target day table, not by UTC receive hour. With a
// bucket_tz offset that is not a whole hour (+05:30), two rows of the same UTC
// hour can belong to two different day tables; the existing table must be
// written even when the other one is missing.
func TestBatchIsGroupedByTargetDayTable(t *testing.T) {
	t.Parallel()
	loc := time.FixedZone("IST", 5*3600+30*60)
	tableOf := func(recvUS int64) string {
		return "log_hot_" + time.UnixMicro(recvUS).In(loc).Format("20060102")
	}
	h := newHarness(t, func(c *Config) {
		c.BatchRows = 1 // both rows arrive in one entry; flush by rows
		c.LogTable = tableOf
		c.BatchWait = time.Hour
	})
	h.logs.tableOf = func(rec domain.LogRecord) string { return tableOf(rec.RecvUS) }

	// 2025-06-01 18:20Z and 18:40Z are 23:50 and 00:10 in +05:30: same UTC hour,
	// different receive days.
	early := logRec(kernel.LevelError, "svc", "a")
	early.RecvUS = testClockStart.UnixMicro() // 12:00Z -> local 17:30 same day
	early.RecvUS = time.Date(2025, 6, 1, 18, 20, 0, 0, time.UTC).UnixMicro()
	early.TsUS = early.RecvUS
	late := logRec(kernel.LevelError, "svc", "b")
	late.RecvUS = time.Date(2025, 6, 1, 18, 40, 0, 0, time.UTC).UnixMicro()
	late.TsUS = late.RecvUS
	require.NotEqual(t, tableOf(early.RecvUS), tableOf(late.RecvUS), "fixture must span two day tables")

	h.logs.missing = map[string]bool{tableOf(early.RecvUS): true}
	h.appendLogs("svc", early, late)
	defer h.run()()

	waitFor(t, "the rows of the existing day table to be inserted", func() bool { return len(h.logs.snapshot()) == 1 })
	require.Equal(t, late.ID, h.logs.snapshot()[0].ID)
	waitFor(t, "the missing table reported", func() bool { return len(h.missing.snapshot()) >= 1 })
	require.EqualValues(t, 1, h.pending(), "only the entry of the missing table stays pending")
}

// HI-08: rows inserted in the per-table retry must be counted once, not once per
// group plus once for the whole batch.
func TestInsertRowsAreCountedOnce(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *Config) { c.BatchRows = 1 })
	recs := []domain.LogRecord{
		logRec(kernel.LevelError, "svc", "a"),
		logRec(kernel.LevelError, "svc", "b"),
	}
	// The first whole-batch insert reports a missing table; the per-table retry
	// then succeeds for every table. Counting each success and then the whole
	// batch again would double-count.
	h.logs.errs = []error{&domain.TableMissingError{Table: logDayTable(recs[0])}}
	h.appendLogs("svc", recs...)
	defer h.run()()

	waitFor(t, "both rows inserted", func() bool { return len(h.logs.snapshot()) == 2 })
	waitFor(t, "entry acknowledged", func() bool { return h.pending() == 0 })
	require.Equal(t, 2, h.metrics.snapshot().logRows, "RowsInserted must count each row once")
}
