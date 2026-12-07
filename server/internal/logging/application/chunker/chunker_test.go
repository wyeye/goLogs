package chunker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testStart is the fake clock start used by most tests.
var testStart = time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)

// TestSealBySize checks that a builder is sealed as soon as its NDJSON reaches
// SegmentTargetRawBytes and that every record ends up in exactly one segment.
func TestSealBySize(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	cfg := env.config()
	cfg.SegmentTargetRawBytes = 250
	recv := testStart.UnixMicro()

	// Each entry holds one ~145 byte record, so two entries cross the 250 byte
	// target and every pair of entries forms one segment.
	for i := 0; i < 6; i++ {
		env.appendLogs(0, "svc-size", recv+int64(i), mkLog(int64(100+i), "svc-size", recv+int64(i), recv))
	}
	c, _ := env.startNew(cfg)
	env.waitQuiet(c, 3)

	segments := env.manifests()
	require.Len(t, segments, 3, "six entries of ~2 rows each must form three segments")
	var seen []int64
	for _, m := range segments {
		require.GreaterOrEqual(t, m.RawBytes, int64(250), "a sealed segment reached the size target")
		require.Equal(t, domain.SegmentLog, m.Kind)
		require.Equal(t, "svc-size", m.Service)
		require.Equal(t, BucketStart(recv, testTZ), m.BucketStartUS)
		require.NotNil(t, m.SourcePartition)
		require.Equal(t, 0, *m.SourcePartition)
		require.NotEmpty(t, m.SourceEntryFrom)
		require.NotEmpty(t, m.SourceEntryTo)
	}
	for _, rec := range env.readLogs() {
		seen = append(seen, int64(rec.ID))
	}
	require.Len(t, seen, 6)
	require.Len(t, uniqueSorted(seen), 6, "every record appears exactly once")
	for _, m := range segments {
		require.Equal(t, int64(2), m.RowCount)
	}
}

// TestSealByAge checks the SegmentMaxAge seal driven by the injected clock.
func TestSealByAge(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	cfg := env.config()
	cfg.SegmentTargetRawBytes = 1 << 20
	cfg.SegmentMaxAge = 5 * time.Minute
	recv := testStart.UnixMicro()

	env.appendLogs(0, "svc-age", recv, mkLog(1, "svc-age", recv, recv))
	c, _ := env.startNew(cfg)

	waitFor(t, "the builder to hold the entry", func() bool { return c.OpenBuilders() == 1 })
	require.Empty(t, env.manifests(), "a fresh builder must not be sealed by age yet")

	env.clock.Advance(6 * time.Minute)
	env.waitQuiet(c, 1)
	require.Len(t, env.manifests(), 1)
	require.Len(t, env.readLogs(), 1)
}

// TestGroupByServiceAndHour pins the (kind, service, receive-hour) grouping in
// the configured bucket timezone, including the Asia/Shanghai midnight boundary
// and the partition split.
func TestGroupByServiceAndHour(t *testing.T) {
	dayStart := time.Date(2025, 1, 1, 23, 55, 0, 0, testTZ)
	env := newTestEnv(t, 2, dayStart)
	cfg := env.config()
	lastHour := time.Date(2025, 1, 1, 23, 59, 30, 0, testTZ).UnixMicro()
	nextHour := time.Date(2025, 1, 2, 0, 0, 30, 0, testTZ).UnixMicro()

	env.appendLogs(0, "svc-a", lastHour, mkLog(1, "svc-a", lastHour, lastHour), mkLog(2, "svc-a", lastHour, lastHour))
	env.appendLogs(0, "svc-a", nextHour, mkLog(3, "svc-a", nextHour, nextHour))
	env.appendLogs(0, "svc-b", lastHour, mkLog(4, "svc-b", lastHour, lastHour))
	// The same service and hour arriving on another partition stays in its own
	// builder (docs/architecture.md §3.1: partition ownership).
	env.appendLogs(1, "svc-a", lastHour, mkLog(5, "svc-a", lastHour, lastHour))

	c, _ := env.startNew(cfg)
	waitFor(t, "four open builders", func() bool { return c.OpenBuilders() == 4 })
	require.NoError(t, c.FlushAll(context.Background()))
	env.waitQuiet(c, 4)

	segments := env.manifests()
	require.Len(t, segments, 4)
	bucket23 := time.Date(2025, 1, 1, 23, 0, 0, 0, testTZ).UnixMicro()
	bucket00 := time.Date(2025, 1, 2, 0, 0, 0, 0, testTZ).UnixMicro()

	rows := map[string]int64{}
	type group struct {
		service   string
		partition int
		bucket    int64
	}
	counts := map[group]int64{}
	for _, m := range segments {
		rows[m.Service] += m.RowCount
		require.NotNil(t, m.SourcePartition)
		counts[group{m.Service, *m.SourcePartition, m.BucketStartUS}] += m.RowCount
		switch m.BucketStartUS {
		case bucket23:
			require.Contains(t, m.S3Key, "/dt=2025-01-01/hh=23/")
		case bucket00:
			require.Contains(t, m.S3Key, "/dt=2025-01-02/hh=00/")
		default:
			t.Fatalf("unexpected bucket in segment %+v", m)
		}
	}
	require.Equal(t, map[string]int64{"svc-a": 4, "svc-b": 1}, rows)
	require.Equal(t, map[group]int64{
		{service: "svc-a", partition: 0, bucket: bucket23}: 2,
		{service: "svc-a", partition: 0, bucket: bucket00}: 1,
		{service: "svc-b", partition: 0, bucket: bucket23}: 1,
		{service: "svc-a", partition: 1, bucket: bucket23}: 1,
	}, counts)
	require.Len(t, uniqueSorted(idsOf(env.readLogs())), 5)
}

// TestLogsAndSpansMalformedEmptyAndUnknownKind checks both kinds end to end and
// that poison payloads never block or lose a usable entry.
func TestLogsAndSpansMalformedEmptyAndUnknownKind(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	recv := testStart.UnixMicro()
	trace := kernel.NewTraceID()
	span := kernel.NewSpanID()

	goodLog := mkLog(1, "svc-mix", recv, recv)
	goodSpan := mkSpan(trace, span, "svc-mix", recv, recv)
	mixedLogs := append(marshalNDJSON(t, []domain.LogRecord{goodLog}), []byte("{not-json\n")...)
	mixedLogs = append(mixedLogs, marshalNDJSON(t, []domain.LogRecord{mkLog(2, "svc-mix", recv, recv)})...)
	mixedSpans := append(marshalNDJSON(t, []tracingdomain.Span{goodSpan}), []byte("[]\n42\n")...)

	env.appendRaw(0, buffer.KindLog, "svc-mix", recv, mixedLogs, 2)
	env.appendRaw(0, buffer.KindSpan, "svc-mix", recv, mixedSpans, 1)
	env.appendRaw(0, buffer.KindLog, "svc-mix", recv, nil, 0)
	env.appendRaw(0, buffer.KindLog, "svc-mix", recv, []byte("garbage\nmore garbage\n"), 2)
	env.appendRaw(0, buffer.Kind(9), "svc-mix", recv, []byte(`{"id":"1"}`+"\n"), 1)

	mixCfg := env.config()
	mixCfg.SegmentTargetRawBytes = 1 // seal every write
	c, _ := env.startNew(mixCfg)
	env.waitQuiet(c, 2)

	segments := env.manifests()
	require.Len(t, segments, 2, "only the mixed log and span entries produce segments")
	logs := env.readLogs()
	spans := env.readSpans()
	require.Len(t, logs, 2)
	require.Len(t, uniqueSorted(idsOf(logs)), 2)
	require.Len(t, spans, 1)
	require.Equal(t, trace, spans[0].TraceID)
	require.Equal(t, span, spans[0].SpanID)
	require.Equal(t, 5, env.metrics.malformedCount(), "one bad log line, two bad span lines and two garbage lines")
}

// TestFlushAllAndShutdownFlush checks the explicit flush and the flush Run does
// on shutdown.
func TestFlushAllAndShutdownFlush(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	recv := testStart.UnixMicro()
	env.appendLogs(0, "svc-1", recv, mkLog(1, "svc-1", recv, recv))
	env.appendLogs(0, "svc-2", recv, mkLog(2, "svc-2", recv, recv))

	c, stop := env.startNew(env.config())
	waitFor(t, "two open builders", func() bool { return c.OpenBuilders() == 2 })

	require.NoError(t, c.FlushAll(context.Background()))
	require.Zero(t, c.OpenBuilders())
	require.Zero(t, c.OpenRawBytes())
	require.Len(t, env.manifests(), 2)
	require.Zero(t, env.pendingEntries())
	require.NoError(t, c.FlushAll(context.Background()), "flushing nothing is a no-op")

	env.appendLogs(0, "svc-3", recv, mkLog(3, "svc-3", recv, recv))
	waitFor(t, "the third builder", func() bool { return c.OpenBuilders() == 1 })
	require.ErrorIs(t, stop(), context.Canceled)
	require.Zero(t, c.OpenBuilders())
	require.Len(t, env.manifests(), 3, "the shutdown flush commits the open builder")
	require.Zero(t, env.pendingEntries())
	require.Len(t, uniqueSorted(idsOf(env.readLogs())), 3)
}

// TestMemoryPressureEarlySeal checks that exceeding MaxOpenRawBytes seals the
// largest builder long before the size target is reached.
func TestMemoryPressureEarlySeal(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	cfg := env.config()
	cfg.SegmentTargetRawBytes = 1 << 20
	cfg.MaxOpenRawBytes = 250
	recv := testStart.UnixMicro()

	// Two entries (~448 bytes) exceed MaxOpenRawBytes long before
	// SegmentTargetRawBytes.
	for i := 0; i < 2; i++ {
		env.appendLogs(0, "svc-mem", recv, mkLog(int64(10+i), "svc-mem", recv+int64(i), recv))
	}
	c, _ := env.startNew(cfg)
	waitFor(t, "memory pressure to seal the builder", func() bool { return len(env.manifests()) >= 1 })
	sealed := env.manifests()[0]
	require.Less(t, sealed.RawBytes, int64(cfg.SegmentTargetRawBytes),
		"the segment is far below the size target")

	for i := 2; i < 5; i++ {
		env.appendLogs(0, "svc-mem", recv, mkLog(int64(10+i), "svc-mem", recv+int64(i), recv))
	}
	waitFor(t, "all five entries to be read", func() bool { return env.metrics.readCount() == 5 })
	// The trailing partial builder is below the pressure limit; the flush
	// commits it (as a shutdown would).
	env.flushUntilQuiet(c, 10*time.Second)
	// How the three trailing entries are split over batches depends on read
	// timing (each batch that crosses MaxOpenRawBytes seals early), so only a
	// lower bound is deterministic.
	require.GreaterOrEqual(t, len(env.manifests()), 2)
	require.Zero(t, c.OpenRawBytes())
	require.Len(t, uniqueSorted(idsOf(env.readLogs())), 5)
}

// TestUploadFailureRetryOrder verifies the commit ordering (PUT, VERIFY, INSERT,
// ACK) and that a failing upload is retried with the same segment id.
func TestUploadFailureRetryOrder(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	events := &eventLog{}
	env.logger = testLogger()
	st := newHookStore(env.store, events)
	st.failPuts = 2
	env.store = st
	env.man = newHookManifest(env.realMan, events)
	cfg := env.config()
	cfg.Buffer = newHookBuffer(env.buf, events)
	cfg.SegmentTargetRawBytes = 1 // seal every entry: exercise the commit path
	cfg.UploadRetries = 3
	cfg.UploadBackoff = time.Millisecond
	recv := testStart.UnixMicro()
	env.appendLogs(0, "svc-retry", recv, mkLog(1, "svc-retry", recv, recv))

	c, _ := env.startNew(cfg)
	env.waitQuiet(c, 1)

	ev := events.snapshot()
	require.NotEmpty(t, ev)
	puts := 0
	for _, e := range ev {
		if len(e) > 4 && e[:4] == "put:" {
			puts++
		}
	}
	require.Equal(t, 3, puts, "two injected failures then one success")
	insertIdx := events.first("insert:")
	ackIdx := events.first("ack")
	require.Greater(t, insertIdx, events.first("put:"))
	require.Greater(t, ackIdx, insertIdx, "the entry is acknowledged only after the manifest insert")
	require.Equal(t, []string{"put", "put"}, env.metrics.failureStages())
	require.Equal(t, 1, env.metrics.commitCount())
	require.Len(t, env.manifests(), 1)
}

// TestVerifySizeMismatchRetried checks that a wrong stored size fails the verify
// step (so no manifest row is written) and that the retry commits.
func TestVerifySizeMismatchRetried(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	events := &eventLog{}
	env.logger = testLogger()
	st := newHookStore(env.store, events)
	st.bumpHeads = 1
	st.bumpBy = 7
	env.store = st
	env.man = newHookManifest(env.realMan, events)
	cfg := env.config()
	cfg.SegmentTargetRawBytes = 1 // seal every entry: exercise the commit path
	cfg.UploadRetries = 3
	cfg.UploadBackoff = time.Millisecond
	recv := testStart.UnixMicro()
	env.appendLogs(0, "svc-verify", recv, mkLog(1, "svc-verify", recv, recv))

	c, _ := env.startNew(cfg)
	env.waitQuiet(c, 1)
	require.Equal(t, []string{"verify"}, env.metrics.failureStages())
	require.Equal(t, 1, env.metrics.commitCount())
	segs := env.manifests()
	require.Len(t, segs, 1)

	// Both PUTs used the same segment id (same retry target).
	var keys []string
	for _, e := range events.snapshot() {
		if len(e) > 4 && e[:4] == "put:" {
			keys = append(keys, e[4:])
		}
	}
	require.Len(t, keys, 2)
	require.Equal(t, keys[0], keys[1])
	require.Contains(t, keys[0], segs[0].SegmentID)
}

// TestCrashRecoveryNoLoss simulates a crashed chunker (its store never accepted
// anything, so no entry was acknowledged) and shows that a fresh chunker on the
// same buffer recovers every entry and commits it.
func TestCrashRecoveryNoLoss(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	events := &eventLog{}
	env.logger = testLogger()
	faulty := newHookStore(env.store, events)
	faulty.failPuts = 1 << 30 // every upload fails
	recv := testStart.UnixMicro()
	const n = 4
	for i := 0; i < n; i++ {
		env.appendLogs(0, "svc-crash", recv, mkLog(int64(200+i), "svc-crash", recv+int64(i), recv))
	}

	crashCfg := env.config()
	crashCfg.Store = faulty
	crashCfg.UploadRetries = 2
	crashCfg.UploadBackoff = time.Millisecond
	crashed, stopCrashed := env.startNew(crashCfg)
	waitFor(t, "the crashed chunker to buffer every entry", func() bool {
		return crashed.OpenBuilders() == 1 && env.pendingEntries() == n
	})
	require.Error(t, crashed.FlushAll(context.Background()), "the faulty store never commits")
	require.Empty(t, env.manifests(), "nothing reached the manifest")
	require.GreaterOrEqual(t, len(env.metrics.failureStages()), 2, "every upload attempt failed")
	for _, stage := range env.metrics.failureStages() {
		require.Equal(t, "put", stage)
	}
	require.Equal(t, int64(n), env.pendingEntries(), "nothing was acknowledged")
	require.Error(t, stopCrashed(), "the shutdown flush reports the failed commits")
	require.Equal(t, int64(n), env.pendingEntries(), "the entries are still safe in the buffer")

	// A fresh chunker on the same buffer recovers the pending entries.
	env.store = env.realSt
	before := env.metrics.readCount()
	healthy, _ := env.startNew(env.config())
	waitFor(t, "the healthy chunker to recover the entries", func() bool {
		return env.metrics.readCount()-before == n && healthy.OpenBuilders() == 1
	})
	require.NoError(t, healthy.FlushAll(context.Background()))
	env.waitQuiet(healthy, 1)
	require.Len(t, env.manifests(), 1)
	require.Len(t, uniqueSorted(idsOf(env.readLogs())), n, "no loss")
	require.Zero(t, env.pendingEntries())
}

// TestCommittedButUnackedProducesDedupableDuplicates simulates a crash between
// "manifest inserted" and "entries acknowledged": the replayed entries land in a
// second segment with a new segment id, so queries de-duplicate by record id.
func TestCommittedButUnackedProducesDedupableDuplicates(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	env.logger = testLogger()
	events := &eventLog{}
	insertingManifest := newHookManifest(env.realMan, events)
	insertingManifest.failAfter = 1 << 30 // insert the row, then report a failure
	recv := testStart.UnixMicro()
	const n = 3
	for i := 0; i < n; i++ {
		env.appendLogs(0, "svc-dup", recv, mkLog(int64(300+i), "svc-dup", recv+int64(i), recv))
	}

	crashCfg := env.config()
	crashCfg.Manifest = insertingManifest
	crashCfg.UploadRetries = 1
	crashCfg.UploadBackoff = time.Millisecond
	crashed, stopCrashed := env.startNew(crashCfg)
	waitFor(t, "the crashed chunker to buffer every entry", func() bool {
		return crashed.OpenBuilders() == 1 && env.pendingEntries() == n
	})
	require.Error(t, crashed.FlushAll(context.Background()))
	require.Len(t, env.manifests(), 1, "the manifest row was written before the failure")
	require.Equal(t, int64(n), env.pendingEntries(), "the failure happened before the ack")
	require.Error(t, stopCrashed())

	// Restart with a healthy manifest repository: the replay writes a new
	// segment (new segment id) with the same records.
	before := env.metrics.readCount()
	healthy, _ := env.startNew(env.config())
	waitFor(t, "the healthy chunker to recover the entries", func() bool {
		return env.metrics.readCount()-before == n && healthy.OpenBuilders() == 1
	})
	require.NoError(t, healthy.FlushAll(context.Background()))
	env.waitQuiet(healthy, 1)
	segs := env.manifests()
	require.Len(t, segs, 2, "the committed-but-unacked segment and the replay")
	recs := env.readLogs()
	require.Len(t, recs, 2*n, "the records are stored twice")
	require.Len(t, uniqueSorted(idsOf(recs)), n, "de-duplication by record id removes the duplicates")
	require.Zero(t, env.pendingEntries())
	require.NotEqual(t, segs[0].SegmentID, segs[1].SegmentID)
}

// TestMalformedOnlyEntriesAreAckedImmediately pins the poison-pill rule.
func TestMalformedOnlyEntriesAreAckedImmediately(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	recv := testStart.UnixMicro()
	env.appendRaw(0, buffer.KindLog, "svc-poison", recv, []byte("nonsense\n"), 1)
	env.appendRaw(0, buffer.KindSpan, "svc-poison", recv, []byte("nonsense\n"), 1)

	c, _ := env.startNew(env.config())
	waitFor(t, "both entries to be read", func() bool { return env.metrics.readCount() == 2 })
	env.waitQuiet(c, 0)
	require.Empty(t, env.manifests())
	require.Zero(t, c.OpenBuilders())
	require.Zero(t, env.pendingEntries())
	require.Equal(t, 2, env.metrics.malformedCount())
}

// TestRunRejectsNilContextAndDoubleRun documents the entry point guards.
func TestRunRejectsNilContextAndDoubleRun(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	c, err := New(env.config())
	require.NoError(t, err)
	//nolint:staticcheck // a nil context is exactly what we are testing
	require.Error(t, c.Run(nil))

	started, _ := env.startExisting(c)
	waitFor(t, "the first Run to start", func() bool { return started.running.Load() })
	require.Error(t, started.Run(context.Background()))
}

// TestNewValidatesConfig checks the constructor's validation.
func TestNewValidatesConfig(t *testing.T) {
	env := newTestEnv(t, 1, testStart)
	base := env.config()

	bad := base
	bad.Buffer = nil
	_, err := New(bad)
	require.Error(t, err)

	bad = base
	bad.Store = nil
	_, err = New(bad)
	require.Error(t, err)

	bad = base
	bad.Manifest = nil
	_, err = New(bad)
	require.Error(t, err)

	bad = base
	bad.SegmentTargetRawBytes = -1
	_, err = New(bad)
	require.Error(t, err)

	bad = base
	bad.MaxOpenRawBytes = -1
	_, err = New(bad)
	require.Error(t, err)

	// Defaults are applied.
	c, err := New(base)
	require.NoError(t, err)
	require.Equal(t, testStart.UnixMicro(), c.nowUS())
	require.NotEmpty(t, c.cfg.TempDir)
	require.Equal(t, DefaultReadBatch, c.cfg.ReadBatch)
	require.Equal(t, 3, c.cfg.UploadRetries)
}

// TestBucketStart pins the receive-hour bucketing of the manifest and the object
// key across timezones (docs/decisions.md D-07, docs/glseg.md §2).
func TestBucketStart(t *testing.T) {
	shanghai := testTZ
	utc := time.UTC
	// A zone with a 30 minute offset makes the "hour start" not UTC-aligned.
	india := time.FixedZone("IST", 5*3600+1800)

	cases := []struct {
		name string
		ts   time.Time
		loc  *time.Location
		want time.Time
	}{
		{
			name: "shanghai hour start",
			ts:   time.Date(2025, 1, 1, 23, 59, 30, 0, shanghai),
			loc:  shanghai,
			want: time.Date(2025, 1, 1, 23, 0, 0, 0, shanghai),
		},
		{
			name: "shanghai midnight boundary",
			ts:   time.Date(2025, 1, 2, 0, 0, 0, 0, shanghai),
			loc:  shanghai,
			want: time.Date(2025, 1, 2, 0, 0, 0, 0, shanghai),
		},
		{
			name: "utc",
			ts:   time.Date(2025, 6, 30, 12, 34, 56, 0, utc),
			loc:  utc,
			want: time.Date(2025, 6, 30, 12, 0, 0, 0, utc),
		},
		{
			name: "half-hour offset zone",
			ts:   time.Date(2025, 6, 30, 12, 34, 56, 0, india),
			loc:  india,
			want: time.Date(2025, 6, 30, 12, 0, 0, 0, india),
		},
		{
			name: "nil location means utc",
			ts:   time.Date(2025, 6, 30, 12, 34, 56, 0, utc),
			loc:  nil,
			want: time.Date(2025, 6, 30, 12, 0, 0, 0, utc),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := BucketStart(tc.ts.UnixMicro(), tc.loc)
			require.Equal(t, tc.want.UnixMicro(), got)
			// Object keys derive dt=/hh= from the bucket in the bucket timezone.
			key := glsegKeyFor(t, got, tc.loc)
			require.Contains(t, key, "/dt="+tc.want.Format("2006-01-02")+"/hh="+tc.want.Format("15")+"/")
		})
	}
}

// glsegKeyFor builds the object key of a segment (test helper).
func glsegKeyFor(t *testing.T, bucketStartUS int64, loc *time.Location) string {
	t.Helper()
	if loc == nil {
		loc = time.UTC
	}
	return glseg.ObjectKey(glseg.KindLog, "svc", kernel.TimeFromMicro(bucketStartUS), loc, "0123456789abcdef0123456789abcdef")
}
