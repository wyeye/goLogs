package obs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func TestReadinessCriticalVsWarning(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	r := NewReadiness(ReadinessConfig{Clock: clock, CacheTTL: time.Second})
	require.NoError(t, r.Add(Check{Name: "mysql", Critical: true, Fn: func(context.Context) error { return nil }}))
	require.NoError(t, r.Add(Check{Name: "day_tables", Critical: false, Fn: func(context.Context) error {
		return errors.New("log_hot_20250103 missing")
	}}))

	rep := r.Report(context.Background())
	require.Equal(t, StatusWarning, rep.Status)
	require.Len(t, rep.Checks, 2)
	require.Equal(t, StatusOK, rep.Checks[0].Status)
	require.Equal(t, StatusFailed, rep.Checks[1].Status)
	require.Contains(t, rep.Checks[1].Error, "missing")

	// /readyz stays 200 while only warnings are present.
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	var body Report
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, StatusWarning, body.Status)

	// A failing critical check makes it 503.
	r2 := NewReadiness(ReadinessConfig{Clock: clock})
	require.NoError(t, r2.Add(Check{Name: "mysql", Critical: true, Fn: func(context.Context) error {
		return errors.New("connection refused")
	}}))
	rec = httptest.NewRecorder()
	r2.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, StatusFailed, body.Status)
}

func TestReadinessCache(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	r := NewReadiness(ReadinessConfig{Clock: clock, CacheTTL: 2 * time.Second})
	var calls int32
	require.NoError(t, r.Add(Check{Name: "db", Critical: true, Fn: func(context.Context) error {
		atomic.AddInt32(&calls, 1)
		return nil
	}}))

	r.Report(context.Background())
	r.Report(context.Background())
	require.EqualValues(t, 1, atomic.LoadInt32(&calls), "second report within the TTL must be cached")

	clock.Advance(2 * time.Second)
	r.Report(context.Background())
	require.EqualValues(t, 2, atomic.LoadInt32(&calls))

	// Add invalidates the cache.
	require.NoError(t, r.Add(Check{Name: "s3", Critical: true, Fn: func(context.Context) error { return nil }}))
	r.Report(context.Background())
	require.EqualValues(t, 3, atomic.LoadInt32(&calls))
}

func TestReadinessCheckTimeout(t *testing.T) {
	r := NewReadiness(ReadinessConfig{})
	require.NoError(t, r.Add(Check{Name: "slow", Critical: true, Timeout: 20 * time.Millisecond,
		Fn: func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}}))
	start := time.Now()
	rep := r.Report(context.Background())
	require.Less(t, time.Since(start), time.Second)
	require.Equal(t, StatusFailed, rep.Status)
	require.Contains(t, rep.Checks[0].Error, "deadline")
}

func TestReadinessAddValidation(t *testing.T) {
	r := NewReadiness(ReadinessConfig{})
	require.Error(t, r.Add(Check{Name: "", Fn: func(context.Context) error { return nil }}))
	require.Error(t, r.Add(Check{Name: "x"}))
	require.NoError(t, r.Add(Check{Name: "x", Fn: func(context.Context) error { return nil }}))
	require.Equal(t, 1, r.CheckCount())
}

func TestHealthzAlwaysOK(t *testing.T) {
	r := NewReadiness(ReadinessConfig{})
	require.NoError(t, r.Add(Check{Name: "db", Critical: true, Fn: func(context.Context) error {
		return errors.New("down")
	}}))
	rec := httptest.NewRecorder()
	r.HealthHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, "ok", body["status"])
}

func scrape(t *testing.T, reg *Registry) string {
	t.Helper()
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	return rec.Body.String()
}

func TestMetricsRegistryContainsCoreNames(t *testing.T) {
	reg := NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)

	// Instantiate every vector so it shows up in the exposition.
	m.Chunker().EntriesRead(buffer.KindLog, 3, 100, 0)
	m.Chunker().SegmentCommitted(1, 10, 2048, 512, 250*time.Millisecond)
	m.Chunker().SegmentFailed(1, "put")
	m.Chunker().OpenBytes(1, 4096)
	m.Chunker().AckLag(buffer.KindLog, 7)
	m.Indexer().EntriesRead(buffer.KindSpan, 1, 10, 0)
	m.Indexer().RowsInserted(buffer.KindSpan, 10)
	m.Indexer().InsertFailed(buffer.KindSpan)
	m.Indexer().PoisonEntry(buffer.KindLog)
	// C2 (perf/c2-streaming): the merge level is a label of the merged counters,
	// and the early merges / stream fallbacks have their own counters.
	m.Compactor().GroupMerged(2, 2, 3, 10, 100, 50, time.Second)
	m.Compactor().GroupMerged(1, 1, 4, 10, 100, 50, time.Second)
	m.Compactor().StreamFallback(2)
	m.Compactor().GroupFailed(2, "manifest")
	m.Compactor().OrphansCollected(10, 2)
	m.Compactor().StageDone(2, "read", time.Second)
	m.Compactor().GetsDone(2, 3)
	m.ColdLogs().QueryFinished("search", kernel.ScanStats{ScannedSegments: 3, ScannedBytes: 1024}, 100*time.Millisecond, nil)
	m.ColdSpans().TraceFinished(kernel.ScanStats{ScannedSegments: 1, ScannedBytes: 10}, 10*time.Millisecond, nil)
	m.SetHotMissingTables(2)
	m.SetCompactionBacklog(5)

	out := scrape(t, reg)
	for _, name := range []string{
		MetricChunkCommitSeconds, MetricChunkOpenBytes, MetricChunkCommittedTotal,
		MetricChunkFailedTotal, MetricChunkEntriesReadTotal, MetricChunkAckLag,
		MetricHotRowsInsertedTotal, MetricHotInsertFailedTotal, MetricHotPoisonEntriesTotal,
		MetricHotEntriesReadTotal, MetricHotMissingTables,
		MetricCompactionBacklog, MetricCompactionMergedTotal, MetricCompactionSegmentsInTotal,
		MetricCompactionFailedTotal, MetricCompactionOrphansDeletedTotal,
		MetricCompactionStageSeconds, MetricCompactionGetTotal,
		MetricQueryScannedBytes, MetricQueryScannedSegments, MetricQueryDurationSeconds, MetricQueryTotal,
		"go_goroutines", "process_cpu_seconds_total",
	} {
		require.Contains(t, out, name, "metrics endpoint must expose %s", name)
	}
	require.Contains(t, out, `golog_hot_missing_tables 2`)
}

// TestMetricsDeadLetterAndSkipCounters covers the counters of the review fixes:
// quarantined payloads per stage, skipped cold segments per reason and truncated
// hot keyword scans per day table.
func TestMetricsDeadLetterAndSkipCounters(t *testing.T) {
	reg := NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)

	// The chunker/indexer adapters implement the business interfaces.
	var _ interface {
		DeadLettered(kind logdomain.SegmentKind, reason string, bytes int64)
	} = m.Chunker()
	var _ interface {
		DeadLettered(kind buffer.Kind, reason string, bytes int64)
	} = m.Indexer()

	m.Chunker().DeadLettered(logdomain.SegmentLog, "undecodable_lines", 12)
	m.Chunker().DeadLettered(logdomain.SegmentLog, "undecodable_lines", 12)
	m.Indexer().DeadLettered(buffer.KindSpan, "malformed_ndjson", 5)
	m.ColdLogs().SegmentError("corrupt")
	m.ColdSpans().SegmentError("not_found")
	m.ObserveHotScanTruncated("log_hot_20250101")

	out := scrape(t, reg)
	require.Contains(t, out, `golog_deadletter_total{reason="undecodable_lines",stage="chunker"} 2`)
	require.Contains(t, out, `golog_deadletter_total{reason="malformed_ndjson",stage="indexer"} 1`)
	require.Contains(t, out, `golog_cold_segment_error_total{reason="corrupt"} 1`)
	require.Contains(t, out, `golog_cold_segment_error_total{reason="not_found"} 1`)
	require.Contains(t, out, `golog_hot_scan_truncated_total{table="log_hot_20250101"} 1`)
}

func TestBufferSamplerGauges(t *testing.T) {
	reg := NewRegistry()
	buf := buffer.NewMemory(2, "chunker", "indexer")
	_, err := buf.Append(context.Background(), 0, buffer.Entry{
		Kind: buffer.KindLog, Service: "svc", Count: 1, Payload: []byte("{}\n"),
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop, err := StartBufferSampler(ctx, reg, buf, 10*time.Millisecond, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	defer stop()

	out := scrape(t, reg)
	require.Contains(t, out, MetricBufferLen)
	require.Contains(t, out, MetricBufferUsedMemoryBytes)
	// R2: the stream dimension is emitted for the single (full) stream of the
	// memory fake, so existing dashboards that add sum by (partition) keep working.
	require.Contains(t, out, `golog_buffer_len{partition="0",stream="buf"}`)
	require.Contains(t, out, `golog_buffer_pending{group="chunker",stream="buf"}`)
	require.Contains(t, out, `golog_buffer_lag{group="chunker",partition="0",stream="buf"}`)
	out2 := scrape(t, reg)
	require.Contains(t, out2, MetricBufferLen)
}

// TestBufferGaugesBothStreams checks the per-stream series of a hot-split buffer:
// both streams report their own length and group state under the stream label.
func TestBufferGaugesBothStreams(t *testing.T) {
	reg := NewRegistry()
	g := newBufferGauges()
	require.NoError(t, reg.Register(g))
	g.Set(buffer.Stats{
		UsedMemoryBytes: 1024,
		Partitions: []buffer.PartitionStats{{
			Partition: 0,
			Len:       3,
			Groups:    map[string]buffer.GroupStats{buffer.GroupChunker: {Lag: 1}},
			Streams: map[string]buffer.StreamStats{
				buffer.StreamBuf: {Stream: buffer.StreamBuf, Len: 3, Groups: map[string]buffer.GroupStats{
					buffer.GroupChunker: {Pending: 2, Lag: 1},
				}},
				buffer.StreamHot: {Stream: buffer.StreamHot, Len: 7, Groups: map[string]buffer.GroupStats{
					buffer.GroupIndexer: {Pending: 5, Lag: 4},
				}},
			},
		}},
		ModeSwitch: []buffer.StreamModeSwitch{{Partition: 0, Stream: buffer.StreamBuf, Pending: 2, Lag: 1}},
	})
	out := scrape(t, reg)
	require.Contains(t, out, `golog_buffer_len{partition="0",stream="buf"} 3`)
	require.Contains(t, out, `golog_buffer_len{partition="0",stream="hot"} 7`)
	require.Contains(t, out, `golog_buffer_pending{group="chunker",stream="buf"} 2`)
	require.Contains(t, out, `golog_buffer_pending{group="indexer",stream="hot"} 5`)
	require.Contains(t, out, `golog_buffer_lag{group="indexer",partition="0",stream="hot"} 4`)
}

func TestStartBufferSamplerValidation(t *testing.T) {
	_, err := StartBufferSampler(context.Background(), NewRegistry(), nil, time.Second, nil)
	require.Error(t, err)
}

func TestNewLogger(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	w := writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(p)
	})

	logger, err := NewLogger(LogConfig{Level: "warn", Output: w})
	require.NoError(t, err)
	logger.Info("hidden")
	logger.Warn("visible", "k", "v")
	mu.Lock()
	text := buf.String()
	mu.Unlock()
	require.NotContains(t, text, "hidden")
	require.Contains(t, text, "visible")
	require.Contains(t, text, "level=WARN")

	buf.Reset()
	logger, err = NewLogger(LogConfig{Level: "debug", JSON: true, Output: w})
	require.NoError(t, err)
	logger.Debug("json-line", "n", 1)
	mu.Lock()
	text = buf.String()
	mu.Unlock()
	require.Contains(t, text, `"msg":"json-line"`)
	require.Contains(t, text, `"level":"DEBUG"`)

	_, err = NewLogger(LogConfig{Level: "loud"})
	require.Error(t, err)
}

// writerFunc adapts a function to io.Writer.
type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestMetricsReRegistrationTolerated(t *testing.T) {
	reg := NewRegistry()
	_, err := NewMetrics(reg)
	require.NoError(t, err)
	_, err = NewMetrics(reg)
	require.NoError(t, err, "an in-process restart may re-register the same metrics")
}

func TestReadinessMethodNotAllowed(t *testing.T) {
	r := NewReadiness(ReadinessConfig{})
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/readyz", strings.NewReader("")))
	require.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	rec = httptest.NewRecorder()
	r.HealthHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/healthz", strings.NewReader("")))
	require.Equal(t, http.StatusMethodNotAllowed, rec.Code)
}

// TestBufferTrimmerHardTrimmedIgnoresNonPositive is the CR-04 regression test: a
// prometheus counter panics on a negative Add, so the adapter ignores
// non-positive counts.
func TestBufferTrimmerHardTrimmedIgnoresNonPositive(t *testing.T) {
	reg := NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)
	tr := m.BufferTrimmer()
	require.NotPanics(t, func() {
		tr.HardTrimmed(-5, -1)
		tr.HardTrimmed(0, 0)
	})
	require.Zero(t, counterValue(t, reg, MetricBufferHardTrimDroppedTotal))
	require.Zero(t, counterValue(t, reg, MetricBufferHardTrimUnackedDroppedTotal))

	tr.HardTrimmed(4, 1)
	require.EqualValues(t, 4, counterValue(t, reg, MetricBufferHardTrimDroppedTotal))
	require.EqualValues(t, 1, counterValue(t, reg, MetricBufferHardTrimUnackedDroppedTotal))
}

// counterValue reads the current value of a counter from the registry.
func counterValue(t *testing.T, reg *Registry, name string) float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		require.Len(t, f.GetMetric(), 1, name)
		return f.GetMetric()[0].GetCounter().GetValue()
	}
	return 0
}

// TestReadinessIgnoresCallerCancellation is the HI-04 regression test: a client
// that disconnects mid-probe (anonymous /readyz scrape, load balancer timeout)
// must not poison the shared answer cache with a context.Canceled 503.
func TestReadinessIgnoresCallerCancellation(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	r := NewReadiness(ReadinessConfig{Clock: clock, CacheTTL: 2 * time.Second})
	var calls int32
	require.NoError(t, r.Add(Check{Name: "mysql", Critical: true, Fn: func(ctx context.Context) error {
		atomic.AddInt32(&calls, 1)
		select {
		case <-time.After(100 * time.Millisecond):
			// A real probe reports its own context: cancelled means "gave up".
			return ctx.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	}}))

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel() // the client hangs up while the probe is running
	}()
	rep := r.Report(ctx)
	require.Equal(t, StatusOK, rep.Status, "the caller's cancellation must not fail the check")
	require.Equal(t, StatusOK, rep.Checks[0].Status)

	// The cancelled caller's report is not cached (it may have been cut short), so
	// the next scrape probes again — and answers 200, not the 503 the cancelled
	// caller would have poisoned the cache with.
	rep = r.Report(context.Background())
	require.Equal(t, StatusOK, rep.Status)
	require.EqualValues(t, 2, atomic.LoadInt32(&calls))

	// That healthy report is cached: further scrapes within the TTL are free.
	rep = r.Report(context.Background())
	require.Equal(t, StatusOK, rep.Status)
	require.EqualValues(t, 2, atomic.LoadInt32(&calls))
}

// TestReadinessCoalescesConcurrentRefreshes checks that a scrape storm runs the
// probes once instead of once per caller.
func TestReadinessCoalescesConcurrentRefreshes(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	r := NewReadiness(ReadinessConfig{Clock: clock, CacheTTL: 2 * time.Second})
	var calls int32
	require.NoError(t, r.Add(Check{Name: "db", Critical: true, Fn: func(context.Context) error {
		atomic.AddInt32(&calls, 1)
		time.Sleep(100 * time.Millisecond)
		return nil
	}}))

	const n = 8
	var wg sync.WaitGroup
	reports := make([]Report, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			reports[i] = r.Report(context.Background())
		}(i)
	}
	wg.Wait()
	require.EqualValues(t, 1, atomic.LoadInt32(&calls), "concurrent refreshes must coalesce")
	for _, rep := range reports {
		require.Equal(t, StatusOK, rep.Status)
		require.Len(t, rep.Checks, 1)
	}
}

// TestReadinessDoesNotCacheCancelledCaller pins the second half of HI-04: a
// report produced for a caller that was already gone must not be cached.
func TestReadinessDoesNotCacheCancelledCaller(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	r := NewReadiness(ReadinessConfig{Clock: clock, CacheTTL: time.Minute})
	var calls int32
	require.NoError(t, r.Add(Check{Name: "db", Critical: true, Fn: func(context.Context) error {
		atomic.AddInt32(&calls, 1)
		return nil
	}}))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rep := r.Report(ctx)
	require.Equal(t, StatusOK, rep.Status)

	// Not cached: the next scrape runs the checks itself.
	rep = r.Report(context.Background())
	require.Equal(t, StatusOK, rep.Status)
	require.EqualValues(t, 2, atomic.LoadInt32(&calls))

	// The report of the healthy caller was cached by the second call above.
	rep = r.Report(context.Background())
	require.Equal(t, StatusOK, rep.Status)
	require.EqualValues(t, 2, atomic.LoadInt32(&calls))
}

// TestQueryGateMetrics pins the Q2 gate observability (docs/perf-design.md §3):
// the adapter satisfies the segread observer contracts and publishes the four
// golog_query_gate_* series.
func TestQueryGateMetrics(t *testing.T) {
	reg := NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)

	g := m.QueryGate()
	var _ segread.GateObserver = g
	var _ segread.GateWaitingObserver = g

	g.OnInflight(7)
	g.OnWaiting(3)
	g.OnWait(150 * time.Millisecond)
	g.OnRejected()

	out := scrape(t, reg)
	require.Contains(t, out, MetricQueryGateInflight)
	require.Contains(t, out, MetricQueryGateWaiting)
	require.Contains(t, out, MetricQueryGateWaitSeconds)
	require.Contains(t, out, MetricQueryGateRejectedTotal)
	require.Contains(t, out, "golog_query_gate_inflight 7")
	require.Contains(t, out, "golog_query_gate_waiting 3")
	require.Contains(t, out, "golog_query_gate_wait_seconds_count 1")
	require.Contains(t, out, "golog_query_gate_wait_seconds_sum 0.15")
	require.Contains(t, out, "golog_query_gate_rejected_total 1")
}

// TestBufferPayloadMetrics pins the R1 metrics wiring: raw/stored bytes per
// stage (so raw/stored is the compression ratio), the compression histogram and
// the decompress-error counter per codec.
func TestBufferPayloadMetrics(t *testing.T) {
	reg := NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)
	pm := m.BufferPayload()
	pm.PayloadBytes(buffer.PayloadStageRaw, 1000)
	pm.PayloadBytes(buffer.PayloadStageRaw, 24)
	pm.PayloadBytes(buffer.PayloadStageStored, 250)
	pm.PayloadBytes(buffer.PayloadStageStored, 0) // non-positive is ignored
	pm.Compressed(2 * time.Millisecond)
	pm.DecompressFailed(buffer.CodecZstd)
	pm.DecompressFailed("") // unknown codec is labelled "unknown"

	families, err := reg.Gather()
	require.NoError(t, err)
	values := map[string]map[string]float64{}
	counts := map[string]float64{}
	for _, f := range families {
		switch f.GetName() {
		case MetricBufferPayloadBytesTotal:
			per := map[string]float64{}
			for _, metric := range f.GetMetric() {
				per[metric.GetLabel()[0].GetValue()] = metric.GetCounter().GetValue()
			}
			values["payload"] = per
		case MetricBufferDecompressErrorsTotal:
			per := map[string]float64{}
			for _, metric := range f.GetMetric() {
				per[metric.GetLabel()[0].GetValue()] = metric.GetCounter().GetValue()
			}
			values["errors"] = per
		case MetricBufferCompressSeconds:
			counts["compress"] = float64(f.GetMetric()[0].GetHistogram().GetSampleCount())
		}
	}
	require.EqualValues(t, 1024, values["payload"]["raw"])
	require.EqualValues(t, 250, values["payload"]["stored"])
	require.EqualValues(t, 1, values["errors"][buffer.CodecZstd])
	require.EqualValues(t, 1, values["errors"]["unknown"])
	require.EqualValues(t, 1, counts["compress"])
}

// TestReadinessBareHandlerHidesDetails: the anonymous /readyz response carries
// only the aggregate status, never check names, hosts, ports or driver errors.
func TestReadinessBareHandlerHidesDetails(t *testing.T) {
	r := NewReadiness(ReadinessConfig{})
	require.NoError(t, r.Add(Check{Name: "mysql", Critical: true, Fn: func(context.Context) error {
		return errors.New("dial tcp 10.0.0.7:3306: driver: bad connection")
	}}))
	rec := httptest.NewRecorder()
	r.BareHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, StatusFailed, body["status"])
	require.NotContains(t, body, "checks")
	require.NotContains(t, rec.Body.String(), "10.0.0.7")
	require.NotContains(t, rec.Body.String(), "mysql")
	require.NotContains(t, rec.Body.String(), "driver")
}
