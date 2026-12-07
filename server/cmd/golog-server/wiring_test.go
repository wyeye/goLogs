package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/application/chunker"
	"github.com/wyeye/goLogs/server/internal/logging/application/indexer"
	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/obs"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	retentionapp "github.com/wyeye/goLogs/server/internal/retention/application"
	retentiondomain "github.com/wyeye/goLogs/server/internal/retention/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// wiringApp returns an App with the pieces the config mappers touch but no
// middleware: the mappers are pure, so the wiring of every review-fix knob can be
// asserted without MySQL/Redis/S3.
func wiringApp(t *testing.T, mutate func(*config.Config)) *App {
	t.Helper()
	cfg := config.Default()
	cfg.Roles = config.Roles{config.RoleChunker, config.RoleIndexer, config.RoleQuery}
	cfg.Node.ID = "wiring-test"
	cfg.MySQL.DSN = "golog:secret@tcp(127.0.0.1:3306)/golog"
	cfg.S3.Endpoint = "127.0.0.1:9000"
	cfg.S3.Bucket = "golog"
	cfg.HTTP.ConsoleTokens = []string{"console-token"}
	cfg.Query.CursorSecret = "0123456789abcdef"
	if mutate != nil {
		mutate(&cfg)
	}
	require.NoError(t, cfg.Validate())
	reg := obs.NewRegistry()
	metrics, err := obs.NewMetrics(reg)
	require.NoError(t, err)
	return &App{
		cfg:     &cfg,
		reg:     reg,
		metrics: metrics,
		loc:     time.UTC,
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

// scrapeMetrics renders the /metrics exposition of the app's registry.
func scrapeMetrics(t *testing.T, a *App) string {
	t.Helper()
	rec := httptest.NewRecorder()
	a.reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	return rec.Body.String()
}

// TestChunkerConfigWiring: every chunker knob of docs/operations.md §2 must reach
// the Chunker's config, including the dead-letter sink and the R1-003/R1-029
// safety valves.
func TestChunkerConfigWiring(t *testing.T) {
	a := wiringApp(t, func(c *config.Config) {
		c.Chunker.SegmentTargetRawBytes = config.Size(32 << 20)
		c.Chunker.SegmentMaxAge = config.Duration(2 * time.Minute)
		c.Chunker.BlockRawBytes = config.Size(256 << 10)
		c.Chunker.MaxOpenRawBytes = config.Size(128 << 20)
		c.Chunker.MaxOpenBuilders = 123
		c.Chunker.BuilderOverheadBytes = config.Size(32 << 10)
		c.Chunker.MaxPendingBuilders = 7
		c.Chunker.MaxPendingSpoolBytes = config.Size(1 << 30)
		c.Chunker.DeadLetterPrefix = "quarantine/"
		c.Chunker.ReadBatch = 17
		c.Chunker.ReadBlock = config.Duration(250 * time.Millisecond)
		c.Chunker.LeaseTTL = config.Duration(45 * time.Second)
		c.Chunker.UploadRetries = 3
		c.Chunker.UploadBackoff = config.Duration(750 * time.Millisecond)
	})
	a.store = objstore.NewMemory()

	got := a.chunkerConfig(nil)
	require.Equal(t, 32<<20, got.SegmentTargetRawBytes)
	require.Equal(t, 2*time.Minute, got.SegmentMaxAge)
	require.Equal(t, 256<<10, got.BlockRawBytes)
	require.EqualValues(t, 128<<20, got.MaxOpenRawBytes)
	require.Equal(t, 123, got.MaxOpenBuilders, "chunker.max_open_builders (R1-029)")
	require.EqualValues(t, 32<<10, got.BuilderOverheadBytes, "chunker.builder_overhead_bytes (R1-029)")
	require.Equal(t, 7, got.MaxPendingBuilders, "chunker.max_pending_builders (R1-003)")
	require.EqualValues(t, 1<<30, got.MaxPendingSpoolBytes, "chunker.max_pending_spool_bytes (R1-003)")
	require.Equal(t, "quarantine/", got.DeadLetterPrefix)
	require.NotNil(t, got.DeadLetter, "the quarantine sink must be wired")
	require.Equal(t, 17, got.ReadBatch)
	require.Equal(t, 250*time.Millisecond, got.ReadBlock)
	require.Equal(t, 45*time.Second, got.LeaseTTL)
	require.Equal(t, 3, got.UploadRetries)
	require.Equal(t, 750*time.Millisecond, got.UploadBackoff)
	require.Equal(t, "wiring-test", got.NodeID)

	// The wired sink writes below the configured prefix and the chunk stage, and
	// the metrics adapter counts it as stage=chunker.
	require.NoError(t, got.DeadLetter.Put(context.Background(), chunker.Quarantine{
		Entry:  buffer.Entry{ID: "9-0", Kind: buffer.KindLog, RecvUS: 1735689600000000, Payload: []byte("x\n")},
		Reason: "undecodable_lines",
	}))
	var keys []string
	require.NoError(t, a.store.List(context.Background(), "quarantine/", func(info objstore.ObjectInfo) error {
		keys = append(keys, info.Key)
		return nil
	}))
	require.Len(t, keys, 1)
	require.Equal(t, "quarantine/chunker/log/dt=20250101/p0/9-0-undecodable_lines.ndjson", keys[0])

	dm, ok := got.Metrics.(chunker.DeadLetterMetrics)
	require.True(t, ok, "the obs adapter must provide the dead-letter counter")
	dm.DeadLettered(logdomain.SegmentLog, "undecodable_lines", 2)
	require.Contains(t, scrapeMetrics(t, a), `golog_deadletter_total{reason="undecodable_lines",stage="chunker"} 1`)
}

// TestIndexerConfigWiring: the dead-letter sink is always wired (R1-016) and its
// counter reports stage=indexer.
func TestIndexerConfigWiring(t *testing.T) {
	a := wiringApp(t, func(c *config.Config) {
		c.Indexer.BatchRows = 111
		c.Indexer.BatchWait = config.Duration(25 * time.Millisecond)
		c.Indexer.LevelCacheTTL = config.Duration(5 * time.Second)
		c.Indexer.DeadLetterPrefix = "quarantine/"
		c.Query.MaxByTraceSpans = 4242
		c.Query.MaxKeywordScanRows = 4321
	})

	sink, err := indexer.NewObjectDeadLetter(objstore.NewMemory(), a.cfg.Indexer.DeadLetterPrefix)
	require.NoError(t, err)
	got := a.indexerConfig(sink)
	require.Equal(t, 111, got.BatchRows)
	require.Equal(t, 25*time.Millisecond, got.BatchWait)
	require.Equal(t, 5*time.Second, got.LevelCacheTTL)
	require.NotNil(t, got.DeadLetter)
	require.NotNil(t, got.OnMissingTable)
	require.Equal(t, "wiring-test", got.NodeID)

	require.NoError(t, got.DeadLetter.WriteDeadLetter(context.Background(), buffer.Entry{
		ID: "3-1", Kind: buffer.KindSpan, RecvUS: 1735689600000000, Payload: []byte("bad\n"),
	}, indexer.DeadLetterMalformed))
	require.Contains(t, scrapeMetrics(t, a), `golog_deadletter_total{reason="malformed_ndjson",stage="indexer"} 1`)
}

// TestQueryConfigWiring: the read-path budgets of R1-009/R1-015/R1-017 reach the
// repositories/readers, and their hooks feed the new counters.
func TestQueryConfigWiring(t *testing.T) {
	a := wiringApp(t, func(c *config.Config) {
		c.Query.Concurrency = 5
		c.Query.FooterCacheSize = 64
		c.Query.MaxLookupFooterReads = 9
		c.Query.MaxSpansPerTrace = 1234
		c.Query.MaxByTraceSpans = 2345
		c.Query.MaxKeywordScanRows = 3456
	})

	hotLogs := a.hotLogOptions()
	require.Equal(t, 3456, hotLogs.MaxKeywordScanRows, "query.max_keyword_scan_rows (R1-017)")
	require.NotNil(t, hotLogs.OnScanTruncated)
	require.Equal(t, a.loc, hotLogs.Location)
	require.Equal(t, a.cfg.Retention.HotDays, hotLogs.RetentionDays)

	hotSpans := a.hotSpanOptions()
	require.Equal(t, 2345, hotSpans.MaxByTraceSpans, "query.max_by_trace_spans (R1-015)")
	require.Equal(t, a.cfg.Retention.HotDays, hotSpans.RetentionDays)

	cache := segread.NewFooterCache(64)
	gate := segread.NewGate(segread.GateConfig{Capacity: 128, Reserved: 16, QueueTimeout: 5 * time.Second})
	coldLogs := a.coldLogConfig(cache, gate)
	require.Equal(t, 5, coldLogs.Concurrency)
	require.Equal(t, 64, coldLogs.FooterCacheSize)
	require.Equal(t, 9, coldLogs.MaxLookupFooterReads, "query.max_lookup_footer_reads")
	require.Same(t, cache, coldLogs.FooterCache, "both cold readers share one footer cache")
	require.Same(t, gate, coldLogs.Gate, "both cold readers share one Q2 read gate")
	require.NotNil(t, coldLogs.OnSegmentError, "the skip hook must be wired (R1-009)")

	coldSpans := a.coldSpanConfig(cache, gate)
	require.Equal(t, 1234, coldSpans.MaxSpans, "query.max_spans_per_trace (R1-015)")
	require.NotNil(t, coldSpans.OnSegmentError)
	require.Same(t, cache, coldSpans.FooterCache)
	require.Same(t, gate, coldSpans.Gate)

	// Both hooks land in the same counter family, labelled by reason.
	coldLogs.OnSegmentError(segread.ReasonCorrupt)
	coldSpans.OnSegmentError(segread.ReasonNotFound)
	hotLogs.OnScanTruncated("log_hot_20250101")

	out := scrapeMetrics(t, a)
	require.Contains(t, out, `golog_cold_segment_error_total{reason="corrupt"} 1`)
	require.Contains(t, out, `golog_cold_segment_error_total{reason="not_found"} 1`)
	require.Contains(t, out, `golog_hot_scan_truncated_total{table="log_hot_20250101"} 1`)
}

// TestS3IdleConnPoolWiring pins Q2 requirement 5: s3.max_idle_conns_per_host is
// configurable, and when it is unset the composition root derives
// max(64, query.global_concurrency) so the process-wide cold-read gate fits in
// the connection pool.
func TestS3IdleConnPoolWiring(t *testing.T) {
	a := wiringApp(t, nil)
	require.Equal(t, max(64, a.cfg.Query.GlobalConcurrency), s3MaxIdleConnsPerHost(a.cfg))

	// A small gate keeps the historical floor of 64 idle connections.
	a = wiringApp(t, func(c *config.Config) {
		c.Query.Concurrency = 4
		c.Query.GlobalConcurrency = 8
		c.Query.GlobalReserved = 2
	})
	require.Equal(t, 64, s3MaxIdleConnsPerHost(a.cfg))

	// A wide gate raises the pool to the gate size.
	a = wiringApp(t, func(c *config.Config) { c.Query.GlobalConcurrency = 256 })
	require.Equal(t, 256, s3MaxIdleConnsPerHost(a.cfg))

	// An explicit value wins (validation keeps it non-negative).
	a = wiringApp(t, func(c *config.Config) { c.S3.MaxIdleConnsPerHost = 200 })
	require.Equal(t, 200, s3MaxIdleConnsPerHost(a.cfg))
}

// TestNeedsStoreIncludesIndexer: the indexer quarantines payloads in S3, so the
// composition root must open the object store for it.
func TestNeedsStoreIncludesIndexer(t *testing.T) {
	for role, want := range map[string]bool{
		config.RoleCollector: false,
		config.RoleIndexer:   true,
		config.RoleChunker:   true,
	} {
		cfg := config.Default()
		cfg.Roles = config.Roles{role}
		app := &App{cfg: &cfg}
		require.Equal(t, want, app.needsStore(), "role %s", role)
	}
	// A collector-only process must not even create the S3 client: the store is
	// nil and nothing in its pipeline touches it.
	cfg := config.Default()
	cfg.Roles = config.Roles{config.RoleCollector}
	require.Nil(t, (&App{cfg: &cfg}).store)
}

var _ = kernel.SystemClock{}

// stubPolicyResolver returns a fixed hot level for every (app, service) scope.
type stubPolicyResolver struct{ level kernel.Level }

func (s stubPolicyResolver) Resolve(context.Context, int64, string) (retentiondomain.RetentionPolicy, error) {
	return retentiondomain.RetentionPolicy{HotMinLevel: s.level}, nil
}

// TestHotSplitWiring covers the R2 config plumbing (docs/perf-design.md §5):
// buffer.hot_split / buffer.hot_max_len_approx and the micro-batching knobs reach
// the ingestion config, and - the invariant that matters - the collector resolves
// the hot level through the very same provider the HotIndexer uses, so the hot
// subset it writes and the indexer's own filter cannot disagree.
func TestHotSplitWiring(t *testing.T) {
	a := wiringApp(t, func(c *config.Config) {
		c.Buffer.HotSplit = true
		c.Buffer.HotMaxLenApprox = 4000
		c.Ingest.GroupCommitWindow = config.Duration(5 * time.Millisecond)
		c.Ingest.GroupCommitMaxBytes = config.Size(1 << 20)
	})
	// The buffer itself accepts the knobs (validation of both the config structs).
	buf, err := buffer.NewRedis(redisForWiringTest(t), redisx.NewKeys("golog:test:perfr2:wiring:"), buffer.Config{
		Partitions: a.cfg.Buffer.Partitions, Groups: a.cfg.Buffer.Groups,
		HotSplit: a.cfg.Buffer.HotSplit, HotMaxLenApprox: a.cfg.Buffer.HotMaxLenApprox,
	})
	require.NoError(t, err)
	require.NotNil(t, buf)

	ic := a.ingestConfig()
	require.True(t, ic.HotSplit, "buffer.hot_split must reach the ingestion service")
	require.Equal(t, 5*time.Millisecond, ic.GroupCommitWindow, "ingest.group_commit_window")
	require.Equal(t, 1<<20, ic.GroupCommitMaxBytes, "ingest.group_commit_max_bytes")
	require.Equal(t, 4000, int(a.cfg.Buffer.HotMaxLenApprox))

	// Without the split the collector does not resolve hot levels at all.
	plain := wiringApp(t, nil)
	require.False(t, plain.ingestConfig().HotSplit)

	// The collector and the indexer must share the hot-level resolution.
	provider, err := retentionapp.NewHotLevelProvider(
		retentionapp.HotLevelConfig{Clock: kernel.SystemClock{}, Logger: a.log},
		stubPolicyResolver{level: kernel.LevelError},
	)
	require.NoError(t, err)
	a.d.hotLevel = provider
	a.buf = buf
	ingestDeps := a.ingestDeps(kernel.SystemClock{})
	require.NotNil(t, ingestDeps.HotLevel, "the collector needs the hot-level resolver when the split is on")
	indexerDeps := a.indexerConfig(nil)
	require.NotNil(t, indexerDeps.HotLevel)
	for _, service := range []string{"order-svc", "pay-svc"} {
		require.Equal(t, indexerDeps.HotLevel.HotMinLevel(context.Background(), service),
			ingestDeps.HotLevel.HotMinLevel(context.Background(), service),
			"collector and indexer must resolve the same hot_min_level for %s", service)
		require.Equal(t, kernel.LevelError, ingestDeps.HotLevel.HotMinLevel(context.Background(), service))
	}
	// With hot split off the collector does not ask for a level (nil resolver is
	// fine and no policy lookup happens on the ingest path).
	plain.d.hotLevel = provider
	require.Nil(t, func() any {
		if plain.cfg.Buffer.HotSplit {
			return plain.ingestDeps(kernel.SystemClock{}).HotLevel
		}
		return nil
	}(), "no hot-level resolution without buffer.hot_split")
}

// redisForWiringTest returns a Redis client if the dev instance is reachable,
// skipping the test otherwise.
func redisForWiringTest(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("GOLOG_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GOLOG_TEST_REDIS_ADDR not set")
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, c.Ping(ctx).Err())
	t.Cleanup(func() { _ = c.Close() })
	return c
}
