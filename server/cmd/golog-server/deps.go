package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"encoding/json"

	access "github.com/wyeye/goLogs/server/internal/access/application"
	accessmysql "github.com/wyeye/goLogs/server/internal/access/infrastructure/mysql"
	accesshttp "github.com/wyeye/goLogs/server/internal/access/interfaces/http"
	catalogapp "github.com/wyeye/goLogs/server/internal/catalog/application"
	catalogmysql "github.com/wyeye/goLogs/server/internal/catalog/infrastructure/mysql"
	"github.com/wyeye/goLogs/server/internal/ingestion"
	ingestiondomain "github.com/wyeye/goLogs/server/internal/ingestion/domain"
	ingestmetrics "github.com/wyeye/goLogs/server/internal/ingestion/infrastructure/metrics"
	"github.com/wyeye/goLogs/server/internal/logging/application/chunker"
	"github.com/wyeye/goLogs/server/internal/logging/application/cold"
	"github.com/wyeye/goLogs/server/internal/logging/application/compactor"
	"github.com/wyeye/goLogs/server/internal/logging/application/indexer"
	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/hotlog"
	logmysql "github.com/wyeye/goLogs/server/internal/logging/infrastructure/mysql"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/obs"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/internal/platform/sysinfo"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	appscope "github.com/wyeye/goLogs/server/internal/query/application/scope"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	mcpscope "github.com/wyeye/goLogs/server/internal/query/infrastructure/scope"
	queryhttp "github.com/wyeye/goLogs/server/internal/query/interfaces/http"
	querymcp "github.com/wyeye/goLogs/server/internal/query/interfaces/mcp"
	retentionapp "github.com/wyeye/goLogs/server/internal/retention/application"
	retentionmysql "github.com/wyeye/goLogs/server/internal/retention/infrastructure/mysql"
	retentionhttp "github.com/wyeye/goLogs/server/internal/retention/interfaces/http"
	storageusage "github.com/wyeye/goLogs/server/internal/storageusage/application"
	storageusageinfra "github.com/wyeye/goLogs/server/internal/storageusage/infrastructure"
	storageusagehttp "github.com/wyeye/goLogs/server/internal/storageusage/interfaces/http"
	tracingcold "github.com/wyeye/goLogs/server/internal/tracing/infrastructure/cold"
	"github.com/wyeye/goLogs/server/internal/tracing/infrastructure/hotspan"
	"github.com/wyeye/goLogs/server/migrations"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/web"
)

// deps holds the assembled components of the configured roles.
type deps struct {
	// Access (query serves the admin API, collector authenticates requests).
	accessStore   *accessmysql.Store
	accessSvc     *access.Service
	authenticator *access.Authenticator
	rules         *access.RuleSource

	// Catalog (collector registers services and usage, query reads them).
	serviceRepo *catalogmysql.ServiceRepository
	usageRepo   *catalogmysql.UsageRepository
	registry    *catalogapp.Registry
	usage       *catalogapp.UsageAggregator
	queries     *catalogapp.Queries

	// Retention (policies, janitor, day-table planner).
	policyRepo *retentionmysql.PolicyRepository
	policies   *retentionapp.Service
	hotLevel   *retentionapp.HotLevelProvider
	planner    *retentionapp.TablePlanner
	janitor    *retentionapp.Janitor

	// Logging/Tracing storage.
	manifest   *logmysql.ManifestRepository
	hotLogs    *hotlog.Repository
	hotSpans   *hotspan.Repository
	blockCache *segread.BlockCache
	coldLogs   *cold.Reader
	coldSpans  *tracingcold.Reader

	// Buffer maintenance.
	trimmer *buffer.Trimmer

	// Roles.
	ingest    *ingestion.Service
	chunker   *chunker.Chunker
	indexer   *indexer.Indexer
	compactor *compactor.Compactor

	// F2 (perf/f2-footer-tier): background footer prewarmer and the optional
	// on-disk footer L2 of the query role.
	footerPrewarm *cold.Prewarmer
	footerDisk    *segread.DiskCache

	// Query HTTP.
	logsAPI    *queryapp.LogsService
	tracesAPI  *queryapp.TraceService
	catalogAPI *queryapp.CatalogFacade
	tailAPI    *queryapp.TailService
	queryHTTP  *queryhttp.Handler

	// MCP (Agent-facing read-only endpoint, docs/mcp.md).
	scopeResolver *mcpscope.Adapter
	mcpHTTP       *querymcp.Handler
}

// newProcessLogger builds the process logger from the logging section.
func newProcessLogger(cfg *config.Config) (*slog.Logger, error) {
	return obs.SetupLogger(obs.LogConfig{
		Level: cfg.Logging.Level,
		JSON:  cfg.Logging.JSON,
	})
}

// migrationsStaticTables returns the static (non-daily) table names of a dialect.
func migrationsStaticTables(dialect string) ([]string, error) {
	return migrations.StaticTableNames(dialect)
}

// buildServices assembles the components of the configured roles from the opened
// middleware. It performs no I/O.
func (a *App) buildServices() error {
	cfg := a.cfg
	has := cfg.Roles.Has
	clock := kernel.SystemClock{}

	// ---- Access ---------------------------------------------------------
	accessStore, err := accessmysql.New(a.db)
	if err != nil {
		return fmt.Errorf("golog-server: access repository: %w", err)
	}
	a.d.accessStore = accessStore

	if has(config.RoleCollector) {
		authenticator, err := access.NewAuthenticator(access.AuthenticatorConfig{
			Repository: accessStore, Clock: clock, Logger: a.log,
		})
		if err != nil {
			return fmt.Errorf("golog-server: authenticator: %w", err)
		}
		rules, err := access.NewRuleSource(access.RuleSourceConfig{Repository: accessStore, Clock: clock})
		if err != nil {
			return fmt.Errorf("golog-server: sampling rule source: %w", err)
		}
		a.d.authenticator = authenticator
		a.d.rules = rules
	}

	invalidators := make([]access.Invalidator, 0, 2)
	if a.d.authenticator != nil {
		invalidators = append(invalidators, a.d.authenticator)
	}
	if a.d.rules != nil {
		invalidators = append(invalidators, a.d.rules)
	}
	accessSvc, err := access.NewService(access.ServiceConfig{
		Applications: accessStore,
		Rules:        accessStore,
		Clock:        clock,
		IDs:          a.generator(),
		Invalidators: invalidators,
		Logger:       a.log,
	})
	if err != nil {
		return fmt.Errorf("golog-server: access service: %w", err)
	}
	a.d.accessSvc = accessSvc

	// ---- Ingest metrics --------------------------------------------------
	// The catalog usage aggregator (built below) takes a method value of these
	// metrics as its OnRowsDropped hook, and the hook is called from the ingest
	// goroutine as soon as the aggregator runs. Build and store them before any
	// component that captures the hook, so the method value never binds a nil
	// receiver (CR-03).
	if has(config.RoleCollector) {
		ingestMetrics, err := ingestmetrics.NewPrometheusMetrics(a.reg.Registerer())
		if err != nil {
			return fmt.Errorf("golog-server: ingest metrics: %w", err)
		}
		a.ingestMetrics = ingestMetrics
	}

	// ---- Catalog --------------------------------------------------------
	if has(config.RoleCollector) || has(config.RoleQuery) {
		serviceRepo, err := catalogmysql.NewServiceRepository(a.db, a.generator(), clock)
		if err != nil {
			return fmt.Errorf("golog-server: catalog service repository: %w", err)
		}
		usageRepo, err := catalogmysql.NewUsageRepository(a.db, a.loc)
		if err != nil {
			return fmt.Errorf("golog-server: catalog usage repository: %w", err)
		}
		a.d.serviceRepo = serviceRepo
		a.d.usageRepo = usageRepo

		queries, err := catalogapp.NewQueries(serviceRepo, usageRepo, a.loc)
		if err != nil {
			return fmt.Errorf("golog-server: catalog queries: %w", err)
		}
		a.d.queries = queries
	}
	if has(config.RoleCollector) {
		registry, err := catalogapp.NewRegistry(catalogapp.RegistryConfig{
			Clock:             clock,
			Logger:            a.log,
			MaxServicesPerApp: cfg.Ingest.MaxServicesPerApp,
		}, a.d.serviceRepo)
		if err != nil {
			return fmt.Errorf("golog-server: catalog registry: %w", err)
		}
		usage, err := catalogapp.NewUsageAggregator(catalogapp.UsageAggregatorConfig{
			NodeID: cfg.Node.ID, Location: a.loc, Clock: clock, Logger: a.log,
			OnRowsDropped: a.ingestMetrics.AddCatalogUsageRowsDropped,
		}, a.d.usageRepo, registry)
		if err != nil {
			return fmt.Errorf("golog-server: usage aggregator: %w", err)
		}
		a.d.registry = registry
		a.d.usage = usage
	}

	// ---- Retention ------------------------------------------------------
	// The collector also needs the retention policies when hot split is enabled:
	// it resolves the same per-service hot_min_level the HotIndexer uses to build
	// the hot subset of every entry (docs/perf-design.md §5 R2).
	needsHotLevel := has(config.RoleIndexer) || (has(config.RoleCollector) && cfg.Buffer.HotSplit)
	var policies *retentionapp.Service
	if needsHotLevel || has(config.RoleRetention) || has(config.RoleQuery) {
		policyRepo, err := retentionmysql.NewPolicyRepository(a.db, a.generator(), clock)
		if err != nil {
			return fmt.Errorf("golog-server: retention policy repository: %w", err)
		}
		policies, err = retentionapp.NewService(retentionapp.ServiceConfig{Clock: clock, Logger: a.log}, policyRepo)
		if err != nil {
			return fmt.Errorf("golog-server: retention policy service: %w", err)
		}
		a.d.policyRepo = policyRepo
		a.d.policies = policies
	}

	if needsHotLevel {
		hotLevel, err := retentionapp.NewHotLevelProvider(retentionapp.HotLevelConfig{
			Clock: clock, Logger: a.log,
		}, policies)
		if err != nil {
			return fmt.Errorf("golog-server: hot level provider: %w", err)
		}
		a.d.hotLevel = hotLevel
	}

	if has(config.RoleRetention) || has(config.RoleQuery) {
		creator, err := a.dayTableCreator()
		if err != nil {
			return err
		}
		planner, err := retentionapp.NewTablePlanner(retentionapp.TablePlannerConfig{
			DB:            a.db,
			Creator:       creator,
			Dialect:       cfg.ResolveDatabase().Driver,
			Location:      a.loc,
			Policies:      policies,
			Clock:         clock,
			Logger:        a.log,
			LookaheadDays: cfg.Retention.DDLLookaheadDays,
			WatchInterval: cfg.Retention.DDLWatchInterval.D(),
			OnMissing: func(n int, tables []string) {
				a.metrics.SetHotMissingTables(n)
				if n > 0 {
					a.log.Warn("hot day tables are missing", "count", n, "tables", tables)
				}
			},
		})
		if err != nil {
			return fmt.Errorf("golog-server: table planner: %w", err)
		}
		a.d.planner = planner
	}

	// ---- Segment storage (manifest + S3) --------------------------------
	var manifest *logmysql.ManifestRepository
	if a.needsStore() || has(config.RoleChunker) {
		manifest = logmysql.NewManifestRepository(a.db, clock)
		a.d.manifest = manifest
	}
	if has(config.RoleRetention) {
		janitor, err := retentionapp.NewJanitor(retentionapp.JanitorConfig{
			Interval:    cfg.Retention.JanitorInterval.D(),
			GracePeriod: cfg.Retention.JanitorGracePeriod.D(),
			Clock:       clock,
			Logger:      a.log,
			Leases:      a.leases,
			Owner:       cfg.Node.ID,
		}, manifest, a.store, policies)
		if err != nil {
			return fmt.Errorf("golog-server: retention janitor: %w", err)
		}
		a.d.janitor = janitor
	}

	// ---- Hot day-table repositories -------------------------------------
	if has(config.RoleIndexer) || has(config.RoleQuery) {
		hotLogs, err := hotlog.New(a.db, hotlog.Options{
			Location:      a.loc,
			RetentionDays: cfg.Retention.HotDays,
			Clock:         clock,
			// R1-017: a keyword query reads at most this many rows per day table
			// (Keyset scan; GoldenDB has no portable execution-time limit).
			MaxKeywordScanRows: cfg.Query.MaxKeywordScanRows,
			OnScanTruncated:    a.metrics.ObserveHotScanTruncated,
		})
		if err != nil {
			return fmt.Errorf("golog-server: hot log repository: %w", err)
		}
		hotSpans, err := hotspan.New(a.db, hotspan.Options{
			Location:        a.loc,
			RetentionDays:   cfg.Retention.HotDays,
			Clock:           clock,
			MaxByTraceSpans: cfg.Query.MaxByTraceSpans,
		})
		if err != nil {
			return fmt.Errorf("golog-server: hot span repository: %w", err)
		}
		a.d.hotLogs = hotLogs
		a.d.hotSpans = hotSpans
	}

	// ---- Roles: collector ----------------------------------------------
	if has(config.RoleCollector) {
		svc, err := ingestion.NewService(a.ingestConfig(), a.ingestDeps(clock))
		if err != nil {
			return fmt.Errorf("golog-server: ingestion service: %w", err)
		}
		a.d.ingest = svc
	}

	// ---- Roles: chunker ------------------------------------------------
	if has(config.RoleChunker) {
		c, err := chunker.New(a.chunkerConfig(manifest))
		if err != nil {
			return fmt.Errorf("golog-server: chunker: %w", err)
		}
		a.d.chunker = c
	}

	// ---- Roles: indexer ------------------------------------------------
	if has(config.RoleIndexer) {
		// The dead-letter sink is always wired: an entry the indexer can never
		// index is made durable below indexer.dead_letter_prefix before it is
		// acknowledged (R1-016), and every quarantine is counted in
		// golog_deadletter_total{stage="indexer"}.
		deadLetter, err := indexer.NewObjectDeadLetter(a.store, cfg.Indexer.DeadLetterPrefix)
		if err != nil {
			return fmt.Errorf("golog-server: indexer dead-letter sink: %w", err)
		}
		ix, err := indexer.New(a.indexerConfig(deadLetter))
		if err != nil {
			return fmt.Errorf("golog-server: hot indexer: %w", err)
		}
		a.d.indexer = ix
	}

	// ---- Roles: compactor ----------------------------------------------
	if has(config.RoleCompactor) {
		c, err := compactor.New(compactor.Config{
			Manifest:          manifest,
			Store:             a.store,
			Leases:            a.leases,
			NodeID:            cfg.Node.ID,
			BucketLocation:    a.loc,
			MinSegments:       cfg.Compactor.MinSegments,
			MaxMergedRawBytes: cfg.Compactor.MaxMergedRawBytes.Bytes(),
			SettleAfter:       cfg.Compactor.SettleAfter.D(),
			OrphanAge:         cfg.Compactor.OrphanAge.D(),
			Interval:          cfg.Compactor.Interval.D(),
			BatchLimit:        cfg.Compactor.BatchLimit,
			BlockRawBytes:     int(cfg.Compactor.BlockRawBytes.Bytes()),
			TempDir:           cfg.Compactor.TempDir,
			Clock:             clock,
			Logger:            a.log,
			Metrics:           a.metrics.Compactor(),
			GCInterval:        cfg.Compactor.GCInterval.D(),
			LeaseTTL:          cfg.Compactor.LeaseTTL.D(),
			// C1 (perf/c1-compactor): merge pipeline knobs (docs/perf-design.md §4).
			Workers:             cfg.Compactor.Workers,
			ReadAhead:           cfg.Compactor.ReadAhead,
			ReadConcurrency:     cfg.Compactor.ReadConcurrency,
			WholeReadMaxBytes:   cfg.Compactor.WholeReadMaxBytes.Bytes(),
			MaxInflightRawBytes: cfg.Compactor.MaxInflightRawBytes.Bytes(),
			// C2 (perf/c2-streaming): tiered (open-hour) compaction.
			EarlyMerge:       cfg.Compactor.EarlyMerge,
			EarlyMinSegments: cfg.Compactor.EarlyMinSegments,
			EarlyAge:         cfg.Compactor.EarlyAge.D(),
			OnRun: func(stats compactor.Stats) {
				// golog_compaction_backlog: groups that were eligible but not merged.
				a.metrics.SetCompactionBacklog(stats.Groups - stats.Merged)
			},
		})
		if err != nil {
			return fmt.Errorf("golog-server: compactor: %w", err)
		}
		a.d.compactor = c
	}

	// ---- Roles: query --------------------------------------------------
	if has(config.RoleQuery) {
		if err := a.buildQuery(); err != nil {
			return err
		}
	}
	return nil
}

// chunkerConfig maps the chunker section of the configuration (and the shared
// wiring) to the Chunker's config. It is a pure function so the wiring — that
// every documented knob actually reaches the subsystem — is unit-testable
// (docs/architecture.md §9, docs/operations.md §2).
func (a *App) chunkerConfig(manifest logdomain.ChunkManifestRepository) chunker.Config {
	cfg := a.cfg
	return chunker.Config{
		Buffer:                a.buf,
		Store:                 a.store,
		Manifest:              manifest,
		Leases:                a.leases,
		NodeID:                cfg.Node.ID,
		BucketLocation:        a.loc,
		SegmentTargetRawBytes: int(cfg.Chunker.SegmentTargetRawBytes.Bytes()),
		SegmentMaxAge:         cfg.Chunker.SegmentMaxAge.D(),
		BlockRawBytes:         int(cfg.Chunker.BlockRawBytes.Bytes()),
		MaxOpenRawBytes:       cfg.Chunker.MaxOpenRawBytes.Bytes(),
		MaxOpenBuilders:       cfg.Chunker.MaxOpenBuilders,
		BuilderOverheadBytes:  cfg.Chunker.BuilderOverheadBytes.Bytes(),
		MaxPendingBuilders:    cfg.Chunker.MaxPendingBuilders,
		MaxPendingSpoolBytes:  cfg.Chunker.MaxPendingSpoolBytes.Bytes(),
		// The quarantine sink is explicit (not the chunker's internal default) so
		// the configured prefix is used and the sink is the shared platform/dlq
		// writer (R1-016).
		DeadLetter:       chunker.NewObjectDeadLetter(a.store, cfg.Chunker.DeadLetterPrefix),
		DeadLetterPrefix: cfg.Chunker.DeadLetterPrefix,
		ReadBatch:        cfg.Chunker.ReadBatch,
		ReadBlock:        cfg.Chunker.ReadBlock.D(),
		LeaseTTL:         cfg.Chunker.LeaseTTL.D(),
		TempDir:          cfg.Chunker.TempDir,
		UploadRetries:    cfg.Chunker.UploadRetries,
		UploadBackoff:    cfg.Chunker.UploadBackoff.D(),
		Clock:            kernel.SystemClock{},
		Logger:           a.log,
		Metrics:          a.metrics.Chunker(),
	}
}

// indexerConfig maps the indexer section to the HotIndexer's config. The
// dead-letter sink passed in is decorated so every successful quarantine is
// counted in golog_deadletter_total{stage="indexer"} (R1-016).
func (a *App) indexerConfig(deadLetter indexer.DeadLetterSink) indexer.Config {
	cfg := a.cfg
	skipAfter := cfg.Indexer.MissingTableSkipAfter.D()
	if !cfg.Indexer.MissingTableSkip {
		skipAfter = -1 // retry forever
	}
	return indexer.Config{
		MissingTableSkipAfter: skipAfter,
		OnSkipped:             a.recordHotGap,
		Buffer:                a.buf,
		Logs:                  a.d.hotLogs,
		Spans:                 a.d.hotSpans,
		Leases:                a.leases,
		NodeID:                cfg.Node.ID,
		HotLevel:              a.d.hotLevel.ForService(),
		LevelCacheTTL:         cfg.Indexer.LevelCacheTTL.D(),
		BatchRows:             cfg.Indexer.BatchRows,
		BatchWait:             cfg.Indexer.BatchWait.D(),
		ReadBatch:             cfg.Indexer.ReadBatch,
		ReadBlock:             cfg.Indexer.ReadBlock.D(),
		LeaseTTL:              cfg.Indexer.LeaseTTL.D(),
		InitialBackoff:        cfg.Indexer.InitialBackoff.D(),
		MaxBackoff:            cfg.Indexer.MaxBackoff.D(),
		OnMissingTable: func(table string) {
			a.log.Warn("hot day table missing, hot indexer will retry", "table", table)
		},
		DeadLetter: indexer.NewObservingDeadLetterSink(deadLetter, a.metrics.Indexer()),
		Clock:      kernel.SystemClock{},
		Logger:     a.log,
		Metrics:    a.metrics.Indexer(),
	}
}

// hotLogOptions maps the query/retention sections to the hot log repository
// options (R1-017: the keyword scan row budget and its truncation hook).
func (a *App) hotLogOptions() hotlog.Options {
	cfg := a.cfg
	return hotlog.Options{
		Location:      a.loc,
		RetentionDays: cfg.Retention.HotDays,
		Clock:         kernel.SystemClock{},
		// A keyword query reads at most this many rows per day table: GoldenDB has
		// no portable MAX_EXECUTION_TIME, so the scan is a keyset scan with a row
		// budget and the truncation is counted per table.
		MaxKeywordScanRows: cfg.Query.MaxKeywordScanRows,
		OnScanTruncated:    a.metrics.ObserveHotScanTruncated,
	}
}

// hotSpanOptions maps the query/retention sections to the hot span repository
// options (R1-015: the per-trace row cap).
func (a *App) hotSpanOptions() hotspan.Options {
	cfg := a.cfg
	return hotspan.Options{
		Location:        a.loc,
		RetentionDays:   cfg.Retention.HotDays,
		Clock:           kernel.SystemClock{},
		MaxByTraceSpans: cfg.Query.MaxByTraceSpans,
	}
}

// coldLogConfig maps the query section to the cold log reader's config, including
// the R1-009 skip hook (golog_cold_segment_error_total), the point-lookup footer
// budget and the shared Q2 process-wide read gate.
func (a *App) coldLogConfig(cache *segread.FooterCache, gate *segread.Gate) cold.Config {
	cfg := a.cfg
	metrics := a.metrics.ColdLogs()
	return cold.Config{
		Manifest:             a.d.manifest,
		Store:                a.store,
		Concurrency:          cfg.Query.Concurrency,
		Gate:                 gate,
		FooterCacheSize:      cfg.Query.FooterCacheSize,
		FooterCache:          cache,
		BlockCache:           a.d.blockCache,
		MaxLookupFooterReads: cfg.Query.MaxLookupFooterReads,
		// A segment that cannot be read is skipped and counted instead of failing
		// the whole query; the response carries segments_skipped.
		OnSegmentError: metrics.SegmentError,
		Clock:          kernel.SystemClock{},
		Logger:         a.log,
		Metrics:        metrics,

		// Q1 (perf/q1-pipeline): the ordered block-read pipeline, its coalescing
		// gap, the decode pool and the optional hedged GETs.
		InitialWindow:     cfg.Query.InitialWindow,
		DecodeConcurrency: cfg.Query.DecodeConcurrency,
		CoalesceGap:       cfg.Query.CoalesceGapBytes.Bytes(),
		HedgeAfter:        cfg.Query.HedgeAfter.D(),
		Pipeline:          a.metrics.ColdPipeline(),
	}
}

// coldSpanConfig maps the query section to the cold span reader's config: the
// per-trace span cap (R1-015), the same skip hook as the log reader and the same
// process-wide read gate (docs/perf-design.md §3 Q2).
func (a *App) coldSpanConfig(cache *segread.FooterCache, gate *segread.Gate) tracingcold.Config {
	cfg := a.cfg
	metrics := a.metrics.ColdSpans()
	return tracingcold.Config{
		Manifest:        a.d.manifest,
		Store:           a.store,
		Concurrency:     cfg.Query.Concurrency,
		Gate:            gate,
		FooterCacheSize: cfg.Query.FooterCacheSize,
		FooterCache:     cache,
		BlockCache:      a.d.blockCache,
		MaxSpans:        cfg.Query.MaxSpansPerTrace,
		OnSegmentError:  metrics.SegmentError,
		Clock:           kernel.SystemClock{},
		Logger:          a.log,
		Metrics:         metrics,

		// Q1 (perf/q1-pipeline): the same ordered block-read pipeline as the log
		// reader (docs/perf-design.md §3 Q1).
		InitialWindow:     cfg.Query.InitialWindow,
		DecodeConcurrency: cfg.Query.DecodeConcurrency,
		CoalesceGap:       cfg.Query.CoalesceGapBytes.Bytes(),
		HedgeAfter:        cfg.Query.HedgeAfter.D(),
		Pipeline:          a.metrics.ColdPipeline(),
	}
}

// buildQuery assembles the read side: cold readers, query services and the HTTP
// handler.
func (a *App) buildQuery() error {
	cfg := a.cfg
	clock := kernel.SystemClock{}
	loc := a.loc

	policy, err := querydomain.NewWindowPolicy(querydomain.WindowPolicyConfig{
		HotDays:             cfg.Retention.HotDays,
		ColdDays:            cfg.Retention.ColdDays,
		HotMinLevel:         mustLevel(cfg.Retention.HotMinLevel),
		HotKeywordWindow:    cfg.Query.Window.HotKeyword.D(),
		ColdWindow:          cfg.Query.Window.Cold.D(),
		ColdNoServiceWindow: cfg.Query.Window.ColdNoService.D(),
		TraceIDWindow:       cfg.Query.Window.TraceID.D(),
		TraceListWindow:     cfg.Query.Window.TraceList.D(),
		TraceDetailWindow:   cfg.Query.Window.TraceDetail.D(),
		StatsWindow:         cfg.Query.Window.Stats.D(),
		ContextWindow:       cfg.Query.Window.Context.D(),
	})
	if err != nil {
		return fmt.Errorf("golog-server: query window policy: %w", err)
	}

	footerCache, err := a.newFooterCache()
	if err != nil {
		return err
	}
	a.d.blockCache = segread.NewBlockCache(cfg.Query.BlockCacheBytes.Bytes())
	// Q2: ONE process-wide read gate shared by the log and the span cold reader
	// (docs/perf-design.md §3). query.global_concurrency=0 disables it (nil gate =
	// today's per-query-only behaviour).
	gate := segread.NewGate(segread.GateConfig{
		Capacity:     cfg.Query.GlobalConcurrency,
		Reserved:     cfg.Query.GlobalReserved,
		QueueTimeout: cfg.Query.QueueTimeout.D(),
		Observer:     a.metrics.QueryGate(),
	})
	coldLogs, err := cold.New(a.coldLogConfig(footerCache, gate))
	if err != nil {
		return fmt.Errorf("golog-server: cold log reader: %w", err)
	}
	coldSpans, err := tracingcold.New(a.coldSpanConfig(footerCache, gate))
	if err != nil {
		return fmt.Errorf("golog-server: cold span reader: %w", err)
	}
	a.d.coldLogs = coldLogs
	a.d.coldSpans = coldSpans

	// F2 (perf/f2-footer-tier): background prewarm of the summary tier, so a
	// restart or a fresh compaction output does not make the first query pay every
	// cold footer read. Disabled by footer_warm_window: 0.
	prewarm, err := a.newFooterPrewarmer(footerCache, gate)
	if err != nil {
		return err
	}
	a.d.footerPrewarm = prewarm

	tailSource, err := queryapp.NewRedisTail(redisx.NewTail(a.redis, a.keys))
	if err != nil {
		return fmt.Errorf("golog-server: live tail source: %w", err)
	}

	qcfg := queryapp.Config{
		Policy:             policy,
		MaxSpansPerTrace:   cfg.Query.MaxSpansPerTrace,
		HotLogs:            a.d.hotLogs,
		ColdLogs:           coldLogs,
		HotSpans:           a.d.hotSpans,
		ColdSpans:          coldSpans,
		CatalogQueries:     a.d.queries,
		CatalogTimezone:    loc,
		TailSource:         tailSource,
		CursorSecret:       []byte(cfg.Query.CursorSecret),
		Clock:              clock,
		Logger:             a.log,
		Budget:             kernel.ScanBudget{MaxBytes: cfg.Query.ScanBudgetBytes.Bytes(), MaxSegments: cfg.Query.ScanBudgetSegments},
		SealLag:            cfg.Query.SealLag.D(),
		CursorTTL:          cfg.Query.CursorTTL.D(),
		TailBuffer:         cfg.Query.TailBuffer,
		WatchTTL:           cfg.Query.WatchTTL.D(),
		WatchRenewInterval: cfg.Query.WatchRenewInterval.D(),
		HeartbeatInterval:  cfg.Query.HeartbeatInterval.D(),
	}
	logsAPI, err := queryapp.NewLogsService(qcfg)
	if err != nil {
		return fmt.Errorf("golog-server: query logs service: %w", err)
	}
	tracesAPI, err := queryapp.NewTraceService(qcfg)
	if err != nil {
		return fmt.Errorf("golog-server: query traces service: %w", err)
	}
	catalogAPI, err := queryapp.NewCatalogFacade(qcfg)
	if err != nil {
		return fmt.Errorf("golog-server: query catalog facade: %w", err)
	}
	tailAPI, err := queryapp.NewTailService(qcfg)
	if err != nil {
		return fmt.Errorf("golog-server: query tail service: %w", err)
	}
	a.d.logsAPI = logsAPI
	a.d.tracesAPI = tracesAPI
	a.d.catalogAPI = catalogAPI
	a.d.tailAPI = tailAPI

	// The page API and the MCP endpoint share the same use-case instances. When
	// MCP is enabled the instances are decorated with the token service scope:
	// a request without a principal (the Web UI) passes straight through, so the
	// page semantics are unchanged (docs/mcp.md §4).
	var (
		pageLogs    queryhttp.LogsAPI    = logsAPI
		pageTraces  queryhttp.TracesAPI  = tracesAPI
		pageCatalog queryhttp.CatalogAPI = catalogAPI
	)
	if cfg.Query.MCP.Enabled {
		resolver, err := mcpscope.New(mcpscope.Config{
			Applications: a.d.accessStore,
			Services:     a.d.serviceRepo,
			Clock:        clock,
			Logger:       a.log,
		})
		if err != nil {
			return fmt.Errorf("golog-server: mcp scope: %w", err)
		}
		a.d.scopeResolver = resolver
		// Cross-application duplicate service names are reported at startup and
		// fail closed during resolution (the token request is rejected).
		if err := resolver.WarnAmbiguous(a.ctx); err != nil {
			a.log.Warn("mcp scope: cannot scan services for ambiguous names", "error", err)
		}
		pageLogs = appscope.NewLogs(logsAPI, resolver, a.log)
		pageTraces = appscope.NewTraces(tracesAPI, resolver, a.log)
		pageCatalog = appscope.NewCatalog(catalogAPI, resolver, a.log)

		mcpHTTP, err := querymcp.New(querymcp.Config{
			Tokens:          mcpTokens(cfg.Query.MCP.Tokens),
			AuthDisabled:    cfg.HTTP.AuthDisabled,
			AllowedOrigins:  cfg.Query.MCP.AllowedOrigins,
			DefaultLimit:    cfg.Query.MCP.DefaultLimit,
			MaxLimit:        cfg.Query.MaxLimit,
			MaxResultBytes:  cfg.Query.MCP.MaxResultBytes,
			RateLimitPerMin: cfg.Query.MCP.RateLimitPerMin,
			QueryTimeout:    cfg.Query.Timeout.D(),
			Version:         a.opts.Version,
			Logger:          a.log,
			Clock:           clock,
		}, querymcp.Deps{
			Logs:    pageLogs,
			Traces:  pageTraces,
			Catalog: pageCatalog,
			Apps:    appServices{repo: a.d.serviceRepo},
		})
		if err != nil {
			return fmt.Errorf("golog-server: mcp handler: %w", err)
		}
		a.d.mcpHTTP = mcpHTTP
	}

	ops, err := queryhttp.NewManifestOps(a.d.manifest)
	if err != nil {
		return fmt.Errorf("golog-server: query ops adapter: %w", err)
	}
	handler, err := queryhttp.New(queryhttp.Config{
		QueryTimeout:       cfg.Query.Timeout.D(),
		MaxLimit:           cfg.Query.MaxLimit,
		StreamWriteTimeout: cfg.Query.StreamWriteTimeout.D(),
		MaxStreams:         cfg.Query.MaxStreams,
		Policy:             policy,
		Logger:             a.log,
		Clock:              clock,
	}, queryhttp.Deps{
		Logs:    pageLogs,
		Traces:  pageTraces,
		Catalog: pageCatalog,
		Tail:    tailAPI,
		Ops:     ops,
		Apps:    appServices{repo: a.d.serviceRepo},
	})
	if err != nil {
		return fmt.Errorf("golog-server: query http handler: %w", err)
	}
	a.d.queryHTTP = handler
	return nil
}

// mcpTokens converts the validated query.mcp.tokens entries to the MCP handler
// configuration.
func mcpTokens(in []config.MCPToken) []querymcp.Token {
	out := make([]querymcp.Token, len(in))
	for i, tok := range in {
		out[i] = querymcp.Token{
			Name:     tok.Name,
			Token:    tok.Token,
			Apps:     append([]string(nil), tok.Apps...),
			Services: append([]string(nil), tok.Services...),
		}
	}
	return out
}

// newFooterCache builds the layered footer cache of the query role
// (docs/perf-design.md §2 F2): the summary tier (query.footer_cache_bytes) and the
// index tier (query.footer_index_cache_bytes) are separate scan-resistant SLRUs,
// optionally backed by the on-disk L2 (query.footer_disk_cache_dir, off by
// default). The F1 load metrics and the F2 tier counters/gauges are wired here.
func (a *App) newFooterCache() (*segread.FooterCache, error) {
	cfg := a.cfg
	var diskCache *segread.DiskCache
	if dir := cfg.Query.FooterDiskCacheDir; dir != "" {
		dc, derr := segread.OpenDiskCache(segread.DiskCacheConfig{
			Dir:      dir,
			MaxBytes: cfg.Query.FooterDiskCacheBytes.Bytes(),
			Observer: a.metrics.FooterDisk(),
			Logger:   a.log,
		})
		if derr != nil {
			// A broken disk L2 must not stop the server: it is only an optimisation.
			a.log.Warn("footer disk cache disabled", "dir", dir, "error", derr)
		} else {
			diskCache = dc
			a.d.footerDisk = dc
		}
	}
	cache := segread.NewFooterCacheConfig(segread.FooterCacheConfig{
		Capacity:     cfg.Query.FooterCacheSize,
		SummaryBytes: cfg.Query.FooterCacheBytes.Bytes(),
		IndexBytes:   cfg.Query.FooterIndexCacheBytes.Bytes(),
		Disk:         diskCache,
	})
	// F1 (perf/footer): footer load metrics (golog_footer_*), shared by both cold
	// readers.
	cache.SetObserver(a.metrics.Footers())
	// F2 (perf/f2-footer-tier): tier-qualified counters plus the size gauges.
	cache.SetTierObserver(a.metrics.FooterTiers())
	if err := a.reg.Register(obs.NewFooterCacheGauges(func(tier string) (int64, int) {
		st := cache.TierStats(tier)
		return st.Bytes, st.Entries
	})); err != nil {
		return nil, fmt.Errorf("golog-server: footer cache gauges: %w", err)
	}
	return cache, nil
}

// newFooterPrewarmer builds the background footer prewarmer of the query role, or
// nil when query.footer_warm_window is 0 (docs/perf-design.md §2 F2).
func (a *App) newFooterPrewarmer(cache *segread.FooterCache, gate *segread.Gate) (*cold.Prewarmer, error) {
	cfg := a.cfg
	w := cfg.Query.FooterWarmWindow.D()
	if w <= 0 {
		return nil, nil
	}
	pre, err := cold.NewPrewarmer(cold.PrewarmConfig{
		Manifest:    a.d.manifest,
		Since:       a.d.manifest,
		Store:       a.store,
		Cache:       cache,
		Gate:        gate,
		Window:      w,
		Interval:    cfg.Query.FooterWarmInterval.D(),
		Concurrency: cfg.Query.FooterWarmConcurrency,
		Clock:       kernel.SystemClock{},
		Logger:      a.log,
		Observer:    a.metrics.FooterPrewarm(),
	})
	if err != nil {
		return nil, fmt.Errorf("golog-server: footer prewarmer: %w", err)
	}
	return pre, nil
}

// ingestDeps assembles the Collector's dependencies. It is a method rather than
// an inline literal so the wiring tests can assert that the hot-level resolver is
// exactly the one the HotIndexer uses (docs/perf-design.md §5 R2: the collector's
// hot subset and the indexer's own level filter MUST agree).
func (a *App) ingestDeps(clock kernel.Clock) ingestion.Deps {
	deps := ingestion.Deps{
		Auth:     a.d.authenticator,
		Rules:    a.d.rules,
		Observer: a.d.registry,
		Usage:    a.d.usage,
		Buffer:   a.buf,
		Redis:    a.redis,
		Keys:     a.keys,
		IDs:      a.generator(),
		Clock:    clock,
		Logger:   a.log,
		Metrics:  a.ingestMetrics,
	}
	if a.d.hotLevel != nil {
		deps.HotLevel = a.d.hotLevel.ForService()
	}
	return deps
}

// ingestConfig maps the ingest section to the ingestion subsystem config.
func (a *App) ingestConfig() ingestion.Config {
	cfg := a.cfg
	l := cfg.Ingest.Limits
	return ingestion.Config{
		Limits: ingestiondomain.Limits{
			MaxCompressedBytes:    l.MaxCompressedBytes,
			MaxDecompressedBytes:  l.MaxDecompressedBytes,
			MaxRecordsPerBatch:    l.MaxRecordsPerBatch,
			MaxMsgBytes:           l.MaxMsgBytes,
			MaxStackBytes:         l.MaxStackBytes,
			MaxFields:             l.MaxFields,
			MaxFieldsBytes:        l.MaxFieldsBytes,
			MaxFieldNameBytes:     l.MaxFieldNameBytes,
			MaxLoggerBytes:        l.MaxLoggerBytes,
			MaxThreadBytes:        l.MaxThreadBytes,
			MaxCallerBytes:        l.MaxCallerBytes,
			MaxNameBytes:          l.MaxNameBytes,
			MaxStatusMessageBytes: l.MaxStatusMessageBytes,
			MaxServiceNameBytes:   l.MaxServiceNameBytes,
			MaxInstanceNameBytes:  l.MaxInstanceNameBytes,
			MaxResourceFieldBytes: l.MaxResourceFieldBytes,
			FutureSkewUS:          l.TsFutureSkew.D().Microseconds(),
			PastSkewUS:            l.TsPastSkew.D().Microseconds(),
		},
		NodeID:                  a.nodeID,
		Partitions:              cfg.Buffer.Partitions,
		MaxPartitionLen:         cfg.Ingest.MaxPartitionLen,
		SpreadServices:          cfg.Ingest.SpreadServices,
		EntryTargetBytes:        int(cfg.Ingest.EntryTargetBytes.Bytes()),
		BucketLocation:          cfg.BucketTZ,
		TailEnabled:             cfg.Ingest.TailEnabled,
		RateLimitEnabled:        cfg.Ingest.RateLimitEnabled,
		QuotaEnabled:            cfg.Ingest.QuotaEnabled,
		BackpressureEnabled:     cfg.Ingest.BackpressureEnabled,
		BackpressureMemoryRatio: cfg.Ingest.BackpressureMemoryRatio,
		StatsTTL:                cfg.Ingest.StatsTTL.D(),
		MaxServicesPerApp:       cfg.Ingest.MaxServicesPerApp,
		MaxInflightBytes:        cfg.Ingest.MaxInflightBytes.Bytes(),
		// R2: hot-stream split + micro-batching (docs/perf-design.md §5 R2).
		HotSplit:            cfg.Buffer.HotSplit,
		GroupCommitWindow:   cfg.Ingest.GroupCommitWindow.D(),
		GroupCommitMaxBytes: int(cfg.Ingest.GroupCommitMaxBytes.Bytes()),
	}
}

// mustLevel parses a level that config.Validate already accepted.
func mustLevel(raw string) kernel.Level {
	level, ok := kernel.ParseLevel(raw)
	if !ok {
		return kernel.LevelWarn
	}
	return level
}

// registerReadinessChecks wires /readyz: MySQL, Redis, the object store and the
// buffer are critical; the upcoming day tables are a warning (docs/storage.md
// §4.2).
func (a *App) registerReadinessChecks() error {
	if err := a.ready.Add(obs.Check{
		Name: "mysql", Critical: true,
		Fn: func(ctx context.Context) error { return a.db.PingContext(ctx) },
	}); err != nil {
		return err
	}
	if err := a.ready.Add(obs.Check{
		Name: "redis", Critical: true,
		Fn: func(ctx context.Context) error { return a.redis.Ping(ctx).Err() },
	}); err != nil {
		return err
	}
	if a.store != nil {
		if err := a.ready.Add(storeProbeCheck(a.store)); err != nil {
			return err
		}
	}
	if a.buf != nil {
		if err := a.ready.Add(obs.Check{
			Name: "buffer", Critical: true,
			Fn: func(ctx context.Context) error {
				_, err := a.buf.Stats(ctx)
				return err
			},
		}); err != nil {
			return err
		}
	}
	if a.d.planner != nil {
		a.ready.Add(obs.Check{
			Name: "day_tables", Critical: false,
			Fn: func(ctx context.Context) error {
				missing, err := a.d.planner.CheckOnce(ctx)
				if err != nil {
					return err
				}
				if len(missing) > 0 {
					return fmt.Errorf("%d hot day tables missing: %s", len(missing), strings.Join(missing, ","))
				}
				return nil
			},
		})
	}
	return nil
}

// startRoles starts the background loops of the configured roles under the
// supervisor. The HTTP server is started separately.
func (a *App) startRoles() {
	cfg := a.cfg
	if a.d.trimmer != nil {
		a.sup.Go("buffer-trimmer", a.d.trimmer.Run)
	}
	if a.d.usage != nil {
		a.sup.Go("usage-aggregator", a.d.usage.Run)
	}
	if a.d.authenticator != nil {
		// Persist app_key.last_used_us off the ingest hot path; the final flush
		// runs when the supervisor's context is cancelled by Shutdown.
		a.sup.Go("api-key-usage-flusher", a.d.authenticator.RunUsageFlusher)
	}
	if a.d.chunker != nil {
		a.sup.Go("chunker", a.d.chunker.Run)
	}
	if a.d.indexer != nil {
		a.sup.Go("indexer", a.d.indexer.Run)
	}
	if a.d.compactor != nil {
		a.sup.Go("compactor", a.d.compactor.Run)
	}
	if a.d.janitor != nil {
		a.sup.Go("retention-janitor", a.d.janitor.Run)
	}
	// F2 (perf/f2-footer-tier): the query role prewarms the footer summary tier and
	// trims the optional on-disk L2. Both are background and cancellable.
	if a.d.footerPrewarm != nil && cfg.Roles.Has(config.RoleQuery) {
		a.sup.Go("footer-prewarm", a.d.footerPrewarm.Run)
	}
	if a.d.footerDisk != nil {
		a.sup.Go("footer-disk-trim", a.d.footerDisk.Run)
	}
	if a.d.planner != nil && cfg.Roles.Has(config.RoleRetention) {
		a.sup.Go("day-table-watch", func(ctx context.Context) error {
			a.d.planner.Watch(ctx)
			return nil
		})
	}
}

// buildHTTP assembles the HTTP mux of the configured roles:
//
//   - /healthz, /readyz and /metrics are always open;
//   - the Collector endpoints authenticate with the API key themselves;
//   - the query and admin APIs are behind the console token;
//   - everything else is the embedded Web UI with SPA fallback.
func (a *App) buildHTTP() error {
	root := http.NewServeMux()
	// /healthz stays open so an orchestrator can always probe the process.
	// /metrics and the detailed /readyz leak tenant labels and dependency
	// errors, so they are protected when http.metrics_token is set (R1-021);
	// /readyz answers a bare ok/fail to anonymous callers. A validated
	// production configuration without http.metrics_token denies /metrics
	// entirely and serves only the bare readiness status; explicit dev mode
	// keeps the endpoints open for local work.
	metricsToken := strings.TrimSpace(a.cfg.HTTP.MetricsToken)
	production := a.cfg.Validated() && !a.productionDev()
	if production && metricsToken == "" {
		root.Handle("/readyz", a.ready.BareHandler())
		root.Handle("/metrics", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="golog-ops"`)
			writeJSON(w, http.StatusUnauthorized, map[string]any{
				"error": map[string]any{
					"code":    "UNAUTHORIZED",
					"message": "http.metrics_token must be configured in production",
				},
			})
		}))
	} else {
		root.Handle("/readyz", tokenOptional(metricsToken, a.ready.BareHandler(), a.ready.Handler()))
		root.Handle("/metrics", tokenRequired(metricsToken, a.reg.Handler()))
	}

	if a.d.ingest != nil {
		ingestMux := http.NewServeMux()
		a.d.ingest.Routes(ingestMux)
		// The nested mux keeps the full patterns; both mounts reach it.
		root.Handle("/api/v1/ingest/", ingestMux)
		root.Handle("/v1/", ingestMux)
	}

	if a.cfg.Roles.Has(config.RoleQuery) {
		consoleMux := http.NewServeMux()
		a.d.queryHTTP.Routes(consoleMux)
		accesshttp.Routes(consoleMux, a.d.accessSvc, accesshttp.WithLogger(a.log))
		sysinfo.New(sysinfo.Config{
			Version:       a.opts.Version,
			NodeID:        a.cfg.Node.ID,
			Roles:         a.cfg.Roles.Names(),
			BucketTZ:      a.cfg.BucketTZ,
			HotDays:       a.cfg.Retention.HotDays,
			ColdDays:      a.cfg.Retention.ColdDays,
			HotMinLevel:   a.cfg.Retention.HotMinLevel,
			SealLag:       a.cfg.Query.SealLag.D(),
			SegmentMaxAge: a.cfg.Chunker.SegmentMaxAge.D(),
			Clock:         kernel.SystemClock{},
		}).Routes(consoleMux)
		h, err := retentionhttp.New(retentionhttp.Config{
			Policies: a.d.policies,
			Planner:  a.d.planner,
			Location: a.loc,
			Clock:    kernel.SystemClock{},
			Logger:   a.log,
		})
		if err != nil {
			return fmt.Errorf("golog-server: retention http: %w", err)
		}
		h.Routes(consoleMux)
		if err := a.registerStorageUsage(consoleMux); err != nil {
			return err
		}
		if a.opts.Dev {
			a.registerDevRoutes(consoleMux)
		}

		if a.cfg.HTTP.AuthDisabled {
			a.log.Warn("console authentication is disabled (http.auth_disabled): development only")
		}
		guarded := httpx.Chain(notFoundJSON(consoleMux), consoleAccessMiddleware(consoleAccessConfig{
			adminTokens:      a.cfg.HTTP.ConsoleTokens,
			readonlyTokens:   a.cfg.HTTP.ReadonlyConsoleTokens,
			disabled:         a.cfg.HTTP.AuthDisabled,
			allowQueryToken:  "/api/v1/logs/stream",
			rateLimitPerMin:  a.cfg.HTTP.RateLimitPerMin,
			unauthorizedHint: "send Authorization: Bearer <console_token>",
		}))
		root.Handle("/api/", guarded)
	}

	// The MCP endpoint authenticates itself with query.mcp.tokens and must not sit
	// behind the console token middleware (docs/mcp.md §2).
	if a.cfg.Query.MCP.Enabled && a.d.mcpHTTP != nil {
		root.Handle(querymcp.Path, a.d.mcpHTTP)
		a.log.Info("mcp endpoint mounted", "path", querymcp.Path, "tokens", len(a.cfg.Query.MCP.Tokens))
	}

	// http.base_path mounts the whole surface (API, UI, operational endpoints,
	// MCP) under one prefix, e.g. https://host/gologs/ (docs/operations.md
	// §2.4). The wrapper strips the prefix before any route or middleware below
	// it runs, so nothing else needs to know about it.
	base := config.NormalizeBasePath(a.cfg.HTTP.BasePath)

	ui, err := web.NewHandler(web.Config{})
	if err != nil {
		return fmt.Errorf("golog-server: web ui: %w", err)
	}
	root.Handle("/", ui)

	// The console's asset URLs are absolute, so the embedded UI has to be built
	// for the prefix the server mounts it under. A mismatch is not fatal (the
	// API keeps working) but the console would load no assets, so say it loudly.
	if built, ok := ui.AssetBase(); ok && built != base {
		a.log.Warn("the embedded Web UI was built for a different URL prefix: rebuild it with GOLOG_WEB_BASE=<http.base_path>/ or the console will load no assets",
			"http_base_path", base, "ui_asset_base", built)
	}

	// RequestID is outermost so every log line and error response can be
	// correlated; RequestLog wraps Recover so a recovered panic is logged with
	// its final 500 status.
	a.handler = httpx.Chain(mountBasePath(base, root),
		httpx.RequestID(),
		httpx.RequestLog(a.log),
		httpx.Recover(a.log),
		httpx.SecurityHeaders(),
		nonSSEWriteTimeout(defaultResponseWriteTimeout),
	)
	a.log.Info("http routes assembled",
		"roles", a.cfg.Roles.String(), "ui_embedded", true, "base_path", base)
	return nil
}

// registerStorageUsage mounts GET /api/v1/storage/usage: database and object
// store footprint per application and service. The segment section needs the
// manifest, which only nodes that have an object store load; without it the
// endpoint still reports the database.
func (a *App) registerStorageUsage(mux *http.ServeMux) error {
	if a.d.serviceRepo == nil {
		return nil
	}
	database, err := storageusageinfra.NewDatabase(a.db)
	if err != nil {
		return fmt.Errorf("golog-server: storage usage database: %w", err)
	}
	cfg := storageusage.Config{
		Database: database,
		Catalog: storageusageinfra.Catalog{
			AppSource:     a.d.accessSvc,
			ServiceSource: a.d.serviceRepo,
		},
		StoreType: config.StorageTypeS3,
		Logger:    a.log,
	}
	if a.d.manifest != nil {
		cfg.Segments = a.d.manifest
	}
	if a.redis != nil {
		// The stream keys come from the naming scheme (no KEYS/SCAN); a node
		// without the buffer role still reports the instance memory.
		reader, err := storageusageinfra.NewRedis(a.redis, buffer.StreamRefs(a.keys, a.cfg.Buffer.Partitions))
		if err != nil {
			return fmt.Errorf("golog-server: storage usage redis: %w", err)
		}
		cfg.Redis = reader
	}
	if a.cfg.Storage.IsLocal() {
		cfg.StoreType = storageusage.StoreLocal
		cfg.Disk = storageusageinfra.DiskOf(a.cfg.Storage.Local.Dir)
	}
	svc, err := storageusage.New(cfg)
	if err != nil {
		return fmt.Errorf("golog-server: storage usage: %w", err)
	}
	h, err := storageusagehttp.New(svc, a.log)
	if err != nil {
		return fmt.Errorf("golog-server: storage usage http: %w", err)
	}
	h.Routes(mux)
	return nil
}

// registerDevRoutes adds the development/test-only operations endpoints.
func (a *App) registerDevRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/ops/flush", func(w http.ResponseWriter, r *http.Request) {
		if err := a.Flush(r.Context()); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"error": map[string]any{"code": "BACKEND_UNAVAILABLE", "message": err.Error()},
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "flushed", "time_us": time.Now().UnixMicro()})
	})
}

// writeJSON writes a JSON response (the dev routes only need this tiny helper).
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// notFoundJSON answers a request no pattern matched with the docs/api.md §1.1
// envelope instead of the plain-text ServeMux 404.
func notFoundJSON(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Handler() only reports the pattern; the path wildcards ({id}, {name})
		// are set by ServeHTTP, so the request must go through the mux itself.
		if _, pattern := mux.Handler(r); pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		writeJSON(w, http.StatusNotFound, map[string]any{
			"error": map[string]any{
				"code":    "NOT_FOUND",
				"message": "no such API endpoint",
			},
		})
	})
}

// storeProbeCheck is the object store readiness probe: a HEAD of a fixed
// sentinel key instead of a LIST. A LIST is the most expensive store call and
// gets slower with every stored object, while a HEAD/NoSuchKey answer proves
// reachability just as well (R1-023). The check is named "store" because the
// backend is selected by storage.type (s3 or local).
func storeProbeCheck(store objstore.Store) obs.Check {
	const probeKey = "golog-readiness-probe/head"
	return obs.Check{
		Name: "store", Critical: true,
		Fn: func(ctx context.Context) error {
			_, err := store.Head(ctx, probeKey)
			if err == nil || errors.Is(err, objstore.ErrNotFound) {
				return nil // reachable; the probe object is expected to be missing
			}
			return err
		},
	}
}

// productionDev reports whether explicit development mode is active for this
// process (flag/config or the legacy --auto-migrate option).
func (a *App) productionDev() bool { return a.opts.Dev || a.cfg.Dev }

// defaultResponseWriteTimeout bounds writing one non-SSE response. Live Tail
// SSE streams are exempt because they stay open and enforce per-write deadlines
// internally.
const defaultResponseWriteTimeout = 30 * time.Second

// nonSSEWriteTimeout installs a write deadline on the underlying connection for
// ordinary (non-SSE) requests, so a slow/stalled client cannot hold a handler
// goroutine forever. Unsupported ResponseWriters (httptest) are ignored.
func nonSSEWriteTimeout(timeout time.Duration) func(http.Handler) http.Handler {
	if timeout <= 0 {
		timeout = defaultResponseWriteTimeout
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rc := http.NewResponseController(w)
			if isSSEPath(r.URL.Path) {
				// Clear any deadline inherited from a previous keep-alive request;
				// the SSE handler installs its own per-write deadlines.
				_ = rc.SetWriteDeadline(time.Time{})
			} else {
				_ = rc.SetWriteDeadline(time.Now().Add(timeout))
			}
			next.ServeHTTP(w, r)
		})
	}
}

// isSSEPath reports whether path is the Live Tail stream endpoint (possibly
// behind a base path; the check runs before the prefix is stripped).
func isSSEPath(path string) bool {
	return path == "/api/v1/logs/stream" || strings.HasSuffix(path, "/api/v1/logs/stream")
}

// consoleAccessConfig configures console/query/admin authentication and role
// separation.
type consoleAccessConfig struct {
	adminTokens      []string
	readonlyTokens   []string
	disabled         bool
	allowQueryToken  string
	rateLimitPerMin  int
	unauthorizedHint string
}

// consoleTokenWindow is one token's fixed-window rate-limit bucket.
type consoleTokenWindow struct {
	start time.Time
	count int
}

// consoleTokenLimiter is a per-token fixed-window limiter (one minute).
type consoleTokenLimiter struct {
	limit   int
	mu      sync.Mutex
	windows map[[sha256.Size]byte]consoleTokenWindow
}

func newConsoleTokenLimiter(limit int) *consoleTokenLimiter {
	return &consoleTokenLimiter{limit: limit, windows: make(map[[sha256.Size]byte]consoleTokenWindow)}
}

func (l *consoleTokenLimiter) allow(key [sha256.Size]byte, now time.Time) (int, bool) {
	if l == nil || l.limit <= 0 {
		return 0, true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	w, ok := l.windows[key]
	if !ok || !now.Before(w.start.Add(time.Minute)) {
		l.windows[key] = consoleTokenWindow{start: now, count: 1}
		return 0, true
	}
	if w.count >= l.limit {
		secs := int(w.start.Add(time.Minute).Sub(now).Seconds())
		if secs < 1 {
			secs = 1
		}
		return secs, false
	}
	w.count++
	l.windows[key] = w
	return 0, true
}

// consoleAccessMiddleware authenticates console tokens, distinguishes
// full-access admin tokens from readonly tokens, enforces admin-only write
// routes and applies a per-token rate limit across every console/query/admin
// endpoint. The legacy console_tokens list remains full-access (backward
// compatible).
func consoleAccessMiddleware(cfg consoleAccessConfig) func(http.Handler) http.Handler {
	adminHashes := hashTokens(cfg.adminTokens)
	readonlyHashes := hashTokens(cfg.readonlyTokens)
	limiter := newConsoleTokenLimiter(cfg.rateLimitPerMin)
	return func(next http.Handler) http.Handler {
		if next == nil {
			next = http.NotFoundHandler()
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var key [sha256.Size]byte
			admin := false
			if cfg.disabled {
				admin = true
				key = sha256.Sum256([]byte("auth-disabled"))
			} else {
				token, ok := consoleRequestToken(r, cfg.allowQueryToken)
				if !ok {
					w.Header().Set("WWW-Authenticate", `Bearer realm="golog-console"`)
					httpx.JSONError(w, http.StatusUnauthorized, httpx.CodeUnauthorized,
						"console token is missing", map[string]any{"hint": cfg.unauthorizedHint})
					return
				}
				key = sha256.Sum256([]byte(token))
				admin = matchAnyHash(key, adminHashes)
				readonly := matchAnyHash(key, readonlyHashes)
				if !admin && !readonly {
					w.Header().Set("WWW-Authenticate", `Bearer realm="golog-console"`)
					httpx.JSONError(w, http.StatusUnauthorized, httpx.CodeUnauthorized,
						"console token is invalid", map[string]any{"hint": cfg.unauthorizedHint})
					return
				}
				if !admin && isAdminWriteRequest(r) {
					httpx.JSONError(w, http.StatusForbidden, httpx.CodeForbidden,
						"this console token is read-only; a full-access console token is required for management writes",
						map[string]any{"method": r.Method, "path": r.URL.Path})
					return
				}
			}
			if retry, ok := limiter.allow(key, time.Now()); !ok {
				w.Header().Set("Retry-After", strconv.Itoa(retry))
				httpx.JSONError(w, http.StatusTooManyRequests, httpx.CodeRateLimited,
					"the console token reached http.rate_limit_per_min; retry shortly",
					map[string]any{"retry_after_seconds": retry, "limit_per_min": cfg.rateLimitPerMin})
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// hashTokens returns the SHA-256 digests of the non-empty configured tokens.
func hashTokens(tokens []string) [][sha256.Size]byte {
	out := make([][sha256.Size]byte, 0, len(tokens))
	for _, raw := range tokens {
		if token := strings.TrimSpace(raw); token != "" {
			out = append(out, sha256.Sum256([]byte(token)))
		}
	}
	return out
}

// matchAnyHash compares sum against every digest without an early exit.
func matchAnyHash(sum [sha256.Size]byte, hashes [][sha256.Size]byte) bool {
	matched := 0
	for _, want := range hashes {
		matched |= subtle.ConstantTimeCompare(sum[:], want[:])
	}
	return matched == 1
}

// consoleRequestToken extracts the console credential from the Authorization
// header, falling back to ?token= for GET requests on the allow-listed SSE path.
func consoleRequestToken(r *http.Request, queryPath string) (string, bool) {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	scheme, token, ok := strings.Cut(auth, " ")
	if ok && strings.EqualFold(scheme, "Bearer") {
		if token = strings.TrimSpace(token); token != "" {
			return token, true
		}
	}
	if r.Method != http.MethodGet || queryPath == "" || !strings.HasPrefix(r.URL.Path, queryPath) {
		return "", false
	}
	token = strings.TrimSpace(r.URL.Query().Get(httpx.QueryTokenParam))
	if token == "" {
		return "", false
	}
	return token, true
}

// isAdminWriteRequest reports whether r requires a full-access console token:
// application writes, retention-policy replacement and every /api/v1/ops/*
// endpoint.
func isAdminWriteRequest(r *http.Request) bool {
	p := r.URL.Path
	if p == "/api/v1/ops" || strings.HasPrefix(p, "/api/v1/ops/") {
		return true
	}
	if p == "/api/v1/retention-policies" {
		return r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions
	}
	if p == "/api/v1/apps" || strings.HasPrefix(p, "/api/v1/apps/") {
		switch r.Method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
			return false
		default:
			return true
		}
	}
	return false
}

// tokenOptional serves open for callers without the token and guarded for
// callers that present it. An empty token serves guarded (i.e. the full detail)
// to everybody: protection is off.
func tokenOptional(token string, open, guarded http.Handler) http.Handler {
	token = strings.TrimSpace(token)
	if token == "" {
		return guarded
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hasBearer(r, token) {
			guarded.ServeHTTP(w, r)
			return
		}
		open.ServeHTTP(w, r)
	})
}

// tokenRequired answers 401 unless the request carries the configured token. An
// empty token keeps the endpoint open (development).
func tokenRequired(token string, h http.Handler) http.Handler {
	token = strings.TrimSpace(token)
	if token == "" {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hasBearer(r, token) {
			h.ServeHTTP(w, r)
			return
		}
		w.Header().Set("WWW-Authenticate", `Bearer realm="golog-ops"`)
		writeJSON(w, http.StatusUnauthorized, map[string]any{
			"error": map[string]any{
				"code":    "UNAUTHORIZED",
				"message": "the operations endpoint requires http.metrics_token",
			},
		})
	})
}

// hasBearer compares the Authorization bearer token of r with want in constant
// time. The comparison is over SHA-256 digests, so it does not branch on the
// token length first (a length pre-check leaks the expected token length).
func hasBearer(r *http.Request, want string) bool {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	scheme, token, ok := strings.Cut(auth, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	got := strings.TrimSpace(token)
	gotSum := sha256.Sum256([]byte(got))
	wantSum := sha256.Sum256([]byte(want))
	return subtle.ConstantTimeCompare(gotSum[:], wantSum[:]) == 1
}
