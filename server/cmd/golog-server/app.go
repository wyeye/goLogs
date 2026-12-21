package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	ingestmetrics "github.com/wyeye/goLogs/server/internal/ingestion/infrastructure/metrics"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/internal/platform/lease"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/obs"
	"github.com/wyeye/goLogs/server/internal/platform/redisx"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	retentionapp "github.com/wyeye/goLogs/server/internal/retention/application"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// nodeLeaseTTL is the TTL of the snowflake node-id lease. It is renewed every
// ttl/3 by lease.AllocateNodeID (docs/architecture.md §2.2).
const nodeLeaseTTL = 30 * time.Second

// defaultBackgroundShutdownTimeout is the independent budget Shutdown gives the
// supervised background roles after HTTP has drained. It must be larger than
// the internal shutdown flush budget of every role (the chunker may spend up to
// 30s flushing its open segments, the indexer up to 10s inserting its batch), so
// the HTTP shutdown deadline can never cut their final flush short.
const defaultBackgroundShutdownTimeout = 2 * time.Minute

// Options are the runtime switches of Start that are not part of the config
// file. They mirror the command line flags.
type Options struct {
	// AutoMigrate applies the static DDL and creates the upcoming hot day
	// tables when they are missing. Development/CI only (docs/storage.md §4.2).
	AutoMigrate bool
	// Version is the build version reported by GET /api/v1/system/info. main
	// passes its ldflags variable in; internal packages never read a global.
	Version string
	// Dev enables development-only behaviour: with AutoMigrate it exposes
	// POST /api/v1/ops/flush.
	Dev bool
	// LogOutput overrides the logger destination (tests capture it).
	LogOutput *slog.Logger
}

// App is a running golog-server instance. Start returns it once the HTTP
// listener is up; Wait blocks until shutdown; Shutdown performs the graceful
// shutdown (idempotent).
type App struct {
	cfg  *config.Config
	opts Options
	log  *slog.Logger
	loc  *time.Location

	reg           *obs.Registry
	metrics       *obs.Metrics
	ingestMetrics *ingestmetrics.Prometheus
	ready         *obs.Readiness

	db     *sqldb.DB
	redis  redis.UniversalClient
	keys   redisx.Keys
	store  objstore.Store
	buf    buffer.Buffer
	leases *lease.Manager

	// ids is the snowflake generator. It is an atomic pointer, not a plain
	// field: the node-id lease renewer starts inside AllocateNodeID and its
	// onLost callback reads the generator from its own goroutine while
	// claimNodeID is still installing it (M7).
	ids     atomic.Pointer[kernel.Snowflake]
	nodeID  uint16
	release func()
	// streamBase is the parent context of every HTTP request. Cancelling it
	// closes long-lived Live Tail (SSE) streams during shutdown (R1-013). It is
	// deliberately not cancelled by the process signal: Shutdown orders the HTTP
	// drain before it (HI-05).
	streamBase   context.Context
	streamCancel context.CancelFunc
	// streamGrace overrides streamGraceDefault (tests use a short value).
	streamGrace time.Duration
	// bgShutdownTimeout overrides defaultBackgroundShutdownTimeout (tests).
	bgShutdownTimeout time.Duration
	d                 deps
	sup               *supervisor
	// ctx is the app context of the background loops. Like streamBase it is not
	// cancelled by the process signal; Shutdown cancels it after the HTTP drain
	// so an in-flight request completes and background loops stop afterwards
	// (HI-05).
	ctx      context.Context
	cancel   context.CancelFunc
	handler  http.Handler
	srv      *http.Server
	tlsConf  *tls.Config
	ln       net.Listener
	stopSamp func()

	stopped  chan struct{}
	stopOnce sync.Once
	stopErr  error
	closers  []func()
}

// Start opens the middleware, claims the node id, assembles the configured roles
// and starts serving. The returned App is ready when Start returns nil.
func Start(ctx context.Context, cfg *config.Config, opts Options) (*App, error) {
	if ctx == nil {
		return nil, errors.New("golog-server: nil context")
	}
	if cfg == nil {
		return nil, errors.New("golog-server: nil config")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	logger := opts.LogOutput
	if logger == nil {
		var err error
		logger, err = newProcessLogger(cfg)
		if err != nil {
			return nil, err
		}
	}
	for _, w := range cfg.InsecureWarnings() {
		logger.Warn("insecure configuration", "detail", w)
	}
	loc, err := time.LoadLocation(cfg.BucketTZ)
	if err != nil {
		return nil, fmt.Errorf("golog-server: load bucket_tz %q: %w", cfg.BucketTZ, err)
	}

	// The long-lived contexts are detached from the signal context: SIGINT/SIGTERM
	// must not cancel in-flight requests or stop the background loops before
	// Shutdown has drained HTTP (HI-05).
	appCtx, cancel, streamBase, streamCancel := newAppContexts(ctx)
	app := &App{
		cfg:          cfg,
		opts:         opts,
		log:          logger,
		loc:          loc,
		reg:          obs.NewRegistry(),
		ready:        obs.NewReadiness(obs.ReadinessConfig{Logger: logger}),
		ctx:          appCtx,
		cancel:       cancel,
		keys:         redisx.NewKeys(cfg.Redis.Prefix),
		stopped:      make(chan struct{}),
		streamBase:   streamBase,
		streamCancel: streamCancel,
	}
	// The supervisor exists before any goroutine can report a failure into it:
	// the node-id lease renewer's onLost callback runs on its own goroutine and
	// reads a.sup (R1-022).
	app.sup = newSupervisor(appCtx, cancel, logger)

	// Load and validate the TLS key pair before touching any middleware or
	// reporting the process as started: a bad certificate must fail Start with a
	// clear error instead of logging "started" and exiting asynchronously.
	tlsConf, err := loadTLSConfig(cfg)
	if err != nil {
		app.abortStartup()
		return nil, err
	}
	app.tlsConf = tlsConf

	metrics, err := obs.NewMetrics(app.reg)
	if err != nil {
		app.abortStartup()
		return nil, err
	}
	app.metrics = metrics

	if err := app.openMiddleware(ctx); err != nil {
		app.abortStartup()
		return nil, err
	}
	if err := app.claimNodeID(ctx); err != nil {
		app.abortStartup()
		return nil, err
	}
	if err := app.buildServices(); err != nil {
		app.abortStartup()
		return nil, err
	}
	if err := app.registerReadinessChecks(); err != nil {
		app.abortStartup()
		return nil, err
	}
	if app.buf != nil {
		stop, serr := obs.StartBufferSampler(appCtx, app.reg, app.buf, obs.DefaultBufferSampleInterval, logger)
		if serr != nil {
			app.abortStartup()
			return nil, serr
		}
		app.stopSamp = stop
	}
	if err := app.buildHTTP(); err != nil {
		app.abortStartup()
		return nil, err
	}
	if err := app.listen(); err != nil {
		app.abortStartup()
		return nil, err
	}

	app.startRoles()
	app.startHTTPServer()

	// Shut the process down when the signal context ends (SIGINT/SIGTERM) or a
	// background task failed and cancelled the app context. The signal does not
	// cancel appCtx/streamBase, so Shutdown is what orders the drain: HTTP first,
	// then the long-lived streams, then the background loops (HI-05).
	go app.watchProcess(ctx)

	return app, nil
}

// newAppContexts derives the long-lived contexts of a process from its signal
// context. They are detached from its cancellation (context.WithoutCancel): a
// SIGINT/SIGTERM must not cancel every in-flight request and every background
// loop at the same instant, otherwise the HTTP drain window of Shutdown is dead
// code (HI-05). Values are still inherited (trace ids, logger fields), while the
// signal's cancellation and deadline are not.
func newAppContexts(signalCtx context.Context) (appCtx context.Context, cancel context.CancelFunc, streamBase context.Context, streamCancel context.CancelFunc) {
	appCtx, cancel = context.WithCancel(context.WithoutCancel(signalCtx))
	streamBase, streamCancel = context.WithCancel(appCtx)
	return appCtx, cancel, streamBase, streamCancel
}

// watchProcess runs the graceful shutdown when the process is asked to stop
// (signalCtx) or a supervised background task failed (which cancels a.ctx).
func (a *App) watchProcess(signalCtx context.Context) {
	if signalCtx == nil {
		signalCtx = context.Background()
	}
	if a.ctx != nil {
		select {
		case <-signalCtx.Done():
		case <-a.ctx.Done():
		}
	} else {
		<-signalCtx.Done()
	}
	timeout := 30 * time.Second
	if a.cfg != nil {
		if t := a.cfg.HTTP.ShutdownTimeout.D(); t > 0 {
			timeout = t
		}
	}
	shCtx, shCancel := context.WithTimeout(context.Background(), timeout)
	defer shCancel()
	_ = a.Shutdown(shCtx)
}

// Addr returns the actual listen address (useful with ":0" in tests).
func (a *App) Addr() string {
	if a == nil || a.ln == nil {
		return ""
	}
	return a.ln.Addr().String()
}

// NodeID returns the snowflake node id claimed by this process.
func (a *App) NodeID() uint16 { return a.nodeID }

// Logger returns the process logger.
func (a *App) Logger() *slog.Logger { return a.log }

// Readiness returns the readiness registry (tests and diagnostics).
func (a *App) Readiness() *obs.Readiness { return a.ready }

// Flush seals every open Chunker builder and commits it. It is the in-process
// counterpart of POST /api/v1/ops/flush (development/test hook).
func (a *App) Flush(ctx context.Context) error {
	if a == nil || a.d.chunker == nil {
		return errors.New("golog-server: no chunker role in this process")
	}
	return a.d.chunker.FlushAll(ctx)
}

// Wait blocks until the process shut down and returns the first fatal error, or
// nil after a clean shutdown.
func (a *App) Wait() error {
	if a == nil {
		return nil
	}
	<-a.stopped
	return a.stopErr
}

// Shutdown performs the graceful shutdown of docs/architecture.md §2 and is
// safe to call more than once. Order (docs/operations.md §1.3): stop accepting
// HTTP and let in-flight requests finish within http.shutdown_timeout, cancel
// the Live Tail (SSE) request base context after the stream grace, cancel the
// background loops (the Chunker flushes its open segments, the HotIndexer
// flushes its batch, the usage aggregator writes its final rows), wait for them,
// flush the Chunker once more, then release the node-id lease and close the
// middleware clients.
//
// The contexts that this cancels are detached from the process signal context
// (see newAppContexts): a SIGTERM alone stops nothing until this method runs, so
// a request that is already in flight still completes (HI-05).
func (a *App) Shutdown(ctx context.Context) error {
	if a == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	a.stopOnce.Do(func() {
		start := time.Now()
		var errs []error

		if a.srv != nil {
			if err := a.shutdownHTTP(ctx); err != nil {
				errs = append(errs, err)
			}
		}
		a.log.Info("collector stopped accepting requests")

		// Stop the background loops: this is where the Chunker's shutdown flush,
		// the HotIndexer's final batch and the usage aggregator's final flush
		// happen. They get an independent budget larger than their internal
		// flush timeouts; the HTTP shutdown context may already be exhausted and
		// must not cut the flush short (and resources must not be closed while a
		// background goroutine is still using DB/Redis/S3).
		if a.cancel != nil {
			a.cancel()
		}
		backgroundStopped := true
		if a.sup != nil {
			budget := a.bgShutdownTimeout
			if budget <= 0 {
				budget = defaultBackgroundShutdownTimeout
			}
			waitCtx, waitCancel := context.WithTimeout(context.Background(), budget)
			err := a.sup.Wait(waitCtx)
			waitCancel()
			if err != nil {
				errs = append(errs, err)
				backgroundStopped = false
				a.log.Error("background tasks did not stop in time; leaving middleware resources open to avoid racing them")
			}
		}

		// A second, explicit flush seals anything a failed upload left open. Use
		// the independent background budget as well: ctx may already be expired
		// after the HTTP drain.
		if backgroundStopped && a.d.chunker != nil {
			budget := a.bgShutdownTimeout
			if budget <= 0 {
				budget = defaultBackgroundShutdownTimeout
			}
			flushCtx, flushCancel := context.WithTimeout(context.Background(), budget)
			if err := a.d.chunker.FlushAll(flushCtx); err != nil {
				errs = append(errs, fmt.Errorf("flush chunker: %w", err))
			}
			flushCancel()
		}

		if backgroundStopped {
			if a.stopSamp != nil {
				a.stopSamp()
			}
			if a.release != nil {
				a.release()
				a.release = nil
			}
			a.closeResources()
		}

		a.stopErr = errors.Join(errs...)
		if fatal := a.supErr(); fatal != nil && a.stopErr == nil {
			a.stopErr = fatal
		}
		a.log.Info("golog-server shutdown complete",
			"err", errString(a.stopErr), "duration_ms", time.Since(start).Milliseconds())
		close(a.stopped)
	})
	return a.stopErr
}

// supErr returns the first fatal background error, if any.
func (a *App) supErr() error {
	if a.sup == nil {
		return nil
	}
	return a.sup.Err()
}

// openMiddleware opens MySQL, Redis and (only when a role needs segments) the
// object store, and verifies the relational tables.
func (a *App) openMiddleware(ctx context.Context) error {
	dbCfg := a.cfg.ResolveDatabase()
	db, err := sqldb.Open(ctx, sqldb.Config{
		DSN:             dbCfg.DSN,
		Dialect:         dbCfg.Driver,
		Schema:          dbCfg.Schema,
		MaxOpenConns:    dbCfg.MaxOpenConns,
		MaxIdleConns:    dbCfg.MaxIdleConns,
		ConnMaxLifetime: dbCfg.ConnMaxLifetime.D(),
		ConnMaxIdleTime: dbCfg.ConnMaxIdleTime.D(),
	})
	if err != nil {
		return fmt.Errorf("golog-server: open database: %w", err)
	}
	a.db = db
	a.closers = append(a.closers, func() { _ = db.Close() })

	if err := a.ensureTables(ctx); err != nil {
		return err
	}

	// Blocking XREADGROUP calls hold a pool connection for up to read_block, so
	// the pool must exceed the number of partition consumers; otherwise
	// ingestion, acks and /readyz starve behind the blocking reads.
	poolSize := a.cfg.Redis.PoolSize
	if min := a.minRedisPoolSize(); poolSize < min {
		a.log.Info("raising redis pool size for the blocking buffer consumers",
			"configured", poolSize, "effective", min)
		poolSize = min
	}
	rdb, err := redisx.New(redisx.Config{
		Addrs:        a.cfg.Redis.Addrs,
		Username:     a.cfg.Redis.Username,
		Password:     a.cfg.Redis.Password,
		DB:           a.cfg.Redis.DB,
		MasterName:   a.cfg.Redis.MasterName,
		UseTLS:       a.cfg.Redis.TLS,
		Prefix:       a.cfg.Redis.Prefix,
		PoolSize:     poolSize,
		DialTimeout:  a.cfg.Redis.DialTimeout.D(),
		ReadTimeout:  a.cfg.Redis.ReadTimeout.D(),
		WriteTimeout: a.cfg.Redis.WriteTimeout.D(),
	})
	if err != nil {
		return fmt.Errorf("golog-server: create redis client: %w", err)
	}
	a.redis = rdb
	a.closers = append(a.closers, func() { _ = rdb.Close() })
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = rdb.Ping(pingCtx).Err()
	cancel()
	if err != nil {
		return fmt.Errorf("golog-server: ping redis: %w", err)
	}

	a.leases = lease.NewManager(rdb, a.keys, kernel.SystemClock{})
	a.leases.SetLogger(a.log)

	if a.needsStore() {
		store, err := openStore(ctx, a.cfg)
		if err != nil {
			return fmt.Errorf("golog-server: %w", err)
		}
		a.store = store
		// Bucket creation is an S3-only development convenience; the local store
		// creates its directories when it is opened.
		if a.cfg.Storage.IsS3() && a.cfg.S3.CreateBucket {
			if err := objstore.EnsureBucket(ctx, s3Config(a.cfg)); err != nil {
				return fmt.Errorf("golog-server: ensure s3 bucket: %w", err)
			}
			a.log.Info("s3 bucket ensured", "bucket", a.cfg.S3.Bucket)
		}
	}

	if a.needsBuffer() {
		buf, err := buffer.NewRedis(rdb, a.keys, buffer.Config{
			Partitions:       a.cfg.Buffer.Partitions,
			Groups:           a.cfg.Buffer.Groups,
			ClaimMinIdle:     a.cfg.Buffer.ClaimMinIdle.D(),
			Compression:      a.cfg.Buffer.Compression,
			CompressMinBytes: a.cfg.Buffer.CompressMinBytes,
			ZstdLevel:        a.cfg.Buffer.ZstdLevel,
			Metrics:          a.metrics.BufferPayload(),
			// R2 hot-stream split (docs/perf-design.md §5): the indexer reads
			// "hot:{p}", the chunker keeps reading "buf:{p}".
			HotSplit:        a.cfg.Buffer.HotSplit,
			HotMaxLenApprox: a.cfg.Buffer.HotMaxLenApprox,
			Logger:          a.log,
		})
		if err != nil {
			return fmt.Errorf("golog-server: create durable buffer: %w", err)
		}
		a.buf = buf
		// The trimmer is what keeps the streams bounded: it removes entries every
		// consumer group acknowledged and enforces the emergency hard cap
		// (R1-001, R1-012). It is idempotent, so every process may run it.
		trimmer, terr := buffer.NewTrimmer(buf, buffer.TrimmerConfig{
			Groups:   a.cfg.Buffer.Groups,
			Interval: a.cfg.Buffer.TrimInterval.D(),
			HardCap:  a.cfg.Buffer.MaxLenApprox,
			Logger:   a.log,
			Metrics:  a.metrics.BufferTrimmer(),
		})
		if terr != nil {
			return fmt.Errorf("golog-server: create buffer trimmer: %w", terr)
		}
		a.d.trimmer = trimmer
	}
	return nil
}

// claimNodeID allocates the snowflake node id over a Redis lease. Losing the
// lease stops the process (docs/architecture.md §2.2).
func (a *App) claimNodeID(ctx context.Context) error {
	nodeID, release, err := a.leases.AllocateNodeID(ctx, a.cfg.Node.ID, nodeLeaseTTL, func() {
		// Revoke first: from this instant no record id is minted any more, so the
		// process cannot collide with the next owner of the node while it drains
		// (R1-005, docs/architecture.md §2.2).
		if ids := a.ids.Load(); ids != nil {
			ids.Revoke()
		}
		a.log.Error("snowflake node id lease lost: stopping the process")
		if a.sup != nil {
			a.sup.failFromOutside("node-id lease", errNodeLeaseLost)
		}
		a.cancel()
	})
	if err != nil {
		return fmt.Errorf("golog-server: allocate snowflake node id: %w", err)
	}
	a.nodeID = nodeID
	a.release = release
	ids, err := kernel.NewSnowflake(nodeID)
	if err != nil {
		release()
		return fmt.Errorf("golog-server: create snowflake generator: %w", err)
	}
	a.ids.Store(ids)
	a.log.Info("snowflake node id claimed", "node_id", nodeID, "owner", a.cfg.Node.ID)
	return nil
}

// generator returns the snowflake generator, or nil before claimNodeID
// installed it. It reads the atomic pointer, so it is safe to call from the
// lease renewer's callback.
func (a *App) generator() *kernel.Snowflake {
	if a == nil {
		return nil
	}
	return a.ids.Load()
}

// errNodeLeaseLost marks a lost node-id lease.
var errNodeLeaseLost = errors.New("snowflake node id lease lost")

// minRedisPoolSize is the connection pool the blocking buffer consumers need:
// one connection per (partition, group) consumer plus headroom for the
// collector, acks, leases and readiness probes.
func (a *App) minRedisPoolSize() int {
	const base = 32 // collector appends / query tail / leases need headroom too
	if !a.needsBuffer() {
		return 16
	}
	consumers := 0
	roles := a.cfg.Roles
	if roles.Has(config.RoleChunker) {
		consumers += a.cfg.Buffer.Partitions
	}
	if roles.Has(config.RoleIndexer) {
		consumers += a.cfg.Buffer.Partitions
	}
	if min := consumers + 16; min > base {
		return min
	}
	return base
}

// needsStore reports whether any configured role uses the object store. The
// indexer is included: it quarantines undecodable buffer entries as objects
// before acknowledging them (R1-016).
func (a *App) needsStore() bool {
	r := a.cfg.Roles
	return r.Has(config.RoleChunker) || r.Has(config.RoleIndexer) || r.Has(config.RoleCompactor) ||
		r.Has(config.RoleRetention) || r.Has(config.RoleQuery)
}

// needsBuffer reports whether any configured role consumes the DurableBuffer.
func (a *App) needsBuffer() bool {
	r := a.cfg.Roles
	return r.Has(config.RoleCollector) || r.Has(config.RoleChunker) || r.Has(config.RoleIndexer)
}

// dayTableCreator returns the creator of the hot day tables over the dedicated DDL
// account (database.ddl_dsn), or nil when none is configured (the DBA or
// "golog-ddl apply" creates them). It does not connect: the creator opens a
// short-lived DDL connection per call.
func (a *App) dayTableCreator() (retentionapp.DayTableCreator, error) {
	dbCfg := a.cfg.ResolveDatabase()
	if strings.TrimSpace(dbCfg.DDLDSN) == "" {
		return nil, nil
	}
	c, err := sqldb.NewDayTableCreator(sqldb.Config{
		DSN:     dbCfg.DDLDSN,
		Dialect: dbCfg.Driver,
		Schema:  dbCfg.Schema,
	})
	if err != nil {
		return nil, fmt.Errorf("golog-server: database.ddl_dsn: %w", err)
	}
	return c, nil
}

// checkDDLDSN validates database.ddl_dsn without connecting (nil when unset).
func checkDDLDSN(cfg *config.Config) error {
	dbCfg := cfg.ResolveDatabase()
	if strings.TrimSpace(dbCfg.DDLDSN) == "" {
		return nil
	}
	if _, err := sqldb.NewDayTableCreator(sqldb.Config{
		DSN: dbCfg.DDLDSN, Dialect: dbCfg.Driver, Schema: dbCfg.Schema,
	}); err != nil {
		return fmt.Errorf("database.ddl_dsn: %w", err)
	}
	return nil
}

// ensureTables verifies (or, in --auto-migrate mode, creates) the static tables
// and the upcoming hot day tables. In production the tables are pre-created by a
// DBA: a missing STATIC table is a fatal startup error with the exact golog-ddl
// command to hand over, a missing hot day table is only a warning
// (docs/storage.md §4.2).
func (a *App) ensureTables(ctx context.Context) error {
	dialect := a.cfg.ResolveDatabase().Driver
	static, err := migrationsStaticTables(dialect)
	if err != nil {
		return fmt.Errorf("golog-server: static table list: %w", err)
	}
	missing, err := a.db.CheckTables(ctx, static)
	if err != nil {
		return fmt.Errorf("golog-server: check static tables: %w", err)
	}
	if len(missing) > 0 {
		if !a.opts.AutoMigrate {
			return fmt.Errorf("golog-server: missing static tables %v\n"+
				"hand this to the DBA: golog-ddl static --dialect %s > golog-static.sql\n"+
				"(development only: --auto-migrate creates them automatically)",
				missing, dialect)
		}
		if err := sqldb.ApplyStaticDDL(ctx, a.db); err != nil {
			return fmt.Errorf("golog-server: apply static DDL: %w", err)
		}
		a.log.Warn("static tables created (development --auto-migrate)", "tables", missing)
	}

	// Day tables are bucketed by bucket_tz over today..today+lookahead. They are
	// only needed by the roles that read or write hot tables; --auto-migrate
	// creates them in every role (development convenience).
	usesHotTables := a.cfg.Roles.Has(config.RoleIndexer) || a.cfg.Roles.Has(config.RoleQuery) ||
		a.cfg.Roles.Has(config.RoleRetention)
	if usesHotTables || a.opts.AutoMigrate {
		now := time.Now().In(a.loc)
		lookahead := a.cfg.Retention.DDLLookaheadDays
		creator, err := a.dayTableCreator()
		if err != nil {
			return err
		}
		checker, err := retentionapp.NewTablePlanner(retentionapp.TablePlannerConfig{
			DB:       a.db,
			Dialect:  dialect,
			Location: a.loc,
			Creator:  creator,
			Logger:   a.log,
		})
		if err != nil {
			return fmt.Errorf("golog-server: build day-table checker: %w", err)
		}
		dayMissing, err := checker.MissingTables(ctx, now, lookahead, a.loc)
		if err != nil {
			return fmt.Errorf("golog-server: check hot day tables: %w", err)
		}
		switch {
		case len(dayMissing) == 0:
		case a.opts.AutoMigrate:
			// Development: the application account creates the tables itself.
			for d := 0; d <= lookahead; d++ {
				if err := sqldb.CreateDayTables(ctx, a.db, now.AddDate(0, 0, d), a.loc); err != nil {
					return fmt.Errorf("golog-server: create hot day tables: %w", err)
				}
			}
			a.log.Warn("hot day tables created (development --auto-migrate)",
				"days", lookahead+1, "bucket_tz", a.cfg.BucketTZ)
		default:
			if checker.HasCreator() {
				// database.ddl_dsn: create the missing day tables with the
				// dedicated DDL account (the application account stays DML-only).
				// Fail-soft like the DBA path: whatever could not be created is
				// only the warning below, never a startup failure.
				dayMissing, err = checker.EnsureTables(ctx, now, lookahead, a.loc)
				if err != nil {
					return fmt.Errorf("golog-server: ensure hot day tables: %w", err)
				}
			}
			if len(dayMissing) > 0 {
				// docs/storage.md §4.2: a missing day table is a warning, never a
				// startup failure — otherwise a restart or rollout during a late
				// DBA batch would crash-loop every hot-table role. /readyz keeps
				// reporting it (non-critical) and the retention table planner
				// publishes golog_hot_missing_tables.
				a.log.Warn("hot day tables are missing; continuing (not fatal)",
					"count", len(dayMissing), "tables", dayMissing,
					"hint", fmt.Sprintf("golog-ddl plan --dialect %s --tz %s --from %s --days %d",
						dialect, a.cfg.BucketTZ, now.Format("2006-01-02"), lookahead+1))
			}
		}
	}

	return a.ensureMetaBoth(ctx)
}

// sysMetaTable is the metadata/control table (docs/ddl/mysql/001_meta.sql).
const sysMetaTable = "sys_meta"

// sysMetaColumns is the column order of the sys_meta statements of this package.
var sysMetaColumns = []string{"meta_key", "meta_value", "updated_us"}

// ensureMetaBoth writes/verifies the immutable sys_meta keys.
func (a *App) ensureMetaBoth(ctx context.Context) error {
	if err := a.ensureMeta(ctx, "schema_version", "1"); err != nil {
		return err
	}
	return a.ensureMeta(ctx, "bucket_tz", a.cfg.BucketTZ)
}

// ensureMeta writes a sys_meta key on first start and refuses to start when it
// differs from the configured value (docs/storage.md §3.1: bucket_tz is
// immutable, changing it would split the day-table history).
func (a *App) ensureMeta(ctx context.Context, key, want string) error {
	nowUS := time.Now().UnixMicro()
	// Creating the key is idempotent: a concurrent start must not fail on the
	// primary key, so the dialect's INSERT IGNORE / ON CONFLICT DO NOTHING form
	// is used.
	_, err := a.db.ExecContext(ctx,
		a.db.Dialect.InsertIgnoreSQL(sysMetaTable, sysMetaColumns, 1),
		key, want, nowUS)
	if err != nil {
		return fmt.Errorf("golog-server: initialise sys_meta.%s: %w", key, err)
	}
	var got string
	if err := a.db.QueryRowContext(ctx,
		"SELECT meta_value FROM sys_meta WHERE meta_key = ?", key).Scan(&got); err != nil {
		return fmt.Errorf("golog-server: read sys_meta.%s: %w", key, err)
	}
	if got != want {
		return fmt.Errorf("golog-server: sys_meta.%s is %q but the configuration says %q; "+
			"this value is immutable once the first segment/day table exists", key, got, want)
	}
	return nil
}

// listen creates the HTTP listener (with TLS when configured).
func (a *App) listen() error {
	ln, err := net.Listen("tcp", a.cfg.HTTP.Listen)
	if err != nil {
		return fmt.Errorf("golog-server: listen %q: %w", a.cfg.HTTP.Listen, err)
	}
	a.ln = ln
	a.closers = append(a.closers, func() { _ = ln.Close() })
	return nil
}

// loadTLSConfig loads the configured certificate/key pair synchronously. A nil
// config means plain HTTP (both paths empty).
func loadTLSConfig(cfg *config.Config) (*tls.Config, error) {
	if cfg.HTTP.TLSKey == "" || cfg.HTTP.TLSCert == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(cfg.HTTP.TLSCert, cfg.HTTP.TLSKey)
	if err != nil {
		return nil, fmt.Errorf("golog-server: load TLS key pair (cert=%q key=%q): %w",
			cfg.HTTP.TLSCert, cfg.HTTP.TLSKey, err)
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}, nil
}

// startHTTPServer serves the handler on the listener under the supervisor.
func (a *App) startHTTPServer() {
	srv := &http.Server{
		Handler:           a.handler,
		BaseContext:       func(net.Listener) context.Context { return a.streamBase },
		ReadHeaderTimeout: a.cfg.HTTP.ReadHeaderTimeout.D(),
		ReadTimeout:       a.cfg.HTTP.ReadTimeout.D(),
		WriteTimeout:      a.cfg.HTTP.WriteTimeout.D(),
		IdleTimeout:       a.cfg.HTTP.IdleTimeout.D(),
		ErrorLog:          slog.NewLogLogger(a.log.Handler(), slog.LevelWarn),
	}
	if a.tlsConf != nil {
		srv.TLSConfig = a.tlsConf
	}
	a.srv = srv
	a.sup.Go("http", func(ctx context.Context) error {
		var err error
		if srv.TLSConfig != nil {
			err = srv.ServeTLS(a.ln, "", "")
		} else {
			err = srv.Serve(a.ln)
		}
		if errors.Is(err, http.ErrServerClosed) || ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("http server: %w", err)
	})
}

// streamGraceDefault is how long a graceful shutdown waits for ordinary
// in-flight requests before it cancels the request base context. That closes Live Tail
// (SSE) streams, which never end on their own, so a routine restart does not
// wait for http.shutdown_timeout and does not turn into an error exit (R1-013).
const streamGraceDefault = 5 * time.Second

// shutdownHTTP drains the HTTP server. Open Live Tail streams would keep
// Server.Shutdown waiting for its whole deadline, so after streamGrace the
// request base context is cancelled (the SSE handlers observe it and return) and
// the drain continues with the remaining time. A drain that still runs out of
// time is logged as a warning, not reported as a fatal error: the process is
// stopping anyway.
func (a *App) shutdownHTTP(ctx context.Context) error {
	if a.srv == nil {
		return nil
	}
	grace := a.streamGrace
	if grace <= 0 {
		grace = streamGraceDefault
	}
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining < grace {
			grace = remaining / 2
		}
	}
	if grace < 0 {
		grace = 0
	}
	done := make(chan error, 1)
	go func() { done <- a.srv.Shutdown(ctx) }()

	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			a.log.Warn("http server shutdown incomplete", "err", err)
		}
		return nil
	case <-timer.C:
	}
	// Ordinary requests had their window; close the long-lived streams.
	if a.streamCancel != nil {
		a.streamCancel()
	}
	select {
	case err := <-done:
		if err != nil {
			a.log.Warn("http server shutdown incomplete after closing long-lived streams", "err", err)
		}
		return nil
	case <-ctx.Done():
		a.log.Warn("http server shutdown deadline exceeded, closing connections", "err", ctx.Err())
		_ = a.srv.Close()
		<-done
		return nil
	}
}

// abortStartup releases everything opened by a failed Start.
func (a *App) abortStartup() {
	if a.stopSamp != nil {
		a.stopSamp()
		a.stopSamp = nil
	}
	if a.release != nil {
		a.release()
		a.release = nil
	}
	a.closeResources()
	a.cancel()
}

// closeResources closes middleware clients and the node lease exactly once.
func (a *App) closeResources() {
	closers := a.closers
	a.closers = nil
	for i := len(closers) - 1; i >= 0; i-- {
		closers[i]()
	}
}

// supervisor runs the background loops of the roles. The first error that is not
// a context cancellation cancels every loop and is remembered for the exit code.
type supervisor struct {
	ctx    context.Context
	cancel context.CancelFunc
	log    *slog.Logger

	wg  sync.WaitGroup
	mu  sync.Mutex
	err error
}

// newSupervisor returns a supervisor over ctx.
func newSupervisor(ctx context.Context, cancel context.CancelFunc, logger *slog.Logger) *supervisor {
	return &supervisor{ctx: ctx, cancel: cancel, log: logger}
}

// Go starts fn as a supervised background task.
func (s *supervisor) Go(name string, fn func(ctx context.Context) error) {
	if s == nil || fn == nil {
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		err := fn(s.ctx)
		if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return
		}
		s.failFromOutside(name, err)
	}()
}

// failFromOutside records the first fatal error and cancels the loops.
func (s *supervisor) failFromOutside(name string, err error) {
	if s == nil || err == nil {
		return
	}
	s.mu.Lock()
	if s.err == nil {
		s.err = fmt.Errorf("%s: %w", name, err)
	}
	s.mu.Unlock()
	s.log.Error("background task failed, shutting down", "task", name, "err", err)
	if s.cancel != nil {
		s.cancel()
	}
}

// Err returns the first fatal error.
func (s *supervisor) Err() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Wait waits for every background task, bounded by ctx.
func (s *supervisor) Wait(ctx context.Context) error {
	if s == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("background tasks did not stop in time: %w", ctx.Err())
	}
}

// errString renders an error for logging without printing "<nil>".
func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
