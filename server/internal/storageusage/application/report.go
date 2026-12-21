// Package application builds the storage usage report behind
// GET /api/v1/storage/usage (docs/api.md §6.5): how much space the whole
// deployment uses in the relational database (MySQL / GoldenDB / PostgreSQL) and
// in the object store (S3 or the local directory), and how that splits over
// applications and services.
//
// Sources and their accuracy:
//
//   - Database totals are the engine statistics of every table
//     (information_schema / pg_class): cheap, but estimates that may lag.
//   - Object store usage is the sum of the segment manifest (chunk_manifest):
//     exact for the segments goLogs wrote, no (expensive) bucket listing.
//   - Per application / service the object store figure is exact (the manifest
//     is keyed by service); the database figure is an estimate: each hot day
//     table's size is split over its services by row share.
//   - A service name registered under more than one application cannot be
//     attributed (segments and hot rows carry no application id); its usage is
//     reported under "unattributed".
package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Defaults of Config.
const (
	// DefaultCacheTTL is how long a computed report is served from memory.
	DefaultCacheTTL = time.Minute
	// DefaultMinRefresh is the shortest interval between two forced
	// recomputations (?refresh=true), protecting the database from a reload
	// loop.
	DefaultMinRefresh = 10 * time.Second
	// DefaultTimeout bounds one recomputation.
	DefaultTimeout = 30 * time.Second
	// MaxHotTables bounds the per-service row counting (hot tables scanned).
	MaxHotTables = 200
	// maxTablesListed bounds the per-table list of the response.
	maxTablesListed = 200
)

// Table kinds of TableUsage.Kind.
const (
	KindHotLog  = "hot_log"
	KindHotSpan = "hot_span"
	KindMeta    = "meta"
)

// Object store types of ObjectStoreUsage.Type.
const (
	StoreS3    = "s3"
	StoreLocal = "local"
)

// TableStat is the statistics of one database table.
type TableStat struct {
	Name       string
	Rows       int64
	DataBytes  int64
	IndexBytes int64
}

// Database is the relational store reader.
type Database interface {
	// DialectName is "mysql", "goldendb" or "postgres".
	DialectName() string
	// TableSizes lists every table with its statistics.
	TableSizes(ctx context.Context) ([]TableStat, error)
	// ServiceRows counts the rows of a hot table per service (exact).
	ServiceRows(ctx context.Context, table string) (map[string]int64, error)
}

// ServiceRef is one registered (application, service) pair of the Catalog.
type ServiceRef struct {
	AppID int64
	Name  string
}

// AppRef is one registered application.
type AppRef struct {
	ID   int64
	Name string
}

// Catalog supplies the application and service registry.
type Catalog interface {
	Apps(ctx context.Context) ([]AppRef, error)
	Services(ctx context.Context) ([]ServiceRef, error)
}

// RedisMemory is the memory of the Redis instance (INFO), summed over the
// masters of a cluster.
type RedisMemory struct {
	UsedBytes int64
	RSSBytes  int64
	PeakBytes int64
	// MaxBytes is maxmemory; 0 means unlimited.
	MaxBytes int64
	// Keys is the key count of the whole instance (INFO keyspace).
	Keys int64
}

// StreamStat is one buffer stream of the durable buffer.
type StreamStat struct {
	Stream    string
	Partition int
	Entries   int64
	// Bytes is MEMORY USAGE (sampled, an estimate).
	Bytes int64
}

// Redis reads Redis memory. Implementations must not enumerate the keyspace
// (KEYS/SCAN): the buffer streams are addressed by their known names.
type Redis interface {
	Memory(ctx context.Context) (RedisMemory, error)
	Streams(ctx context.Context) ([]StreamStat, error)
}

// DiskStat reports the capacity of the file system holding the local object
// store; it is nil for S3.
type DiskStat func() (totalBytes, freeBytes uint64, err error)

// Config configures a Service.
type Config struct {
	// Database reads table statistics. Required.
	Database Database
	// Segments aggregates the segment manifest. Nil disables the object store
	// section (a node without the manifest).
	Segments logdomain.SegmentUsageLister
	// Catalog maps services to applications. Required.
	Catalog Catalog
	// StoreType is StoreS3 or StoreLocal (default StoreS3).
	StoreType string
	// Redis reports the Redis memory; nil omits the section.
	Redis Redis
	// Disk reports the local store's disk capacity; optional.
	Disk DiskStat
	// CacheTTL, MinRefresh and Timeout default to the Default* constants.
	CacheTTL   time.Duration
	MinRefresh time.Duration
	Timeout    time.Duration
	// Clock is the time source (default kernel.SystemClock).
	Clock kernel.Clock
	// Logger receives the details of degraded sections; optional.
	Logger *slog.Logger
}

// Service computes and caches the Report.
type Service struct {
	cfg Config

	mu       sync.Mutex
	cached   *Report
	cachedAt time.Time
	flight   singleflight.Group
}

// New validates cfg and returns a Service.
func New(cfg Config) (*Service, error) {
	if cfg.Database == nil {
		return nil, errors.New("storageusage: nil Database")
	}
	if cfg.Catalog == nil {
		return nil, errors.New("storageusage: nil Catalog")
	}
	if cfg.StoreType == "" {
		cfg.StoreType = StoreS3
	}
	if cfg.CacheTTL <= 0 {
		cfg.CacheTTL = DefaultCacheTTL
	}
	if cfg.MinRefresh <= 0 {
		cfg.MinRefresh = DefaultMinRefresh
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.Clock == nil {
		cfg.Clock = kernel.SystemClock{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return &Service{cfg: cfg}, nil
}

// Report returns the usage report. A report younger than the cache TTL is
// reused; refresh forces a recomputation unless the cached one is younger than
// MinRefresh. Concurrent refreshes are coalesced with singleflight, and the
// cache mutex is released while a recomputation runs so cache hits and other
// report reads are never blocked by a slow (up to 30s) computation.
func (s *Service) Report(ctx context.Context, refresh bool) (Report, error) {
	now := s.cfg.Clock.Now()
	s.mu.Lock()
	if s.cached != nil {
		age := now.Sub(s.cachedAt)
		if age < s.cfg.MinRefresh || (!refresh && age < s.cfg.CacheTTL) {
			rep := *s.cached
			s.mu.Unlock()
			return rep, nil
		}
	}
	s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return Report{}, err
	}

	ch := s.flight.DoChan("report", func() (any, error) {
		// Re-check the cache inside the flight: a previous refresh may have
		// completed between the fast-path check and joining the flight.
		freshNow := s.cfg.Clock.Now()
		s.mu.Lock()
		if s.cached != nil {
			age := freshNow.Sub(s.cachedAt)
			if age < s.cfg.MinRefresh || (!refresh && age < s.cfg.CacheTTL) {
				rep := *s.cached
				s.mu.Unlock()
				return rep, nil
			}
		}
		s.mu.Unlock()

		// The shared computation is detached from the first caller's cancellation
		// so one cancelled request cannot fail the other waiters; it keeps its own
		// bounded timeout. Waiters still observe their own ctx below.
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.Timeout)
		defer cancel()
		rep, err := s.compute(fctx, freshNow)
		if err != nil {
			return Report{}, err
		}
		s.mu.Lock()
		s.cached, s.cachedAt = &rep, freshNow
		s.mu.Unlock()
		return rep, nil
	})

	select {
	case res := <-ch:
		if res.Err != nil {
			return Report{}, res.Err
		}
		return res.Val.(Report), nil
	case <-ctx.Done():
		return Report{}, ctx.Err()
	}
}

// compute builds a fresh report. A failing section degrades to
// Available=false plus a warning; only a cancelled context fails the call.
func (s *Service) compute(ctx context.Context, now time.Time) (Report, error) {
	// Warnings is initialized so every documented array is emitted as [] rather
	// than null (the console reads .length on it): nil slices marshal to null and
	// would break the storage page on an empty degradation list.
	rep := Report{GeneratedUS: now.UnixMicro(), Warnings: []string{}}

	tables, dbErr := s.cfg.Database.TableSizes(ctx)
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	rep.Database = DatabaseUsage{Dialect: s.cfg.Database.DialectName()}
	hotRows := map[string]map[string]int64{} // table -> service -> rows
	if dbErr != nil {
		s.cfg.Logger.Error("storage usage: table sizes", "err", dbErr)
		rep.Database.Error = "table statistics unavailable"
	} else {
		rep.Database.Available = true
		fillDatabase(&rep.Database, tables)
		hotRows = s.countHotRows(ctx, tables, &rep)
		if err := ctx.Err(); err != nil {
			return Report{}, err
		}
	}

	var segs []logdomain.SegmentUsage
	rep.ObjectStore = ObjectStoreUsage{Type: s.cfg.StoreType}
	if s.cfg.Segments == nil {
		rep.ObjectStore.Error = "segment manifest not available on this node"
	} else if got, err := s.cfg.Segments.SumSegmentUsage(ctx); err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return Report{}, cerr
		}
		s.cfg.Logger.Error("storage usage: segment usage", "err", err)
		rep.ObjectStore.Error = "segment manifest unavailable"
	} else {
		rep.ObjectStore.Available = true
		segs = got
		fillObjectStore(&rep.ObjectStore, segs)
	}
	if s.cfg.Disk != nil {
		if total, free, err := s.cfg.Disk(); err == nil {
			rep.ObjectStore.Disk = &DiskUsage{TotalBytes: int64(total), FreeBytes: int64(free)}
		} else {
			s.cfg.Logger.Warn("storage usage: disk capacity", "err", err)
		}
	}

	rep.Redis = s.redisUsage(ctx)
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}

	apps, svcs, err := s.loadCatalog(ctx)
	if err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return Report{}, cerr
		}
		s.cfg.Logger.Error("storage usage: catalog", "err", err)
		rep.Warnings = append(rep.Warnings, "catalog_unavailable")
	}
	rep.Apps, rep.Unattributed = attribute(apps, svcs, segs, tables, hotRows)

	rep.Totals = Totals{
		DatabaseBytes:    rep.Database.TotalBytes,
		ObjectStoreBytes: rep.ObjectStore.StoredBytes + rep.ObjectStore.PendingDeleteBytes,
	}
	// total_bytes is persistent storage; Redis is memory and reported next to it.
	rep.Totals.TotalBytes = rep.Totals.DatabaseBytes + rep.Totals.ObjectStoreBytes
	rep.Totals.RedisMemoryBytes = rep.Redis.UsedBytes
	return rep, nil
}

// redisUsage reads the instance memory and the buffer streams. The stream part
// is optional: if it fails the instance figures still stand.
func (s *Service) redisUsage(ctx context.Context) RedisUsage {
	u := RedisUsage{Streams: []StreamUsage{}}
	if s.cfg.Redis == nil {
		u.Error = "redis not available on this node"
		return u
	}
	mem, err := s.cfg.Redis.Memory(ctx)
	if err != nil {
		s.cfg.Logger.Error("storage usage: redis memory", "err", err)
		u.Error = "redis memory unavailable"
		return u
	}
	u.Available = true
	u.UsedBytes, u.RSSBytes, u.PeakBytes = mem.UsedBytes, mem.RSSBytes, mem.PeakBytes
	u.MaxBytes, u.Keys = mem.MaxBytes, mem.Keys
	streams, err := s.cfg.Redis.Streams(ctx)
	if err != nil {
		s.cfg.Logger.Warn("storage usage: redis streams", "err", err)
		u.Error = "stream sizes unavailable"
		return u
	}
	for _, st := range streams {
		u.StreamBytes += st.Bytes
		u.StreamEntries += st.Entries
		u.Streams = append(u.Streams, StreamUsage{
			Stream: st.Stream, Partition: st.Partition, Entries: st.Entries, Bytes: st.Bytes,
		})
	}
	sort.Slice(u.Streams, func(i, j int) bool { return u.Streams[i].Bytes > u.Streams[j].Bytes })
	u.OtherBytes = max(0, u.UsedBytes-u.StreamBytes)
	return u
}

func (s *Service) loadCatalog(ctx context.Context) ([]AppRef, []ServiceRef, error) {
	apps, err := s.cfg.Catalog.Apps(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("apps: %w", err)
	}
	svcs, err := s.cfg.Catalog.Services(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("services: %w", err)
	}
	return apps, svcs, nil
}

// hotKind classifies a table name; ok is false for tables that are not hot day
// tables.
func hotKind(name string) (string, bool) {
	if _, ok := sqldb.ParseDayTable(sqldb.PrefixLogHot, name); ok {
		return KindHotLog, true
	}
	if _, ok := sqldb.ParseDayTable(sqldb.PrefixSpanHot, name); ok {
		return KindHotSpan, true
	}
	return "", false
}

// countHotRows counts the rows per service of every hot day table. A table that
// vanished meanwhile (the Janitor drops expired days) is skipped silently; other
// errors add a warning and make the per-service database figures partial.
func (s *Service) countHotRows(ctx context.Context, tables []TableStat, rep *Report) map[string]map[string]int64 {
	out := map[string]map[string]int64{}
	scanned := 0
	for _, t := range tables {
		if _, ok := hotKind(t.Name); !ok {
			continue
		}
		if scanned >= MaxHotTables {
			rep.Warnings = append(rep.Warnings, "hot_tables_truncated")
			break
		}
		scanned++
		rows, err := s.cfg.Database.ServiceRows(ctx, t.Name)
		if err != nil {
			if ctx.Err() != nil {
				return out
			}
			s.cfg.Logger.Warn("storage usage: count hot table", "table", t.Name, "err", err)
			rep.Warnings = append(rep.Warnings, "hot_table_count_failed")
			continue
		}
		out[t.Name] = rows
	}
	return out
}

func fillDatabase(db *DatabaseUsage, tables []TableStat) {
	for _, t := range tables {
		kind, ok := hotKind(t.Name)
		if !ok {
			kind = KindMeta
		}
		u := TableUsage{Name: t.Name, Kind: kind, Rows: t.Rows,
			DataBytes: t.DataBytes, IndexBytes: t.IndexBytes, TotalBytes: t.DataBytes + t.IndexBytes}
		db.DataBytes += t.DataBytes
		db.IndexBytes += t.IndexBytes
		db.TotalBytes += u.TotalBytes
		var cat *CategoryUsage
		switch kind {
		case KindHotLog:
			cat = &db.HotLogs
		case KindHotSpan:
			cat = &db.HotSpans
		default:
			cat = &db.Meta
		}
		cat.Tables++
		cat.Rows += t.Rows
		cat.TotalBytes += u.TotalBytes
		db.Tables = append(db.Tables, u)
	}
	sort.Slice(db.Tables, func(i, j int) bool {
		if db.Tables[i].TotalBytes != db.Tables[j].TotalBytes {
			return db.Tables[i].TotalBytes > db.Tables[j].TotalBytes
		}
		return db.Tables[i].Name < db.Tables[j].Name
	})
	if len(db.Tables) > maxTablesListed {
		db.Tables = db.Tables[:maxTablesListed]
	}
}

func fillObjectStore(o *ObjectStoreUsage, segs []logdomain.SegmentUsage) {
	for _, u := range segs {
		switch u.State {
		case logdomain.ChunkCompacted:
			o.PendingDeleteBytes += u.StoredBytes
			o.PendingDeleteSegments += u.Segments
			continue
		case logdomain.ChunkCommitted:
		default:
			continue
		}
		o.StoredBytes += u.StoredBytes
		o.RawBytes += u.RawBytes
		o.Segments += u.Segments
		o.Rows += u.Rows
		var k *KindUsage
		if u.Kind == logdomain.SegmentSpan {
			k = &o.Spans
		} else {
			k = &o.Logs
		}
		k.StoredBytes += u.StoredBytes
		k.RawBytes += u.RawBytes
		k.Segments += u.Segments
		k.Rows += u.Rows
	}
}

// attribute splits the object store and hot-table usage over applications.
func attribute(apps []AppRef, svcs []ServiceRef, segs []logdomain.SegmentUsage,
	tables []TableStat, hotRows map[string]map[string]int64) ([]AppUsage, AppUsage) {

	owners := map[string][]int64{} // service name -> owning app ids
	for _, s := range svcs {
		owners[s.Name] = appendUnique(owners[s.Name], s.AppID)
	}

	// Per service raw usage, independent of ownership.
	type usage struct {
		objBytes, objRaw, objSegs, objRows, pendingBytes int64
		dbBytes, dbRows                                  int64
	}
	by := map[string]*usage{}
	get := func(name string) *usage {
		u := by[name]
		if u == nil {
			u = &usage{}
			by[name] = u
		}
		return u
	}
	for _, s := range segs {
		u := get(s.Service)
		if s.State == logdomain.ChunkCompacted {
			u.pendingBytes += s.StoredBytes
			continue
		}
		u.objBytes += s.StoredBytes
		u.objRaw += s.RawBytes
		u.objSegs += s.Segments
		u.objRows += s.Rows
	}
	size := make(map[string]int64, len(tables))
	for _, t := range tables {
		size[t.Name] = t.DataBytes + t.IndexBytes
	}
	for table, rows := range hotRows {
		var total int64
		for _, n := range rows {
			total += n
		}
		if total <= 0 {
			continue
		}
		for svc, n := range rows {
			u := get(svc)
			u.dbRows += n
			// float64 keeps the multiplication from overflowing int64 on
			// terabyte tables; the figure is an estimate anyway.
			u.dbBytes += int64(float64(size[table]) * float64(n) / float64(total))
		}
	}

	names := make([]string, 0, len(by))
	for n := range by {
		names = append(names, n)
	}
	sort.Strings(names)

	appUsage := map[int64]*AppUsage{}
	out := make([]*AppUsage, 0, len(apps))
	for _, a := range apps {
		au := &AppUsage{AppID: strconv.FormatInt(a.ID, 10), Name: a.Name, Services: []ServiceUsage{}}
		appUsage[a.ID] = au
		out = append(out, au)
	}
	unattr := AppUsage{Name: "", Services: []ServiceUsage{}}

	for _, n := range names {
		u := by[n]
		su := ServiceUsage{
			Service:            n,
			ObjectBytes:        u.objBytes,
			ObjectRawBytes:     u.objRaw,
			ObjectSegments:     u.objSegs,
			ObjectRows:         u.objRows,
			PendingDeleteBytes: u.pendingBytes,
			DBBytes:            u.dbBytes,
			DBRows:             u.dbRows,
		}
		su.TotalBytes = su.ObjectBytes + su.PendingDeleteBytes + su.DBBytes
		target := &unattr
		if ids := owners[n]; len(ids) == 1 {
			if au := appUsage[ids[0]]; au != nil {
				target = au
			}
		} else if len(ids) > 1 {
			su.SharedByApps = len(ids)
		}
		target.add(su)
	}

	res := make([]AppUsage, 0, len(out))
	for _, au := range out {
		sortServices(au.Services)
		res = append(res, *au)
	}
	sortServices(unattr.Services)
	sort.SliceStable(res, func(i, j int) bool { return res[i].TotalBytes > res[j].TotalBytes })
	return res, unattr
}

func sortServices(s []ServiceUsage) {
	sort.SliceStable(s, func(i, j int) bool { return s[i].TotalBytes > s[j].TotalBytes })
}

func (a *AppUsage) add(s ServiceUsage) {
	a.Services = append(a.Services, s)
	a.ObjectBytes += s.ObjectBytes
	a.PendingDeleteBytes += s.PendingDeleteBytes
	a.ObjectSegments += s.ObjectSegments
	a.DBBytes += s.DBBytes
	a.TotalBytes += s.TotalBytes
}

func appendUnique(ids []int64, id int64) []int64 {
	for _, x := range ids {
		if x == id {
			return ids
		}
	}
	return append(ids, id)
}
