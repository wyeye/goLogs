package application

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
)

type fakeDB struct {
	tables  []TableStat
	err     error
	rows    map[string]map[string]int64
	rowsErr map[string]error
	calls   int
}

func (f *fakeDB) DialectName() string { return "mysql" }
func (f *fakeDB) TableSizes(context.Context) ([]TableStat, error) {
	f.calls++
	return f.tables, f.err
}
func (f *fakeDB) ServiceRows(_ context.Context, table string) (map[string]int64, error) {
	if err := f.rowsErr[table]; err != nil {
		return nil, err
	}
	return f.rows[table], nil
}

type fakeCatalog struct {
	apps []AppRef
	svcs []ServiceRef
	err  error
}

func (f fakeCatalog) Apps(context.Context) ([]AppRef, error)         { return f.apps, f.err }
func (f fakeCatalog) Services(context.Context) ([]ServiceRef, error) { return f.svcs, f.err }

type fakeSegs struct {
	rows []logdomain.SegmentUsage
	err  error
}

func (f fakeSegs) SumSegmentUsage(context.Context) ([]logdomain.SegmentUsage, error) {
	return f.rows, f.err
}

type fakeRedis struct {
	mem        RedisMemory
	memErr     error
	streams    []StreamStat
	streamsErr error
}

func (f fakeRedis) Memory(context.Context) (RedisMemory, error) { return f.mem, f.memErr }
func (f fakeRedis) Streams(context.Context) ([]StreamStat, error) {
	return f.streams, f.streamsErr
}

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }

func newFixture() (Config, *fakeDB) {
	db := &fakeDB{
		tables: []TableStat{
			{Name: "app", Rows: 2, DataBytes: 16 << 10, IndexBytes: 16 << 10},
			{Name: "chunk_manifest", Rows: 10, DataBytes: 100, IndexBytes: 50},
			{Name: "log_hot_20250101", Rows: 400, DataBytes: 800, IndexBytes: 200},
			{Name: "span_hot_20250101", Rows: 10, DataBytes: 90, IndexBytes: 10},
		},
		rows: map[string]map[string]int64{
			"log_hot_20250101":  {"a-web": 300, "b-api": 100, "ghost": 0},
			"span_hot_20250101": {"a-web": 10},
		},
	}
	return Config{
		Database: db,
		Catalog: fakeCatalog{
			apps: []AppRef{{ID: 1, Name: "alpha"}, {ID: 2, Name: "beta"}, {ID: 3, Name: "empty"}},
			svcs: []ServiceRef{
				{AppID: 1, Name: "a-web"}, {AppID: 2, Name: "b-api"},
				{AppID: 1, Name: "shared"}, {AppID: 2, Name: "shared"},
			},
		},
		Segments: fakeSegs{rows: []logdomain.SegmentUsage{
			{Kind: logdomain.SegmentLog, Service: "a-web", State: logdomain.ChunkCommitted, Segments: 2, Rows: 50, RawBytes: 1000, StoredBytes: 100},
			{Kind: logdomain.SegmentSpan, Service: "a-web", State: logdomain.ChunkCommitted, Segments: 1, Rows: 5, RawBytes: 200, StoredBytes: 20},
			{Kind: logdomain.SegmentLog, Service: "a-web", State: logdomain.ChunkCompacted, Segments: 3, Rows: 50, RawBytes: 900, StoredBytes: 70},
			{Kind: logdomain.SegmentLog, Service: "b-api", State: logdomain.ChunkCommitted, Segments: 1, Rows: 9, RawBytes: 300, StoredBytes: 30},
			{Kind: logdomain.SegmentLog, Service: "shared", State: logdomain.ChunkCommitted, Segments: 1, Rows: 1, RawBytes: 10, StoredBytes: 5},
			{Kind: logdomain.SegmentLog, Service: "orphan", State: logdomain.ChunkCommitted, Segments: 1, Rows: 1, RawBytes: 10, StoredBytes: 7},
		}},
		StoreType: StoreLocal,
		Disk:      func() (uint64, uint64, error) { return 1000, 400, nil },
		Clock:     &fakeClock{now: time.Unix(1_700_000_000, 0)},
	}, db
}

func TestReportBreakdown(t *testing.T) {
	cfg, _ := newFixture()
	svc, err := New(cfg)
	require.NoError(t, err)
	rep, err := svc.Report(context.Background(), false)
	require.NoError(t, err)

	// Database: totals and categories.
	require.True(t, rep.Database.Available)
	require.EqualValues(t, 32768+150+1000+100, rep.Database.TotalBytes)
	require.Equal(t, CategoryUsage{Tables: 1, Rows: 400, TotalBytes: 1000}, rep.Database.HotLogs)
	require.Equal(t, CategoryUsage{Tables: 1, Rows: 10, TotalBytes: 100}, rep.Database.HotSpans)
	require.Equal(t, 2, rep.Database.Meta.Tables)
	require.Equal(t, "app", rep.Database.Tables[0].Name) // largest first
	require.Equal(t, KindHotLog, rep.Database.Tables[1].Kind)

	// Object store: live vs pending delete, per kind.
	o := rep.ObjectStore
	require.True(t, o.Available)
	require.EqualValues(t, 100+20+30+5+7, o.StoredBytes)
	require.EqualValues(t, 70, o.PendingDeleteBytes)
	require.EqualValues(t, 3, o.PendingDeleteSegments)
	require.EqualValues(t, 20, o.Spans.StoredBytes)
	require.EqualValues(t, 142, o.Logs.StoredBytes)
	require.Equal(t, &DiskUsage{TotalBytes: 1000, FreeBytes: 400}, o.Disk)
	require.Equal(t, rep.Database.TotalBytes+o.StoredBytes+o.PendingDeleteBytes, rep.Totals.TotalBytes)

	// Applications.
	require.Len(t, rep.Apps, 3)
	alpha := rep.Apps[0]
	require.Equal(t, "alpha", alpha.Name)
	require.Equal(t, "1", alpha.AppID)
	require.Len(t, alpha.Services, 1)
	web := alpha.Services[0]
	require.EqualValues(t, 120, web.ObjectBytes)
	require.EqualValues(t, 70, web.PendingDeleteBytes)
	// hot log table 1000 B split 300:100 (ghost has 0 rows), plus all 100 B of the span table.
	require.EqualValues(t, 750+100, web.DBBytes)
	require.EqualValues(t, 310, web.DBRows)
	require.EqualValues(t, 120+70+850, web.TotalBytes)
	require.Equal(t, web.TotalBytes, alpha.TotalBytes)

	beta := rep.Apps[1]
	require.Equal(t, "beta", beta.Name)
	require.EqualValues(t, 250, beta.DBBytes)
	empty := rep.Apps[2]
	require.Equal(t, "empty", empty.Name)
	require.Empty(t, empty.Services)
	require.NotNil(t, empty.Services) // JSON [] not null

	// A name owned by two applications and an unknown name are not attributed.
	names := map[string]ServiceUsage{}
	for _, s := range rep.Unattributed.Services {
		names[s.Service] = s
	}
	require.Contains(t, names, "orphan")
	require.Equal(t, 2, names["shared"].SharedByApps)
	require.EqualValues(t, 0, names["orphan"].SharedByApps)
}

func TestReportDegradesPerSection(t *testing.T) {
	cfg, db := newFixture()
	db.err = errors.New("boom secret-dsn")
	cfg.Segments = fakeSegs{err: errors.New("manifest down")}
	svc, err := New(cfg)
	require.NoError(t, err)
	rep, err := svc.Report(context.Background(), false)
	require.NoError(t, err)
	require.False(t, rep.Database.Available)
	require.NotContains(t, rep.Database.Error, "secret")
	require.False(t, rep.ObjectStore.Available)
	require.NotContains(t, rep.ObjectStore.Error, "down")
	require.Zero(t, rep.Totals.TotalBytes)
}

func TestReportSkipsFailingHotTable(t *testing.T) {
	cfg, db := newFixture()
	db.rowsErr = map[string]error{"log_hot_20250101": errors.New("x")}
	svc, err := New(cfg)
	require.NoError(t, err)
	rep, err := svc.Report(context.Background(), false)
	require.NoError(t, err)
	require.Equal(t, []string{"hot_table_count_failed"}, rep.Warnings)
	require.EqualValues(t, 100, rep.Apps[0].DBBytes) // only the span table counted
}

func TestReportWithoutManifest(t *testing.T) {
	cfg, _ := newFixture()
	cfg.Segments = nil
	svc, err := New(cfg)
	require.NoError(t, err)
	rep, err := svc.Report(context.Background(), false)
	require.NoError(t, err)
	require.False(t, rep.ObjectStore.Available)
	require.True(t, rep.Database.Available)
}

func TestReportCaching(t *testing.T) {
	cfg, db := newFixture()
	clock := cfg.Clock.(*fakeClock)
	svc, err := New(cfg)
	require.NoError(t, err)
	ctx := context.Background()

	_, err = svc.Report(ctx, false)
	require.NoError(t, err)
	_, err = svc.Report(ctx, false)
	require.NoError(t, err)
	require.Equal(t, 1, db.calls, "served from cache")

	clock.now = clock.now.Add(5 * time.Second)
	_, err = svc.Report(ctx, true)
	require.NoError(t, err)
	require.Equal(t, 1, db.calls, "refresh inside MinRefresh is ignored")

	clock.now = clock.now.Add(10 * time.Second)
	_, err = svc.Report(ctx, true)
	require.NoError(t, err)
	require.Equal(t, 2, db.calls, "refresh after MinRefresh recomputes")

	clock.now = clock.now.Add(DefaultCacheTTL + time.Second)
	_, err = svc.Report(ctx, false)
	require.NoError(t, err)
	require.Equal(t, 3, db.calls, "expired cache recomputes")
}

func TestReportCancelledContext(t *testing.T) {
	cfg, _ := newFixture()
	svc, err := New(cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = svc.Report(ctx, false)
	require.ErrorIs(t, err, context.Canceled)
}

func TestNewValidates(t *testing.T) {
	_, err := New(Config{})
	require.Error(t, err)
	_, err = New(Config{Database: &fakeDB{}})
	require.Error(t, err)
}

func TestReportRedis(t *testing.T) {
	cfg, _ := newFixture()
	cfg.Redis = fakeRedis{
		mem: RedisMemory{UsedBytes: 1000, RSSBytes: 1500, PeakBytes: 1200, MaxBytes: 4000, Keys: 77},
		streams: []StreamStat{
			{Stream: "buf", Partition: 1, Entries: 10, Bytes: 100},
			{Stream: "buf", Partition: 0, Entries: 30, Bytes: 600},
		},
	}
	svc, err := New(cfg)
	require.NoError(t, err)
	rep, err := svc.Report(context.Background(), false)
	require.NoError(t, err)
	r := rep.Redis
	require.True(t, r.Available)
	require.EqualValues(t, 700, r.StreamBytes)
	require.EqualValues(t, 40, r.StreamEntries)
	require.EqualValues(t, 300, r.OtherBytes)
	require.EqualValues(t, 4000, r.MaxBytes)
	require.EqualValues(t, 77, r.Keys)
	require.Equal(t, 0, r.Streams[0].Partition, "largest stream first")
	// Redis is memory: reported beside, not inside, the persistent total.
	require.EqualValues(t, 1000, rep.Totals.RedisMemoryBytes)
	require.Equal(t, rep.Totals.DatabaseBytes+rep.Totals.ObjectStoreBytes, rep.Totals.TotalBytes)
}

func TestReportRedisDegrades(t *testing.T) {
	cfg, _ := newFixture()
	svc, err := New(cfg)
	require.NoError(t, err)
	rep, err := svc.Report(context.Background(), false)
	require.NoError(t, err)
	require.False(t, rep.Redis.Available, "no Redis configured")
	require.NotNil(t, rep.Redis.Streams)

	cfg.Redis = fakeRedis{memErr: errors.New("conn refused 10.0.0.1:6379")}
	svc, _ = New(cfg)
	rep, err = svc.Report(context.Background(), false)
	require.NoError(t, err)
	require.False(t, rep.Redis.Available)
	require.NotContains(t, rep.Redis.Error, "10.0.0.1")

	// A stream failure keeps the instance figures.
	cfg.Redis = fakeRedis{mem: RedisMemory{UsedBytes: 500}, streamsErr: errors.New("boom")}
	svc, _ = New(cfg)
	rep, err = svc.Report(context.Background(), false)
	require.NoError(t, err)
	require.True(t, rep.Redis.Available)
	require.EqualValues(t, 500, rep.Redis.UsedBytes)
	require.NotEmpty(t, rep.Redis.Error)
}

// TestReportWarningsIsAlwaysAnArray guards the JSON contract the console relies
// on: every documented array must marshal as [] and never as null, otherwise
// the storage page crashes on `.length` of a healthy (warning-free) report.
func TestReportWarningsIsAlwaysAnArray(t *testing.T) {
	cfg, _ := newFixture()
	svc, err := New(cfg)
	require.NoError(t, err)
	rep, err := svc.Report(context.Background(), false)
	require.NoError(t, err)
	require.NotNil(t, rep.Warnings)
	require.Empty(t, rep.Warnings)

	body, err := json.Marshal(rep)
	require.NoError(t, err)
	require.Contains(t, string(body), `"warnings":[]`)

	var decoded map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(body, &decoded))
	require.Equal(t, "[]", string(decoded["warnings"]))
}

// gateDB blocks TableSizes until release is closed, signaling entered.
type gateDB struct {
	*fakeDB
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gateDB) TableSizes(ctx context.Context) ([]TableStat, error) {
	if g.release != nil {
		if g.entered != nil {
			g.once.Do(func() { close(g.entered) })
		}
		select {
		case <-g.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.fakeDB.TableSizes(ctx)
}

// TestReportCacheHitIsNotBlockedByRefresh: while a slow refresh is computing,
// a report served from cache must return immediately instead of waiting for the
// computation (the old implementation held s.mu for the whole 30s compute).
func TestReportCacheHitIsNotBlockedByRefresh(t *testing.T) {
	cfg, base := newFixture()
	clock := cfg.Clock.(*fakeClock)
	gate := &gateDB{fakeDB: base, entered: make(chan struct{})}
	cfg.Database = gate
	svc, err := New(cfg)
	require.NoError(t, err)
	ctx := context.Background()

	cached, err := svc.Report(ctx, false)
	require.NoError(t, err)
	clock.now = clock.now.Add(DefaultMinRefresh + time.Second)
	gate.release = make(chan struct{})

	refreshDone := make(chan struct {
		rep Report
		err error
	}, 1)
	go func() {
		rep, err := svc.Report(ctx, true)
		refreshDone <- struct {
			rep Report
			err error
		}{rep, err}
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("refresh did not enter TableSizes")
	}

	hitDone := make(chan Report, 1)
	go func() {
		rep, herr := svc.Report(ctx, false)
		require.NoError(t, herr)
		hitDone <- rep
	}()
	select {
	case hit := <-hitDone:
		require.Equal(t, cached.GeneratedUS, hit.GeneratedUS, "a cache hit returns the cached report")
	case <-time.After(500 * time.Millisecond):
		t.Fatal("cache hit blocked behind the in-flight refresh")
	}

	close(gate.release)
	select {
	case res := <-refreshDone:
		require.NoError(t, res.err)
		require.NotEqual(t, cached.GeneratedUS, res.rep.GeneratedUS)
	case <-time.After(3 * time.Second):
		t.Fatal("refresh did not finish")
	}
	clock.now = clock.now.Add(DefaultCacheTTL + time.Second)
}

// TestReportCoalescesConcurrentRefreshes: concurrent forced refreshes share one
// database computation via singleflight.
func TestReportCoalescesConcurrentRefreshes(t *testing.T) {
	cfg, base := newFixture()
	clock := cfg.Clock.(*fakeClock)
	gate := &gateDB{fakeDB: base, entered: make(chan struct{})}
	cfg.Database = gate
	svc, err := New(cfg)
	require.NoError(t, err)
	ctx := context.Background()
	_, err = svc.Report(ctx, false)
	require.NoError(t, err)
	clock.now = clock.now.Add(DefaultMinRefresh + time.Second)
	gate.release = make(chan struct{})

	const callers = 8
	type outcome struct {
		rep Report
		err error
	}
	results := make(chan outcome, callers)
	for i := 0; i < callers; i++ {
		go func() {
			rep, rerr := svc.Report(ctx, true)
			results <- outcome{rep, rerr}
		}()
	}
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("refresh did not start")
	}
	// While the single computation is blocked no additional TableSizes call may
	// start; all callers wait on the same flight.
	require.Equal(t, 1, base.calls, "only the initial report completed so far")
	close(gate.release)
	for i := 0; i < callers; i++ {
		select {
		case res := <-results:
			require.NoError(t, res.err)
			require.True(t, res.rep.Database.Available)
		case <-time.After(3 * time.Second):
			t.Fatal("a coalesced refresh caller did not finish")
		}
	}
	require.Equal(t, 2, base.calls, "all concurrent refreshes share one computation")
}
