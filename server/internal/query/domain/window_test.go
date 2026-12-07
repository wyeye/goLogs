package domain_test

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// testNow is the fixed "now" of the window policy tests.
var testNow = time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)

func newPolicy(t *testing.T, cfg querydomain.WindowPolicyConfig) *querydomain.WindowPolicy {
	t.Helper()
	p, err := querydomain.NewWindowPolicy(cfg)
	require.NoError(t, err)
	return p
}

// TestPlanLogs covers every row of the window policy table of docs/api.md §2.
func TestPlanLogs(t *testing.T) {
	p := newPolicy(t, querydomain.WindowPolicyConfig{})
	hotWindow := 15 * 24 * time.Hour
	day := 24 * time.Hour

	tests := []struct {
		name  string
		req   querydomain.LogWindowRequest
		kind  querydomain.Kind
		route querydomain.Route
		max   time.Duration
	}{
		{
			name: "hot without keywords uses hot_days",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelWarn, Services: 1},
			kind: querydomain.KindLogsHot, route: querydomain.RouteHot, max: hotWindow,
		},
		{
			name: "hot ERROR without keywords uses hot_days",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelError},
			kind: querydomain.KindLogsHot, route: querydomain.RouteHot, max: hotWindow,
		},
		{
			name: "hot with keywords is 24h",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelWarn, HasKeywords: true, Services: 2},
			kind: querydomain.KindLogsHotKeyword, route: querydomain.RouteHot, max: day,
		},
		{
			name: "DEBUG with service is cold 24h",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelDebug, Services: 1},
			kind: querydomain.KindLogsCold, route: querydomain.RouteCold, max: day,
		},
		{
			name: "INFO with services is cold 24h",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelInfo, Services: 3},
			kind: querydomain.KindLogsCold, route: querydomain.RouteCold, max: day,
		},
		{
			name: "INFO with keywords and service is cold 24h",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelInfo, HasKeywords: true, Services: 1},
			kind: querydomain.KindLogsCold, route: querydomain.RouteCold, max: day,
		},
		{
			name: "unset level without service is cold 6h",
			req:  querydomain.LogWindowRequest{},
			kind: querydomain.KindLogsColdNoService, route: querydomain.RouteCold, max: 6 * time.Hour,
		},
		{
			name: "DEBUG without service is cold 6h",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelDebug},
			kind: querydomain.KindLogsColdNoService, route: querydomain.RouteCold, max: 6 * time.Hour,
		},
		{
			name: "INFO with keywords and no service is cold 6h",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelInfo, HasKeywords: true},
			kind: querydomain.KindLogsColdNoService, route: querydomain.RouteCold, max: 6 * time.Hour,
		},
		{
			name: "trace_id without q and cold level is mixed 24h",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelDebug, HasTraceID: true, Services: 1},
			kind: querydomain.KindLogsTraceID, route: querydomain.RouteMixed, max: day,
		},
		{
			name: "trace_id without q and hot level uses hot_days",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelWarn, HasTraceID: true},
			kind: querydomain.KindLogsTraceIDHot, route: querydomain.RouteMixed, max: hotWindow,
		},
		{
			name: "trace_id with q and hot level is 24h",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelError, HasTraceID: true, HasKeywords: true},
			kind: querydomain.KindLogsTraceID, route: querydomain.RouteMixed, max: day,
		},
		{
			name: "trace_id with q and cold level is mixed 24h",
			req:  querydomain.LogWindowRequest{LevelMin: kernel.LevelInfo, HasTraceID: true, HasKeywords: true, Services: 4},
			kind: querydomain.KindLogsTraceID, route: querydomain.RouteMixed, max: day,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plan := p.PlanLogs(tc.req)
			require.Equal(t, tc.kind, plan.Kind)
			require.Equal(t, tc.route, plan.Route)
			require.Equal(t, tc.max, plan.MaxWindow)
			require.Equal(t, tc.max, p.MaxWindow(tc.kind))
		})
	}
}

func TestPlanLogsRoutesString(t *testing.T) {
	require.Equal(t, "hot", querydomain.RouteHot.String())
	require.Equal(t, "cold", querydomain.RouteCold.String())
	require.Equal(t, "mixed", querydomain.RouteMixed.String())
	require.True(t, querydomain.RouteCold.IncludesCold())
	require.True(t, querydomain.RouteMixed.IncludesCold())
	require.False(t, querydomain.RouteHot.IncludesCold())
	require.True(t, querydomain.KindLogsHot.IsLogs())
	require.True(t, querydomain.KindLogsTraceID.IsLogs())
	require.False(t, querydomain.KindTraceList.IsLogs())
}

// TestMaxWindowKinds checks the non-log window limits of docs/api.md §2.
func TestMaxWindowKinds(t *testing.T) {
	p := newPolicy(t, querydomain.WindowPolicyConfig{})
	require.Equal(t, 7*24*time.Hour, p.MaxWindow(querydomain.KindTraceList))
	require.Equal(t, 24*time.Hour, p.MaxWindow(querydomain.KindTraceDetail))
	require.Equal(t, 31*24*time.Hour, p.MaxWindow(querydomain.KindStats))
	require.Equal(t, 10*time.Minute, p.MaxWindow(querydomain.KindContext))
	require.Equal(t, time.Duration(0), p.MaxWindow(querydomain.Kind(99)))
}

// TestCheckBoundaries checks that a window of exactly the limit is accepted and
// one microsecond more is rejected, for every kind.
func TestCheckBoundaries(t *testing.T) {
	p := newPolicy(t, querydomain.WindowPolicyConfig{})
	to := testNow.UnixMicro()
	kinds := []querydomain.Kind{
		querydomain.KindLogsHot, querydomain.KindLogsHotKeyword, querydomain.KindLogsCold,
		querydomain.KindLogsColdNoService, querydomain.KindLogsTraceID,
		querydomain.KindLogsTraceIDHot, querydomain.KindTraceList,
		querydomain.KindTraceDetail, querydomain.KindStats, querydomain.KindContext,
	}
	for _, kind := range kinds {
		t.Run(kind.String(), func(t *testing.T) {
			max := p.MaxWindow(kind)
			require.Positive(t, max)

			atLimit := kernel.MustTimeRange(to-max.Microseconds(), to)
			require.NoError(t, p.Check(kind, atLimit, testNow))

			over := kernel.MustTimeRange(to-max.Microseconds()-1, to)
			err := p.Check(kind, over, testNow)
			var we *querydomain.WindowError
			require.ErrorAs(t, err, &we)
			require.Equal(t, querydomain.CodeTimeRangeTooLarge, we.Code)
			require.Equal(t, max, we.MaxWindow)
			require.Equal(t, kind, we.Kind)
			require.Equal(t, max+time.Microsecond, we.Window)
		})
	}
}

func TestCheckRangeErrors(t *testing.T) {
	p := newPolicy(t, querydomain.WindowPolicyConfig{})
	require.ErrorIs(t, p.Check(querydomain.KindLogsHot, kernel.TimeRange{}, testNow), kernel.ErrTimeRangeRequired)
}

// TestCheckRetention checks the retention floor semantics (docs/api.md §1.1):
// the window must not end at or before now - cold_days; partial overlap is
// accepted (and clamped by ClampToRetention).
func TestCheckRetention(t *testing.T) {
	p := newPolicy(t, querydomain.WindowPolicyConfig{})
	floor := p.RetentionFromUS(testNow)
	require.Equal(t, testNow.UnixMicro()-180*querydomain.DayUS, floor)

	// Ends exactly at the floor: fully out of retention.
	rng, err := kernel.NewTimeRange(floor-7200e6, floor)
	require.NoError(t, err)
	var we *querydomain.WindowError
	require.ErrorAs(t, p.Check(querydomain.KindLogsCold, rng, testNow), &we)
	require.Equal(t, querydomain.CodeTimeRangeOutOfRetention, we.Code)
	require.Equal(t, floor, we.RetentionFromUS)

	// Ends one microsecond after the floor: partially retained, no error.
	rng2, err := kernel.NewTimeRange(floor-7200e6, floor+1)
	require.NoError(t, err)
	require.NoError(t, p.Check(querydomain.KindLogsCold, rng2, testNow))
}

// TestClampToRetention checks clamping of partially retained windows.
func TestClampToRetention(t *testing.T) {
	p := newPolicy(t, querydomain.WindowPolicyConfig{})
	floor := p.RetentionFromUS(testNow)
	nowUS := testNow.UnixMicro()

	tests := []struct {
		name      string
		rng       kernel.TimeRange
		wantFrom  int64
		wantClamp bool
		wantOK    bool
	}{
		{
			name:     "inside retention is untouched",
			rng:      kernel.MustTimeRange(nowUS-3600e6, nowUS),
			wantFrom: nowUS - 3600e6,
			wantOK:   true,
		},
		{
			name:     "partial overlap is clamped",
			rng:      kernel.MustTimeRange(floor-48*3600e6, nowUS),
			wantFrom: floor, wantClamp: true, wantOK: true,
		},
		{
			name:   "fully out of retention is rejected",
			rng:    kernel.MustTimeRange(floor-48*3600e6, floor-24*3600e6),
			wantOK: false,
		},
		{
			name:   "ending exactly at the floor is rejected",
			rng:    kernel.MustTimeRange(floor-48*3600e6, floor),
			wantOK: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out, clamped, ok := p.ClampToRetention(tc.rng, querydomain.KindLogsCold, testNow)
			require.Equal(t, tc.wantOK, ok)
			require.Equal(t, tc.wantClamp, clamped)
			if ok {
				require.Equal(t, tc.wantFrom, out.FromUS())
			}
		})
	}
}

// TestConfigurableWindows checks that the documented limits are configurable.
func TestConfigurableWindows(t *testing.T) {
	p := newPolicy(t, querydomain.WindowPolicyConfig{
		HotDays:          3,
		ColdDays:         30,
		HotMinLevel:      kernel.LevelError,
		HotKeywordWindow: time.Hour,
		TraceListWindow:  2 * 24 * time.Hour,
	})
	require.Equal(t, 3*24*time.Hour, p.HotWindow())
	require.Equal(t, 30, p.ColdDays())
	require.Equal(t, kernel.LevelError, p.HotMinLevel())

	// INFO is now a cold level, ERROR a hot one.
	require.Equal(t, querydomain.RouteCold, p.PlanLogs(querydomain.LogWindowRequest{LevelMin: kernel.LevelInfo, Services: 1}).Route)
	require.Equal(t, querydomain.RouteHot, p.PlanLogs(querydomain.LogWindowRequest{LevelMin: kernel.LevelError}).Route)
	require.Equal(t, time.Hour, p.MaxWindow(querydomain.KindLogsHotKeyword))
	require.Equal(t, 2*24*time.Hour, p.MaxWindow(querydomain.KindTraceList))
	require.Equal(t, testNow.UnixMicro()-30*querydomain.DayUS, p.RetentionFromUS(testNow))
}

func TestNewWindowPolicyValidation(t *testing.T) {
	tests := []struct {
		name string
		cfg  querydomain.WindowPolicyConfig
	}{
		{name: "negative hot days", cfg: querydomain.WindowPolicyConfig{HotDays: -1}},
		{name: "negative cold days", cfg: querydomain.WindowPolicyConfig{ColdDays: -1}},
		{name: "hot days above cold days", cfg: querydomain.WindowPolicyConfig{HotDays: 20, ColdDays: 10}},
		{name: "invalid hot min level", cfg: querydomain.WindowPolicyConfig{HotMinLevel: kernel.Level(7)}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := querydomain.NewWindowPolicy(tc.cfg)
			require.Error(t, err)
		})
	}

	p, err := querydomain.NewWindowPolicy(querydomain.WindowPolicyConfig{})
	require.NoError(t, err)
	def := querydomain.DefaultWindowPolicyConfig()
	require.Equal(t, def, p.Config())
	require.False(t, errors.Is(err, querydomain.ErrInvalidCursor))
}

// TestCheckRejectsOverflowingWindow is the HI-03 regression test: a span whose
// time.Duration representation overflows (and used to turn negative) must be
// rejected by the size limit, not accepted.
func TestCheckRejectsOverflowingWindow(t *testing.T) {
	p := newPolicy(t, querydomain.WindowPolicyConfig{})
	// from/to as sent by the repro (epoch milliseconds) converted to µs.
	rng := kernel.MustTimeRange(100_000_000_000_000, 18_467_440_737_095_000)
	require.Positive(t, rng.Size(), "Size must saturate positively")

	err := p.Check(querydomain.KindLogsHot, rng, testNow)
	var we *querydomain.WindowError
	require.ErrorAs(t, err, &we)
	require.Equal(t, querydomain.CodeTimeRangeTooLarge, we.Code)
	require.Equal(t, p.HotWindow(), we.MaxWindow)
}

// TestHotOnlyRetentionFloor covers HI-14: hot-only query families are bounded
// by hot_days, not by the full cold retention.
func TestHotOnlyRetentionFloor(t *testing.T) {
	p := newPolicy(t, querydomain.WindowPolicyConfig{HotDays: 7, ColdDays: 30})
	hotFloor := testNow.UnixMicro() - 7*querydomain.DayUS
	coldFloor := testNow.UnixMicro() - 30*querydomain.DayUS

	hotOnly := []querydomain.Kind{
		querydomain.KindLogsHot,
		querydomain.KindLogsHotKeyword,
		querydomain.KindLogsTraceIDHot,
		querydomain.KindTraceList,
	}
	for _, kind := range hotOnly {
		t.Run(kind.String()+" out of retention", func(t *testing.T) {
			rng := kernel.MustTimeRange(hotFloor-2*3600e6, hotFloor-3600e6)
			var we *querydomain.WindowError
			require.ErrorAs(t, p.Check(kind, rng, testNow), &we)
			require.Equal(t, querydomain.CodeTimeRangeOutOfRetention, we.Code)
			require.Equal(t, hotFloor, we.RetentionFromUS)

			out, clamped, ok := p.ClampToRetention(rng, kind, testNow)
			require.False(t, ok)
			require.False(t, clamped)
			require.True(t, out.IsZero())
		})
	}

	// A hot window that straddles the hot floor is clamped to it.
	rng := kernel.MustTimeRange(hotFloor-2*3600e6, hotFloor+2*3600e6)
	out, clamped, ok := p.ClampToRetention(rng, querydomain.KindLogsHot, testNow)
	require.True(t, ok)
	require.True(t, clamped)
	require.Equal(t, hotFloor, out.FromUS())

	// Cold families keep the full cold retention: the same window is inside it.
	require.NoError(t, p.Check(querydomain.KindLogsCold, rng, testNow))
	out, clamped, ok = p.ClampToRetention(rng, querydomain.KindLogsCold, testNow)
	require.True(t, ok)
	require.False(t, clamped)
	require.Equal(t, rng.FromUS(), out.FromUS())

	// A cold window older than hot_days but inside cold_days is still valid.
	coldRng := kernel.MustTimeRange(hotFloor-3600e6, hotFloor)
	require.NoError(t, p.Check(querydomain.KindLogsCold, coldRng, testNow))
	require.Equal(t, coldFloor, p.RetentionFromUS(testNow))
	require.Equal(t, hotFloor, p.RetentionFloorUS(querydomain.KindLogsHot, testNow))
}
