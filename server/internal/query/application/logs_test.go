package application

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// appNow is the fixed clock of the application tests.
var appNow = time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)

const testTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"

var nextTestRecordID int64 = 7280000000000001

// rec builds a log record with an increasing snowflake-like id.
func rec(tsUS int64, level kernel.Level, service, instance, msg string) loggingdomain.LogRecord {
	nextTestRecordID++
	return loggingdomain.LogRecord{
		ID:       kernel.RecordID(nextTestRecordID),
		TsUS:     tsUS,
		RecvUS:   tsUS + 10,
		Level:    level,
		Service:  service,
		Instance: instance,
		Msg:      msg,
	}
}

// win is a shorthand for kernel.MustTimeRange.
func win(fromUS, toUS int64) kernel.TimeRange { return kernel.MustTimeRange(fromUS, toUS) }

// usNow is appNow in epoch µs.
func usNow() int64 { return appNow.UnixMicro() }

type logsFixture struct {
	svc   *LogsService
	hot   *fakeHotLogs
	cold  *fakeColdLogs
	clock *kernel.FakeClock
}

func newLogsFixture(t *testing.T, hotRecs, coldRecs []loggingdomain.LogRecord) *logsFixture {
	t.Helper()
	clock := kernel.NewFakeClock(appNow)
	hot := newFakeHotLogs(hotRecs...)
	cold := newFakeColdLogs(coldRecs...)
	cfg := DefaultConfig()
	cfg.HotLogs = hot
	cfg.ColdLogs = cold
	cfg.CursorSecret = []byte("t12a-test-cursor-secret")
	cfg.Clock = clock
	svc, err := NewLogsService(cfg)
	require.NoError(t, err)
	return &logsFixture{svc: svc, hot: hot, cold: cold, clock: clock}
}

func (f *logsFixture) search(t *testing.T, req SearchLogsRequest) SearchLogsResponse {
	t.Helper()
	resp, err := f.svc.Search(context.Background(), req)
	require.NoError(t, err)
	return resp
}

func hasWarning(warnings []WarningCode, code WarningCode) bool {
	for _, w := range warnings {
		if w == code {
			return true
		}
	}
	return false
}

func itemIDs(resp SearchLogsResponse) []string {
	out := make([]string, len(resp.Items))
	for i := range resp.Items {
		out[i] = resp.Items[i].ID
	}
	return out
}

func TestSearchHotRoute(t *testing.T) {
	older := rec(usNow()-90*60e6, kernel.LevelWarn, "order-svc", "pod-1", "slow query")
	newer := rec(usNow()-70*60e6, kernel.LevelError, "order-svc", "pod-1", "timeout")
	f := newLogsFixture(t, []loggingdomain.LogRecord{older, newer}, nil)

	resp := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-24*3600e6, usNow()-3600e6),
		Services: []string{"order-svc"},
		LevelMin: kernel.LevelWarn,
	})
	require.Equal(t, "hot", resp.Stats.Path)
	require.Len(t, resp.Items, 2)
	require.Equal(t, []string{newer.ID.String(), older.ID.String()}, itemIDs(resp))
	require.Nil(t, resp.NextCursor)
	require.Empty(t, resp.Warnings)
	require.Nil(t, resp.RecentGap)
	require.False(t, resp.Window.Clamped)
	require.Equal(t, []WarningCode{}, resp.Warnings)
	require.Empty(t, f.cold.recordedSearches())

	queries := f.hot.recordedQueries()
	require.Len(t, queries, 1)
	require.Equal(t, kernel.LevelWarn, queries[0].LevelMin)
	require.Equal(t, []string{"order-svc"}, queries[0].Services)
	require.Equal(t, loggingdomain.OrderDesc, queries[0].Order)
}

func TestSearchColdRoute(t *testing.T) {
	oldest := rec(usNow()-100*60e6, kernel.LevelInfo, "order-svc", "pod-1", "request completed")
	newest := rec(usNow()-70*60e6, kernel.LevelDebug, "order-svc", "pod-1", "cache lookup")
	debugOnly := rec(usNow()-90*60e6, kernel.LevelDebug, "order-svc", "pod-1", "sql execute")
	f := newLogsFixture(t, nil, []loggingdomain.LogRecord{oldest, newest, debugOnly})
	f.cold.stats = kernel.ScanStats{ScannedSegments: 5, ScannedBytes: 4096, PrunedSegments: 2}

	resp := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-2*3600e6, usNow()-3600e6),
		Services: []string{"order-svc"},
		LevelMin: kernel.LevelDebug,
	})
	require.Equal(t, "cold", resp.Stats.Path)
	require.Len(t, resp.Items, 3)
	require.Equal(t, newest.ID.String(), resp.Items[0].ID)
	require.Equal(t, 5, resp.Stats.ScannedSegments)
	require.Equal(t, int64(4096), resp.Stats.ScannedBytes)
	require.Equal(t, 2, resp.Stats.PrunedSegments)
	// The window is an hour old: it does not touch the seal lag, so no hot
	// supplement and no recent_gap.
	require.Empty(t, resp.Warnings)
	require.Nil(t, resp.RecentGap)
	require.Empty(t, f.hot.recordedQueries())
	searches := f.cold.recordedSearches()
	require.Len(t, searches, 1)
	require.Equal(t, kernel.ScanBudget{MaxBytes: DefaultBudgetBytes, MaxSegments: DefaultBudgetSegments}, f.cold.budgets[0])
}

func TestSearchRecentGapHotSupplement(t *testing.T) {
	coldRec := rec(usNow()-8*60e6, kernel.LevelInfo, "order-svc", "pod-1", "request completed")
	hotRec := rec(usNow()-2*60e6, kernel.LevelError, "order-svc", "pod-1", "create order failed")
	f := newLogsFixture(t, []loggingdomain.LogRecord{hotRec}, []loggingdomain.LogRecord{coldRec})

	resp := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-10*60e6, usNow()-60e6),
		Services: []string{"order-svc"},
		LevelMin: kernel.LevelInfo,
	})
	require.Equal(t, "cold", resp.Stats.Path)
	require.True(t, hasWarning(resp.Warnings, WarningRecentGap))
	require.Len(t, resp.Items, 2)
	require.Equal(t, hotRec.ID.String(), resp.Items[0].ID, "recent hot WARN record is merged in")
	require.Equal(t, coldRec.ID.String(), resp.Items[1].ID)

	// The supplement is limited to [now-5min, to) and to hot levels.
	queries := f.hot.recordedQueries()
	require.Len(t, queries, 1)
	require.Equal(t, usNow()-5*60e6, queries[0].Range.FromUS())
	require.Equal(t, usNow()-60e6, queries[0].Range.ToUS())
	require.Equal(t, kernel.LevelWarn, queries[0].LevelMin)

	// The additive detail explains the interval that may be incomplete: the
	// lower bound is now-2*seal_lag (2*5min), the upper bound is the request end
	// and the level is the configured hot level.
	require.NotNil(t, resp.RecentGap)
	require.Equal(t, usNow()-10*60e6, resp.RecentGap.FromUS)
	require.Equal(t, usNow()-60e6, resp.RecentGap.ToUS)
	require.Equal(t, "WARN", resp.RecentGap.MinLevel)
}

func TestSearchRecentGapDetailBounds(t *testing.T) {
	f := newLogsFixture(t, nil, nil)

	// The request starts before now-2*seal_lag: the detail starts at now-2*lag.
	resp := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()),
		Services: []string{"order-svc"},
		LevelMin: kernel.LevelInfo,
	})
	require.True(t, hasWarning(resp.Warnings, WarningRecentGap))
	require.NotNil(t, resp.RecentGap)
	require.Equal(t, usNow()-10*60e6, resp.RecentGap.FromUS)
	require.Equal(t, usNow(), resp.RecentGap.ToUS, "to_us is capped at now")
	require.Equal(t, "WARN", resp.RecentGap.MinLevel)

	// A request entirely before the gap has neither the warning nor the detail.
	resp = f.search(t, SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-300e6),
		Services: []string{"order-svc"},
		LevelMin: kernel.LevelInfo,
	})
	require.False(t, hasWarning(resp.Warnings, WarningRecentGap))
	require.Nil(t, resp.RecentGap)

	// A hot-level query never carries the warning or the detail.
	resp = f.search(t, SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()),
		Services: []string{"order-svc"},
		LevelMin: kernel.LevelWarn,
	})
	require.False(t, hasWarning(resp.Warnings, WarningRecentGap))
	require.Nil(t, resp.RecentGap)
}

func TestSearchWindowPolicyRows(t *testing.T) {
	f := newLogsFixture(t, nil, nil)
	day := querydomain.DayUS
	to := usNow() - 3600e6
	// winOfSize returns a window of exactly size µs ending at to.
	winOfSize := func(size int64) kernel.TimeRange { return win(to-size, to) }

	ok := []struct {
		name string
		req  SearchLogsRequest
	}{
		{
			name: "hot WARN without q allows hot_days",
			req:  SearchLogsRequest{Range: winOfSize(15 * day), LevelMin: kernel.LevelWarn},
		},
		{
			name: "hot WARN with q allows 24h",
			req:  SearchLogsRequest{Range: winOfSize(24 * 3600e6), LevelMin: kernel.LevelError, Q: "timeout"},
		},
		{
			name: "cold with service allows 24h",
			req:  SearchLogsRequest{Range: winOfSize(24 * 3600e6), LevelMin: kernel.LevelInfo, Services: []string{"svc"}},
		},
		{
			name: "cold without service allows 6h",
			req:  SearchLogsRequest{Range: winOfSize(6 * 3600e6), LevelMin: kernel.LevelDebug},
		},
		{
			name: "trace_id with hot level allows hot_days",
			req:  SearchLogsRequest{Range: winOfSize(15 * day), LevelMin: kernel.LevelWarn, TraceID: testTraceID},
		},
		{
			name: "trace_id with cold level allows 24h",
			req:  SearchLogsRequest{Range: winOfSize(24 * 3600e6), LevelMin: kernel.LevelInfo, TraceID: testTraceID},
		},
	}
	for _, tc := range ok {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.svc.Search(context.Background(), tc.req)
			require.NoError(t, err)
		})
	}

	// One microsecond over each limit is rejected with the documented details.
	tooLarge := []struct {
		name    string
		req     SearchLogsRequest
		wantMax time.Duration
	}{
		{
			name:    "cold without service over 6h",
			req:     SearchLogsRequest{Range: winOfSize(6*3600e6 + 1), LevelMin: kernel.LevelInfo},
			wantMax: 6 * time.Hour,
		},
		{
			name:    "cold with service over 24h",
			req:     SearchLogsRequest{Range: winOfSize(24*3600e6 + 1), LevelMin: kernel.LevelInfo, Services: []string{"svc"}},
			wantMax: 24 * time.Hour,
		},
		{
			name:    "hot keyword over 24h",
			req:     SearchLogsRequest{Range: winOfSize(24*3600e6 + 1), LevelMin: kernel.LevelWarn, Q: "timeout"},
			wantMax: 24 * time.Hour,
		},
		{
			name:    "hot without keyword over 15d",
			req:     SearchLogsRequest{Range: winOfSize(15*day + 1), LevelMin: kernel.LevelWarn},
			wantMax: 15 * 24 * time.Hour,
		},
		{
			name:    "trace_id hot level over 15d",
			req:     SearchLogsRequest{Range: winOfSize(15*day + 1), LevelMin: kernel.LevelError, TraceID: testTraceID},
			wantMax: 15 * 24 * time.Hour,
		},
	}
	for _, tc := range tooLarge {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.svc.Search(context.Background(), tc.req)
			var we *querydomain.WindowError
			require.ErrorAs(t, err, &we)
			require.Equal(t, querydomain.CodeTimeRangeTooLarge, we.Code)
			require.Equal(t, tc.wantMax, we.MaxWindow)
		})
	}
}

func TestSearchMixRouteMergeAndPaging(t *testing.T) {
	traceID := kernel.TraceID(testTraceID)
	a := rec(usNow()-30*60e6, kernel.LevelWarn, "order-svc", "pod-1", "step a")
	b := rec(usNow()-20*60e6, kernel.LevelInfo, "order-svc", "pod-1", "step b")
	c := rec(usNow()-10*60e6, kernel.LevelError, "order-svc", "pod-1", "step c")
	d := rec(usNow()-5*60e6, kernel.LevelInfo, "order-svc", "pod-1", "step d")
	for _, r := range []*loggingdomain.LogRecord{&a, &b, &c, &d} {
		r.TraceID = traceID
	}
	duplicate := a // crash-replay copy of a cold record already in the hot table
	f := newLogsFixture(t, []loggingdomain.LogRecord{a, c}, []loggingdomain.LogRecord{duplicate, b, d})
	f.cold.stats = kernel.ScanStats{ScannedSegments: 7, ScannedBytes: 1234, PrunedSegments: 3}

	req := SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6),
		TraceID:  testTraceID,
		LevelMin: kernel.LevelDebug,
		Limit:    4,
	}
	resp := f.search(t, req)
	require.Equal(t, "mixed", resp.Stats.Path)
	require.Equal(t, 7, resp.Stats.ScannedSegments)
	require.Equal(t, int64(1234), resp.Stats.ScannedBytes)
	require.Equal(t, 3, resp.Stats.PrunedSegments)
	require.Equal(t, []string{d.ID.String(), c.ID.String(), b.ID.String(), a.ID.String()}, itemIDs(resp))
	require.Nil(t, resp.NextCursor, "all merged rows fit in one page")

	// Page 1 of 2 + page 2 keep the first window even though now moves.
	req.Limit = 2
	first := f.search(t, req)
	require.Equal(t, []string{d.ID.String(), c.ID.String()}, itemIDs(first))
	require.NotNil(t, first.NextCursor)

	f.clock.Advance(5 * time.Minute)
	second := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6), // a different window would be ignored
		TraceID:  testTraceID,
		LevelMin: kernel.LevelDebug,
		Limit:    2,
		Cursor:   *first.NextCursor,
	})
	require.Equal(t, []string{b.ID.String(), a.ID.String()}, itemIDs(second))
	require.Nil(t, second.NextCursor)
	require.Equal(t, first.Window.FromUS, second.Window.FromUS)
	require.Equal(t, first.Window.ToUS, second.Window.ToUS)

	// Ascending order merges both legs in the opposite direction.
	asc := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6),
		TraceID:  testTraceID,
		LevelMin: kernel.LevelDebug,
		Order:    "asc",
		Limit:    3,
	})
	require.Equal(t, []string{a.ID.String(), b.ID.String(), c.ID.String()}, itemIDs(asc))
	require.NotNil(t, asc.NextCursor)

	// Both legs of page 2 received the cursor position and the cursor window.
	searches := f.cold.recordedSearches()
	require.Len(t, searches, 4) // "all in one page" + 2 pages + 1 asc page
	var cursorSearch *loggingdomain.LogQuery
	for i := range searches {
		if searches[i].After != nil {
			cursorSearch = &searches[i]
			break
		}
	}
	require.NotNil(t, cursorSearch)
	require.Equal(t, c.TsUS, cursorSearch.After.TsUS)
	require.Equal(t, c.ID, cursorSearch.After.ID)
	require.Equal(t, first.Window.FromUS, cursorSearch.Range.FromUS())
	require.Equal(t, first.Window.ToUS, cursorSearch.Range.ToUS())
}

func TestSearchCursorValidation(t *testing.T) {
	r1 := rec(usNow()-20*60e6, kernel.LevelWarn, "svc-a", "pod-1", "one")
	r2 := rec(usNow()-10*60e6, kernel.LevelWarn, "svc-b", "pod-2", "two")
	f := newLogsFixture(t, []loggingdomain.LogRecord{r1, r2}, nil)

	req := SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6),
		Services: []string{"svc-a", "svc-b"},
		LevelMin: kernel.LevelWarn,
		Limit:    1,
	}
	first := f.search(t, req)
	require.NotNil(t, first.NextCursor)

	// Reordering the services does not change the fingerprint.
	req.Services = []string{"svc-b", "svc-a"}
	req.Cursor = *first.NextCursor
	second := f.search(t, req)
	require.Len(t, second.Items, 1)
	require.Equal(t, r1.ID.String(), second.Items[0].ID)

	// Another filter is rejected.
	req.Instance = "pod-1"
	_, err := f.svc.Search(context.Background(), req)
	require.ErrorIs(t, err, ErrInvalidCursor)

	// Tampered / expired cursors are rejected.
	req.Instance = ""
	req.Cursor = *first.NextCursor + "x"
	_, err = f.svc.Search(context.Background(), req)
	require.ErrorIs(t, err, ErrInvalidCursor)

	req.Cursor = ""
	f.clock.Advance(16 * time.Minute)
	req.Cursor = *first.NextCursor
	_, err = f.svc.Search(context.Background(), req)
	require.ErrorIs(t, err, ErrInvalidCursor)
}

func TestSearchRetentionClampAndOutOfRetention(t *testing.T) {
	f := newLogsFixture(t, nil, nil)
	floor := usNow() - 180*querydomain.DayUS

	resp := f.search(t, SearchLogsRequest{
		Range:    win(floor-2*3600e6, floor+2*3600e6),
		Services: []string{"svc"},
		LevelMin: kernel.LevelInfo,
	})
	require.True(t, resp.Window.Clamped)
	require.Equal(t, floor, resp.Window.FromUS)
	require.True(t, hasWarning(resp.Warnings, WarningWindowClamped))
	searches := f.cold.recordedSearches()
	require.Len(t, searches, 1)
	require.Equal(t, floor, searches[0].Range.FromUS())

	_, err := f.svc.Search(context.Background(), SearchLogsRequest{
		Range:    win(usNow()-200*querydomain.DayUS, usNow()-199*querydomain.DayUS),
		Services: []string{"svc"},
		LevelMin: kernel.LevelInfo,
	})
	var we *querydomain.WindowError
	require.ErrorAs(t, err, &we)
	require.Equal(t, querydomain.CodeTimeRangeOutOfRetention, we.Code)
	require.Equal(t, floor, we.RetentionFromUS)
}

func TestSearchBudgetAndTruncation(t *testing.T) {
	budgetErr := &kernel.BudgetExceededError{
		EstimatedBytes:    9 << 30,
		EstimatedSegments: 9000,
		Budget:            kernel.ScanBudget{MaxBytes: DefaultBudgetBytes, MaxSegments: DefaultBudgetSegments},
	}
	f := newLogsFixture(t, nil, nil)
	f.cold.err = budgetErr
	_, err := f.svc.Search(context.Background(), SearchLogsRequest{
		Range:    win(usNow()-2*3600e6, usNow()-3600e6),
		Services: []string{"svc"},
		LevelMin: kernel.LevelInfo,
	})
	var be *kernel.BudgetExceededError
	require.ErrorAs(t, err, &be)
	require.Equal(t, budgetErr.EstimatedBytes, be.EstimatedBytes)

	f = newLogsFixture(t, nil, nil)
	f.cold.stats = kernel.ScanStats{Truncated: true, ScannedSegments: 12}
	resp := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-2*3600e6, usNow()-3600e6),
		Services: []string{"svc"},
		LevelMin: kernel.LevelInfo,
	})
	require.True(t, resp.Stats.ScanTruncated)
	require.True(t, hasWarning(resp.Warnings, WarningScanTruncated))
}

func TestSearchPartialFailure(t *testing.T) {
	hotRec := rec(usNow()-10*60e6, kernel.LevelError, "svc", "pod-1", "boom")
	hotRec.TraceID = kernel.TraceID(testTraceID)
	f := newLogsFixture(t, []loggingdomain.LogRecord{hotRec}, nil)
	f.cold.err = errors.New("s3 unavailable")

	resp := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6),
		TraceID:  testTraceID,
		LevelMin: kernel.LevelWarn,
	})
	require.Equal(t, "mixed", resp.Stats.Path)
	require.Len(t, resp.Items, 1)
	require.Equal(t, hotRec.ID.String(), resp.Items[0].ID)
	require.True(t, hasWarning(resp.Warnings, WarningColdUnavailable))

	// The degraded answer honours the requested limit: the legs are queried with
	// limit+1 (to detect "has more"), the surplus row must not leak out.
	hotRecs := make([]loggingdomain.LogRecord, 0, 5)
	for i := 0; i < 5; i++ {
		r := rec(usNow()-int64(10+i)*60e6, kernel.LevelError, "svc", "pod-1", "boom")
		r.TraceID = kernel.TraceID(testTraceID)
		hotRecs = append(hotRecs, r)
	}
	f = newLogsFixture(t, hotRecs, nil)
	f.cold.err = errors.New("s3 unavailable")
	resp = f.search(t, SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6),
		TraceID:  testTraceID,
		LevelMin: kernel.LevelWarn,
		Limit:    2,
	})
	require.Len(t, resp.Items, 2, "limit is honoured on the degraded (hot only) path")
	require.NotNil(t, resp.NextCursor)

	// A failing hot leg is fatal for a mixed query.
	f = newLogsFixture(t, nil, nil)
	f.hot.errQuery = errors.New("mysql down")
	_, err := f.svc.Search(context.Background(), SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6),
		TraceID:  testTraceID,
		LevelMin: kernel.LevelWarn,
	})
	require.ErrorIs(t, err, ErrUnavailable)

	// So is a budget rejection from the cold leg.
	f = newLogsFixture(t, nil, nil)
	f.cold.err = &kernel.BudgetExceededError{EstimatedBytes: 1, EstimatedSegments: 1}
	_, err = f.svc.Search(context.Background(), SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6),
		TraceID:  testTraceID,
		LevelMin: kernel.LevelWarn,
	})
	var be *kernel.BudgetExceededError
	require.ErrorAs(t, err, &be)

	// Q2: a busy process-wide read gate is not a degraded cold leg. The cold path
	// was never read, so a hot-only answer would silently hide the gap: the query
	// must fail with the retryable 429 QUERY_BUSY instead.
	f = newLogsFixture(t, []loggingdomain.LogRecord{hotRec}, nil)
	f.cold.err = fmt.Errorf("segread: acquire query share: %w", segread.ErrGateBusy)
	_, err = f.svc.Search(context.Background(), SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6),
		TraceID:  testTraceID,
		LevelMin: kernel.LevelWarn,
	})
	require.ErrorIs(t, err, ErrQueryBusy)
	require.NotErrorIs(t, err, ErrUnavailable, "a busy gate is retryable, not a backend outage")
}

func TestSearchContainsWithService(t *testing.T) {
	f := newLogsFixture(t, nil, nil)
	// A contains: query is only allowed once a service filter bounds the scan;
	// with one it takes the normal cold path (empty here).
	resp := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-2*3600e6, usNow()-3600e6),
		Services: []string{"order-svc"},
		Q:        "contains:timeout",
	})
	require.Equal(t, "cold", resp.Stats.Path)
	require.Len(t, f.cold.recordedSearches(), 1)
}

func TestSearchInvalidRequests(t *testing.T) {
	f := newLogsFixture(t, nil, nil)
	tests := []struct {
		name string
		req  SearchLogsRequest
		want error
	}{
		{
			name: "missing range",
			req:  SearchLogsRequest{Services: []string{"svc"}},
			want: kernel.ErrTimeRangeRequired,
		},
		{
			name: "too many services",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), Services: make([]string, 11)},
			want: ErrInvalidRequest,
		},
		{
			name: "empty service",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), Services: []string{" "}},
			want: ErrInvalidRequest,
		},
		{
			name: "invalid level",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), LevelMin: kernel.Level(7)},
			want: ErrInvalidRequest,
		},
		{
			name: "unbalanced keyword quote",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), Q: `"unterminated`},
			want: ErrInvalidRequest,
		},
		{
			name: "negative-only keyword query",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), Q: "-timeout"},
			want: ErrInvalidRequest,
		},
		{
			name: "contains needs a service",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), Q: "contains:timeout"},
			want: ErrServiceRequired,
		},
		{
			name: "invalid trace id",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), TraceID: "not-a-trace"},
			want: ErrInvalidRequest,
		},
		{
			name: "span without trace",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), SpanID: "00f067aa0ba902b7"},
			want: ErrInvalidRequest,
		},
		{
			name: "invalid order",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), Order: "sideways"},
			want: ErrInvalidRequest,
		},
		{
			name: "limit too large",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), Limit: 1001},
			want: ErrInvalidRequest,
		},
		{
			name: "negative limit",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), Limit: -1},
			want: ErrInvalidRequest,
		},
		{
			name: "garbage cursor",
			req:  SearchLogsRequest{Range: win(usNow()-3600e6, usNow()), Cursor: "garbage"},
			want: ErrInvalidCursor,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.svc.Search(context.Background(), tc.req)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestGetByID(t *testing.T) {
	hotRec := rec(usNow()-10*60e6, kernel.LevelError, "svc", "pod-1", "hot record")
	coldRec := rec(usNow()-2*3600e6, kernel.LevelInfo, "svc", "pod-1", "cold record")
	f := newLogsFixture(t, []loggingdomain.LogRecord{hotRec}, []loggingdomain.LogRecord{coldRec})
	ctx := context.Background()

	got, err := f.svc.GetByID(ctx, hotRec.ID, "", 0)
	require.NoError(t, err)
	require.Equal(t, hotRec.ID.String(), got.ID)
	require.Equal(t, "ERROR", got.Level)

	// Cold record: hints are required.
	_, err = f.svc.GetByID(ctx, coldRec.ID, "", 0)
	require.ErrorIs(t, err, ErrHintRequired)
	require.Contains(t, err.Error(), "service and ts_us")

	_, err = f.svc.GetByID(ctx, coldRec.ID, "svc", 0)
	require.ErrorIs(t, err, ErrHintRequired)

	got, err = f.svc.GetByID(ctx, coldRec.ID, "svc", coldRec.TsUS)
	require.NoError(t, err)
	require.Equal(t, coldRec.ID.String(), got.ID)
	require.Equal(t, "INFO", got.Level)

	// Unknown id with hints: 404.
	_, err = f.svc.GetByID(ctx, kernel.RecordID(999999999), "svc", coldRec.TsUS)
	require.ErrorIs(t, err, ErrNotFound)
	require.ErrorIs(t, err, loggingdomain.ErrNotFound)

	// Unknown id without hints: the UI is asked for the hints.
	_, err = f.svc.GetByID(ctx, kernel.RecordID(999999999), "", 0)
	require.ErrorIs(t, err, ErrHintRequired)

	// Invalid id and hot backend failure.
	_, err = f.svc.GetByID(ctx, 0, "svc", 1)
	require.ErrorIs(t, err, ErrInvalidRequest)
	f.hot.errGet = errors.New("mysql down")
	_, err = f.svc.GetByID(ctx, hotRec.ID, "", 0)
	require.ErrorIs(t, err, ErrUnavailable)
}

func TestContext(t *testing.T) {
	anchor := rec(usNow()-3600e6, kernel.LevelError, "svc", "pod-1", "anchor")
	older1 := rec(usNow()-3700e6, kernel.LevelInfo, "svc", "pod-1", "older 1")
	older2 := rec(usNow()-3650e6, kernel.LevelInfo, "svc", "pod-1", "older 2")
	newer1 := rec(usNow()-3550e6, kernel.LevelInfo, "svc", "pod-1", "newer 1")
	newer2 := rec(usNow()-3500e6, kernel.LevelInfo, "svc", "pod-1", "newer 2")
	otherInstance := rec(usNow()-3555e6, kernel.LevelInfo, "svc", "pod-2", "other instance")
	otherService := rec(usNow()-3556e6, kernel.LevelInfo, "other-svc", "pod-1", "other service")
	anchor.TraceID = kernel.TraceID(testTraceID)
	traced := rec(usNow()-3557e6, kernel.LevelInfo, "other-svc", "pod-9", "same trace")
	traced.TraceID = kernel.TraceID(testTraceID)

	all := []loggingdomain.LogRecord{older1, older2, newer1, newer2, otherInstance, otherService, traced}
	f := newLogsFixture(t, []loggingdomain.LogRecord{anchor}, all)
	ctx := context.Background()

	resp, err := f.svc.Context(ctx, LogContextRequest{ID: anchor.ID, Before: 2, After: 2})
	require.NoError(t, err)
	require.Equal(t, anchor.ID.String(), resp.AnchorID)
	require.Equal(t, ScopeInstance, resp.Scope)
	require.Equal(t, anchor.TsUS-5*60e6, resp.Window.FromUS)
	require.Equal(t, anchor.TsUS+5*60e6+1, resp.Window.ToUS)
	require.Equal(t, []string{
		older1.ID.String(), older2.ID.String(), anchor.ID.String(), newer1.ID.String(), newer2.ID.String(),
	}, itemIDs2(resp))

	// service scope includes the sibling instance but not another service.
	resp, err = f.svc.Context(ctx, LogContextRequest{ID: anchor.ID, Before: 5, After: 5, Scope: ScopeService})
	require.NoError(t, err)
	require.Equal(t, ScopeService, resp.Scope)
	require.Contains(t, itemIDs2(resp), otherInstance.ID.String())
	require.NotContains(t, itemIDs2(resp), otherService.ID.String())

	// trace scope follows the trace id across services and instances.
	resp, err = f.svc.Context(ctx, LogContextRequest{ID: anchor.ID, Before: 5, After: 5, Scope: ScopeTrace})
	require.NoError(t, err)
	require.Contains(t, itemIDs2(resp), traced.ID.String())
	require.NotContains(t, itemIDs2(resp), otherInstance.ID.String())

	// The anchor is excluded from both legs and appears exactly once.
	require.Equal(t, 1, countID(resp, anchor.ID.String()))

	// before/after limits are honoured.
	resp, err = f.svc.Context(ctx, LogContextRequest{ID: anchor.ID, Before: 1, After: 1})
	require.NoError(t, err)
	require.Equal(t, []string{older2.ID.String(), anchor.ID.String(), newer1.ID.String()}, itemIDs2(resp))

	// Errors.
	_, err = f.svc.Context(ctx, LogContextRequest{ID: anchor.ID, Scope: "galaxy"})
	require.ErrorIs(t, err, ErrInvalidRequest)
	_, err = f.svc.Context(ctx, LogContextRequest{ID: anchor.ID, Before: 201})
	require.ErrorIs(t, err, ErrInvalidRequest)
	_, err = f.svc.Context(ctx, LogContextRequest{ID: 0})
	require.ErrorIs(t, err, ErrInvalidRequest)

	noTrace := rec(usNow()-3600e6, kernel.LevelError, "svc", "pod-1", "no trace")
	f2 := newLogsFixture(t, []loggingdomain.LogRecord{noTrace}, nil)
	_, err = f2.svc.Context(ctx, LogContextRequest{ID: noTrace.ID, Scope: ScopeTrace})
	require.ErrorIs(t, err, ErrInvalidRequest)

	// Cold anchor without hints.
	coldAnchor := rec(usNow()-3600e6, kernel.LevelInfo, "svc", "pod-1", "cold anchor")
	f3 := newLogsFixture(t, nil, []loggingdomain.LogRecord{coldAnchor})
	_, err = f3.svc.Context(ctx, LogContextRequest{ID: coldAnchor.ID})
	require.ErrorIs(t, err, ErrHintRequired)
}

func itemIDs2(resp LogContextResponse) []string {
	out := make([]string, len(resp.Items))
	for i := range resp.Items {
		out[i] = resp.Items[i].ID
	}
	return out
}

func countID(resp LogContextResponse, id string) int {
	n := 0
	for _, it := range resp.Items {
		if it.ID == id {
			n++
		}
	}
	return n
}

// K-03: a bounded hot keyword scan that found nothing yet must still hand out a
// cursor (it resumes at the scan frontier), so the client can page through a
// sparse match instead of hitting an empty dead end.
func TestSearchKeywordScanResumesThroughACursor(t *testing.T) {
	frontier := loggingdomain.LogPosition{TsUS: usNow() - 30*60e6, ID: 4242}
	hit := rec(usNow()-40*60e6, kernel.LevelError, "svc", "pod-1", "request timeout")
	f := newLogsFixture(t, nil, nil)
	var afters []*loggingdomain.LogPosition
	f.hot.queryFn = func(_ context.Context, q loggingdomain.LogQuery) (loggingdomain.LogPage, error) {
		afters = append(afters, q.After)
		if q.After == nil {
			return loggingdomain.LogPage{HasMore: true, ScanTruncated: true, ResumeAfter: &frontier}, nil
		}
		return loggingdomain.LogPage{Items: []loggingdomain.LogRecord{hit}}, nil
	}
	req := SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6),
		Services: []string{"svc"},
		LevelMin: kernel.LevelWarn,
		Q:        "timeout",
	}
	first := f.search(t, req)
	require.Empty(t, first.Items)
	require.True(t, first.Stats.ScanTruncated)
	require.True(t, hasWarning(first.Warnings, WarningScanTruncated))
	require.NotNil(t, first.NextCursor, "an empty truncated page still pages on")

	req.Cursor = *first.NextCursor
	second := f.search(t, req)
	require.Len(t, second.Items, 1)
	require.Equal(t, hit.ID.String(), second.Items[0].ID)
	require.Len(t, afters, 2)
	require.NotNil(t, afters[1], "the second page continues after the frontier")
	require.Equal(t, frontier.TsUS, afters[1].TsUS)
	require.Equal(t, frontier.ID, afters[1].ID)
}

// TestSearchMixedBothLegsFailIsUnavailable covers HI-03's sibling: when both
// legs of a mixed query fail the answer is a backend failure (503), not an
// internal error, while a context timeout/cancel still stays a timeout.
func TestSearchMixedBothLegsFailIsUnavailable(t *testing.T) {
	ctx := context.Background()
	req := SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6),
		TraceID:  testTraceID,
		LevelMin: kernel.LevelWarn,
	}

	f := newLogsFixture(t, nil, nil)
	f.hot.errQuery = errors.New("mysql down")
	f.cold.err = errors.New("s3 down")
	_, err := f.svc.Search(ctx, req)
	require.ErrorIs(t, err, ErrUnavailable)
	require.NotErrorIs(t, err, context.DeadlineExceeded)

	// A deadline on either leg must keep mapping to QUERY_TIMEOUT (504).
	f = newLogsFixture(t, nil, nil)
	f.hot.errQuery = fmt.Errorf("hot scan: %w", context.DeadlineExceeded)
	f.cold.err = errors.New("s3 down")
	_, err = f.svc.Search(ctx, req)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	f = newLogsFixture(t, nil, nil)
	f.hot.errQuery = errors.New("mysql down")
	f.cold.err = context.Canceled
	_, err = f.svc.Search(ctx, req)
	require.ErrorIs(t, err, context.Canceled)
}

// TestSearchHotRetentionFloor covers HI-14: a WARN+ (hot-only) window older than
// hot_days is rejected instead of silently returning an empty page, and a
// partially older window is clamped to now - hot_days.
func TestSearchHotRetentionFloor(t *testing.T) {
	f := newLogsFixture(t, nil, nil)
	hotFloor := usNow() - 15*querydomain.DayUS

	_, err := f.svc.Search(context.Background(), SearchLogsRequest{
		Range:    win(hotFloor-2*3600e6, hotFloor-3600e6),
		LevelMin: kernel.LevelWarn,
	})
	var we *querydomain.WindowError
	require.ErrorAs(t, err, &we)
	require.Equal(t, querydomain.CodeTimeRangeOutOfRetention, we.Code)
	require.Equal(t, hotFloor, we.RetentionFromUS)

	resp := f.search(t, SearchLogsRequest{
		Range:    win(hotFloor-3600e6, hotFloor+3600e6),
		LevelMin: kernel.LevelWarn,
	})
	require.True(t, resp.Window.Clamped)
	require.Equal(t, hotFloor, resp.Window.FromUS)
	require.True(t, hasWarning(resp.Warnings, WarningWindowClamped))
	queries := f.hot.recordedQueries()
	require.Len(t, queries, 1)
	require.Equal(t, hotFloor, queries[0].Range.FromUS())
}
