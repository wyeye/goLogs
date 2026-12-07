package application

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/segread"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// traceSpan builds a span of testTraceID.
func traceSpan(id, parent kernel.SpanID, service, instance, name string, startUS, durationUS int64) tracingdomain.Span {
	return tracingdomain.Span{
		TraceID:      kernel.TraceID(testTraceID),
		SpanID:       id,
		ParentSpanID: parent,
		Service:      service,
		Instance:     instance,
		Name:         name,
		Kind:         tracingdomain.KindServer,
		StartUS:      startUS,
		DurationUS:   durationUS,
		Status:       tracingdomain.StatusOK,
	}
}

type traceFixture struct {
	svc   *TraceService
	hot   *fakeHotSpans
	cold  *fakeColdSpans
	clock *kernel.FakeClock
}

func newTraceFixture(t *testing.T, hotSpans, coldSpans []tracingdomain.Span) *traceFixture {
	t.Helper()
	clock := kernel.NewFakeClock(appNow)
	cfg := DefaultConfig()
	cfg.HotSpans = newFakeHotSpans(hotSpans...)
	cfg.ColdSpans = newFakeColdSpans(coldSpans...)
	cfg.CursorSecret = []byte("t12a-test-cursor-secret")
	cfg.Clock = clock
	svc, err := NewTraceService(cfg)
	require.NoError(t, err)
	return &traceFixture{svc: svc, hot: cfg.HotSpans.(*fakeHotSpans), cold: cfg.ColdSpans.(*fakeColdSpans), clock: clock}
}

func TestTraceListPagination(t *testing.T) {
	newest := traceSpan("0000000000000001", "", "gateway", "pod-1", "POST /orders", usNow()-10*60e6, 500)
	middle := traceSpan("0000000000000002", "", "order-svc", "pod-1", "GET /orders", usNow()-20*60e6, 800)
	oldest := traceSpan("0000000000000003", "", "pay-svc", "pod-1", "POST /pay", usNow()-30*60e6, 300)
	newest.TraceID = "11111111111111111111111111111111"
	middle.TraceID = "22222222222222222222222222222222"
	oldest.TraceID = "33333333333333333333333333333333"
	f := newTraceFixture(t, []tracingdomain.Span{newest, middle, oldest}, nil)

	window := win(usNow()-3600e6, usNow()-60e6)
	first, err := f.svc.List(context.Background(), ListTracesRequest{Range: window, Limit: 2})
	require.NoError(t, err)
	require.Equal(t, "hot", first.Stats.Path)
	require.Len(t, first.Items, 2)
	require.Equal(t, string(newest.TraceID), first.Items[0].TraceID)
	require.Equal(t, string(middle.TraceID), first.Items[1].TraceID)
	require.Equal(t, "gateway", first.Items[0].RootService)
	require.Equal(t, "POST /orders", first.Items[0].RootName)
	require.Equal(t, "OK", first.Items[0].Status)
	require.NotNil(t, first.NextCursor)
	require.Empty(t, first.Warnings)

	// The cursor keeps the first window even though now moved.
	f.clock.Advance(5 * time.Minute)
	second, err := f.svc.List(context.Background(), ListTracesRequest{
		Range:  win(usNow()-7200e6, usNow()-60e6),
		Limit:  2,
		Cursor: *first.NextCursor,
	})
	require.NoError(t, err)
	require.Len(t, second.Items, 1)
	require.Equal(t, string(oldest.TraceID), second.Items[0].TraceID)
	require.Nil(t, second.NextCursor)
	require.Equal(t, first.Window, second.Window)

	// A different filter set is rejected.
	_, err = f.svc.List(context.Background(), ListTracesRequest{
		Range:  window,
		Limit:  2,
		Status: "ERROR",
		Cursor: *first.NextCursor,
	})
	require.ErrorIs(t, err, ErrInvalidCursor)

	// duration_desc sorts by duration and pages on (duration, trace_id).
	longest := traceSpan("0000000000000004", "", "gateway", "pod-1", "long", usNow()-40*60e6, 5000)
	f.hot.spans = append(f.hot.spans, longest)
	byDuration, err := f.svc.List(context.Background(), ListTracesRequest{
		Range: window, Sort: "duration_desc", Limit: 2,
	})
	require.NoError(t, err)
	require.Len(t, byDuration.Items, 2)
	require.Equal(t, string(longest.TraceID), byDuration.Items[0].TraceID)
	require.Equal(t, string(middle.TraceID), byDuration.Items[1].TraceID)
	require.NotNil(t, byDuration.NextCursor)
	next, err := f.svc.List(context.Background(), ListTracesRequest{
		Range: window, Sort: "duration_desc", Limit: 2, Cursor: *byDuration.NextCursor,
	})
	require.NoError(t, err)
	require.Len(t, next.Items, 2)
	require.Equal(t, string(newest.TraceID), next.Items[0].TraceID)
	require.Equal(t, string(oldest.TraceID), next.Items[1].TraceID)
}

func TestTraceListFilters(t *testing.T) {
	root := traceSpan("0000000000000001", "", "gateway", "pod-1", "POST /orders", usNow()-10*60e6, 500_000)
	root.Status = tracingdomain.StatusError
	child := traceSpan("0000000000000002", "0000000000000001", "order-svc", "pod-1", "db", usNow()-10*60e6+100, 100)
	f := newTraceFixture(t, []tracingdomain.Span{root, child}, nil)
	window := win(usNow()-3600e6, usNow()-60e6)
	ctx := context.Background()

	resp, err := f.svc.List(ctx, ListTracesRequest{Range: window, Services: []string{"gateway"}, Name: "POST", Status: "ERROR", MinDurationMS: 1})
	require.NoError(t, err)
	require.Len(t, resp.Items, 1)
	require.Equal(t, "ERROR", resp.Items[0].Status)

	// Non-matching filters return an empty list, not an error.
	resp, err = f.svc.List(ctx, ListTracesRequest{Range: window, Services: []string{"nope"}})
	require.NoError(t, err)
	require.Empty(t, resp.Items)
	require.Nil(t, resp.NextCursor)

	// Only root spans are listed.
	resp, err = f.svc.List(ctx, ListTracesRequest{Range: window, Services: []string{"order-svc"}})
	require.NoError(t, err)
	require.Empty(t, resp.Items)
}

func TestTraceListWindowAndValidation(t *testing.T) {
	f := newTraceFixture(t, nil, nil)
	to := usNow() - 3600e6
	// Exactly 7d is allowed, 7d+1µs is not.
	_, err := f.svc.List(context.Background(), ListTracesRequest{Range: win(to-7*24*3600e6, to)})
	require.NoError(t, err)
	_, err = f.svc.List(context.Background(), ListTracesRequest{Range: win(to-7*24*3600e6-1, to)})
	var we *querydomain.WindowError
	require.ErrorAs(t, err, &we)
	require.Equal(t, querydomain.CodeTimeRangeTooLarge, we.Code)

	// Retention clamping and out-of-retention: the trace list is hot-only, so
	// its floor is hot_days (15d), not cold_days.
	floor := usNow() - 15*querydomain.DayUS
	resp, err := f.svc.List(context.Background(), ListTracesRequest{Range: win(floor-3600e6, floor+3600e6)})
	require.NoError(t, err)
	require.True(t, resp.Window.Clamped)
	require.Equal(t, floor, resp.Window.FromUS)
	require.True(t, hasWarning(resp.Warnings, WarningWindowClamped))

	_, err = f.svc.List(context.Background(), ListTracesRequest{
		Range: win(usNow()-20*querydomain.DayUS, usNow()-19*querydomain.DayUS),
	})
	require.ErrorAs(t, err, &we)
	require.Equal(t, querydomain.CodeTimeRangeOutOfRetention, we.Code)
	require.Equal(t, floor, we.RetentionFromUS)

	_, err = f.svc.List(context.Background(), ListTracesRequest{
		Range: win(usNow()-200*querydomain.DayUS, usNow()-199*querydomain.DayUS),
	})
	require.ErrorAs(t, err, &we)
	require.Equal(t, querydomain.CodeTimeRangeOutOfRetention, we.Code)

	_, err = f.svc.List(context.Background(), ListTracesRequest{})
	require.ErrorIs(t, err, kernel.ErrTimeRangeRequired)

	invalid := []ListTracesRequest{
		{Range: win(usNow()-3600e6, usNow()), Status: "MAYBE"},
		{Range: win(usNow()-3600e6, usNow()), Sort: "random"},
		{Range: win(usNow()-3600e6, usNow()), Limit: 1001},
		{Range: win(usNow()-3600e6, usNow()), MinDurationMS: -1},
		{Range: win(usNow()-3600e6, usNow()), Services: []string{""}},
	}
	for i, req := range invalid {
		_, err := f.svc.List(context.Background(), req)
		require.ErrorIs(t, err, ErrInvalidRequest, "case %d", i)
	}
}

func TestTraceDetailMergeAndAssemble(t *testing.T) {
	start := usNow() - 30*60e6
	root := traceSpan("0000000000000001", "", "gateway", "pod-1", "POST /orders", start, 1000)
	a := traceSpan("0000000000000002", "0000000000000001", "order-svc", "pod-1", "db.query", start+100, 400)
	b := traceSpan("0000000000000003", "0000000000000001", "pay-svc", "pod-1", "charge", start+500, 300)
	dupA := a
	dupA.DurationUS = 999 // the hot copy must win
	orphan := traceSpan("0000000000000004", "ffffffffffffffff", "search-svc", "pod-2", "lost child", start+600, 50)
	orphan.Status = tracingdomain.StatusError

	f := newTraceFixture(t, []tracingdomain.Span{root, a}, []tracingdomain.Span{dupA, b, orphan})
	f.cold.stats = kernel.ScanStats{ScannedSegments: 4, ScannedBytes: 900}

	resp, err := f.svc.Detail(context.Background(), kernel.TraceID(testTraceID), win(usNow()-3600e6, usNow()))
	require.NoError(t, err)
	require.Equal(t, testTraceID, resp.TraceID)
	require.Equal(t, 4, resp.SpanCount, "duplicate (trace,span) collapses")
	require.Equal(t, "mixed", resp.Stats.Path)
	require.Equal(t, 5, resp.Stats.ScannedSegments, "cold segments + hot")
	require.True(t, resp.Incomplete)
	require.Equal(t, 1, resp.OrphanCount)
	require.Equal(t, "ERROR", resp.Status)
	require.Equal(t, []string{"gateway", "order-svc", "pay-svc", "search-svc"}, resp.Services)
	require.Equal(t, root.StartUS, resp.StartUS)
	require.Equal(t, int64(1000), resp.DurationUS)
	require.Len(t, resp.Spans, 4)
	require.Equal(t, "0000000000000001", resp.Spans[0].SpanID)
	require.Equal(t, 0, resp.Spans[0].Depth)
	require.Equal(t, int64(400), resp.Spans[1].DurationUS, "hot copy wins over the cold duplicate")
	require.Equal(t, 1, resp.Spans[1].Depth)
	require.Equal(t, int64(100), resp.Spans[1].OffsetUS)
	require.Equal(t, int64(400), resp.Spans[1].SelfUS)
	require.Equal(t, "SERVER", resp.Spans[0].Kind)
	require.Equal(t, int64(300), resp.Spans[0].SelfUS)
	require.Empty(t, resp.Warnings)
}

func TestTraceDetailDegradedColdPath(t *testing.T) {
	root := traceSpan("0000000000000001", "", "gateway", "pod-1", "POST /orders", usNow()-30*60e6, 1000)
	window := win(usNow()-3600e6, usNow())
	ctx := context.Background()

	f := newTraceFixture(t, []tracingdomain.Span{root}, nil)
	f.cold.err = errors.New("s3 unavailable")
	resp, err := f.svc.Detail(ctx, kernel.TraceID(testTraceID), window)
	require.NoError(t, err)
	require.Equal(t, 1, resp.SpanCount)
	require.True(t, hasWarning(resp.Warnings, WarningColdUnavailable))

	f.cold.err = &kernel.BudgetExceededError{EstimatedBytes: 1, EstimatedSegments: 1}
	resp, err = f.svc.Detail(ctx, kernel.TraceID(testTraceID), window)
	require.NoError(t, err)
	require.Equal(t, 1, resp.SpanCount)
	require.True(t, hasWarning(resp.Warnings, WarningScanTruncated))

	// Q2: a busy read gate means the cold leg was never read, so even with hot
	// spans present the detail must fail retryably (429 QUERY_BUSY) instead of
	// returning a hot-only trace that looks complete.
	f.cold.err = fmt.Errorf("segread: acquire query share: %w", segread.ErrGateBusy)
	_, err = f.svc.Detail(ctx, kernel.TraceID(testTraceID), window)
	require.ErrorIs(t, err, ErrQueryBusy)
	require.NotErrorIs(t, err, ErrUnavailable)

	f.cold.err = nil
	f.cold.stats = kernel.ScanStats{Truncated: true}
	resp, err = f.svc.Detail(ctx, kernel.TraceID(testTraceID), window)
	require.NoError(t, err)
	require.True(t, hasWarning(resp.Warnings, WarningScanTruncated))

	// No cold reader configured: hot spans with cold_unavailable.
	cfg := DefaultConfig()
	cfg.HotSpans = newFakeHotSpans(root)
	cfg.CursorSecret = []byte("t12a-test-cursor-secret")
	cfg.Clock = kernel.NewFakeClock(appNow)
	svc, err := NewTraceService(cfg)
	require.NoError(t, err)
	resp, err = svc.Detail(ctx, kernel.TraceID(testTraceID), window)
	require.NoError(t, err)
	require.Equal(t, 1, resp.SpanCount)
	require.True(t, hasWarning(resp.Warnings, WarningColdUnavailable))
}

func TestTraceDetailErrors(t *testing.T) {
	root := traceSpan("0000000000000001", "", "gateway", "pod-1", "POST /orders", usNow()-30*60e6, 1000)
	f := newTraceFixture(t, []tracingdomain.Span{root}, nil)
	ctx := context.Background()

	_, err := f.svc.Detail(ctx, "not-a-trace", win(usNow()-3600e6, usNow()))
	require.ErrorIs(t, err, ErrInvalidRequest)

	_, err = f.svc.Detail(ctx, kernel.TraceID(testTraceID), kernel.TimeRange{})
	require.ErrorIs(t, err, kernel.ErrTimeRangeRequired)

	// 25h > 24h.
	_, err = f.svc.Detail(ctx, kernel.TraceID(testTraceID), win(usNow()-25*3600e6, usNow()))
	var we *querydomain.WindowError
	require.ErrorAs(t, err, &we)
	require.Equal(t, querydomain.CodeTimeRangeTooLarge, we.Code)

	// Unknown trace.
	_, err = f.svc.Detail(ctx, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", win(usNow()-3600e6, usNow()))
	require.ErrorIs(t, err, ErrNotFound)
	require.ErrorIs(t, err, tracingdomain.ErrNotFound)

	// Hot backend failure is fatal.
	f.hot.err = errors.New("mysql down")
	_, err = f.svc.Detail(ctx, kernel.TraceID(testTraceID), win(usNow()-3600e6, usNow()))
	require.ErrorIs(t, err, ErrUnavailable)
}

func TestTraceDetailClampedWindow(t *testing.T) {
	floor := usNow() - 180*querydomain.DayUS
	// A span of the newest edge of the retention period.
	root := traceSpan("0000000000000001", "", "gateway", "pod-1", "POST /orders", floor+60e6, 1000)
	f := newTraceFixture(t, []tracingdomain.Span{root}, nil)
	resp, err := f.svc.Detail(context.Background(), kernel.TraceID(testTraceID), win(floor-3600e6, floor+3600e6))
	require.NoError(t, err)
	require.Equal(t, 1, resp.SpanCount)
	require.True(t, hasWarning(resp.Warnings, WarningWindowClamped))
}

// TestTraceDetailReportsSkippedSegments: the cold leg skipped unreadable segments
// (R1-009), so the detail carries the additive segments_skipped warning and the
// count.
func TestTraceDetailReportsSkippedSegments(t *testing.T) {
	start := usNow() - 30*60e6
	root := traceSpan("0000000000000001", "", "gateway", "pod-1", "POST /orders", start, 1000)
	f := newTraceFixture(t, []tracingdomain.Span{root}, nil)
	f.cold.stats = kernel.ScanStats{ScannedSegments: 2, SkippedSegments: 3}

	resp, err := f.svc.Detail(context.Background(), kernel.TraceID(testTraceID), win(usNow()-3600e6, usNow()))
	require.NoError(t, err)
	require.True(t, hasWarning(resp.Warnings, WarningSegmentsSkipped))
	require.Equal(t, 3, resp.Stats.SkippedSegments)
}

// TestTraceDetailCapsSpans is the R1-015 regression test of the query layer: a
// trace with more spans than query/domain.MaxTraceSpans is truncated to the
// earliest ones, marked incomplete and reported with the spans_truncated warning.
func TestTraceDetailCapsSpans(t *testing.T) {
	start := usNow() - 30*60e6
	total := querydomain.MaxTraceSpans + 50
	spans := make([]tracingdomain.Span, 0, total)
	spans = append(spans, traceSpan("0000000000000001", "", "gateway", "pod-1", "POST /orders", start, 1000))
	for i := 1; i < total; i++ {
		id := kernel.SpanID(fmt.Sprintf("%016x", i+1))
		spans = append(spans, traceSpan(id, "0000000000000001", "order-svc", "pod-1", "child", start+int64(i), 10))
	}
	f := newTraceFixture(t, spans, nil)

	resp, err := f.svc.Detail(context.Background(), kernel.TraceID(testTraceID), win(usNow()-3600e6, usNow()))
	require.NoError(t, err)
	require.Equal(t, querydomain.MaxTraceSpans, resp.SpanCount)
	require.Len(t, resp.Spans, querydomain.MaxTraceSpans)
	require.True(t, resp.Incomplete)
	require.True(t, hasWarning(resp.Warnings, WarningSpansTruncated))
}

// TestTraceDetailColdFailureWithoutHot covers HI-04: when the cold leg fails
// and no hot spans exist, a 404 would hide the backend failure. The cold error
// must be surfaced (503 unavailable / 400 budget).
func TestTraceDetailColdFailureWithoutHot(t *testing.T) {
	window := win(usNow()-3600e6, usNow())
	ctx := context.Background()

	f := newTraceFixture(t, nil, nil)
	f.cold.err = errors.New("s3 unavailable")
	_, err := f.svc.Detail(ctx, kernel.TraceID(testTraceID), window)
	require.ErrorIs(t, err, ErrUnavailable)
	require.NotErrorIs(t, err, ErrNotFound)

	f.cold.err = &kernel.BudgetExceededError{EstimatedBytes: 1, EstimatedSegments: 1}
	_, err = f.svc.Detail(ctx, kernel.TraceID(testTraceID), window)
	var budget *kernel.BudgetExceededError
	require.ErrorAs(t, err, &budget)
	require.NotErrorIs(t, err, ErrNotFound)

	// No cold reader and no hot spans is a genuine 404.
	cfg := DefaultConfig()
	cfg.HotSpans = newFakeHotSpans()
	cfg.CursorSecret = []byte("t12a-test-cursor-secret")
	cfg.Clock = kernel.NewFakeClock(appNow)
	svc, err := NewTraceService(cfg)
	require.NoError(t, err)
	_, err = svc.Detail(ctx, kernel.TraceID(testTraceID), window)
	require.ErrorIs(t, err, ErrNotFound)
}

// TestTraceDetailUsesConfiguredSpanCap covers HI-14's max_spans_per_trace: the
// configured cap (not the package constant) is applied, keeping the earliest
// spans.
func TestTraceDetailUsesConfiguredSpanCap(t *testing.T) {
	start := usNow() - 30*60e6
	const total = 10
	spans := make([]tracingdomain.Span, 0, total)
	spans = append(spans, traceSpan("0000000000000001", "", "gateway", "pod-1", "POST /orders", start, 1000))
	for i := 1; i < total; i++ {
		id := kernel.SpanID(fmt.Sprintf("%016x", i+1))
		spans = append(spans, traceSpan(id, "0000000000000001", "order-svc", "pod-1", "child", start+int64(i), 10))
	}
	cfg := DefaultConfig()
	cfg.HotSpans = newFakeHotSpans(spans...)
	cfg.ColdSpans = newFakeColdSpans()
	cfg.CursorSecret = []byte("t12a-test-cursor-secret")
	cfg.Clock = kernel.NewFakeClock(appNow)
	cfg.MaxSpansPerTrace = 3
	svc, err := NewTraceService(cfg)
	require.NoError(t, err)

	resp, err := svc.Detail(context.Background(), kernel.TraceID(testTraceID), win(usNow()-3600e6, usNow()))
	require.NoError(t, err)
	require.Equal(t, 3, resp.SpanCount)
	require.Len(t, resp.Spans, 3)
	require.Equal(t, "0000000000000001", resp.Spans[0].SpanID)
	require.Equal(t, "0000000000000002", resp.Spans[1].SpanID)
	require.Equal(t, "0000000000000003", resp.Spans[2].SpanID)
	require.True(t, resp.Incomplete)
	require.True(t, hasWarning(resp.Warnings, WarningSpansTruncated))

	// A negative configured cap is rejected.
	cfg = DefaultConfig()
	cfg.HotSpans = newFakeHotSpans()
	cfg.CursorSecret = []byte("secret")
	cfg.MaxSpansPerTrace = -1
	_, err = NewTraceService(cfg)
	require.Error(t, err)
}
