package application

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// multiServiceFixture is three traces with different service shapes:
//
//	t1 gateway -> order-svc               (root OK, all OK)
//	t2 pay-svc -> inventory-svc           (root OK, all OK)
//	t3 gateway -> inventory-svc (ERROR)   (root OK, downstream ERROR)
func multiServiceFixture() []tracingdomain.Span {
	const (
		t1 = kernel.TraceID("11111111111111111111111111111111")
		t2 = kernel.TraceID("22222222222222222222222222222222")
		t3 = kernel.TraceID("33333333333333333333333333333333")
	)
	base := usNow() - 60*60e6
	span := func(traceID kernel.TraceID, id, parent kernel.SpanID, service, name string, start, duration int64) tracingdomain.Span {
		sp := traceSpan(id, parent, service, "pod-1", name, start, duration)
		sp.TraceID = traceID
		return sp
	}
	root1 := span(t1, "0000000000000001", "", "gateway", "POST /orders", base, 1000)
	child1 := span(t1, "0000000000000002", root1.SpanID, "order-svc", "reserve", base+10, 800)
	root2 := span(t2, "0000000000000003", "", "pay-svc", "POST /pay", base+10_000, 900)
	child2 := span(t2, "0000000000000004", root2.SpanID, "inventory-svc", "GetStock", base+10_010, 700)
	root3 := span(t3, "0000000000000005", "", "gateway", "POST /orders", base+20_000, 2000)
	child3 := span(t3, "0000000000000006", root3.SpanID, "inventory-svc", "GetStock", base+20_010, 1500)
	child3.Status = tracingdomain.StatusError
	return []tracingdomain.Span{root1, child1, root2, child2, root3, child3}
}

func TestTraceListInvolvedService(t *testing.T) {
	f := newTraceFixture(t, multiServiceFixture(), nil)
	ctx := context.Background()
	window := win(usNow()-2*3600e6, usNow())

	// OR semantics: the listed services may each be any span of the trace, not
	// just the root.
	resp, err := f.svc.List(ctx, ListTracesRequest{Range: window, InvolvedServices: []string{"inventory-svc"}})
	require.NoError(t, err)
	require.Len(t, resp.Items, 2)
	require.Equal(t, "33333333333333333333333333333333", resp.Items[0].TraceID, "newest first")
	require.Equal(t, "gateway", resp.Items[0].RootService, "the item still describes the root span")
	require.Equal(t, "POST /orders", resp.Items[0].RootName)
	require.Equal(t, "22222222222222222222222222222222", resp.Items[1].TraceID)

	// The page summary is one repository call keyed by the page's trace ids.
	require.Positive(t, f.hot.summaryCalls)
	require.ElementsMatch(t,
		[]kernel.TraceID{"33333333333333333333333333333333", "22222222222222222222222222222222"},
		f.hot.summaryIDs,
	)
	require.Equal(t, window, f.hot.summaryRng)

	resp, err = f.svc.List(ctx, ListTracesRequest{Range: window, InvolvedServices: []string{"order-svc", "inventory-svc"}})
	require.NoError(t, err)
	require.Len(t, resp.Items, 3)

	// involved_service is ANDed with service, which keeps matching the root.
	resp, err = f.svc.List(ctx, ListTracesRequest{
		Range:            window,
		Services:         []string{"gateway"},
		InvolvedServices: []string{"inventory-svc"},
	})
	require.NoError(t, err)
	require.Len(t, resp.Items, 1)
	require.Equal(t, "33333333333333333333333333333333", resp.Items[0].TraceID)

	// The old service filter is unchanged: it never matches a non-root service.
	resp, err = f.svc.List(ctx, ListTracesRequest{Range: window, Services: []string{"order-svc"}})
	require.NoError(t, err)
	require.Empty(t, resp.Items)

	// Unknown involved service: empty list, not an error.
	resp, err = f.svc.List(ctx, ListTracesRequest{Range: window, InvolvedServices: []string{"nope"}})
	require.NoError(t, err)
	require.Empty(t, resp.Items)
	require.Nil(t, resp.NextCursor)

	// involved_service is part of the cursor fingerprint.
	page, err := f.svc.List(ctx, ListTracesRequest{Range: window, InvolvedServices: []string{"inventory-svc"}, Limit: 1})
	require.NoError(t, err)
	require.NotNil(t, page.NextCursor)
	_, err = f.svc.List(ctx, ListTracesRequest{
		Range:            window,
		InvolvedServices: []string{"order-svc", "inventory-svc"},
		Limit:            1,
		Cursor:           *page.NextCursor,
	})
	require.ErrorIs(t, err, ErrInvalidCursor)
}

func TestTraceListSpanSummary(t *testing.T) {
	f := newTraceFixture(t, multiServiceFixture(), nil)
	ctx := context.Background()
	resp, err := f.svc.List(ctx, ListTracesRequest{Range: win(usNow()-2*3600e6, usNow())})
	require.NoError(t, err)
	require.Len(t, resp.Items, 3)

	item := resp.Items[0]
	require.Equal(t, "OK", item.Status, "status stays the ROOT span status")
	require.NotNil(t, item.SpanCount)
	require.Equal(t, 2, *item.SpanCount)
	require.NotNil(t, item.ErrorCount)
	require.Equal(t, 1, *item.ErrorCount, "the downstream ERROR span is counted")
	require.NotNil(t, item.Services)
	require.Equal(t, []string{"gateway", "inventory-svc"}, *item.Services)

	ok := resp.Items[1]
	require.NotNil(t, ok.ErrorCount)
	require.Zero(t, *ok.ErrorCount)
	require.Equal(t, []string{"inventory-svc", "pay-svc"}, *ok.Services)
}

func TestTraceListSpanSummaryCapsServices(t *testing.T) {
	const traceID = kernel.TraceID("44444444444444444444444444444444")
	start := usNow() - 30*60e6
	root := traceSpan("0000000000000001", "", "gateway", "pod-1", "root", start, 10_000)
	root.TraceID = traceID
	spans := []tracingdomain.Span{root}
	for i := 0; i < 25; i++ {
		child := traceSpan(kernel.SpanID(fmt.Sprintf("%016x", i+2)), root.SpanID,
			fmt.Sprintf("svc-%02d", i), "pod-1", "child", start+int64(i+1), 10)
		child.TraceID = traceID
		spans = append(spans, child)
	}
	f := newTraceFixture(t, spans, nil)
	resp, err := f.svc.List(context.Background(), ListTracesRequest{Range: win(usNow()-3600e6, usNow())})
	require.NoError(t, err)
	require.Len(t, resp.Items, 1)
	item := resp.Items[0]
	require.NotNil(t, item.SpanCount)
	require.Equal(t, 26, *item.SpanCount)
	require.NotNil(t, item.Services)
	require.Len(t, *item.Services, MaxTraceListedServices)
	require.Equal(t, "gateway", (*item.Services)[0], "sorted, so gateway comes first")
	require.Equal(t, "svc-18", (*item.Services)[MaxTraceListedServices-1])
	require.True(t, *item.ErrorCount == 0)
}

func TestTraceListSpanSummaryOmitted(t *testing.T) {
	ctx := context.Background()
	window := win(usNow()-2*3600e6, usNow())

	// A trace that only exists in the cold store has no hot aggregate: its
	// fields are omitted (nil), not zeroed.
	f := newTraceFixture(t, multiServiceFixture(), nil)
	f.hot.summaries = map[kernel.TraceID]tracingdomain.TraceSpanAggregate{
		"33333333333333333333333333333333": {
			SpanCount: 2, ErrorCount: 1, Services: []string{"gateway", "inventory-svc"},
		},
	}
	resp, err := f.svc.List(ctx, ListTracesRequest{Range: window})
	require.NoError(t, err)
	require.Len(t, resp.Items, 3)
	require.NotNil(t, resp.Items[0].SpanCount)
	for _, item := range resp.Items[1:] {
		require.Nil(t, item.SpanCount)
		require.Nil(t, item.ErrorCount)
		require.Nil(t, item.Services)
	}

	// A failing aggregate degrades to the plain root summary instead of
	// failing the list.
	f.hot.summaries = nil
	f.hot.summaryErr = fmt.Errorf("mysql down")
	resp, err = f.svc.List(ctx, ListTracesRequest{Range: window})
	require.NoError(t, err)
	require.Len(t, resp.Items, 3)
	for _, item := range resp.Items {
		require.Nil(t, item.SpanCount)
		require.Nil(t, item.Services)
	}
}

func TestTraceListInvolvedServiceValidation(t *testing.T) {
	f := newTraceFixture(t, nil, nil)
	window := win(usNow()-3600e6, usNow())

	_, err := f.svc.List(context.Background(), ListTracesRequest{Range: window, InvolvedServices: []string{""}})
	require.ErrorIs(t, err, ErrInvalidRequest)

	tooMany := make([]string, MaxTraceServices+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("svc-%d", i)
	}
	_, err = f.svc.List(context.Background(), ListTracesRequest{Range: window, InvolvedServices: tooMany})
	require.ErrorIs(t, err, ErrInvalidRequest)
}

// TestTraceDetailCrossServiceView covers the additive detail fields: the
// per-service summary, the cross-service call edges and the client calls whose
// callee span never arrived (docs/api.md §4.2).
func TestTraceDetailCrossServiceView(t *testing.T) {
	start := usNow() - 30*60e6
	root := traceSpan("0000000000000001", "", "gateway", "pod-1", "POST /orders", start, 1000)
	order := traceSpan("0000000000000002", root.SpanID, "order-svc", "pod-1", "GET /inventory", start+100, 400)
	db := traceSpan("0000000000000003", order.SpanID, "order-svc", "pod-1", "db.query", start+150, 100)
	db.Kind = tracingdomain.KindClient
	db.Attrs = map[string]any{"db.system": "mysql"}
	pay := traceSpan("0000000000000004", root.SpanID, "order-svc", "pod-1", "GET /pay", start+500, 300)
	pay.Kind = tracingdomain.KindClient
	pay.Attrs = map[string]any{"http.method": "GET", "peer.service": "pay-svc"}
	pay.Status = tracingdomain.StatusError

	f := newTraceFixture(t, []tracingdomain.Span{root, order, db, pay}, nil)
	resp, err := f.svc.Detail(context.Background(), kernel.TraceID(testTraceID), win(usNow()-3600e6, usNow()))
	require.NoError(t, err)

	require.Equal(t, []ServiceStatDTO{
		{Service: "gateway", SpanCount: 1, BusyUS: 300},
		{Service: "order-svc", SpanCount: 3, ErrorCount: 1, BusyUS: 700},
	}, resp.ServiceStats)
	require.Equal(t, []TraceEdgeDTO{
		{From: "gateway", To: "order-svc", Calls: 2, Errors: 1, TotalUS: 700},
	}, resp.Edges)
	require.Equal(t, []UnreportedCallDTO{
		{SpanID: string(pay.SpanID), Service: "order-svc", Name: "GET /pay", Peer: "pay-svc"},
	}, resp.UnreportedCalls, "the DB client span is not a remote call")
}
