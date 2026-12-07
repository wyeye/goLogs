package domain

import (
	"testing"

	"github.com/stretchr/testify/require"

	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// graphSpan builds a span of graphTraceID for the graph fixtures.
func graphSpan(id, parent kernel.SpanID, service, name string, kind tracingdomain.SpanKind, startUS, durationUS int64) tracingdomain.Span {
	return tracingdomain.Span{
		TraceID:      graphTraceID,
		SpanID:       id,
		ParentSpanID: parent,
		Service:      service,
		Name:         name,
		Kind:         kind,
		StartUS:      startUS,
		DurationUS:   durationUS,
		Status:       tracingdomain.StatusOK,
	}
}

const graphTraceID = kernel.TraceID("4bf92f3577b34da6a3ce929d0e0e4736")

// graphFixture is a four-service trace:
//
//	gateway      root ── order-svc server ── order-svc db client (no child)
//	  │                    └── search-svc server (ERROR)
//	  └── order-svc client (http call to pay-svc, no child span)
//	inventory-svc server (orphan: parent missing)
func graphFixture() []tracingdomain.Span {
	root := graphSpan("0000000000000001", "", "gateway", "POST /orders", tracingdomain.KindServer, 0, 1000)
	order := graphSpan("0000000000000002", root.SpanID, "order-svc", "GET /inventory", tracingdomain.KindServer, 100, 400)
	db := graphSpan("0000000000000003", order.SpanID, "order-svc", "db.query", tracingdomain.KindClient, 150, 100)
	db.Attrs = map[string]any{"db.system": "mysql", "db.statement": "SELECT 1"}
	search := graphSpan("0000000000000004", order.SpanID, "search-svc", "search", tracingdomain.KindServer, 200, 100)
	search.Status = tracingdomain.StatusError
	pay := graphSpan("0000000000000005", root.SpanID, "order-svc", "GET /pay", tracingdomain.KindClient, 500, 300)
	pay.Attrs = map[string]any{"http.method": "GET", "peer.service": "pay-svc"}
	orphan := graphSpan("0000000000000006", kernel.SpanID("ffffffffffffffff"), "inventory-svc", "stock", tracingdomain.KindServer, 600, 50)
	return []tracingdomain.Span{root, order, db, search, pay, orphan}
}

func TestAssembleTraceServiceStats(t *testing.T) {
	t.Parallel()
	out := AssembleTrace(graphTraceID, graphFixture())
	require.Equal(t, 6, out.SpanCount)
	require.Equal(t, 1, out.OrphanCount)

	// Ordered by the first span start of each service.
	require.Equal(t, []ServiceStat{
		{Service: "gateway", SpanCount: 1, ErrorCount: 0, BusyUS: 300},
		{Service: "order-svc", SpanCount: 3, ErrorCount: 0, BusyUS: 650},
		{Service: "search-svc", SpanCount: 1, ErrorCount: 1, BusyUS: 100},
		{Service: "inventory-svc", SpanCount: 1, ErrorCount: 0, BusyUS: 50},
	}, out.ServiceStats)
}

func TestAssembleTraceEdges(t *testing.T) {
	t.Parallel()
	out := AssembleTrace(graphTraceID, graphFixture())
	// Same-service parent/child pairs (order-svc server -> order-svc db client)
	// are not edges; the orphan has no parent in the trace, so no edge either.
	require.Equal(t, []TraceEdge{
		{From: "gateway", To: "order-svc", Calls: 2, Errors: 0, TotalUS: 700},
		{From: "order-svc", To: "search-svc", Calls: 1, Errors: 1, TotalUS: 100},
	}, out.Edges)
}

func TestAssembleTraceUnreportedCalls(t *testing.T) {
	t.Parallel()
	out := AssembleTrace(graphTraceID, graphFixture())
	// The DB client span carries no http.method/rpc.system and must not be
	// reported; the pay call has no child span and is a remote call.
	require.Equal(t, []UnreportedCall{
		{SpanID: "0000000000000005", Service: "order-svc", Name: "GET /pay", Peer: "pay-svc"},
	}, out.UnreportedCalls)

	// A call whose callee span arrived is not unreported, and peer falls back
	// to net.peer.name, then to "".
	root := graphSpan("0000000000000001", "", "gateway", "POST /orders", tracingdomain.KindServer, 0, 100)
	rpc := graphSpan("0000000000000002", root.SpanID, "gateway", "grpc inventory", tracingdomain.KindClient, 10, 40)
	rpc.Attrs = map[string]any{"rpc.system": "grpc", "net.peer.name": "inventory-svc"}
	callee := graphSpan("0000000000000003", rpc.SpanID, "inventory-svc", "GetStock", tracingdomain.KindServer, 20, 20)
	plain := graphSpan("0000000000000004", root.SpanID, "gateway", "http no peer", tracingdomain.KindClient, 60, 10)
	plain.Attrs = map[string]any{"http.method": "DELETE"}

	sub := AssembleTrace(graphTraceID, []tracingdomain.Span{root, rpc, callee, plain})
	require.Equal(t, []TraceEdge{{From: "gateway", To: "inventory-svc", Calls: 1, Errors: 0, TotalUS: 20}}, sub.Edges)
	require.Equal(t, []UnreportedCall{
		{SpanID: "0000000000000004", Service: "gateway", Name: "http no peer", Peer: ""},
	}, sub.UnreportedCalls)
}

func TestAssembleTraceEmptyGraph(t *testing.T) {
	t.Parallel()
	// No spans: the cross-service fields are empty slices, never nil, so the
	// JSON detail always carries them.
	out := AssembleTrace(graphTraceID, nil)
	require.Empty(t, out.ServiceStats)
	require.Empty(t, out.Edges)
	require.Empty(t, out.UnreportedCalls)
	require.NotNil(t, out.ServiceStats)
	require.NotNil(t, out.Edges)
	require.NotNil(t, out.UnreportedCalls)
}

func TestAssembleTraceSingleServiceHasNoEdges(t *testing.T) {
	t.Parallel()
	root := graphSpan("0000000000000001", "", "gateway", "root", tracingdomain.KindServer, 0, 100)
	child := graphSpan("0000000000000002", root.SpanID, "gateway", "child", tracingdomain.KindInternal, 10, 20)
	out := AssembleTrace(graphTraceID, []tracingdomain.Span{root, child})
	require.Empty(t, out.Edges)
	require.Equal(t, []ServiceStat{{Service: "gateway", SpanCount: 2, BusyUS: 100}}, out.ServiceStats)
}
