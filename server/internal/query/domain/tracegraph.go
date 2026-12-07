package domain

import (
	"sort"

	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Span attribute keys the cross-service view needs (docs/api.md §4.2). They are
// the OpenTelemetry semantic-convention keys the SDKs emit; the query layer
// reads them from the span attrs the detail path already loads, so the trace
// list stays attribute-free.
const (
	// AttrHTTPMethod marks a span as an outbound/inbound HTTP call.
	AttrHTTPMethod = "http.method"
	// AttrRPCSystem marks a span as a remote RPC call.
	AttrRPCSystem = "rpc.system"
	// AttrPeerService names the remote service of a client span.
	AttrPeerService = "peer.service"
	// AttrNetPeerName names the remote host of a client span (fallback peer).
	AttrNetPeerName = "net.peer.name"
)

// ServiceStat is the per-service summary of a trace detail (docs/api.md §4.2).
type ServiceStat struct {
	// Service is the span service name ("" spans are grouped under "").
	Service string
	// SpanCount is the number of spans of the service in the trace.
	SpanCount int
	// ErrorCount is the number of those spans with status ERROR.
	ErrorCount int
	// BusyUS is the sum of their self_us: time the service spent on its own
	// work rather than waiting for a child span.
	BusyUS int64
}

// TraceEdge is one aggregated cross-service parent->child call edge
// (docs/api.md §4.2). Calls whose parent and child belong to the same service
// are not edges and are not reported.
type TraceEdge struct {
	// From is the parent span's service.
	From string
	// To is the child span's service.
	To string
	// Calls is the number of parent->child span pairs from From to To.
	Calls int
	// Errors is the number of those child spans with status ERROR.
	Errors int
	// TotalUS is the sum of the child span durations.
	TotalUS int64
}

// UnreportedCall is a CLIENT span that looks like a remote call (it carries
// http.method or rpc.system) but has no child span in the trace, so the callee
// side of the call was never reported (docs/api.md §4.2).
type UnreportedCall struct {
	// SpanID is the client span id.
	SpanID kernel.SpanID
	// Service is the service that made the call.
	Service string
	// Name is the client span name.
	Name string
	// Peer is peer.service, else net.peer.name, else "".
	Peer string
}

// annotateGraph fills ServiceStats, Edges and UnreportedCalls of out from the
// assembled spans. unique is the de-duplicated span list (the input of the
// assembly), byID indexes it, parent is the effective parent map used for the
// displayed forest ("" = root) and children its inverse keyed by raw parent ids
// so a detached cycle member still counts as having children.
//
// The function is pure and deterministic: service_stats is ordered by the first
// span start of the service (then by name), edges by (from, to) and
// unreported_calls by (start_us, span_id).
func annotateGraph(out *AssembledTrace, unique []tracingdomain.Span, byID map[kernel.SpanID]tracingdomain.Span, parent map[kernel.SpanID]kernel.SpanID) {
	out.ServiceStats = buildServiceStats(out.Spans)

	// rawChildren marks every span that some span of the trace claims as its
	// parent, even if the assembler had to detach the child (cycle break).
	rawChildren := make(map[kernel.SpanID]bool, len(unique))
	for _, s := range unique {
		if s.ParentSpanID != "" {
			rawChildren[s.ParentSpanID] = true
		}
	}

	out.Edges = buildEdges(out.Spans, byID, parent)
	out.UnreportedCalls = buildUnreportedCalls(unique, rawChildren)
}

// buildServiceStats aggregates the assembled rows per service.
func buildServiceStats(rows []AssembledSpan) []ServiceStat {
	index := make(map[string]int, 4)
	firstStart := make(map[string]int64, 4)
	stats := make([]ServiceStat, 0, 4)
	for i := range rows {
		row := &rows[i]
		svc := row.Span.Service
		idx, ok := index[svc]
		if !ok {
			idx = len(stats)
			index[svc] = idx
			firstStart[svc] = row.Span.StartUS
			stats = append(stats, ServiceStat{Service: svc})
		}
		if row.Span.StartUS < firstStart[svc] {
			firstStart[svc] = row.Span.StartUS
		}
		st := &stats[idx]
		st.SpanCount++
		if row.Span.Status == tracingdomain.StatusError {
			st.ErrorCount++
		}
		st.BusyUS += row.SelfUS
	}
	sort.SliceStable(stats, func(i, j int) bool {
		a, b := stats[i].Service, stats[j].Service
		if firstStart[a] != firstStart[b] {
			return firstStart[a] < firstStart[b]
		}
		return a < b
	})
	return stats
}

// buildEdges aggregates the parent->child span pairs whose services differ.
func buildEdges(rows []AssembledSpan, byID map[kernel.SpanID]tracingdomain.Span, parent map[kernel.SpanID]kernel.SpanID) []TraceEdge {
	type edgeKey struct{ from, to string }
	index := make(map[edgeKey]int, 4)
	edges := make([]TraceEdge, 0, 4)
	for i := range rows {
		child := &rows[i]
		parentID := parent[child.Span.SpanID]
		if parentID == "" {
			continue
		}
		up, ok := byID[parentID]
		if !ok || up.Service == child.Span.Service {
			continue
		}
		key := edgeKey{from: up.Service, to: child.Span.Service}
		idx, ok := index[key]
		if !ok {
			idx = len(edges)
			index[key] = idx
			edges = append(edges, TraceEdge{From: key.from, To: key.to})
		}
		e := &edges[idx]
		e.Calls++
		e.TotalUS += child.Span.DurationUS
		if child.Span.Status == tracingdomain.StatusError {
			e.Errors++
		}
	}
	sort.SliceStable(edges, func(i, j int) bool {
		if edges[i].From != edges[j].From {
			return edges[i].From < edges[j].From
		}
		return edges[i].To < edges[j].To
	})
	return edges
}

// buildUnreportedCalls lists the CLIENT spans that look like remote calls but
// have no child span at all in the trace.
func buildUnreportedCalls(unique []tracingdomain.Span, rawChildren map[kernel.SpanID]bool) []UnreportedCall {
	type item struct {
		call    UnreportedCall
		startUS int64
	}
	items := make([]item, 0, 4)
	for i := range unique {
		s := &unique[i]
		if s.Kind != tracingdomain.KindClient || rawChildren[s.SpanID] {
			continue
		}
		peer, ok := remotePeer(s.Attrs)
		if !ok {
			continue
		}
		items = append(items, item{
			call: UnreportedCall{
				SpanID:  s.SpanID,
				Service: s.Service,
				Name:    s.Name,
				Peer:    peer,
			},
			startUS: s.StartUS,
		})
	}
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].startUS != items[j].startUS {
			return items[i].startUS < items[j].startUS
		}
		return items[i].call.SpanID < items[j].call.SpanID
	})
	out := make([]UnreportedCall, len(items))
	for i := range items {
		out[i] = items[i].call
	}
	return out
}

// remotePeer reports whether the attrs mark a remote call (http.method or
// rpc.system present) and returns the peer name of the call: peer.service, else
// net.peer.name, else "". A DB client span without those attributes is not a
// remote call and yields ok=false.
func remotePeer(attrs map[string]any) (string, bool) {
	if len(attrs) == 0 {
		return "", false
	}
	_, http := attrs[AttrHTTPMethod]
	_, rpc := attrs[AttrRPCSystem]
	if !http && !rpc {
		return "", false
	}
	if v, ok := attrs[AttrPeerService]; ok {
		if s := attrString(v); s != "" {
			return s, true
		}
	}
	if v, ok := attrs[AttrNetPeerName]; ok {
		if s := attrString(v); s != "" {
			return s, true
		}
	}
	return "", true
}

// attrString renders a string attribute value; other types are ignored (the
// peer name is a string in the OTel semantic conventions).
func attrString(v any) string {
	s, _ := v.(string)
	return s
}
