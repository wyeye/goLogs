package scope

import (
	"context"
	"log/slog"
	"sort"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// TracesAPI is the trace query surface the Traces decorator wraps. It is the
// same method set as httpapi.TracesAPI.
type TracesAPI interface {
	// List implements GET /traces.
	List(ctx context.Context, req queryapp.ListTracesRequest) (queryapp.TraceListResponse, error)
	// Detail implements GET /traces/{trace_id}.
	Detail(ctx context.Context, traceID kernel.TraceID, rng kernel.TimeRange) (queryapp.TraceDetailResponse, error)
}

// Traces decorates a TracesAPI with the MCP token's service scope.
type Traces struct {
	base     TracesAPI
	resolver ServiceScope
	logger   *slog.Logger
}

// NewTraces returns the scoped trace API over base.
func NewTraces(base TracesAPI, resolver ServiceScope, logger *slog.Logger) *Traces {
	return &Traces{base: base, resolver: resolver, logger: loggerOrDiscard(logger)}
}

// List implements GET /traces with the token scope (docs/mcp.md §4):
//
//   - an explicit service/involved_service list is validated element by element
//     (an out-of-scope name answers 403 FORBIDDEN_SERVICE);
//   - without a service filter the allowed set is used as the root-span service
//     filter, so a scoped token only lists traces whose root span is in scope;
//   - an explicit involved_service list is never widened into an implicit one;
//   - the response is redacted: services is cut to the allowed set and
//     span_count/error_count are omitted when that removes a service or the
//     listed services reached MaxTraceListedServices (the aggregates of a
//     partly out-of-scope trace cannot be recomputed);
//   - a scope larger than MaxTraceServices requires an explicit service.
func (d *Traces) List(ctx context.Context, req queryapp.ListTracesRequest) (queryapp.TraceListResponse, error) {
	allowed, all, err := scopeOf(ctx, d.resolver)
	if err != nil {
		return queryapp.TraceListResponse{}, err
	}
	if all {
		return d.base.List(ctx, req)
	}
	if len(req.Services) > 0 {
		if bad := firstOutOfScope(req.Services, allowed); bad != "" {
			return queryapp.TraceListResponse{}, &ForbiddenServiceError{Requested: bad, Services: available(allowed)}
		}
	}
	if len(req.InvolvedServices) > 0 {
		if bad := firstOutOfScope(req.InvolvedServices, allowed); bad != "" {
			return queryapp.TraceListResponse{}, &ForbiddenServiceError{Requested: bad, Services: available(allowed)}
		}
	}
	if len(req.Services) == 0 {
		names := sortedNames(allowed)
		if len(names) == 0 {
			return queryapp.TraceListResponse{}, &ForbiddenServiceError{}
		}
		if len(names) > queryapp.MaxTraceServices {
			return queryapp.TraceListResponse{}, &ServiceRequiredError{Services: names}
		}
		req.Services = names
	}
	resp, err := d.base.List(ctx, req)
	if err != nil {
		return resp, err
	}
	return RedactTraceList(resp, allowed), nil
}

// RedactTraceList filters one trace list page to the token scope: it keeps only
// the traces whose root span is in allowed (the request filter already
// guarantees it; the check keeps the response fail-closed), cuts every item's
// services list to the allowed names and omits span_count/error_count of items
// whose aggregate may cover an out-of-scope span.
func RedactTraceList(in queryapp.TraceListResponse, allowed map[string]struct{}) queryapp.TraceListResponse {
	if len(in.Items) == 0 {
		return in
	}
	items := make([]queryapp.TraceSummaryDTO, 0, len(in.Items))
	for _, item := range in.Items {
		if !inSet(allowed, item.RootService) {
			// Defensive: never expose the root span of an out-of-scope service.
			continue
		}
		if item.Services != nil {
			listed := *item.Services
			kept := make([]string, 0, len(listed))
			for _, name := range listed {
				if inSet(allowed, name) {
					kept = append(kept, name)
				}
			}
			// A filtered name proves the trace has out-of-scope spans. Reaching
			// MaxTraceListedServices means the list may have been truncated, so
			// the aggregates cannot be verified either. In both cases
			// span_count/error_count count spans of unreadable services, so they
			// are omitted rather than understated.
			if len(kept) != len(listed) || len(listed) >= queryapp.MaxTraceListedServices {
				item.SpanCount, item.ErrorCount = nil, nil
				item.Services = &kept
			}
		}
		items = append(items, item)
	}
	in.Items = items
	return in
}

// Detail implements GET /traces/{trace_id}: spans of out-of-scope services are
// removed from the response and every aggregate is recomputed from the kept
// spans. A trace that has no span in scope is answered as 404 NOT_FOUND.
func (d *Traces) Detail(ctx context.Context, traceID kernel.TraceID, rng kernel.TimeRange) (queryapp.TraceDetailResponse, error) {
	allowed, all, err := scopeOf(ctx, d.resolver)
	if err != nil {
		return queryapp.TraceDetailResponse{}, err
	}
	resp, err := d.base.Detail(ctx, traceID, rng)
	if err != nil {
		return resp, err
	}
	if all {
		return resp, nil
	}
	redacted, removed := RedactTraceDetail(resp, allowed)
	if len(redacted.Spans) == 0 {
		return queryapp.TraceDetailResponse{}, errNotFound("trace", string(traceID))
	}
	if removed > 0 {
		d.logger.DebugContext(ctx, "query: mcp scope redacted trace spans",
			"trace_id", string(traceID), "redacted_spans", removed)
	}
	return redacted, nil
}

// RedactTraceDetail removes the spans of services outside allowed and recomputes
// the aggregates that derive from them (services, span_count, start/duration,
// service_stats). Edge aggregates keep only the edges whose both endpoints are
// in scope; unreported calls of out-of-scope services are dropped. It returns
// the number of removed spans.
//
// depth/offset_us of the kept spans stay relative to the original trace start;
// when the root span itself is out of scope the response starts at the earliest
// kept span and redacted_spans/incomplete flag the partial view.
func RedactTraceDetail(in queryapp.TraceDetailResponse, allowed map[string]struct{}) (queryapp.TraceDetailResponse, int) {
	kept := make([]queryapp.SpanDTO, 0, len(in.Spans))
	for _, sp := range in.Spans {
		if inSet(allowed, sp.Service) {
			kept = append(kept, sp)
		}
	}
	if len(kept) == len(in.Spans) {
		return in, 0
	}
	out := in
	out.Spans = kept
	out.SpanCount = len(kept)
	out.RedactedSpans = len(in.Spans) - len(kept)
	out.Incomplete = in.Incomplete || out.RedactedSpans > 0

	// services: sorted distinct services of the kept spans.
	serviceSet := make(map[string]struct{}, len(kept))
	for _, sp := range kept {
		serviceSet[sp.Service] = struct{}{}
	}
	out.Services = sortedNames(serviceSet)

	// start/duration/status from the kept spans (kept is in assembly preorder).
	if len(kept) > 0 {
		start, end := kept[0].StartUS, kept[0].StartUS+kept[0].DurationUS
		for _, sp := range kept[1:] {
			if sp.StartUS < start {
				start = sp.StartUS
			}
			if finish := sp.StartUS + sp.DurationUS; finish > end {
				end = finish
			}
		}
		out.StartUS, out.DurationUS = start, end-start
		out.Status = kept[0].Status
	}

	// service_stats: recomputed, ordered by earliest span start then name.
	type stat struct {
		spanCount, errorCount int
		busyUS                int64
		firstUS               int64
		seen                  bool
	}
	stats := make(map[string]*stat, len(serviceSet))
	for _, sp := range kept {
		st := stats[sp.Service]
		if st == nil {
			st = &stat{}
			stats[sp.Service] = st
		}
		st.spanCount++
		if sp.Status == "ERROR" {
			st.errorCount++
		}
		st.busyUS += sp.SelfUS
		if !st.seen || sp.StartUS < st.firstUS {
			st.firstUS, st.seen = sp.StartUS, true
		}
	}
	names := make([]string, 0, len(stats))
	for name := range stats {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		a, b := stats[names[i]], stats[names[j]]
		if a.firstUS != b.firstUS {
			return a.firstUS < b.firstUS
		}
		return names[i] < names[j]
	})
	serviceStats := make([]queryapp.ServiceStatDTO, 0, len(names))
	for _, name := range names {
		st := stats[name]
		serviceStats = append(serviceStats, queryapp.ServiceStatDTO{
			Service:    name,
			SpanCount:  st.spanCount,
			ErrorCount: st.errorCount,
			BusyUS:     st.busyUS,
		})
	}
	out.ServiceStats = serviceStats

	edges := make([]queryapp.TraceEdgeDTO, 0, len(in.Edges))
	for _, e := range in.Edges {
		if inSet(allowed, e.From) && inSet(allowed, e.To) {
			edges = append(edges, e)
		}
	}
	out.Edges = edges

	if len(in.UnreportedCalls) > 0 {
		calls := make([]queryapp.UnreportedCallDTO, 0, len(in.UnreportedCalls))
		for _, c := range in.UnreportedCalls {
			if inSet(allowed, c.Service) {
				calls = append(calls, c)
			}
		}
		out.UnreportedCalls = calls
	}
	return out, out.RedactedSpans
}
