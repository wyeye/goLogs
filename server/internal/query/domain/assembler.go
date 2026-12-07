package domain

import (
	"sort"

	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// MaxTraceSpans is the largest number of spans one trace detail assembles
// (R1-015). A client that forgets to reset its trace id must not be able to make
// a detail request allocate and walk an unbounded number of spans.
const MaxTraceSpans = 50_000

// AssembledSpan is one span of an assembled trace, annotated for display
// (docs/api.md §4.2).
type AssembledSpan struct {
	// Span is the span fact.
	Span tracingdomain.Span
	// SelfUS is the self time: DurationUS minus the union of the intervals of
	// its children, clipped to the span's own interval (never negative).
	SelfUS int64
	// OffsetUS is Span.StartUS relative to the trace start (min start_us).
	OffsetUS int64
	// Depth is the distance from the root (roots are 0).
	Depth int
}

// AssembledTrace is the read-side Trace view of docs/api.md §4.2.
type AssembledTrace struct {
	// TraceID is the trace id (from the argument or the first span).
	TraceID kernel.TraceID
	// StartUS is the earliest span start time; DurationUS is
	// max(start+duration) - StartUS.
	StartUS    int64
	DurationUS int64
	// SpanCount is the number of distinct spans (duplicate ids collapse).
	SpanCount int
	// Services is the sorted unique list of span services.
	Services []string
	// Status is ERROR when any span is ERROR, otherwise OK when any span is OK,
	// otherwise UNSET.
	Status tracingdomain.SpanStatus
	// Incomplete reports that the trace may be missing spans: an orphan exists
	// or no real root (span without parent) was part of the input.
	Incomplete bool
	// OrphanCount is the number of spans whose parent is absent, is the span
	// itself or had to be detached to break a cycle. Such spans are hung out as
	// extra roots.
	OrphanCount int
	// Truncated reports that more than MaxTraceSpans spans were offered and only
	// the earliest ones were assembled (R1-015).
	Truncated bool
	// ServiceStats is the per-service summary, ordered by the first span start
	// of the service (docs/api.md §4.2).
	ServiceStats []ServiceStat
	// Edges aggregates every parent->child span pair whose services differ.
	Edges []TraceEdge
	// UnreportedCalls lists the CLIENT spans that look like remote calls but
	// have no child span in the trace.
	UnreportedCalls []UnreportedCall
	// Spans is the pre-order forest, siblings ordered by (start_us, span_id).
	Spans []AssembledSpan
}

// AssembleTrace builds the forest of spans of one trace
// (docs/domain-model.md §4 TraceAssembler): it deduplicates spans by span id,
// treats spans with a missing/already-in-a-cycle parent as extra roots, marks
// the trace incomplete, orders the rows pre-order by (start_us, span_id) and
// computes depth, offset_us and self_us.
//
// The function is pure and defensive: it tolerates duplicate spans, missing
// parents, self-parents, cycles, clock-skewed children (starting before their
// parent) and zero-duration spans, and it never panics on inconsistent input.
func AssembleTrace(traceID kernel.TraceID, spans []tracingdomain.Span) AssembledTrace {
	return AssembleTraceLimit(traceID, spans, MaxTraceSpans)
}

// AssembleTraceLimit is AssembleTrace with an explicit span cap: maxSpans <= 0
// means "no limit". It exists so tests (and a future operator setting) can raise
// the cap; production code uses AssembleTrace.
func AssembleTraceLimit(traceID kernel.TraceID, spans []tracingdomain.Span, maxSpans int) AssembledTrace {
	out := AssembledTrace{
		TraceID:         traceID,
		Services:        []string{},
		Spans:           []AssembledSpan{},
		ServiceStats:    []ServiceStat{},
		Edges:           []TraceEdge{},
		UnreportedCalls: []UnreportedCall{},
	}
	spans, out.Truncated = capTraceSpans(spans, maxSpans)
	byID := make(map[kernel.SpanID]tracingdomain.Span, len(spans))
	unique := make([]tracingdomain.Span, 0, len(spans))
	for _, s := range spans {
		if s.SpanID == "" {
			continue
		}
		if traceID != "" && s.TraceID != "" && s.TraceID != traceID {
			// A span of another trace must not leak into this view.
			continue
		}
		if _, ok := byID[s.SpanID]; ok {
			// Crash replay/segment overlap: keep the first copy.
			continue
		}
		byID[s.SpanID] = s
		unique = append(unique, s)
	}
	if len(unique) == 0 {
		return out
	}
	if out.TraceID == "" {
		out.TraceID = unique[0].TraceID
	}
	out.SpanCount = len(unique)

	start, end := unique[0].StartUS, unique[0].StartUS+unique[0].DurationUS
	for _, s := range unique[1:] {
		if s.StartUS < start {
			start = s.StartUS
		}
		if e := s.StartUS + s.DurationUS; e > end {
			end = e
		}
	}
	out.StartUS, out.DurationUS = start, end-start

	// effective parents: "" marks a root of the displayed forest.
	parent := make(map[kernel.SpanID]kernel.SpanID, len(unique))
	orphans := 0
	hasRealRoot := false
	for _, s := range unique {
		p := s.ParentSpanID
		switch {
		case p == "":
			parent[s.SpanID] = ""
			hasRealRoot = true
		case p == s.SpanID:
			// Self-parent: defensive, hang it out as an orphan root.
			parent[s.SpanID] = ""
			orphans++
		default:
			if _, ok := byID[p]; !ok {
				parent[s.SpanID] = ""
				orphans++
				continue
			}
			parent[s.SpanID] = p
		}
	}
	orphans += breakCycles(unique, parent)

	children := make(map[kernel.SpanID][]kernel.SpanID, len(unique))
	roots := make([]kernel.SpanID, 0, 4)
	for _, s := range unique {
		if p := parent[s.SpanID]; p != "" {
			children[p] = append(children[p], s.SpanID)
			continue
		}
		roots = append(roots, s.SpanID)
	}
	sortByStart := func(ids []kernel.SpanID) {
		sort.Slice(ids, func(i, j int) bool {
			a, b := byID[ids[i]], byID[ids[j]]
			if a.StartUS != b.StartUS {
				return a.StartUS < b.StartUS
			}
			return a.SpanID < b.SpanID
		})
	}
	sortByStart(roots)
	for _, ids := range children {
		sortByStart(ids)
	}

	// Pre-order traversal with an explicit stack (R1-015): the depth of a trace
	// equals its parent-chain length, which can be as large as the number of
	// spans, so recursion is not an option. visited guards against any residual
	// cycle. The stack holds at most one frame per span.
	type frame struct {
		id    kernel.SpanID
		depth int
	}
	visited := make(map[kernel.SpanID]bool, len(unique))
	stack := make([]frame, 0, 32)
	for i := len(roots) - 1; i >= 0; i-- {
		stack = append(stack, frame{id: roots[i]})
	}
	for len(stack) > 0 {
		fr := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if visited[fr.id] {
			continue
		}
		visited[fr.id] = true
		s := byID[fr.id]
		covered := coveredByChildren(s, children[fr.id], byID)
		self := s.DurationUS - covered
		if self < 0 {
			self = 0
		}
		out.Spans = append(out.Spans, AssembledSpan{
			Span:     s,
			SelfUS:   self,
			OffsetUS: s.StartUS - start,
			Depth:    fr.depth,
		})
		kids := children[fr.id]
		for i := len(kids) - 1; i >= 0; i-- {
			if !visited[kids[i]] {
				stack = append(stack, frame{id: kids[i], depth: fr.depth + 1})
			}
		}
	}

	// Services and status.
	svc := make(map[string]struct{}, 4)
	status := tracingdomain.StatusUnset
	anyOK := false
	for _, s := range unique {
		if s.Service != "" {
			svc[s.Service] = struct{}{}
		}
		switch s.Status {
		case tracingdomain.StatusError:
			status = tracingdomain.StatusError
		case tracingdomain.StatusOK:
			anyOK = true
		}
	}
	if status != tracingdomain.StatusError && anyOK {
		status = tracingdomain.StatusOK
	}
	out.Status = status
	out.Services = make([]string, 0, len(svc))
	for name := range svc {
		out.Services = append(out.Services, name)
	}
	sort.Strings(out.Services)

	out.OrphanCount = orphans
	out.Incomplete = orphans > 0 || !hasRealRoot
	annotateGraph(&out, unique, byID, parent)
	return out
}

// capTraceSpans enforces MaxTraceSpans. When more spans are offered, it keeps
// the earliest ones (the trace start and its upper levels), which keeps the tree
// displayable, and reports that the result is truncated.
func capTraceSpans(spans []tracingdomain.Span, maxSpans int) ([]tracingdomain.Span, bool) {
	if maxSpans <= 0 || len(spans) <= maxSpans {
		return spans, false
	}
	cp := make([]tracingdomain.Span, len(spans))
	copy(cp, spans)
	sort.SliceStable(cp, func(i, j int) bool {
		if cp[i].StartUS != cp[j].StartUS {
			return cp[i].StartUS < cp[j].StartUS
		}
		return cp[i].SpanID < cp[j].SpanID
	})
	return cp[:maxSpans], true
}

// breakCycles detects parent cycles of the effective parent map and detaches
// one deterministic member of each cycle (the one with the smallest
// (start_us, span_id)), making it a root. It returns the number of detached
// spans (one per broken cycle).
//
// It is an iterative three-colour walk (R1-015): every span is visited once, so
// the cost is O(n) even for a degenerate parent chain or a single long cycle. A
// per-span chain walk (the previous implementation) was O(n·depth).
func breakCycles(spans []tracingdomain.Span, parent map[kernel.SpanID]kernel.SpanID) int {
	const (
		inProgress uint8 = 1
		done       uint8 = 2
	)
	startOf := make(map[kernel.SpanID]int64, len(spans))
	for _, s := range spans {
		startOf[s.SpanID] = s.StartUS
	}
	state := make(map[kernel.SpanID]uint8, len(spans))
	pos := make(map[kernel.SpanID]int, 16) // span id -> index in path
	path := make([]kernel.SpanID, 0, 16)
	broken := 0
	for _, s := range spans {
		if state[s.SpanID] == done {
			continue
		}
		path = path[:0]
		for cur := s.SpanID; cur != ""; cur = parent[cur] {
			switch state[cur] {
			case done:
				// The chain reaches an already finished (acyclic) region.
				cur = ""
				continue
			case inProgress:
				// cur is on the current path: path[pos[cur]:] is the cycle.
				cycle := path[pos[cur]:]
				canonical := cycle[0]
				for _, id := range cycle[1:] {
					if startOf[id] < startOf[canonical] ||
						(startOf[id] == startOf[canonical] && id < canonical) {
						canonical = id
					}
				}
				parent[canonical] = ""
				broken++
				cur = ""
				continue
			}
			state[cur] = inProgress
			pos[cur] = len(path)
			path = append(path, cur)
		}
		for _, id := range path {
			state[id] = done
			delete(pos, id)
		}
	}
	return broken
}

// coveredByChildren returns the size of the union of the children intervals
// clipped to the interval of s.
func coveredByChildren(s tracingdomain.Span, kids []kernel.SpanID, byID map[kernel.SpanID]tracingdomain.Span) int64 {
	if len(kids) == 0 {
		return 0
	}
	spanFrom, spanTo := s.StartUS, s.StartUS+s.DurationUS
	type interval struct{ from, to int64 }
	clipped := make([]interval, 0, len(kids))
	for _, id := range kids {
		k := byID[id]
		from, to := k.StartUS, k.StartUS+k.DurationUS
		if from < spanFrom {
			from = spanFrom
		}
		if to > spanTo {
			to = spanTo
		}
		if to > from {
			clipped = append(clipped, interval{from: from, to: to})
		}
	}
	if len(clipped) == 0 {
		return 0
	}
	sort.Slice(clipped, func(i, j int) bool {
		if clipped[i].from != clipped[j].from {
			return clipped[i].from < clipped[j].from
		}
		return clipped[i].to < clipped[j].to
	})
	var covered int64
	cur := clipped[0]
	for _, iv := range clipped[1:] {
		if iv.from <= cur.to {
			if iv.to > cur.to {
				cur.to = iv.to
			}
			continue
		}
		covered += cur.to - cur.from
		cur = iv
	}
	covered += cur.to - cur.from
	return covered
}
