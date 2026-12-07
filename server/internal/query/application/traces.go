package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Trace list limits (docs/api.md §4.1: limit/cursor are the same as for logs).
const (
	// DefaultTraceLimit is the page size used when ListTracesRequest.Limit is 0.
	DefaultTraceLimit = 100
	// MaxTraceLimit is the largest accepted page size.
	MaxTraceLimit = 1000
	// MaxTraceMinDurationMS caps the min_duration_ms filter.
	MaxTraceMinDurationMS = 86_400_000
	// MaxTraceServices is the largest number of service filters of one trace
	// list query (involved_service shares the limit).
	MaxTraceServices = 10
	// MaxTraceListedServices caps the per-trace `services` list of one list item
	// (docs/api.md §4.1); the counts still cover every span of the trace.
	MaxTraceListedServices = 20
)

// TraceService implements GET /traces and GET /traces/{trace_id}
// (docs/api.md §4). Trace details merge hot spans with S3 span segments and are
// assembled by the domain TraceAssembler.
type TraceService struct {
	policy *querydomain.WindowPolicy
	hot    tracingdomain.HotSpanRepository
	// summarizer is the optional aggregate capability of hot (nil when the
	// repository cannot summarize a list page, in which case span_count,
	// services and error_count are omitted instead of guessed).
	summarizer   tracingdomain.TraceSummarizer
	cold         tracingdomain.ColdSpanReader
	cursorSecret []byte
	cursorTTL    time.Duration
	clock        kernel.Clock
	logger       *slog.Logger
	budget       kernel.ScanBudget
	maxSpans     int
}

// NewTraceService returns the trace use-case service. It requires the hot span
// repository; the cold span reader is optional (trace details then only contain
// hot spans and carry a cold_unavailable warning).
func NewTraceService(cfg Config) (*TraceService, error) {
	if err := cfg.validateTimings(); err != nil {
		return nil, err
	}
	if err := cfg.requireCursorSecret(); err != nil {
		return nil, err
	}
	if cfg.HotSpans == nil {
		return nil, errors.New("query: nil HotSpanRepository")
	}
	if cfg.MaxSpansPerTrace < 0 {
		return nil, fmt.Errorf("query: MaxSpansPerTrace must be >= 0, got %d", cfg.MaxSpansPerTrace)
	}
	policy, err := cfg.policy()
	if err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	var summarizer tracingdomain.TraceSummarizer
	if s, ok := cfg.HotSpans.(tracingdomain.TraceSummarizer); ok {
		summarizer = s
	}
	return &TraceService{
		policy:       policy,
		hot:          cfg.HotSpans,
		summarizer:   summarizer,
		cold:         cfg.ColdSpans,
		cursorSecret: cfg.CursorSecret,
		cursorTTL:    cfg.CursorTTL,
		clock:        cfg.Clock,
		logger:       cfg.Logger,
		budget:       cfg.Budget,
		maxSpans:     cfg.MaxSpansPerTrace,
	}, nil
}

// Policy exposes the window policy used by this service.
func (s *TraceService) Policy() *querydomain.WindowPolicy { return s.policy }

// ListTracesRequest is the normalized input of GET /traces (docs/api.md §4.1).
type ListTracesRequest struct {
	// Range is the requested event-time window; it is required and at most
	// TraceListWindow (7d).
	Range kernel.TimeRange
	// Services matches the root span service (OR, ≤ MaxQueryServices).
	Services []string
	// InvolvedServices keeps traces with at least one span of any listed
	// service inside the window (OR, ≤ MaxQueryServices); it is ANDed with
	// Services, which still matches the root span only. Empty means no filter.
	InvolvedServices []string
	// Name is a root span name prefix.
	Name string
	// Status filters by root span status: ERROR, OK, UNSET or "" (any).
	Status string
	// MinDurationMS keeps roots with duration >= MinDurationMS.
	MinDurationMS int64
	// Sort is "start_desc" (default) or "duration_desc".
	Sort string
	// Limit is the page size 1..MaxTraceLimit (0 means DefaultTraceLimit).
	Limit int
	// Cursor is the next_cursor of the previous page ("" for the first page).
	Cursor string
}

// List implements GET /traces (docs/api.md §4.1): root spans only (sampled or
// erroneous traces), hot tables, cursor pagination.
func (s *TraceService) List(ctx context.Context, req ListTracesRequest) (TraceListResponse, error) {
	started := time.Now()
	if req.Range.IsZero() {
		return TraceListResponse{}, kernel.ErrTimeRangeRequired
	}
	if req.Range.FromUS() >= req.Range.ToUS() {
		return TraceListResponse{}, kernel.ErrTimeRangeInvalid
	}
	if len(req.Services) > MaxTraceServices {
		return TraceListResponse{}, fmt.Errorf("%w: too many services", ErrInvalidRequest)
	}
	if len(req.InvolvedServices) > MaxTraceServices {
		return TraceListResponse{}, fmt.Errorf("%w: too many involved services", ErrInvalidRequest)
	}
	services, err := normalizeTraceServices(req.Services, "service")
	if err != nil {
		return TraceListResponse{}, err
	}
	involved, err := normalizeTraceServices(req.InvolvedServices, "involved_service")
	if err != nil {
		return TraceListResponse{}, err
	}
	name := strings.TrimSpace(req.Name)

	var status *tracingdomain.SpanStatus
	if rawStatus := strings.ToUpper(strings.TrimSpace(req.Status)); rawStatus != "" {
		st, ok := tracingdomain.ParseSpanStatus(rawStatus)
		if !ok {
			return TraceListResponse{}, fmt.Errorf("%w: status must be ERROR|OK|UNSET, got %q", ErrInvalidRequest, req.Status)
		}
		status = &st
	}

	if req.MinDurationMS < 0 || req.MinDurationMS > MaxTraceMinDurationMS {
		return TraceListResponse{}, fmt.Errorf("%w: min_duration_ms must be 0..%d, got %d", ErrInvalidRequest, MaxTraceMinDurationMS, req.MinDurationMS)
	}

	sortOrder := strings.ToLower(strings.TrimSpace(req.Sort))
	if sortOrder == "" {
		sortOrder = tracingdomain.SortStartDesc.String()
	}
	var spanSort tracingdomain.SpanSort
	switch sortOrder {
	case tracingdomain.SortStartDesc.String():
		spanSort = tracingdomain.SortStartDesc
	case tracingdomain.SortDurationDesc.String():
		spanSort = tracingdomain.SortDurationDesc
	default:
		return TraceListResponse{}, fmt.Errorf("%w: sort must be start_desc or duration_desc, got %q", ErrInvalidRequest, req.Sort)
	}

	limit := req.Limit
	switch {
	case limit < 0 || limit > MaxTraceLimit:
		return TraceListResponse{}, fmt.Errorf("%w: limit must be 1..%d, got %d", ErrInvalidRequest, MaxTraceLimit, limit)
	case limit == 0:
		limit = DefaultTraceLimit
	}

	now := s.clock.Now()
	var (
		warnings []WarningCode
		clamped  bool
	)
	filter := querydomain.TraceFilter{
		Services:         services,
		InvolvedServices: involved,
		NamePrefix:       name,
		Status:           strings.ToUpper(strings.TrimSpace(req.Status)),
		MinDurationUS:    req.MinDurationMS * 1000,
		Sort:             spanSort.String(),
		Route:            querydomain.RouteHot,
	}
	filterHash := querydomain.HashTraceFilter(filter)

	rng := req.Range
	var after *tracingdomain.SpanPosition
	if req.Cursor != "" {
		cursor, err := querydomain.DecodeCursor(s.cursorSecret, req.Cursor, now)
		if err != nil {
			return TraceListResponse{}, fmt.Errorf("%w: %s", ErrInvalidCursor, err)
		}
		if cursor.FilterHash != filterHash || cursor.Order != spanSort.String() {
			return TraceListResponse{}, fmt.Errorf("%w: cursor does not match the current filters", ErrInvalidCursor)
		}
		traceID, err := kernel.ParseTraceID(cursor.LastID)
		if err != nil {
			return TraceListResponse{}, fmt.Errorf("%w: invalid position", ErrInvalidCursor)
		}
		rng = kernel.MustTimeRange(cursor.FromUS, cursor.ToUS)
		after = &tracingdomain.SpanPosition{
			StartUS:    cursor.LastTsUS,
			DurationUS: cursor.LastDurationUS,
			TraceID:    traceID,
		}
	} else {
		if err := s.policy.Check(querydomain.KindTraceList, rng, now); err != nil {
			return TraceListResponse{}, err
		}
		clampedRng, wasClamped, ok := s.policy.ClampToRetention(rng, querydomain.KindTraceList, now)
		if !ok {
			return TraceListResponse{}, &querydomain.WindowError{
				Code:            querydomain.CodeTimeRangeOutOfRetention,
				Kind:            querydomain.KindTraceList,
				MaxWindow:       s.policy.MaxWindow(querydomain.KindTraceList),
				Window:          rng.Size(),
				RetentionFromUS: s.policy.RetentionFloorUS(querydomain.KindTraceList, now),
			}
		}
		rng = clampedRng
		clamped = wasClamped
		if clamped {
			warnings = appendWarning(warnings, WarningWindowClamped)
		}
	}

	page, err := s.listRoots(ctx, tracingdomain.SpanQuery{
		Range:            rng,
		InvolvedServices: involved,
		NamePrefix:       name,
		Status:           status,
		MinDurationUS:    req.MinDurationMS * 1000,
		Sort:             spanSort,
		Limit:            limit,
		After:            after,
	}, services)
	if err != nil {
		return TraceListResponse{}, backendError("trace list", err)
	}

	aggregates := s.summarizePage(ctx, page.Items, rng)
	items := make([]TraceSummaryDTO, len(page.Items))
	for i := range page.Items {
		span := &page.Items[i]
		items[i] = TraceSummaryDTO{
			TraceID:     string(span.TraceID),
			RootService: span.Service,
			RootName:    span.Name,
			StartUS:     span.StartUS,
			DurationUS:  span.DurationUS,
			Status:      span.Status.String(),
		}
		if agg, ok := aggregates[span.TraceID]; ok {
			spanCount, errorCount := agg.SpanCount, agg.ErrorCount
			// The contract is a sorted, distinct list capped at
			// MaxTraceListedServices; the repository already sorts, this keeps
			// the promise for any TraceSummarizer implementation.
			listed := append([]string(nil), agg.Services...)
			sort.Strings(listed)
			if len(listed) > MaxTraceListedServices {
				listed = listed[:MaxTraceListedServices]
			}
			if listed == nil {
				listed = []string{}
			}
			items[i].SpanCount = &spanCount
			items[i].ErrorCount = &errorCount
			items[i].Services = &listed
		}
	}
	resp := TraceListResponse{
		Items:    items,
		Window:   QueryWindow{FromUS: rng.FromUS(), ToUS: rng.ToUS(), Clamped: clamped},
		Stats:    QueryStats{Path: querydomain.RouteHot.String()},
		Warnings: warnings,
	}
	if resp.Warnings == nil {
		resp.Warnings = []WarningCode{}
	}
	if page.HasMore && len(page.Items) > 0 {
		last := page.Items[len(page.Items)-1]
		cursor := querydomain.Cursor{
			Version:        querydomain.CursorVersion,
			FromUS:         rng.FromUS(),
			ToUS:           rng.ToUS(),
			LastTsUS:       last.StartUS,
			LastID:         string(last.TraceID),
			LastDurationUS: last.DurationUS,
			Order:          spanSort.String(),
			FilterHash:     filterHash,
			ExpUS:          now.Add(s.cursorTTL).UnixMicro(),
		}
		token, err := cursor.Encode(s.cursorSecret)
		if err != nil {
			return TraceListResponse{}, fmt.Errorf("query: encode next cursor: %w", err)
		}
		resp.NextCursor = &token
	}
	resp.Stats.ElapsedMS = time.Since(started).Milliseconds()
	return resp, nil
}

// normalizeTraceServices trims, validates and de-duplicates a service filter
// list. param names the query parameter in the error message.
func normalizeTraceServices(raw []string, param string) ([]string, error) {
	out := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, value := range raw {
		name := strings.TrimSpace(value)
		if name == "" {
			return nil, fmt.Errorf("%w: empty %s name", ErrInvalidRequest, param)
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out, nil
}

// summarizePage returns the span aggregate of one list page (span_count,
// services, error_count) with a single repository call keyed by the page's
// trace ids. Traces without hot spans in the window are absent from the map, so
// their fields are omitted rather than guessed; a failing aggregate degrades to
// the plain root summary (the fields are additive and optional).
func (s *TraceService) summarizePage(ctx context.Context, roots []tracingdomain.Span, rng kernel.TimeRange) map[kernel.TraceID]tracingdomain.TraceSpanAggregate {
	if s.summarizer == nil || len(roots) == 0 {
		return nil
	}
	ids := make([]kernel.TraceID, 0, len(roots))
	seen := make(map[kernel.TraceID]struct{}, len(roots))
	for i := range roots {
		id := roots[i].TraceID
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	aggregates, err := s.summarizer.SummarizeTraces(ctx, ids, rng)
	if err != nil {
		s.logger.WarnContext(ctx, "query: trace list aggregate failed, omitting span_count/services/error_count", "error", err)
		return nil
	}
	return aggregates
}

// listRoots runs the root span query. The domain port filters one service, so a
// multi-service request fans out (bounded by the number of services, which the
// API caps) and merges the pages in the query sort order.
func (s *TraceService) listRoots(ctx context.Context, q tracingdomain.SpanQuery, services []string) (tracingdomain.RootPage, error) {
	limit := q.Limit
	if limit == 0 {
		limit = DefaultTraceLimit
	}
	// One extra row tells whether the merged result has more rows.
	fetch := limit
	if fetch < MaxTraceLimit {
		fetch++
	}
	if len(services) <= 1 {
		if len(services) == 1 {
			q.Service = services[0]
		}
		q.Limit = fetch
		page, err := s.hot.ListRoots(ctx, q)
		if err != nil {
			return tracingdomain.RootPage{}, err
		}
		return mergeRootPages(q.Sort, limit, page), nil
	}

	pages := make([]tracingdomain.RootPage, len(services))
	errs := make([]error, len(services))
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	for i, service := range services {
		wg.Add(1)
		go func(i int, service string) {
			defer wg.Done()
			legQuery := q
			legQuery.Service = service
			legQuery.Limit = fetch
			page, err := s.hot.ListRoots(runCtx, legQuery)
			if err != nil {
				errs[i] = err
				cancel()
				return
			}
			pages[i] = page
		}(i, service)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return tracingdomain.RootPage{}, err
		}
	}
	return mergeRootPages(q.Sort, limit, pages...), nil
}

// mergeRootPages merges root pages in the query sort order, de-duplicating by
// trace id (the same trace can be a root of several service filters).
func mergeRootPages(spanSort tracingdomain.SpanSort, limit int, pages ...tracingdomain.RootPage) tracingdomain.RootPage {
	idx := make([]int, len(pages))
	seen := make(map[kernel.TraceID]struct{})
	out := tracingdomain.RootPage{Items: make([]tracingdomain.Span, 0, limit)}
	for {
		best := -1
		for i, p := range pages {
			if idx[i] >= len(p.Items) {
				continue
			}
			if best < 0 || rootSpanBefore(spanSort, &p.Items[idx[i]], &pages[best].Items[idx[best]]) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		span := pages[best].Items[idx[best]]
		idx[best]++
		if _, dup := seen[span.TraceID]; dup {
			continue
		}
		if len(out.Items) == limit {
			out.HasMore = true
			return out
		}
		seen[span.TraceID] = struct{}{}
		out.Items = append(out.Items, span)
	}
	for i, p := range pages {
		if idx[i] < len(p.Items) || p.HasMore {
			out.HasMore = true
			break
		}
	}
	return out
}

// rootSpanBefore reports whether a sorts before b in the trace list sort.
func rootSpanBefore(spanSort tracingdomain.SpanSort, a, b *tracingdomain.Span) bool {
	if spanSort == tracingdomain.SortDurationDesc {
		if a.DurationUS != b.DurationUS {
			return a.DurationUS > b.DurationUS
		}
		return a.TraceID > b.TraceID
	}
	if a.StartUS != b.StartUS {
		return a.StartUS > b.StartUS
	}
	return a.TraceID > b.TraceID
}

// Detail implements GET /traces/{trace_id} (docs/api.md §4.2): hot and cold
// spans are fetched in parallel, merged and de-duplicated by (trace_id,
// span_id), then assembled by domain.AssembleTrace. A failing or budget-limited
// cold path degrades to the hot spans with a warning instead of failing the
// request.
func (s *TraceService) Detail(ctx context.Context, traceID kernel.TraceID, rng kernel.TimeRange) (TraceDetailResponse, error) {
	started := time.Now()
	if !traceID.Valid() {
		return TraceDetailResponse{}, fmt.Errorf("%w: %v", ErrInvalidRequest, kernel.ErrInvalidTraceID)
	}
	if rng.IsZero() {
		return TraceDetailResponse{}, kernel.ErrTimeRangeRequired
	}
	if rng.FromUS() >= rng.ToUS() {
		return TraceDetailResponse{}, kernel.ErrTimeRangeInvalid
	}
	now := s.clock.Now()
	if err := s.policy.Check(querydomain.KindTraceDetail, rng, now); err != nil {
		return TraceDetailResponse{}, err
	}
	clampedRng, clamped, ok := s.policy.ClampToRetention(rng, querydomain.KindTraceDetail, now)
	if !ok {
		return TraceDetailResponse{}, &querydomain.WindowError{
			Code:            querydomain.CodeTimeRangeOutOfRetention,
			Kind:            querydomain.KindTraceDetail,
			MaxWindow:       s.policy.MaxWindow(querydomain.KindTraceDetail),
			Window:          rng.Size(),
			RetentionFromUS: s.policy.RetentionFloorUS(querydomain.KindTraceDetail, now),
		}
	}
	rng = clampedRng

	var warnings []WarningCode
	if clamped {
		warnings = appendWarning(warnings, WarningWindowClamped)
	}

	type legResult struct {
		spans []tracingdomain.Span
		stats kernel.ScanStats
		err   error
	}
	hotCh := make(chan legResult, 1)
	go func() {
		spans, err := s.hot.ByTrace(ctx, traceID, rng)
		hotCh <- legResult{spans: spans, err: err}
	}()
	coldCh := make(chan legResult, 1)
	if s.cold != nil {
		go func() {
			spans, stats, err := s.cold.ByTrace(ctx, traceID, rng, s.budget)
			coldCh <- legResult{spans: spans, stats: stats, err: err}
		}()
	} else {
		warnings = appendWarning(warnings, WarningColdUnavailable)
		coldCh <- legResult{}
	}
	hot, cold := <-hotCh, <-coldCh
	if hot.err != nil {
		return TraceDetailResponse{}, backendError("hot span lookup", hot.err)
	}
	stats := cold.stats
	if cold.err != nil {
		var budget *kernel.BudgetExceededError
		switch {
		case errors.As(cold.err, &budget):
			warnings = appendWarning(warnings, WarningScanTruncated)
		case errors.Is(cold.err, ErrQueryBusy):
			// Q2: the cold leg never got a read slot, so it was not read at all;
			// answer with the retryable busy error (429 QUERY_BUSY) instead of a
			// hot-only trace that looks complete (docs/perf-design.md §3).
			return TraceDetailResponse{}, backendError("cold span lookup", cold.err)
		default:
			warnings = appendWarning(warnings, WarningColdUnavailable)
			s.logger.WarnContext(ctx, "query: cold span leg failed, returning hot spans only", "error", cold.err)
		}
	}
	if cold.err == nil && stats.Truncated {
		warnings = appendWarning(warnings, WarningScanTruncated)
	}

	merged := mergeSpans(hot.spans, cold.spans)
	if len(merged) == 0 {
		if cold.err != nil {
			// The hot leg is empty and the cold leg failed: the trace may exist,
			// so a 404 would be a lie. Surface the backend failure (503) or the
			// budget rejection (400) instead.
			return TraceDetailResponse{}, backendError("cold span lookup", cold.err)
		}
		return TraceDetailResponse{}, fmt.Errorf("%w: trace %s: %w", ErrNotFound, traceID, tracingdomain.ErrNotFound)
	}
	// Cap the spans of one detail (R1-015): a client that forgot to reset its
	// trace id must not be able to make the request walk hundreds of thousands of
	// spans. merged is ordered by (start_us, span_id), so the earliest spans (the
	// trace start and its upper levels) are the ones kept. The cap is the
	// configured query.max_spans_per_trace.
	truncated := false
	if s.maxSpans > 0 && len(merged) > s.maxSpans {
		merged = merged[:s.maxSpans]
		truncated = true
	}
	assembled := querydomain.AssembleTraceLimit(traceID, merged, s.maxSpans)
	if truncated || assembled.Truncated {
		warnings = appendWarning(warnings, WarningSpansTruncated)
	}
	if stats.SkippedSegments > 0 {
		warnings = appendWarning(warnings, WarningSegmentsSkipped)
	}

	spans := make([]SpanDTO, len(assembled.Spans))
	for i := range assembled.Spans {
		row := &assembled.Spans[i]
		spans[i] = SpanDTO{
			SpanID:        string(row.Span.SpanID),
			ParentSpanID:  string(row.Span.ParentSpanID),
			Service:       row.Span.Service,
			Instance:      row.Span.Instance,
			Name:          row.Span.Name,
			Kind:          row.Span.Kind.String(),
			StartUS:       row.Span.StartUS,
			DurationUS:    row.Span.DurationUS,
			SelfUS:        row.SelfUS,
			OffsetUS:      row.OffsetUS,
			Depth:         row.Depth,
			Status:        row.Span.Status.String(),
			StatusMessage: row.Span.StatusMessage,
			Attrs:         row.Span.Attrs,
		}
	}

	path := querydomain.RouteHot.String()
	if s.cold != nil {
		path = querydomain.RouteMixed.String()
	}
	serviceStats := make([]ServiceStatDTO, len(assembled.ServiceStats))
	for i, st := range assembled.ServiceStats {
		serviceStats[i] = ServiceStatDTO{
			Service:    st.Service,
			SpanCount:  st.SpanCount,
			ErrorCount: st.ErrorCount,
			BusyUS:     st.BusyUS,
		}
	}
	edges := make([]TraceEdgeDTO, len(assembled.Edges))
	for i, e := range assembled.Edges {
		edges[i] = TraceEdgeDTO{
			From:    e.From,
			To:      e.To,
			Calls:   e.Calls,
			Errors:  e.Errors,
			TotalUS: e.TotalUS,
		}
	}
	unreported := make([]UnreportedCallDTO, len(assembled.UnreportedCalls))
	for i, call := range assembled.UnreportedCalls {
		unreported[i] = UnreportedCallDTO{
			SpanID:  string(call.SpanID),
			Service: call.Service,
			Name:    call.Name,
			Peer:    call.Peer,
		}
	}
	segments := stats.ScannedSegments
	if len(hot.spans) > 0 {
		segments++
	}
	return TraceDetailResponse{
		TraceID:         string(assembled.TraceID),
		StartUS:         assembled.StartUS,
		DurationUS:      assembled.DurationUS,
		SpanCount:       assembled.SpanCount,
		Services:        assembled.Services,
		Status:          assembled.Status.String(),
		Incomplete:      assembled.Incomplete || truncated || assembled.Truncated,
		OrphanCount:     assembled.OrphanCount,
		Spans:           spans,
		ServiceStats:    serviceStats,
		Edges:           edges,
		UnreportedCalls: unreported,
		Stats: TraceStatsDTO{
			Path:            path,
			ScannedSegments: segments,
			ElapsedMS:       time.Since(started).Milliseconds(),
			SkippedSegments: stats.SkippedSegments,
		},
		Warnings: warnings,
	}, nil
}

// mergeSpans merges two span lists, de-duplicating by (trace_id, span_id). Hot
// spans win over cold copies; the result is ordered by (start_us, trace_id,
// span_id) so the assembler input is deterministic.
func mergeSpans(groups ...[]tracingdomain.Span) []tracingdomain.Span {
	total := 0
	for _, g := range groups {
		total += len(g)
	}
	if total == 0 {
		return nil
	}
	type key struct {
		trace kernel.TraceID
		span  kernel.SpanID
	}
	seen := make(map[key]struct{}, total)
	out := make([]tracingdomain.Span, 0, total)
	for _, g := range groups {
		for _, sp := range g {
			k := key{trace: sp.TraceID, span: sp.SpanID}
			if _, ok := seen[k]; ok {
				continue
			}
			seen[k] = struct{}{}
			out = append(out, sp)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Less(&out[j]) })
	return out
}
