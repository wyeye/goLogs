package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// Context endpoint limits (docs/api.md §3.4).
const (
	// DefaultContextCount is the default number of neighbours before/after the
	// anchor.
	DefaultContextCount = 20
	// MaxContextCount is the largest accepted before/after value.
	MaxContextCount = 200
)

// Log context scopes (docs/api.md §3.4).
const (
	// ScopeInstance returns records of the same service and instance.
	ScopeInstance = "instance"
	// ScopeService returns records of the same service.
	ScopeService = "service"
	// ScopeTrace returns records of the same trace.
	ScopeTrace = "trace"
)

// LogsService implements the log search, point lookup and context use cases
// (docs/api.md §3). It routes every query through the QueryWindowPolicy and
// merges the hot and cold paths.
type LogsService struct {
	policy       *querydomain.WindowPolicy
	hot          loggingdomain.HotLogRepository
	cold         loggingdomain.ColdLogReader
	cursorSecret []byte
	cursorTTL    time.Duration
	clock        kernel.Clock
	logger       *slog.Logger
	budget       kernel.ScanBudget
	sealLag      time.Duration
}

// NewLogsService returns a log use-case service. It validates that the hot
// repository, the cold reader, the cursor secret and the window policy are
// present.
func NewLogsService(cfg Config) (*LogsService, error) {
	if err := cfg.validateTimings(); err != nil {
		return nil, err
	}
	if err := cfg.requireCursorSecret(); err != nil {
		return nil, err
	}
	if cfg.HotLogs == nil {
		return nil, errors.New("query: nil HotLogRepository")
	}
	if cfg.ColdLogs == nil {
		return nil, errors.New("query: nil ColdLogReader")
	}
	policy, err := cfg.policy()
	if err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	return &LogsService{
		policy:       policy,
		hot:          cfg.HotLogs,
		cold:         cfg.ColdLogs,
		cursorSecret: cfg.CursorSecret,
		cursorTTL:    cfg.CursorTTL,
		clock:        cfg.Clock,
		logger:       cfg.Logger,
		budget:       cfg.Budget,
		sealLag:      cfg.SealLag,
	}, nil
}

// Policy exposes the window policy used by this service.
func (s *LogsService) Policy() *querydomain.WindowPolicy { return s.policy }

// logSearch is a validated SearchLogsRequest.
type logSearch struct {
	rng      kernel.TimeRange
	services []string
	instance string
	levelMin kernel.Level
	keywords *textindex.KeywordQuery
	traceID  kernel.TraceID
	spanID   kernel.SpanID
	order    loggingdomain.Order
	limit    int
}

// logQuery returns the domain query of the search (without the cursor
// position).
func (q logSearch) logQuery() loggingdomain.LogQuery {
	return loggingdomain.LogQuery{
		Range:    q.rng,
		Services: q.services,
		Instance: q.instance,
		LevelMin: q.levelMin,
		TraceID:  q.traceID,
		SpanID:   q.spanID,
		Keywords: q.keywords,
		Order:    q.order,
		Limit:    q.limit,
	}
}

// filter returns the fingerprint input of the search (without the window).
func (q logSearch) filter(route querydomain.Route) querydomain.LogFilter {
	keywords := ""
	if q.keywords != nil {
		keywords = q.keywords.String()
	}
	return querydomain.LogFilter{
		Services: q.services,
		Instance: q.instance,
		LevelMin: q.levelMin,
		TraceID:  string(q.traceID),
		SpanID:   string(q.spanID),
		Keywords: keywords,
		Order:    q.order.String(),
		Route:    route,
	}
}

// normalizeSearch validates req and fills the defaults.
func (s *LogsService) normalizeSearch(req SearchLogsRequest) (logSearch, error) {
	var out logSearch
	if req.Range.IsZero() {
		return out, kernel.ErrTimeRangeRequired
	}
	if req.Range.FromUS() >= req.Range.ToUS() {
		return out, kernel.ErrTimeRangeInvalid
	}
	out.rng = req.Range

	if len(req.Services) > loggingdomain.MaxQueryServices {
		return out, fmt.Errorf("%w: %d services (max %d)", ErrInvalidRequest, len(req.Services), loggingdomain.MaxQueryServices)
	}
	seen := make(map[string]struct{}, len(req.Services))
	for _, raw := range req.Services {
		name := strings.TrimSpace(raw)
		if name == "" {
			return out, fmt.Errorf("%w: empty service name", ErrInvalidRequest)
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out.services = append(out.services, name)
	}
	out.instance = strings.TrimSpace(req.Instance)

	out.levelMin = req.LevelMin
	if out.levelMin == 0 {
		out.levelMin = kernel.LevelDebug
	}
	if !out.levelMin.Valid() {
		return out, fmt.Errorf("%w: invalid level_min %d", ErrInvalidRequest, uint8(req.LevelMin))
	}

	if req.Q != "" {
		kq, err := textindex.ParseKeywords(req.Q)
		if err != nil {
			return out, fmt.Errorf("%w: invalid q %q: %v", ErrInvalidRequest, req.Q, err)
		}
		if kq.HasContains() && len(out.services) == 0 {
			// contains: does not use the token Bloom, so the cold path can only
			// bound the scan with a service filter (docs/api.md §3.2).
			return out, ErrServiceRequired
		}
		out.keywords = kq
	}

	traceID, err := kernel.ParseTraceID(strings.ToLower(strings.TrimSpace(req.TraceID)))
	if err != nil {
		return out, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	out.traceID = traceID
	spanID, err := kernel.ParseSpanID(strings.ToLower(strings.TrimSpace(req.SpanID)))
	if err != nil {
		return out, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if !spanID.IsZero() && traceID.IsZero() {
		return out, fmt.Errorf("%w: span_id requires trace_id", ErrInvalidRequest)
	}
	out.spanID = spanID

	switch strings.ToLower(strings.TrimSpace(req.Order)) {
	case "", loggingdomain.OrderDesc.String():
		out.order = loggingdomain.OrderDesc
	case loggingdomain.OrderAsc.String():
		out.order = loggingdomain.OrderAsc
	default:
		return out, fmt.Errorf("%w: order must be desc or asc, got %q", ErrInvalidRequest, req.Order)
	}

	switch {
	case req.Limit < 0 || req.Limit > loggingdomain.MaxLogLimit:
		return out, fmt.Errorf("%w: limit must be 1..%d, got %d", ErrInvalidRequest, loggingdomain.MaxLogLimit, req.Limit)
	case req.Limit == 0:
		out.limit = loggingdomain.DefaultLogLimit
	default:
		out.limit = req.Limit
	}
	return out, nil
}

// Search implements GET /logs (docs/api.md §3.1): window policy, retention
// clamping, hot/cold/mixed routing, near-real-time gap, merging and cursor
// pagination.
func (s *LogsService) Search(ctx context.Context, req SearchLogsRequest) (SearchLogsResponse, error) {
	started := time.Now()
	search, err := s.normalizeSearch(req)
	if err != nil {
		return SearchLogsResponse{}, err
	}
	now := s.clock.Now()
	plan := s.policy.PlanLogs(querydomain.LogWindowRequest{
		LevelMin:    search.levelMin,
		HasKeywords: search.keywords != nil,
		HasTraceID:  !search.traceID.IsZero(),
		Services:    len(search.services),
	})
	filterHash := querydomain.HashLogFilter(search.filter(plan.Route))

	var (
		warnings []WarningCode
		clamped  bool
		after    *loggingdomain.LogPosition
	)
	if req.Cursor != "" {
		cursor, err := querydomain.DecodeCursor(s.cursorSecret, req.Cursor, now)
		if err != nil {
			return SearchLogsResponse{}, fmt.Errorf("%w: %s", ErrInvalidCursor, err)
		}
		if cursor.FilterHash != filterHash || cursor.Order != search.order.String() {
			return SearchLogsResponse{}, fmt.Errorf("%w: cursor does not match the current filters", ErrInvalidCursor)
		}
		id, err := kernel.ParseRecordID(cursor.LastID)
		if err != nil {
			return SearchLogsResponse{}, fmt.Errorf("%w: invalid position", ErrInvalidCursor)
		}
		// Later pages keep the window of the cursor (docs/api.md §3.1).
		search.rng = kernel.MustTimeRange(cursor.FromUS, cursor.ToUS)
		after = &loggingdomain.LogPosition{TsUS: cursor.LastTsUS, ID: id}
	} else {
		if err := s.policy.Check(plan.Kind, search.rng, now); err != nil {
			return SearchLogsResponse{}, err
		}
		rng, wasClamped, ok := s.policy.ClampToRetention(search.rng, plan.Kind, now)
		if !ok {
			return SearchLogsResponse{}, &querydomain.WindowError{
				Code:            querydomain.CodeTimeRangeOutOfRetention,
				Kind:            plan.Kind,
				MaxWindow:       plan.MaxWindow,
				Window:          search.rng.Size(),
				RetentionFromUS: s.policy.RetentionFloorUS(plan.Kind, now),
			}
		}
		search.rng = rng
		clamped = wasClamped
		if clamped {
			warnings = appendWarning(warnings, WarningWindowClamped)
		}
	}

	// Near-real-time gap: the newest minutes are only partially sealed in S3
	// (docs/architecture.md §4). It matters only for levels the hot tables do
	// not hold completely.
	if plan.Route.IncludesCold() && search.levelMin < s.policy.HotMinLevel() && s.recentGap(search.rng, now) {
		warnings = appendWarning(warnings, WarningRecentGap)
	}

	q := search.logQuery()
	q.After = after
	page, stats, extraWarnings, err := s.run(ctx, q, plan.Route, now)
	if err != nil {
		return SearchLogsResponse{}, err
	}
	for _, w := range extraWarnings {
		warnings = appendWarning(warnings, w)
	}

	var recentGap *RecentGapDTO
	if hasWarningCode(warnings, WarningRecentGap) {
		recentGap = s.recentGapDetail(search.rng, now)
	}

	items := make([]LogRecordDTO, len(page.Items))
	for i := range page.Items {
		items[i] = NewLogRecordDTO(page.Items[i])
	}
	resp := SearchLogsResponse{
		Items:  items,
		Window: QueryWindow{FromUS: search.rng.FromUS(), ToUS: search.rng.ToUS(), Clamped: clamped},
		Stats: QueryStats{
			Path:            plan.Route.String(),
			ScannedSegments: stats.ScannedSegments,
			ScannedBytes:    stats.ScannedBytes,
			PrunedSegments:  stats.PrunedSegments,
			ScanTruncated:   stats.Truncated,
			SkippedSegments: stats.SkippedSegments,
		},
		Warnings:  warnings,
		RecentGap: recentGap,
	}
	if resp.Warnings == nil {
		resp.Warnings = []WarningCode{}
	}
	if page.HasMore && (len(page.Items) > 0 || page.ResumeAfter != nil) {
		// The cursor continues after the last item, or after the scan frontier
		// when a bounded keyword scan withheld rows beyond it (K-03): then the
		// page may even be empty and the cursor is what pages through a sparse
		// match.
		lastTS, lastID := int64(0), ""
		if page.ResumeAfter != nil {
			lastTS, lastID = page.ResumeAfter.TsUS, page.ResumeAfter.ID.String()
		} else {
			last := page.Items[len(page.Items)-1]
			lastTS, lastID = last.TsUS, last.ID.String()
		}
		cursor := querydomain.Cursor{
			Version:    querydomain.CursorVersion,
			FromUS:     search.rng.FromUS(),
			ToUS:       search.rng.ToUS(),
			LastTsUS:   lastTS,
			LastID:     lastID,
			Order:      search.order.String(),
			FilterHash: filterHash,
			ExpUS:      now.Add(s.cursorTTL).UnixMicro(),
		}
		token, err := cursor.Encode(s.cursorSecret)
		if err != nil {
			return SearchLogsResponse{}, fmt.Errorf("query: encode next cursor: %w", err)
		}
		resp.NextCursor = &token
	}
	resp.Stats.ElapsedMS = time.Since(started).Milliseconds()
	return resp, nil
}

// recentGap reports whether rng reaches into the seal lag of now.
func (s *LogsService) recentGap(rng kernel.TimeRange, now time.Time) bool {
	return rng.ToUS() > now.UnixMicro()-s.sealLag.Microseconds()
}

// recentGapDetail builds the recent_gap object of a log search response. The
// lower bound is now - 2*seal_lag: a segment older than segment_max_age (where
// the default equals seal_lag) is sealed, and another seal_lag covers the
// commit/manifest visibility, so records below the hot level inside
// [now-2*seal_lag, now) are the ones that may still be missing from S3
// (docs/api.md §3.1).
func (s *LogsService) recentGapDetail(rng kernel.TimeRange, now time.Time) *RecentGapDTO {
	nowUS := now.UnixMicro()
	fromUS := rng.FromUS()
	if gapFrom := nowUS - 2*s.sealLag.Microseconds(); gapFrom > fromUS {
		fromUS = gapFrom
	}
	toUS := rng.ToUS()
	if nowUS < toUS {
		toUS = nowUS
	}
	return &RecentGapDTO{
		FromUS:   fromUS,
		ToUS:     toUS,
		MinLevel: s.policy.HotMinLevel().String(),
	}
}

// run executes a log query on the given route and returns the page, the cold
// scan statistics and any extra warnings (scan_truncated, cold_unavailable).
func (s *LogsService) run(ctx context.Context, q loggingdomain.LogQuery, route querydomain.Route, now time.Time) (loggingdomain.LogPage, kernel.ScanStats, []WarningCode, error) {
	switch route {
	case querydomain.RouteHot:
		page, err := s.hot.Query(ctx, q)
		if err != nil {
			return loggingdomain.LogPage{}, kernel.ScanStats{}, nil, backendError("hot log query", err)
		}
		// The hot keyword scan reports its own truncation (R1-017): it maps to
		// stats.scan_truncated and the scan_truncated warning.
		stats := kernel.ScanStats{Truncated: page.ScanTruncated}
		return page, stats, scanWarnings(stats), nil
	case querydomain.RouteCold:
		return s.runCold(ctx, q, now)
	case querydomain.RouteMixed:
		return s.runMixed(ctx, q)
	}
	return loggingdomain.LogPage{}, kernel.ScanStats{}, nil,
		fmt.Errorf("%w: unknown route %d", ErrUnavailable, uint8(route))
}

// runCold runs the S3 query. When the window reaches into the seal lag, the
// hot tables additionally contribute the WARN+ records of the last SealLag so
// recent errors are visible (docs/architecture.md §4).
func (s *LogsService) runCold(ctx context.Context, q loggingdomain.LogQuery, now time.Time) (loggingdomain.LogPage, kernel.ScanStats, []WarningCode, error) {
	limit := q.Limit
	if limit == 0 {
		limit = loggingdomain.DefaultLogLimit
	}
	q.Limit = fetchLimit(limit)

	coldPage, stats, err := s.cold.Search(ctx, q, s.budget)
	if err != nil {
		// Budget rejection and backend failures are hard errors for the cold
		// path (the caller asked for cold data).
		return loggingdomain.LogPage{}, stats, scanWarnings(stats), backendError("cold log search", err)
	}

	pages := []loggingdomain.LogPage{coldPage}
	supFrom := q.Range.FromUS()
	if gapFrom := now.UnixMicro() - s.sealLag.Microseconds(); gapFrom > supFrom {
		supFrom = gapFrom
	}
	if supFrom < q.Range.ToUS() && s.hot != nil {
		supQ := q
		supQ.Range = kernel.MustTimeRange(supFrom, q.Range.ToUS())
		if supQ.LevelMin < s.policy.HotMinLevel() {
			supQ.LevelMin = s.policy.HotMinLevel()
		}
		hotPage, herr := s.hot.Query(ctx, supQ)
		if herr != nil {
			// Best effort: the cold result is still the primary answer and the
			// recent_gap warning already tells the UI about the gap.
			s.logger.DebugContext(ctx, "query: recent-gap hot supplement failed", "error", herr)
		} else {
			pages = append(pages, hotPage)
			if hotPage.ScanTruncated {
				stats.Truncated = true
			}
		}
	}
	return mergeLogPages(q.Order, limit, pages...), stats, scanWarnings(stats), nil
}

// runMixed runs the hot and cold legs of a trace_id query in parallel and merges
// them by (ts_us, id) (docs/api.md §3.1). A failing cold leg degrades to the hot
// results with a cold_unavailable warning; budget rejections and hot failures are
// hard errors.
func (s *LogsService) runMixed(ctx context.Context, q loggingdomain.LogQuery) (loggingdomain.LogPage, kernel.ScanStats, []WarningCode, error) {
	limit := q.Limit
	if limit == 0 {
		limit = loggingdomain.DefaultLogLimit
	}
	q.Limit = fetchLimit(limit)

	type legResult struct {
		page  loggingdomain.LogPage
		stats kernel.ScanStats
		err   error
	}
	hotCh := make(chan legResult, 1)
	coldCh := make(chan legResult, 1)
	go func() {
		page, err := s.hot.Query(ctx, q)
		hotCh <- legResult{page: page, stats: kernel.ScanStats{Truncated: page.ScanTruncated}, err: err}
	}()
	go func() {
		page, stats, err := s.cold.Search(ctx, q, s.budget)
		coldCh <- legResult{page: page, stats: stats, err: err}
	}()
	hot, cold := <-hotCh, <-coldCh
	stats := combineScanStats(cold.stats, hot.stats)

	if cold.err != nil {
		var budget *kernel.BudgetExceededError
		if errors.As(cold.err, &budget) {
			return loggingdomain.LogPage{}, stats, scanWarnings(stats),
				backendError("cold log search", cold.err)
		}
		// Q2: a busy process-wide read gate is not a segment-level failure: the
		// cold leg was never read, so degrading to the hot results would silently
		// hide the gap. Abort with the retryable 429 QUERY_BUSY instead
		// (docs/perf-design.md §3).
		if errors.Is(cold.err, ErrQueryBusy) {
			return loggingdomain.LogPage{}, stats, scanWarnings(stats),
				backendError("cold log search", cold.err)
		}
		if hot.err != nil {
			// Both legs failed: this is a backend failure (503), not an internal
			// error. Wrapping both causes keeps a context deadline/cancel (504)
			// visible to the interfaces mapping.
			return loggingdomain.LogPage{}, stats, scanWarnings(stats),
				fmt.Errorf("%w: mixed log query failed (hot: %w, cold: %w)", ErrUnavailable, hot.err, cold.err)
		}
		warnings := appendWarning(scanWarnings(stats), WarningColdUnavailable)
		s.logger.WarnContext(ctx, "query: cold log leg failed, returning hot results only", "error", cold.err)
		return mergeLogPages(q.Order, limit, hot.page), stats, warnings, nil
	}
	if hot.err != nil {
		return loggingdomain.LogPage{}, stats, scanWarnings(stats),
			backendError("hot log query", hot.err)
	}
	return mergeLogPages(q.Order, limit, hot.page, cold.page), stats, scanWarnings(stats), nil
}

// combineScanStats folds the hot leg statistics into the cold scan statistics.
// Only truncation is reported by the hot repository, but dropping it here made
// a truncated mixed/cold answer look complete (HI-06).
func combineScanStats(cold, hot kernel.ScanStats) kernel.ScanStats {
	if hot.Truncated {
		cold.Truncated = true
	}
	return cold
}

// scanWarnings maps scan statistics to response warnings.
func scanWarnings(stats kernel.ScanStats) []WarningCode {
	var out []WarningCode
	if stats.Truncated {
		out = appendWarning(out, WarningScanTruncated)
	}
	if stats.SkippedSegments > 0 {
		out = appendWarning(out, WarningSegmentsSkipped)
	}
	return out
}

// fetchLimit returns the backend page size used when the results have to be
// merged and de-duplicated: one extra row tells whether more rows exist.
func fetchLimit(limit int) int {
	if limit <= 0 {
		return loggingdomain.DefaultLogLimit
	}
	if limit < loggingdomain.MaxLogLimit {
		return limit + 1
	}
	return loggingdomain.MaxLogLimit
}

// mergeLogPages merges already ordered pages into one page of at most limit
// rows, de-duplicating by record id (crash replay, hot/cold overlap) and
// preserving the query order. HasMore is set when any input has more rows or the
// merged set exceeds limit.
func mergeLogPages(order loggingdomain.Order, limit int, pages ...loggingdomain.LogPage) loggingdomain.LogPage {
	idx := make([]int, len(pages))
	seen := make(map[kernel.RecordID]struct{})
	out := loggingdomain.LogPage{Items: make([]loggingdomain.LogRecord, 0, limit)}
	for i := range pages {
		if pages[i].ScanTruncated {
			out.ScanTruncated = true
		}
	}
	// A page with ResumeAfter was scanned only up to that position (K-03): rows of
	// the other pages beyond the least advanced position must not be returned.
	var resume *loggingdomain.LogPosition
	for i := range pages {
		if r := pages[i].ResumeAfter; r != nil && (resume == nil || positionBefore(order, r, resume)) {
			resume = r
		}
	}
	if resume != nil {
		trimmed := make([]loggingdomain.LogPage, len(pages))
		for i, p := range pages {
			trimmed[i] = p
			trimmed[i].Items = nil
			for _, rec := range p.Items {
				pos := loggingdomain.LogPosition{TsUS: rec.TsUS, ID: rec.ID}
				if positionBefore(order, resume, &pos) {
					continue
				}
				trimmed[i].Items = append(trimmed[i].Items, rec)
			}
		}
		pages = trimmed
	}
	for {
		best := -1
		for i, p := range pages {
			if idx[i] >= len(p.Items) {
				continue
			}
			if best < 0 || logRecordBefore(order, &p.Items[idx[i]], &pages[best].Items[idx[best]]) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		rec := pages[best].Items[idx[best]]
		idx[best]++
		if _, dup := seen[rec.ID]; dup {
			continue
		}
		if len(out.Items) == limit {
			// One more distinct row exists: the merge is not exhausted.
			out.HasMore = true
			return out
		}
		seen[rec.ID] = struct{}{}
		out.Items = append(out.Items, rec)
	}
	for i, p := range pages {
		if idx[i] < len(p.Items) || p.HasMore {
			out.HasMore = true
			break
		}
	}
	if resume != nil {
		// The merge ended before the page was full because the scans did.
		out.HasMore = true
		out.ResumeAfter = resume
	}
	return out
}

// positionBefore reports whether a sorts strictly before b in the query order.
func positionBefore(order loggingdomain.Order, a, b *loggingdomain.LogPosition) bool {
	if a.TsUS != b.TsUS {
		if order == loggingdomain.OrderAsc {
			return a.TsUS < b.TsUS
		}
		return a.TsUS > b.TsUS
	}
	if order == loggingdomain.OrderAsc {
		return a.ID < b.ID
	}
	return a.ID > b.ID
}

// logRecordBefore reports whether a sorts before b in the query order.
func logRecordBefore(order loggingdomain.Order, a, b *loggingdomain.LogRecord) bool {
	if order == loggingdomain.OrderAsc {
		return a.Less(b)
	}
	return b.Less(a)
}

// GetByID implements GET /logs/{id} (docs/api.md §3.3): the hot tables are
// queried by primary key first; cold (INFO/DEBUG) records need the service and
// ts_us hints to locate the segment and block.
func (s *LogsService) GetByID(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (LogRecordDTO, error) {
	rec, err := s.lookup(ctx, id, service, tsUS)
	if err != nil {
		return LogRecordDTO{}, err
	}
	return NewLogRecordDTO(*rec), nil
}

// LogContextRequest is the input of GET /logs/{id}/context (docs/api.md §3.4).
type LogContextRequest struct {
	// ID is the anchor record id.
	ID kernel.RecordID
	// Service and TsUS are the cold-path hints (required when the record is not
	// in the hot tables).
	Service string
	TsUS    int64
	// Before and After are the number of neighbours to return (default
	// DefaultContextCount, max MaxContextCount; 0 means the default).
	Before int
	After  int
	// Scope is "instance" (default), "service" or "trace".
	Scope string
}

// Context implements GET /logs/{id}/context (docs/api.md §3.4): a fixed ±5 min
// window around the anchor's event time, two ordered searches (older descending,
// newer ascending), the anchor excluded from both and inserted in the middle.
func (s *LogsService) Context(ctx context.Context, req LogContextRequest) (LogContextResponse, error) {
	before, after, scope, err := normalizeContextRequest(req)
	if err != nil {
		return LogContextResponse{}, err
	}
	anchor, err := s.lookup(ctx, req.ID, req.Service, req.TsUS)
	if err != nil {
		return LogContextResponse{}, err
	}
	if scope == ScopeTrace && anchor.TraceID.IsZero() {
		return LogContextResponse{}, fmt.Errorf("%w: scope=trace requires a log with a trace_id", ErrInvalidRequest)
	}
	now := s.clock.Now()
	radius := s.policy.ContextWindow().Microseconds()
	rng, clamped, ok := s.policy.ClampToRetention(
		kernel.MustTimeRange(anchor.TsUS-radius, anchor.TsUS+radius+1),
		querydomain.KindContext, now,
	)
	if !ok {
		// The anchor itself is outside the retention period; there is no
		// context to show.
		rng = kernel.MustTimeRange(anchor.TsUS, anchor.TsUS+1)
		clamped = false
	}

	base := loggingdomain.LogQuery{
		Range:    rng,
		LevelMin: kernel.LevelDebug,
		Order:    loggingdomain.OrderDesc,
		Limit:    before,
		After:    &loggingdomain.LogPosition{TsUS: anchor.TsUS, ID: anchor.ID},
	}
	switch scope {
	case ScopeService:
		base.Services = []string{anchor.Service}
	case ScopeTrace:
		base.TraceID = anchor.TraceID
	default:
		base.Services = []string{anchor.Service}
		base.Instance = anchor.Instance
	}

	items := make([]LogRecordDTO, 0, before+after+1)
	if before > 0 {
		older, _, _, err := s.run(ctx, base, querydomain.RouteCold, now)
		if err != nil {
			return LogContextResponse{}, err
		}
		// The older page arrives newest-first; the drawer is chronological.
		for i := len(older.Items) - 1; i >= 0; i-- {
			items = append(items, NewLogRecordDTO(older.Items[i]))
		}
	}
	items = append(items, NewLogRecordDTO(*anchor))
	if after > 0 {
		newerQuery := base
		newerQuery.Order = loggingdomain.OrderAsc
		newerQuery.Limit = after
		newer, _, _, err := s.run(ctx, newerQuery, querydomain.RouteCold, now)
		if err != nil {
			return LogContextResponse{}, err
		}
		for i := range newer.Items {
			items = append(items, NewLogRecordDTO(newer.Items[i]))
		}
	}
	return LogContextResponse{
		AnchorID: anchor.ID.String(),
		Scope:    scope,
		Window:   QueryWindow{FromUS: rng.FromUS(), ToUS: rng.ToUS(), Clamped: clamped},
		Items:    items,
	}, nil
}

// normalizeContextRequest validates the context parameters and fills the
// defaults.
func normalizeContextRequest(req LogContextRequest) (before, after int, scope string, err error) {
	if req.ID <= 0 {
		return 0, 0, "", fmt.Errorf("%w: invalid log id", ErrInvalidRequest)
	}
	before, after = req.Before, req.After
	if before == 0 {
		before = DefaultContextCount
	}
	if after == 0 {
		after = DefaultContextCount
	}
	if before < 0 || before > MaxContextCount {
		return 0, 0, "", fmt.Errorf("%w: before must be 0..%d, got %d", ErrInvalidRequest, MaxContextCount, req.Before)
	}
	if after < 0 || after > MaxContextCount {
		return 0, 0, "", fmt.Errorf("%w: after must be 0..%d, got %d", ErrInvalidRequest, MaxContextCount, req.After)
	}
	scope = strings.ToLower(strings.TrimSpace(req.Scope))
	if scope == "" {
		scope = ScopeInstance
	}
	switch scope {
	case ScopeInstance, ScopeService, ScopeTrace:
	default:
		return 0, 0, "", fmt.Errorf("%w: scope must be instance|service|trace, got %q", ErrInvalidRequest, req.Scope)
	}
	return before, after, scope, nil
}

// lookup resolves one record: hot tables by id first, then the cold path using
// the service/ts_us hints. Errors are wrapped so the interfaces layer can map
// them (ErrNotFound, ErrHintRequired, ErrInvalidRequest).
func (s *LogsService) lookup(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (*loggingdomain.LogRecord, error) {
	if id <= 0 {
		return nil, fmt.Errorf("%w: invalid log id", ErrInvalidRequest)
	}
	rec, err := s.hot.GetByID(ctx, id)
	if err == nil && rec != nil {
		return rec, nil
	}
	if err != nil && !errors.Is(err, loggingdomain.ErrNotFound) {
		return nil, backendError("hot log lookup", err)
	}
	service = strings.TrimSpace(service)
	if service == "" || tsUS <= 0 {
		return nil, fmt.Errorf("%w: log %s", ErrHintRequired, id)
	}
	rec, err = s.cold.Lookup(ctx, id, service, tsUS)
	if err != nil {
		if errors.Is(err, loggingdomain.ErrNotFound) {
			return nil, fmt.Errorf("%w: log %s: %w", ErrNotFound, id, loggingdomain.ErrNotFound)
		}
		return nil, backendError("cold log lookup", err)
	}
	if rec == nil {
		return nil, fmt.Errorf("%w: log %s", ErrNotFound, id)
	}
	return rec, nil
}

// NewLogRecordDTO converts a domain record to its API representation.
func NewLogRecordDTO(rec loggingdomain.LogRecord) LogRecordDTO {
	dto := LogRecordDTO{
		ID:       rec.ID.String(),
		TsUS:     rec.TsUS,
		RecvUS:   rec.RecvUS,
		Level:    rec.Level.String(),
		Service:  rec.Service,
		Instance: rec.Instance,
		TraceID:  string(rec.TraceID),
		SpanID:   string(rec.SpanID),
		Logger:   rec.Logger,
		Thread:   rec.Thread,
		Caller:   rec.Caller,
		Msg:      rec.Msg,
		Fields:   rec.Fields,
		Flags:    rec.Flags,
	}
	if rec.Error != nil && !rec.Error.IsZero() {
		dto.Error = &LogErrorDTO{
			Type:    rec.Error.Type,
			Message: rec.Error.Message,
			Stack:   rec.Error.Stack,
		}
	}
	return dto
}
