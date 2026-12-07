package application

import (
	"context"
	"sort"
	"sync"
	"time"

	catalogdomain "github.com/wyeye/goLogs/server/internal/catalog/domain"
	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// ---- hot logs ------------------------------------------------------------

// fakeHotLogs is an in-memory loggingdomain.HotLogRepository.
type fakeHotLogs struct {
	mu       sync.Mutex
	recs     []loggingdomain.LogRecord
	queries  []loggingdomain.LogQuery
	byID     map[kernel.RecordID]loggingdomain.LogRecord
	errQuery error
	errGet   error
	queryFn  func(ctx context.Context, q loggingdomain.LogQuery) (loggingdomain.LogPage, error)
}

func newFakeHotLogs(recs ...loggingdomain.LogRecord) *fakeHotLogs {
	f := &fakeHotLogs{recs: recs, byID: make(map[kernel.RecordID]loggingdomain.LogRecord)}
	for _, r := range recs {
		f.byID[r.ID] = r
	}
	return f
}

func (f *fakeHotLogs) InsertBatch(context.Context, []loggingdomain.LogRecord) error { return nil }

func (f *fakeHotLogs) Query(ctx context.Context, q loggingdomain.LogQuery) (loggingdomain.LogPage, error) {
	f.mu.Lock()
	f.queries = append(f.queries, q)
	fn, err := f.queryFn, f.errQuery
	recs := append([]loggingdomain.LogRecord(nil), f.recs...)
	f.mu.Unlock()
	if err != nil {
		return loggingdomain.LogPage{}, err
	}
	if fn != nil {
		return fn(ctx, q)
	}
	return matchLogQuery(recs, q), nil
}

func (f *fakeHotLogs) GetByID(_ context.Context, id kernel.RecordID) (*loggingdomain.LogRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.errGet != nil {
		return nil, f.errGet
	}
	rec, ok := f.byID[id]
	if !ok {
		return nil, loggingdomain.ErrNotFound
	}
	return &rec, nil
}

func (f *fakeHotLogs) recordedQueries() []loggingdomain.LogQuery {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]loggingdomain.LogQuery(nil), f.queries...)
}

// ---- cold logs -----------------------------------------------------------

// fakeColdLogs is an in-memory loggingdomain.ColdLogReader.
type fakeColdLogs struct {
	mu       sync.Mutex
	recs     []loggingdomain.LogRecord
	byID     map[kernel.RecordID]loggingdomain.LogRecord
	stats    kernel.ScanStats
	err      error
	searches []loggingdomain.LogQuery
	budgets  []kernel.ScanBudget
	lookups  int
	lookupFn func(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (*loggingdomain.LogRecord, error)
	searchFn func(ctx context.Context, q loggingdomain.LogQuery, budget kernel.ScanBudget) (loggingdomain.LogPage, kernel.ScanStats, error)
}

func newFakeColdLogs(recs ...loggingdomain.LogRecord) *fakeColdLogs {
	f := &fakeColdLogs{recs: recs, byID: make(map[kernel.RecordID]loggingdomain.LogRecord)}
	for _, r := range recs {
		f.byID[r.ID] = r
	}
	return f
}

func (f *fakeColdLogs) Search(ctx context.Context, q loggingdomain.LogQuery, budget kernel.ScanBudget) (loggingdomain.LogPage, kernel.ScanStats, error) {
	f.mu.Lock()
	f.searches = append(f.searches, q)
	f.budgets = append(f.budgets, budget)
	fn, err, stats := f.searchFn, f.err, f.stats
	recs := append([]loggingdomain.LogRecord(nil), f.recs...)
	f.mu.Unlock()
	if err != nil {
		return loggingdomain.LogPage{}, stats, err
	}
	if fn != nil {
		return fn(ctx, q, budget)
	}
	return matchLogQuery(recs, q), stats, nil
}

func (f *fakeColdLogs) Lookup(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (*loggingdomain.LogRecord, error) {
	f.mu.Lock()
	f.lookups++
	fn := f.lookupFn
	rec, ok := f.byID[id]
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, id, service, tsUS)
	}
	if !ok || (service != "" && rec.Service != service) {
		return nil, loggingdomain.ErrNotFound
	}
	return &rec, nil
}

func (f *fakeColdLogs) recordedSearches() []loggingdomain.LogQuery {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]loggingdomain.LogQuery(nil), f.searches...)
}

// ---- hot spans -----------------------------------------------------------

// fakeHotSpans is an in-memory tracingdomain.HotSpanRepository and
// tracingdomain.TraceSummarizer.
type fakeHotSpans struct {
	mu      sync.Mutex
	spans   []tracingdomain.Span
	queries []tracingdomain.SpanQuery
	err     error

	// summaries overrides the computed list-page aggregates when non-nil (a
	// trace id missing from it is reported without span_count/services/
	// error_count, like a trace whose data is only in the cold store).
	summaries    map[kernel.TraceID]tracingdomain.TraceSpanAggregate
	summaryErr   error
	summaryIDs   []kernel.TraceID
	summaryRng   kernel.TimeRange
	summaryCalls int
}

var _ tracingdomain.TraceSummarizer = (*fakeHotSpans)(nil)

func newFakeHotSpans(spans ...tracingdomain.Span) *fakeHotSpans {
	return &fakeHotSpans{spans: spans}
}

func (f *fakeHotSpans) InsertBatch(context.Context, []tracingdomain.Span) error { return nil }

func (f *fakeHotSpans) ByTrace(_ context.Context, traceID kernel.TraceID, rng kernel.TimeRange) ([]tracingdomain.Span, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	var out []tracingdomain.Span
	for _, s := range f.spans {
		if s.TraceID == traceID && rng.Contains(s.StartUS) {
			out = append(out, s)
		}
	}
	tracingdomain.SortSpans(out)
	return out, nil
}

func (f *fakeHotSpans) ListRoots(_ context.Context, q tracingdomain.SpanQuery) (tracingdomain.RootPage, error) {
	f.mu.Lock()
	f.queries = append(f.queries, q)
	err := f.err
	spans := append([]tracingdomain.Span(nil), f.spans...)
	f.mu.Unlock()
	if err != nil {
		return tracingdomain.RootPage{}, err
	}
	limit := q.Limit
	if limit == 0 {
		limit = tracingdomain.DefaultSpanLimit
	}
	var roots []tracingdomain.Span
	for _, s := range spans {
		if !s.IsRoot() || !q.Range.Contains(s.StartUS) {
			continue
		}
		if q.Service != "" && s.Service != q.Service {
			continue
		}
		if len(q.InvolvedServices) > 0 && !involvedIn(spans, s.TraceID, q.InvolvedServices, q.Range) {
			continue
		}
		if q.NamePrefix != "" && (len(s.Name) < len(q.NamePrefix) || s.Name[:len(q.NamePrefix)] != q.NamePrefix) {
			continue
		}
		if q.Status != nil && s.Status != *q.Status {
			continue
		}
		if s.DurationUS < q.MinDurationUS {
			continue
		}
		if q.After != nil && !spanAfter(q.Sort, &s, q.After) {
			continue
		}
		roots = append(roots, s)
	}
	sort.Slice(roots, func(i, j int) bool {
		if q.Sort == tracingdomain.SortDurationDesc {
			if roots[i].DurationUS != roots[j].DurationUS {
				return roots[i].DurationUS > roots[j].DurationUS
			}
			return roots[i].TraceID > roots[j].TraceID
		}
		if roots[i].StartUS != roots[j].StartUS {
			return roots[i].StartUS > roots[j].StartUS
		}
		return roots[i].TraceID > roots[j].TraceID
	})
	page := tracingdomain.RootPage{}
	if len(roots) > limit {
		page.Items = roots[:limit]
		page.HasMore = true
	} else {
		page.Items = roots
	}
	return page, nil
}

// involvedIn reports whether the trace has a span of one of the listed services
// with start_us in rng (the involved_service oracle of the fake).
func involvedIn(spans []tracingdomain.Span, traceID kernel.TraceID, services []string, rng kernel.TimeRange) bool {
	for _, s := range spans {
		if s.TraceID != traceID || !rng.Contains(s.StartUS) {
			continue
		}
		for _, name := range services {
			if s.Service == name {
				return true
			}
		}
	}
	return false
}

// SummarizeTraces implements tracingdomain.TraceSummarizer over the fake spans
// restricted to the window, or returns the configured override/error.
func (f *fakeHotSpans) SummarizeTraces(_ context.Context, ids []kernel.TraceID, rng kernel.TimeRange) (map[kernel.TraceID]tracingdomain.TraceSpanAggregate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.summaryCalls++
	f.summaryIDs = append([]kernel.TraceID(nil), ids...)
	f.summaryRng = rng
	if f.summaryErr != nil {
		return nil, f.summaryErr
	}
	if f.summaries != nil {
		return f.summaries, nil
	}
	want := make(map[kernel.TraceID]struct{}, len(ids))
	for _, id := range ids {
		want[id] = struct{}{}
	}
	out := make(map[kernel.TraceID]tracingdomain.TraceSpanAggregate, len(ids))
	services := make(map[kernel.TraceID]map[string]struct{}, len(ids))
	for _, s := range f.spans {
		if !rng.Contains(s.StartUS) {
			continue
		}
		if _, ok := want[s.TraceID]; !ok {
			continue
		}
		agg := out[s.TraceID]
		agg.SpanCount++
		if s.Status == tracingdomain.StatusError {
			agg.ErrorCount++
		}
		out[s.TraceID] = agg
		set := services[s.TraceID]
		if set == nil {
			set = make(map[string]struct{}, 4)
			services[s.TraceID] = set
		}
		if s.Service != "" {
			set[s.Service] = struct{}{}
		}
	}
	for id, set := range services {
		agg := out[id]
		agg.Services = make([]string, 0, len(set))
		for name := range set {
			agg.Services = append(agg.Services, name)
		}
		sort.Strings(agg.Services)
		out[id] = agg
	}
	return out, nil
}

// spanAfter reports whether s sorts after pos in the query sort.
func spanAfter(s tracingdomain.SpanSort, s2 *tracingdomain.Span, pos *tracingdomain.SpanPosition) bool {
	if s == tracingdomain.SortDurationDesc {
		return s2.DurationUS < pos.DurationUS ||
			(s2.DurationUS == pos.DurationUS && s2.TraceID < pos.TraceID)
	}
	return s2.StartUS < pos.StartUS || (s2.StartUS == pos.StartUS && s2.TraceID < pos.TraceID)
}

// ---- cold spans ----------------------------------------------------------

// fakeColdSpans is an in-memory tracingdomain.ColdSpanReader.
type fakeColdSpans struct {
	mu    sync.Mutex
	spans []tracingdomain.Span
	stats kernel.ScanStats
	err   error
	calls int
}

func newFakeColdSpans(spans ...tracingdomain.Span) *fakeColdSpans {
	return &fakeColdSpans{spans: spans}
}

func (f *fakeColdSpans) ByTrace(_ context.Context, traceID kernel.TraceID, rng kernel.TimeRange, _ kernel.ScanBudget) ([]tracingdomain.Span, kernel.ScanStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return nil, f.stats, f.err
	}
	var out []tracingdomain.Span
	for _, s := range f.spans {
		if s.TraceID == traceID && rng.Contains(s.StartUS) {
			out = append(out, s)
		}
	}
	return out, f.stats, nil
}

// ---- catalog -------------------------------------------------------------

// fakeCatalogQueries is an in-memory CatalogQueries.
type fakeCatalogQueries struct {
	services   []catalogdomain.ServiceSummary
	instances  []catalogdomain.InstanceSummary
	points     []catalogdomain.StatsPoint
	err        error
	lastWindow kernel.TimeRange
	lastStep   time.Duration
	lastSvc    string
	notFound   bool
}

func (f *fakeCatalogQueries) ListServices(_ context.Context, rng kernel.TimeRange, _ *int64) ([]catalogdomain.ServiceSummary, error) {
	f.lastWindow = rng
	if f.err != nil {
		return nil, f.err
	}
	return f.services, nil
}

func (f *fakeCatalogQueries) ListInstances(_ context.Context, serviceName string) ([]catalogdomain.InstanceSummary, error) {
	if f.notFound {
		return nil, catalogdomain.ErrNotFound
	}
	if f.err != nil {
		return nil, f.err
	}
	return f.instances, nil
}

func (f *fakeCatalogQueries) StatsOverview(_ context.Context, rng kernel.TimeRange, service string, step time.Duration) ([]catalogdomain.StatsPoint, error) {
	f.lastWindow = rng
	f.lastSvc = service
	f.lastStep = step
	if f.err != nil {
		return nil, f.err
	}
	return f.points, nil
}

// ---- live tail -----------------------------------------------------------

// fakeTailSource is an in-memory TailSource.
type fakeTailSource struct {
	mu         sync.Mutex
	messages   chan TailMessage
	subscribed []string
	marks      map[string]int
	closed     int
	subErr     error
	markErr    error
}

func newFakeTailSource() *fakeTailSource {
	return &fakeTailSource{messages: make(chan TailMessage, 256), marks: make(map[string]int)}
}

func (f *fakeTailSource) Subscribe(_ context.Context, services []string) (<-chan TailMessage, func() error, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.subErr != nil {
		return nil, nil, f.subErr
	}
	f.subscribed = append([]string(nil), services...)
	return f.messages, func() error {
		f.mu.Lock()
		f.closed++
		f.mu.Unlock()
		return nil
	}, nil
}

func (f *fakeTailSource) MarkWatched(_ context.Context, service string, _ time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.markErr != nil {
		return f.markErr
	}
	f.marks[service]++
	return nil
}

func (f *fakeTailSource) markCount(service string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.marks[service]
}

func (f *fakeTailSource) closeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

func (f *fakeTailSource) push(service string, payload string) {
	f.messages <- TailMessage{Service: service, Payload: []byte(payload)}
}

// fakeTicker is a manually driven Ticker.
type fakeTicker struct {
	ch      chan time.Time
	mu      sync.Mutex
	stopped bool
}

func newFakeTicker() *fakeTicker { return &fakeTicker{ch: make(chan time.Time, 8)} }

func (t *fakeTicker) Chan() <-chan time.Time { return t.ch }
func (t *fakeTicker) Stop() {
	t.mu.Lock()
	t.stopped = true
	t.mu.Unlock()
}
func (t *fakeTicker) tick(at time.Time) { t.ch <- at }
func (t *fakeTicker) isStopped() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stopped
}

// fakeTickers hands out one fake ticker per interval.
type fakeTickers struct {
	mu    sync.Mutex
	byDur map[time.Duration]*fakeTicker
	order []*fakeTicker
}

func newFakeTickers() *fakeTickers { return &fakeTickers{byDur: make(map[time.Duration]*fakeTicker)} }

func (f *fakeTickers) new(d time.Duration) Ticker {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.byDur[d]
	if !ok {
		t = newFakeTicker()
		f.byDur[d] = t
		f.order = append(f.order, t)
	}
	return t
}

func (f *fakeTickers) ticker(d time.Duration) *fakeTicker {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.byDur[d]
}

// ---- generic helpers -----------------------------------------------------

// matchLogQuery applies a loggingdomain.LogQuery to recs, mirroring the hot and
// cold repositories.
func matchLogQuery(recs []loggingdomain.LogRecord, q loggingdomain.LogQuery) loggingdomain.LogPage {
	services := make(map[string]struct{}, len(q.Services))
	for _, s := range q.Services {
		services[s] = struct{}{}
	}
	var out []loggingdomain.LogRecord
	for _, rec := range recs {
		if rec.TsUS < q.Range.FromUS() || rec.TsUS >= q.Range.ToUS() {
			continue
		}
		if rec.Level < q.LevelMin {
			continue
		}
		if len(services) > 0 {
			if _, ok := services[rec.Service]; !ok {
				continue
			}
		}
		if q.Instance != "" && rec.Instance != q.Instance {
			continue
		}
		if !q.TraceID.IsZero() && rec.TraceID != q.TraceID {
			continue
		}
		if !q.SpanID.IsZero() && rec.SpanID != q.SpanID {
			continue
		}
		if q.Keywords != nil {
			errorType, errorMessage := "", ""
			if rec.Error != nil {
				errorType, errorMessage = rec.Error.Type, rec.Error.Message
			}
			if !q.Keywords.Match(rec.Msg, errorType, errorMessage) {
				continue
			}
		}
		if q.After != nil && !logAfter(q.Order, &rec, q.After) {
			continue
		}
		out = append(out, rec)
	}
	sort.Slice(out, func(i, j int) bool { return logRecordBefore(q.Order, &out[i], &out[j]) })
	limit := q.Limit
	if limit == 0 {
		limit = loggingdomain.DefaultLogLimit
	}
	page := loggingdomain.LogPage{}
	if len(out) > limit {
		page.Items = out[:limit]
		page.HasMore = true
		return page
	}
	page.Items = out
	return page
}

// logAfter reports whether rec sorts strictly after pos in the query order.
func logAfter(order loggingdomain.Order, rec *loggingdomain.LogRecord, pos *loggingdomain.LogPosition) bool {
	if order == loggingdomain.OrderAsc {
		return rec.TsUS > pos.TsUS || (rec.TsUS == pos.TsUS && rec.ID > pos.ID)
	}
	return rec.TsUS < pos.TsUS || (rec.TsUS == pos.TsUS && rec.ID < pos.ID)
}
