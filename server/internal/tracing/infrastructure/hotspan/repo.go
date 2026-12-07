// Package hotspan implements the hot span day-table repository on MySQL 8.0
// (development/CI) and GoldenDB (production): span_hot_YYYYMMDD tables holding
// the sampled/error spans, selected by start time and bucketed by receive day
// (docs/storage.md §3.3, §4). It reuses the TableRouter of package hotlog.
package hotspan

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/hotlog"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// DefaultQueryConcurrency is the number of day tables queried in parallel.
const DefaultQueryConcurrency = 4

// DefaultByTraceSpans bounds the spans one trace detail loads from the hot
// tables (R1-015). The query asks for one row more so the caller can detect that
// the trace was truncated; the query layer applies the same cap to the merged
// hot+cold result (query/domain.MaxTraceSpans).
const DefaultByTraceSpans = 50_000

// spanHotColumns is the span_hot_YYYYMMDD column order
// (docs/ddl/mysql/span_hot.sql.tmpl).
var spanHotColumns = []string{
	"trace_id", "span_id", "parent_span_id", "is_root", "service", "instance",
	"name", "kind", "start_us", "duration_us", "status", "status_message",
	"attrs", "recv_us", "flags",
}

// Options configures a Repository.
type Options struct {
	// Location is bucket_tz, the time zone the day tables are bucketed in
	// (nil means Asia/Shanghai).
	Location *time.Location
	// RetentionDays clamps queries to the last n days (0 = no clamp).
	RetentionDays int
	// QueryConcurrency is the number of day tables queried in parallel
	// (default DefaultQueryConcurrency).
	QueryConcurrency int
	// MaxTables overrides the router's candidate table limit.
	MaxTables int
	// MaxByTraceSpans bounds the rows ByTrace loads (default DefaultByTraceSpans;
	// a negative value removes the LIMIT).
	MaxByTraceSpans int
	// Clock provides "today" for the retention clamp (nil means SystemClock).
	Clock kernel.Clock
}

// Repository is the sqldb-backed tracingdomain.HotSpanRepository over the daily
// span_hot_* tables.
type Repository struct {
	db          *sqldb.DB
	router      *hotlog.Router
	concurrency int
	// byTraceLimit is the LIMIT of a ByTrace query (0 = no limit).
	byTraceLimit int
	// selectList is the quoted column list of every read query.
	selectList string
}

var _ tracingdomain.HotSpanRepository = (*Repository)(nil)

// New returns a repository over db. It performs no I/O.
func New(db *sqldb.DB, opts Options) (*Repository, error) {
	if db == nil || db.DB == nil || db.Dialect == nil {
		return nil, errors.New("hotspan: DB is required (use sqldb.Open)")
	}
	router, err := hotlog.NewRouter(hotlog.RouterConfig{
		Prefix:        sqldb.PrefixSpanHot,
		Location:      opts.Location,
		RetentionDays: opts.RetentionDays,
		MaxTables:     opts.MaxTables,
		Clock:         opts.Clock,
	})
	if err != nil {
		return nil, err
	}
	concurrency := opts.QueryConcurrency
	if concurrency == 0 {
		concurrency = DefaultQueryConcurrency
	}
	if concurrency < 1 {
		return nil, fmt.Errorf("hotspan: QueryConcurrency must be >= 1, got %d", concurrency)
	}
	quoted := make([]string, len(spanHotColumns))
	for i, c := range spanHotColumns {
		quoted[i] = db.Dialect.QuoteIdent(c)
	}
	byTraceSpans := opts.MaxByTraceSpans
	switch {
	case byTraceSpans == 0:
		byTraceSpans = DefaultByTraceSpans
	case byTraceSpans < 0:
		byTraceSpans = 0
	}
	if byTraceSpans > 0 {
		// Always query one row above the cap: the +1 probe row is what lets the
		// caller detect truncation, both with the default and with a configured
		// positive MaxByTraceSpans (production always configures one) (HI-08).
		byTraceSpans++
	}
	return &Repository{
		db:           db,
		router:       router,
		concurrency:  concurrency,
		byTraceLimit: byTraceSpans,
		selectList:   strings.Join(quoted, ", "),
	}, nil
}

// Router exposes the table router.
func (r *Repository) Router() *hotlog.Router { return r.router }

// Table returns the day table of a span received at recvUS. It is the write
// route the Indexer uses to group a batch by target table (bucket_tz aware).
func (r *Repository) Table(recvUS int64) string { return r.router.Table(recvUS) }

// InsertBatch implements tracingdomain.HotSpanRepository. Spans are grouped by
// their receive-day table and inserted with INSERT IGNORE, so replaying a buffer
// entry is idempotent. A missing day table is reported as
// *tracingdomain.TableMissingError for the first missing table; rows written to
// earlier tables stay written (idempotent replay).
func (r *Repository) InsertBatch(ctx context.Context, spans []tracingdomain.Span) error {
	if ctx == nil {
		return errors.New("hotspan: nil context")
	}
	if len(spans) == 0 {
		return nil
	}
	tables := make([]string, 0, 4)
	rows := make(map[string][][]any, 4)
	for i := range spans {
		table := r.router.Table(receiveUS(&spans[i]))
		if _, ok := rows[table]; !ok {
			tables = append(tables, table)
		}
		rows[table] = append(rows[table], spanArgs(&spans[i]))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, table := range tables {
		if _, err := r.db.BatchInsert(ctx, table, spanHotColumns, rows[table], sqldb.InsertIgnore); err != nil {
			var missing *sqldb.TableMissingError
			if errors.As(err, &missing) {
				return &tracingdomain.TableMissingError{Table: missing.Table}
			}
			return fmt.Errorf("hotspan: insert %d span(s) into %q: %w", len(rows[table]), table, err)
		}
	}
	return nil
}

// receiveUS returns the receive time that routes a span: recv_us when set, else
// the start time (a span is normally received within minutes of its start).
func receiveUS(s *tracingdomain.Span) int64 {
	if s.RecvUS > 0 {
		return s.RecvUS
	}
	return s.StartUS
}

// spanArgs flattens a span into the spanHotColumns order: is_root/kind/status
// numeric, attrs JSON text, optional columns as NULL.
func spanArgs(s *tracingdomain.Span) []any {
	var attrs any
	if len(s.Attrs) > 0 {
		if b, err := json.Marshal(s.Attrs); err == nil {
			attrs = string(b)
		}
	}
	isRoot := 0
	if s.IsRoot() {
		isRoot = 1
	}
	return []any{
		string(s.TraceID), string(s.SpanID), string(s.ParentSpanID), isRoot,
		s.Service, s.Instance, s.Name, int64(s.Kind), s.StartUS, s.DurationUS,
		int64(s.Status), s.StatusMessage, attrs, receiveUS(s), int64(s.Flags),
	}
}

// ByTrace implements tracingdomain.HotSpanRepository: every span of traceID with
// start_us in rng, across the candidate day tables, ordered by (start_us,
// span_id). Missing tables are treated as empty.
func (r *Repository) ByTrace(ctx context.Context, traceID kernel.TraceID, rng kernel.TimeRange) ([]tracingdomain.Span, error) {
	if ctx == nil {
		return nil, errors.New("hotspan: nil context")
	}
	if !traceID.Valid() {
		return nil, fmt.Errorf("%w: malformed trace_id %q", tracingdomain.ErrInvalidQuery, string(traceID))
	}
	if rng.IsZero() {
		return nil, kernel.ErrTimeRangeRequired
	}
	tables, err := r.router.Tables(rng.FromUS(), rng.ToUS())
	if err != nil {
		return nil, err
	}
	streams := make([][]tracingdomain.Span, 0, len(tables))
	for _, table := range tables {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		query, args := r.byTraceSQL(table, traceID, rng, r.byTraceLimit)
		spans, err := r.querySpans(ctx, query, args, table)
		if err != nil {
			return nil, err
		}
		if len(spans) > 0 {
			streams = append(streams, spans)
		}
	}
	return mergeByStart(streams), nil
}

// byTraceSQL renders the span-of-one-trace query on table. limit > 0 adds the
// LIMIT that bounds the rows one trace detail loads from the table (R1-015).
func (r *Repository) byTraceSQL(table string, traceID kernel.TraceID, rng kernel.TimeRange, limit int) (string, []any) {
	var b strings.Builder
	b.Grow(256)
	b.WriteString("SELECT ")
	b.WriteString(r.selectList)
	b.WriteString(" FROM ")
	b.WriteString(r.db.Dialect.QuoteIdent(table))
	b.WriteString(" WHERE trace_id = ? AND start_us >= ? AND start_us < ?")
	b.WriteString(" ORDER BY start_us ASC, span_id ASC")
	args := []any{string(traceID), rng.FromUS(), rng.ToUS()}
	if limit > 0 {
		b.WriteString(" LIMIT ?")
		args = append(args, int64(limit))
	}
	return b.String(), args
}

// ListRoots implements tracingdomain.HotSpanRepository: one page of root spans
// matching q, ordered by the query sort (docs/api.md §4.1).
func (r *Repository) ListRoots(ctx context.Context, q tracingdomain.SpanQuery) (tracingdomain.RootPage, error) {
	if ctx == nil {
		return tracingdomain.RootPage{}, errors.New("hotspan: nil context")
	}
	if err := q.Validate(); err != nil {
		return tracingdomain.RootPage{}, err
	}
	q = q.WithDefaults()
	tables, err := r.router.Tables(q.Range.FromUS(), q.Range.ToUS())
	if err != nil {
		return tracingdomain.RootPage{}, err
	}
	if len(tables) == 0 {
		return tracingdomain.RootPage{}, nil
	}
	// involved_service has to look at every candidate day table, because a span
	// of the trace may be received on another day than its root. Only existing
	// day tables can be referenced by the semi-join (a missing table would fail
	// the whole statement), so they are probed with the DML-only-friendly
	// CheckTables; a missing table holds no span and cannot match.
	involvedTables := tables
	if len(q.InvolvedServices) > 0 {
		missing, err := r.db.CheckTables(ctx, tables)
		if err != nil {
			return tracingdomain.RootPage{}, err
		}
		if len(missing) > 0 {
			involvedTables = make([]string, 0, len(tables)-len(missing))
			for _, table := range tables {
				if !containsString(missing, table) {
					involvedTables = append(involvedTables, table)
				}
			}
		}
		if len(involvedTables) == 0 {
			return tracingdomain.RootPage{}, nil
		}
	}

	results := make([]rootResult, len(tables))
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	sem := make(chan struct{}, r.concurrency)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for i, table := range tables {
		wg.Add(1)
		go func(i int, table string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-runCtx.Done():
				return
			}
			defer func() { <-sem }()
			res, err := r.fetchRoots(runCtx, table, involvedTables, q)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				mu.Unlock()
				return
			}
			results[i] = res
		}(i, table)
	}
	wg.Wait()
	if firstErr != nil {
		return tracingdomain.RootPage{}, firstErr
	}

	streams := make([][]tracingdomain.Span, 0, len(results))
	incomplete := false
	for _, res := range results {
		if len(res.spans) > 0 {
			streams = append(streams, res.spans)
		}
		if !res.complete {
			incomplete = true
		}
	}
	items, more := mergeRoots(streams, q.Sort, q.Limit)
	return tracingdomain.RootPage{Items: items, HasMore: more || incomplete}, nil
}

// SummarizeTraces implements tracingdomain.TraceSummarizer: one aggregate query
// per candidate day table, keyed by the trace ids of one list page and
// restricted to the same window (docs/api.md §4.1). It never runs a per-trace
// query, so the work stays bounded by the page size.
func (r *Repository) SummarizeTraces(ctx context.Context, traceIDs []kernel.TraceID, rng kernel.TimeRange) (map[kernel.TraceID]tracingdomain.TraceSpanAggregate, error) {
	if ctx == nil {
		return nil, errors.New("hotspan: nil context")
	}
	if rng.IsZero() {
		return nil, kernel.ErrTimeRangeRequired
	}
	if rng.FromUS() >= rng.ToUS() {
		return nil, fmt.Errorf("%w: from_us %d >= to_us %d", tracingdomain.ErrInvalidQuery, rng.FromUS(), rng.ToUS())
	}
	ids := make([]kernel.TraceID, 0, len(traceIDs))
	seen := make(map[kernel.TraceID]struct{}, len(traceIDs))
	for _, id := range traceIDs {
		if !id.Valid() {
			return nil, fmt.Errorf("%w: malformed trace_id %q", tracingdomain.ErrInvalidQuery, string(id))
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if max := r.db.Dialect.MaxPlaceholders() - 3; max > 0 && len(ids) > max {
		return nil, fmt.Errorf("%w: %d trace ids exceed the statement placeholder limit %d",
			tracingdomain.ErrInvalidQuery, len(ids), max)
	}
	out := make(map[kernel.TraceID]tracingdomain.TraceSpanAggregate, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	tables, err := r.router.Tables(rng.FromUS(), rng.ToUS())
	if err != nil {
		return nil, err
	}
	results := make([]map[kernel.TraceID]summaryAccumulator, len(tables))
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	sem := make(chan struct{}, r.concurrency)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for i, table := range tables {
		wg.Add(1)
		go func(i int, table string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-runCtx.Done():
				return
			}
			defer func() { <-sem }()
			res, err := r.summarizeTable(runCtx, table, ids, rng)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				mu.Unlock()
				return
			}
			results[i] = res
		}(i, table)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	for _, res := range results {
		for id, acc := range res {
			merged, ok := out[id]
			if !ok {
				merged = tracingdomain.TraceSpanAggregate{}
			}
			merged.SpanCount += acc.count
			merged.ErrorCount += acc.errors
			merged.Services = mergeServices(merged.Services, acc.services)
			out[id] = merged
		}
	}
	return out, nil
}

// summaryAccumulator is the per-service aggregation of one day table.
type summaryAccumulator struct {
	count    int
	errors   int
	services map[string]struct{}
}

// summarizeTable runs the aggregate query of one day table. A missing table
// (dropped by retention) contributes nothing.
func (r *Repository) summarizeTable(ctx context.Context, table string, ids []kernel.TraceID, rng kernel.TimeRange) (map[kernel.TraceID]summaryAccumulator, error) {
	query, args := r.summarizeSQL(table, ids, rng)
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		if r.db.Dialect.IsNoSuchTable(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("hotspan: summarize %q: %w", table, err)
	}
	defer func() { _ = rows.Close() }()
	out := make(map[kernel.TraceID]summaryAccumulator, len(ids))
	for rows.Next() {
		var (
			traceID string
			service string
			count   int64
			errors  int64
		)
		if err := rows.Scan(&traceID, &service, &count, &errors); err != nil {
			return nil, fmt.Errorf("hotspan: summarize %q: %w", table, err)
		}
		id := kernel.TraceID(strings.TrimRight(traceID, " "))
		acc := out[id]
		acc.count += int(count)
		acc.errors += int(errors)
		if acc.services == nil {
			acc.services = make(map[string]struct{}, 4)
		}
		if service != "" {
			acc.services[service] = struct{}{}
		}
		out[id] = acc
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("hotspan: summarize %q: %w", table, err)
	}
	return out, nil
}

// summarizeSQL renders the per-trace aggregate query of one list page on table.
// The trace ids are the page's roots, so the primary key (trace_id, span_id)
// serves the IN list and the window filters the rows; no extra index is needed.
func (r *Repository) summarizeSQL(table string, ids []kernel.TraceID, rng kernel.TimeRange) (string, []any) {
	var b strings.Builder
	b.Grow(256)
	b.WriteString("SELECT trace_id, service, COUNT(*), SUM(CASE WHEN status = ? THEN 1 ELSE 0 END) FROM ")
	b.WriteString(r.db.Dialect.QuoteIdent(table))
	b.WriteString(" WHERE trace_id IN (")
	b.WriteString(sqldb.Placeholders(len(ids)))
	b.WriteString(") AND start_us >= ? AND start_us < ? GROUP BY trace_id, service")
	args := make([]any, 0, len(ids)+3)
	args = append(args, int64(tracingdomain.StatusError))
	for _, id := range ids {
		args = append(args, string(id))
	}
	args = append(args, rng.FromUS(), rng.ToUS())
	return b.String(), args
}

// containsString reports whether ss contains s.
func containsString(ss []string, s string) bool {
	for _, v := range ss {
		if v == s {
			return true
		}
	}
	return false
}

// mergeServices returns the sorted union of sorted and the extra set.
func mergeServices(sorted []string, extra map[string]struct{}) []string {
	set := make(map[string]struct{}, len(sorted)+len(extra))
	for _, name := range sorted {
		set[name] = struct{}{}
	}
	for name := range extra {
		set[name] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for name := range set {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// rootResult is the outcome of scanning one day table for roots.
type rootResult struct {
	spans []tracingdomain.Span
	// complete reports whether the table was scanned to its end.
	complete bool
}

// fetchRoots scans one day table for at most Limit+1 matching roots. involved
// lists the existing candidate day tables the involved_service semi-join looks
// at (nil when no involved filter is set).
func (r *Repository) fetchRoots(ctx context.Context, table string, involved []string, q tracingdomain.SpanQuery) (rootResult, error) {
	query, args := r.rootsSQL(table, involved, q, q.Limit+1)
	spans, err := r.querySpans(ctx, query, args, table)
	if err != nil {
		return rootResult{}, err
	}
	return rootResult{spans: spans, complete: len(spans) < q.Limit+1}, nil
}

// rootsSQL renders the root-span page query on table. involved lists the day
// tables of the involved_service semi-join (nil means none).
func (r *Repository) rootsSQL(table string, involved []string, q tracingdomain.SpanQuery, limit int) (string, []any) {
	var b strings.Builder
	b.Grow(384)
	b.WriteString("SELECT ")
	b.WriteString(r.selectList)
	b.WriteString(" FROM ")
	b.WriteString(r.db.Dialect.QuoteIdent(table))
	b.WriteString(" WHERE ")
	where, args := r.rootsWhere(involved, q)
	b.WriteString(where)
	b.WriteString(" ORDER BY ")
	if q.Sort == tracingdomain.SortDurationDesc {
		b.WriteString("duration_us DESC, trace_id DESC")
	} else {
		b.WriteString("start_us DESC, trace_id DESC")
	}
	b.WriteString(" LIMIT ?")
	args = append(args, int64(limit))
	return b.String(), args
}

// rootsWhere builds the WHERE clause of a root-span query (without "WHERE").
//
// The cursor is a portable tuple comparison matching the ordered index columns,
// e.g. "(start_us < ? OR (start_us = ? AND trace_id < ?))" for start_desc. For
// duration_desc the sort key is (duration_us, trace_id).
//
// involved_service is a semi-join over every existing candidate day table: a
// span of the trace may have been received on another day than its root
// (bucket_tz receive day), so the union of the per-table lookups is required for
// correctness. Each branch is served by idx_svc_start (service, start_us), whose
// InnoDB primary-key suffix also carries trace_id, so no extra index is needed
// (docs/storage.md §3.3).
func (r *Repository) rootsWhere(tables []string, q tracingdomain.SpanQuery) (string, []any) {
	conds := []string{"is_root = 1", "start_us >= ?", "start_us < ?"}
	args := []any{q.Range.FromUS(), q.Range.ToUS()}
	if q.Service != "" {
		conds = append(conds, "service = ?")
		args = append(args, q.Service)
	}
	if len(q.InvolvedServices) > 0 && len(tables) > 0 {
		placeholders := make([]string, len(q.InvolvedServices))
		for i := range q.InvolvedServices {
			placeholders[i] = "?"
		}
		union := make([]string, 0, len(tables))
		for _, table := range tables {
			union = append(union, "SELECT trace_id FROM "+r.db.Dialect.QuoteIdent(table)+
				" WHERE service IN ("+strings.Join(placeholders, ", ")+") AND start_us >= ? AND start_us < ?")
			for _, name := range q.InvolvedServices {
				args = append(args, name)
			}
			args = append(args, q.Range.FromUS(), q.Range.ToUS())
		}
		conds = append(conds, "trace_id IN ("+strings.Join(union, " UNION ALL ")+")")
	}
	if q.NamePrefix != "" {
		conds = append(conds, `name LIKE ? ESCAPE '!'`)
		args = append(args, textindex.EscapeLike(q.NamePrefix)+"%")
	}
	if q.Status != nil {
		conds = append(conds, "status = ?")
		args = append(args, int64(*q.Status))
	}
	if q.MinDurationUS > 0 {
		conds = append(conds, "duration_us >= ?")
		args = append(args, q.MinDurationUS)
	}
	if q.After != nil {
		if q.Sort == tracingdomain.SortDurationDesc {
			conds = append(conds, "(duration_us < ? OR (duration_us = ? AND trace_id < ?))")
			args = append(args, q.After.DurationUS, q.After.DurationUS, string(q.After.TraceID))
		} else {
			conds = append(conds, "(start_us < ? OR (start_us = ? AND trace_id < ?))")
			args = append(args, q.After.StartUS, q.After.StartUS, string(q.After.TraceID))
		}
	}
	return strings.Join(conds, " AND "), args
}

// querySpans runs query and scans its rows. A missing table (dropped by
// retention) yields an empty result, not an error.
func (r *Repository) querySpans(ctx context.Context, query string, args []any, table string) ([]tracingdomain.Span, error) {
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		if r.db.Dialect.IsNoSuchTable(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("hotspan: query %q: %w", table, err)
	}
	defer func() { _ = rows.Close() }()
	var out []tracingdomain.Span
	for rows.Next() {
		sp, err := scanSpanRow(rows)
		if err != nil {
			return nil, fmt.Errorf("hotspan: query %q: %w", table, err)
		}
		out = append(out, sp)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("hotspan: query %q: %w", table, err)
	}
	return out, nil
}

// scanner is implemented by *sql.Row and *sql.Rows.
type scanner interface{ Scan(dest ...any) error }

// scanSpanRow scans one span_hot_* row into a domain span.
func scanSpanRow(s scanner) (tracingdomain.Span, error) {
	var (
		sp       tracingdomain.Span
		traceID  string
		spanID   string
		parentID string
		isRoot   int64
		kind     int64
		status   int64
		flags    int64
		attrs    sql.NullString
	)
	err := s.Scan(
		&traceID, &spanID, &parentID, &isRoot, &sp.Service, &sp.Instance,
		&sp.Name, &kind, &sp.StartUS, &sp.DurationUS, &status,
		&sp.StatusMessage, &attrs, &sp.RecvUS, &flags,
	)
	if err != nil {
		return tracingdomain.Span{}, err
	}
	sp.TraceID = kernel.TraceID(strings.TrimRight(traceID, " "))
	sp.SpanID = kernel.SpanID(strings.TrimRight(spanID, " "))
	sp.ParentSpanID = kernel.SpanID(strings.TrimRight(parentID, " "))
	sp.Kind = tracingdomain.SpanKind(kind)
	sp.Status = tracingdomain.SpanStatus(status)
	sp.Flags = kernel.Flags(flags)
	if attrs.Valid && attrs.String != "" {
		if err := json.Unmarshal([]byte(attrs.String), &sp.Attrs); err != nil {
			return tracingdomain.Span{}, fmt.Errorf("span %s: attrs JSON: %w", spanID, err)
		}
	}
	return sp, nil
}

// mergeByStart merges per-table streams ordered by (start_us, span_id) and
// de-duplicates spans written into two day tables by a replay (adjacent
// identical span ids).
func mergeByStart(streams [][]tracingdomain.Span) []tracingdomain.Span {
	idx := make([]int, len(streams))
	var out []tracingdomain.Span
	for {
		best := -1
		for i, stream := range streams {
			if idx[i] >= len(stream) {
				continue
			}
			if best < 0 || spanBeforeStart(&stream[idx[i]], &streams[best][idx[best]]) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		sp := streams[best][idx[best]]
		idx[best]++
		if n := len(out); n > 0 && out[n-1].SpanID == sp.SpanID {
			continue
		}
		out = append(out, sp)
	}
	return out
}

// spanBeforeStart orders spans by (start_us, span_id) ascending.
func spanBeforeStart(a, b *tracingdomain.Span) bool {
	if a.StartUS != b.StartUS {
		return a.StartUS < b.StartUS
	}
	return a.SpanID < b.SpanID
}

// mergeRoots merges per-table root streams in the query sort order, drops
// duplicate traces (replay), and reports whether more roots follow the page.
func mergeRoots(streams [][]tracingdomain.Span, order tracingdomain.SpanSort, limit int) ([]tracingdomain.Span, bool) {
	if limit < 0 {
		limit = 0
	}
	idx := make([]int, len(streams))
	items := make([]tracingdomain.Span, 0, limit+1)
	more := false
	for {
		best := -1
		for i, stream := range streams {
			if idx[i] >= len(stream) {
				continue
			}
			if best < 0 || rootBefore(&stream[idx[i]], &streams[best][idx[best]], order) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		sp := streams[best][idx[best]]
		idx[best]++
		if n := len(items); n > 0 && items[n-1].TraceID == sp.TraceID {
			continue
		}
		if len(items) == limit {
			more = true
			break
		}
		items = append(items, sp)
	}
	return items, more
}

// rootBefore orders roots in the query sort order (descending key, trace id as
// the descending tie-breaker).
func rootBefore(a, b *tracingdomain.Span, order tracingdomain.SpanSort) bool {
	if order == tracingdomain.SortDurationDesc {
		if a.DurationUS != b.DurationUS {
			return a.DurationUS > b.DurationUS
		}
	} else if a.StartUS != b.StartUS {
		return a.StartUS > b.StartUS
	}
	return a.TraceID > b.TraceID
}
