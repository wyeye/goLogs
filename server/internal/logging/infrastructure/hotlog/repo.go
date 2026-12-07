package hotlog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// Query tuning constants.
const (
	// DefaultQueryConcurrency is the number of day tables queried in parallel
	// (docs/storage.md §3.2/§4.3: bounded fan-out, then a k-way merge).
	DefaultQueryConcurrency = 4
	// keywordFetchRounds is how many pages one day table is scanned for a
	// keyword query before the table is treated as "may have more".
	keywordFetchRounds = 5
	// keywordFetchFactor multiplies the page size to compensate for rows the
	// keyword post-filter drops.
	keywordFetchFactor = 3
	// DefaultMaxKeywordScanRows is the number of rows one keyword query may read
	// from one day table before it stops and reports the scan as truncated
	// (R1-017). It bounds the work a rare keyword can cause: the (ts_us, id)
	// index range is read in keyset pages of at most this many rows in total.
	DefaultMaxKeywordScanRows = 20_000
)

// logHotColumns is the log_hot_YYYYMMDD column order
// (docs/ddl/mysql/log_hot.sql.tmpl).
var logHotColumns = []string{
	"id", "ts_us", "recv_us", "level", "service", "instance", "trace_id",
	"span_id", "logger", "thread", "caller", "message", "fields", "error_type",
	"error_message", "error_stack", "flags",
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
	// MaxKeywordScanRows bounds the rows one keyword query reads from one day
	// table (default DefaultMaxKeywordScanRows; a negative value removes the
	// budget). Once exhausted the table is reported as "may have more" and the
	// page carries ScanTruncated (R1-017).
	MaxKeywordScanRows int
	// OnScanTruncated is called with the day table name whenever a keyword scan
	// stopped at MaxKeywordScanRows, so the process can count it
	// (golog_query_scan_truncated_total, docs/api.md §2).
	OnScanTruncated func(table string)
	// Clock provides "today" for the retention clamp (nil means SystemClock).
	Clock kernel.Clock
}

// Repository is the sqldb-backed domain.HotLogRepository over the daily log_hot_*
// tables (docs/storage.md §3.3).
type Repository struct {
	db     *sqldb.DB
	router *Router
	// concurrency bounds the parallel per-table queries.
	concurrency int
	// maxKeywordScanRows bounds the rows one keyword query reads per day table
	// (0 = no budget, R1-017).
	maxKeywordScanRows int
	onScanTruncated    func(table string)
	// selectList is the quoted column list of every read query.
	selectList string
	// scanList is selectList with the two large optional columns (fields,
	// error_stack) replaced by NULL. The keyword scan reads up to
	// MaxKeywordScanRows rows per day table only to run the tokenizer on
	// message/error text, so it does not drag the stack traces and field JSON of
	// the rows it discards across the wire; the matches are completed by
	// hydrate afterwards.
	scanList string
	// fetchPage runs one page query; tests replace it to simulate a day table
	// without MySQL (nil means the sqldb implementation).
	fetchPage func(ctx context.Context, table string, q domain.LogQuery, after *domain.LogPosition, n int) ([]domain.LogRecord, *domain.LogPosition, int, error)
}

var _ domain.HotLogRepository = (*Repository)(nil)

// New returns a repository over db. It performs no I/O.
func New(db *sqldb.DB, opts Options) (*Repository, error) {
	if db == nil || db.DB == nil || db.Dialect == nil {
		return nil, errors.New("hotlog: DB is required (use sqldb.Open)")
	}
	router, err := NewRouter(RouterConfig{
		Prefix:        sqldb.PrefixLogHot,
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
		return nil, fmt.Errorf("hotlog: QueryConcurrency must be >= 1, got %d", concurrency)
	}
	quoted := make([]string, len(logHotColumns))
	light := make([]string, len(logHotColumns))
	for i, c := range logHotColumns {
		quoted[i] = db.Dialect.QuoteIdent(c)
		light[i] = quoted[i]
		if c == "fields" || c == "error_stack" {
			light[i] = "NULL"
		}
	}
	scanRows := opts.MaxKeywordScanRows
	if scanRows == 0 {
		scanRows = DefaultMaxKeywordScanRows
	}
	if scanRows < 0 {
		scanRows = 0
	}
	return &Repository{
		db:                 db,
		router:             router,
		concurrency:        concurrency,
		maxKeywordScanRows: scanRows,
		onScanTruncated:    opts.OnScanTruncated,
		selectList:         strings.Join(quoted, ", "),
		scanList:           strings.Join(light, ", "),
	}, nil
}

// Router exposes the table router (used by tests and by the Query layer to plan
// a hot+cold merge).
func (r *Repository) Router() *Router { return r.router }

// Table returns the day table of a row received at recvUS. It is the write
// route the Indexer uses to group a batch by target table (bucket_tz aware).
func (r *Repository) Table(recvUS int64) string { return r.router.Table(recvUS) }

// InsertBatch implements domain.HotLogRepository. Records are grouped by their
// receive-day table and inserted with INSERT IGNORE (idempotent replay,
// docs/decisions.md D-05). A missing table is reported as
// *domain.TableMissingError for the first missing table in day order; rows of
// earlier day tables stay written, which replay makes harmless.
func (r *Repository) InsertBatch(ctx context.Context, recs []domain.LogRecord) error {
	if ctx == nil {
		return errors.New("hotlog: nil context")
	}
	if len(recs) == 0 {
		return nil
	}
	// Group by table, preserving the order in which tables first appear so the
	// reported missing table is deterministic for a given batch.
	tables := make([]string, 0, 4)
	rows := make(map[string][][]any, 4)
	for i := range recs {
		table := r.router.Table(receiveUS(&recs[i]))
		if _, ok := rows[table]; !ok {
			tables = append(tables, table)
		}
		rows[table] = append(rows[table], logArgs(&recs[i]))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, table := range tables {
		if _, err := r.db.BatchInsert(ctx, table, logHotColumns, rows[table], sqldb.InsertIgnore); err != nil {
			if missing := asTableMissing(err); missing != nil {
				return missing
			}
			return fmt.Errorf("hotlog: insert %d record(s) into %q: %w", len(rows[table]), table, err)
		}
	}
	return nil
}

// asTableMissing translates a sqldb.TableMissingError into the domain error, or
// returns nil when err is not about a missing table.
func asTableMissing(err error) error {
	var missing *sqldb.TableMissingError
	if errors.As(err, &missing) {
		return &domain.TableMissingError{Table: missing.Table}
	}
	return nil
}

// receiveUS returns the receive time that routes a record: recv_us when set,
// else the receive time embedded in the snowflake id, else the event time (so a
// malformed record still lands in a plausible day table instead of 1970).
func receiveUS(rec *domain.LogRecord) int64 {
	if rec.RecvUS > 0 {
		return rec.RecvUS
	}
	if rec.ID > 0 {
		return rec.ID.Time().UnixMicro()
	}
	return rec.TsUS
}

// logArgs flattens a record into the logHotColumns order
// (docs/ddl/mysql/log_hot.sql.tmpl): level and flags numeric, JSON text,
// optional columns as NULL.
func logArgs(rec *domain.LogRecord) []any {
	// error_type is NOT NULL (no NULL default), so it is always a string;
	// fields/error_message/error_stack are nullable TEXT columns.
	var fields, errMessage, errStack any
	var errType string
	if len(rec.Fields) > 0 {
		if b, err := json.Marshal(rec.Fields); err == nil {
			fields = string(b)
		}
	}
	if !rec.Error.IsZero() {
		errType = rec.Error.Type
		if rec.Error.Message != "" {
			errMessage = rec.Error.Message
		}
		if rec.Error.Stack != "" {
			errStack = rec.Error.Stack
		}
	}
	return []any{
		int64(rec.ID), rec.TsUS, receiveUS(rec), int64(rec.Level), rec.Service,
		rec.Instance, string(rec.TraceID), string(rec.SpanID), rec.Logger,
		rec.Thread, rec.Caller, rec.Msg, fields, errType, errMessage, errStack,
		int64(rec.Flags),
	}
}

// Query implements domain.HotLogRepository. It queries the candidate receive-day
// tables in parallel (bounded by QueryConcurrency), then merges their ordered
// streams by (ts_us, id) and de-duplicates adjacent identical ids
// (docs/architecture.md §3 key point 3).
func (r *Repository) Query(ctx context.Context, q domain.LogQuery) (domain.LogPage, error) {
	if ctx == nil {
		return domain.LogPage{}, errors.New("hotlog: nil context")
	}
	if err := q.Validate(); err != nil {
		return domain.LogPage{}, err
	}
	q = q.WithDefaults()
	tables, err := r.router.Tables(q.Range.FromUS(), q.Range.ToUS())
	if err != nil {
		return domain.LogPage{}, err
	}
	if len(tables) == 0 {
		return domain.LogPage{}, nil
	}

	results := make([]tableResult, len(tables))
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
			res, err := r.fetchTable(runCtx, table, q)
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
		return domain.LogPage{}, firstErr
	}

	streams := make([][]domain.LogRecord, 0, len(results))
	incomplete := false
	truncated := false
	for _, res := range results {
		if len(res.recs) > 0 {
			streams = append(streams, res.recs)
		}
		if !res.complete {
			incomplete = true
		}
		if res.truncated {
			truncated = true
		}
	}
	// K-03: a keyword scan that stopped early leaves a table scanned only up to
	// its frontier. Rows beyond the least advanced frontier cannot be returned in
	// order (a hit of the unscanned table could sort before them), so they are
	// withheld and the page tells the caller where to resume.
	// The scanned part of every stopped table is "everything up to its frontier"
	// in query order, so the safe prefix is bounded by the frontier that sorts
	// FIRST (the table that got least far).
	var boundary *domain.LogPosition
	for _, res := range results {
		if res.frontier != nil && (boundary == nil || positionBefore(res.frontier, boundary, q.Order)) {
			boundary = res.frontier
		}
	}
	if boundary != nil {
		for i := range streams {
			kept := streams[i][:0:0]
			for _, rec := range streams[i] {
				if positionBefore(boundary, &domain.LogPosition{TsUS: rec.TsUS, ID: rec.ID}, q.Order) {
					continue // beyond the frontier: a hit of the unscanned part could sort before it
				}
				kept = append(kept, rec)
			}
			streams[i] = kept
		}
	}
	items, more := mergeLogs(streams, q.Order, q.Limit)
	page := domain.LogPage{Items: items, HasMore: more || incomplete, ScanTruncated: truncated}
	if boundary != nil {
		page.HasMore = true
		if !more {
			// The page is not full: it ends because the scan did, so the next page
			// resumes at the frontier. (A full page continues after its last item.)
			page.ResumeAfter = boundary
		}
	}
	return page, nil
}

// positionBefore reports whether a sorts strictly before b in the query order
// (descending: newer first).
func positionBefore(a, b *domain.LogPosition, order domain.Order) bool {
	if a.TsUS != b.TsUS {
		if order == domain.OrderAsc {
			return a.TsUS < b.TsUS
		}
		return a.TsUS > b.TsUS
	}
	if order == domain.OrderAsc {
		return a.ID < b.ID
	}
	return a.ID > b.ID
}

// tableResult is the outcome of scanning one day table.
type tableResult struct {
	// recs are ordered matches, at most Limit+1 of them.
	recs []domain.LogRecord
	// complete reports whether the table was scanned to its end, i.e. no more
	// matching rows can follow.
	complete bool
	// truncated reports that the scan stopped at the row budget, so more matches
	// may exist in the table (R1-017).
	truncated bool
	// frontier is the last row the keyword scan examined when it stopped before
	// the table was exhausted and before the page was full: every row up to it
	// (in query order) was seen, nothing beyond it was (K-03).
	frontier *domain.LogPosition
}

// fetchTable scans one day table for matches. Keyword queries use the bounded
// keyset scan of fetchTableKeyword (R1-017); every other query reads one
// index-ordered page.
func (r *Repository) fetchTable(ctx context.Context, table string, q domain.LogQuery) (tableResult, error) {
	if q.Keywords != nil {
		return r.fetchTableKeyword(ctx, table, q)
	}
	want := q.Limit + 1
	page, _, _, err := r.page(ctx, table, q, q.After, want)
	if err != nil {
		if r.db != nil && r.db.Dialect != nil && r.db.Dialect.IsNoSuchTable(err) {
			// Retention may have dropped the table; treat it as empty.
			return tableResult{complete: true}, nil
		}
		return tableResult{}, fmt.Errorf("hotlog: query %q: %w", table, err)
	}
	return cutMatches(page, want), nil
}

// fetchTableKeyword scans one day table for a keyword query with an explicit row
// budget (R1-017).
//
// The scan is an index-ordered keyset walk over (ts_us, id): every page is a
// plain LIMIT query without a text predicate, so the number of rows the database
// examines is exactly the number of rows it returns (plus the short last page).
// A `LOWER(col) LIKE '%term%'` pre-filter cannot provide that bound: a filtering
// predicate forces the server to scan the whole index range before it can fill
// the LIMIT, which is exactly what a rare keyword did before. The exact match is
// the tokenizer post-filter (docs/api.md §3.2), which is authoritative anyway.
//
// The scan stops when the page is full, the table is exhausted or the budget is
// spent; the latter is reported as truncated so the API can warn and has a
// stable meaning on GoldenDB (no MAX_EXECUTION_TIME hint needed).
func (r *Repository) fetchTableKeyword(ctx context.Context, table string, q domain.LogQuery) (tableResult, error) {
	limit := q.Limit
	want := limit + 1
	pageSize := limit * keywordFetchFactor
	if pageSize < want {
		pageSize = want
	}
	budget := r.maxKeywordScanRows
	scannedTotal := 0
	var matches []domain.LogRecord
	after := q.After
	for round := 0; ; round++ {
		if err := ctx.Err(); err != nil {
			return tableResult{}, err
		}
		n := pageSize
		if budget > 0 {
			remaining := budget - scannedTotal
			if remaining <= 0 {
				return r.truncatedResult(table, matches, want, after)
			}
			if n > remaining {
				n = remaining
			}
		}
		page, last, scanned, err := r.page(ctx, table, q, after, n)
		if err != nil {
			if r.db != nil && r.db.Dialect != nil && r.db.Dialect.IsNoSuchTable(err) {
				return tableResult{complete: true}, nil
			}
			return tableResult{}, fmt.Errorf("hotlog: query %q: %w", table, err)
		}
		scannedTotal += scanned
		matches = append(matches, page...)
		if scanned < n || last == nil {
			// The table is exhausted inside this window.
			return cutMatches(matches, want), nil
		}
		after = last
		if len(matches) >= want {
			break
		}
		if budget > 0 && scannedTotal >= budget {
			return r.truncatedResult(table, matches, want, after)
		}
		if round+1 >= keywordFetchRounds && len(matches) > 0 {
			// Round budget exhausted, but at least one match was found, so the
			// next page can make progress. The table is NOT exhausted, so the
			// result must not be reported complete even when len(matches) < want
			// (cutMatches would infer completeness from the count).
			res := cutMatches(matches, want)
			res.complete = false
			res.frontier = after
			return res, nil
		}
	}
	// Limit+1 matches were found or the round budget is exhausted; in both cases
	// the table may hold more.
	return cutMatches(matches, want), nil
}

// truncatedResult reports a keyword scan that stopped at the row budget.
func (r *Repository) truncatedResult(table string, matches []domain.LogRecord, want int, frontier *domain.LogPosition) (tableResult, error) {
	res := cutMatches(matches, want)
	res.complete = false
	res.truncated = true
	res.frontier = frontier
	if r.onScanTruncated != nil {
		r.onScanTruncated(table)
	}
	return res, nil
}

// page runs one page query and decodes it. scanned is the number of rows the
// database returned (all of them, before the keyword post-filter) and last is the
// position of the last scanned row, i.e. the keyset cursor of the next page: the
// post-filter must not move it, or skipped rows would be scanned again.
func (r *Repository) page(ctx context.Context, table string, q domain.LogQuery, after *domain.LogPosition, n int) (page []domain.LogRecord, last *domain.LogPosition, scanned int, err error) {
	if r.fetchPage != nil {
		return r.fetchPage(ctx, table, q, after, n)
	}
	keywordScan := q.Keywords != nil
	query, args := r.pageSQL(table, q, after, n, keywordScan)
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, nil, 0, err
	}
	page, last, scanned, err = scanLogRows(rows, q.Keywords)
	closeErr := rows.Close()
	if err != nil {
		return nil, nil, scanned, err
	}
	if closeErr != nil {
		return nil, nil, scanned, closeErr
	}
	if keywordScan && len(page) > 0 {
		if err := r.hydrate(ctx, table, page); err != nil {
			return nil, nil, scanned, err
		}
	}
	return page, last, scanned, nil
}

// hydrateChunk bounds the ids of one hydrate query.
const hydrateChunk = 500

// hydrate loads the columns the keyword scan skipped (fields, error_stack) for
// the matching records of one day table and completes them in place.
func (r *Repository) hydrate(ctx context.Context, table string, recs []domain.LogRecord) error {
	byID := make(map[kernel.RecordID]int, len(recs))
	for i := range recs {
		byID[recs[i].ID] = i
	}
	ids := make([]any, 0, hydrateChunk)
	flush := func() error {
		if len(ids) == 0 {
			return nil
		}
		query := "SELECT " + r.db.Dialect.QuoteIdent("id") + ", " + r.db.Dialect.QuoteIdent("fields") + ", " +
			r.db.Dialect.QuoteIdent("error_stack") + " FROM " + r.db.Dialect.QuoteIdent(table) +
			" WHERE id IN (" + sqldb.Placeholders(len(ids)) + ")"
		rows, err := r.db.QueryContext(ctx, query, ids...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var (
				id       int64
				fields   sql.NullString
				errStack sql.NullString
			)
			if err := rows.Scan(&id, &fields, &errStack); err != nil {
				return err
			}
			i, ok := byID[kernel.RecordID(id)]
			if !ok {
				continue
			}
			if fields.Valid && fields.String != "" {
				if err := json.Unmarshal([]byte(fields.String), &recs[i].Fields); err != nil {
					return fmt.Errorf("record %d: fields JSON: %w", id, err)
				}
			}
			if errStack.Valid {
				if recs[i].Error == nil {
					recs[i].Error = &domain.ErrorInfo{}
				}
				recs[i].Error.Stack = errStack.String
			}
		}
		ids = ids[:0]
		return rows.Err()
	}
	for i := range recs {
		ids = append(ids, int64(recs[i].ID))
		if len(ids) == hydrateChunk {
			if err := flush(); err != nil {
				return fmt.Errorf("hotlog: hydrate %q: %w", table, err)
			}
		}
	}
	if err := flush(); err != nil {
		return fmt.Errorf("hotlog: hydrate %q: %w", table, err)
	}
	return nil
}

// cutMatches truncates matches to at most want rows.
func cutMatches(matches []domain.LogRecord, want int) tableResult {
	if len(matches) > want {
		matches = matches[:want]
	}
	return tableResult{recs: matches, complete: len(matches) < want}
}

// pageSQL renders one page query on table.
func (r *Repository) pageSQL(table string, q domain.LogQuery, after *domain.LogPosition, limit int, light bool) (string, []any) {
	var b strings.Builder
	b.Grow(256)
	b.WriteString("SELECT ")
	if light {
		b.WriteString(r.scanList)
	} else {
		b.WriteString(r.selectList)
	}
	b.WriteString(" FROM ")
	b.WriteString(r.db.Dialect.QuoteIdent(table))
	where, args := logWhere(q, after)
	b.WriteString(" WHERE ")
	b.WriteString(where)
	b.WriteString(" ORDER BY ")
	if q.Order == domain.OrderAsc {
		b.WriteString("ts_us ASC, id ASC")
	} else {
		b.WriteString("ts_us DESC, id DESC")
	}
	b.WriteString(" LIMIT ?")
	args = append(args, int64(limit))
	return b.String(), args
}

// logWhere builds the WHERE clause of a log query (without the "WHERE" keyword)
// and its arguments. after, when non-nil, restricts the page to rows strictly
// after that position in the query order.
//
// The cursor is written portably as an explicit tuple comparison
//
//	ts_us < ? OR (ts_us = ? AND id < ?)
//
// (ascending: >), which matches the (ts_us, id) index order
// (docs/storage.md §3.3) on both MySQL and GoldenDB without relying on row
// constructors.
func logWhere(q domain.LogQuery, after *domain.LogPosition) (string, []any) {
	var (
		conds []string
		args  []any
	)
	conds = append(conds, "ts_us >= ?", "ts_us < ?")
	args = append(args, q.Range.FromUS(), q.Range.ToUS())
	if len(q.Services) > 0 {
		conds = append(conds, "service IN ("+sqldb.Placeholders(len(q.Services))+")")
		for _, s := range q.Services {
			args = append(args, s)
		}
	}
	if q.Instance != "" {
		conds = append(conds, "instance = ?")
		args = append(args, q.Instance)
	}
	if q.LevelMin != 0 {
		conds = append(conds, "level >= ?")
		args = append(args, int64(q.LevelMin))
	}
	if !q.TraceID.IsZero() {
		conds = append(conds, "trace_id = ?")
		args = append(args, string(q.TraceID))
	}
	if !q.SpanID.IsZero() {
		conds = append(conds, "span_id = ?")
		args = append(args, string(q.SpanID))
	}
	if after != nil {
		op := "<"
		if q.Order == domain.OrderAsc {
			op = ">"
		}
		conds = append(conds, fmt.Sprintf("(ts_us %s ? OR (ts_us = ? AND id %s ?))", op, op))
		args = append(args, after.TsUS, after.TsUS, int64(after.ID))
	}
	return strings.Join(conds, " AND "), args
}

// scanLogRows reads every row of rows, keeping the rows accepted by kw (nil
// means all). It also returns the number of scanned rows and the position of the
// last scanned row, which is the cursor of the next page: the post-filter must
// not move it, or skipped rows would be scanned again.
func scanLogRows(rows *sql.Rows, kw *textindex.KeywordQuery) (kept []domain.LogRecord, last *domain.LogPosition, scanned int, err error) {
	for rows.Next() {
		rec, scanErr := scanLogRow(rows)
		if scanErr != nil {
			return nil, nil, scanned, scanErr
		}
		scanned++
		pos := domain.LogPosition{TsUS: rec.TsUS, ID: rec.ID}
		last = &pos
		if kw != nil && !kw.Match(searchTexts(&rec)...) {
			continue
		}
		kept = append(kept, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, scanned, err
	}
	return kept, last, scanned, nil
}

// searchTexts returns the searchable texts of a record in the order
// textindex.KeywordQuery.Match expects: msg, error.type, error.message.
func searchTexts(rec *domain.LogRecord) []string {
	if rec.Error.IsZero() {
		return []string{rec.Msg}
	}
	return []string{rec.Msg, rec.Error.Type, rec.Error.Message}
}

// scanLogRow scans one log_hot_* row into a domain record.
func scanLogRow(s scanner) (domain.LogRecord, error) {
	var (
		rec      domain.LogRecord
		id       int64
		level    int64
		flags    int64
		traceID  string
		spanID   string
		fields   sql.NullString
		errType  sql.NullString
		errMsg   sql.NullString
		errStack sql.NullString
	)
	err := s.Scan(
		&id, &rec.TsUS, &rec.RecvUS, &level, &rec.Service, &rec.Instance,
		&traceID, &spanID, &rec.Logger, &rec.Thread, &rec.Caller, &rec.Msg,
		&fields, &errType, &errMsg, &errStack, &flags,
	)
	if err != nil {
		return domain.LogRecord{}, err
	}
	rec.ID = kernel.RecordID(id)
	rec.Level = kernel.Level(level)
	rec.TraceID = kernel.TraceID(strings.TrimRight(traceID, " "))
	rec.SpanID = kernel.SpanID(strings.TrimRight(spanID, " "))
	rec.Flags = kernel.Flags(flags)
	if fields.Valid && fields.String != "" {
		if err := json.Unmarshal([]byte(fields.String), &rec.Fields); err != nil {
			return domain.LogRecord{}, fmt.Errorf("record %d: fields JSON: %w", id, err)
		}
	}
	if errType.String != "" || errMsg.Valid || errStack.Valid {
		rec.Error = &domain.ErrorInfo{
			Type:    errType.String,
			Message: errMsg.String,
			Stack:   errStack.String,
		}
	}
	return rec, nil
}

// scanner is implemented by *sql.Row and *sql.Rows.
type scanner interface{ Scan(dest ...any) error }

// GetByID implements domain.HotLogRepository. The snowflake id embeds the
// receive time, which locates the day table (docs/api.md §3.3: a point lookup is
// not bounded by the query window policy).
//
// The id time is not exactly the receive time: it is minted by the SDK and can
// fall in the neighbouring day table when recv_us crosses a bucket_tz day
// boundary. On a miss the lookup therefore also tries the previous and next day
// tables: the id/receive skew is bounded by one day (the same bound the query
// router uses), so those are the only adjacent tables that can hold the row.
func (r *Repository) GetByID(ctx context.Context, id kernel.RecordID) (*domain.LogRecord, error) {
	if ctx == nil {
		return nil, errors.New("hotlog: nil context")
	}
	if id <= 0 {
		return nil, domain.ErrNotFound
	}
	for _, table := range r.getByIDTables(id.Time()) {
		rec, err := r.getByIDFrom(ctx, table, id)
		switch {
		case err == nil:
			return rec, nil
		case errors.Is(err, domain.ErrNotFound):
			continue
		default:
			return nil, err
		}
	}
	return nil, domain.ErrNotFound
}

// getByIDTables returns the day tables a point lookup must try, in order: the
// table of the id time, then the previous and next calendar day tables.
func (r *Repository) getByIDTables(t time.Time) []string {
	tables := []string{r.router.Table(t.UnixMicro())}
	for _, delta := range []time.Duration{-24 * time.Hour, 24 * time.Hour} {
		name := r.router.Table(t.Add(delta).UnixMicro())
		if name == tables[0] {
			continue
		}
		duplicate := false
		for _, existing := range tables {
			if existing == name {
				duplicate = true
				break
			}
		}
		if !duplicate {
			tables = append(tables, name)
		}
	}
	return tables
}

// getByIDFrom runs the point lookup on one day table.
func (r *Repository) getByIDFrom(ctx context.Context, table string, id kernel.RecordID) (*domain.LogRecord, error) {
	query := "SELECT " + r.selectList + " FROM " + r.db.Dialect.QuoteIdent(table) + " WHERE id = ?"
	rec, err := scanLogRow(r.db.QueryRowContext(ctx, query, int64(id)))
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil, domain.ErrNotFound
	case err != nil:
		if r.db.Dialect.IsNoSuchTable(err) {
			return nil, domain.ErrNotFound
		}
		return nil, fmt.Errorf("hotlog: get %d from %q: %w", int64(id), table, err)
	}
	return &rec, nil
}

// mergeLogs merges sorted per-table streams (each ordered by (ts_us, id) in the
// query order) into one page, drops adjacent records with the same id (replays
// may have written a record into two day tables, docs/architecture.md §3 key
// point 3), and reports whether more records follow the page.
func mergeLogs(streams [][]domain.LogRecord, order domain.Order, limit int) ([]domain.LogRecord, bool) {
	if limit < 0 {
		limit = 0
	}
	idx := make([]int, len(streams))
	items := make([]domain.LogRecord, 0, limit+1)
	more := false
	for {
		best := -1
		for i, stream := range streams {
			if idx[i] >= len(stream) {
				continue
			}
			if best < 0 || logBefore(&stream[idx[i]], &streams[best][idx[best]], order) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		rec := streams[best][idx[best]]
		idx[best]++
		if n := len(items); n > 0 && items[n-1].ID == rec.ID {
			continue // duplicate written into another day table by a replay
		}
		if len(items) == limit {
			// One more distinct record than the page holds.
			more = true
			break
		}
		items = append(items, rec)
	}
	return items, more
}

// logBefore reports whether a sorts before b in the given order.
func logBefore(a, b *domain.LogRecord, order domain.Order) bool {
	if a.TsUS != b.TsUS {
		if order == domain.OrderAsc {
			return a.TsUS < b.TsUS
		}
		return a.TsUS > b.TsUS
	}
	if order == domain.OrderAsc {
		return a.ID < b.ID
	}
	return a.ID > b.ID
}
