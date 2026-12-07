package domain

import (
	"context"
	"errors"
	"fmt"

	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

// Query limits (docs/api.md §3.1).
const (
	// DefaultLogLimit is the page size used when LogQuery.Limit is 0.
	DefaultLogLimit = 100
	// MaxLogLimit is the largest accepted page size (docs/api.md §3.1: 1~1000).
	MaxLogLimit = 1000
	// MaxQueryServices is the largest number of services of one query
	// (docs/api.md §3.1: "可重复传多个（OR，≤10）").
	MaxQueryServices = 10
)

var (
	// ErrInvalidQuery is wrapped by every LogQuery validation error.
	ErrInvalidQuery = errors.New("logging: invalid query")
	// ErrInvalidCursor is returned when a page cursor is malformed or does not
	// belong to the query it is used with (docs/api.md §3.1).
	ErrInvalidCursor = errors.New("logging: invalid cursor")
	// ErrTableMissing is the base error of TableMissingError.
	ErrTableMissing = errors.New("logging: hot day table is missing")
)

// TableMissingError reports that a hot day table required by a write does not
// exist. The HotIndexer backs off and retries instead of acknowledging the
// buffer entry, so no data is lost (docs/storage.md §4.4). It mirrors
// sqldb.TableMissingError without making the domain depend on the platform
// package; repositories translate between the two.
type TableMissingError struct {
	// Table is the missing day table name (e.g. "log_hot_20250101").
	Table string
}

// Error implements error.
func (e *TableMissingError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("logging: hot day table %q does not exist", e.Table)
}

// Unwrap returns ErrTableMissing so errors.Is works.
func (e *TableMissingError) Unwrap() error { return ErrTableMissing }

// Order is the sort order of a log query.
type Order uint8

const (
	// OrderDesc returns the newest record first (the default).
	OrderDesc Order = iota
	// OrderAsc returns the oldest record first.
	OrderAsc
)

// String returns "desc" or "asc".
func (o Order) String() string {
	switch o {
	case OrderDesc:
		return "desc"
	case OrderAsc:
		return "asc"
	}
	return fmt.Sprintf("Order(%d)", uint8(o))
}

// Valid reports whether o is one of the defined orders.
func (o Order) Valid() bool { return o == OrderDesc || o == OrderAsc }

// LogPosition is a cursor: "the first row of the next page" in the query order,
// identified by the (ts_us, id) sort key of the last row of the previous page.
type LogPosition struct {
	// TsUS is the event time of the last returned row.
	TsUS int64
	// ID is the record id of the last returned row.
	ID kernel.RecordID
}

// LogQuery selects hot log records (docs/api.md §3.1). The zero value is not a
// valid query: Range is mandatory.
type LogQuery struct {
	// Range is the event-time window [from, to). Required.
	Range kernel.TimeRange
	// Services matches any of the listed services (OR); empty means all.
	Services []string
	// Instance matches one service instance exactly; empty means all.
	Instance string
	// LevelMin keeps records with level >= LevelMin (0 means DEBUG).
	LevelMin kernel.Level
	// TraceID restricts the query to one trace; SpanID needs TraceID.
	TraceID kernel.TraceID
	// SpanID restricts the query to one span; requires TraceID.
	SpanID kernel.SpanID
	// Keywords is the parsed keyword filter (docs/api.md §3.2); nil means none.
	Keywords *textindex.KeywordQuery
	// Order is the sort order (default OrderDesc).
	Order Order
	// Limit is the page size, 1..MaxLogLimit (0 means DefaultLogLimit).
	Limit int
	// After continues a previous page strictly after that position in Order.
	After *LogPosition
}

// Validate checks the query against the API rules. A Limit of 0 is accepted and
// means "use the default"; call WithDefaults before executing the query.
func (q LogQuery) Validate() error {
	if q.Range.IsZero() {
		return kernel.ErrTimeRangeRequired
	}
	if q.Range.FromUS() >= q.Range.ToUS() {
		return fmt.Errorf("%w: from_us %d >= to_us %d", ErrInvalidQuery, q.Range.FromUS(), q.Range.ToUS())
	}
	if q.Limit < 0 || q.Limit > MaxLogLimit {
		return fmt.Errorf("%w: limit %d (want 0..%d)", ErrInvalidQuery, q.Limit, MaxLogLimit)
	}
	if q.LevelMin != 0 && !q.LevelMin.Valid() {
		return fmt.Errorf("%w: level_min %d", ErrInvalidQuery, uint8(q.LevelMin))
	}
	if len(q.Services) > MaxQueryServices {
		return fmt.Errorf("%w: %d services (max %d)", ErrInvalidQuery, len(q.Services), MaxQueryServices)
	}
	for _, s := range q.Services {
		if s == "" {
			return fmt.Errorf("%w: empty service name", ErrInvalidQuery)
		}
	}
	if !q.TraceID.IsZero() && !q.TraceID.Valid() {
		return fmt.Errorf("%w: malformed trace_id %q", ErrInvalidQuery, string(q.TraceID))
	}
	if !q.SpanID.IsZero() {
		if !q.SpanID.Valid() {
			return fmt.Errorf("%w: malformed span_id %q", ErrInvalidQuery, string(q.SpanID))
		}
		if q.TraceID.IsZero() {
			return fmt.Errorf("%w: span_id requires trace_id", ErrInvalidQuery)
		}
	}
	if !q.Order.Valid() {
		return fmt.Errorf("%w: order %d", ErrInvalidQuery, uint8(q.Order))
	}
	if q.After != nil {
		if q.After.ID <= 0 || q.After.TsUS < 0 {
			return fmt.Errorf("%w: after=(ts_us=%d, id=%d)", ErrInvalidCursor, q.After.TsUS, int64(q.After.ID))
		}
	}
	return nil
}

// WithDefaults returns q with Limit filled in. It does not validate.
func (q LogQuery) WithDefaults() LogQuery {
	if q.Limit == 0 {
		q.Limit = DefaultLogLimit
	}
	return q
}

// LogPage is one page of hot log records plus the "there are more" flag of the
// query (docs/api.md §3.1: next_cursor is derived from the last item).
type LogPage struct {
	// Items are ordered according to the query order.
	Items []LogRecord
	// HasMore reports whether more records match the query after the last item.
	HasMore bool
	// ScanTruncated reports that the backend stopped scanning at its row budget
	// (the hot keyword scan of docs/api.md §2, R1-017): the page is a valid
	// result but more matches may exist beyond the budget.
	ScanTruncated bool
	// ResumeAfter, when non-nil, is the position the next page must continue
	// after. It is set when a bounded scan (the hot keyword row budget, K-03)
	// stopped before it could prove the page complete: items beyond the position
	// were withheld because some table was not scanned that far, so a cursor
	// built from the last item would skip rows. The page then has HasMore=true
	// even when Items is empty, which is what lets a client page through a
	// sparse keyword match instead of getting an empty dead end.
	ResumeAfter *LogPosition
}

// HotLogRepository is the hot log day-table port (docs/domain-model.md §5,
// docs/storage.md §3.3, §4). Implemented by infrastructure/hotlog on MySQL and
// GoldenDB.
type HotLogRepository interface {
	// InsertBatch stores recs in the day table of each record's receive day
	// (bucket_tz). The insert is idempotent (INSERT IGNORE), so replaying a
	// buffer entry is safe (docs/decisions.md D-05). When a day table is
	// missing the whole call fails with *TableMissingError for that table; rows
	// already written to other day tables stay written (idempotent replay).
	InsertBatch(ctx context.Context, recs []LogRecord) error
	// Query returns one page of records matching q (docs/api.md §3.1). Missing
	// day tables (dropped by retention) are treated as empty.
	Query(ctx context.Context, q LogQuery) (LogPage, error)
	// GetByID returns one record by its snowflake id or ErrNotFound. The day
	// table is located through the receive time embedded in the id.
	GetByID(ctx context.Context, id kernel.RecordID) (*LogRecord, error)
}

// ColdLogReader searches the full log history stored in S3 segments (the "cold"
// path). It is implemented by logging/application/cold and consumed by the Query
// context. Results follow the same ordering/cursor semantics as HotLogRepository
// (q.Order, q.After, q.Limit; HasMore set when more matches exist), with
// identical record ids collapsed (crash-replay duplicates, see docs/glseg.md §7).
type ColdLogReader interface {
	// Search runs q against committed segments. It returns *kernel.BudgetExceededError
	// when the pre-read estimate exceeds budget; if the budget/timeout is hit
	// mid-scan it returns the partial page with Stats.Truncated=true.
	Search(ctx context.Context, q LogQuery, budget kernel.ScanBudget) (LogPage, kernel.ScanStats, error)
	// Lookup fetches one record by id using hints: service names the segment set,
	// tsUS (event time, µs) selects the single block. ErrNotFound when absent.
	Lookup(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (*LogRecord, error)
}
