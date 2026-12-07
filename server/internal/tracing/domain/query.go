package domain

import (
	"context"
	"errors"
	"fmt"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Span query limits (docs/api.md §4.1: limit/cursor are the same as for logs).
const (
	// DefaultSpanLimit is the page size used when SpanQuery.Limit is 0.
	DefaultSpanLimit = 100
	// MaxSpanLimit is the largest accepted page size.
	MaxSpanLimit = 1000
)

var (
	// ErrInvalidQuery is wrapped by every SpanQuery validation error.
	ErrInvalidQuery = errors.New("tracing: invalid query")
	// ErrInvalidCursor is returned for a malformed or mismatched page cursor.
	ErrInvalidCursor = errors.New("tracing: invalid cursor")
	// ErrNotFound is returned by repositories when a row does not exist.
	ErrNotFound = errors.New("tracing: not found")
	// ErrTableMissing is the base error of TableMissingError.
	ErrTableMissing = errors.New("tracing: hot day table is missing")
)

// TableMissingError reports that a hot span day table required by a write does
// not exist; the HotIndexer backs off and retries (docs/storage.md §4.4). It
// mirrors sqldb.TableMissingError so the domain stays free of platform imports.
type TableMissingError struct {
	// Table is the missing day table name (e.g. "span_hot_20250101").
	Table string
}

// Error implements error.
func (e *TableMissingError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("tracing: hot day table %q does not exist", e.Table)
}

// Unwrap returns ErrTableMissing so errors.Is works.
func (e *TableMissingError) Unwrap() error { return ErrTableMissing }

// SpanSort is the order of the trace list (docs/api.md §4.1).
type SpanSort uint8

const (
	// SortStartDesc lists the most recent roots first (the default).
	SortStartDesc SpanSort = iota
	// SortDurationDesc lists the longest roots first.
	SortDurationDesc
)

// String returns "start_desc" or "duration_desc".
func (s SpanSort) String() string {
	switch s {
	case SortStartDesc:
		return "start_desc"
	case SortDurationDesc:
		return "duration_desc"
	}
	return fmt.Sprintf("SpanSort(%d)", uint8(s))
}

// Valid reports whether s is one of the defined sorts.
func (s SpanSort) Valid() bool { return s == SortStartDesc || s == SortDurationDesc }

// SpanPosition is a cursor: the sort key of the last row of the previous page.
// For SortStartDesc only StartUS is used (with TraceID as tie-breaker); for
// SortDurationDesc DurationUS is used (with TraceID as tie-breaker).
type SpanPosition struct {
	// StartUS is the span start time of the last returned row.
	StartUS int64
	// DurationUS is the span duration of the last returned row.
	DurationUS int64
	// TraceID is the trace id of the last returned row (the tie-breaker).
	TraceID kernel.TraceID
}

// SpanQuery selects root spans for the trace list (docs/api.md §4.1).
type SpanQuery struct {
	// Range is the start-time window [from, to). Required.
	Range kernel.TimeRange
	// Service matches the root span's service exactly; empty means all.
	Service string
	// InvolvedServices keeps only traces with at least one span emitted by any
	// of the listed services inside the window (OR between the values; the
	// root service is not required). Empty means no filter. It is ANDed with
	// Service, which still matches the root span only.
	InvolvedServices []string
	// NamePrefix matches the beginning of the root span's name.
	NamePrefix string
	// Status filters on the span status; nil means any.
	Status *SpanStatus
	// MinDurationUS keeps spans with duration_us >= MinDurationUS (0 = no bound).
	MinDurationUS int64
	// Sort is the list order (default SortStartDesc).
	Sort SpanSort
	// Limit is the page size, 1..MaxSpanLimit (0 means DefaultSpanLimit).
	Limit int
	// After continues a previous page strictly after that position in Sort order.
	After *SpanPosition
}

// Validate checks the query. A Limit of 0 is accepted and means "use the
// default"; call WithDefaults before executing the query.
func (q SpanQuery) Validate() error {
	if q.Range.IsZero() {
		return kernel.ErrTimeRangeRequired
	}
	if q.Range.FromUS() >= q.Range.ToUS() {
		return fmt.Errorf("%w: from_us %d >= to_us %d", ErrInvalidQuery, q.Range.FromUS(), q.Range.ToUS())
	}
	if q.Limit < 0 || q.Limit > MaxSpanLimit {
		return fmt.Errorf("%w: limit %d (want 0..%d)", ErrInvalidQuery, q.Limit, MaxSpanLimit)
	}
	if !q.Sort.Valid() {
		return fmt.Errorf("%w: sort %d", ErrInvalidQuery, uint8(q.Sort))
	}
	if q.MinDurationUS < 0 {
		return fmt.Errorf("%w: negative min_duration_us %d", ErrInvalidQuery, q.MinDurationUS)
	}
	for _, name := range q.InvolvedServices {
		if name == "" {
			return fmt.Errorf("%w: empty involved_service", ErrInvalidQuery)
		}
	}
	if q.Status != nil {
		switch *q.Status {
		case StatusUnset, StatusOK, StatusError:
		default:
			return fmt.Errorf("%w: status %d", ErrInvalidQuery, uint8(*q.Status))
		}
	}
	if q.After != nil {
		if !q.After.TraceID.Valid() {
			return fmt.Errorf("%w: after trace_id %q", ErrInvalidCursor, string(q.After.TraceID))
		}
		if q.After.StartUS < 0 || q.After.DurationUS < 0 {
			return fmt.Errorf("%w: after=(start_us=%d, duration_us=%d)", ErrInvalidCursor, q.After.StartUS, q.After.DurationUS)
		}
	}
	return nil
}

// WithDefaults returns q with Limit filled in. It does not validate.
func (q SpanQuery) WithDefaults() SpanQuery {
	if q.Limit == 0 {
		q.Limit = DefaultSpanLimit
	}
	return q
}

// TraceSpanAggregate is the list-page span summary of one trace (docs/api.md
// §4.1): how many spans the trace has in the hot tables of the list window, how
// many of them are ERROR, and which services emitted them.
type TraceSpanAggregate struct {
	// SpanCount is the number of hot spans of the trace in the window.
	SpanCount int
	// ErrorCount is the number of those spans whose status is ERROR.
	ErrorCount int
	// Services is the sorted unique list of their services.
	Services []string
}

// TraceSummarizer is the optional aggregate capability of a hot span
// repository. The trace list calls it once per page to fill span_count,
// services and error_count without a per-trace query; a repository that cannot
// answer it (or that only covers part of the data) leaves those fields out of
// the response instead of guessing, so the capability is not part of
// HotSpanRepository.
type TraceSummarizer interface {
	// SummarizeTraces returns one TraceSpanAggregate per trace id that has at
	// least one span with start_us in rng in the hot day tables. Trace ids
	// without hot spans are absent from the result.
	SummarizeTraces(ctx context.Context, traceIDs []kernel.TraceID, rng kernel.TimeRange) (map[kernel.TraceID]TraceSpanAggregate, error)
}

// RootPage is one page of root spans plus the "there are more" flag.
type RootPage struct {
	// Items are ordered according to the query sort.
	Items []Span
	// HasMore reports whether more roots match the query after the last item.
	HasMore bool
}

// HotSpanRepository is the hot span day-table port (docs/domain-model.md §5,
// docs/storage.md §3.3, §4). Implemented by infrastructure/hotspan on MySQL and
// GoldenDB.
type HotSpanRepository interface {
	// InsertBatch stores spans in the day table of each span's receive day
	// (bucket_tz) with INSERT IGNORE, so replay is idempotent. A missing day
	// table fails with *TableMissingError after the rows of other day tables
	// have been written.
	InsertBatch(ctx context.Context, spans []Span) error
	// ByTrace returns every span of traceID whose start time is in rng,
	// ordered by (start_us, span_id). Missing day tables are treated as empty.
	ByTrace(ctx context.Context, traceID kernel.TraceID, rng kernel.TimeRange) ([]Span, error)
	// ListRoots returns one page of root spans matching q (docs/api.md §4.1).
	ListRoots(ctx context.Context, q SpanQuery) (RootPage, error)
}

// ColdSpanReader reads spans of one trace from S3 span segments.
type ColdSpanReader interface {
	// ByTrace returns all spans of traceID whose StartUS lies in rng, de-duplicated by
	// (trace_id, span_id), ordered by (StartUS, SpanID). Budget semantics as ColdLogReader.Search.
	ByTrace(ctx context.Context, traceID kernel.TraceID, rng kernel.TimeRange, budget kernel.ScanBudget) ([]Span, kernel.ScanStats, error)
}
