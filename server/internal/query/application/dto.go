// Package application holds the Query bounded context's use cases: log search
// (hot/cold/mixed routing, cursor pagination, near-real-time gap), point lookup
// and context, trace list/detail with read-side assembly, the catalog facade and
// live tail (docs/api.md §3-§5). It performs no HTTP work: the interfaces layer
// serializes the DTOs of this package.
package application

import "github.com/wyeye/goLogs/server/pkg/kernel"

// WarningCode is a non-fatal warning attached to a query response
// (docs/api.md §3.1). Empty slices are serialized as [] rather than null.
type WarningCode string

const (
	// WarningWindowClamped: the window was trimmed to the retention period.
	WarningWindowClamped WarningCode = "window_clamped"
	// WarningRecentGap: the window reaches into the last minutes that are not
	// sealed in S3 yet; only WARN+ records are complete there
	// (docs/architecture.md §4).
	WarningRecentGap WarningCode = "recent_gap"
	// WarningScanTruncated: the cold scan stopped early (budget/timeout), so
	// the result may be incomplete.
	WarningScanTruncated WarningCode = "scan_truncated"
	// WarningColdUnavailable: the cold path failed, the response carries only
	// what the hot tables returned (extension of the documented warning set;
	// used by GET /traces/{id} when S3 segments cannot be read).
	WarningColdUnavailable WarningCode = "cold_unavailable"
	// WarningSegmentsSkipped: at least one segment could not be read and was
	// skipped, so the result may be incomplete (R1-009). The number is reported
	// in stats.skipped_segments.
	WarningSegmentsSkipped WarningCode = "segments_skipped"
	// WarningSpansTruncated: the trace detail reached the span cap
	// (query/domain.MaxTraceSpans) and only the earliest spans are returned
	// (R1-015); span_count is the number of returned spans.
	WarningSpansTruncated WarningCode = "spans_truncated"
)

// hasWarningCode reports whether list contains code.
func hasWarningCode(list []WarningCode, code WarningCode) bool {
	for _, c := range list {
		if c == code {
			return true
		}
	}
	return false
}

// appendWarning appends code unless it is already present.
func appendWarning(list []WarningCode, code WarningCode) []WarningCode {
	for _, c := range list {
		if c == code {
			return list
		}
	}
	return append(list, code)
}

// QueryWindow is the effective query window (web/src/api/types.ts QueryWindow).
type QueryWindow struct {
	// FromUS is the inclusive start (epoch µs).
	FromUS int64 `json:"from_us"`
	// ToUS is the exclusive end (epoch µs).
	ToUS int64 `json:"to_us"`
	// Clamped reports that FromUS was raised to the retention floor.
	Clamped bool `json:"clamped"`
}

// QueryStats reports what a query did (web/src/api/types.ts QueryStats).
type QueryStats struct {
	// Path is "hot", "cold" or "mixed".
	Path string `json:"path"`
	// ScannedSegments is the number of segments whose blocks were read.
	ScannedSegments int `json:"scanned_segments"`
	// ScannedBytes is the compressed bytes read (cold path).
	ScannedBytes int64 `json:"scanned_bytes,omitempty"`
	// PrunedSegments is the number of segments excluded by pruning.
	PrunedSegments int `json:"pruned_segments,omitempty"`
	// ElapsedMS is the query duration in milliseconds.
	ElapsedMS int64 `json:"elapsed_ms"`
	// ScanTruncated reports that the cold scan stopped early.
	ScanTruncated bool `json:"scan_truncated"`
	// SkippedSegments is the number of unreadable segments the query skipped
	// (additive field, R1-009).
	SkippedSegments int `json:"skipped_segments,omitempty"`
}

// LogErrorDTO is the structured error of a log record
// (web/src/api/types.ts LogError). It is emitted as null when absent.
type LogErrorDTO struct {
	Type    string `json:"type,omitempty"`
	Message string `json:"message,omitempty"`
	Stack   string `json:"stack,omitempty"`
}

// LogRecordDTO is one log record as consumed by the Web UI
// (web/src/api/types.ts LogRecord). recv_us is included although the UI type
// does not declare it yet: the mock server emits it and the UI ignores unknown
// fields.
type LogRecordDTO struct {
	ID       string         `json:"id"`
	TsUS     int64          `json:"ts_us"`
	RecvUS   int64          `json:"recv_us,omitempty"`
	Level    string         `json:"level"`
	Service  string         `json:"service"`
	Instance string         `json:"instance"`
	TraceID  string         `json:"trace_id"`
	SpanID   string         `json:"span_id"`
	Logger   string         `json:"logger,omitempty"`
	Thread   string         `json:"thread,omitempty"`
	Caller   string         `json:"caller,omitempty"`
	Msg      string         `json:"msg"`
	Fields   map[string]any `json:"fields,omitempty"`
	// Error is always present (null when the record has no error), like the
	// mock API.
	Error *LogErrorDTO `json:"error"`
	// Flags is serialized as an object of booleans ({} when none is set).
	Flags kernel.Flags `json:"flags"`
}

// SearchLogsRequest is the normalized input of GET /logs (docs/api.md §3.1).
// The interfaces layer parses the query string into this struct; it validates
// the ids, q, order, limit and service count itself.
type SearchLogsRequest struct {
	// Range is the requested event-time window; it is required.
	Range kernel.TimeRange
	// Services matches any of the listed services (OR, ≤ MaxQueryServices).
	Services []string
	// Instance matches one instance exactly.
	Instance string
	// LevelMin is the minimum level (0 means DEBUG).
	LevelMin kernel.Level
	// Q is the raw keyword expression ("" means none).
	Q string
	// TraceID and SpanID are the raw id filters.
	TraceID string
	SpanID  string
	// Order is "desc" (default) or "asc".
	Order string
	// Limit is the page size 1..MaxLogLimit (0 means DefaultLogLimit).
	Limit int
	// Cursor is the next_cursor of the previous page ("" for the first page).
	Cursor string
}

// RecentGapDTO explains the recent_gap warning of GET /logs (docs/api.md §3.1).
// Records below MinLevel inside [FromUS, ToUS) may be missing because they are
// not sealed in S3 yet. It is present exactly when warnings contains
// "recent_gap".
type RecentGapDTO struct {
	// FromUS is the inclusive start of the possibly incomplete interval.
	FromUS int64 `json:"from_us"`
	// ToUS is the exclusive end (never after the request time).
	ToUS int64 `json:"to_us"`
	// MinLevel is the lowest level that is complete in the interval (the
	// configured hot_min_level).
	MinLevel string `json:"min_level"`
}

// SearchLogsResponse is the body of GET /logs (docs/api.md §3.1,
// web/src/api/types.ts LogSearchResponse).
type SearchLogsResponse struct {
	Items      []LogRecordDTO `json:"items"`
	NextCursor *string        `json:"next_cursor"`
	Window     QueryWindow    `json:"window"`
	Stats      QueryStats     `json:"stats"`
	Warnings   []WarningCode  `json:"warnings"`
	// RecentGap is additive for older clients and is present exactly when
	// Warnings contains WarningRecentGap.
	RecentGap *RecentGapDTO `json:"recent_gap,omitempty"`
}

// LogContextResponse is the body of GET /logs/{id}/context (docs/api.md §3.4,
// web/src/api/types.ts LogContextResponse).
type LogContextResponse struct {
	AnchorID string         `json:"anchor_id"`
	Scope    string         `json:"scope"`
	Window   QueryWindow    `json:"window"`
	Items    []LogRecordDTO `json:"items"`
}

// TraceSummaryDTO is one row of GET /traces (web/src/api/types.ts
// TraceSummary).
type TraceSummaryDTO struct {
	TraceID     string `json:"trace_id"`
	RootService string `json:"root_service"`
	RootName    string `json:"root_name"`
	StartUS     int64  `json:"start_us"`
	DurationUS  int64  `json:"duration_us"`
	Status      string `json:"status"`
	// SpanCount, Services and ErrorCount are the additive multi-service
	// summary of the trace (docs/api.md §4.1): the number of hot spans in the
	// window, their sorted distinct services (≤ MaxTraceListedServices) and the
	// number of ERROR spans. They are pointers so they disappear when the hot
	// tables cannot provide the summary; Status stays the root span's status.
	SpanCount  *int      `json:"span_count,omitempty"`
	Services   *[]string `json:"services,omitempty"`
	ErrorCount *int      `json:"error_count,omitempty"`
}

// TraceListResponse is the body of GET /traces (web/src/api/types.ts
// TraceListResponse).
type TraceListResponse struct {
	Items      []TraceSummaryDTO `json:"items"`
	NextCursor *string           `json:"next_cursor"`
	Window     QueryWindow       `json:"window"`
	Stats      QueryStats        `json:"stats"`
	Warnings   []WarningCode     `json:"warnings"`
}

// SpanDTO is one assembled span of a trace detail (web/src/api/types.ts Span).
type SpanDTO struct {
	SpanID        string         `json:"span_id"`
	ParentSpanID  string         `json:"parent_span_id"`
	Service       string         `json:"service"`
	Instance      string         `json:"instance"`
	Name          string         `json:"name"`
	Kind          string         `json:"kind"`
	StartUS       int64          `json:"start_us"`
	DurationUS    int64          `json:"duration_us"`
	SelfUS        int64          `json:"self_us"`
	OffsetUS      int64          `json:"offset_us"`
	Depth         int            `json:"depth"`
	Status        string         `json:"status"`
	StatusMessage string         `json:"status_message,omitempty"`
	Attrs         map[string]any `json:"attrs,omitempty"`
}

// TraceStatsDTO is the stats block of a trace detail. It mirrors
// web/src/api/types.ts TraceDetail.stats (three fields, unlike QueryStats).
type TraceStatsDTO struct {
	Path            string `json:"path"`
	ScannedSegments int    `json:"scanned_segments"`
	ElapsedMS       int64  `json:"elapsed_ms"`
	// SkippedSegments is the number of unreadable span segments the cold leg
	// skipped (additive field, R1-009).
	SkippedSegments int `json:"skipped_segments,omitempty"`
}

// ServiceStatDTO is one item of the per-service summary of a trace detail
// (docs/api.md §4.2, additive field).
type ServiceStatDTO struct {
	Service    string `json:"service"`
	SpanCount  int    `json:"span_count"`
	ErrorCount int    `json:"error_count"`
	// BusyUS is the summed self_us of the service's spans.
	BusyUS int64 `json:"busy_us"`
}

// TraceEdgeDTO is one aggregated cross-service parent->child call edge of a
// trace detail (docs/api.md §4.2, additive field).
type TraceEdgeDTO struct {
	From    string `json:"from"`
	To      string `json:"to"`
	Calls   int    `json:"calls"`
	Errors  int    `json:"errors"`
	TotalUS int64  `json:"total_us"`
}

// UnreportedCallDTO is a CLIENT span that looks like a remote call but has no
// child span in the trace (docs/api.md §4.2, additive field).
type UnreportedCallDTO struct {
	SpanID  string `json:"span_id"`
	Service string `json:"service"`
	Name    string `json:"name"`
	// Peer is peer.service, else net.peer.name, else "".
	Peer string `json:"peer"`
}

// TraceDetailResponse is the body of GET /traces/{trace_id} (docs/api.md §4.2,
// web/src/api/types.ts TraceDetail). Warnings is an additive field the UI
// ignores; it reports a degraded cold path.
type TraceDetailResponse struct {
	TraceID     string    `json:"trace_id"`
	StartUS     int64     `json:"start_us"`
	DurationUS  int64     `json:"duration_us"`
	SpanCount   int       `json:"span_count"`
	Services    []string  `json:"services"`
	Status      string    `json:"status"`
	Incomplete  bool      `json:"incomplete"`
	OrphanCount int       `json:"orphan_count"`
	Spans       []SpanDTO `json:"spans"`
	// ServiceStats, Edges and UnreportedCalls are the additive cross-service
	// view of the detail (docs/api.md §4.2): always present, empty when the
	// trace has a single service and every client call has a child span.
	ServiceStats    []ServiceStatDTO    `json:"service_stats"`
	Edges           []TraceEdgeDTO      `json:"edges"`
	UnreportedCalls []UnreportedCallDTO `json:"unreported_calls"`
	Stats           TraceStatsDTO       `json:"stats"`
	Warnings        []WarningCode       `json:"warnings,omitempty"`
	// RedactedSpans is additive for the MCP endpoint (docs/mcp.md §4): the
	// number of spans removed because their service is outside the token scope.
	// It is omitted when zero, so the page response is unchanged.
	RedactedSpans int `json:"redacted_spans,omitempty"`
}

// ServiceSummaryDTO is one item of GET /services (web/src/api/types.ts
// ServiceSummary).
type ServiceSummaryDTO struct {
	Name          string `json:"name"`
	LogCount      int64  `json:"log_count"`
	ErrorCount    int64  `json:"error_count"`
	WarnCount     int64  `json:"warn_count"`
	LastSeenUS    int64  `json:"last_seen_us"`
	InstanceCount int    `json:"instance_count"`
	// ActiveInstanceCount is the additive windowed count (docs/api.md §5):
	// instances seen inside the requested window, unlike InstanceCount which
	// also includes historical identities (e.g. previous Kubernetes pods).
	ActiveInstanceCount int      `json:"active_instance_count"`
	Langs               []string `json:"langs"`
}

// ServiceListResponse is the body of GET /services (web/src/api/types.ts
// ServiceListResponse).
type ServiceListResponse struct {
	Items    []ServiceSummaryDTO `json:"items"`
	Window   QueryWindow         `json:"window"`
	Warnings []WarningCode       `json:"warnings"`
}

// InstanceSummaryDTO is one item of GET /services/{name}/instances
// (web/src/api/types.ts InstanceSummary).
type InstanceSummaryDTO struct {
	Name       string `json:"name"`
	Host       string `json:"host,omitempty"`
	Version    string `json:"version"`
	Lang       string `json:"lang"`
	SDK        string `json:"sdk"`
	LastSeenUS int64  `json:"last_seen_us"`
	LogCount   int64  `json:"log_count"`
}

// InstanceListResponse is the body of GET /services/{name}/instances
// (web/src/api/types.ts InstanceListResponse).
type InstanceListResponse struct {
	Service string               `json:"service"`
	Items   []InstanceSummaryDTO `json:"items"`
}

// StatsPointDTO is one point of the /stats/overview series
// (web/src/api/types.ts StatsPoint).
type StatsPointDTO struct {
	TsUS       int64 `json:"ts_us"`
	LogCount   int64 `json:"log_count"`
	Bytes      int64 `json:"bytes"`
	WarnCount  int64 `json:"warn_count"`
	ErrorCount int64 `json:"error_count"`
}

// StatsOverviewResponse is the body of GET /stats/overview
// (web/src/api/types.ts StatsOverviewResponse).
type StatsOverviewResponse struct {
	Step     string          `json:"step"`
	Service  *string         `json:"service"`
	Series   []StatsPointDTO `json:"series"`
	Window   QueryWindow     `json:"window"`
	Warnings []WarningCode   `json:"warnings"`
}
