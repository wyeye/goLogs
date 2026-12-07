// Package domain (query) holds the pure logic of the Query bounded context: the
// query window policy (docs/api.md §2, docs/domain-model.md §4
// QueryWindowPolicy), the opaque pagination cursor (docs/api.md §3.1) and the
// trace assembler (docs/api.md §4.2, docs/domain-model.md §4 TraceAssembler).
//
// The package performs no I/O; the application layer wires it to the read ports
// of the Logging, Tracing and Catalog contexts.
package domain

import (
	"fmt"
	"time"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// DayUS is one day in microseconds.
const DayUS int64 = 24 * 3600 * 1_000_000

// Built-in defaults of the window policy (docs/api.md §2,
// docs/architecture.md §9, docs/decisions.md D-15). Every one of them is
// configurable; the defaults are only used when a zero WindowPolicyConfig is
// constructed.
const (
	// DefaultHotDays is the hot (day table) retention.
	DefaultHotDays = 15
	// DefaultColdDays is the full (S3 segment) retention.
	DefaultColdDays = 180
	// DefaultHotMinLevel is the lowest level indexed into the hot tables.
	DefaultHotMinLevel = kernel.LevelWarn
	// DefaultHotKeywordWindow is the hot window of a keyword query (LIKE
	// pre-filter + tokenizer post-filter).
	DefaultHotKeywordWindow = 24 * time.Hour
	// DefaultColdWindow is the cold-path window when services are given.
	DefaultColdWindow = 24 * time.Hour
	// DefaultColdNoServiceWindow is the cold-path window without a service.
	DefaultColdNoServiceWindow = 6 * time.Hour
	// DefaultTraceIDWindow is the trace_id (mixed) log window.
	DefaultTraceIDWindow = 24 * time.Hour
	// DefaultTraceListWindow is the GET /traces window.
	DefaultTraceListWindow = 7 * 24 * time.Hour
	// DefaultTraceDetailWindow is the GET /traces/{id} window.
	DefaultTraceDetailWindow = 24 * time.Hour
	// DefaultStatsWindow is the window of /services and /stats/* queries.
	DefaultStatsWindow = 31 * 24 * time.Hour
	// DefaultContextWindow is the radius of GET /logs/{id}/context around the
	// anchor record (±5 min, docs/api.md §3.4).
	DefaultContextWindow = 5 * time.Minute
)

// Kind identifies the query family (and log route) whose window limit applies.
// The zero value is invalid.
type Kind uint8

const (
	// KindLogsHot is a hot-table log query without keywords.
	KindLogsHot Kind = iota + 1
	// KindLogsHotKeyword is a hot-table log query with keywords: the LIKE
	// pre-filter limits the window to HotKeywordWindow.
	KindLogsHotKeyword
	// KindLogsCold is a cold-path log query with at least one service.
	KindLogsCold
	// KindLogsColdNoService is a cold-path log query without services: the
	// window shrinks to ColdNoServiceWindow.
	KindLogsColdNoService
	// KindLogsTraceID is a trace_id log query (hot + cold) with keywords, or
	// with a level below the hot minimum level.
	KindLogsTraceID
	// KindLogsTraceIDHot is a trace_id log query without keywords whose level
	// minimum is a hot level (WARN+): hot_days applies.
	KindLogsTraceIDHot
	// KindTraceList is GET /traces.
	KindTraceList
	// KindTraceDetail is GET /traces/{trace_id}.
	KindTraceDetail
	// KindStats is GET /services and GET /stats/overview.
	KindStats
	// KindContext is GET /logs/{id}/context (fixed ±ContextWindow window).
	KindContext
)

// String returns a stable name used in errors and logs.
func (k Kind) String() string {
	switch k {
	case KindLogsHot:
		return "logs_hot"
	case KindLogsHotKeyword:
		return "logs_hot_keyword"
	case KindLogsCold:
		return "logs_cold"
	case KindLogsColdNoService:
		return "logs_cold_no_service"
	case KindLogsTraceID:
		return "logs_trace_id"
	case KindLogsTraceIDHot:
		return "logs_trace_id_hot"
	case KindTraceList:
		return "trace_list"
	case KindTraceDetail:
		return "trace_detail"
	case KindStats:
		return "stats"
	case KindContext:
		return "context"
	}
	return fmt.Sprintf("Kind(%d)", uint8(k))
}

// IsLogs reports whether k is a log query family.
func (k Kind) IsLogs() bool {
	switch k {
	case KindLogsHot, KindLogsHotKeyword, KindLogsCold, KindLogsColdNoService,
		KindLogsTraceID, KindLogsTraceIDHot:
		return true
	}
	return false
}

// Route is the data path a log query takes (docs/api.md §3.1 stats.path).
type Route uint8

const (
	// RouteHot reads only the hot day tables.
	RouteHot Route = iota
	// RouteCold reads only S3 segments.
	RouteCold
	// RouteMixed reads both hot tables and S3 segments (trace_id queries).
	RouteMixed
)

// String returns "hot", "cold" or "mixed".
func (r Route) String() string {
	switch r {
	case RouteHot:
		return "hot"
	case RouteCold:
		return "cold"
	case RouteMixed:
		return "mixed"
	}
	return fmt.Sprintf("Route(%d)", uint8(r))
}

// IncludesCold reports whether the route reads S3 segments (and therefore
// suffers from the near-real-time seal gap, docs/architecture.md §4).
func (r Route) IncludesCold() bool { return r == RouteCold || r == RouteMixed }

// WindowErrorCode is the API error code of a rejected window
// (docs/api.md §1.1).
type WindowErrorCode string

const (
	// CodeTimeRangeTooLarge maps to HTTP 400 TIME_RANGE_TOO_LARGE.
	CodeTimeRangeTooLarge WindowErrorCode = "TIME_RANGE_TOO_LARGE"
	// CodeTimeRangeOutOfRetention maps to HTTP 400 TIME_RANGE_OUT_OF_RETENTION.
	CodeTimeRangeOutOfRetention WindowErrorCode = "TIME_RANGE_OUT_OF_RETENTION"
)

// WindowError is returned by WindowPolicy.Check when a window is rejected. The
// interfaces layer maps it to the API error envelope (details:
// max_window_seconds / retention_from_us).
type WindowError struct {
	// Code is TIME_RANGE_TOO_LARGE or TIME_RANGE_OUT_OF_RETENTION.
	Code WindowErrorCode
	// Kind is the query family that was checked.
	Kind Kind
	// MaxWindow is the configured window limit of Kind (0 when not applicable).
	MaxWindow time.Duration
	// Window is the request's window size (0 when not applicable).
	Window time.Duration
	// RetentionFromUS is the oldest queryable event time (for
	// TIME_RANGE_OUT_OF_RETENTION; 0 otherwise).
	RetentionFromUS int64
}

// Error implements error.
func (e *WindowError) Error() string {
	if e == nil {
		return "<nil>"
	}
	switch e.Code {
	case CodeTimeRangeOutOfRetention:
		return fmt.Sprintf("query: window is entirely before the retention period (retention starts at %d µs, %s)",
			e.RetentionFromUS, kernel.TimeFromMicro(e.RetentionFromUS).Format(time.RFC3339))
	case CodeTimeRangeTooLarge:
		return fmt.Sprintf("query: window is %s, %s allows at most %s", e.Window, e.Kind, e.MaxWindow)
	}
	return fmt.Sprintf("query: window rejected (%s)", e.Code)
}

// WindowPolicyConfig configures a WindowPolicy. Zero values fall back to the
// built-in defaults (Default*).
type WindowPolicyConfig struct {
	// HotDays is the hot retention (default DefaultHotDays).
	HotDays int
	// ColdDays is the full retention (default DefaultColdDays).
	ColdDays int
	// HotMinLevel is the lowest level stored in the hot tables
	// (default DefaultHotMinLevel).
	HotMinLevel kernel.Level
	// HotKeywordWindow bounds a hot keyword query (default 24h).
	HotKeywordWindow time.Duration
	// ColdWindow bounds a cold query with services (default 24h).
	ColdWindow time.Duration
	// ColdNoServiceWindow bounds a cold query without services (default 6h).
	ColdNoServiceWindow time.Duration
	// TraceIDWindow bounds a trace_id log query (default 24h).
	TraceIDWindow time.Duration
	// TraceListWindow bounds GET /traces (default 7d).
	TraceListWindow time.Duration
	// TraceDetailWindow bounds GET /traces/{id} (default 24h).
	TraceDetailWindow time.Duration
	// StatsWindow bounds /services and /stats/* (default 31d).
	StatsWindow time.Duration
	// ContextWindow is the context radius around the anchor log (default 5min).
	ContextWindow time.Duration
}

// DefaultWindowPolicyConfig returns the documented defaults (docs/api.md §2).
func DefaultWindowPolicyConfig() WindowPolicyConfig {
	return WindowPolicyConfig{
		HotDays:             DefaultHotDays,
		ColdDays:            DefaultColdDays,
		HotMinLevel:         DefaultHotMinLevel,
		HotKeywordWindow:    DefaultHotKeywordWindow,
		ColdWindow:          DefaultColdWindow,
		ColdNoServiceWindow: DefaultColdNoServiceWindow,
		TraceIDWindow:       DefaultTraceIDWindow,
		TraceListWindow:     DefaultTraceListWindow,
		TraceDetailWindow:   DefaultTraceDetailWindow,
		StatsWindow:         DefaultStatsWindow,
		ContextWindow:       DefaultContextWindow,
	}
}

// WindowPolicy is the QueryWindowPolicy domain service (docs/domain-model.md §4):
// it decides the data path and the maximum window of a log query and enforces
// the window/retention rules of every timed query.
type WindowPolicy struct {
	cfg WindowPolicyConfig
}

// NewWindowPolicy validates cfg, filling zero fields with the defaults.
func NewWindowPolicy(cfg WindowPolicyConfig) (*WindowPolicy, error) {
	def := DefaultWindowPolicyConfig()
	if cfg.HotDays == 0 {
		cfg.HotDays = def.HotDays
	}
	if cfg.ColdDays == 0 {
		cfg.ColdDays = def.ColdDays
	}
	if cfg.HotMinLevel == 0 {
		cfg.HotMinLevel = def.HotMinLevel
	}
	if cfg.HotKeywordWindow == 0 {
		cfg.HotKeywordWindow = def.HotKeywordWindow
	}
	if cfg.ColdWindow == 0 {
		cfg.ColdWindow = def.ColdWindow
	}
	if cfg.ColdNoServiceWindow == 0 {
		cfg.ColdNoServiceWindow = def.ColdNoServiceWindow
	}
	if cfg.TraceIDWindow == 0 {
		cfg.TraceIDWindow = def.TraceIDWindow
	}
	if cfg.TraceListWindow == 0 {
		cfg.TraceListWindow = def.TraceListWindow
	}
	if cfg.TraceDetailWindow == 0 {
		cfg.TraceDetailWindow = def.TraceDetailWindow
	}
	if cfg.StatsWindow == 0 {
		cfg.StatsWindow = def.StatsWindow
	}
	if cfg.ContextWindow == 0 {
		cfg.ContextWindow = def.ContextWindow
	}

	switch {
	case cfg.HotDays < 0:
		return nil, fmt.Errorf("query: HotDays must be > 0, got %d", cfg.HotDays)
	case cfg.ColdDays < 0:
		return nil, fmt.Errorf("query: ColdDays must be > 0, got %d", cfg.ColdDays)
	case cfg.HotDays > cfg.ColdDays:
		return nil, fmt.Errorf("query: HotDays (%d) must not exceed ColdDays (%d)", cfg.HotDays, cfg.ColdDays)
	case !cfg.HotMinLevel.Valid():
		return nil, fmt.Errorf("query: invalid HotMinLevel %d", uint8(cfg.HotMinLevel))
	case cfg.HotKeywordWindow < 0 || cfg.ColdWindow < 0 || cfg.ColdNoServiceWindow < 0 ||
		cfg.TraceIDWindow < 0 || cfg.TraceListWindow < 0 || cfg.TraceDetailWindow < 0 ||
		cfg.StatsWindow < 0 || cfg.ContextWindow < 0:
		return nil, fmt.Errorf("query: window limits must be > 0")
	}
	return &WindowPolicy{cfg: cfg}, nil
}

// MustWindowPolicy is NewWindowPolicy that panics; for tests and constants only.
func MustWindowPolicy(cfg WindowPolicyConfig) *WindowPolicy {
	p, err := NewWindowPolicy(cfg)
	if err != nil {
		panic(err)
	}
	return p
}

// Config returns the effective configuration.
func (p *WindowPolicy) Config() WindowPolicyConfig { return p.cfg }

// HotMinLevel returns the lowest level stored in the hot tables.
func (p *WindowPolicy) HotMinLevel() kernel.Level { return p.cfg.HotMinLevel }

// HotDays returns the hot retention in days.
func (p *WindowPolicy) HotDays() int { return p.cfg.HotDays }

// ColdDays returns the full retention in days.
func (p *WindowPolicy) ColdDays() int { return p.cfg.ColdDays }

// HotWindow returns the hot retention as a duration (hot_days).
func (p *WindowPolicy) HotWindow() time.Duration {
	return time.Duration(p.cfg.HotDays) * 24 * time.Hour
}

// ContextWindow returns the context radius around an anchor record.
func (p *WindowPolicy) ContextWindow() time.Duration { return p.cfg.ContextWindow }

// RetentionFromUS returns the oldest queryable event time of the cold path:
// now - cold_days.
func (p *WindowPolicy) RetentionFromUS(now time.Time) int64 {
	return now.UnixMicro() - int64(p.cfg.ColdDays)*DayUS
}

// RetentionFloorUS returns the oldest queryable event time of kind: hot-only
// kinds (hot log tables, trace list) stop at now - hot_days, every other kind
// keeps the full now - cold_days retention.
func (p *WindowPolicy) RetentionFloorUS(kind Kind, now time.Time) int64 {
	if kind.hotOnly() {
		return now.UnixMicro() - int64(p.cfg.HotDays)*DayUS
	}
	return p.RetentionFromUS(now)
}

// hotOnly reports whether kind is answered exclusively by the hot tables.
func (k Kind) hotOnly() bool {
	switch k {
	case KindLogsHot, KindLogsHotKeyword, KindLogsTraceIDHot, KindTraceList:
		return true
	}
	return false
}

// IsHotLevel reports whether level is stored in the hot tables.
func (p *WindowPolicy) IsHotLevel(level kernel.Level) bool { return level >= p.cfg.HotMinLevel }

// MaxWindow returns the maximum window size of kind. It returns 0 for an
// unknown kind.
func (p *WindowPolicy) MaxWindow(kind Kind) time.Duration {
	switch kind {
	case KindLogsHot:
		return p.HotWindow()
	case KindLogsHotKeyword:
		return p.cfg.HotKeywordWindow
	case KindLogsCold:
		return p.cfg.ColdWindow
	case KindLogsColdNoService:
		return p.cfg.ColdNoServiceWindow
	case KindLogsTraceID:
		return p.cfg.TraceIDWindow
	case KindLogsTraceIDHot:
		return p.HotWindow()
	case KindTraceList:
		return p.cfg.TraceListWindow
	case KindTraceDetail:
		return p.cfg.TraceDetailWindow
	case KindStats:
		return p.cfg.StatsWindow
	case KindContext:
		return 2 * p.cfg.ContextWindow
	}
	return 0
}

// LogWindowRequest is the normalized input of PlanLogs: the properties of a log
// request that select the data path and the window limit (docs/api.md §2).
type LogWindowRequest struct {
	// LevelMin is the requested minimum level (0 means DEBUG/unset, which is
	// not a hot level).
	LevelMin kernel.Level
	// HasKeywords reports whether q was given.
	HasKeywords bool
	// HasTraceID reports whether trace_id was given.
	HasTraceID bool
	// Services is the number of service values of the query.
	Services int
}

// LogPlan is the routing decision for a logs request.
type LogPlan struct {
	// Route is the data path (hot, cold or mixed).
	Route Route
	// Kind is the window rule that applies to this request.
	Kind Kind
	// MaxWindow is the maximum window size (== MaxWindow(Kind)).
	MaxWindow time.Duration
}

// PlanLogs picks the route and window rule of a normalized log request
// (docs/api.md §2):
//
//	level_min >= hot_min_level, no q        hot_days          hot
//	level_min >= hot_min_level, q           24h               hot
//	other levels / unset                    24h (6h w/o svc)  cold
//	trace_id, no q, hot level               hot_days          mixed
//	trace_id, otherwise                     24h               mixed
func (p *WindowPolicy) PlanLogs(req LogWindowRequest) LogPlan {
	hot := req.LevelMin >= p.cfg.HotMinLevel
	var kind Kind
	switch {
	case req.HasTraceID && hot && !req.HasKeywords:
		kind = KindLogsTraceIDHot
	case req.HasTraceID:
		kind = KindLogsTraceID
	case hot && req.HasKeywords:
		kind = KindLogsHotKeyword
	case hot:
		kind = KindLogsHot
	case req.Services == 0:
		kind = KindLogsColdNoService
	default:
		kind = KindLogsCold
	}

	var route Route
	switch kind {
	case KindLogsHot, KindLogsHotKeyword:
		route = RouteHot
	case KindLogsCold, KindLogsColdNoService:
		route = RouteCold
	default:
		route = RouteMixed
	}
	return LogPlan{Route: route, Kind: kind, MaxWindow: p.MaxWindow(kind)}
}

// Check enforces the window size limit of kind and the retention floor: the
// window must not be larger than MaxWindow(kind) and must not end before
// now - cold_days. Partial overlap with the retention period is NOT an error;
// use ClampToRetention for that.
//
// A zero/negative range is reported with the kernel sentinels
// (ErrTimeRangeRequired / ErrTimeRangeInvalid).
func (p *WindowPolicy) Check(kind Kind, rng kernel.TimeRange, now time.Time) error {
	if rng.IsZero() {
		return kernel.ErrTimeRangeRequired
	}
	if rng.FromUS() >= rng.ToUS() {
		return kernel.ErrTimeRangeInvalid
	}
	limit := p.MaxWindow(kind)
	// Compare in microseconds: time.Duration overflows for spans longer than
	// ~292 years, and a negative duration would pass a naive size check (HI-03).
	spanUS := uint64(rng.ToUS()) - uint64(rng.FromUS())
	if limit > 0 && spanUS > uint64(limit.Microseconds()) {
		return &WindowError{
			Code:            CodeTimeRangeTooLarge,
			Kind:            kind,
			MaxWindow:       limit,
			Window:          rng.Size(),
			RetentionFromUS: 0,
		}
	}
	floor := p.RetentionFloorUS(kind, now)
	if rng.ToUS() <= floor {
		return &WindowError{
			Code:            CodeTimeRangeOutOfRetention,
			Kind:            kind,
			MaxWindow:       limit,
			Window:          rng.Size(),
			RetentionFromUS: floor,
		}
	}
	return nil
}

// ClampToRetention trims the part of rng that is older than the retention
// floor of kind (now - cold_days, or now - hot_days for hot-only kinds).
// clamped reports whether the start was moved; ok is false when nothing of rng
// is left (the window is fully out of retention).
func (p *WindowPolicy) ClampToRetention(rng kernel.TimeRange, kind Kind, now time.Time) (out kernel.TimeRange, clamped bool, ok bool) {
	return rng.ClampFrom(p.RetentionFloorUS(kind, now))
}
