// Package queryparams parses and validates the query string of the query API
// (docs/api.md §1, §3-§5) from url.Values, so the HTTP page handlers and the
// MCP tools share exactly one parsing/validation implementation.
//
// The functions never look at an *http.Request: the HTTP transport passes
// r.URL.Query(), the MCP transport converts its JSON arguments into the same
// url.Values. Validation that needs the application layer (window policy, cursor
// signature, keyword grammar) stays in the application; everything a transport
// can decide is decided here.
package queryparams

import (
	"context"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryerror"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// Request limits (docs/api.md §1, §3-§6).
const (
	// DefaultMaxLimit is the largest accepted page size (docs/api.md §3.1).
	DefaultMaxLimit = 1000
	// MaxServeServices is the largest number of service values of one query
	// (docs/api.md §3.1).
	MaxServeServices = 10
	// MaxContextCount is the largest accepted before/after value (docs/api.md
	// §3.4).
	MaxContextCount = 200
	// MaxTraceServices is the largest number of `service` values of one trace
	// list query (docs/api.md §4.1).
	MaxTraceServices = 10
	// MaxTraceMinDurationMS caps the min_duration_ms filter (docs/api.md §4.1).
	MaxTraceMinDurationMS = 86_400_000
)

// Epoch-millisecond bounds of the `from`/`to` integer form (docs/api.md §1):
// values below 10^11 are ambiguous (epoch seconds? micros?) and are rejected
// instead of guessed; values above the JavaScript Date range cannot be
// represented by the UI.
const (
	minEpochMS int64 = 100_000_000_000
	maxEpochMS int64 = 8_640_000_000_000_000
	// The same bounds in microseconds, used by the `ts_us` point-lookup hint.
	minEpochUS int64 = minEpochMS * 1000
	maxEpochUS int64 = maxEpochMS * 1000
)

// integerPattern is the accepted shape of an integer parameter.
var integerPattern = regexp.MustCompile(`^-?\d+$`)

// ParseLogsRequest parses and validates GET /logs (docs/api.md §3.1).
// Everything it cannot validate itself is left to the application layer (window
// policy, cursor signature, keyword grammar). maxLimit is the effective page
// limit cap (query.max_limit).
func ParseLogsRequest(v url.Values, maxLimit int) (queryapp.SearchLogsRequest, *queryerror.Error) {
	var req queryapp.SearchLogsRequest
	rng, aerr := ParseRange(v)
	if aerr != nil {
		return req, aerr
	}
	services, aerr := ParseServices(v, MaxServeServices)
	if aerr != nil {
		return req, aerr
	}
	levelMin, aerr := ParseLevel("level_min", v.Get("level_min"), 0)
	if aerr != nil {
		return req, aerr
	}
	traceID, spanID, aerr := ParseTraceFilter(v)
	if aerr != nil {
		return req, aerr
	}
	order, aerr := ParseOrder(v)
	if aerr != nil {
		return req, aerr
	}
	limit, aerr := ParseLimit(v, maxLimit)
	if aerr != nil {
		return req, aerr
	}
	return queryapp.SearchLogsRequest{
		Range:    rng,
		Services: services,
		Instance: strings.TrimSpace(v.Get("instance")),
		LevelMin: levelMin,
		Q:        strings.TrimSpace(v.Get("q")),
		TraceID:  string(traceID),
		SpanID:   string(spanID),
		Order:    order,
		Limit:    limit,
		Cursor:   strings.TrimSpace(v.Get("cursor")),
	}, nil
}

// ParseTraceListRequest parses GET /traces (docs/api.md §4.1).
func ParseTraceListRequest(v url.Values, maxLimit int) (queryapp.ListTracesRequest, *queryerror.Error) {
	var req queryapp.ListTracesRequest
	rng, aerr := ParseRange(v)
	if aerr != nil {
		return req, aerr
	}
	services, aerr := ParseServices(v, MaxTraceServices)
	if aerr != nil {
		return req, aerr
	}
	// involved_service accepts comma-separated and/or repeated values
	// (docs/api.md §4.1); unlike `service` it does not reject commas because the
	// UI sends one joined value.
	involved, aerr := ParseMultiServices(v, "involved_service", MaxTraceServices)
	if aerr != nil {
		return req, aerr
	}
	status := strings.ToUpper(strings.TrimSpace(v.Get("status")))
	switch status {
	case "", "ERROR", "OK", "UNSET":
	default:
		return req, queryerror.InvalidParam("status", "status must be ERROR, OK or UNSET",
			map[string]any{"value": v.Get("status")})
	}
	sortOrder := strings.ToLower(strings.TrimSpace(v.Get("sort")))
	switch sortOrder {
	case "", "start_desc", "duration_desc":
	default:
		return req, queryerror.InvalidParam("sort", "sort must be start_desc or duration_desc",
			map[string]any{"value": v.Get("sort")})
	}
	minDuration, _, aerr := ParseOptionalInt(v, "min_duration_ms", 0, MaxTraceMinDurationMS)
	if aerr != nil {
		return req, aerr
	}
	limit, aerr := ParseLimit(v, maxLimit)
	if aerr != nil {
		return req, aerr
	}
	return queryapp.ListTracesRequest{
		Range:            rng,
		Services:         services,
		InvolvedServices: involved,
		Name:             strings.TrimSpace(v.Get("name")),
		Status:           status,
		MinDurationMS:    int64(minDuration),
		Sort:             sortOrder,
		Limit:            limit,
		Cursor:           strings.TrimSpace(v.Get("cursor")),
	}, nil
}

// ParseStatsParams parses GET /stats/overview?from=&to=&service=&step=1h
// (docs/api.md §5).
func ParseStatsParams(v url.Values) (kernel.TimeRange, string, string, *queryerror.Error) {
	rng, aerr := ParseRange(v)
	if aerr != nil {
		return kernel.TimeRange{}, "", "", aerr
	}
	service := strings.TrimSpace(v.Get("service"))
	if strings.Contains(service, ",") {
		return kernel.TimeRange{}, "", "", queryerror.InvalidParam("service", "service must be a single service name here", nil)
	}
	step := strings.ToLower(strings.TrimSpace(v.Get("step")))
	switch step {
	case "", queryapp.StatsStep:
		step = queryapp.StatsStep
	default:
		return kernel.TimeRange{}, "", "", queryerror.InvalidParam("step", "only step=1h is supported",
			map[string]any{"value": step})
	}
	return rng, service, step, nil
}

// ParseContextParams parses the before/after/scope parameters of
// GET /logs/{id}/context (docs/api.md §3.4).
func ParseContextParams(v url.Values) (before, after int, scope string, aerr *queryerror.Error) {
	before, _, aerr = ParseOptionalInt(v, "before", 1, MaxContextCount)
	if aerr != nil {
		return 0, 0, "", aerr
	}
	after, _, aerr = ParseOptionalInt(v, "after", 1, MaxContextCount)
	if aerr != nil {
		return 0, 0, "", aerr
	}
	scope = strings.ToLower(strings.TrimSpace(v.Get("scope")))
	switch scope {
	case "", queryapp.ScopeInstance, queryapp.ScopeService, queryapp.ScopeTrace:
	default:
		return 0, 0, "", queryerror.InvalidParam("scope", "scope must be instance, service or trace",
			map[string]any{"value": scope})
	}
	return before, after, scope, nil
}

// ParseRange parses the mandatory from/to pair of a data query (docs/api.md
// §1).
func ParseRange(v url.Values) (kernel.TimeRange, *queryerror.Error) {
	fromRaw := strings.TrimSpace(v.Get("from"))
	toRaw := strings.TrimSpace(v.Get("to"))
	var missing []string
	if fromRaw == "" {
		missing = append(missing, "from")
	}
	if toRaw == "" {
		missing = append(missing, "to")
	}
	if len(missing) > 0 {
		return kernel.TimeRange{}, &queryerror.Error{
			Status:  http.StatusBadRequest,
			Code:    httpx.CodeTimeRangeRequired,
			Message: "from and to are required for every data query",
			Details: map[string]any{"required": missing},
		}
	}
	fromUS, aerr := ParseTimeParam("from", fromRaw)
	if aerr != nil {
		return kernel.TimeRange{}, aerr
	}
	toUS, aerr := ParseTimeParam("to", toRaw)
	if aerr != nil {
		return kernel.TimeRange{}, aerr
	}
	if fromUS >= toUS {
		return kernel.TimeRange{}, &queryerror.Error{
			Status:  http.StatusBadRequest,
			Code:    httpx.CodeTimeRangeInvalid,
			Message: "from must be strictly before to",
			Details: map[string]any{"from_us": fromUS, "to_us": toUS},
		}
	}
	return kernel.MustTimeRange(fromUS, toUS), nil
}

// ParseTimeParam parses one RFC3339 timestamp or epoch-millisecond integer.
// Integer values below 10^11 are rejected as ambiguous instead of being
// guessed.
func ParseTimeParam(param, raw string) (int64, *queryerror.Error) {
	if integerPattern.MatchString(raw) {
		ms, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || ms < minEpochMS || ms > maxEpochMS {
			return 0, &queryerror.Error{
				Status:  http.StatusBadRequest,
				Code:    httpx.CodeTimeRangeInvalid,
				Message: "time parameters must be RFC3339 or epoch milliseconds (>= 1e11); ambiguous integer values are rejected",
				Details: map[string]any{"param": param, "value": raw},
			}
		}
		return ms * 1000, nil
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return 0, &queryerror.Error{
			Status:  http.StatusBadRequest,
			Code:    httpx.CodeTimeRangeInvalid,
			Message: "time parameters must be RFC3339 (with offset) or epoch milliseconds",
			Details: map[string]any{"param": param, "value": raw},
		}
	}
	return t.UnixMicro(), nil
}

// ParseServices collects the repeatable `service` parameter. Values must be
// repeated, never comma-separated: a comma is rejected instead of being split
// silently, so a typo cannot broaden a query.
func ParseServices(v url.Values, max int) ([]string, *queryerror.Error) {
	values := v["service"]
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		if strings.Contains(name, ",") {
			return nil, queryerror.InvalidParam("service",
				"repeat the service parameter instead of separating names with commas", nil)
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	if len(out) > max {
		return nil, queryerror.InvalidParam("service",
			"at most "+strconv.Itoa(max)+" service values are allowed", map[string]any{"max": max})
	}
	return out, nil
}

// ParseMultiServices collects a repeatable, comma-separable service parameter
// (involved_service of GET /traces, docs/api.md §4.1): values may be repeated
// and/or comma-separated, are trimmed, de-duplicated and capped at max. An
// empty value is ignored, so a trailing comma is harmless.
func ParseMultiServices(v url.Values, param string, max int) ([]string, *queryerror.Error) {
	values := v[param]
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		for _, part := range strings.Split(raw, ",") {
			name := strings.TrimSpace(part)
			if name == "" {
				continue
			}
			if _, ok := seen[name]; ok {
				continue
			}
			seen[name] = struct{}{}
			out = append(out, name)
		}
	}
	if len(out) > max {
		return nil, queryerror.InvalidParam(param,
			"at most "+strconv.Itoa(max)+" service values are allowed", map[string]any{"max": max})
	}
	return out, nil
}

// ParseLevel parses a level name (kernel.ParseLevel accepts the documented
// aliases). An empty value yields def.
func ParseLevel(param, raw string, def kernel.Level) (kernel.Level, *queryerror.Error) {
	if strings.TrimSpace(raw) == "" {
		return def, nil
	}
	level, ok := kernel.ParseLevel(raw)
	if !ok {
		return 0, queryerror.InvalidParam(param, param+" must be one of DEBUG|INFO|WARN|ERROR|FATAL",
			map[string]any{"value": raw})
	}
	return level, nil
}

// ParseOptionalInt parses an integer parameter bounded to [min, max]. present
// reports that the parameter was given; absent parameters are left to the
// application defaults.
func ParseOptionalInt(v url.Values, param string, min, max int) (value int, present bool, aerr *queryerror.Error) {
	raw := strings.TrimSpace(v.Get(param))
	if raw == "" {
		return 0, false, nil
	}
	if !integerPattern.MatchString(raw) {
		return 0, false, queryerror.InvalidParam(param, param+" must be an integer",
			map[string]any{"value": raw})
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < min || n > max {
		return 0, false, queryerror.InvalidParam(param,
			param+" must be between "+strconv.Itoa(min)+" and "+strconv.Itoa(max),
			map[string]any{"min": min, "max": max, "value": raw})
	}
	return n, true, nil
}

// ParseLimit parses the page size against the configured maximum.
func ParseLimit(v url.Values, maxLimit int) (int, *queryerror.Error) {
	limit, _, aerr := ParseOptionalInt(v, "limit", 1, maxLimit)
	return limit, aerr
}

// ParseRecordID parses the {id} path segment (docs/api.md §3.3: the id is a
// decimal snowflake string).
func ParseRecordID(raw string) (kernel.RecordID, *queryerror.Error) {
	id, err := kernel.ParseRecordID(strings.TrimSpace(raw))
	if err != nil {
		return 0, queryerror.InvalidParam("id", "log id must be a positive decimal record id",
			map[string]any{"value": raw})
	}
	return id, nil
}

// ParseTraceID parses the {trace_id} path segment.
func ParseTraceID(raw string) (kernel.TraceID, *queryerror.Error) {
	id, err := kernel.ParseTraceID(strings.ToLower(strings.TrimSpace(raw)))
	if err != nil {
		return "", queryerror.InvalidParam("trace_id", "trace_id must be 32 lower-case hex chars",
			map[string]any{"value": raw})
	}
	return id, nil
}

// ParseTraceFilter parses the trace_id/span_id filters of GET /logs.
func ParseTraceFilter(v url.Values) (kernel.TraceID, kernel.SpanID, *queryerror.Error) {
	traceID, err := kernel.ParseTraceID(strings.ToLower(strings.TrimSpace(v.Get("trace_id"))))
	if err != nil {
		return "", "", queryerror.InvalidParam("trace_id", "trace_id must be 32 lower-case hex chars",
			map[string]any{"value": v.Get("trace_id")})
	}
	spanRaw := strings.ToLower(strings.TrimSpace(v.Get("span_id")))
	if spanRaw != "" && traceID.IsZero() {
		return "", "", queryerror.InvalidParam("span_id", "span_id requires trace_id", nil)
	}
	spanID, err := kernel.ParseSpanID(spanRaw)
	if err != nil {
		return "", "", queryerror.InvalidParam("span_id", "span_id must be 16 lower-case hex chars",
			map[string]any{"value": v.Get("span_id")})
	}
	return traceID, spanID, nil
}

// ParseOrder parses the log order parameter ("" means the application
// default).
func ParseOrder(v url.Values) (string, *queryerror.Error) {
	raw := strings.ToLower(strings.TrimSpace(v.Get("order")))
	switch raw {
	case "", "desc", "asc":
		return raw, nil
	}
	return "", queryerror.InvalidParam("order", "order must be desc or asc", map[string]any{"value": raw})
}

// ParsePointHints parses the `service` / `ts_us` hint pair of GET /logs/{id}
// and GET /logs/{id}/context (docs/api.md §3.3, §3.4). They are optional at the
// transport level: the application decides whether a cold record needs them.
func ParsePointHints(v url.Values) (string, int64, *queryerror.Error) {
	service := strings.TrimSpace(v.Get("service"))
	if strings.Contains(service, ",") {
		return "", 0, queryerror.InvalidParam("service", "service is a single exact match here; repeat it only on list endpoints", nil)
	}
	raw := strings.TrimSpace(v.Get("ts_us"))
	if raw == "" {
		return service, 0, nil
	}
	if !integerPattern.MatchString(raw) {
		return "", 0, queryerror.InvalidParam("ts_us", "ts_us must be an integer epoch in microseconds",
			map[string]any{"value": raw})
	}
	tsUS, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || tsUS < minEpochUS || tsUS > maxEpochUS {
		// Reuse the from/to epoch bounds: a tiny value is ambiguous and a value
		// near MaxInt64 overflows the cold lookup arithmetic (N-13).
		return "", 0, queryerror.InvalidParam("ts_us", "ts_us must be an epoch in microseconds between 100000000000000 and 8640000000000000000",
			map[string]any{"value": raw, "min": minEpochUS, "max": maxEpochUS})
	}
	return service, tsUS, nil
}

// ParseAppID parses the optional `app_id` filter: a positive decimal int64 (the
// API renders app ids as decimal strings). It returns 0 when the parameter is
// absent or blank.
func ParseAppID(v url.Values) (int64, *queryerror.Error) {
	raw := strings.TrimSpace(v.Get("app_id"))
	if raw == "" {
		return 0, nil
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, queryerror.InvalidParam("app_id", "app_id must be a positive integer",
			map[string]any{"value": raw})
	}
	return id, nil
}

// AppServices resolves the services reported by one application. Log and span
// records carry no application id, so the app_id filter is always expanded to
// the service names the Catalog registered under that application.
type AppServices interface {
	// ServiceNames returns the distinct service names of appID (sorted). An
	// unknown application yields an empty list.
	ServiceNames(ctx context.Context, appID int64) ([]string, error)
}

// ResolveAppFilter is the single implementation of the app_id filter, shared by
// the page API and the MCP tools so both return identical results. appID == 0
// (no filter) returns services unchanged; apps == nil answers 503
// BACKEND_UNAVAILABLE. See ExpandAppServices for the semantics and the meaning
// of empty.
func ResolveAppFilter(ctx context.Context, apps AppServices, appID int64, services []string, max int) (out []string, empty bool, aerr *queryerror.Error) {
	if appID == 0 {
		return services, false, nil
	}
	if apps == nil {
		return nil, false, &queryerror.Error{
			Status:  http.StatusServiceUnavailable,
			Code:    httpx.CodeBackendUnavailable,
			Message: "application filter is not available on this node",
		}
	}
	names, err := apps.ServiceNames(ctx, appID)
	if err != nil {
		return nil, false, queryerror.Map(err)
	}
	return ExpandAppServices(appID, names, services, max)
}

// ExpandAppServices applies an application's service names to an explicit
// `service` list:
//
//   - no explicit services: all of names (an error when there are more than max,
//     so the filter never silently widens or truncates);
//   - explicit services: those that are in names (intersection).
//
// empty=true means the filter matches no service at all; the caller must answer
// with an empty result instead of querying with an empty (= unrestricted)
// service list.
func ExpandAppServices(appID int64, names, services []string, max int) (out []string, empty bool, aerr *queryerror.Error) {
	if len(names) == 0 {
		return nil, true, nil
	}
	if len(services) == 0 {
		if len(names) > max {
			return nil, false, queryerror.InvalidParam("app_id",
				"the application has more services than one query may name; narrow it with service",
				map[string]any{"app_id": strconv.FormatInt(appID, 10), "services": len(names), "max": max})
		}
		return names, false, nil
	}
	owned := make(map[string]struct{}, len(names))
	for _, n := range names {
		owned[n] = struct{}{}
	}
	for _, s := range services {
		if _, ok := owned[s]; ok {
			out = append(out, s)
		}
	}
	return out, len(out) == 0, nil
}
