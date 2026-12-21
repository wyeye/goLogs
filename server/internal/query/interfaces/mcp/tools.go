package mcp

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"time"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryerror"
	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryparams"
)

// argKind is the JSON type of one tool argument.
type argKind int

const (
	// argString is a JSON string copied as-is.
	argString argKind = iota
	// argScalar accepts a JSON string or integer and copies its text form.
	argScalar
	// argTime is RFC3339 or epoch milliseconds (string or integer).
	argTime
	// argInt is an integer (JSON number or numeric string).
	argInt
	// argStrings is an array of strings mapped to a repeated parameter.
	argStrings
)

// argSpec declares one tool argument and how it maps to url.Values.
type argSpec struct {
	name string
	kind argKind
}

// tool is one MCP tool.
type tool struct {
	name        string
	description string
	schema      map[string]any
	args        []argSpec
	// call runs the query; v holds the JSON arguments converted to url.Values.
	call func(h *Handler, ctx context.Context, v url.Values) (any, *queryerror.Error)
}

// toolDefinition is the tools/list entry.
type toolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
	Annotations map[string]any `json:"annotations"`
}

// toolAnnotations marks every tool as read-only (docs/mcp.md §3).
var toolAnnotations = map[string]any{"readOnlyHint": true, "openWorldHint": false}

// registerTools builds the tool table (docs/mcp.md §3). Every tool except
// get_server_time maps 1:1 to a page endpoint and reuses its parser and use
// case.
func (h *Handler) registerTools() {
	h.addTool(h.searchLogsTool())
	h.addTool(h.getLogTool())
	h.addTool(h.getLogContextTool())
	h.addTool(h.searchTracesTool())
	h.addTool(h.getTraceTool())
	h.addTool(h.listServicesTool())
	h.addTool(h.listServiceInstancesTool())
	h.addTool(h.statsOverviewTool())
	h.addTool(h.serverTimeTool())
}

// addTool registers t.
func (h *Handler) addTool(t *tool) {
	h.tools[t.name] = t
	h.order = append(h.order, t)
}

// toolDefinitions returns the tools/list payload, in registration order.
func (h *Handler) toolDefinitions() []toolDefinition {
	out := make([]toolDefinition, 0, len(h.order))
	for _, t := range h.order {
		out = append(out, toolDefinition{
			Name:        t.name,
			Description: t.description,
			InputSchema: t.schema,
			Annotations: toolAnnotations,
		})
	}
	return out
}

// ---- tools --------------------------------------------------------------

// searchLogsTool builds search_logs (GET /logs).
func (h *Handler) searchLogsTool() *tool {
	return &tool{
		name: "search_logs",
		description: "Search log records over [from,to). Mirrors GET /api/v1/logs exactly (same parameters, window " +
			"policy, cursor and response). Hot path: level_min >= WARN is complete immediately; the cold path (S3 " +
			"segments) is limited to 24h per query (6h without service) and a window that reaches into the last ~5 " +
			"minutes may carry warnings=[\"recent_gap\"] (records below recent_gap.min_level inside " +
			"recent_gap{from_us,to_us} may be missing). Page with next_cursor plus the same filters.",
		schema: objectSchema(map[string]any{
			"from":      timeProp("Window start (inclusive): RFC3339 with offset or epoch milliseconds."),
			"to":        timeProp("Window end (exclusive): RFC3339 with offset or epoch milliseconds."),
			"service":   arrayProp("Exact service names (OR, max 10). Omit only when the token scope names at most 10 services; without it the whole scope is searched.", 10),
			"app_id":    scalarProp("Application id (decimal string or integer). Expands to the services of that application, like the page API (intersected with service when both are given); an application with more than 10 services needs service to narrow it."),
			"instance":  stringProp("Exact instance name."),
			"level_min": enumProp("Minimum level (default DEBUG). level_min >= WARN uses the complete hot path; any lower level reads S3 segments.", "DEBUG", "INFO", "WARN", "ERROR", "FATAL"),
			"q": stringProp("Keyword expression: `timeout order` = all tokens (AND), `\"query timed out\"` = phrase, " +
				"`-keyword` = NOT, `contains:foo` = substring (requires service, ignores the token bloom, stricter " +
				"scan budget). Matches msg, error.type and error.message case-insensitively."),
			"trace_id": stringProp("32 lower-case hex trace id."),
			"span_id":  stringProp("16 lower-case hex span id; requires trace_id."),
			"order":    enumProp("Sort order (default desc).", "desc", "asc"),
			"limit":    intProp("Page size 1..1000 (MCP default 20; explicit values follow the page rules).", 1, 1000),
			"cursor":   stringProp("next_cursor of the previous page. Cursors expire after 15 minutes and must be used with the same filters."),
		}, "from", "to"),
		args: []argSpec{
			{"from", argTime}, {"to", argTime}, {"app_id", argScalar}, {"service", argStrings}, {"instance", argString},
			{"level_min", argString}, {"q", argString}, {"trace_id", argString}, {"span_id", argString},
			{"order", argString}, {"limit", argInt}, {"cursor", argString},
		},
		call: func(h *Handler, ctx context.Context, v url.Values) (any, *queryerror.Error) {
			applyDefaultLimit(v, h.cfg.DefaultLimit)
			req, aerr := queryparams.ParseLogsRequest(v, h.cfg.MaxLimit)
			if aerr != nil {
				return nil, aerr
			}
			services, empty, aerr := h.expandAppFilter(ctx, v, req.Services, queryparams.MaxServeServices)
			if aerr != nil {
				return nil, aerr
			}
			if empty {
				return queryapp.EmptyLogsResponse(req.Range), nil
			}
			req.Services = services
			resp, err := h.deps.Logs.Search(ctx, req)
			if err != nil {
				return nil, queryerror.Map(err)
			}
			return resp, nil
		},
	}
}

// getLogTool builds get_log (GET /logs/{id}).
func (h *Handler) getLogTool() *tool {
	return &tool{
		name: "get_log",
		description: "Fetch one log record by id (mirrors GET /api/v1/logs/{id}). Hot (WARN+) records are looked " +
			"up by primary key; cold (INFO/DEBUG) records need the service and ts_us hints. Records outside the " +
			"token scope answer NOT_FOUND.",
		schema: objectSchema(map[string]any{
			"id":      scalarProp("Decimal log id (snowflake)."),
			"service": stringProp("Service name hint; required to locate a cold record."),
			"ts_us":   intProp("Event time hint in epoch microseconds; required to locate a cold record.", 0, 0),
		}, "id"),
		args: []argSpec{{"id", argScalar}, {"service", argString}, {"ts_us", argInt}},
		call: func(h *Handler, ctx context.Context, v url.Values) (any, *queryerror.Error) {
			id, aerr := queryparams.ParseRecordID(v.Get("id"))
			if aerr != nil {
				return nil, aerr
			}
			service, tsUS, aerr := queryparams.ParsePointHints(v)
			if aerr != nil {
				return nil, aerr
			}
			rec, err := h.deps.Logs.GetByID(ctx, id, service, tsUS)
			if err != nil {
				return nil, queryerror.Map(err)
			}
			return rec, nil
		},
	}
}

// getLogContextTool builds get_log_context (GET /logs/{id}/context).
func (h *Handler) getLogContextTool() *tool {
	return &tool{
		name: "get_log_context",
		description: "Neighbouring log records of one record (mirrors GET /api/v1/logs/{id}/context): a fixed " +
			"±5 minute window around its event time, scope instance (default), service or trace. Cold records need " +
			"the service and ts_us hints. Out-of-scope anchors answer NOT_FOUND.",
		schema: objectSchema(map[string]any{
			"id":      scalarProp("Decimal log id (snowflake) of the anchor."),
			"service": stringProp("Service name hint; required to locate a cold record."),
			"ts_us":   intProp("Event time hint in epoch microseconds; required to locate a cold record.", 0, 0),
			"before":  intProp("Number of older records, 1..200 (default 20).", 1, 200),
			"after":   intProp("Number of newer records, 1..200 (default 20).", 1, 200),
			"scope":   enumProp("Neighbour scope (default instance).", "instance", "service", "trace"),
		}, "id"),
		args: []argSpec{
			{"id", argScalar}, {"service", argString}, {"ts_us", argInt},
			{"before", argInt}, {"after", argInt}, {"scope", argString},
		},
		call: func(h *Handler, ctx context.Context, v url.Values) (any, *queryerror.Error) {
			id, aerr := queryparams.ParseRecordID(v.Get("id"))
			if aerr != nil {
				return nil, aerr
			}
			service, tsUS, aerr := queryparams.ParsePointHints(v)
			if aerr != nil {
				return nil, aerr
			}
			before, after, scopeName, aerr := queryparams.ParseContextParams(v)
			if aerr != nil {
				return nil, aerr
			}
			resp, err := h.deps.Logs.Context(ctx, queryapp.LogContextRequest{
				ID:      id,
				Service: service,
				TsUS:    tsUS,
				Before:  before,
				After:   after,
				Scope:   scopeName,
			})
			if err != nil {
				return nil, queryerror.Map(err)
			}
			return resp, nil
		},
	}
}

// searchTracesTool builds search_traces (GET /traces).
func (h *Handler) searchTracesTool() *tool {
	return &tool{
		name: "search_traces",
		description: "List traces by their root span over [from,to) (mirrors GET /api/v1/traces): hot span tables " +
			"only (sampled or erroneous traces), window at most 7d. span_count/services/error_count are present for " +
			"the current page when the hot tables can aggregate them. A token with a limited scope only lists " +
			"traces whose root span is in scope, and cuts services to the scope (omitting span_count/error_count " +
			"when an out-of-scope span was removed). Page with next_cursor plus the same filters.",
		schema: objectSchema(map[string]any{
			"from":    timeProp("Window start (inclusive): RFC3339 with offset or epoch milliseconds."),
			"to":      timeProp("Window end (exclusive): RFC3339 with offset or epoch milliseconds."),
			"service": arrayProp("Root-span service names (OR, max 10).", 10),
			"app_id":  scalarProp("Application id (decimal string or integer). Limits the root-span service to that application (same rules as search_logs); involved_service is not affected."),
			"involved_service": arrayProp("Keep traces with at least one span of any listed service in the "+
				"window (OR, max 10; ANDed with service). Without service the token scope is used as the "+
				"root-span filter.", 10),
			"name":            stringProp("Root span name prefix."),
			"status":          enumProp("Root span status.", "ERROR", "OK", "UNSET"),
			"min_duration_ms": intProp("Minimum root duration in milliseconds.", 0, 86_400_000),
			"sort":            enumProp("Sort order (default start_desc).", "start_desc", "duration_desc"),
			"limit":           intProp("Page size 1..1000 (MCP default 20).", 1, 1000),
			"cursor":          stringProp("next_cursor of the previous page."),
		}, "from", "to"),
		args: []argSpec{
			{"from", argTime}, {"to", argTime}, {"app_id", argScalar}, {"service", argStrings}, {"involved_service", argStrings},
			{"name", argString}, {"status", argString}, {"min_duration_ms", argInt},
			{"sort", argString}, {"limit", argInt}, {"cursor", argString},
		},
		call: func(h *Handler, ctx context.Context, v url.Values) (any, *queryerror.Error) {
			applyDefaultLimit(v, h.cfg.DefaultLimit)
			req, aerr := queryparams.ParseTraceListRequest(v, h.cfg.MaxLimit)
			if aerr != nil {
				return nil, aerr
			}
			services, empty, aerr := h.expandAppFilter(ctx, v, req.Services, queryparams.MaxTraceServices)
			if aerr != nil {
				return nil, aerr
			}
			if empty {
				return queryapp.EmptyTracesResponse(req.Range), nil
			}
			req.Services = services
			resp, err := h.deps.Traces.List(ctx, req)
			if err != nil {
				return nil, queryerror.Map(err)
			}
			return resp, nil
		},
	}
}

// getTraceTool builds get_trace (GET /traces/{trace_id}).
func (h *Handler) getTraceTool() *tool {
	return &tool{
		name: "get_trace",
		description: "Fetch one trace with its spans and cross-service view (mirrors GET /api/v1/traces/{trace_id}: " +
			"window at most 24h, spans capped by query.max_spans_per_trace). Spans of services outside the token " +
			"scope are removed and every aggregate is recomputed; their count is reported in redacted_spans. A trace " +
			"with no in-scope span answers NOT_FOUND.",
		schema: objectSchema(map[string]any{
			"trace_id": stringProp("32 lower-case hex trace id."),
			"from":     timeProp("Window start (inclusive): RFC3339 with offset or epoch milliseconds."),
			"to":       timeProp("Window end (exclusive): RFC3339 with offset or epoch milliseconds."),
		}, "trace_id", "from", "to"),
		args: []argSpec{{"trace_id", argString}, {"from", argTime}, {"to", argTime}},
		call: func(h *Handler, ctx context.Context, v url.Values) (any, *queryerror.Error) {
			traceID, aerr := queryparams.ParseTraceID(v.Get("trace_id"))
			if aerr != nil {
				return nil, aerr
			}
			rng, aerr := queryparams.ParseRange(v)
			if aerr != nil {
				return nil, aerr
			}
			resp, err := h.deps.Traces.Detail(ctx, traceID, rng)
			if err != nil {
				return nil, queryerror.Map(err)
			}
			return resp, nil
		},
	}
}

// listServicesTool builds list_services (GET /services).
func (h *Handler) listServicesTool() *tool {
	return &tool{
		name: "list_services",
		description: "List the services with their log/error/warn counts and last report time over [from,to) " +
			"(mirrors GET /api/v1/services, window at most 31d from usage_hourly). Only services in the token scope " +
			"are returned.",
		schema: objectSchema(map[string]any{
			"from":   timeProp("Window start (inclusive): RFC3339 with offset or epoch milliseconds."),
			"to":     timeProp("Window end (exclusive): RFC3339 with offset or epoch milliseconds."),
			"app_id": scalarProp("Application id (decimal string or integer). Only list the services of that application."),
		}, "from", "to"),
		args: []argSpec{{"from", argTime}, {"to", argTime}, {"app_id", argScalar}},
		call: func(h *Handler, ctx context.Context, v url.Values) (any, *queryerror.Error) {
			rng, aerr := queryparams.ParseRange(v)
			if aerr != nil {
				return nil, aerr
			}
			appID, aerr := queryparams.ParseAppID(v)
			if aerr != nil {
				return nil, aerr
			}
			var appFilter *int64
			if appID != 0 {
				appFilter = &appID
			}
			resp, err := h.deps.Catalog.ListServices(ctx, rng, appFilter)
			if err != nil {
				return nil, queryerror.Map(err)
			}
			return resp, nil
		},
	}
}

// listServiceInstancesTool builds list_service_instances
// (GET /services/{name}/instances).
func (h *Handler) listServiceInstancesTool() *tool {
	return &tool{
		name:        "list_service_instances",
		description: "List the instances of one service (mirrors GET /api/v1/services/{name}/instances). A service outside the token scope answers NOT_FOUND.",
		schema: objectSchema(map[string]any{
			"name": stringProp("Exact service name."),
		}, "name"),
		args: []argSpec{{"name", argString}},
		call: func(h *Handler, ctx context.Context, v url.Values) (any, *queryerror.Error) {
			name := strings.TrimSpace(v.Get("name"))
			if name == "" {
				return nil, queryerror.InvalidParam("name", "service name is required", nil)
			}
			resp, err := h.deps.Catalog.ListInstances(ctx, name)
			if err != nil {
				return nil, queryerror.Map(err)
			}
			return resp, nil
		},
	}
}

// statsOverviewTool builds stats_overview (GET /stats/overview).
func (h *Handler) statsOverviewTool() *tool {
	return &tool{
		name: "stats_overview",
		description: "Hourly log/bytes/warn/error series over [from,to) (mirrors GET /api/v1/stats/overview, " +
			"window at most 31d). With service the series of that service is returned (it must be in the token " +
			"scope); without it the in-scope services are summed.",
		schema: objectSchema(map[string]any{
			"from":    timeProp("Window start (inclusive): RFC3339 with offset or epoch milliseconds."),
			"to":      timeProp("Window end (exclusive): RFC3339 with offset or epoch milliseconds."),
			"service": stringProp("One exact service name (omit to aggregate the token scope)."),
			"step":    enumProp("Bucket size; only 1h is supported.", "1h"),
		}, "from", "to"),
		args: []argSpec{{"from", argTime}, {"to", argTime}, {"service", argString}, {"step", argString}},
		call: func(h *Handler, ctx context.Context, v url.Values) (any, *queryerror.Error) {
			rng, service, step, aerr := queryparams.ParseStatsParams(v)
			if aerr != nil {
				return nil, aerr
			}
			resp, err := h.deps.Catalog.StatsOverview(ctx, rng, service, step)
			if err != nil {
				return nil, queryerror.Map(err)
			}
			return resp, nil
		},
	}
}

// serverTimeTool builds get_server_time, the only tool without a page
// counterpart.
func (h *Handler) serverTimeTool() *tool {
	return &tool{
		name: "get_server_time",
		description: "Return the server clock, so relative windows (last 15 minutes) can be computed without " +
			"trusting the client clock. This is the only tool with no page counterpart.",
		schema: objectSchema(map[string]any{}),
		args:   nil,
		call: func(h *Handler, ctx context.Context, v url.Values) (any, *queryerror.Error) {
			now := h.cfg.Clock.Now()
			return map[string]any{
				"now":      now.Format(time.RFC3339),
				"now_ms":   now.UnixMilli(),
				"timezone": now.Format("-07:00"),
			}, nil
		},
	}
}

// ---- argument decoding --------------------------------------------------

// decodeArgs converts the JSON arguments of one call into url.Values, the exact
// input the page query string parser sees. Unknown argument names are rejected
// so a typo cannot silently widen a query.
func decodeArgs(specs []argSpec, args map[string]json.RawMessage) (url.Values, *queryerror.Error) {
	known := make(map[string]struct{}, len(specs))
	for _, s := range specs {
		known[s.name] = struct{}{}
	}
	for name := range args {
		if _, ok := known[name]; !ok {
			return nil, queryerror.InvalidParam(name, "unknown argument "+name+" for this tool",
				map[string]any{"param": name})
		}
	}
	v := url.Values{}
	for _, s := range specs {
		raw, ok := args[s.name]
		if !ok || len(raw) == 0 {
			continue
		}
		switch s.kind {
		case argString:
			var str string
			if err := json.Unmarshal(raw, &str); err != nil {
				return nil, argTypeError(s.name, "a string")
			}
			v.Set(s.name, str)
		case argScalar, argTime, argInt:
			text, ok := scalarText(raw)
			if !ok {
				return nil, argTypeError(s.name, "a string or an integer")
			}
			v.Set(s.name, text)
		case argStrings:
			var list []string
			if err := json.Unmarshal(raw, &list); err == nil {
				for _, item := range list {
					v.Add(s.name, item)
				}
				continue
			}
			var one string
			if err := json.Unmarshal(raw, &one); err != nil {
				return nil, argTypeError(s.name, "an array of strings")
			}
			v.Add(s.name, one)
		}
	}
	return v, nil
}

// scalarText renders a JSON string or integer as its url.Values text form.
func scalarText(raw json.RawMessage) (string, bool) {
	var str string
	if err := json.Unmarshal(raw, &str); err == nil {
		return str, true
	}
	var num json.Number
	if err := json.Unmarshal(raw, &num); err == nil && num != "" {
		return num.String(), true
	}
	return "", false
}

// argTypeError reports an argument of the wrong JSON type.
func argTypeError(param, want string) *queryerror.Error {
	return queryerror.InvalidParam(param, "argument "+param+" must be "+want,
		map[string]any{"param": param, "want": want})
}

// applyDefaultLimit injects the MCP default page size when the call omits
// limit. An explicit value is left untouched (the page parser validates it).
func applyDefaultLimit(v url.Values, def int) {
	if strings.TrimSpace(v.Get("limit")) == "" && def > 0 {
		v.Set("limit", formatInt(def))
	}
}

// ---- JSON Schema helpers ------------------------------------------------

// objectSchema builds a closed object schema.
func objectSchema(props map[string]any, required ...string) map[string]any {
	schema := map[string]any{
		"type":                 "object",
		"properties":           props,
		"additionalProperties": false,
	}
	if len(required) > 0 {
		schema["required"] = required
	}
	return schema
}

// stringProp is a string property.
func stringProp(desc string) map[string]any {
	return map[string]any{"type": "string", "description": desc}
}

// scalarProp is a string-or-integer property (ids are decimal strings on the
// wire, but agents often send integers).
func scalarProp(desc string) map[string]any {
	return map[string]any{"type": []string{"string", "integer"}, "description": desc}
}

// timeProp is RFC3339-or-epoch-milliseconds.
func timeProp(desc string) map[string]any {
	return map[string]any{"type": []string{"string", "integer"}, "description": desc}
}

// intProp is an integer with optional bounds.
func intProp(desc string, min, max int) map[string]any {
	prop := map[string]any{"type": "integer", "description": desc}
	if min > 0 {
		prop["minimum"] = min
	}
	if max > 0 {
		prop["maximum"] = max
	}
	return prop
}

// arrayProp is an array of strings.
func arrayProp(desc string, maxItems int) map[string]any {
	prop := map[string]any{
		"type":        "array",
		"description": desc,
		"items":       map[string]any{"type": "string"},
	}
	if maxItems > 0 {
		prop["maxItems"] = maxItems
	}
	return prop
}

// enumProp is a string with an enum.
func enumProp(desc string, values ...string) map[string]any {
	return map[string]any{"type": "string", "description": desc, "enum": values}
}

// expandAppFilter applies the optional app_id argument to an explicit service
// list with the same implementation as the page API. The resulting services go
// through the (scope-decorated) use case like any explicit `service`, so a
// scoped token is checked exactly as if it had named those services itself.
func (h *Handler) expandAppFilter(ctx context.Context, v url.Values, services []string, max int) ([]string, bool, *queryerror.Error) {
	appID, aerr := queryparams.ParseAppID(v)
	if aerr != nil {
		return nil, false, aerr
	}
	return queryparams.ResolveAppFilter(ctx, h.deps.Apps, appID, services, max)
}
