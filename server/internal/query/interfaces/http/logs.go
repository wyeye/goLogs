package httpapi

import (
	"net/http"
	"strconv"
	"strings"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
)

// parseLogsRequest parses and validates the query string of GET /logs
// (docs/api.md §3.1). Everything it cannot validate itself is left to the
// application layer (window policy, cursor signature, keyword grammar).
func (h *Handler) parseLogsRequest(r *http.Request) (queryapp.SearchLogsRequest, *apiError) {
	var req queryapp.SearchLogsRequest
	rng, aerr := parseRange(r)
	if aerr != nil {
		return req, aerr
	}
	services, aerr := parseServices(r, MaxServeServices)
	if aerr != nil {
		return req, aerr
	}
	levelMin, aerr := parseLevel("level_min", r.URL.Query().Get("level_min"), 0)
	if aerr != nil {
		return req, aerr
	}
	traceID, spanID, aerr := parseTraceFilter(r)
	if aerr != nil {
		return req, aerr
	}
	order, aerr := parseOrder(r)
	if aerr != nil {
		return req, aerr
	}
	limit, aerr := h.parseLimit(r)
	if aerr != nil {
		return req, aerr
	}
	req = queryapp.SearchLogsRequest{
		Range:    rng,
		Services: services,
		Instance: strings.TrimSpace(r.URL.Query().Get("instance")),
		LevelMin: levelMin,
		Q:        strings.TrimSpace(r.URL.Query().Get("q")),
		TraceID:  string(traceID),
		SpanID:   string(spanID),
		Order:    order,
		Limit:    limit,
		Cursor:   strings.TrimSpace(r.URL.Query().Get("cursor")),
	}
	return req, nil
}

// searchLogs implements GET /logs (docs/api.md §3.1).
func (h *Handler) searchLogs(w http.ResponseWriter, r *http.Request) {
	req, aerr := h.parseLogsRequest(r)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	ctx, cancel := h.requestContext(r)
	defer cancel()
	resp, err := h.deps.Logs.Search(ctx, req)
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	h.writeJSON(w, http.StatusOK, resp)
}

// parsePointHints parses the `service` / `ts_us` hint pair of GET /logs/{id}
// and GET /logs/{id}/context (docs/api.md §3.3, §3.4). They are optional at the
// transport level: the application decides whether a cold record needs them.
func parsePointHints(r *http.Request) (string, int64, *apiError) {
	q := r.URL.Query()
	service := strings.TrimSpace(q.Get("service"))
	if strings.Contains(service, ",") {
		return "", 0, invalidParam("service", "service is a single exact match here; repeat it only on list endpoints", nil)
	}
	raw := strings.TrimSpace(q.Get("ts_us"))
	if raw == "" {
		return service, 0, nil
	}
	if !integerPattern.MatchString(raw) {
		return "", 0, invalidParam("ts_us", "ts_us must be an integer epoch in microseconds",
			map[string]any{"value": raw})
	}
	tsUS, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || tsUS < minEpochUS || tsUS > maxEpochUS {
		// Reuse the from/to epoch bounds: a tiny value is ambiguous and a value
		// near MaxInt64 overflows the cold lookup arithmetic (N-13).
		return "", 0, invalidParam("ts_us", "ts_us must be an epoch in microseconds between 100000000000000 and 8640000000000000000",
			map[string]any{"value": raw, "min": minEpochUS, "max": maxEpochUS})
	}
	return service, tsUS, nil
}

// getLog implements GET /logs/{id} (docs/api.md §3.3).
func (h *Handler) getLog(w http.ResponseWriter, r *http.Request) {
	id, aerr := parseRecordID(r.PathValue("id"))
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	service, tsUS, aerr := parsePointHints(r)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	ctx, cancel := h.requestContext(r)
	defer cancel()
	rec, err := h.deps.Logs.GetByID(ctx, id, service, tsUS)
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	h.writeJSON(w, http.StatusOK, rec)
}

// getLogContext implements GET /logs/{id}/context (docs/api.md §3.4).
func (h *Handler) getLogContext(w http.ResponseWriter, r *http.Request) {
	id, aerr := parseRecordID(r.PathValue("id"))
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	service, tsUS, aerr := parsePointHints(r)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	before, _, aerr := parseOptionalInt(r, "before", 1, MaxContextCount)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	after, _, aerr := parseOptionalInt(r, "after", 1, MaxContextCount)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	scope := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("scope")))
	switch scope {
	case "", queryapp.ScopeInstance, queryapp.ScopeService, queryapp.ScopeTrace:
	default:
		h.writeError(w, r, invalidParam("scope", "scope must be instance, service or trace",
			map[string]any{"value": scope}))
		return
	}
	ctx, cancel := h.requestContext(r)
	defer cancel()
	resp, err := h.deps.Logs.Context(ctx, queryapp.LogContextRequest{
		ID:      id,
		Service: service,
		TsUS:    tsUS,
		Before:  before,
		After:   after,
		Scope:   scope,
	})
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	h.writeJSON(w, http.StatusOK, resp)
}
