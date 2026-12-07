package httpapi

import (
	"net/http"
	"strings"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
)

// parseTraceListRequest parses GET /traces (docs/api.md §4.1).
func (h *Handler) parseTraceListRequest(r *http.Request) (queryapp.ListTracesRequest, *apiError) {
	var req queryapp.ListTracesRequest
	rng, aerr := parseRange(r)
	if aerr != nil {
		return req, aerr
	}
	services, aerr := parseServices(r, MaxTraceServices)
	if aerr != nil {
		return req, aerr
	}
	// involved_service accepts comma-separated and/or repeated values
	// (docs/api.md §4.1); unlike `service` it does not reject commas because the
	// UI sends one joined value.
	involved, aerr := parseMultiServices(r, "involved_service", MaxTraceServices)
	if aerr != nil {
		return req, aerr
	}
	q := r.URL.Query()
	status := strings.ToUpper(strings.TrimSpace(q.Get("status")))
	switch status {
	case "", "ERROR", "OK", "UNSET":
	default:
		return req, invalidParam("status", "status must be ERROR, OK or UNSET",
			map[string]any{"value": q.Get("status")})
	}
	sortOrder := strings.ToLower(strings.TrimSpace(q.Get("sort")))
	switch sortOrder {
	case "", "start_desc", "duration_desc":
	default:
		return req, invalidParam("sort", "sort must be start_desc or duration_desc",
			map[string]any{"value": q.Get("sort")})
	}
	minDuration, _, aerr := parseOptionalInt(r, "min_duration_ms", 0, MaxTraceMinDurationMS)
	if aerr != nil {
		return req, aerr
	}
	limit, aerr := h.parseLimit(r)
	if aerr != nil {
		return req, aerr
	}
	return queryapp.ListTracesRequest{
		Range:            rng,
		Services:         services,
		InvolvedServices: involved,
		Name:             strings.TrimSpace(q.Get("name")),
		Status:           status,
		MinDurationMS:    int64(minDuration),
		Sort:             sortOrder,
		Limit:            limit,
		Cursor:           strings.TrimSpace(q.Get("cursor")),
	}, nil
}

// listTraces implements GET /traces (docs/api.md §4.1).
func (h *Handler) listTraces(w http.ResponseWriter, r *http.Request) {
	req, aerr := h.parseTraceListRequest(r)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	ctx, cancel := h.requestContext(r)
	defer cancel()
	resp, err := h.deps.Traces.List(ctx, req)
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	h.writeJSON(w, http.StatusOK, resp)
}

// getTrace implements GET /traces/{trace_id} (docs/api.md §4.2).
func (h *Handler) getTrace(w http.ResponseWriter, r *http.Request) {
	traceID, aerr := parseTraceID(r.PathValue("trace_id"))
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	rng, aerr := parseRange(r)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	ctx, cancel := h.requestContext(r)
	defer cancel()
	resp, err := h.deps.Traces.Detail(ctx, traceID, rng)
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	h.writeJSON(w, http.StatusOK, resp)
}
