package httpapi

import (
	"net/http"
	"net/url"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryparams"
)

// parseTraceListRequest parses GET /traces (docs/api.md §4.1) with the shared
// queryparams parser.
func (h *Handler) parseTraceListRequest(v url.Values) (queryapp.ListTracesRequest, *apiError) {
	return queryparams.ParseTraceListRequest(v, h.maxLimit())
}

// listTraces implements GET /traces (docs/api.md §4.1).
func (h *Handler) listTraces(w http.ResponseWriter, r *http.Request) {
	req, aerr := h.parseTraceListRequest(r.URL.Query())
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	ctx, cancel := h.requestContext(r)
	defer cancel()
	appID, aerr := queryparams.ParseAppID(r.URL.Query())
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	services, empty, aerr := h.resolveAppServices(ctx, appID, req.Services, MaxTraceServices)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	if empty {
		h.writeJSON(w, http.StatusOK, queryapp.EmptyTracesResponse(req.Range))
		return
	}
	req.Services = services
	resp, err := h.deps.Traces.List(ctx, req)
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	h.writeJSON(w, http.StatusOK, resp)
}

// getTrace implements GET /traces/{trace_id} (docs/api.md §4.2).
func (h *Handler) getTrace(w http.ResponseWriter, r *http.Request) {
	traceID, aerr := queryparams.ParseTraceID(r.PathValue("trace_id"))
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	rng, aerr := queryparams.ParseRange(r.URL.Query())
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
