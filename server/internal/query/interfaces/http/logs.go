package httpapi

import (
	"net/http"
	"net/url"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryparams"
)

// parseLogsRequest parses and validates the query string of GET /logs
// (docs/api.md §3.1) with the shared queryparams parser.
func (h *Handler) parseLogsRequest(v url.Values) (queryapp.SearchLogsRequest, *apiError) {
	return queryparams.ParseLogsRequest(v, h.maxLimit())
}

// searchLogs implements GET /logs (docs/api.md §3.1).
func (h *Handler) searchLogs(w http.ResponseWriter, r *http.Request) {
	req, aerr := h.parseLogsRequest(r.URL.Query())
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
	services, empty, aerr := h.resolveAppServices(ctx, appID, req.Services, MaxServeServices)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	if empty {
		h.writeJSON(w, http.StatusOK, queryapp.EmptyLogsResponse(req.Range))
		return
	}
	req.Services = services
	resp, err := h.deps.Logs.Search(ctx, req)
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	h.writeJSON(w, http.StatusOK, resp)
}

// parsePointHints parses the `service` / `ts_us` hint pair of GET /logs/{id}
// and GET /logs/{id}/context (docs/api.md §3.3, §3.4) with the shared parser.
func parsePointHints(r *http.Request) (string, int64, *apiError) {
	return queryparams.ParsePointHints(r.URL.Query())
}

// getLog implements GET /logs/{id} (docs/api.md §3.3).
func (h *Handler) getLog(w http.ResponseWriter, r *http.Request) {
	id, aerr := queryparams.ParseRecordID(r.PathValue("id"))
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
	id, aerr := queryparams.ParseRecordID(r.PathValue("id"))
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	service, tsUS, aerr := parsePointHints(r)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	before, after, scope, aerr := queryparams.ParseContextParams(r.URL.Query())
	if aerr != nil {
		h.writeError(w, r, aerr)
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
