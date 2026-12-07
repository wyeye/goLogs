package httpapi

import (
	"net/http"
	"strings"

	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
)

// listServices implements GET /services?from=&to= (docs/api.md §5).
func (h *Handler) listServices(w http.ResponseWriter, r *http.Request) {
	rng, aerr := parseRange(r)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	ctx, cancel := h.requestContext(r)
	defer cancel()
	resp, err := h.deps.Catalog.ListServices(ctx, rng, nil)
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	h.writeJSON(w, http.StatusOK, resp)
}

// listInstances implements GET /services/{name}/instances (docs/api.md §5). It
// is a metadata endpoint and takes no time window.
func (h *Handler) listInstances(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.PathValue("name"))
	if name == "" {
		h.writeError(w, r, invalidParam("name", "service name is required", nil))
		return
	}
	ctx, cancel := h.requestContext(r)
	defer cancel()
	resp, err := h.deps.Catalog.ListInstances(ctx, name)
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	h.writeJSON(w, http.StatusOK, resp)
}

// statsOverview implements GET /stats/overview?from=&to=&service=&step=1h
// (docs/api.md §5).
func (h *Handler) statsOverview(w http.ResponseWriter, r *http.Request) {
	rng, aerr := parseRange(r)
	if aerr != nil {
		h.writeError(w, r, aerr)
		return
	}
	service := strings.TrimSpace(r.URL.Query().Get("service"))
	if strings.Contains(service, ",") {
		h.writeError(w, r, invalidParam("service", "service must be a single service name here", nil))
		return
	}
	step := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("step")))
	switch step {
	case "", queryapp.StatsStep:
		step = queryapp.StatsStep
	default:
		h.writeError(w, r, invalidParam("step", "only step=1h is supported",
			map[string]any{"value": step}))
		return
	}
	ctx, cancel := h.requestContext(r)
	defer cancel()
	resp, err := h.deps.Catalog.StatsOverview(ctx, rng, service, step)
	if err != nil {
		h.writeError(w, r, h.mapError(err))
		return
	}
	h.writeJSON(w, http.StatusOK, resp)
}
