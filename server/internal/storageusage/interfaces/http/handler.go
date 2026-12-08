// Package http serves the storage usage endpoint of the console:
//
//	GET /api/v1/storage/usage[?refresh=true]
//
// The body is application.Report (web/src/api/types.ts StorageUsageResponse),
// errors use the docs/api.md §1.1 envelope. Console authentication is applied by
// the composition root, like every other /api/v1 endpoint.
package http

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/wyeye/goLogs/server/internal/platform/httpx"
	"github.com/wyeye/goLogs/server/internal/storageusage/application"
)

// Path is the endpoint served by this package.
const Path = "/api/v1/storage/usage"

// Reporter produces the report. *application.Service implements it.
type Reporter interface {
	Report(ctx context.Context, refresh bool) (application.Report, error)
}

// Handler serves the storage usage endpoint.
type Handler struct {
	rep Reporter
	log *slog.Logger
}

// New returns a Handler. A nil logger discards.
func New(rep Reporter, log *slog.Logger) (*Handler, error) {
	if rep == nil {
		return nil, errors.New("storageusage/http: nil Reporter")
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Handler{rep: rep, log: log}, nil
}

// Routes registers the endpoint on mux.
func (h *Handler) Routes(mux *http.ServeMux) {
	if mux == nil || h == nil {
		return
	}
	mux.HandleFunc("GET "+Path, h.usage)
}

func (h *Handler) usage(w http.ResponseWriter, r *http.Request) {
	refresh := false
	if raw := r.URL.Query().Get("refresh"); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			httpx.WriteJSON(w, http.StatusBadRequest, httpx.ErrorEnvelope{Error: httpx.ErrorBody{
				Code: httpx.CodeInvalidParam, Message: "refresh must be a boolean",
				Details: map[string]any{"param": "refresh"},
			}})
			return
		}
		refresh = v
	}
	rep, err := h.rep.Report(r.Context(), refresh)
	if err != nil {
		code, status, msg := httpx.CodeInternal, http.StatusInternalServerError, "storage usage failed"
		if errors.Is(err, context.DeadlineExceeded) {
			code, status, msg = httpx.CodeQueryTimeout, http.StatusGatewayTimeout, "storage usage timed out"
		} else if errors.Is(err, context.Canceled) {
			return // the client went away
		}
		h.log.Error("storage usage", "err", err)
		httpx.WriteJSON(w, status, httpx.ErrorEnvelope{Error: httpx.ErrorBody{Code: code, Message: msg}})
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusOK, rep)
}
