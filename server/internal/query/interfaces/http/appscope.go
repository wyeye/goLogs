package httpapi

import (
	"context"

	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryparams"
)

// AppServicesAPI resolves the services reported by one application. It is
// optional: without it a request carrying app_id answers 503
// BACKEND_UNAVAILABLE.
type AppServicesAPI = queryparams.AppServices

// resolveAppServices applies the `app_id` filter to an explicit service list
// through the implementation shared with the MCP tools.
func (h *Handler) resolveAppServices(ctx context.Context, appID int64, services []string, max int) ([]string, bool, *apiError) {
	return queryparams.ResolveAppFilter(ctx, h.deps.Apps, appID, services, max)
}
