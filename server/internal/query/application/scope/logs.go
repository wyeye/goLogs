package scope

import (
	"context"
	"log/slog"

	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	queryapp "github.com/wyeye/goLogs/server/internal/query/application"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// LogsAPI is the log query surface the Logs decorator wraps. It is the same
// method set as httpapi.LogsAPI, declared here because the application layer
// cannot import the interfaces layer.
type LogsAPI interface {
	// Search implements GET /logs.
	Search(ctx context.Context, req queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error)
	// GetByID implements GET /logs/{id}.
	GetByID(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (queryapp.LogRecordDTO, error)
	// Context implements GET /logs/{id}/context.
	Context(ctx context.Context, req queryapp.LogContextRequest) (queryapp.LogContextResponse, error)
}

// Logs decorates a LogsAPI with the MCP token's service scope.
type Logs struct {
	base     LogsAPI
	resolver ServiceScope
	logger   *slog.Logger
}

// NewLogs returns the scoped log API over base.
func NewLogs(base LogsAPI, resolver ServiceScope, logger *slog.Logger) *Logs {
	return &Logs{base: base, resolver: resolver, logger: loggerOrDiscard(logger)}
}

// Search implements GET /logs with the token scope (docs/mcp.md §4):
//
//   - an explicit service list is validated element by element;
//   - without a service list the allowed set is injected as the filter;
//   - a scope larger than MaxQueryServices requires an explicit service.
func (d *Logs) Search(ctx context.Context, req queryapp.SearchLogsRequest) (queryapp.SearchLogsResponse, error) {
	allowed, all, err := scopeOf(ctx, d.resolver)
	if err != nil {
		return queryapp.SearchLogsResponse{}, err
	}
	if !all {
		if len(req.Services) == 0 {
			names := sortedNames(allowed)
			if len(names) == 0 {
				return queryapp.SearchLogsResponse{}, &ForbiddenServiceError{}
			}
			if len(names) > loggingdomain.MaxQueryServices {
				return queryapp.SearchLogsResponse{}, &ServiceRequiredError{Services: names}
			}
			req.Services = names
		} else if bad := firstOutOfScope(req.Services, allowed); bad != "" {
			return queryapp.SearchLogsResponse{}, &ForbiddenServiceError{Requested: bad, Services: available(allowed)}
		}
	}
	return d.base.Search(ctx, req)
}

// GetByID implements GET /logs/{id}. A record of an out-of-scope service is
// answered as 404 NOT_FOUND so its existence does not leak.
func (d *Logs) GetByID(ctx context.Context, id kernel.RecordID, service string, tsUS int64) (queryapp.LogRecordDTO, error) {
	allowed, all, err := scopeOf(ctx, d.resolver)
	if err != nil {
		return queryapp.LogRecordDTO{}, err
	}
	rec, err := d.base.GetByID(ctx, id, service, tsUS)
	if err != nil {
		return rec, err
	}
	if !all && !inSet(allowed, rec.Service) {
		return queryapp.LogRecordDTO{}, errNotFound("log record", id.String())
	}
	return rec, nil
}

// Context implements GET /logs/{id}/context. The anchor record must be in
// scope; for scope=trace the neighbour records of other services are dropped so
// a scoped token never reads outside its set.
func (d *Logs) Context(ctx context.Context, req queryapp.LogContextRequest) (queryapp.LogContextResponse, error) {
	allowed, all, err := scopeOf(ctx, d.resolver)
	if err != nil {
		return queryapp.LogContextResponse{}, err
	}
	resp, err := d.base.Context(ctx, req)
	if err != nil {
		return resp, err
	}
	if all {
		return resp, nil
	}
	anchorFound := false
	for _, item := range resp.Items {
		if item.ID != resp.AnchorID {
			continue
		}
		anchorFound = true
		if !inSet(allowed, item.Service) {
			return queryapp.LogContextResponse{}, errNotFound("log record", resp.AnchorID)
		}
		break
	}
	if !anchorFound {
		// Defensive: the anchor is always part of the response; without it the
		// service of the anchor cannot be verified, so fail closed.
		return queryapp.LogContextResponse{}, errNotFound("log record", resp.AnchorID)
	}
	kept := resp.Items[:0]
	removed := 0
	for _, item := range resp.Items {
		if inSet(allowed, item.Service) {
			kept = append(kept, item)
			continue
		}
		removed++
	}
	if removed > 0 {
		resp.Items = kept
		d.logger.DebugContext(ctx, "query: mcp scope dropped out-of-scope context records", "dropped", removed)
	}
	return resp, nil
}
