package infrastructure

import (
	"context"

	accessdomain "github.com/wyeye/goLogs/server/internal/access/domain"
	catalogdomain "github.com/wyeye/goLogs/server/internal/catalog/domain"
	"github.com/wyeye/goLogs/server/internal/storageusage/application"
)

// AppLister is the Access read side the Catalog adapter needs
// (*access/application.Service implements it).
type AppLister interface {
	ListApplications(ctx context.Context, opts accessdomain.ListOptions) ([]accessdomain.Application, error)
}

// ServiceLister is the Catalog read side (catalog ServiceRepository).
type ServiceLister interface {
	ListServices(ctx context.Context, appID *int64) ([]catalogdomain.Service, error)
}

// Catalog implements application.Catalog over the Access and Catalog contexts.
type Catalog struct {
	AppSource     AppLister
	ServiceSource ServiceLister
}

var _ application.Catalog = Catalog{}

// Apps implements application.Catalog.
func (c Catalog) Apps(ctx context.Context) ([]application.AppRef, error) {
	apps, err := c.AppSource.ListApplications(ctx, accessdomain.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]application.AppRef, 0, len(apps))
	for _, a := range apps {
		out = append(out, application.AppRef{ID: a.ID, Name: a.Name})
	}
	return out, nil
}

// Services implements application.Catalog.
func (c Catalog) Services(ctx context.Context) ([]application.ServiceRef, error) {
	svcs, err := c.ServiceSource.ListServices(ctx, nil)
	if err != nil {
		return nil, err
	}
	out := make([]application.ServiceRef, 0, len(svcs))
	for _, s := range svcs {
		out = append(out, application.ServiceRef{AppID: s.AppID, Name: s.Name})
	}
	return out, nil
}
