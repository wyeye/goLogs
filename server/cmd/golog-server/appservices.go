package main

import (
	"context"
	"sort"

	catalogdomain "github.com/wyeye/goLogs/server/internal/catalog/domain"
)

// serviceLister is the Catalog read side appServices needs.
type serviceLister interface {
	ListServices(ctx context.Context, appID *int64) ([]catalogdomain.Service, error)
}

// appServices implements queryhttp.AppServicesAPI over the Catalog service
// table: the app_id filter of the query API expands to the service names
// registered under that application.
type appServices struct{ repo serviceLister }

// ServiceNames returns the sorted, de-duplicated service names of appID.
func (a appServices) ServiceNames(ctx context.Context, appID int64) ([]string, error) {
	services, err := a.repo.ListServices(ctx, &appID)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(services))
	names := make([]string, 0, len(services))
	for _, s := range services {
		if _, ok := seen[s.Name]; ok {
			continue
		}
		seen[s.Name] = struct{}{}
		names = append(names, s.Name)
	}
	sort.Strings(names)
	return names, nil
}
