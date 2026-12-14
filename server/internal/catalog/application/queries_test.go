package application

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	catalog "github.com/wyeye/goLogs/server/internal/catalog/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

var (
	t0      = time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	hour10  = catalog.HourStartUS(t0.UnixMicro(), time.UTC)
	hour11  = hour10 + catalog.HourUS
	hour123 = t0.Add(3*time.Hour + 30*time.Minute)
)

func newTestQueries(t *testing.T) (*Queries, *fakeServices, *fakeUsage) {
	t.Helper()
	svc := newFakeServices()
	usage := newFakeUsage()
	q, err := NewQueries(svc, usage, time.UTC)
	require.NoError(t, err)
	return q, svc, usage
}

func seedCatalog(t *testing.T) (*Queries, *fakeServices, *fakeUsage) {
	t.Helper()
	q, svc, usage := newTestQueries(t)
	svc.addService(1, 7, "order-svc", t0.Add(time.Second).UnixMicro())
	svc.addService(2, 7, "pay-svc", t0.Add(2*time.Second).UnixMicro())
	svc.addService(3, 8, "order-svc", t0.Add(3*time.Second).UnixMicro())
	svc.addInstance(1, "pod-1", "go", "1.0.0", t0.Add(time.Second).UnixMicro())
	svc.addInstance(1, "pod-2", "java", "2.0.0", t0.Add(2*time.Second).UnixMicro())
	// A previous (e.g. Kubernetes) pod from long before the window: known but
	// not active.
	svc.addInstance(1, "pod-old", "go", "0.9.0", t0.Add(-10*time.Hour).UnixMicro())
	svc.addInstance(2, "pod-9", "python", "3.0.0", t0.Add(3*time.Second).UnixMicro())
	// Same instance name in another application (id 3) with a newer sighting.
	svc.addInstance(3, "pod-1", "go", "1.2.0", t0.Add(9*time.Second).UnixMicro())

	usage.addRow(catalog.UsageRow{ServiceID: 1, HourUS: hour10, NodeID: "n1", AppID: 7, Records: 100, Bytes: 1000, WarnCount: 1, ErrorCount: 2, DroppedRecords: 4})
	usage.addRow(catalog.UsageRow{ServiceID: 1, HourUS: hour10, NodeID: "n2", AppID: 7, Records: 50, Bytes: 500, WarnCount: 2, ErrorCount: 1})
	usage.addRow(catalog.UsageRow{ServiceID: 2, HourUS: hour11, NodeID: "n1", AppID: 7, Records: 10, Bytes: 100})
	return q, svc, usage
}

func TestListServices(t *testing.T) {
	q, _, usage := seedCatalog(t)
	rng := kernel.MustTimeRange(hour10, hour11+catalog.HourUS)
	app := int64(7)
	items, err := q.ListServices(context.Background(), rng, &app)
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Equal(t, &app, usage.lastApp)

	// Ordered by records descending: order-svc (150) before pay-svc (10).
	order := items[0]
	require.Equal(t, "order-svc", order.Name)
	require.Equal(t, int64(7), order.AppID)
	require.Equal(t, int64(150), order.Records)
	require.Equal(t, int64(1500), order.Bytes)
	require.Equal(t, int64(3), order.WarnCount)
	require.Equal(t, int64(3), order.ErrorCount)
	require.Equal(t, 3, order.InstanceCount, "historical identities are still counted")
	require.Equal(t, 2, order.ActiveInstanceCount, "only instances seen in the window are active")
	require.Equal(t, []string{"go", "java"}, order.Langs)
	require.Equal(t, "pay-svc", items[1].Name)
	require.Equal(t, int64(10), items[1].Records)
	require.Equal(t, 1, items[1].InstanceCount)
	require.Equal(t, 1, items[1].ActiveInstanceCount)
	require.Equal(t, []string{"python"}, items[1].Langs)

	// No app filter: the same service name in app 8 shows up as a second row.
	all, err := q.ListServices(context.Background(), rng, nil)
	require.NoError(t, err)
	require.Len(t, all, 3)
	names := []string{all[0].Name, all[1].Name, all[2].Name}
	require.Equal(t, []string{"order-svc", "pay-svc", "order-svc"}, names)

	// Zero time range is rejected.
	_, err = q.ListServices(context.Background(), kernel.TimeRange{}, nil)
	require.ErrorIs(t, err, kernel.ErrTimeRangeRequired)
}

func TestListServicesEmpty(t *testing.T) {
	q, _, _ := newTestQueries(t)
	items, err := q.ListServices(context.Background(), kernel.MustTimeRange(hour10, hour11), nil)
	require.NoError(t, err)
	require.NotNil(t, items)
	require.Empty(t, items)
}

func TestListInstances(t *testing.T) {
	q, _, _ := seedCatalog(t)
	items, err := q.ListInstances(context.Background(), "order-svc")
	require.NoError(t, err)
	require.Len(t, items, 3, "instances are merged across applications by name")
	require.Equal(t, "pod-1", items[0].Name)
	require.Equal(t, int64(t0.Add(9*time.Second).UnixMicro()), items[0].LastSeenUS)
	require.Equal(t, "1.2.0", items[0].Version)
	require.Equal(t, "pod-2", items[1].Name)
	require.Equal(t, "java", items[1].Lang)
	require.Equal(t, "pod-old", items[2].Name, "historical instances stay listed by last_seen")
	require.Zero(t, items[0].LogCount, "usage_hourly has no instance dimension")

	_, err = q.ListInstances(context.Background(), "ghost-svc")
	require.ErrorIs(t, err, catalog.ErrNotFound)
	_, err = q.ListInstances(context.Background(), " ")
	require.ErrorIs(t, err, catalog.ErrNotFound)
}

func TestStatsOverview(t *testing.T) {
	q, _, _ := seedCatalog(t)
	rng := kernel.MustTimeRange(hour10, hour123.UnixMicro())
	points, err := q.StatsOverview(context.Background(), rng, "order-svc", time.Hour)
	require.NoError(t, err)
	require.Len(t, points, 4, "one point per hour the window touches (partial hours included)")
	require.Equal(t, hour10, points[0].HourUS)
	require.Equal(t, int64(150), points[0].Records)
	require.Equal(t, int64(1500), points[0].Bytes)
	require.Equal(t, int64(3), points[0].WarnCount)
	require.Equal(t, int64(3), points[0].ErrorCount)
	require.Equal(t, int64(4), points[0].Dropped)
	require.Equal(t, hour11, points[1].HourUS)
	require.Zero(t, points[1].Records)
	require.Equal(t, hour11+catalog.HourUS, points[2].HourUS)
	require.Equal(t, hour11+2*catalog.HourUS, points[3].HourUS)
	require.Zero(t, points[3].Records)

	// All services.
	all, err := q.StatsOverview(context.Background(), rng, "", time.Hour)
	require.NoError(t, err)
	require.Len(t, all, 4)
	require.Equal(t, int64(150), all[0].Records)
	require.Equal(t, int64(10), all[1].Records)
	require.Zero(t, all[2].Records)

	// Unknown service: a zero series of the same length.
	none, err := q.StatsOverview(context.Background(), rng, "ghost-svc", time.Hour)
	require.NoError(t, err)
	require.Len(t, none, 4)
	for _, p := range none {
		require.Zero(t, p.Records)
	}

	_, err = q.StatsOverview(context.Background(), rng, "", 5*time.Minute)
	require.ErrorIs(t, err, catalog.ErrUnsupportedStep)
	_, err = q.StatsOverview(context.Background(), kernel.TimeRange{}, "", time.Hour)
	require.ErrorIs(t, err, kernel.ErrTimeRangeRequired)
}

func TestNewQueriesValidation(t *testing.T) {
	if _, err := NewQueries(nil, newFakeUsage(), nil); err == nil {
		t.Fatal("nil service repository must be rejected")
	}
	if _, err := NewQueries(newFakeServices(), nil, nil); err == nil {
		t.Fatal("nil usage repository must be rejected")
	}
}
