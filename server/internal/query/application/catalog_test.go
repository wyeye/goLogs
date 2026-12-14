package application

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	catalogdomain "github.com/wyeye/goLogs/server/internal/catalog/domain"
	querydomain "github.com/wyeye/goLogs/server/internal/query/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func newCatalogFixture(t *testing.T) (*CatalogFacade, *fakeCatalogQueries, *kernel.FakeClock) {
	t.Helper()
	clock := kernel.NewFakeClock(appNow)
	queries := &fakeCatalogQueries{
		services: []catalogdomain.ServiceSummary{{
			Name:                "order-svc",
			AppID:               1,
			Records:             1234,
			Bytes:               5678,
			WarnCount:           7,
			ErrorCount:          3,
			InstanceCount:       2,
			ActiveInstanceCount: 2,
			LastSeenUS:          appNow.UnixMicro() - 60e6,
			Langs:               []string{"java", "go"},
		}},
		instances: []catalogdomain.InstanceSummary{{
			Name:       "pod-1",
			Host:       "node-1",
			Version:    "1.4.2",
			Lang:       "java",
			SDK:        "golog-java/0.1.0",
			LastSeenUS: appNow.UnixMicro() - 30e6,
			LogCount:   900,
		}},
		points: []catalogdomain.StatsPoint{{
			HourUS:     appNow.UnixMicro() - 3600e6,
			Records:    100,
			Bytes:      2048,
			WarnCount:  5,
			ErrorCount: 1,
		}},
	}
	cfg := DefaultConfig()
	cfg.CatalogQueries = queries
	cfg.Clock = clock
	facade, err := NewCatalogFacade(cfg)
	require.NoError(t, err)
	return facade, queries, clock
}

func TestCatalogListServices(t *testing.T) {
	facade, queries, clock := newCatalogFixture(t)
	_ = clock
	w := win(usNow()-3600e6, usNow())
	resp, err := facade.ListServices(context.Background(), w, nil)
	require.NoError(t, err)
	require.Equal(t, w, queries.lastWindow)
	require.Len(t, resp.Items, 1)
	item := resp.Items[0]
	require.Equal(t, "order-svc", item.Name)
	require.Equal(t, int64(1234), item.LogCount)
	require.Equal(t, int64(3), item.ErrorCount)
	require.Equal(t, int64(7), item.WarnCount)
	require.Equal(t, 2, item.InstanceCount)
	require.Equal(t, 2, item.ActiveInstanceCount)
	require.Equal(t, []string{"java", "go"}, item.Langs)
	require.Equal(t, usNow()-60e6, item.LastSeenUS)
	require.Equal(t, QueryWindow{FromUS: w.FromUS(), ToUS: w.ToUS()}, resp.Window)
	require.Equal(t, []WarningCode{}, resp.Warnings)

	// Empty usage must still serialize langs as [] (not null).
	queries.services = []catalogdomain.ServiceSummary{{Name: "quiet", Langs: nil}}
	resp, err = facade.ListServices(context.Background(), w, nil)
	require.NoError(t, err)
	require.Equal(t, []string{}, resp.Items[0].Langs)

	// Errors and window rules.
	queries.services = nil
	queries.err = errors.New("mysql down")
	_, err = facade.ListServices(context.Background(), w, nil)
	require.ErrorIs(t, err, ErrUnavailable)

	facade2, _, _ := newCatalogFixture(t)
	_, err = facade2.ListServices(context.Background(), kernel.TimeRange{}, nil)
	require.ErrorIs(t, err, kernel.ErrTimeRangeRequired)

	to := usNow()
	_, err = facade2.ListServices(context.Background(), win(to-31*24*3600e6-1, to), nil)
	var we *querydomain.WindowError
	require.ErrorAs(t, err, &we)
	require.Equal(t, querydomain.CodeTimeRangeTooLarge, we.Code)
	require.Equal(t, 31*24*time.Hour, we.MaxWindow)

	// Exactly 31d is fine.
	_, err = facade2.ListServices(context.Background(), win(to-31*24*3600e6, to), nil)
	require.NoError(t, err)

	// Retention clamp.
	floor := usNow() - 180*querydomain.DayUS
	resp, err = facade2.ListServices(context.Background(), win(floor-3600e6, floor+3600e6), nil)
	require.NoError(t, err)
	require.True(t, resp.Window.Clamped)
	require.Equal(t, floor, resp.Window.FromUS)
	require.True(t, hasWarning(resp.Warnings, WarningWindowClamped))
}

func TestCatalogListInstances(t *testing.T) {
	facade, queries, _ := newCatalogFixture(t)
	resp, err := facade.ListInstances(context.Background(), "order-svc")
	require.NoError(t, err)
	require.Equal(t, "order-svc", resp.Service)
	require.Len(t, resp.Items, 1)
	require.Equal(t, InstanceSummaryDTO{
		Name:       "pod-1",
		Host:       "node-1",
		Version:    "1.4.2",
		Lang:       "java",
		SDK:        "golog-java/0.1.0",
		LastSeenUS: usNow() - 30e6,
		LogCount:   900,
	}, resp.Items[0])

	queries.notFound = true
	_, err = facade.ListInstances(context.Background(), "ghost")
	require.ErrorIs(t, err, ErrNotFound)
	require.ErrorIs(t, err, catalogdomain.ErrNotFound)

	queries.notFound = false
	_, err = facade.ListInstances(context.Background(), "  ")
	require.ErrorIs(t, err, ErrInvalidRequest)
}

func TestCatalogStatsOverview(t *testing.T) {
	facade, queries, _ := newCatalogFixture(t)
	w := win(usNow()-6*3600e6, usNow())
	resp, err := facade.StatsOverview(context.Background(), w, "", "")
	require.NoError(t, err)
	require.Equal(t, "1h", resp.Step)
	require.Nil(t, resp.Service)
	require.Equal(t, time.Hour, queries.lastStep)
	require.Equal(t, "", queries.lastSvc)
	require.Len(t, resp.Series, 1)
	require.Equal(t, StatsPointDTO{TsUS: usNow() - 3600e6, LogCount: 100, Bytes: 2048, WarnCount: 5, ErrorCount: 1}, resp.Series[0])
	require.Equal(t, []WarningCode{}, resp.Warnings)

	resp, err = facade.StatsOverview(context.Background(), w, "order-svc", "1h")
	require.NoError(t, err)
	require.NotNil(t, resp.Service)
	require.Equal(t, "order-svc", *resp.Service)
	require.Equal(t, "order-svc", queries.lastSvc)

	_, err = facade.StatsOverview(context.Background(), w, "", "5m")
	require.ErrorIs(t, err, ErrInvalidRequest)

	queries.err = catalogdomain.ErrUnsupportedStep
	_, err = facade.StatsOverview(context.Background(), w, "", "1h")
	require.ErrorIs(t, err, ErrInvalidRequest)

	queries.err = errors.New("goldendb down")
	_, err = facade.StatsOverview(context.Background(), w, "", "1h")
	require.ErrorIs(t, err, ErrUnavailable)
}

func TestNewCatalogFacadeRequiresQueries(t *testing.T) {
	_, err := NewCatalogFacade(DefaultConfig())
	require.Error(t, err)
}
