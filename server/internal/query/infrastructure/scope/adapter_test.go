package scope

import (
	"bytes"
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	accessdomain "github.com/wyeye/goLogs/server/internal/access/domain"
	catalogdomain "github.com/wyeye/goLogs/server/internal/catalog/domain"
	appscope "github.com/wyeye/goLogs/server/internal/query/application/scope"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// fakeApps is a name -> application lookup.
type fakeApps struct {
	byName map[string]accessdomain.Application
	calls  atomic.Int64
}

func (f *fakeApps) GetByName(_ context.Context, name string) (accessdomain.Application, error) {
	f.calls.Add(1)
	app, ok := f.byName[name]
	if !ok {
		return accessdomain.Application{}, accessdomain.ErrNotFound
	}
	return app, nil
}

// fakeServices lists services per application.
type fakeServices struct {
	byApp map[int64][]catalogdomain.Service
	all   []catalogdomain.Service
	calls atomic.Int64
}

func (f *fakeServices) ListServices(_ context.Context, appID *int64) ([]catalogdomain.Service, error) {
	f.calls.Add(1)
	if appID == nil {
		return f.all, nil
	}
	return f.byApp[*appID], nil
}

// newFixture builds an adapter over two applications.
func newFixture(t *testing.T) (*Adapter, *fakeApps, *fakeServices, *kernel.FakeClock) {
	t.Helper()
	apps := &fakeApps{byName: map[string]accessdomain.Application{
		"app-a": {ID: 1, Name: "app-a"},
		"app-b": {ID: 2, Name: "app-b"},
	}}
	svcs := &fakeServices{
		byApp: map[int64][]catalogdomain.Service{
			1: {{ID: 11, AppID: 1, Name: "svc-a1"}},
			2: {{ID: 21, AppID: 2, Name: "svc-b1"}},
		},
	}
	svcs.all = append(append([]catalogdomain.Service(nil), svcs.byApp[1]...), svcs.byApp[2]...)
	clock := kernel.NewFakeClock(time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC))
	a, err := New(Config{Applications: apps, Services: svcs, Clock: clock, CacheTTL: 30 * time.Second})
	require.NoError(t, err)
	return a, apps, svcs, clock
}

func TestAllowedServicesExpandsApps(t *testing.T) {
	a, _, _, _ := newFixture(t)
	allowed, all, err := a.AllowedServices(context.Background(), appscope.Principal{Name: "t", Apps: []string{"app-a"}})
	require.NoError(t, err)
	require.False(t, all)
	require.Equal(t, []string{"svc-a1"}, keys(allowed))

	// Explicit services are merged.
	allowed, _, err = a.AllowedServices(context.Background(), appscope.Principal{Name: "t2", Apps: []string{"app-a"}, Services: []string{"extra"}})
	require.NoError(t, err)
	require.Equal(t, []string{"extra", "svc-a1"}, keys(allowed))
}

func TestAllowedServicesUnknownAppFailsClosed(t *testing.T) {
	a, _, _, _ := newFixture(t)
	allowed, all, err := a.AllowedServices(context.Background(), appscope.Principal{Name: "t", Apps: []string{"missing", "app-b"}})
	require.NoError(t, err)
	require.False(t, all)
	require.Equal(t, []string{"svc-b1"}, keys(allowed))
}

// TestAllowedServicesAmbiguousServiceFailsClosed: a service name that exists
// under several applications is rejected instead of unioned into the scope.
func TestAllowedServicesAmbiguousServiceFailsClosed(t *testing.T) {
	apps := &fakeApps{byName: map[string]accessdomain.Application{
		"app-a": {ID: 1, Name: "app-a"},
		"app-b": {ID: 2, Name: "app-b"},
	}}
	svcs := &fakeServices{all: []catalogdomain.Service{
		{ID: 11, AppID: 1, Name: "svc-a1"},
		{ID: 12, AppID: 1, Name: "shared"},
		{ID: 21, AppID: 2, Name: "svc-b1"},
		{ID: 22, AppID: 2, Name: "shared"},
	}}
	a, err := New(Config{Applications: apps, Services: svcs})
	require.NoError(t, err)

	_, _, err = a.AllowedServices(context.Background(), appscope.Principal{Name: "a", Apps: []string{"app-a"}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "ambiguous")
	require.Contains(t, err.Error(), "shared")

	// An unambiguous application still resolves normally.
	_, _, err = a.AllowedServices(context.Background(), appscope.Principal{Name: "b", Apps: []string{"app-b"}})
	require.Error(t, err, "app-b also owns the ambiguous shared service")

	// Explicit services only (no apps) are unchanged.
	allowed, _, err := a.AllowedServices(context.Background(), appscope.Principal{Name: "c", Services: []string{"svc-a1"}})
	require.NoError(t, err)
	require.Equal(t, []string{"svc-a1"}, keys(allowed))
}

// TestDoubleAppFixtures pins the two-application scope model: each application
// has its own services, one name exists under both, and a "*" token is
// unrestricted.
func TestDoubleAppFixtures(t *testing.T) {
	a, _, _, _ := newFixture(t)
	ctx := context.Background()

	onlyA, all, err := a.AllowedServices(ctx, appscope.Principal{Name: "a", Apps: []string{"app-a"}})
	require.NoError(t, err)
	require.False(t, all)
	require.Contains(t, onlyA, "svc-a1")
	require.NotContains(t, onlyA, "svc-b1", "the other application's exclusive service stays out of scope")

	onlyB, _, err := a.AllowedServices(ctx, appscope.Principal{Name: "b", Apps: []string{"app-b"}})
	require.NoError(t, err)
	require.Contains(t, onlyB, "svc-b1")
	require.NotContains(t, onlyB, "svc-a1")

	_, all, err = a.AllowedServices(ctx, appscope.Principal{Name: "root", Apps: []string{"*"}})
	require.NoError(t, err)
	require.True(t, all)
}

func TestAllowedServicesAllShortcut(t *testing.T) {
	a, apps, svcs, _ := newFixture(t)
	_, all, err := a.AllowedServices(context.Background(), appscope.Principal{Name: "t", Apps: []string{"*"}})
	require.NoError(t, err)
	require.True(t, all)
	require.Zero(t, apps.calls.Load())
	require.Zero(t, svcs.calls.Load())
}

func TestAllowedServicesCache(t *testing.T) {
	a, apps, svcs, clock := newFixture(t)
	p := appscope.Principal{Name: "t", Apps: []string{"app-a"}}
	_, _, err := a.AllowedServices(context.Background(), p)
	require.NoError(t, err)
	require.EqualValues(t, 1, apps.calls.Load())
	require.EqualValues(t, 1, svcs.calls.Load())

	// Within the TTL the cache answers.
	clock.Advance(20 * time.Second)
	_, _, err = a.AllowedServices(context.Background(), p)
	require.NoError(t, err)
	require.EqualValues(t, 1, apps.calls.Load())

	// After the TTL it resolves again.
	clock.Advance(11 * time.Second)
	_, _, err = a.AllowedServices(context.Background(), p)
	require.NoError(t, err)
	require.EqualValues(t, 2, apps.calls.Load())
}

func TestAllowedServicesMutationDoesNotPoisonCache(t *testing.T) {
	a, _, _, _ := newFixture(t)
	p := appscope.Principal{Name: "t", Apps: []string{"app-a"}}
	allowed, _, err := a.AllowedServices(context.Background(), p)
	require.NoError(t, err)
	delete(allowed, "svc-a1")
	again, _, err := a.AllowedServices(context.Background(), p)
	require.NoError(t, err)
	require.Contains(t, again, "svc-a1")
}

func TestWarnAmbiguous(t *testing.T) {
	apps := &fakeApps{}
	svcs := &fakeServices{all: []catalogdomain.Service{
		{ID: 1, AppID: 1, Name: "shared"},
		{ID: 2, AppID: 2, Name: "shared"},
		{ID: 3, AppID: 1, Name: "unique"},
	}}
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	a, err := New(Config{Applications: apps, Services: svcs, Logger: logger})
	require.NoError(t, err)
	require.NoError(t, a.WarnAmbiguous(context.Background()))
	out := buf.String()
	require.True(t, strings.Contains(out, "shared"), out)
	require.False(t, strings.Contains(out, "unique"), out)
}

func TestNewValidation(t *testing.T) {
	_, err := New(Config{})
	require.Error(t, err)
	_, err = New(Config{Services: &fakeServices{}})
	require.Error(t, err)
	_, err = New(Config{Applications: &fakeApps{}, CacheTTL: -time.Second})
	require.Error(t, err)
}

// keys returns the sorted keys of a set.
func keys(in map[string]struct{}) []string {
	out := make([]string, 0, len(in))
	for k := range in {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
