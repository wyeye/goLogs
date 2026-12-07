package application

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	catalog "github.com/wyeye/goLogs/server/internal/catalog/domain"
	ingestiondomain "github.com/wyeye/goLogs/server/internal/ingestion/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func newTestRegistry(t *testing.T, clock kernel.Clock, cfg RegistryConfig) (*Registry, *fakeServices) {
	t.Helper()
	repo := newFakeServices()
	cfg.Clock = clock
	r, err := NewRegistry(cfg, repo)
	require.NoError(t, err)
	return r, repo
}

func TestRegistryThrottlesPerInstance(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	r, repo := newTestRegistry(t, clock, RegistryConfig{})
	ctx := context.Background()
	res := ingestiondomain.Resource{Service: "order-svc", Instance: "pod-1", Version: "1.0.0", Lang: "go", SDK: "golog-go/0.1"}

	require.NoError(t, r.Observe(ctx, 7, res, base.UnixMicro()))
	require.Equal(t, 1, repo.instanceWrites())
	require.Equal(t, 1, repo.serviceWrites())

	// Same triple, same attributes, 30s later: throttled.
	clock.Advance(30 * time.Second)
	require.NoError(t, r.Observe(ctx, 7, res, clock.Now().UnixMicro()))
	require.Equal(t, 1, repo.instanceWrites())
	require.Equal(t, 1, repo.serviceWrites())

	// Changed attribute forces a write immediately.
	changed := res
	changed.Version = "1.0.1"
	require.NoError(t, r.Observe(ctx, 7, changed, clock.Now().UnixMicro()))
	require.Equal(t, 2, repo.instanceWrites())

	// Throttle elapsed: written again.
	clock.Advance(DefaultThrottle)
	require.NoError(t, r.Observe(ctx, 7, changed, clock.Now().UnixMicro()))
	require.Equal(t, 3, repo.instanceWrites())

	// A different instance and a different app are tracked separately.
	other := ingestiondomain.Resource{Service: "order-svc", Instance: "pod-2"}
	require.NoError(t, r.Observe(ctx, 7, other, clock.Now().UnixMicro()))
	require.Equal(t, 4, repo.instanceWrites())
	sameNameOtherApp := ingestiondomain.Resource{Service: "order-svc", Instance: "pod-1"}
	require.NoError(t, r.Observe(ctx, 8, sameNameOtherApp, clock.Now().UnixMicro()))
	require.Equal(t, 5, repo.instanceWrites())
}

func TestRegistryServiceIDCacheAndThrottle(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	r, repo := newTestRegistry(t, clock, RegistryConfig{})
	ctx := context.Background()

	id, err := r.ServiceID(ctx, 7, "order-svc")
	require.NoError(t, err)
	require.NotZero(t, id)
	require.Equal(t, 1, repo.serviceWrites())
	known, ok := r.KnownServiceID(7, "order-svc")
	require.True(t, ok)
	require.Equal(t, id, known)

	// Within the throttle the cached id is returned without touching the DB.
	clock.Advance(10 * time.Second)
	got, err := r.ServiceID(ctx, 7, "order-svc")
	require.NoError(t, err)
	require.Equal(t, id, got)
	require.Equal(t, 1, repo.serviceWrites())

	// The id itself is immutable even after the throttle expires; only
	// last_seen_us is refreshed.
	clock.Advance(DefaultThrottle)
	got, err = r.ServiceID(ctx, 7, "order-svc")
	require.NoError(t, err)
	require.Equal(t, id, got)
	require.Equal(t, 2, repo.serviceWrites())

	// Unknown service is inserted into the cache.
	id2, err := r.ServiceID(ctx, 7, "pay-svc")
	require.NoError(t, err)
	require.NotEqual(t, id, id2)
	require.Equal(t, 3, repo.serviceWrites())
}

func TestRegistryLRUBound(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	r, _ := newTestRegistry(t, clock, RegistryConfig{MaxEntries: 2})
	ctx := context.Background()
	for _, inst := range []string{"a", "b", "c"} {
		require.NoError(t, r.Observe(ctx, 1, ingestiondomain.Resource{Service: "svc", Instance: inst}, 0))
	}
	require.Equal(t, 2, r.CachedInstances())
}

func TestRegistryErrorsAreReturnedNotPanicked(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	r, repo := newTestRegistry(t, clock, RegistryConfig{})
	ctx := context.Background()
	res := ingestiondomain.Resource{Service: "svc", Instance: "i1"}

	repo.errService = errBoom
	err := r.Observe(ctx, 1, res, 0)
	require.ErrorIs(t, err, errBoom)

	// The failed sighting is backed off instead of hammering the database.
	clock.Advance(DefaultThrottle)
	repo.errService = nil
	repo.errInst = errBoom
	err = r.Observe(ctx, 1, res, 0)
	require.ErrorIs(t, err, errBoom)
	require.Equal(t, 0, repo.instanceWrites())

	repo.errInst = nil
	require.NoError(t, r.Observe(ctx, 1, res, 0))
	require.Equal(t, 0, repo.instanceWrites())

	// After the throttle it is retried and succeeds.
	clock.Advance(DefaultThrottle)
	require.NoError(t, r.Observe(ctx, 1, res, 0))
	require.Equal(t, 1, repo.instanceWrites())
}

func TestRegistryRejectsInvalidService(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC))
	r, _ := newTestRegistry(t, clock, RegistryConfig{})
	require.Error(t, r.Observe(context.Background(), 1, ingestiondomain.Resource{Instance: "i"}, 0))
	require.Error(t, r.Observe(context.Background(), 1, ingestiondomain.Resource{Service: " a\tb "}, 0))
	if _, err := r.ServiceID(context.Background(), 1, ""); err == nil {
		t.Fatal("empty service name must be rejected")
	}
}

func TestRegistryIgnoresInstanceCap(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC))
	r, repo := newTestRegistry(t, clock, RegistryConfig{})
	repo.maxInst = 1
	ctx := context.Background()
	require.NoError(t, r.Observe(ctx, 1, ingestiondomain.Resource{Service: "svc", Instance: "a"}, 0))
	require.NoError(t, r.Observe(ctx, 1, ingestiondomain.Resource{Service: "svc", Instance: "b"}, 0))
	id, ok := r.KnownServiceID(1, "svc")
	require.True(t, ok)
	list, err := repo.ListInstances(ctx, id)
	require.NoError(t, err)
	require.Len(t, list, 1)
}

func TestRegistryConcurrentSameInstanceWritesOnce(t *testing.T) {
	clock := kernel.NewFakeClock(time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC))
	r, repo := newTestRegistry(t, clock, RegistryConfig{Throttle: time.Minute})
	ctx := context.Background()
	res := ingestiondomain.Resource{Service: "svc", Instance: "pod-1", Version: "1"}
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.Observe(ctx, 1, res, 0); err != nil {
				t.Errorf("observe: %v", err)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, 1, repo.instanceWrites())
	require.Equal(t, 1, repo.serviceWrites())
}

// TestRegistryServiceCardinalityLimit is the R1-004 regression test: a client
// that invents service names cannot grow the catalog (and therefore the usage
// rows, the service cache and the metadata DB) without bound.
func TestRegistryServiceCardinalityLimit(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	r, repo := newTestRegistry(t, clock, RegistryConfig{MaxServicesPerApp: 10, Throttle: time.Millisecond})
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("svc-%d", i)
		_, err := r.ResolveServiceID(ctx, 7, name, base.UnixMicro())
		require.NoError(t, err, "service %d is within the limit", i)
		clock.Advance(2 * time.Millisecond)
	}
	require.Equal(t, 10, repo.serviceWrites())
	require.Equal(t, 10, r.ServicesPerApp(7))
	require.Equal(t, 10, r.CachedServices())

	// The 11th distinct name is refused with the typed error, without a DB write.
	_, err := r.ResolveServiceID(ctx, 7, "svc-overflow", base.UnixMicro())
	require.ErrorIs(t, err, ingestiondomain.ErrServiceLimitReached)
	require.Equal(t, 10, repo.serviceWrites(), "a refused name must not reach the database")
	require.Equal(t, 10, r.ServicesPerApp(7))
	require.Equal(t, 10, r.CachedServices())

	// The ingestion path propagates the typed error instead of swallowing it.
	clock.Advance(2 * time.Millisecond)
	err = r.Observe(ctx, 7, ingestiondomain.Resource{Service: "svc-overflow", Instance: "pod-1"}, base.UnixMicro())
	require.ErrorIs(t, err, ingestiondomain.ErrServiceLimitReached)

	// Known names keep working, and the limit is per application.
	clock.Advance(2 * time.Millisecond)
	_, err = r.ResolveServiceID(ctx, 7, "svc-0", base.UnixMicro())
	require.NoError(t, err)
	_, err = r.ResolveServiceID(ctx, 8, "svc-fresh", base.UnixMicro())
	require.NoError(t, err, "another application has its own budget")

	// Feeding 5 000 distinct names stays bounded: at most 10 rows per app.
	for i := 0; i < 5000; i++ {
		_, _ = r.ResolveServiceID(ctx, 7, fmt.Sprintf("flood-%d", i), base.UnixMicro())
	}
	require.Equal(t, 10, r.ServicesPerApp(7))
	require.LessOrEqual(t, r.CachedServices(), 20, "the id cache must stay bounded")
	require.LessOrEqual(t, repo.serviceWrites(), 11+1)
}

// TestRegistryIDCacheBounded checks the safety net for many applications.
func TestRegistryIDCacheBounded(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	r, _ := newTestRegistry(t, clock, RegistryConfig{MaxCachedServices: 5, Throttle: time.Millisecond, MaxServicesPerApp: 1000})
	ctx := context.Background()
	for i := 0; i < 50; i++ {
		_, err := r.ResolveServiceID(ctx, 7, fmt.Sprintf("svc-%d", i), base.UnixMicro())
		require.NoError(t, err)
		clock.Advance(2 * time.Millisecond)
	}
	require.LessOrEqual(t, r.CachedServices(), 5, "the id cache must stay bounded")
}

// TestRegistryTruncatesAttributesToColumnWidths is the M11 regression test:
// service_instance columns are narrower than MaxAttributeLen, so (version, env,
// lang, sdk) must be truncated to their own widths; otherwise MySQL strict mode
// rejects the row with error 1406 and the instance is never registered.
func TestRegistryTruncatesAttributesToColumnWidths(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	r, repo := newTestRegistry(t, clock, RegistryConfig{})
	res := ingestiondomain.Resource{
		Service:  "order-svc",
		Instance: "pod-1",
		Version:  strings.Repeat("v", 100),
		Env:      strings.Repeat("e", 100),
		Host:     strings.Repeat("h", 300),
		Lang:     strings.Repeat("l", 100),
		SDK:      strings.Repeat("s", 100),
	}
	require.NoError(t, r.Observe(context.Background(), 7, res, base.UnixMicro()))

	id, ok := r.KnownServiceID(7, "order-svc")
	require.True(t, ok)
	repo.mu.Lock()
	defer repo.mu.Unlock()
	require.Len(t, repo.instances[id], 1)
	inst := repo.instances[id][0]
	require.Len(t, inst.Version, catalog.MaxVersionLen)
	require.Len(t, inst.Env, catalog.MaxEnvLen)
	require.Len(t, inst.Host, catalog.MaxHostLen)
	require.Len(t, inst.Lang, catalog.MaxLangLen)
	require.Len(t, inst.SDK, catalog.MaxSDKLen)
}

// TestRegistryConcurrentSightingsAtLimit is the N-01 regression test: the
// per-application count must be read under the lock. Reading r.perApp after
// unlocking raced with concurrent registrations of other applications, and the
// Go runtime turns "concurrent map read and map write" into a fatal error that
// kills the process.
func TestRegistryConcurrentSightingsAtLimit(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	clock := kernel.NewFakeClock(base)
	const limit = 50
	r, _ := newTestRegistry(t, clock, RegistryConfig{MaxServicesPerApp: limit})
	ctx := context.Background()

	// Application 1 reaches its service-name budget.
	for i := 0; i < limit; i++ {
		_, err := r.ServiceID(ctx, 1, fmt.Sprintf("a-%d", i))
		require.NoError(t, err)
	}
	// Application 2 still has room and keeps registering, i.e. keeps writing
	// r.perApp while application 1's sightings take the limit error path.
	var wg sync.WaitGroup
	var unexpected int64
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 8; i++ {
				if _, err := r.ServiceID(ctx, 2, fmt.Sprintf("b-%d-%d", w, i)); err != nil {
					atomic.AddInt64(&unexpected, 1)
				}
			}
		}(w)
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				if _, err := r.ServiceID(ctx, 1, fmt.Sprintf("over-%d-%d", w, i)); !errors.Is(err, ingestiondomain.ErrServiceLimitReached) {
					atomic.AddInt64(&unexpected, 1)
				}
			}
		}(w)
	}
	wg.Wait()
	require.Zero(t, atomic.LoadInt64(&unexpected))
	require.Equal(t, limit, r.ServicesPerApp(1))
}
