package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logmysql "github.com/wyeye/goLogs/server/internal/logging/infrastructure/mysql"
	"github.com/wyeye/goLogs/server/internal/platform/config"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
)

// TestF2FooterCacheWiring asserts the composition of the layered footer cache of
// the query role: the two tier budgets come from the query section, the optional
// disk L2 is opened only when a directory is configured, and the tier gauges are
// registered (docs/perf-design.md §2 F2).
func TestF2FooterCacheWiring(t *testing.T) {
	dir := t.TempDir()
	a := wiringApp(t, func(c *config.Config) {
		c.Roles = config.Roles{config.RoleQuery}
		c.Query.FooterCacheBytes = config.Size(32 << 20)
		c.Query.FooterIndexCacheBytes = config.Size(64 << 20)
		c.Query.FooterCacheSize = 512
		c.Query.FooterDiskCacheDir = dir
		c.Query.FooterDiskCacheBytes = config.Size(1 << 20)
	})

	cache, err := a.newFooterCache()
	require.NoError(t, err)
	require.NotNil(t, cache)
	require.Equal(t, int64(32<<20), cache.SummaryMaxBytes())
	require.Equal(t, int64(64<<20), cache.IndexMaxBytes())
	require.Equal(t, 512, cache.Capacity())
	require.NotNil(t, a.d.footerDisk, "the configured disk L2 is opened")
	require.Equal(t, dir, a.d.footerDisk.Dir())
	require.Equal(t, int64(1<<20), a.d.footerDisk.MaxBytes())
	require.Same(t, a.d.footerDisk, cache.DiskCache())

	out := scrapeMetrics(t, a)
	require.Contains(t, out, "golog_footer_cache_bytes")
	require.Contains(t, out, `golog_footer_cache_bytes{tier="summary"}`)
	require.Contains(t, out, `golog_footer_cache_bytes{tier="index"}`)
	require.Contains(t, out, `golog_footer_cache_entries{tier="summary"}`)
	require.Contains(t, out, "golog_footer_index_lazy_loads_total")
	require.Contains(t, out, "golog_footer_prewarm_loaded_total")
	require.Contains(t, out, "golog_footer_disk_hits_total")
}

// TestF2FooterPrewarmWiring: the prewarmer is built with the query section's window
// and concurrency, and is nil (zero effect) when the window is 0.
func TestF2FooterPrewarmWiring(t *testing.T) {
	a := wiringApp(t, func(c *config.Config) {
		c.Roles = config.Roles{config.RoleQuery}
		c.Query.FooterWarmWindow = config.Duration(2 * time.Hour)
		c.Query.FooterWarmConcurrency = 3
		c.Query.FooterWarmInterval = config.Duration(30 * time.Second)
	})
	// The prewarmer only needs a manifest repository and a store to be constructed;
	// the wiring test never runs it, so nil middleware is fine.
	a.store = objstore.NewMemory()
	a.d.manifest = logmysql.NewManifestRepository(nil, nil)

	cache, err := a.newFooterCache()
	require.NoError(t, err)
	pre, err := a.newFooterPrewarmer(cache, nil)
	require.NoError(t, err)
	require.NotNil(t, pre)

	// window 0 disables the prewarmer entirely.
	a.cfg.Query.FooterWarmWindow = 0
	pre, err = a.newFooterPrewarmer(cache, segread.NewGate(segread.GateConfig{Capacity: 4}))
	require.NoError(t, err)
	require.Nil(t, pre, "footer_warm_window: 0 must not start a prewarmer")
}
