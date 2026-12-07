package obs

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// TestFooterObserverMetrics covers the F1 footer load metrics: the load latency
// histogram, the per-load GET count histogram, the singleflight shared counter
// and the negative-cache hit counter.
func TestFooterObserverMetrics(t *testing.T) {
	reg := NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)

	o := m.Footers()
	o.OnLoad(2, 8192, 30*time.Millisecond, true) // hinted load, shared by 2 callers
	o.OnLoad(1, 700, 5*time.Millisecond, false)  // tail-resident load
	o.OnNegativeHit()
	o.OnNegativeHit()

	out := scrape(t, reg)
	for _, name := range []string{
		MetricFooterLoadSeconds,
		MetricFooterGetCount,
		MetricFooterSingleflightSharedTotal,
		MetricFooterNegativeHitsTotal,
	} {
		require.Contains(t, out, name, "metrics endpoint must expose %s", name)
	}
	require.Contains(t, out, `golog_footer_singleflight_shared_total 1`)
	require.Contains(t, out, `golog_footer_negative_hits_total 2`)
	require.Contains(t, out, `golog_footer_load_seconds_count 2`)
	require.Contains(t, out, `golog_footer_get_count_count 2`)
	require.Contains(t, out, `golog_footer_get_count_bucket{le="1"} 1`)
	require.Contains(t, out, `golog_footer_get_count_bucket{le="2"} 2`)

	// A nil observer/Metrics must be a no-op.
	var nilObserver *FooterObserver
	nilObserver.OnLoad(1, 1, time.Second, false)
	nilObserver.OnNegativeHit()
}

// TestFooterF2Metrics covers the F2 layered footer cache metrics: the
// tier-qualified hits/misses, the lazy index-tier loads, the prewarmer counters and
// lag, the disk L2 counters and the per-tier size gauges.
func TestFooterF2Metrics(t *testing.T) {
	reg := NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)

	tiers := m.FooterTiers()
	tiers.OnTierHit("summary")
	tiers.OnTierHit("index")
	tiers.OnTierMiss("index")
	tiers.OnTierMiss("index")
	tiers.OnIndexLazyLoad()

	pre := m.FooterPrewarm()
	pre.OnPrewarmLoaded(7)
	pre.OnPrewarmError()
	pre.OnPrewarmLag(90 * time.Second)

	disk := m.FooterDisk()
	disk.OnDiskHit()
	disk.OnDiskHit()
	disk.OnDiskMiss()
	disk.OnDiskError()

	// The size gauges are sampled at scrape time.
	require.NoError(t, reg.Register(NewFooterCacheGauges(func(tier string) (int64, int) {
		switch tier {
		case "summary":
			return 4096, 3
		case "index":
			return 8192, 5
		}
		return 0, 0
	})))

	out := scrape(t, reg)
	for _, name := range []string{
		MetricFooterCacheHitsTotal,
		MetricFooterCacheMissesTotal,
		MetricFooterCacheBytes,
		MetricFooterCacheEntries,
		MetricFooterIndexLazyLoadsTotal,
		MetricFooterPrewarmLoadedTotal,
		MetricFooterPrewarmErrorsTotal,
		MetricFooterPrewarmLagSeconds,
		MetricFooterDiskHitsTotal,
		MetricFooterDiskMissesTotal,
		MetricFooterDiskErrorsTotal,
	} {
		require.Contains(t, out, name, "metrics endpoint must expose %s", name)
	}
	require.Contains(t, out, `golog_footer_cache_hits_total{tier="summary"} 1`)
	require.Contains(t, out, `golog_footer_cache_hits_total{tier="index"} 1`)
	require.Contains(t, out, `golog_footer_cache_misses_total{tier="index"} 2`)
	require.Contains(t, out, `golog_footer_cache_bytes{tier="summary"} 4096`)
	require.Contains(t, out, `golog_footer_cache_bytes{tier="index"} 8192`)
	require.Contains(t, out, `golog_footer_cache_entries{tier="summary"} 3`)
	require.Contains(t, out, `golog_footer_cache_entries{tier="index"} 5`)
	require.Contains(t, out, `golog_footer_index_lazy_loads_total 1`)
	require.Contains(t, out, `golog_footer_prewarm_loaded_total 7`)
	require.Contains(t, out, `golog_footer_prewarm_errors_total 1`)
	require.Contains(t, out, `golog_footer_prewarm_lag_seconds 90`)
	require.Contains(t, out, `golog_footer_disk_hits_total 2`)
	require.Contains(t, out, `golog_footer_disk_misses_total 1`)
	require.Contains(t, out, `golog_footer_disk_errors_total 1`)

	// A nil observer/Metrics must be a no-op (the adapters are wired optionally).
	var nilTiers *FooterTierObserver
	nilTiers.OnTierHit("summary")
	nilTiers.OnTierMiss("index")
	nilTiers.OnIndexLazyLoad()
	var nilPre *FooterPrewarmObserver
	nilPre.OnPrewarmLoaded(1)
	nilPre.OnPrewarmError()
	nilPre.OnPrewarmLag(time.Second)
	var nilDisk *FooterDiskObserver
	nilDisk.OnDiskHit()
	nilDisk.OnDiskMiss()
	nilDisk.OnDiskError()
	var nilCollector *footerCacheGaugeCollector
	metrics := make(chan prometheus.Metric, 8)
	nilCollector.Collect(metrics)
	descs := make(chan *prometheus.Desc, 8)
	nilCollector.Describe(descs)
	close(metrics)
	close(descs)
}
