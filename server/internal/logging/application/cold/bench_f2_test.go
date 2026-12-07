package cold

import (
	"testing"
	"time"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// BenchmarkSearchColdPrewarm measures what the background footer prewarmer saves
// on the first query after a restart (docs/perf-design.md §2 F2): the same fixture
// and the same 30ms±jitter per-GET delay (objstore.LatencyConfig of the baseline
// harness, emulated by the counting store's delay), with `prewarm=off` (empty
// footer cache) and `prewarm=on` (the prewarmer already loaded the summary tier).
//
// Metrics: wall_ms/op, gets/op (object-store range GETs of the query itself) and
// prewarm_gets (the GETs the prewarm pass paid, outside the measured query).
func BenchmarkSearchColdPrewarm(b *testing.B) {
	// 24 segments of one service-hour: the documented "one service, 24h, merged
	// hours" shape scaled down so no buffer exceeds 256KiB (COMMON §2b).
	const segments = 12
	specs := make([]segSpec, 0, segments)
	for i := 0; i < segments; i++ {
		recs := make([]logdomain.LogRecord, 0, 8)
		for r := 0; r < 8; r++ {
			recs = append(recs, logRec(int64(700_000+i*100+r), baseUS+int64(i)*60*secUS+int64(r)*secUS,
				kernel.LevelInfo, orderSvc, "pod-1", "payment captured order row"))
		}
		specs = append(specs, segSpec{service: orderSvc, bucketUS: baseUS, records: recs})
	}
	rng := mustRange(b, baseUS, baseUS+hourUS)

	for _, mode := range []string{"off", "on"} {
		b.Run("prewarm="+mode, func(b *testing.B) {
			cache := segread.NewFooterCacheConfig(segread.FooterCacheConfig{Capacity: 64})
			f := newFixture(b, specs, func(c *Config) { c.FooterCache = cache })
			// The prewarmer's window hangs off the fixture clock; the fixture segments
			// live at baseUS, so put the clock inside the same hour.
			f.clock.Set(kernel.TimeFromMicro(baseUS + hourUS))
			f.store.delay = 30 * time.Millisecond
			q := logdomain.LogQuery{Range: rng, Order: logdomain.OrderDesc, Limit: 100, Services: []string{orderSvc}}
			budget := kernel.ScanBudget{MaxBytes: 64 << 20, MaxSegments: 100}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cache.Reset()
				prewarmGets := 0
				if mode == "on" {
					// The prewarm runs in the background in production; its cost is
					// reported separately and excluded from the query latency.
					b.StopTimer()
					before := f.store.totalReads()
					pre, err := NewPrewarmer(PrewarmConfig{
						Manifest: f.manifest,
						Since:    f.manifest,
						Store:    f.store,
						Cache:    cache,
						Window:   2 * time.Hour,
						Interval: time.Minute,
						Clock:    f.clock,
						Logger:   testLogger(b),
					})
					if err != nil {
						b.Fatalf("prewarmer: %v", err)
					}
					if err := pre.RunOnce(b.Context()); err != nil {
						b.Fatalf("prewarm: %v", err)
					}
					prewarmGets = f.store.totalReads() - before
					b.StartTimer()
				}
				f.store.resetReads()
				if _, _, err := f.reader.Search(b.Context(), q, budget); err != nil {
					b.Fatalf("search: %v", err)
				}
				b.ReportMetric(float64(f.store.totalReads()), "gets/op")
				b.ReportMetric(float64(prewarmGets), "prewarm_gets")
			}
		})
	}
}
