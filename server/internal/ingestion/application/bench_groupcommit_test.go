package application

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// groupCommitBenchBurst is the number of concurrent requests per iteration.
const groupCommitBenchBurst = 8

// BenchmarkIngestGroupCommit measures what micro-batching saves: the number of
// buffer Appends (= XADDs = XREADGROUP deliveries = XACKs) per burst of
// concurrent requests, with the feature off and with a 5ms window
// (docs/perf-baseline.md §10 "After R2"). One Append per request is today's
// behaviour; a coalesced burst costs one.
func BenchmarkIngestGroupCommit(b *testing.B) {
	for _, mode := range []struct {
		name   string
		window time.Duration
	}{
		{name: "off"},
		{name: "window=5ms", window: 5 * time.Millisecond},
	} {
		mode := mode
		b.Run(mode.name, func(b *testing.B) {
			buf := &gcBuffer{}
			var gc *groupCommit
			if mode.window > 0 {
				gc = newGroupCommit(mode.window, 1<<20, buf, kernel.SystemClock{}, nil, gcLogger())
			}
			appendEntry := func(i int) (string, error) {
				e := entryOf(fmt.Sprintf("req-%d", i), 20, 2)
				if gc == nil {
					return buf.Append(context.Background(), 0, e)
				}
				return gc.append(context.Background(), 0, e)
			}
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				var wg sync.WaitGroup
				for k := 0; k < groupCommitBenchBurst; k++ {
					wg.Add(1)
					go func(k int) {
						defer wg.Done()
						if _, err := appendEntry(k); err != nil {
							b.Errorf("append: %v", err)
						}
					}(k)
				}
				wg.Wait()
			}
			b.StopTimer()
			calls, appended := buf.counts()
			if len(appended) != calls {
				b.Fatalf("recorded %d entries for %d appends", len(appended), calls)
			}
			b.ReportMetric(float64(calls)/float64(b.N), "appends/op")
			b.ReportMetric(groupCommitBenchBurst, "requests/op")
			var records int
			for _, e := range appended {
				records += e.Count
			}
			b.ReportMetric(float64(records)/float64(b.N), "records/op")
			b.Logf("%s: %d appends for %d requests per iteration (%.2f appends/request)",
				mode.name, calls, b.N*groupCommitBenchBurst, float64(calls)/float64(b.N*groupCommitBenchBurst))
		})
	}
}

// BenchmarkGroupCommitMerge measures the merge itself (payload concatenation) for a
// realistic burst, so the CPU cost of coalescing is known independently of Redis.
func BenchmarkGroupCommitMerge(b *testing.B) {
	batch := make([]*groupCommitRequest, 0, groupCommitBenchBurst)
	for i := 0; i < groupCommitBenchBurst; i++ {
		batch = append(batch, &groupCommitRequest{entry: entryOf(fmt.Sprintf("r%d", i), 20, 2)})
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		merged := mergeGroupCommitEntries(batch)
		if merged.Count != 20*groupCommitBenchBurst {
			b.Fatalf("count %d", merged.Count)
		}
	}
}
