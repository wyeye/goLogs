package obs

// Tests of the C1 compaction-pool gauges (docs/perf-design.md §4).

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestCompactionPoolGauges pins that the inflight-bytes and workers-busy gauges of
// the C1 merge pool are registered and published.
func TestCompactionPoolGauges(t *testing.T) {
	reg := NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)

	m.Compactor().InflightBytes(7)
	m.Compactor().WorkersBusy(2)

	out := scrape(t, reg)
	require.Contains(t, out, MetricCompactionInflightBytes)
	require.Contains(t, out, MetricCompactionWorkersBusy)
	require.Contains(t, out, "golog_compaction_inflight_bytes 7")
	require.Contains(t, out, "golog_compaction_workers_busy 2")

	// Releasing the budget sets the gauge back to zero (a reservation, not a delta).
	m.Compactor().InflightBytes(0)
	m.Compactor().WorkersBusy(0)
	out = scrape(t, reg)
	require.Contains(t, out, "golog_compaction_inflight_bytes 0")
	require.Contains(t, out, "golog_compaction_workers_busy 0")
}

// TestCompactionPoolGaugesNilSafe checks that a nil adapter or a nil receiver
// never panics (the compactor calls the gauges from its workers).
func TestCompactionPoolGaugesNilSafe(t *testing.T) {
	var c *CompactorMetrics
	c.InflightBytes(1)
	c.WorkersBusy(1)
	var m *Metrics
	m.Compactor().InflightBytes(1)
	m.Compactor().WorkersBusy(1)
}
