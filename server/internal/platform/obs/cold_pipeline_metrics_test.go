package obs

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/segread"
)

// TestColdPipelineMetrics covers the Q1 block-pipeline metrics: the blocks the
// page cut-off cancelled, the final window histogram and the hedged GET counter
// per outcome (docs/perf-design.md §3 Q1).
func TestColdPipelineMetrics(t *testing.T) {
	reg := NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)

	// The adapter must satisfy the pipeline's observer interface.
	var _ segread.PipelineObserver = m.ColdPipeline()

	o := m.ColdPipeline()
	o.OnPipelineCancelled(4)
	o.OnPipelineCancelled(0) // ignored
	o.OnPipelineWindow(8)
	o.OnPipelineWindow(2)
	o.OnHedge(segread.HedgeOutcomeWon)
	o.OnHedge(segread.HedgeOutcomeLost)
	o.OnHedge("") // labelled "lost"

	out := scrape(t, reg)
	for _, name := range []string{
		MetricColdBlocksCancelledTotal,
		MetricColdPipelineWindow,
		MetricColdHedgedTotal,
	} {
		require.Contains(t, out, name, "metrics endpoint must expose %s", name)
	}
	require.Contains(t, out, `golog_cold_blocks_cancelled_total 4`)
	require.Contains(t, out, `golog_cold_pipeline_window_count 2`)
	require.Contains(t, out, `golog_cold_pipeline_window_bucket{le="8"} 2`)
	require.Contains(t, out, `golog_cold_hedged_total{outcome="won"} 1`)
	require.Contains(t, out, `golog_cold_hedged_total{outcome="lost"} 2`)

	// Nil receivers are no-ops.
	var nilObserver *ColdPipelineMetrics
	nilObserver.OnPipelineCancelled(1)
	nilObserver.OnPipelineWindow(1)
	nilObserver.OnHedge("won")
}
