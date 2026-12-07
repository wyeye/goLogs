package cold

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/segread"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// spanSpecsSpread builds ten hour segments of one service, each with the spans of
// the trace under test.
func spanSpecsSpread(trace kernel.TraceID) []spanSpec {
	specs := make([]spanSpec, 0, 10)
	for h := int64(0); h < 10; h++ {
		spans := make([]tracingdomain.Span, 0, 3)
		for i := int64(0); i < 3; i++ {
			spans = append(spans, span(trace, int(h*10+i), orderSvc, "POST /orders", baseUS+h*hourUS+i*secUS))
		}
		specs = append(specs, spanSpec{
			service: orderSvc, bucketUS: baseUS + h*hourUS,
			spans: spans, blockRawBytes: 2 << 10,
		})
	}
	return specs
}

// TestByTraceThroughGateMatchesUngated is the Q2 equivalence test for the span
// reader: behind a gate of capacity 2 a trace detail returns exactly the spans of
// the ungated reader, and the gate bounds the reads.
func TestByTraceThroughGateMatchesUngated(t *testing.T) {
	specs := spanSpecsSpread(traceMain)
	rng, err := kernel.NewTimeRange(baseUS, baseUS+10*hourUS)
	require.NoError(t, err)

	ungated := newFixture(t, specs)
	gate := segread.NewGate(segread.GateConfig{Capacity: 2})
	gated := newFixture(t, specs, func(c *Config) {
		c.Concurrency = 8 // wider than the gate on purpose
		c.Gate = gate
	})
	gated.store.delay = time.Millisecond

	want, wantStats, err := ungated.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	got, gotStats, err := gated.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)

	require.Equal(t, wantStats.CandidateSegments, gotStats.CandidateSegments)
	require.Equal(t, wantStats.ScannedSegments, gotStats.ScannedSegments)
	require.Len(t, got, len(want))
	for i := range want {
		require.Equal(t, want[i].SpanID, got[i].SpanID)
		require.Equal(t, want[i].StartUS, got[i].StartUS)
		require.Equal(t, want[i].TraceID, got[i].TraceID)
	}
	require.LessOrEqual(t, gated.store.peakConcurrency(), 2, "the gate must bound the whole query")
	require.Zero(t, gate.InFlight())
	require.Zero(t, gate.Waiting())
}

// TestByTraceBusyGateIsFatalNotSkipped pins requirement 4 for the span reader: a
// busy gate aborts the trace detail with ErrGateBusy and is never recorded as a
// skipped segment.
func TestByTraceBusyGateIsFatalNotSkipped(t *testing.T) {
	var segmentErrors atomic.Int64
	gate := segread.NewGate(segread.GateConfig{Capacity: 1, QueueTimeout: 20 * time.Millisecond})
	f := newFixture(t, spanSpecsSpread(traceMain), func(c *Config) {
		c.Gate = gate
		c.OnSegmentError = func(string) { segmentErrors.Add(1) }
	})
	rng, err := kernel.NewTimeRange(baseUS, baseUS+10*hourUS)
	require.NoError(t, err)

	holder, err := gate.Acquire(t.Context(), segread.NewOwner(), segread.PriorityHigh)
	require.NoError(t, err)

	spans, stats, err := f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.ErrorIs(t, err, segread.ErrGateBusy)
	require.Zero(t, stats.SkippedSegments)
	require.Zero(t, segmentErrors.Load())
	require.Empty(t, spans)
	require.Zero(t, gate.Waiting())

	holder()
	spans, _, err = f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.NotEmpty(t, spans)
	require.Zero(t, gate.InFlight())
}

// TestByTraceWithoutGateKeepsBehaviour: a nil gate keeps the per-query bound.
func TestByTraceWithoutGateKeepsBehaviour(t *testing.T) {
	f := newFixture(t, spanSpecsSpread(traceMain), func(c *Config) {
		c.Gate = nil
		c.Concurrency = 2
	})
	rng, err := kernel.NewTimeRange(baseUS, baseUS+10*hourUS)
	require.NoError(t, err)
	f.store.delay = 200 * time.Microsecond
	spans, _, err := f.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.NotEmpty(t, spans)
	require.LessOrEqual(t, f.store.peakConcurrency(), 2)
}
