package cold

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// segReasons collects the OnSegmentError labels of one lookup.
type segReasons struct {
	mu   sync.Mutex
	seen []string
}

func (r *segReasons) add(reason string) {
	r.mu.Lock()
	r.seen = append(r.seen, reason)
	r.mu.Unlock()
}

func (r *segReasons) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.seen...)
}

// TestByTraceSkipsUnreadableSegment is the R1-009 regression test for the span
// path: before the fix one unreadable segment failed the whole trace lookup (the
// query layer then dropped the cold leg with a cold_unavailable warning); now the
// other segments are used and the failure is counted per reason.
func TestByTraceSkipsUnreadableSegment(t *testing.T) {
	rec := &segReasons{}
	f := traceFixture(t, func(c *Config) { c.OnSegmentError = rec.add })
	require.Len(t, f.keys, 3)

	var bad string
	for id := range f.keys {
		bad = id
		break
	}
	badKey := f.keys[bad]
	f.store.hook = func(_ context.Context, key string, _, _ int64) error {
		if key == badKey {
			return fmt.Errorf("s3 get: %w", glseg.ErrCorrupt)
		}
		return nil
	}
	f.reader.cache.Reset()

	spans, stats, err := f.reader.ByTrace(t.Context(), traceMain,
		kernel.MustTimeRange(baseUS, baseUS+3*hourUS), kernel.ScanBudget{})
	require.NoError(t, err, "one bad segment must not fail the trace lookup")
	require.Equal(t, 1, stats.SkippedSegments)
	require.Equal(t, []string{segread.ReasonCorrupt}, rec.snapshot())
	// Spans 1,2,3 and 5 are the trace (the dropped segment may have held one).
	require.GreaterOrEqual(t, len(spans), 2)
	for _, sp := range spans {
		require.Equal(t, traceMain, sp.TraceID)
	}
}

// TestByTraceFailsWhenEverySegmentIsUnreadable keeps the hard guarantee of
// R1-009: when nothing could be read the lookup reports the failure.
func TestByTraceFailsWhenEverySegmentIsUnreadable(t *testing.T) {
	f := traceFixture(t)
	boom := fmt.Errorf("connection reset by peer")
	f.store.hook = func(context.Context, string, int64, int64) error { return boom }
	f.reader.cache.Reset()

	_, stats, err := f.reader.ByTrace(t.Context(), traceMain,
		kernel.MustTimeRange(baseUS, baseUS+3*hourUS), kernel.ScanBudget{})
	require.Error(t, err)
	require.ErrorIs(t, err, boom)
	require.Equal(t, 3, stats.SkippedSegments)
}

// TestByTraceSpanCap is the R1-015 regression test for the cold leg: the number of
// spans one trace lookup collects is bounded and reported as truncated.
func TestByTraceSpanCap(t *testing.T) {
	const perSegment = 20
	specs := make([]spanSpec, 0, 3)
	for s := 0; s < 3; s++ {
		spans := make([]tracingdomain.Span, 0, perSegment)
		for i := 0; i < perSegment; i++ {
			spans = append(spans, span(traceMain, s*perSegment+i, orderSvc, "op", baseUS+int64(s)*hourUS+int64(i)*1000))
		}
		specs = append(specs, spanSpec{
			service: orderSvc, bucketUS: baseUS + int64(s)*hourUS, spans: spans, blockRawBytes: 2 << 10,
		})
	}
	rng := kernel.MustTimeRange(baseUS, baseUS+3*hourUS)

	capped := newFixture(t, specs, func(c *Config) { c.MaxSpans = 25 })
	spans, stats, err := capped.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.True(t, stats.Truncated, "reaching the span cap must mark the lookup truncated")
	require.GreaterOrEqual(t, len(spans), 25)
	require.Less(t, len(spans), 3*perSegment, "the cap must stop the lookup early")

	uncapped := newFixture(t, specs, func(c *Config) { c.MaxSpans = -1 })
	spans, stats, err = uncapped.reader.ByTrace(t.Context(), traceMain, rng, kernel.ScanBudget{})
	require.NoError(t, err)
	require.False(t, stats.Truncated)
	require.Len(t, spans, 3*perSegment)
}
