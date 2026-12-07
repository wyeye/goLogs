package cold

import (
	"testing"

	"github.com/stretchr/testify/require"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/platform/segread"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// TestByTraceTieredFootersEqualResident is the F2 tier-equivalence property for a
// trace detail: the same fixture answers identically whether its footers are fully
// resident or cached summary-only (the state the footer prewarmer leaves them in),
// because the per-block trace Blooms are either kept from the footer GET or lazily
// fetched (docs/perf-design.md §2 F2).
func TestByTraceTieredFootersEqualResident(t *testing.T) {
	f := traceFixture(t)
	rng := mustRange(t, baseUS, baseUS+3*hourUS)
	traces := []kernel.TraceID{traceMain, traceOther, kernel.TraceID("ffffffffffffffffffffffffffffffff")}

	run := func(summaryOnly bool, trace kernel.TraceID) ([]string, kernel.ScanStats, error) {
		f.reader.Cache().Reset()
		rows, err := f.manifest.Find(t.Context(), logdomain.ManifestQuery{Kind: logdomain.SegmentSpan, Range: rng, Limit: 100})
		require.NoError(t, err)
		for _, m := range rows {
			_, _, lerr := f.reader.Cache().Load(t.Context(), f.store, m.S3Key, m.SegmentID, m.StoredBytes, m.FooterLen,
				segread.LoadOpts{NeedIndex: !summaryOnly})
			require.NoError(t, lerr)
		}
		spans, stats, serr := f.reader.ByTrace(t.Context(), trace, rng, kernel.ScanBudget{})
		got := make([]string, len(spans))
		for i := range spans {
			got[i] = string(spans[i].SpanID)
		}
		return got, stats, serr
	}

	for _, trace := range traces {
		warmSpans, warmStats, warmErr := run(true, trace)
		fullSpans, fullStats, fullErr := run(false, trace)
		require.Equal(t, warmErr, fullErr)
		require.Equal(t, fullSpans, warmSpans, "trace %s: identical spans", trace)
		require.Equal(t, fullStats.CandidateSegments, warmStats.CandidateSegments)
		require.Equal(t, fullStats.PrunedSegments, warmStats.PrunedSegments)
		require.Equal(t, fullStats.ScannedSegments, warmStats.ScannedSegments)
		require.Equal(t, fullStats.ScannedBytes, warmStats.ScannedBytes)
		require.Equal(t, fullStats.SkippedSegments, warmStats.SkippedSegments)
		require.Equal(t, fullStats.Truncated, warmStats.Truncated)
	}
}
