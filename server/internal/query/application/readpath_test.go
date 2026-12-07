package application

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	loggingdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// TestSearchWarnsAboutSkippedSegments is the API-side regression test of R1-009:
// the cold reader skipped unreadable segments, so the response must carry the
// additive segments_skipped warning and the count instead of silently looking
// complete.
func TestSearchWarnsAboutSkippedSegments(t *testing.T) {
	coldRec := rec(usNow()-10*60e6, kernel.LevelInfo, "order-svc", "pod-1", "cold record")
	f := newLogsFixture(t, nil, []loggingdomain.LogRecord{coldRec})
	f.cold.stats = kernel.ScanStats{ScannedSegments: 3, SkippedSegments: 2}

	resp := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-20*60e6, usNow()-60e6),
		Services: []string{"order-svc"},
		LevelMin: kernel.LevelInfo,
	})
	require.Equal(t, "cold", resp.Stats.Path)
	require.True(t, hasWarning(resp.Warnings, WarningSegmentsSkipped))
	require.Equal(t, 2, resp.Stats.SkippedSegments)
	require.Len(t, resp.Items, 1)
}

// TestSearchWarnsWhenHotScanIsTruncated covers the R1-017 plumbing: the hot
// repository reports that its keyword scan stopped at the row budget, which must
// surface as stats.scan_truncated plus the scan_truncated warning.
func TestSearchWarnsWhenHotScanIsTruncated(t *testing.T) {
	hotRec := rec(usNow()-10*60e6, kernel.LevelError, "order-svc", "pod-1", "timeout")
	f := newLogsFixture(t, []loggingdomain.LogRecord{hotRec}, nil)
	f.hot.queryFn = func(_ context.Context, q loggingdomain.LogQuery) (loggingdomain.LogPage, error) {
		return loggingdomain.LogPage{Items: []loggingdomain.LogRecord{hotRec}, ScanTruncated: true}, nil
	}

	resp := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-20*60e6, usNow()-60e6),
		Services: []string{"order-svc"},
		LevelMin: kernel.LevelWarn,
	})
	require.Equal(t, "hot", resp.Stats.Path)
	require.True(t, resp.Stats.ScanTruncated)
	require.True(t, hasWarning(resp.Warnings, WarningScanTruncated))
}

// TestSearchMixedPropagatesHotScanTruncation covers HI-06: the hot leg of a
// trace_id (mixed) query reports ScanTruncated, which must reach stats and the
// warning list on the merged page and on the degraded (cold failed) page.
func TestSearchMixedPropagatesHotScanTruncation(t *testing.T) {
	hotRec := rec(usNow()-10*60e6, kernel.LevelError, "svc", "pod-1", "boom")
	hotRec.TraceID = kernel.TraceID(testTraceID)
	f := newLogsFixture(t, nil, nil)
	f.hot.queryFn = func(_ context.Context, _ loggingdomain.LogQuery) (loggingdomain.LogPage, error) {
		return loggingdomain.LogPage{Items: []loggingdomain.LogRecord{hotRec}, ScanTruncated: true}, nil
	}
	req := SearchLogsRequest{
		Range:    win(usNow()-3600e6, usNow()-60e6),
		TraceID:  testTraceID,
		LevelMin: kernel.LevelWarn,
	}

	resp := f.search(t, req)
	require.Equal(t, "mixed", resp.Stats.Path)
	require.True(t, resp.Stats.ScanTruncated)
	require.True(t, hasWarning(resp.Warnings, WarningScanTruncated))
	require.False(t, hasWarning(resp.Warnings, WarningColdUnavailable))

	// The cold leg fails: the hot truncation must survive the degradation.
	f.cold.err = errors.New("s3 unavailable")
	resp = f.search(t, req)
	require.True(t, resp.Stats.ScanTruncated)
	require.True(t, hasWarning(resp.Warnings, WarningScanTruncated))
	require.True(t, hasWarning(resp.Warnings, WarningColdUnavailable))
}

// TestSearchColdSupplementPropagatesHotScanTruncation covers the other half of
// HI-06: the recent-gap hot supplement of a cold query was also dropping its
// truncation flag.
func TestSearchColdSupplementPropagatesHotScanTruncation(t *testing.T) {
	f := newLogsFixture(t, nil, nil)
	var supplementQueries int
	f.hot.queryFn = func(_ context.Context, _ loggingdomain.LogQuery) (loggingdomain.LogPage, error) {
		supplementQueries++
		return loggingdomain.LogPage{ScanTruncated: true}, nil
	}

	resp := f.search(t, SearchLogsRequest{
		Range:    win(usNow()-10*60e6, usNow()-60e6),
		Services: []string{"svc"},
		LevelMin: kernel.LevelInfo,
	})
	require.Equal(t, "cold", resp.Stats.Path)
	require.Equal(t, 1, supplementQueries, "the window reaches into the seal lag")
	require.True(t, resp.Stats.ScanTruncated)
	require.True(t, hasWarning(resp.Warnings, WarningScanTruncated))
}
