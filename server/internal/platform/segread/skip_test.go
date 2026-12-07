package segread

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
	"github.com/wyeye/goLogs/server/internal/platform/objstore"
)

func TestSegmentErrorReason(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{nil, ""},
		{glseg.ErrCorrupt, ReasonCorrupt},
		{fmt.Errorf("read block: %w", glseg.ErrCorrupt), ReasonCorrupt},
		{glseg.ErrNotGlseg, ReasonNotGlseg},
		{glseg.ErrUnsupportedVersion, ReasonUnsupportedVersion},
		{fmt.Errorf("read: %w", objstore.ErrNotFound), ReasonNotFound},
		{errors.New("connection reset"), ReasonRead},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, SegmentErrorReason(tc.err), "err=%v", tc.err)
	}
}

func TestSkipTrackerCountsDistinctSegments(t *testing.T) {
	var (
		mu      sync.Mutex
		reasons []string
	)
	tr := NewSkipTracker(func(reason string) {
		mu.Lock()
		reasons = append(reasons, reason)
		mu.Unlock()
	})
	require.False(t, tr.Skip("a", glseg.ErrCorrupt))
	require.False(t, tr.Skip("b", objstore.ErrNotFound))
	// The same segment failing twice counts (and is reported) once.
	require.False(t, tr.Skip("a", glseg.ErrCorrupt))
	require.Equal(t, 2, tr.Count())
	require.Len(t, reasons, 2)
	require.Equal(t, []string{ReasonCorrupt, ReasonNotFound}, reasons)
	require.ErrorIs(t, tr.FirstError(), glseg.ErrCorrupt)
	require.Contains(t, tr.FirstError().Error(), ReasonCorrupt)
}

func TestSkipTrackerContextErrorIsFatal(t *testing.T) {
	tr := NewSkipTracker(nil)
	require.True(t, tr.Skip("a", context.Canceled))
	require.True(t, tr.Skip("b", fmt.Errorf("read blocks: %w", context.DeadlineExceeded)))
	require.Zero(t, tr.Count(), "a cancelled query is not a skipped segment")
}

// TestSkipTrackerGateBusyIsFatal pins Q2 requirement 4: a busy process-wide read
// gate means the segment was never read, so it must abort the query with
// ErrGateBusy instead of being recorded as a corrupt/non-read segment (and must
// not increment golog_cold_segment_error_total).
func TestSkipTrackerGateBusyIsFatal(t *testing.T) {
	tr := NewSkipTracker(func(string) { t.Fatal("a busy gate must not report a segment error reason") })
	wrapped := fmt.Errorf("segread: acquire query share: %w", ErrGateBusy)
	require.True(t, tr.Skip("a", wrapped))
	require.Zero(t, tr.Count())
	require.NoError(t, tr.FirstError())
	require.False(t, tr.AllFailed(1))
}

func TestSkipTrackerFatalOnlyWhenAllCandidatesFailed(t *testing.T) {
	tr := NewSkipTracker(nil)
	require.NoError(t, tr.Fatal(0), "no candidates is not a failure")
	tr.Skip("a", glseg.ErrCorrupt)
	require.NoError(t, tr.Fatal(3))
	tr.Skip("b", glseg.ErrCorrupt)
	tr.Skip("c", errors.New("s3 500"))
	require.ErrorIs(t, tr.Fatal(3), glseg.ErrCorrupt)
	require.Contains(t, tr.Fatal(3).Error(), "all 3 candidate")
}

func TestSkipTrackerZeroValueIsUsable(t *testing.T) {
	var tr SkipTracker
	require.False(t, tr.Skip("a", glseg.ErrCorrupt))
	// The zero value records failures; only a nil *SkipTracker ignores them.
	require.Equal(t, 1, tr.Count())
	require.ErrorIs(t, tr.Fatal(1), glseg.ErrCorrupt)
	var nilTracker *SkipTracker
	require.False(t, nilTracker.Skip("a", glseg.ErrCorrupt))
	require.Zero(t, nilTracker.Count())
}
