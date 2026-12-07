package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// N-07: the gaps replay window uses the bucket_tz calendar-day floor of the hot
// router (today - hot_days), not a rolling now-hot_days*24h cutoff.
func TestHotWindowStartUSUsesBucketTZDayFloor(t *testing.T) {
	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)

	now := time.Date(2025, 1, 1, 3, 0, 0, 0, time.UTC) // 11:00 +08 on 2025-01-01
	got := hotWindowStartUS(now, 2, loc)
	want := time.Date(2024, 12, 30, 0, 0, 0, 0, loc).UnixMicro()
	require.Equal(t, want, got)
	require.NotEqual(t, now.Add(-48*time.Hour).UnixMicro(), got,
		"a rolling 48h cutoff would be inside the still-live day table")

	// Crossing the local midnight changes the floor with the calendar day, not
	// with the UTC day of the timestamp.
	lateLocal := time.Date(2024, 12, 31, 16, 30, 0, 0, time.UTC) // 00:30 +08 on 2025-01-01
	require.Equal(t, want, hotWindowStartUS(lateLocal, 2, loc))
}

// N-07: the marker LIKE pattern must escape the '_' of "hot_gap:".
func TestHotGapLikePatternEscapesUnderscore(t *testing.T) {
	pattern := hotGapLikePattern()
	require.Equal(t, "hot!_gap:%", pattern) // ESCAPE '!' works with NO_BACKSLASH_ESCAPES
	require.NotEqual(t, "hot_gap:%", pattern)
}
