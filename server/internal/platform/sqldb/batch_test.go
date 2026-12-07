package sqldb

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// roughRow builds a row of n values whose total estimated size is easy to reason
// about: one value of size bytes plus n-1 small integers.
func roughRow(n, size int) []any {
	row := make([]any, n)
	row[0] = strings.Repeat("x", size)
	for i := 1; i < n; i++ {
		row[i] = int64(i)
	}
	return row
}

func rowsOf(count, n, size int) [][]any {
	rows := make([][]any, count)
	for i := range rows {
		rows[i] = roughRow(n, size)
	}
	return rows
}

func TestEstimateRowBytes(t *testing.T) {
	t.Parallel()
	require.Equal(t, rowOverheadBytes, estimateRowBytes(nil))
	require.Equal(t, rowOverheadBytes+valueOverheadBytes, estimateRowBytes([]any{nil}))
	require.Equal(t, rowOverheadBytes+valueOverheadBytes+3, estimateRowBytes([]any{"abc"}))
	require.Equal(t, rowOverheadBytes+valueOverheadBytes+5, estimateRowBytes([]any{[]byte("abcde")}))
	require.Equal(t, rowOverheadBytes+3*valueOverheadBytes, estimateRowBytes([]any{int64(1), true, 3.5}))
}

func TestPlanBatches(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name            string
		rows            [][]any
		numCols         int
		maxPlaceholders int
		maxBytes        int
		want            []batchSpan
	}{
		{
			name:    "empty",
			rows:    nil,
			numCols: 3,
			want:    nil,
		},
		{
			name:    "no columns",
			rows:    rowsOf(3, 1, 1),
			numCols: 0,
			want:    nil,
		},
		{
			name:            "single statement when everything fits",
			rows:            rowsOf(10, 2, 4),
			numCols:         2,
			maxPlaceholders: 65535,
			maxBytes:        2 << 20,
			want:            []batchSpan{{0, 10}},
		},
		{
			name:            "placeholder limit",
			rows:            rowsOf(10, 2, 4),
			numCols:         2,
			maxPlaceholders: 5, // 5/2 -> 2 rows per statement
			maxBytes:        2 << 20,
			want:            []batchSpan{{0, 2}, {2, 4}, {4, 6}, {6, 8}, {8, 10}},
		},
		{
			name:            "placeholder limit with remainder",
			rows:            rowsOf(7, 3, 4),
			numCols:         3,
			maxPlaceholders: 7, // 7/3 -> 2 rows per statement
			maxBytes:        2 << 20,
			want:            []batchSpan{{0, 2}, {2, 4}, {4, 6}, {6, 7}},
		},
		{
			name:            "placeholder limit below column count sends single rows",
			rows:            rowsOf(3, 4, 4),
			numCols:         4,
			maxPlaceholders: 2,
			maxBytes:        2 << 20,
			want:            []batchSpan{{0, 1}, {1, 2}, {2, 3}},
		},
		{
			name:            "byte limit",
			rows:            rowsOf(5, 1, 100), // 8+8+100 = 116 bytes per row
			numCols:         1,
			maxPlaceholders: 65535,
			maxBytes:        250,
			want:            []batchSpan{{0, 2}, {2, 4}, {4, 5}},
		},
		{
			name:            "byte limit exact boundary",
			rows:            rowsOf(4, 1, 100), // 116 bytes per row, 232 fits exactly
			numCols:         1,
			maxPlaceholders: 65535,
			maxBytes:        232,
			want:            []batchSpan{{0, 2}, {2, 4}},
		},
		{
			name:            "oversize single row is still sent alone",
			rows:            [][]any{{strings.Repeat("y", 5000)}, {strings.Repeat("y", 5000)}, {"small"}},
			numCols:         1,
			maxPlaceholders: 65535,
			maxBytes:        1000,
			want:            []batchSpan{{0, 1}, {1, 2}, {2, 3}},
		},
		{
			name:            "mid-batch oversize row flushes the current batch",
			rows:            [][]any{{"a"}, {"b"}, {strings.Repeat("y", 5000)}, {"c"}},
			numCols:         1,
			maxPlaceholders: 65535,
			maxBytes:        1000,
			want:            []batchSpan{{0, 2}, {2, 3}, {3, 4}},
		},
		{
			name:            "zero maxBytes falls back to the default",
			rows:            rowsOf(3, 1, 100),
			numCols:         1,
			maxPlaceholders: 65535,
			maxBytes:        0,
			want:            []batchSpan{{0, 3}},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got := planBatches(c.rows, c.numCols, c.maxPlaceholders, c.maxBytes)
			require.Equal(t, c.want, got)
			if c.numCols > 0 {
				requireSpansCoverAll(t, got, len(c.rows))
			}
		})
	}
}

// requireSpansCoverAll checks that spans are contiguous, ascending and cover
// every row exactly once.
func requireSpansCoverAll(t *testing.T, spans []batchSpan, rows int) {
	t.Helper()
	next := 0
	for _, sp := range spans {
		require.Equal(t, next, sp.from, "spans must be contiguous")
		require.Greater(t, sp.to, sp.from, "spans must not be empty")
		next = sp.to
	}
	require.Equal(t, rows, next, "spans must cover every row")
}

func TestPlanBatchesRespectsLimitsForRealisticBatch(t *testing.T) {
	t.Parallel()
	const numCols = 17
	rows := rowsOf(30000, numCols, 64)
	spans := planBatches(rows, numCols, defaultMaxPlaceholders, defaultMaxStatementBytes)
	require.Greater(t, len(spans), 1, "30000 rows of 17 columns must be split")

	var total int
	for _, sp := range spans {
		total += sp.to - sp.from
		require.LessOrEqual(t, (sp.to-sp.from)*numCols, defaultMaxPlaceholders, "placeholder limit")
		var bytes int
		for _, row := range rows[sp.from:sp.to] {
			bytes += estimateRowBytes(row)
		}
		if sp.to-sp.from > 1 {
			require.LessOrEqual(t, bytes, defaultMaxStatementBytes, "byte limit")
		}
	}
	require.Equal(t, len(rows), total)
	// 65535/17 = 3855 rows per statement, so 30000 rows need 8 statements.
	require.Len(t, spans, 8)
}
