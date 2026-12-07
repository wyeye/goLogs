package objstore

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestS3IdleConnPoolSizing pins Q2 (docs/perf-design.md §3): the idle connection
// pool is configurable, an unset config keeps the historical 100/64 values, and
// the total pool is raised to the per-host limit so the process-wide cold-read
// gate is never throttled by a smaller MaxIdleConns.
func TestS3IdleConnPoolSizing(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		in          Config
		wantPerHost int
		wantTotal   int
	}{
		{"defaults", Config{}, defaultMaxIdleConnsPerHost, defaultMaxIdleConns},
		{"per host only", Config{MaxIdleConnsPerHost: 200}, 200, 200},
		{"both set", Config{MaxIdleConnsPerHost: 128, MaxIdleConns: 512}, 128, 512},
		{"negative means unset", Config{MaxIdleConnsPerHost: -1, MaxIdleConns: -2}, defaultMaxIdleConnsPerHost, defaultMaxIdleConns},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.in.withDefaults()
			require.Equal(t, tc.wantPerHost, cfg.MaxIdleConnsPerHost)
			require.Equal(t, tc.wantTotal, cfg.MaxIdleConns)

			tr, err := newTransport(cfg)
			require.NoError(t, err)
			require.Equal(t, tc.wantPerHost, tr.MaxIdleConnsPerHost)
			require.Equal(t, tc.wantTotal, tr.MaxIdleConns)
		})
	}
}
