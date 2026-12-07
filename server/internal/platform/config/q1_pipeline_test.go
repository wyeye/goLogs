package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The Q1 cold block-read pipeline keys (docs/perf-design.md §3 Q1, docs/
// architecture.md §9): defaults, overrides and validation.
func TestQueryPipelineDefaults(t *testing.T) {
	cfg := Default()
	require.Equal(t, 2, cfg.Query.InitialWindow, "query.initial_window default")
	require.Zero(t, cfg.Query.DecodeConcurrency, "query.decode_concurrency default = GOMAXPROCS")
	require.Equal(t, int64(64<<10), cfg.Query.CoalesceGapBytes.Bytes(), "query.coalesce_gap_bytes default")
	require.Zero(t, cfg.Query.HedgeAfter.D(), "query.hedge_after default = off")
}

// q1BaseConfig is the minimal valid document of the other config tests.
const q1BaseConfig = `
roles: all
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
s3:
  endpoint: "127.0.0.1:9000"
  bucket: "b"
http:
  console_tokens: ["test-console-token"]
`

// q1QueryYAML appends a query section (with the required cursor secret) to
// q1BaseConfig.
func q1QueryYAML(extra string) string {
	return q1BaseConfig + "query:\n  cursor_secret: \"0123456789abcdef\"\n" + extra
}

func TestQueryPipelineOverrides(t *testing.T) {
	cfg, err := Parse([]byte(q1QueryYAML(`  initial_window: 4
  decode_concurrency: 6
  coalesce_gap_bytes: "1MiB"
  hedge_after: 25ms
`)))
	require.NoError(t, err)
	require.Equal(t, 4, cfg.Query.InitialWindow)
	require.Equal(t, 6, cfg.Query.DecodeConcurrency)
	require.Equal(t, int64(1<<20), cfg.Query.CoalesceGapBytes.Bytes())
	require.Equal(t, int64(25_000_000), cfg.Query.HedgeAfter.D().Nanoseconds())
}

func TestQueryPipelineValidation(t *testing.T) {
	parse := func(yaml string) error {
		_, err := Parse([]byte(yaml))
		return err
	}
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{"initial_window zero", "  initial_window: 0\n", "query.initial_window: must be >= 1"},
		{"initial_window above concurrency", "  initial_window: 99\n", "query.initial_window (99) must not exceed query.concurrency"},
		{"decode_concurrency negative", "  decode_concurrency: -1\n", "query.decode_concurrency: must not be negative"},
		{"coalesce_gap zero", "  coalesce_gap_bytes: 0\n", "query.coalesce_gap_bytes: must be >= 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := parse(q1QueryYAML(tc.body))
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.want)
		})
	}
	require.NoError(t, parse(q1QueryYAML("")))
}
