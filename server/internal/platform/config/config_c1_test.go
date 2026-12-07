package config

// Tests of the C1 compaction-pool configuration and of the S3 multipart upload
// layout (docs/perf-design.md §4).

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// defaultCollectorConfig is a valid collector configuration (the validation
// fixture of the C1 tests).
func defaultCollectorConfig() Config {
	cfg := Default()
	cfg.Roles = Roles{RoleCollector}
	cfg.Node.ID = "test-node"
	cfg.MySQL.DSN = "golog:x@tcp(127.0.0.1:3306)/golog"
	return cfg
}

// TestC1CompactorDefaults pins the documented defaults of the merge pipeline.
func TestC1CompactorDefaults(t *testing.T) {
	cfg, err := Parse([]byte(minimalCollector))
	require.NoError(t, err)
	require.Equal(t, 2, cfg.Compactor.Workers)
	require.Equal(t, 3, cfg.Compactor.ReadAhead)
	require.Equal(t, 4, cfg.Compactor.ReadConcurrency)
	require.Equal(t, int64(16<<20), cfg.Compactor.WholeReadMaxBytes.Bytes())
	require.Equal(t, int64(256<<20), cfg.Compactor.MaxInflightRawBytes.Bytes())
	require.Equal(t, int64(16<<20), cfg.S3.UploadPartSize.Bytes())
	require.Equal(t, 4, cfg.S3.UploadConcurrency)
}

// TestC1CompactorConfigParses checks that every new key is accepted and reaches
// the struct.
func TestC1CompactorConfigParses(t *testing.T) {
	cfg, err := Parse([]byte(minimalCollector + `
compactor:
  workers: 6
  read_ahead: 8
  read_concurrency: 2
  whole_read_max_bytes: "4MiB"
  max_inflight_raw_bytes: "512MiB"
s3:
  endpoint: "127.0.0.1:9000"
  bucket: "golog"
  upload_part_size: "32MiB"
  upload_concurrency: 8
`))
	require.NoError(t, err)
	require.Equal(t, 6, cfg.Compactor.Workers)
	require.Equal(t, 8, cfg.Compactor.ReadAhead)
	require.Equal(t, 2, cfg.Compactor.ReadConcurrency)
	require.Equal(t, int64(4<<20), cfg.Compactor.WholeReadMaxBytes.Bytes())
	require.Equal(t, int64(512<<20), cfg.Compactor.MaxInflightRawBytes.Bytes())
	require.Equal(t, int64(32<<20), cfg.S3.UploadPartSize.Bytes())
	require.Equal(t, 8, cfg.S3.UploadConcurrency)
}

// TestC1CompactorValidation checks the bounds of the new knobs.
func TestC1CompactorValidation(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Config)
		wantSub string
	}{
		{"no workers", func(c *Config) { c.Compactor.Workers = 0 }, "compactor.workers"},
		{"no read ahead", func(c *Config) { c.Compactor.ReadAhead = 0 }, "compactor.read_ahead"},
		{"no read concurrency", func(c *Config) { c.Compactor.ReadConcurrency = 0 }, "compactor.read_concurrency"},
		{"negative whole read", func(c *Config) { c.Compactor.WholeReadMaxBytes = -1 }, "compactor.whole_read_max_bytes"},
		{"negative inflight", func(c *Config) { c.Compactor.MaxInflightRawBytes = -1 }, "compactor.max_inflight_raw_bytes"},
		{"tiny upload part", func(c *Config) { c.S3.UploadPartSize = Size(1 << 20) }, "s3.upload_part_size"},
		{"negative upload concurrency", func(c *Config) { c.S3.UploadConcurrency = -1 }, "s3.upload_concurrency"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Default()
			cfg.Roles = Roles{RoleCollector}
			cfg.MySQL.DSN = "golog:x@tcp(127.0.0.1:3306)/golog"
			tc.mutate(&cfg)
			err := cfg.Validate()
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantSub)
		})
	}
}

// TestC1CompactorValidationAllowsZeroUploadPartSize: 0 means "the 16MiB default"
// and must stay valid.
func TestC1CompactorValidationAllowsZeroUploadPartSize(t *testing.T) {
	cfg := defaultCollectorConfig()
	cfg.S3.UploadPartSize = 0
	cfg.S3.UploadConcurrency = 0
	require.NoError(t, cfg.Validate())
}
