package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestF2FooterDefaults pins the F2 defaults of the layered footer cache, the
// background prewarmer and the (off by default) disk L2 (docs/perf-design.md §2 F2).
func TestF2FooterDefaults(t *testing.T) {
	cfg := Default()
	require.Equal(t, Size(128<<20), cfg.Query.FooterIndexCacheBytes)
	require.Equal(t, Duration(6*time.Hour), cfg.Query.FooterWarmWindow)
	require.Equal(t, 4, cfg.Query.FooterWarmConcurrency)
	require.Equal(t, Duration(60*time.Second), cfg.Query.FooterWarmInterval)
	require.Empty(t, cfg.Query.FooterDiskCacheDir, "the disk L2 is off by default")
	require.Equal(t, Size(2<<30), cfg.Query.FooterDiskCacheBytes)
	require.Equal(t, Size(256<<20), cfg.Query.FooterCacheBytes, "the summary tier keeps its budget")
}

// TestF2FooterValidation covers the new keys' validation rules.
func TestF2FooterValidation(t *testing.T) {
	base := func() *Config {
		dir := t.TempDir()
		path := filepath.Join(dir, "golog.yaml")
		require.NoError(t, os.WriteFile(path, []byte(minimalQuery), 0o600))
		c, err := Load(path)
		require.NoError(t, err)
		return c
	}
	require.NoError(t, base().Validate())

	cases := map[string]func(*Config){
		"negative index budget":   func(c *Config) { c.Query.FooterIndexCacheBytes = -1 },
		"negative warm window":    func(c *Config) { c.Query.FooterWarmWindow = -1 },
		"zero warm concurrency":   func(c *Config) { c.Query.FooterWarmConcurrency = 0 },
		"negative warm interval":  func(c *Config) { c.Query.FooterWarmInterval = -1 },
		"negative disk budget":    func(c *Config) { c.Query.FooterDiskCacheBytes = -1 },
		"disk dir without budget": func(c *Config) { c.Query.FooterDiskCacheDir = "/tmp/x"; c.Query.FooterDiskCacheBytes = 0 },
		"zero warm interval":      func(c *Config) { c.Query.FooterWarmInterval = 0 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := base()
			mutate(c)
			require.Error(t, c.Validate())
		})
	}

	// The prewarmer can be disabled without disabling the cache.
	c := base()
	c.Query.FooterWarmWindow = 0
	c.Query.FooterWarmConcurrency = 0
	c.Query.FooterWarmInterval = 0
	require.NoError(t, c.Validate(), "window 0 disables the prewarmer, so its knobs are free")
}
