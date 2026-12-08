package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBasePathDefaultsToRoot(t *testing.T) {
	cfg, err := Parse([]byte(minimalCollector))
	require.NoError(t, err)
	require.Empty(t, cfg.HTTP.BasePath)

	// A lone "/" is the root, not a prefix.
	cfg, err = Parse([]byte("http:\n  base_path: \"/\"\n" + minimalCollector))
	require.NoError(t, err)
	require.Empty(t, cfg.HTTP.BasePath)
}

func TestBasePathNormalizes(t *testing.T) {
	for raw, want := range map[string]string{
		"/gologs":         "/gologs",
		"/gologs/":        "/gologs",
		"gologs":          "/gologs",
		" /logs/gologs/ ": "/logs/gologs",
		"/gologs.v1":      "/gologs.v1",
		"/logs_v1/a~b":    "/logs_v1/a~b",
	} {
		cfg, err := Parse([]byte("http:\n  base_path: \"" + raw + "\"\n" + minimalCollector))
		require.NoErrorf(t, err, "base_path %q", raw)
		require.Equalf(t, want, cfg.HTTP.BasePath, "base_path %q", raw)
	}
}

func TestBasePathEnvOverride(t *testing.T) {
	t.Setenv(EnvHTTPBasePath, "/gologs/")
	cfg, err := Parse([]byte(minimalCollector))
	require.NoError(t, err)
	require.Equal(t, "/gologs", cfg.HTTP.BasePath)
}

func TestBasePathRejectsMalformedPrefixes(t *testing.T) {
	for _, raw := range []string{
		"/go logs",     // whitespace inside a segment
		"/gologs//x",   // empty segment
		"/gologs/../x", // traversal
		"/gologs/./x",  // dot segment
		"/gologs?x=1",  // query in the prefix
		"/gologs#frag", // fragment in the prefix
	} {
		_, err := Parse([]byte("http:\n  base_path: \"" + raw + "\"\n" + minimalCollector))
		require.Errorf(t, err, "base_path %q must be rejected", raw)
		require.Containsf(t, err.Error(), "http.base_path", "base_path %q", raw)
	}
}

func TestNormalizeBasePath(t *testing.T) {
	require.Equal(t, "", NormalizeBasePath(""))
	require.Equal(t, "", NormalizeBasePath("  "))
	require.Equal(t, "", NormalizeBasePath("/"))
	require.Equal(t, "/gologs", NormalizeBasePath("gologs"))
	require.Equal(t, "/gologs", NormalizeBasePath("/gologs/"))
	require.Equal(t, "/a/b", NormalizeBasePath("//a/b//"))
}
