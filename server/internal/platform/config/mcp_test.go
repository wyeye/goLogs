package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// mcpQueryDoc is minimalQuery with one valid MCP token.
const mcpQueryDoc = `
roles: [query]
http:
  console_tokens: ["console-token"]
mysql:
  dsn: "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
s3:
  endpoint: "127.0.0.1:9000"
  bucket: "golog"
query:
  cursor_secret: "0123456789abcdef0123456789abcdef"
  mcp:
    enabled: true
    max_result_bytes: 32768
    default_limit: 10
    rate_limit_per_min: 30
    allowed_origins: ["https://ui.example"]
    tokens:
      - name: agent-a
        token: "mcp-token-0123456789abcdef"
        apps: ["app-a"]
        services: ["svc-extra"]
`

func TestMCPDefaults(t *testing.T) {
	cfg := Default()
	require.False(t, cfg.Query.MCP.Enabled)
	require.Equal(t, DefaultMCPMaxResultBytes, cfg.Query.MCP.MaxResultBytes)
	require.Equal(t, DefaultMCPDefaultLimit, cfg.Query.MCP.DefaultLimit)
	require.Equal(t, DefaultMCPRateLimitPerMin, cfg.Query.MCP.RateLimitPerMin)
	require.Empty(t, cfg.Query.MCP.AllowedOrigins)
	require.Empty(t, cfg.Query.MCP.Tokens)
}

func TestMCPParse(t *testing.T) {
	cfg, err := Parse([]byte(mcpQueryDoc))
	require.NoError(t, err)
	require.True(t, cfg.Query.MCP.Enabled)
	require.Equal(t, 32768, cfg.Query.MCP.MaxResultBytes)
	require.Equal(t, 10, cfg.Query.MCP.DefaultLimit)
	require.Equal(t, 30, cfg.Query.MCP.RateLimitPerMin)
	require.Equal(t, []string{"https://ui.example"}, cfg.Query.MCP.AllowedOrigins)
	require.Len(t, cfg.Query.MCP.Tokens, 1)
	require.Equal(t, "agent-a", cfg.Query.MCP.Tokens[0].Name)
	require.Equal(t, []string{"app-a"}, cfg.Query.MCP.Tokens[0].Apps)
	require.Equal(t, []string{"svc-extra"}, cfg.Query.MCP.Tokens[0].Services)
}

func TestMCPTokenFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(path, []byte("# comment\nmcp-token-from-file-0123\n"), 0o600))
	doc := `
roles: [collector]
mysql:
  dsn: "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
query:
  mcp:
    enabled: true
    tokens:
      - name: from-file
        token_file: ` + path + `
        apps: ["*"]
`
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, "mcp-token-from-file-0123", cfg.Query.MCP.Tokens[0].Token)
}

func TestMCPValidation(t *testing.T) {
	valid := func() *Config {
		cfg, err := Parse([]byte(mcpQueryDoc))
		require.NoError(t, err)
		return cfg
	}
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{
			name:    "enabled without tokens",
			mutate:  func(c *Config) { c.Query.MCP.Tokens = nil },
			wantErr: "at least one token",
		},
		{
			name: "short token",
			mutate: func(c *Config) {
				c.Query.MCP.Tokens[0].Token = "short"
			},
			wantErr: "at least 16 characters",
		},
		{
			name: "placeholder token",
			mutate: func(c *Config) {
				c.Query.MCP.Tokens[0].Token = "mcp-token-change-me"
			},
			wantErr: "placeholder",
		},
		{
			name: "no scope",
			mutate: func(c *Config) {
				c.Query.MCP.Tokens[0].Apps = nil
				c.Query.MCP.Tokens[0].Services = nil
			},
			wantErr: "apps and services are both empty",
		},
		{
			name: "duplicate name",
			mutate: func(c *Config) {
				c.Query.MCP.Tokens = append(c.Query.MCP.Tokens, MCPToken{
					Name: "agent-a", Token: "another-token-0123456789", Apps: []string{"app-b"},
				})
			},
			wantErr: "duplicate token name",
		},
		{
			name: "duplicate token value",
			mutate: func(c *Config) {
				c.Query.MCP.Tokens = append(c.Query.MCP.Tokens, MCPToken{
					Name: "agent-b", Token: c.Query.MCP.Tokens[0].Token, Apps: []string{"app-b"},
				})
			},
			wantErr: "duplicate token value",
		},
		{
			name: "both token and token file",
			mutate: func(c *Config) {
				c.Query.MCP.Tokens[0].TokenFile = "/tmp/token"
			},
			wantErr: "set only one of token and token_file",
		},
		{
			name:    "negative result cap",
			mutate:  func(c *Config) { c.Query.MCP.MaxResultBytes = -1 },
			wantErr: "max_result_bytes",
		},
		{
			name:    "tiny result cap",
			mutate:  func(c *Config) { c.Query.MCP.MaxResultBytes = 100 },
			wantErr: ">= 1024",
		},
		{
			name:    "default limit too large",
			mutate:  func(c *Config) { c.Query.MCP.DefaultLimit = 5000 },
			wantErr: "default_limit",
		},
		{
			name:    "default limit zero",
			mutate:  func(c *Config) { c.Query.MCP.DefaultLimit = 0 },
			wantErr: "must be in [1,1000]",
		},
		{
			name:    "default limit above query max limit",
			mutate:  func(c *Config) { c.Query.MaxLimit = 5 },
			wantErr: "must not exceed query.max_limit",
		},
		{
			name: "placeholder replace-with token",
			mutate: func(c *Config) {
				c.Query.MCP.Tokens[0].Token = "replace-with-a-real-16+-char-token"
			},
			wantErr: "query.mcp.tokens[0].token",
		},
		{
			name:    "negative rate limit",
			mutate:  func(c *Config) { c.Query.MCP.RateLimitPerMin = -1 },
			wantErr: "rate_limit_per_min",
		},
		{
			name:    "wildcard origin",
			mutate:  func(c *Config) { c.Query.MCP.AllowedOrigins = []string{"*"} },
			wantErr: "allowed_origins",
		},
		{
			name:    "origin with path",
			mutate:  func(c *Config) { c.Query.MCP.AllowedOrigins = []string{"https://ui.example/mcp"} },
			wantErr: "not a URL with a path",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid()
			tc.mutate(cfg)
			err := cfg.Validate()
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestMCPValidationAuthDisabledNeedsNoToken(t *testing.T) {
	cfg, err := Parse([]byte(mcpQueryDoc))
	require.NoError(t, err)
	cfg.Dev = true
	cfg.Query.MCP.Tokens = nil
	cfg.HTTP.AuthDisabled = true
	require.NoError(t, cfg.Validate())
}

func TestMCPTokenRedacted(t *testing.T) {
	cfg, err := Parse([]byte(mcpQueryDoc))
	require.NoError(t, err)
	red := cfg.Redacted()
	require.Equal(t, RedactedString, red.Query.MCP.Tokens[0].Token)
	require.Equal(t, "agent-a", red.Query.MCP.Tokens[0].Name)
	require.Equal(t, []string{"app-a"}, red.Query.MCP.Tokens[0].Apps)
	require.Equal(t, "mcp-token-0123456789abcdef", cfg.Query.MCP.Tokens[0].Token,
		"redaction must not mutate the original")
	require.NotContains(t, red.String(), "mcp-token-0123456789abcdef")
}

func TestMCPInsecureWarnings(t *testing.T) {
	// Validate already rejects a placeholder token; the warning additionally
	// covers a Config built programmatically without Validate.
	cfg := Default()
	cfg.Query.MCP.Tokens = []MCPToken{{Name: "legacy", Token: "mcp-token-change-me-0000", Apps: []string{"*"}}}
	found := false
	for _, w := range cfg.InsecureWarnings() {
		if w == "query.mcp.tokens still contains the example placeholder token; generate a real token" {
			found = true
		}
	}
	require.True(t, found)
}
