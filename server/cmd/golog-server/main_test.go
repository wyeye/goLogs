package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/config"
)

// writeConfig writes a minimal valid config file and returns its path.
func writeConfig(t *testing.T, doc string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "golog.yaml")
	require.NoError(t, os.WriteFile(path, []byte(doc), 0o600))
	return path
}

// validDoc is a minimal collector config (no S3 or query API needed).
const validDoc = `
roles: [collector]
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
`

func runCLI(args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestVersionFlag(t *testing.T) {
	code, stdout, _ := runCLI("--version")
	require.Equal(t, 0, code)
	require.Contains(t, stdout, "golog-server "+version)
	require.Contains(t, stdout, "go")
}

func TestHelpFlag(t *testing.T) {
	code, stdout, _ := runCLI("--help")
	require.Equal(t, 0, code)
	require.Contains(t, stdout, "config-check")
	require.Contains(t, stdout, "--auto-migrate")
}

func TestUnknownCommand(t *testing.T) {
	code, _, stderr := runCLI("frobnicate")
	require.Equal(t, 2, code)
	require.Contains(t, stderr, "unknown command")
}

func TestConfigCheckValid(t *testing.T) {
	path := writeConfig(t, validDoc)
	code, stdout, stderr := runCLI("config-check", "--config", path)
	require.Equal(t, 0, code, stderr)
	require.Contains(t, stdout, "is valid")
	require.Contains(t, stdout, "roles:")
	require.NotContains(t, stdout, "u:p@", "the DSN password must be redacted")
	require.Contains(t, stdout, "***redacted***")
}

func TestRolesOverrideSuppliesMissingRoles(t *testing.T) {
	path := writeConfig(t, `
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
`)
	code, _, stderr := runCLI("config-check", "--config", path)
	require.Equal(t, 1, code, "without --roles the missing roles list is fatal")
	require.Contains(t, stderr, "roles")

	code, stdout, stderr := runCLI("config-check", "--config", path, "--roles", "collector")
	require.Equal(t, 0, code, stderr)
	require.Contains(t, stdout, "collector")
}

func TestConfigCheckInvalid(t *testing.T) {
	path := writeConfig(t, "roles: [nope]\nmysql:\n  dsn: x\nredis:\n  addrs: ['a:1']\n")
	code, _, stderr := runCLI("config-check", "--config", path)
	require.Equal(t, 1, code)
	require.Contains(t, stderr, "unknown role")
}

func TestConfigCheckMissingFile(t *testing.T) {
	code, _, stderr := runCLI("config-check", "--config", filepath.Join(t.TempDir(), "absent.yaml"))
	require.Equal(t, 1, code)
	require.Contains(t, stderr, "read")
}

func TestRolesOverrideValidated(t *testing.T) {
	path := writeConfig(t, validDoc)
	// "query" needs S3, console tokens and a cursor secret: the override must be
	// validated, not silently accepted.
	code, _, stderr := runCLI("config-check", "--config", path, "--roles", "query")
	require.Equal(t, 1, code)
	require.Contains(t, stderr, "query.cursor_secret")

	code, _, stderr = runCLI("config-check", "--config", path, "--roles", "collector,garbage")
	require.Equal(t, 2, code)
	require.Contains(t, stderr, "unknown role")
}

func TestUnexpectedPositionalArguments(t *testing.T) {
	code, _, stderr := runCLI("--version", "extra")
	require.Equal(t, 2, code)
	require.Contains(t, stderr, "unexpected positional")
}

func TestStartRejectsInvalidConfig(t *testing.T) {
	path := writeConfig(t, "roles: [collector]\nmysql:\n  dsn: ''\nredis:\n  addrs: []\n")
	code, _, stderr := runCLI("--config", path)
	require.Equal(t, 1, code)
	require.Contains(t, stderr, "invalid configuration")
	require.Contains(t, stderr, "mysql.dsn")
}

func TestStartRejectsInvalidTLSKeyPair(t *testing.T) {
	// The certificate is loaded synchronously before middleware/roles start, so
	// an invalid path fails Start itself (no "started" log followed by an async
	// exit). No database/Redis connection is attempted first.
	doc := validDoc + `
http:
  tls_cert: /nonexistent/golog-cert.pem
  tls_key: /nonexistent/golog-key.pem
`
	cfg, err := config.Parse([]byte(doc))
	require.NoError(t, err)

	_, err = Start(context.Background(), cfg, Options{LogOutput: loggerForTests()})
	require.Error(t, err)
	require.Contains(t, err.Error(), "load TLS key pair")
	require.Contains(t, err.Error(), "/nonexistent/golog-cert.pem")
}

func TestParseFlags(t *testing.T) {
	opts, err := parseFlags([]string{"--config", "/tmp/x.yaml", "--roles", "all", "--auto-migrate"}, &strings.Builder{})
	require.NoError(t, err)
	require.Equal(t, "/tmp/x.yaml", opts.configPath)
	require.Equal(t, "all", opts.roles)
	require.True(t, opts.autoMigrate)
}

// database.ddl_dsn is only used lazily (hourly), so config-check must catch a
// malformed value up front, without echoing its password.
func TestConfigCheckRejectsMalformedDDLDSN(t *testing.T) {
	doc := validDoc + `
database:
  ddl_dsn: "ddl:s3cr3t-ddl-pw@tcp(127.0.0.1:3306)db"
`
	code, stdout, stderr := runCLI("config-check", "--config", writeConfig(t, doc))
	require.Equal(t, 1, code, stderr)
	require.Contains(t, stderr, "database.ddl_dsn")
	require.NotContains(t, stdout+stderr, "s3cr3t-ddl-pw")
}

func TestConfigCheckAcceptsDDLDSNAndRedactsIt(t *testing.T) {
	doc := validDoc + `
database:
  ddl_dsn: "ddl:s3cr3t-ddl-pw@tcp(127.0.0.1:3306)/db"
`
	code, stdout, stderr := runCLI("config-check", "--config", writeConfig(t, doc))
	require.Equal(t, 0, code, stderr)
	require.Contains(t, stdout, "ddl_dsn: ddl:***redacted***@tcp(127.0.0.1:3306)/db")
	require.NotContains(t, stdout, "s3cr3t-ddl-pw")
}
