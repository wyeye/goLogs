package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// minimalCollector is a valid collector-only document (no S3 needed).
const minimalCollector = `
roles: [collector]
mysql:
  dsn: "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
`

// minimalQuery is a valid query-only document.
const minimalQuery = `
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
  access_key: "AKIASTRONGKEY"
  secret_key: "s3-secret"
query:
  cursor_secret: "0123456789abcdef0123456789abcdef"
`

// minimalQueryQueryBudgets is minimalQuery with the read-path budget keys set.
const minimalQueryQueryBudgets = `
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
  max_lookup_footer_reads: 8
  max_spans_per_trace: 1000
  max_by_trace_spans: 2000
  max_keyword_scan_rows: 500
`

// minimalQueryStreamSettings sets the Live Tail safety valves of the query
// section.
const minimalQueryStreamSettings = minimalCollector + `
query:
  stream_write_timeout: 5s
  max_streams: 7
`

func TestParseDefaults(t *testing.T) {
	cfg, err := Parse([]byte(minimalCollector))
	require.NoError(t, err)

	require.Equal(t, Roles{RoleCollector}, cfg.Roles)
	require.Equal(t, ":8080", cfg.HTTP.Listen)
	require.Equal(t, 10*time.Second, cfg.HTTP.ReadHeaderTimeout.D())
	require.Equal(t, 30*time.Second, cfg.HTTP.ReadTimeout.D())
	require.Zero(t, cfg.HTTP.WriteTimeout.D(), "SSE needs write_timeout 0 by default")
	require.Equal(t, 30*time.Second, cfg.HTTP.ShutdownTimeout.D())

	require.Equal(t, "mysql", cfg.MySQL.Dialect)
	require.Equal(t, 32, cfg.MySQL.MaxOpenConns)
	require.Equal(t, 16, cfg.MySQL.MaxIdleConns)
	require.Equal(t, 30*time.Minute, cfg.MySQL.ConnMaxLifetime.D())

	require.Equal(t, "golog:", cfg.Redis.Prefix)
	require.Equal(t, 64, cfg.Redis.PoolSize)

	require.Equal(t, 16, cfg.Buffer.Partitions)
	require.Equal(t, []string{"chunker", "indexer"}, cfg.Buffer.Groups)
	require.Equal(t, time.Minute, cfg.Buffer.TrimInterval.D())
	require.Equal(t, "none", cfg.Buffer.Compression, "R1 compression is off by default")
	require.Equal(t, 4096, cfg.Buffer.CompressMinBytes)
	require.Equal(t, 1, cfg.Buffer.ZstdLevel)
	// The emergency hard cap is derived from the backpressure threshold so
	// backpressure always fires first (R1-012).
	require.Equal(t, int64(100000), cfg.Buffer.MaxLenApprox)
	require.False(t, cfg.Buffer.HotSplit, "R2 hot-stream split is off by default")
	require.Zero(t, cfg.Buffer.HotMaxLenApprox, "0 = same cap as the full stream")
	require.Empty(t, cfg.HTTP.MetricsToken, "/metrics is open by default")
	require.Equal(t, "Asia/Shanghai", cfg.BucketTZ)

	require.Equal(t, 15, cfg.Retention.HotDays)
	require.Equal(t, 180, cfg.Retention.ColdDays)
	require.Equal(t, "WARN", cfg.Retention.HotMinLevel)
	require.Equal(t, time.Hour, cfg.Retention.JanitorInterval.D())
	require.Equal(t, 3, cfg.Retention.DDLLookaheadDays)

	require.Equal(t, int64(4<<20), cfg.Ingest.Limits.MaxCompressedBytes)
	require.Equal(t, int64(16<<20), cfg.Ingest.Limits.MaxDecompressedBytes)
	require.Equal(t, 5000, cfg.Ingest.Limits.MaxRecordsPerBatch)
	require.Equal(t, time.Duration(5*time.Minute), cfg.Ingest.Limits.TsFutureSkew.D())
	require.Equal(t, time.Duration(24*time.Hour), cfg.Ingest.Limits.TsPastSkew.D())
	require.Equal(t, 50000, cfg.Ingest.MaxPartitionLen)
	require.Equal(t, 500, cfg.Ingest.MaxServicesPerApp)
	require.Equal(t, int64(256<<20), cfg.Ingest.MaxInflightBytes.Bytes())
	require.Equal(t, true, cfg.Ingest.TailEnabled)
	require.Equal(t, true, cfg.Ingest.QuotaEnabled)
	require.Equal(t, true, cfg.Ingest.BackpressureEnabled)
	require.Equal(t, 0.85, cfg.Ingest.BackpressureMemoryRatio)
	// R2 group commit is off by default; its byte target defaults to the entry
	// target so a merged entry is never larger than an ordinary one.
	require.Zero(t, cfg.Ingest.GroupCommitWindow.D())
	require.Equal(t, cfg.Ingest.EntryTargetBytes, cfg.Ingest.GroupCommitMaxBytes)

	require.Equal(t, int64(64<<20), cfg.Chunker.SegmentTargetRawBytes.Bytes())
	require.Equal(t, 5*time.Minute, cfg.Chunker.SegmentMaxAge.D())
	require.Equal(t, int64(1<<20), cfg.Chunker.BlockRawBytes.Bytes())
	require.Equal(t, 2000, cfg.Indexer.BatchRows)
	require.Equal(t, 2, cfg.Compactor.MinSegments)
	require.Equal(t, 5*time.Minute, cfg.Compactor.Interval.D())
	require.Equal(t, int64(256<<20), cfg.Compactor.MaxMergedRawBytes.Bytes())

	require.Equal(t, 30*time.Second, cfg.Query.Timeout.D())
	require.Equal(t, int64(5<<30), cfg.Query.ScanBudgetBytes.Bytes())
	require.Equal(t, 5000, cfg.Query.ScanBudgetSegments)
	require.Equal(t, 15*time.Minute, cfg.Query.CursorTTL.D())
	require.Equal(t, 7*24*time.Hour, cfg.Query.Window.TraceList.D())
	require.Equal(t, 31*24*time.Hour, cfg.Query.Window.Stats.D())
	require.Equal(t, 5*time.Minute, cfg.Query.Window.Context.D())

	require.Equal(t, "info", cfg.Logging.Level)
	require.False(t, cfg.Logging.JSON)

	// The node id defaults to hostname-pid.
	require.NotEmpty(t, cfg.Node.ID)
	require.Contains(t, cfg.Node.ID, "-")
}

// TestExampleConfigParses keeps deploy/golog.example.yaml a valid, strictly
// decoded configuration: the file is the operator-facing documentation of every
// key, so a renamed or misspelled key (the decoder rejects unknown keys) must fail
// here instead of in production.
func TestExampleConfigParses(t *testing.T) {
	b, err := os.ReadFile("../../../../deploy/golog.example.yaml")
	if err != nil {
		t.Skip("deploy/golog.example.yaml not found")
	}
	// The shipped example deliberately contains no usable secrets: every
	// credential is a mandatory ${ENV} reference.
	t.Setenv("GOLOG_MYSQL_DSN", "golog:strong-db-pass@tcp(127.0.0.1:13306)/golog?parseTime=false")
	t.Setenv("GOLOG_S3_ACCESS_KEY", "AKIASTRONGKEY123")
	t.Setenv("GOLOG_S3_SECRET_KEY", "s3-strong-secret-value")
	t.Setenv("GOLOG_CONSOLE_TOKENS", "console-token-0123456789abcdef")
	t.Setenv("GOLOG_CURSOR_SECRET", "cursor-secret-0123456789abcdef")
	t.Setenv("GOLOG_HTTP_METRICS_TOKEN", "metrics-token-0123456789")
	cfg, err := Parse(b)
	require.NoError(t, err)
	// R2 keys of the example: documented but defaulted to the safe value.
	require.False(t, cfg.Buffer.HotSplit)
	require.Zero(t, cfg.Buffer.HotMaxLenApprox)
	require.Zero(t, cfg.Ingest.GroupCommitWindow.D())
	require.Equal(t, cfg.Ingest.EntryTargetBytes, cfg.Ingest.GroupCommitMaxBytes,
		"group_commit_max_bytes: 0 in the example means entry_target_bytes")
}

func TestParseStrictUnknownField(t *testing.T) {
	doc := minimalCollector + "\nbogus_section:\n  x: 1\n"
	_, err := Parse([]byte(doc))
	require.Error(t, err)
	require.Contains(t, err.Error(), "bogus_section")
}

func TestParseStrictUnknownNestedField(t *testing.T) {
	doc := minimalCollector + "\nhttp:\n  listen: \":9090\"\n  listen_typo: true\n"
	_, err := Parse([]byte(doc))
	require.Error(t, err)
	require.Contains(t, err.Error(), "listen_typo")
}

func TestParseRolesForms(t *testing.T) {
	base := `
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
s3:
  endpoint: "127.0.0.1:9000"
  bucket: "b"
http:
  console_tokens: ["test-console-token"]
query:
  cursor_secret: "0123456789abcdef"
`
	cases := []struct {
		name string
		doc  string
		want Roles
	}{
		{"all scalar", "roles: all\n" + base, Roles(AllRoles())},
		{"comma scalar", "roles: collector,chunker\n" + base, Roles{RoleCollector, RoleChunker}},
		{"sequence", "roles: [query, collector]\n" + base, Roles{RoleCollector, RoleQuery}},
		{"duplicates", "roles: [collector, collector, COLLECTOR]\n" + base, Roles{RoleCollector}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Parse([]byte(tc.doc))
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.Roles)
		})
	}
}

func TestParseRolesUnknown(t *testing.T) {
	_, err := Parse([]byte(`
roles: [collector, nope]
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
`))
	require.Error(t, err)
	require.Contains(t, err.Error(), `unknown role "nope"`)
}

func TestParseRolesEmpty(t *testing.T) {
	_, err := Parse([]byte(`
roles: []
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "roles")
}

func TestEnvExpansion(t *testing.T) {
	t.Setenv("GOLOG_TEST_DB_USER", "alice")
	t.Setenv("GOLOG_TEST_DB_PASS", "s3cr3t")
	t.Setenv("GOLOG_TEST_HOST", "db.internal")
	t.Setenv("GOLOG_TEST_PORT", "13306")
	doc := `
roles: collector
mysql:
  dsn: "${GOLOG_TEST_DB_USER}:${GOLOG_TEST_DB_PASS}@tcp(${GOLOG_TEST_HOST}:${GOLOG_TEST_PORT})/golog"
  max_open_conns: ${GOLOG_TEST_PORT:-32}
redis:
  addrs: ["${GOLOG_TEST_HOST}:16379"]
  password: "${GOLOG_TEST_UNSET:-fallback}"
  prefix: "golog:${GOLOG_TEST_DB_USER}:"
bucket_tz: "${GOLOG_TEST_TZ:-Asia/Shanghai}"
`
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, "alice:s3cr3t@tcp(db.internal:13306)/golog", cfg.MySQL.DSN)
	require.Equal(t, 13306, cfg.MySQL.MaxOpenConns)
	require.Equal(t, []string{"db.internal:16379"}, cfg.Redis.Addrs)
	require.Equal(t, "fallback", cfg.Redis.Password)
	require.Equal(t, "golog:alice:", cfg.Redis.Prefix)
	require.Equal(t, "Asia/Shanghai", cfg.BucketTZ)
}

func TestEnvExpansionMissingVariable(t *testing.T) {
	os.Unsetenv("GOLOG_TEST_DEFINITELY_UNSET")
	_, err := Parse([]byte(`
roles: collector
mysql:
  dsn: "${GOLOG_TEST_DEFINITELY_UNSET}"
redis:
  addrs: ["127.0.0.1:6379"]
`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "GOLOG_TEST_DEFINITELY_UNSET")
}

func TestEnvOverridePrecedence(t *testing.T) {
	t.Setenv("GOLOG_MYSQL_DSN", "env-user:env-pass@tcp(envhost:3306)/envdb")
	t.Setenv("GOLOG_REDIS_PASSWORD", "env-redis-pass")
	t.Setenv("GOLOG_S3_ACCESS_KEY", "env-access")
	t.Setenv("GOLOG_S3_SECRET_KEY", "env-secret")
	t.Setenv("GOLOG_CONSOLE_TOKENS", "from-env-token-1, from-env-token-2")
	t.Setenv("GOLOG_CURSOR_SECRET", "env-cursor-secret-0123456789")
	t.Setenv("GOLOG_NODE_ID", "node-from-env")
	t.Setenv("GOLOG_LOG_LEVEL", "debug")

	doc := `
roles: [query]
http:
  console_tokens: ["from-file-token"]
mysql:
  dsn: "file-user:file-pass@tcp(filehost:3306)/filedb"
redis:
  addrs: ["127.0.0.1:6379"]
  password: "file-redis-pass"
s3:
  endpoint: "127.0.0.1:9000"
  bucket: "b"
  access_key: "file-access"
  secret_key: "file-secret"
query:
  cursor_secret: "file-cursor-secret-0123456789"
logging:
  level: error
`
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, "env-user:env-pass@tcp(envhost:3306)/envdb", cfg.MySQL.DSN)
	require.Equal(t, "env-redis-pass", cfg.Redis.Password)
	require.Equal(t, "env-access", cfg.S3.AccessKey)
	require.Equal(t, "env-secret", cfg.S3.SecretKey)
	require.Equal(t, []string{"from-env-token-1", "from-env-token-2"}, cfg.HTTP.ConsoleTokens)
	require.Equal(t, "env-cursor-secret-0123456789", cfg.Query.CursorSecret)
	require.Equal(t, "node-from-env", cfg.Node.ID)
	require.Equal(t, "debug", cfg.Logging.Level)
}

func TestConsoleTokensFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tokens.txt")
	require.NoError(t, os.WriteFile(path, []byte("\n# comment\nfile-token-1\n  file-token-2  \n"), 0o600))
	doc := fmt.Sprintf(`
roles: [query]
http:
  console_tokens: ["inline-token"]
  console_tokens_file: %q
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
s3:
  endpoint: "127.0.0.1:9000"
  bucket: "b"
query:
  cursor_secret: "0123456789abcdef"
`, path)
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, []string{"inline-token", "file-token-1", "file-token-2"}, cfg.HTTP.ConsoleTokens)
}

func TestConsoleTokensFileMissing(t *testing.T) {
	doc := `
roles: [collector]
http:
  console_tokens_file: "/does/not/exist/tokens.txt"
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
`
	_, err := Parse([]byte(doc))
	require.Error(t, err)
	require.Contains(t, err.Error(), "console_tokens_file")
}

func TestValidationErrors(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Config)
		wantSub string
	}{
		{
			name:    "missing dsn",
			mutate:  func(c *Config) { c.MySQL.DSN = "" },
			wantSub: "mysql.dsn",
		},
		{
			name:    "bad dialect",
			mutate:  func(c *Config) { c.MySQL.Dialect = "oracle" },
			wantSub: "mysql.dialect",
		},
		{
			name:    "no redis",
			mutate:  func(c *Config) { c.Redis.Addrs = nil },
			wantSub: "redis.addrs",
		},
		{
			name:    "bad bucket tz",
			mutate:  func(c *Config) { c.BucketTZ = "Mars/Olympus" },
			wantSub: "bucket_tz",
		},
		{
			name:    "hot days zero",
			mutate:  func(c *Config) { c.Retention.HotDays = 0 },
			wantSub: "retention.hot_days",
		},
		{
			name:    "cold below hot",
			mutate:  func(c *Config) { c.Retention.ColdDays = 3; c.Retention.HotDays = 15 },
			wantSub: "retention.cold_days",
		},
		{
			name:    "bad hot level",
			mutate:  func(c *Config) { c.Retention.HotMinLevel = "LOUD" },
			wantSub: "retention.hot_min_level",
		},
		{
			name:    "bad log level",
			mutate:  func(c *Config) { c.Logging.Level = "verbose" },
			wantSub: "logging.level",
		},
		{
			name:    "partitions zero",
			mutate:  func(c *Config) { c.Buffer.Partitions = 0 },
			wantSub: "buffer.partitions",
		},
		{
			name: "missing chunker consumer group",
			mutate: func(c *Config) {
				c.Roles = Roles{RoleChunker}
				c.Buffer.Groups = []string{"indexer"}
			},
			wantSub: `must contain "chunker"`,
		},
		{
			name: "missing indexer consumer group",
			mutate: func(c *Config) {
				c.Roles = Roles{RoleIndexer}
				c.Buffer.Groups = []string{"chunker"}
			},
			wantSub: `must contain "indexer"`,
		},
		{
			name:    "duplicate groups",
			mutate:  func(c *Config) { c.Buffer.Groups = []string{"chunker", "chunker"} },
			wantSub: "buffer.groups",
		},
		{
			name:    "bad buffer compression",
			mutate:  func(c *Config) { c.Buffer.Compression = "lz4" },
			wantSub: "buffer.compression",
		},
		{
			name:    "negative compress threshold",
			mutate:  func(c *Config) { c.Buffer.CompressMinBytes = -1 },
			wantSub: "buffer.compress_min_bytes",
		},
		{
			name:    "zstd level too high",
			mutate:  func(c *Config) { c.Buffer.ZstdLevel = 10 },
			wantSub: "buffer.zstd_level",
		},
		{
			name: "hot split without the indexer group",
			mutate: func(c *Config) {
				c.Buffer.HotSplit = true
				c.Buffer.Groups = []string{"chunker"}
			},
			wantSub: `requires the "indexer" consumer group`,
		},
		{
			name:    "negative hot stream cap",
			mutate:  func(c *Config) { c.Buffer.HotMaxLenApprox = -1 },
			wantSub: "buffer.hot_max_len_approx",
		},
		{
			name: "hot stream cap above the full stream cap",
			mutate: func(c *Config) {
				c.Buffer.MaxLenApprox = 1000
				c.Buffer.HotMaxLenApprox = 1001
			},
			wantSub: "buffer.hot_max_len_approx",
		},
		{
			name:    "group commit window too large",
			mutate:  func(c *Config) { c.Ingest.GroupCommitWindow = Duration(51 * time.Millisecond) },
			wantSub: "ingest.group_commit_window",
		},
		{
			name:    "negative group commit window",
			mutate:  func(c *Config) { c.Ingest.GroupCommitWindow = Duration(-1) },
			wantSub: "ingest.group_commit_window",
		},
		{
			name:    "group commit target above the entry limit",
			mutate:  func(c *Config) { c.Ingest.GroupCommitMaxBytes = Size(5 << 20) },
			wantSub: "ingest.group_commit_max_bytes",
		},
		{
			name:    "missing query cursor secret",
			mutate:  func(c *Config) { c.Roles = Roles{RoleQuery} },
			wantSub: "query.cursor_secret",
		},
		{
			name:    "missing console tokens",
			mutate:  func(c *Config) { c.Roles = Roles{RoleQuery} },
			wantSub: "http.console_tokens",
		},
		{
			name:    "missing s3 endpoint for query",
			mutate:  func(c *Config) { c.Roles = Roles{RoleQuery} },
			wantSub: "s3.endpoint",
		},
		{
			name:    "tls pair incomplete",
			mutate:  func(c *Config) { c.HTTP.TLSCert = "/tmp/cert.pem" },
			wantSub: "http.tls_cert",
		},
		{
			name:    "negative skew",
			mutate:  func(c *Config) { c.Ingest.Limits.TsFutureSkew = 0 },
			wantSub: "ingest.limits.ts_future_skew",
		},
		{
			name:    "bad backpressure ratio",
			mutate:  func(c *Config) { c.Ingest.BackpressureMemoryRatio = 1.5 },
			wantSub: "ingest.backpressure_memory_ratio",
		},
		{
			name:    "min segments one",
			mutate:  func(c *Config) { c.Compactor.MinSegments = 1 },
			wantSub: "compactor.min_segments",
		},
		{
			// M2: skipping TLS verification without TLS hides a plaintext endpoint.
			name:    "insecure skip verify without tls",
			mutate:  func(c *Config) { c.S3.InsecureSkipVerify = true; c.S3.UseSSL = false },
			wantSub: "s3.insecure_skip_verify",
		},
		{
			name:    "stream write timeout disabled",
			mutate:  func(c *Config) { c.Query.StreamWriteTimeout = -1 },
			wantSub: "query.stream_write_timeout",
		},
		{
			name:    "no stream cap",
			mutate:  func(c *Config) { c.Query.MaxStreams = -1 },
			wantSub: "query.max_streams",
		},
		{
			name:    "console token too short",
			mutate:  func(c *Config) { c.HTTP.ConsoleTokens = []string{"short"} },
			wantSub: "http.console_tokens[0]",
		},
		{
			name:    "logger limit wider than its column",
			mutate:  func(c *Config) { c.Ingest.Limits.MaxLoggerBytes = 256 },
			wantSub: "ingest.limits.max_logger_bytes",
		},
		{
			name:    "message limit wider than TEXT",
			mutate:  func(c *Config) { c.Ingest.Limits.MaxMsgBytes = 65536 },
			wantSub: "ingest.limits.max_msg_bytes",
		},
		{
			name:    "service name limit wider than its column",
			mutate:  func(c *Config) { c.Ingest.Limits.MaxServiceNameBytes = 129 },
			wantSub: "ingest.limits.max_service_name_bytes",
		},
		{
			// 255 is the pre-truncation limit of one resource attribute, not a
			// column width (the catalog layer applies the narrower widths itself).
			name:    "resource field limit above its pre-truncation cap",
			mutate:  func(c *Config) { c.Ingest.Limits.MaxResourceFieldBytes = 256 },
			wantSub: "ingest.limits.max_resource_field_bytes",
		},
		{
			name:    "max limit above the hard cap",
			mutate:  func(c *Config) { c.Query.MaxLimit = MaxQueryPageLimit + 1 },
			wantSub: "query.max_limit",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Parse([]byte(minimalCollector))
			require.NoError(t, err)
			tc.mutate(cfg)
			err = cfg.Validate()
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantSub)
		})
	}
}

// TestInsecureSkipVerifyNeedsTLS pins M2: the check used to be inverted, so it
// rejected the meaningful combination (verification skipped on an https
// endpoint) and accepted the meaningless one (skipping verification of a
// plaintext endpoint).
// TestLimitCapMessages pins WARNING 3: the cap of max_resource_field_bytes is a
// pre-truncation limit of the ingest layer, not a catalog column width (the
// catalog layer applies the narrower widths itself), so its error text must not
// claim it is one.
func TestLimitCapMessages(t *testing.T) {
	t.Parallel()

	cfg, err := Parse([]byte(minimalCollector))
	require.NoError(t, err)
	cfg.Ingest.Limits.MaxResourceFieldBytes = 256
	err = cfg.Validate()
	require.Error(t, err)
	require.Contains(t, err.Error(), "ingest.limits.max_resource_field_bytes: must be <= 255")
	require.Contains(t, err.Error(), "resource-attribute pre-truncation limit")
	require.NotContains(t, err.Error(), "hot-table/catalog column")

	cfg, err = Parse([]byte(minimalCollector))
	require.NoError(t, err)
	cfg.Ingest.Limits.MaxLoggerBytes = 256
	err = cfg.Validate()
	require.Error(t, err)
	require.Contains(t, err.Error(), "ingest.limits.max_logger_bytes: must be <= 255")
	require.Contains(t, err.Error(), "hot-table/catalog column",
		"the other caps keep the column-width wording")
}

func TestInsecureSkipVerifyNeedsTLS(t *testing.T) {
	const tail = `
s3:
  endpoint: "127.0.0.1:9000"
  bucket: "golog"
  insecure_skip_verify: true
  use_ssl: %s
`
	// Parse validates, so the accepted combination parses cleanly...
	cfg, err := Parse([]byte("dev: true\n" + minimalCollector + fmt.Sprintf(tail, "true")))
	require.NoError(t, err, "skipping verification of an https endpoint is allowed (development)")
	require.True(t, cfg.S3.UseSSL && cfg.S3.InsecureSkipVerify)

	// ...and the inverted one (skip verification without TLS) is rejected.
	_, err = Parse([]byte(minimalCollector + fmt.Sprintf(tail, "false")))
	require.Error(t, err)
	require.Contains(t, err.Error(), "s3.insecure_skip_verify")
}

func TestValidationAllowsAuthDisabled(t *testing.T) {
	cfg, err := Parse([]byte(`
dev: true
roles: [query]
http:
  auth_disabled: true
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
s3:
  endpoint: "127.0.0.1:9000"
  bucket: "b"
query:
  cursor_secret: "0123456789abcdef"
`))
	require.NoError(t, err)
	require.True(t, cfg.HTTP.AuthDisabled)
}

func TestSecretRedaction(t *testing.T) {
	t.Setenv("GOLOG_CONSOLE_TOKENS", "super-secret-console-token")
	// M1: the ops bearer token protects /metrics and the detailed /readyz, so it
	// is a secret just like the console token.
	t.Setenv(EnvHTTPMetricsToken, "metrics-token-0123456789")
	cfg, err := Parse([]byte(minimalQuery))
	require.NoError(t, err)

	// All secrets are present in the real config...
	require.Equal(t, "s3-secret", cfg.S3.SecretKey)
	require.Equal(t, "AKIASTRONGKEY", cfg.S3.AccessKey)
	require.Equal(t, "super-secret-console-token", cfg.HTTP.ConsoleTokens[0])
	require.Equal(t, "metrics-token-0123456789", cfg.HTTP.MetricsToken)

	// ...but never in the printed form.
	printed := cfg.String()
	for _, secret := range []string{"s3-secret", "AKIASTRONGKEY", "super-secret-console-token",
		"metrics-token-0123456789", "0123456789abcdef0123456789abcdef", "secret@"} {
		require.NotContains(t, printed, secret, "printed config must not contain %q:\n%s", secret, printed)
	}
	require.Contains(t, printed, RedactedString)

	red := cfg.Redacted()
	require.Contains(t, red.MySQL.DSN, "golog:")
	require.Contains(t, red.MySQL.DSN, "tcp(127.0.0.1:3306)")
	require.NotContains(t, red.MySQL.DSN, "secret@")
	require.Equal(t, RedactedString, red.S3.SecretKey)
	require.Empty(t, red.Redis.Password, "an unset secret stays empty")
	require.Equal(t, []string{RedactedString}, red.HTTP.ConsoleTokens)
	require.Equal(t, RedactedString, red.HTTP.MetricsToken)
	require.Equal(t, RedactedString, red.Query.CursorSecret)

	// The original is untouched.
	require.Equal(t, "s3-secret", cfg.S3.SecretKey)
	require.Equal(t, "super-secret-console-token", cfg.HTTP.ConsoleTokens[0])
}

func TestMaskDSN(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"golog:strong-db-pass@tcp(127.0.0.1:3306)/golog", "golog:" + RedactedString + "@tcp(127.0.0.1:3306)/golog"},
		{"user@tcp(h:1)/db", "user@tcp(h:1)/db"},
		{"", ""},
		{"golog:strong-db-pass@tcp(h:1)/db?parseTime=false&password=abc", "golog:" + RedactedString + "@tcp(h:1)/db?parseTime=false&password=" + RedactedString},
		// M1: no user password, but a password-like query parameter (and a TLS
		// key path) must still be masked.
		{"user@tcp(h:1)/db?password=abc", "user@tcp(h:1)/db?password=" + RedactedString},
		{"tcp(h:1)/db?ssl-key=/etc/tls/client.key", "tcp(h:1)/db?ssl-key=" + RedactedString},
		{"user:secret@tcp(h:1)/db?sslkey=/k&tls-key=/t&secret=s", "user:" + RedactedString + "@tcp(h:1)/db?sslkey=" + RedactedString + "&tls-key=" + RedactedString + "&secret=" + RedactedString},
		{"user@tcp(h:1)/db?timeout=1s", "user@tcp(h:1)/db?timeout=1s"},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, maskDSN(tc.in), tc.in)
	}
}

func TestLoadWithRolesOverride(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "golog.yaml")
	// No roles in the file: allowed only with an override.
	require.NoError(t, os.WriteFile(path, []byte(`
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
`), 0o600))
	_, err := Load(path)
	require.Error(t, err)
	require.Contains(t, err.Error(), "roles")

	cfg, err := LoadWithRoles(path, []string{RoleCollector})
	require.NoError(t, err)
	require.Equal(t, Roles{RoleCollector}, cfg.Roles)
}

func TestLoadFromFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "golog.yaml")
	require.NoError(t, os.WriteFile(path, []byte(minimalCollector), 0o600))
	cfg, err := Load(path)
	require.NoError(t, err)
	require.Equal(t, Roles{RoleCollector}, cfg.Roles)

	_, err = Load(filepath.Join(dir, "missing.yaml"))
	require.Error(t, err)
}

func TestDurationAndSizeParsing(t *testing.T) {
	doc := minimalCollector + `
chunker:
  segment_max_age: 90
  segment_target_raw_bytes: "64MiB"
  block_raw_bytes: 1048576
compactor:
  interval: 1h30m
  max_merged_raw_bytes: 1.5GiB
ingest:
  entry_target_bytes: "4 MB"
`
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, 90*time.Second, cfg.Chunker.SegmentMaxAge.D())
	require.Equal(t, int64(64<<20), cfg.Chunker.SegmentTargetRawBytes.Bytes())
	require.Equal(t, int64(1<<20), cfg.Chunker.BlockRawBytes.Bytes())
	require.Equal(t, 90*time.Minute, cfg.Compactor.Interval.D())
	require.Equal(t, int64(1.5*float64(1<<30)), cfg.Compactor.MaxMergedRawBytes.Bytes())
	require.Equal(t, int64(4_000_000), cfg.Ingest.EntryTargetBytes.Bytes())
}

func TestDurationInvalid(t *testing.T) {
	_, err := Parse([]byte(minimalCollector + "\nchunker:\n  segment_max_age: soon\n"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid duration")

	_, err = Parse([]byte(minimalCollector + "\nchunker:\n  segment_max_age: -5s\n"))
	require.Error(t, err)

	// A bare negative integer is seconds too: it must be rejected just like a
	// negative duration string (every duration setting is >= 0).
	_, err = Parse([]byte(minimalCollector + "\nchunker:\n  segment_max_age: -5\n"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "negative duration")
}

// TestSizeDisabledSentinel: ingest.max_inflight_bytes documents -1 as "limiter
// disabled"; Size parsing must accept that sentinel while rejecting other
// negative byte counts.
func TestSizeDisabledSentinel(t *testing.T) {
	v, err := ParseSize("-1")
	require.NoError(t, err)
	require.Equal(t, int64(SizeDisabled), v)

	for _, raw := range []string{"-2", "-1MiB", "-0.5GiB"} {
		_, err := ParseSize(raw)
		require.Error(t, err, raw)
	}

	cfg, err := Parse([]byte(minimalCollector + "\ningest:\n  max_inflight_bytes: -1\n"))
	require.NoError(t, err)
	require.Equal(t, SizeDisabled, cfg.Ingest.MaxInflightBytes)
}

func TestEmptyDocumentUsesDefaultsAndFailsValidation(t *testing.T) {
	_, err := Parse(nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "roles")
}

func TestNodeIDOverrideAndPrefixNormalization(t *testing.T) {
	cfg, err := Parse([]byte(`
roles: [collector]
node:
  id: node-1
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
  prefix: custom
`))
	require.NoError(t, err)
	require.Equal(t, "node-1", cfg.Node.ID)
	require.Equal(t, "custom:", cfg.Redis.Prefix)
}

// TestBufferHardCapDerivation covers the R1-001/R1-012 configuration rules.
func TestBufferHardCapDerivation(t *testing.T) {
	doc := minimalCollector + `
ingest:
  max_partition_len: 1000
`
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, int64(2000), cfg.Buffer.MaxLenApprox)

	// An explicit cap must exceed the backpressure threshold.
	doc = minimalCollector + `
ingest:
  max_partition_len: 1000
buffer:
  max_len_approx: 500
`
	_, err = Parse([]byte(doc))
	require.Error(t, err)
	require.Contains(t, err.Error(), "must exceed ingest.max_partition_len")

	doc = minimalCollector + `
ingest:
  max_partition_len: 1000
buffer:
  max_len_approx: 5000
`
	cfg, err = Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, int64(5000), cfg.Buffer.MaxLenApprox)

	// max_len_approx < 0 disables the emergency cap.
	doc = minimalCollector + `
buffer:
  max_len_approx: -1
`
	cfg, err = Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, int64(-1), cfg.Buffer.MaxLenApprox)
}

// TestMetricsTokenConfig checks the R1-021 knob and its environment override.
func TestMetricsTokenConfig(t *testing.T) {
	doc := minimalCollector + `
http:
  metrics_token: "metrics-token-0123456789"
`
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, "metrics-token-0123456789", cfg.HTTP.MetricsToken)

	t.Setenv(EnvHTTPMetricsToken, "env-token-0123456789abcd")
	cfg, err = Parse([]byte(minimalCollector))
	require.NoError(t, err)
	require.Equal(t, "env-token-0123456789abcd", cfg.HTTP.MetricsToken)
}

// TestChunkerSafetyValveDefaults pins the review-fix knobs of the Chunker
// (R1-003 backpressure, R1-029 builder accounting, R1-016 quarantine): the
// configuration defaults must be identical to the chunker package defaults.
func TestChunkerSafetyValveDefaults(t *testing.T) {
	cfg, err := Parse([]byte(minimalCollector))
	require.NoError(t, err)
	require.Equal(t, 4000, cfg.Chunker.MaxOpenBuilders)
	require.EqualValues(t, 64<<10, cfg.Chunker.BuilderOverheadBytes.Bytes())
	require.Equal(t, 256, cfg.Chunker.MaxPendingBuilders)
	require.EqualValues(t, 4<<30, cfg.Chunker.MaxPendingSpoolBytes.Bytes())
	require.Equal(t, "dlq/", cfg.Chunker.DeadLetterPrefix)
	require.Equal(t, "dlq/", cfg.Indexer.DeadLetterPrefix)

	// Every one of them is configurable, and 0 falls back to the default so an
	// explicit `key: 0` cannot disable a limit.
	doc := minimalCollector + `
chunker:
  max_open_builders: 12
  builder_overhead_bytes: "128KiB"
  max_pending_builders: 3
  max_pending_spool_bytes: "1GiB"
  dead_letter_prefix: "quarantine/chunker"
indexer:
  dead_letter_prefix: "quarantine/indexer/"
`
	cfg, err = Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, 12, cfg.Chunker.MaxOpenBuilders)
	require.EqualValues(t, 128<<10, cfg.Chunker.BuilderOverheadBytes.Bytes())
	require.Equal(t, 3, cfg.Chunker.MaxPendingBuilders)
	require.EqualValues(t, 1<<30, cfg.Chunker.MaxPendingSpoolBytes.Bytes())
	require.Equal(t, "quarantine/chunker/", cfg.Chunker.DeadLetterPrefix)
	require.Equal(t, "quarantine/indexer/", cfg.Indexer.DeadLetterPrefix)

	doc = minimalCollector + `
chunker:
  max_open_builders: 0
  max_pending_builders: 0
  dead_letter_prefix: ""
`
	cfg, err = Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, 4000, cfg.Chunker.MaxOpenBuilders)
	require.Equal(t, 256, cfg.Chunker.MaxPendingBuilders)
	require.Equal(t, "dlq/", cfg.Chunker.DeadLetterPrefix)

	// Environment overrides move the quarantine area without editing the file.
	t.Setenv(EnvChunkerDeadLetterPrefix, "env-quarantine")
	t.Setenv(EnvIndexerDeadLetterPrefix, "env-quarantine")
	cfg, err = Parse([]byte(minimalCollector))
	require.NoError(t, err)
	require.Equal(t, "env-quarantine/", cfg.Chunker.DeadLetterPrefix)
	require.Equal(t, "env-quarantine/", cfg.Indexer.DeadLetterPrefix)
}

// TestChunkerSafetyValveValidation rejects values that would disable a valve.
func TestChunkerSafetyValveValidation(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Config)
		wantSub string
	}{
		{"no open builders", func(c *Config) { c.Chunker.MaxOpenBuilders = -1 }, "chunker.max_open_builders"},
		{"no builder overhead", func(c *Config) { c.Chunker.BuilderOverheadBytes = -1 }, "chunker.builder_overhead_bytes"},
		{"no pending builders", func(c *Config) { c.Chunker.MaxPendingBuilders = -1 }, "chunker.max_pending_builders"},
		{"no pending spool", func(c *Config) { c.Chunker.MaxPendingSpoolBytes = -1 }, "chunker.max_pending_spool_bytes"},
		{"empty chunker prefix", func(c *Config) { c.Chunker.DeadLetterPrefix = " " }, "chunker.dead_letter_prefix"},
		{"empty indexer prefix", func(c *Config) { c.Indexer.DeadLetterPrefix = " " }, "indexer.dead_letter_prefix"},
		{"no lookup footer budget", func(c *Config) { c.Query.MaxLookupFooterReads = -1 }, "query.max_lookup_footer_reads"},
		{"no trace span cap", func(c *Config) { c.Query.MaxSpansPerTrace = -1 }, "query.max_spans_per_trace"},
		{"no hot trace cap", func(c *Config) { c.Query.MaxByTraceSpans = -1 }, "query.max_by_trace_spans"},
		{"no scan rows", func(c *Config) { c.Query.MaxKeywordScanRows = -1 }, "query.max_keyword_scan_rows"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Parse([]byte(minimalCollector))
			require.NoError(t, err)
			tc.mutate(cfg)
			err = cfg.Validate()
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantSub)
		})
	}
}

// TestQueryBudgetDefaults pins the read-path knobs of the review fixes
// (R1-009/R1-015/R1-017): lookup footer reads, trace span caps and the hot
// keyword scan budget.
func TestQueryBudgetDefaults(t *testing.T) {
	cfg, err := Parse([]byte(minimalQuery))
	require.NoError(t, err)
	require.Equal(t, 32, cfg.Query.MaxLookupFooterReads)
	require.Equal(t, 50_000, cfg.Query.MaxSpansPerTrace)
	require.Equal(t, 50_000, cfg.Query.MaxByTraceSpans)
	require.Equal(t, 20_000, cfg.Query.MaxKeywordScanRows)

	doc := minimalQueryQueryBudgets
	cfg, err = Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, 8, cfg.Query.MaxLookupFooterReads)
	require.Equal(t, 1000, cfg.Query.MaxSpansPerTrace)
	require.Equal(t, 2000, cfg.Query.MaxByTraceSpans)
	require.Equal(t, 500, cfg.Query.MaxKeywordScanRows)
}

// TestQueryGateDefaults pins the Q2 process-wide read gate defaults
// (docs/perf-design.md §3 Q2): 4x the per-query concurrency, 16 reserved slots
// for point lookups/trace details and a 5s bounded wait.
func TestQueryGateDefaults(t *testing.T) {
	t.Parallel()

	cfg, err := Parse([]byte(minimalQuery))
	require.NoError(t, err)
	require.Equal(t, 32, cfg.Query.Concurrency)
	require.Equal(t, 128, cfg.Query.GlobalConcurrency, "default global_concurrency is 4x concurrency")
	require.Equal(t, 16, cfg.Query.GlobalReserved)
	require.Equal(t, 5*time.Second, cfg.Query.QueueTimeout.D())

	cfg, err = Parse([]byte(minimalQuery + `  concurrency: 10
  global_concurrency: 40
  global_reserved: 4
  queue_timeout: 250ms
`))
	require.NoError(t, err)
	require.Equal(t, 40, cfg.Query.GlobalConcurrency)
	require.Equal(t, 4, cfg.Query.GlobalReserved)
	require.Equal(t, 250*time.Millisecond, cfg.Query.QueueTimeout.D())

	// global_concurrency: 0 disables the gate explicitly (it must not silently
	// fall back to the default).
	cfg, err = Parse([]byte(minimalQuery + `  global_concurrency: 0
  queue_timeout: 0s
`))
	require.NoError(t, err)
	require.Zero(t, cfg.Query.GlobalConcurrency)
	require.Zero(t, cfg.Query.QueueTimeout.D())
	require.NoError(t, cfg.Validate(), "a disabled gate is valid")

	// The S3 idle-connection pool is unset by default; the server derives
	// max(64, global_concurrency) when it builds the client.
	cfg, err = Parse([]byte(minimalQuery))
	require.NoError(t, err)
	require.Zero(t, cfg.S3.MaxIdleConnsPerHost)
	cfg, err = Parse([]byte(`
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
  access_key: "AKIASTRONGKEY"
  secret_key: "s3-secret"
  max_idle_conns_per_host: 200
query:
  cursor_secret: "0123456789abcdef0123456789abcdef"
`))
	require.NoError(t, err)
	require.Equal(t, 200, cfg.S3.MaxIdleConnsPerHost)
}

// TestQueryGateValidation pins the Q2 bounds: the reserved share is part of the
// gate, and one query cannot hold more shares than the whole process.
func TestQueryGateValidation(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		mutate  func(*Config)
		wantSub string
	}{
		{
			name:    "reserved equals capacity",
			mutate:  func(c *Config) { c.Query.GlobalReserved = c.Query.GlobalConcurrency },
			wantSub: "query.global_reserved",
		},
		{
			name:    "reserved above capacity",
			mutate:  func(c *Config) { c.Query.GlobalReserved = c.Query.GlobalConcurrency + 1 },
			wantSub: "query.global_reserved",
		},
		{
			name:    "negative reserved",
			mutate:  func(c *Config) { c.Query.GlobalReserved = -1 },
			wantSub: "query.global_reserved",
		},
		{
			name:    "negative capacity",
			mutate:  func(c *Config) { c.Query.GlobalConcurrency = -1 },
			wantSub: "query.global_concurrency",
		},
		{
			name:    "query share wider than the gate",
			mutate:  func(c *Config) { c.Query.Concurrency = c.Query.GlobalConcurrency + 1 },
			wantSub: "query.concurrency",
		},
		{
			name:    "negative queue timeout",
			mutate:  func(c *Config) { c.Query.QueueTimeout = -1 },
			wantSub: "query.queue_timeout",
		},
		{
			name:    "negative idle connection pool",
			mutate:  func(c *Config) { c.S3.MaxIdleConnsPerHost = -1 },
			wantSub: "s3.max_idle_conns_per_host",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Parse([]byte(minimalCollector))
			require.NoError(t, err)
			tc.mutate(cfg)
			err = cfg.Validate()
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantSub)
		})
	}
}

// TestQueryStreamSettings pins the Live Tail safety valves: a stalled client
// must time out per write and one node must cap its concurrent streams.
func TestQueryStreamSettings(t *testing.T) {
	cfg, err := Parse([]byte(minimalQuery))
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, cfg.Query.StreamWriteTimeout.D())
	require.Equal(t, 256, cfg.Query.MaxStreams)

	cfg, err = Parse([]byte(minimalQueryStreamSettings))
	require.NoError(t, err)
	require.Equal(t, 5*time.Second, cfg.Query.StreamWriteTimeout.D())
	require.Equal(t, 7, cfg.Query.MaxStreams)

	// An explicit 0 falls back to the defaults, so it cannot disable either
	// valve.
	cfg, err = Parse([]byte(minimalCollector + `
query:
  stream_write_timeout: 0s
  max_streams: 0
`))
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, cfg.Query.StreamWriteTimeout.D())
	require.Equal(t, 256, cfg.Query.MaxStreams)
}

// TestIndexerRoleNeedsS3: the HotIndexer quarantines undecodable buffer entries
// as objects before acknowledging them (R1-016), so the indexer role needs the
// object store exactly like the chunker.
func TestIndexerRoleNeedsS3(t *testing.T) {
	doc := `
roles: [indexer]
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
`
	_, err := Parse([]byte(doc))
	require.Error(t, err)
	require.Contains(t, err.Error(), "s3.endpoint: required by the chunker/indexer")

	doc = `
roles: [indexer]
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
s3:
  endpoint: "127.0.0.1:9000"
  bucket: "golog"
`
	_, err = Parse([]byte(doc))
	require.NoError(t, err)
}

// ingest.max_inflight_bytes: 0 = default, negative = limiter disabled (it used
// to be rejected by Validate while the normalisation documented it as the off
// switch).
func TestMaxInflightBytesNegativeDisables(t *testing.T) {
	cfg := Default()
	cfg.Ingest.MaxInflightBytes = Size(-1)
	err := cfg.Validate()
	if err != nil {
		require.NotContains(t, err.Error(), "max_inflight_bytes")
	}
}

func TestIndexerMissingTableSkipDefaults(t *testing.T) {
	cfg := Default()
	require.True(t, cfg.Indexer.MissingTableSkip)
	require.Equal(t, 30*time.Minute, cfg.Indexer.MissingTableSkipAfter.D())
	cfg.Indexer.MissingTableSkipAfter = 0
	err := cfg.Validate()
	if err != nil {
		require.Contains(t, err.Error(), "missing_table_skip_after")
	}
	cfg.Indexer.MissingTableSkip = false
	if err := cfg.Validate(); err != nil {
		require.NotContains(t, err.Error(), "missing_table_skip_after")
	}
}

// TestIngestSkewCappedByReadPaths: the read paths widen a query window by 24h
// into the past and 5min into the future, so a larger ingest skew would store
// records no query can find (N-06).
func TestIngestSkewCappedByReadPaths(t *testing.T) {
	cfg := Default()
	cfg.Ingest.Limits.TsPastSkew = Duration(48 * time.Hour)
	cfg.Ingest.Limits.TsFutureSkew = Duration(10 * time.Minute)
	err := cfg.Validate()
	require.Error(t, err)
	require.Contains(t, err.Error(), "ingest.limits.ts_past_skew")
	require.Contains(t, err.Error(), "ingest.limits.ts_future_skew")

	ok := Default()
	ok.Ingest.Limits.TsPastSkew = Duration(24 * time.Hour)
	ok.Ingest.Limits.TsFutureSkew = Duration(5 * time.Minute)
	if err := ok.Validate(); err != nil {
		require.NotContains(t, err.Error(), "ts_past_skew")
		require.NotContains(t, err.Error(), "ts_future_skew")
	}
}

func TestDefaultLimitsFitTheDDLColumns(t *testing.T) {
	cfg, err := Parse([]byte(minimalCollector))
	require.NoError(t, err)
	if err := cfg.Validate(); err != nil {
		require.NotContains(t, err.Error(), "silently truncated")
	}
}

func TestInsecureWarnings(t *testing.T) {
	cfg, err := Parse([]byte(minimalCollector))
	require.NoError(t, err)
	require.Len(t, cfg.InsecureWarnings(), 1, "only the open metrics endpoint")
	require.Contains(t, cfg.InsecureWarnings()[0], "metrics_token")

	cfg.HTTP.ConsoleTokens = []string{"dev-console-token-change-me"}
	cfg.Query.CursorSecret = "dev-cursor-secret-change-me-0123456789"
	cfg.HTTP.MetricsToken = "metrics-token-0123456789"
	cfg.HTTP.AuthDisabled = true
	cfg.Roles = Roles{RoleQuery}
	w := strings.Join(cfg.InsecureWarnings(), "\n")
	require.Contains(t, w, "console_tokens")
	require.Contains(t, w, "cursor_secret")
	require.Contains(t, w, "auth_disabled")
	require.NotContains(t, w, "metrics_token")
}

// TestProductionRejectsWeakAndUnsafeSettings covers the P0/P1 hardening:
// production is the default and placeholders, default passwords, auth_disabled
// and insecure_skip_verify must fail validation unless dev mode is explicit.
func TestProductionRejectsWeakAndUnsafeSettings(t *testing.T) {
	base := func() *Config {
		cfg, err := Parse([]byte(minimalQuery))
		require.NoError(t, err)
		return cfg
	}
	cases := []struct {
		name string
		doc  string
		want string
	}{
		{
			name: "placeholder console token",
			doc:  strings.Replace(minimalQuery, `"console-token"`, `"dev-console-token-change-me"`, 1),
			want: "http.console_tokens[0]",
		},
		{
			name: "placeholder MCP token",
			doc:  strings.Replace(mcpQueryDoc, `"mcp-token-0123456789abcdef"`, `"replace-with-a-real-16+-char-token"`, 1),
			want: "query.mcp.tokens[0].token",
		},
		{
			name: "weak default db password",
			doc:  strings.Replace(minimalQuery, "golog:strong-db-pass@", "root:golog@", 1),
			want: "database.dsn",
		},
		{
			name: "gologsecret s3 key",
			doc:  strings.Replace(minimalQuery, `secret_key: "s3-secret"`, `secret_key: "gologsecret"`, 1),
			want: "s3.secret_key",
		},
		{
			name: "placeholder cursor secret",
			doc:  strings.Replace(minimalQuery, `cursor_secret: "0123456789abcdef0123456789abcdef"`, `cursor_secret: "dev-cursor-secret-change-me-0123456789"`, 1),
			want: "query.cursor_secret",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.doc))
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.want)
		})
	}

	// auth_disabled is rejected in production.
	docDisabled := strings.Replace(minimalQuery, "  console_tokens: [\"console-token\"]", "  console_tokens: [\"console-token\"]\n  auth_disabled: true", 1)
	_, err := Parse([]byte(docDisabled))
	require.Error(t, err)
	require.Contains(t, err.Error(), "http.auth_disabled")

	// insecure_skip_verify is rejected in production even on https.
	docInsecure := minimalQuery
	// replace the s3 block with an https endpoint that skips verification
	docInsecure = strings.Replace(docInsecure, `  endpoint: "127.0.0.1:9000"`, "  endpoint: \"127.0.0.1:9000\"\n  use_ssl: true\n  insecure_skip_verify: true", 1)
	_, err = Parse([]byte(docInsecure))
	require.Error(t, err)
	require.Contains(t, err.Error(), "s3.insecure_skip_verify")

	// Explicit dev mode accepts the same development-only settings with warnings.
	devCfg := base()
	devCfg.Dev = true
	devCfg.HTTP.ConsoleTokens = []string{"dev-console-token-change-me"}
	devCfg.HTTP.AuthDisabled = true
	devCfg.S3.UseSSL = true
	devCfg.S3.InsecureSkipVerify = true
	devCfg.Query.CursorSecret = "dev-cursor-secret-change-me-0123456789"
	require.NoError(t, devCfg.Validate())
	require.NotEmpty(t, devCfg.InsecureWarnings())
}

// TestDevOverrideViaLoadOptions mirrors the --dev / GOLOG_DEV plumbing.
func TestDevOverrideViaLoadOptions(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "golog.yaml")
	doc := `
dev: false
roles: [query]
http:
  auth_disabled: true
mysql:
  dsn: "golog:strong-db-pass@tcp(127.0.0.1:3306)/golog"
redis:
  addrs: ["127.0.0.1:6379"]
s3:
  endpoint: "127.0.0.1:9000"
  bucket: "golog"
  access_key: "AKIASTRONGKEY123"
  secret_key: "s3-strong-secret"
query:
  cursor_secret: "0123456789abcdef0123456789abcdef"
`
	require.NoError(t, os.WriteFile(path, []byte(doc), 0o600))
	_, err := Load(path)
	require.Error(t, err, "production mode rejects auth_disabled")
	dev := true
	cfg, err := LoadWithOptions(path, LoadOptions{Dev: &dev})
	require.NoError(t, err)
	require.True(t, cfg.Dev)
	require.True(t, cfg.HTTP.AuthDisabled)
}

func TestReadonlyConsoleTokens(t *testing.T) {
	doc := strings.Replace(minimalQuery, "  console_tokens: [\"console-token\"]", "  console_tokens: [\"admin-token-0123456789\"]\n  readonly_console_tokens: [\"readonly-token-0123456789\"]", 1)
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, []string{"admin-token-0123456789"}, cfg.HTTP.ConsoleTokens)
	require.Equal(t, []string{"readonly-token-0123456789"}, cfg.HTTP.ReadonlyConsoleTokens)
	red := cfg.Redacted()
	require.Equal(t, []string{RedactedString}, red.HTTP.ReadonlyConsoleTokens)
	require.NotContains(t, red.String(), "readonly-token-0123456789")

	// A read-only token duplicating an admin token is rejected.
	dup := strings.Replace(doc, "readonly-token-0123456789", "admin-token-0123456789", 1)
	_, err = Parse([]byte(dup))
	require.Error(t, err)
	require.Contains(t, err.Error(), "readonly_console_tokens")

	// Short read-only tokens are rejected.
	short := strings.Replace(doc, "readonly-token-0123456789", "short", 1)
	_, err = Parse([]byte(short))
	require.Error(t, err)
	require.Contains(t, err.Error(), "readonly_console_tokens[0]")
}

func TestTokenFilePermissionsRejected(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tokens.txt")
	require.NoError(t, os.WriteFile(path, []byte("console-token-0123456789\n"), 0o644))
	doc := fmt.Sprintf(`
roles: [collector]
http:
  console_tokens_file: %q
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
redis:
  addrs: ["127.0.0.1:6379"]
`, path)
	_, err := Parse([]byte(doc))
	require.Error(t, err)
	require.Contains(t, err.Error(), "accessible by group/other")

	require.NoError(t, os.Chmod(path, 0o600))
	cfg, err := Parse([]byte(doc))
	require.NoError(t, err)
	require.Equal(t, []string{"console-token-0123456789"}, cfg.HTTP.ConsoleTokens)
}

func TestLocalExampleConfigParsesInDev(t *testing.T) {
	b, err := os.ReadFile("../../../../deploy/golog.local.example.yaml")
	if err != nil {
		t.Skip("deploy/golog.local.example.yaml not found")
	}
	t.Setenv("GOLOG_MYSQL_DSN", "golog:strong-db-pass@tcp(127.0.0.1:13306)/golog?parseTime=false")
	t.Setenv("GOLOG_CONSOLE_TOKENS", "console-token-0123456789abcdef")
	t.Setenv("GOLOG_CURSOR_SECRET", "cursor-secret-0123456789abcdef")
	cfg, err := Parse(b)
	require.NoError(t, err)
	require.True(t, cfg.Dev, "the local example is explicitly development only")
	require.True(t, cfg.Storage.IsLocal())
}
