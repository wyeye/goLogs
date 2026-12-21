package config

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// MinConsoleTokenLen is the shortest console token Validate accepts.
const MinConsoleTokenLen = 12

// placeholderMarkers are substrings of the example/development credentials that
// must never reach a production deployment.
var placeholderMarkers = []string{
	"change-me", "changeme", "replace-with", "dev-console-token", "gologsecret",
	"placeholder", "example", "your-secret", "your-password", "default-secret",
	"default-password",
}

// weakSecrets are exact default passwords/tokens that are public knowledge.
var weakSecrets = map[string]bool{
	"golog": true, "gologsecret": true, "root": true, "password": true,
	"passwd": true, "123456": true, "admin": true,
	"postgres": true, "mysql": true, "changeme": true, "change-me": true,
	"test": true, "dev": true,
}

// containsPlaceholder reports whether s carries a known placeholder marker.
func containsPlaceholder(s string) bool {
	lower := strings.ToLower(strings.TrimSpace(s))
	for _, m := range placeholderMarkers {
		if strings.Contains(lower, m) {
			return true
		}
	}
	return false
}

// isWeakSecret reports whether s is a placeholder or a publicly known weak
// credential.
func isWeakSecret(s string) bool {
	lower := strings.ToLower(strings.TrimSpace(s))
	if lower == "" {
		return false
	}
	if containsPlaceholder(lower) {
		return true
	}
	return weakSecrets[lower]
}

// dsnPasswords extracts the password(s) carried by a MySQL or PostgreSQL DSN.
func dsnPasswords(dsn string) []string {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return nil
	}
	var out []string
	if strings.Contains(dsn, "://") {
		if u, err := url.Parse(dsn); err == nil && u.User != nil {
			if p, ok := u.User.Password(); ok {
				out = append(out, p)
			}
		}
		return out
	}
	base, query, _ := strings.Cut(dsn, "?")
	if at := strings.LastIndex(base, "@"); at > 0 {
		userinfo := base[:at]
		if _, pass, ok := strings.Cut(userinfo, ":"); ok && pass != "" {
			out = append(out, pass)
		}
	}
	// libpq keyword/value form: host=... user=... password=...
	for _, f := range strings.Fields(base) {
		if k, v, ok := strings.Cut(f, "="); ok && strings.EqualFold(k, "password") {
			out = append(out, strings.Trim(v, "\"'"))
		}
	}
	if query != "" {
		if q, err := url.ParseQuery(query); err == nil {
			if p := q.Get("password"); p != "" {
				out = append(out, p)
			}
		}
	}
	return out
}

// maxGroupCommitWindow is the largest accepted ingest.group_commit_window: the
// window is pure added latency in the request path (docs/perf-design.md §5 R2).
const maxGroupCommitWindow = 50 * time.Millisecond

// InsecureWarnings returns the settings that are valid but unsafe outside a
// development setup: example placeholder secrets that were not replaced,
// disabled console authentication and unauthenticated operational endpoints.
// The server logs each entry as a warning at startup.
func (c *Config) InsecureWarnings() []string {
	if c == nil {
		return nil
	}
	var out []string
	for _, tok := range c.HTTP.ConsoleTokens {
		if containsPlaceholder(tok) {
			out = append(out, "http.console_tokens still contains the example placeholder token; replace it (GOLOG_CONSOLE_TOKENS or console_tokens_file)")
			break
		}
	}
	for _, tok := range c.HTTP.ReadonlyConsoleTokens {
		if containsPlaceholder(tok) {
			out = append(out, "http.readonly_console_tokens still contains the example placeholder token; replace it")
			break
		}
	}
	for _, tok := range c.Query.MCP.Tokens {
		if containsPlaceholder(tok.Token) {
			out = append(out, "query.mcp.tokens still contains the example placeholder token; generate a real token")
			break
		}
	}
	if c.Query.MCP.Enabled && c.HTTP.AuthDisabled {
		out = append(out, "http.auth_disabled is set: the MCP endpoint accepts every request with full access")
	}
	if containsPlaceholder(c.Query.CursorSecret) {
		out = append(out, "query.cursor_secret still contains the example placeholder secret; replace it (GOLOG_CURSOR_SECRET)")
	}
	if c.Storage.IsS3() && (strings.EqualFold(c.S3.SecretKey, "gologsecret") || containsPlaceholder(c.S3.SecretKey)) {
		out = append(out, "s3.secret_key is the example development secret; replace it (GOLOG_S3_SECRET_KEY)")
	}
	// The local store is a single-node backend (docs/operations.md §2.3): a
	// deployment that split the roles over several processes gets a warning, not
	// an error, because a shared file system with one writer per key is a valid
	// (if discouraged) setup.
	if c.Storage.IsLocal() && !c.allRolesInOneProcess() {
		out = append(out, "storage.type is local: the local object store is meant for a single-node deployment (roles: all); with the roles split over several processes it requires a shared file system and is not supported on NFS")
	}
	if c.HTTP.AuthDisabled && c.Roles.Has(RoleQuery) {
		out = append(out, "http.auth_disabled is set: the console and admin API accept unauthenticated requests")
	}
	if strings.TrimSpace(c.HTTP.MetricsToken) == "" {
		out = append(out, "http.metrics_token is empty: /metrics and the detailed /readyz are served without authentication")
	}
	return out
}

// allRolesInOneProcess reports whether every deployable role runs in this
// process (the "roles: all" development shorthand after normalisation).
func (c *Config) allRolesInOneProcess() bool {
	for _, r := range AllRoles() {
		if !c.Roles.Has(r) {
			return false
		}
	}
	return true
}

// Validated reports whether Validate has run on this configuration (true for
// every config loaded/parsed through this package). The composition root uses
// it to distinguish a validated production configuration from a programmatic
// development/test Config.
func (c *Config) Validated() bool { return c != nil && c.validated }

// Validate checks the configuration and returns a (multi-)error describing every
// problem found, so an operator can fix the file in one pass.
func (c *Config) Validate() error {
	if c == nil {
		return errors.New("config: nil config")
	}
	c.validated = true
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	// Roles.
	if len(c.Roles) == 0 {
		add("roles: must not be empty")
	}
	for _, r := range c.Roles {
		switch r {
		case RoleCollector, RoleChunker, RoleIndexer, RoleCompactor, RoleRetention, RoleQuery:
		default:
			add("roles: unknown role %q", r)
		}
	}

	// Node.
	if strings.TrimSpace(c.Node.ID) == "" {
		add("node.id: must not be empty")
	}

	// HTTP.
	if strings.TrimSpace(c.HTTP.Listen) == "" {
		add("http.listen: must not be empty (e.g. \":8080\")")
	}
	if (c.HTTP.TLSCert == "") != (c.HTTP.TLSKey == "") {
		add("http.tls_cert and http.tls_key must be set together")
	}
	// auth_disabled is a development escape hatch: when it is set the query role
	// does not need a console token (docs/operations.md warns about it).
	if c.Roles.Has(RoleQuery) && !c.HTTP.AuthDisabled && len(c.HTTP.ConsoleTokens) == 0 {
		add("http.console_tokens: the query role needs at least one console token (or GOLOG_CONSOLE_TOKENS / http.console_tokens_file)")
	}
	for i, tok := range c.HTTP.ConsoleTokens {
		if len(tok) < MinConsoleTokenLen {
			add("http.console_tokens[%d]: must be at least %d characters (a console token grants full admin access)", i, MinConsoleTokenLen)
		} else if !c.Dev && isWeakSecret(tok) {
			add("http.console_tokens[%d]: placeholder or weak token is rejected in production; generate a real token or use dev: true/--dev for development", i)
		}
	}
	for i, tok := range c.HTTP.ReadonlyConsoleTokens {
		if len(tok) < MinConsoleTokenLen {
			add("http.readonly_console_tokens[%d]: must be at least %d characters", i, MinConsoleTokenLen)
		} else if !c.Dev && isWeakSecret(tok) {
			add("http.readonly_console_tokens[%d]: placeholder or weak token is rejected in production; generate a real token", i)
		}
		if containsToken(c.HTTP.ConsoleTokens, tok) {
			add("http.readonly_console_tokens[%d]: token must not duplicate a full-access console token", i)
		}
	}
	if c.HTTP.RateLimitPerMin < 0 {
		add("http.rate_limit_per_min: must not be negative (0 disables the limiter)")
	}
	if !c.Dev && c.HTTP.AuthDisabled {
		add("http.auth_disabled: rejected in production; use --dev / dev: true / GOLOG_DEV=true for development only")
	}
	if c.HTTP.ReadHeaderTimeout.D() < 0 || c.HTTP.ReadTimeout.D() < 0 ||
		c.HTTP.WriteTimeout.D() < 0 || c.HTTP.IdleTimeout.D() < 0 || c.HTTP.ShutdownTimeout.D() < 0 {
		add("http: timeouts must not be negative")
	}
	// base_path must be a plain path prefix; the HTTP layer mounts everything
	// below it, so a wildcard, a trailing slash or a ".." segment would break
	// the routing (NormalizeBasePath has already canonicalized the value).
	if base := NormalizeBasePath(c.HTTP.BasePath); base != "" && !validBasePath(base) {
		add("http.base_path: %q is not a plain URL path prefix (want e.g. \"/gologs\" or \"/logs/gologs\", no trailing slash, no \".\"/\"..\" segments)", c.HTTP.BasePath)
	}
	if t := strings.TrimSpace(c.HTTP.MetricsToken); t != "" {
		if len(t) < 16 {
			add("http.metrics_token: must be at least 16 characters when set (or leave it empty to keep /metrics open)")
		} else if !c.Dev && isWeakSecret(t) {
			add("http.metrics_token: placeholder or weak token is rejected in production")
		}
	}

	// Relational database: every role uses it (metadata, auth, catalog, hot
	// tables, manifest). The database section is the dialect-neutral spelling;
	// the mysql section is its backward-compatible alias (ResolveDatabase merges
	// them field by field).
	if strings.TrimSpace(c.Database.DSN) != "" && strings.TrimSpace(c.MySQL.DSN) != "" {
		add("database.dsn and the legacy alias mysql.dsn must not both be set: keep one of them")
	}
	db := c.ResolveDatabase()
	if strings.TrimSpace(db.DSN) == "" {
		add("database.dsn (legacy alias mysql.dsn): must not be empty")
	}
	switch db.Driver {
	case "", "mysql", "goldendb", "postgres", "postgresql", "pg":
	default:
		add("database.driver (legacy alias mysql.dialect): unknown driver %q (want mysql, goldendb or postgres)",
			c.Database.Driver)
	}
	if strings.TrimSpace(c.Database.Driver) != "" && strings.TrimSpace(c.MySQL.Dialect) != "" &&
		c.MySQL.Dialect != "mysql" &&
		!strings.EqualFold(strings.TrimSpace(c.Database.Driver), strings.TrimSpace(c.MySQL.Dialect)) {
		add("database.driver (%q) and the legacy alias mysql.dialect (%q) contradict each other",
			c.Database.Driver, c.MySQL.Dialect)
	}
	if db.Schema != "" && db.Driver != "postgres" && db.Driver != "postgresql" && db.Driver != "pg" {
		add("database.schema: only the postgres driver uses a schema (got driver %q)", db.Driver)
	}
	if db.MaxOpenConns < 0 || db.MaxIdleConns < 0 {
		add("database: pool sizes must not be negative (legacy alias mysql)")
	}
	if db.MaxIdleConns > db.MaxOpenConns && db.MaxOpenConns != 0 {
		add("database.max_idle_conns (%d) must not exceed max_open_conns (%d) (legacy alias mysql)",
			db.MaxIdleConns, db.MaxOpenConns)
	}
	if !c.Dev {
		for _, pass := range dsnPasswords(db.DSN) {
			if isWeakSecret(pass) {
				add("database.dsn: placeholder or default MySQL/PostgreSQL password is rejected in production; use a real credential or dev: true/--dev")
				break
			}
		}
		if strings.TrimSpace(db.DDLDSN) != "" {
			for _, pass := range dsnPasswords(db.DDLDSN) {
				if isWeakSecret(pass) {
					add("database.ddl_dsn: placeholder or default password is rejected in production")
					break
				}
			}
		}
	}

	// Redis: the DurableBuffer / leases / quota / Live Tail all need it.
	if len(c.Redis.Addrs) == 0 {
		add("redis.addrs: must not be empty")
	}
	for _, a := range c.Redis.Addrs {
		if strings.TrimSpace(a) == "" {
			add("redis.addrs: empty address")
		}
	}
	if !strings.HasSuffix(c.Redis.Prefix, ":") {
		add("redis.prefix: must end with ':' (got %q)", c.Redis.Prefix)
	}
	if c.Redis.PoolSize < 0 {
		add("redis.pool_size: must not be negative")
	}
	if !c.Dev && c.Redis.Password != "" && isWeakSecret(c.Redis.Password) {
		add("redis.password: placeholder or weak password is rejected in production")
	}

	// Object storage: storage.type selects the backend of the segments
	// (docs/operations.md §2). The segment readers/writers require one, and so
	// does the indexer: it quarantines undecodable buffer entries as objects
	// below chunker/indexer.dead_letter_prefix before it acknowledges them
	// (R1-016).
	needsStore := c.Roles.Has(RoleChunker) || c.Roles.Has(RoleIndexer) || c.Roles.Has(RoleCompactor) ||
		c.Roles.Has(RoleRetention) || c.Roles.Has(RoleQuery)
	switch {
	case c.Storage.IsS3():
		if needsStore {
			if strings.TrimSpace(c.S3.Endpoint) == "" {
				add("s3.endpoint: required by the chunker/indexer/compactor/retention/query roles")
			}
			if strings.TrimSpace(c.S3.Bucket) == "" {
				add("s3.bucket: required by the chunker/indexer/compactor/retention/query roles")
			}
		}
	case c.Storage.IsLocal():
		if strings.TrimSpace(c.Storage.Local.Dir) == "" {
			add("storage.local.dir: required when storage.type is %q (the root directory of the local object store)", StorageTypeLocal)
		}
	default:
		add("storage.type: unknown type %q (want %q or %q)", c.Storage.Type, StorageTypeS3, StorageTypeLocal)
	}
	// Skipping TLS verification only makes sense when TLS is used at all; with
	// use_ssl=false the flag is silently meaningless, which hides a
	// misconfiguration (dev convenience turned into a plaintext endpoint in
	// production).
	if c.S3.InsecureSkipVerify && !c.S3.UseSSL {
		add("s3.insecure_skip_verify: requires s3.use_ssl (it only applies to an https endpoint)")
	}
	if !c.Dev && c.S3.InsecureSkipVerify {
		add("s3.insecure_skip_verify: rejected in production; use --dev / dev: true / GOLOG_DEV=true for development only")
	}
	if !c.Dev && c.Storage.IsS3() {
		if isWeakSecret(c.S3.AccessKey) {
			add("s3.access_key: placeholder or default credential is rejected in production; use GOLOG_S3_ACCESS_KEY")
		}
		if isWeakSecret(c.S3.SecretKey) {
			add("s3.secret_key: placeholder or default credential is rejected in production; use GOLOG_S3_SECRET_KEY")
		}
	}
	if c.S3.MaxRetries < 0 {
		add("s3.max_retries: must not be negative")
	}
	if c.S3.MaxIdleConnsPerHost < 0 {
		add("s3.max_idle_conns_per_host: must not be negative")
	}
	// C1 (perf/c1-compactor): the explicit multipart layout of large uploads.
	// 0 means "the 16MiB default"; an explicit part size below 5MiB is rejected
	// by the S3 client itself, so it is rejected here first.
	if v := c.S3.UploadPartSize.Bytes(); v != 0 && (v < 5<<20 || v > 5<<30) {
		add("s3.upload_part_size: must be 0 (default 16MiB) or in [5MiB,5GiB], got %d", v)
	}
	if c.S3.UploadConcurrency < 0 {
		add("s3.upload_concurrency: must not be negative")
	}

	// Buffer.
	if c.Buffer.Partitions < 1 || c.Buffer.Partitions > 1<<12 {
		add("buffer.partitions: must be in [1,4096], got %d", c.Buffer.Partitions)
	}
	seenGroups := make(map[string]bool, len(c.Buffer.Groups))
	for _, g := range c.Buffer.Groups {
		if strings.TrimSpace(g) == "" {
			add("buffer.groups: empty consumer group name")
			continue
		}
		if seenGroups[g] {
			add("buffer.groups: duplicate consumer group %q", g)
		}
		seenGroups[g] = true
	}
	if c.Buffer.TrimInterval.D() <= 0 {
		add("buffer.trim_interval: must be > 0")
	}
	// R1 payload compression (docs/perf-design.md §5).
	switch strings.ToLower(strings.TrimSpace(c.Buffer.Compression)) {
	case "", "none", "zstd":
	default:
		add(`buffer.compression: must be "none" or "zstd", got %q`, c.Buffer.Compression)
	}
	if c.Buffer.CompressMinBytes < 0 {
		add("buffer.compress_min_bytes: must not be negative")
	}
	if c.Buffer.CompressMinBytes > 4<<20 {
		add("buffer.compress_min_bytes: must not exceed the 4MiB entry limit, got %d", c.Buffer.CompressMinBytes)
	}
	if c.Buffer.ZstdLevel < 1 || c.Buffer.ZstdLevel > 9 {
		add("buffer.zstd_level: must be in [1,9], got %d", c.Buffer.ZstdLevel)
	}
	if c.Buffer.MaxLenApprox > 0 && c.Ingest.MaxPartitionLen > 0 &&
		c.Buffer.MaxLenApprox <= int64(c.Ingest.MaxPartitionLen) {
		add("buffer.max_len_approx (%d) must exceed ingest.max_partition_len (%d): the collector's backpressure must reject new batches before the hard cap removes entries a consumer still needs",
			c.Buffer.MaxLenApprox, c.Ingest.MaxPartitionLen)
	}
	for _, role := range []struct {
		name  string
		group string
	}{{RoleChunker, "chunker"}, {RoleIndexer, "indexer"}} {
		if c.Roles.Has(role.name) && !seenGroups[role.group] {
			add("buffer.groups: must contain %q for the %s role", role.group, role.name)
		}
	}
	// R2: hot-stream split + micro-batching (docs/perf-design.md §5 R2).
	if c.Buffer.HotSplit && !seenGroups["indexer"] {
		add(`buffer.hot_split: requires the "indexer" consumer group in buffer.groups (it is the group that reads the hot stream)`)
	}
	if c.Buffer.HotMaxLenApprox < 0 {
		add("buffer.hot_max_len_approx: must not be negative (0 = same as buffer.max_len_approx)")
	}
	if c.Buffer.HotMaxLenApprox > 0 && c.Buffer.MaxLenApprox > 0 &&
		c.Buffer.HotMaxLenApprox > c.Buffer.MaxLenApprox {
		add("buffer.hot_max_len_approx (%d) must not exceed buffer.max_len_approx (%d): the hot stream is a subset of the full stream",
			c.Buffer.HotMaxLenApprox, c.Buffer.MaxLenApprox)
	}
	if c.Ingest.GroupCommitWindow.D() < 0 {
		add("ingest.group_commit_window: must not be negative (0 = disabled)")
	}
	if c.Ingest.GroupCommitWindow.D() > maxGroupCommitWindow {
		add("ingest.group_commit_window: must be <= %s, got %s (the window is pure added ingest latency)",
			maxGroupCommitWindow, c.Ingest.GroupCommitWindow.D())
	}
	if c.Ingest.GroupCommitMaxBytes < 0 {
		add("ingest.group_commit_max_bytes: must not be negative")
	}
	if c.Ingest.GroupCommitMaxBytes > Size(4<<20) {
		add("ingest.group_commit_max_bytes: must not exceed the 4MiB buffer entry limit, got %d",
			c.Ingest.GroupCommitMaxBytes)
	}

	// bucket_tz.
	loc, err := time.LoadLocation(c.BucketTZ)
	if err != nil {
		add("bucket_tz: unknown time zone %q: %v", c.BucketTZ, err)
	} else if loc == nil {
		add("bucket_tz: unknown time zone %q", c.BucketTZ)
	}

	// Retention.
	if c.Retention.HotDays < 1 {
		add("retention.hot_days: must be >= 1, got %d", c.Retention.HotDays)
	}
	if c.Retention.ColdDays < 1 {
		add("retention.cold_days: must be >= 1, got %d", c.Retention.ColdDays)
	}
	if c.Retention.ColdDays < c.Retention.HotDays {
		add("retention.cold_days (%d) must not be smaller than hot_days (%d)", c.Retention.ColdDays, c.Retention.HotDays)
	}
	if _, ok := kernel.ParseLevel(c.Retention.HotMinLevel); !ok {
		add("retention.hot_min_level: unknown level %q (want DEBUG/INFO/WARN/ERROR/FATAL)", c.Retention.HotMinLevel)
	}
	if c.Retention.JanitorInterval.D() <= 0 {
		add("retention.janitor_interval: must be > 0")
	}
	if c.Retention.DDLWatchInterval.D() <= 0 {
		add("retention.ddl_watch_interval: must be > 0")
	}
	if c.Retention.DDLLookaheadDays < 0 {
		add("retention.ddl_lookahead_days: must not be negative")
	}

	// Ingest limits.
	l := c.Ingest.Limits
	positives := []struct {
		name string
		v    int64
	}{
		{"ingest.limits.max_compressed_bytes", l.MaxCompressedBytes},
		{"ingest.limits.max_decompressed_bytes", l.MaxDecompressedBytes},
		{"ingest.limits.max_records_per_batch", int64(l.MaxRecordsPerBatch)},
		{"ingest.limits.max_msg_bytes", int64(l.MaxMsgBytes)},
		{"ingest.limits.max_stack_bytes", int64(l.MaxStackBytes)},
		{"ingest.limits.max_fields", int64(l.MaxFields)},
		{"ingest.limits.max_fields_bytes", int64(l.MaxFieldsBytes)},
		{"ingest.limits.max_field_name_bytes", int64(l.MaxFieldNameBytes)},
		{"ingest.limits.max_logger_bytes", int64(l.MaxLoggerBytes)},
		{"ingest.limits.max_thread_bytes", int64(l.MaxThreadBytes)},
		{"ingest.limits.max_caller_bytes", int64(l.MaxCallerBytes)},
		{"ingest.limits.max_name_bytes", int64(l.MaxNameBytes)},
		{"ingest.limits.max_status_message_bytes", int64(l.MaxStatusMessageBytes)},
		{"ingest.limits.max_service_name_bytes", int64(l.MaxServiceNameBytes)},
		{"ingest.limits.max_instance_name_bytes", int64(l.MaxInstanceNameBytes)},
		{"ingest.limits.max_resource_field_bytes", int64(l.MaxResourceFieldBytes)},
		{"ingest.limits.ts_future_skew", int64(l.TsFutureSkew)},
		{"ingest.limits.ts_past_skew", int64(l.TsPastSkew)},
	}
	for _, p := range positives {
		if p.v <= 0 {
			add("%s: must be > 0", p.name)
		}
	}
	// The hot day tables are written with INSERT IGNORE, which turns an
	// over-long value into a silently truncated one instead of an error. A limit
	// that exceeds the column it ends up in would therefore corrupt data without
	// any signal, so every limit is capped at the DDL width of its column
	// (docs/ddl/mysql/log_hot.sql.tmpl, span_hot.sql.tmpl; the limits are bytes,
	// the VARCHAR widths are characters, so staying within them is always safe).
	// The resource attributes are the exception: their limit is a pre-truncation
	// limit of the ingest layer, not a column width, so the error text of each
	// entry names its own reason (desc).
	const textBytes = 65535 // MySQL TEXT
	const columnWidth = "the width of its hot-table/catalog column; larger values would be silently truncated by INSERT IGNORE"
	const resourcePreTruncation = "the resource-attribute pre-truncation limit; the catalog layer applies the narrower column widths itself"
	for _, p := range []struct {
		name string
		v    int64
		max  int64
		desc string
	}{
		{"ingest.limits.max_msg_bytes", int64(l.MaxMsgBytes), textBytes, columnWidth},
		{"ingest.limits.max_stack_bytes", int64(l.MaxStackBytes), textBytes, columnWidth},
		{"ingest.limits.max_fields_bytes", int64(l.MaxFieldsBytes), textBytes, columnWidth},
		{"ingest.limits.max_logger_bytes", int64(l.MaxLoggerBytes), 255, columnWidth},
		{"ingest.limits.max_thread_bytes", int64(l.MaxThreadBytes), 128, columnWidth},
		{"ingest.limits.max_caller_bytes", int64(l.MaxCallerBytes), 255, columnWidth},
		{"ingest.limits.max_name_bytes", int64(l.MaxNameBytes), 255, columnWidth},
		{"ingest.limits.max_status_message_bytes", int64(l.MaxStatusMessageBytes), 512, columnWidth},
		{"ingest.limits.max_service_name_bytes", int64(l.MaxServiceNameBytes), 128, columnWidth},
		{"ingest.limits.max_instance_name_bytes", int64(l.MaxInstanceNameBytes), 128, columnWidth},
		{"ingest.limits.max_resource_field_bytes", int64(l.MaxResourceFieldBytes), 255, resourcePreTruncation},
	} {
		if p.v > p.max {
			add("%s: must be <= %d (%s), got %d", p.name, p.max, p.desc, p.v)
		}
	}
	// The read paths (hot day-table routing, manifest bucket guard, cold reader)
	// widen a query window by at most 24h into the past and 5min into the future
	// (docs/storage.md). A larger accepted skew would store records that no query
	// can find, so the ingest window must stay inside those bounds.
	if l.TsPastSkew > Duration(24*time.Hour) {
		add("ingest.limits.ts_past_skew: must be <= 24h (read paths widen windows by 24h), got %s", time.Duration(l.TsPastSkew))
	}
	if l.TsFutureSkew > Duration(5*time.Minute) {
		add("ingest.limits.ts_future_skew: must be <= 5m (read paths widen windows by 5min), got %s", time.Duration(l.TsFutureSkew))
	}
	if c.Ingest.EntryTargetBytes <= 0 {
		add("ingest.entry_target_bytes: must be > 0")
	}
	if c.Ingest.MaxServicesPerApp < 1 {
		add("ingest.max_services_per_app: must be >= 1, got %d", c.Ingest.MaxServicesPerApp)
	}
	if c.Ingest.MaxInflightBytes > 0 && c.Ingest.MaxInflightBytes < Size(c.Ingest.Limits.MaxDecompressedBytes) {
		add("ingest.max_inflight_bytes (%d) must be at least ingest.limits.max_decompressed_bytes (%d) so one maximum-size batch is always admissible",
			c.Ingest.MaxInflightBytes, c.Ingest.Limits.MaxDecompressedBytes)
	}
	if c.Ingest.BackpressureMemoryRatio < 0 || c.Ingest.BackpressureMemoryRatio > 1 {
		add("ingest.backpressure_memory_ratio: must be in [0,1], got %v", c.Ingest.BackpressureMemoryRatio)
	}

	// Chunker.
	if c.Chunker.SegmentTargetRawBytes <= 0 {
		add("chunker.segment_target_raw_bytes: must be > 0")
	}
	if c.Chunker.SegmentMaxAge.D() <= 0 {
		add("chunker.segment_max_age: must be > 0")
	}
	if c.Chunker.BlockRawBytes <= 0 {
		add("chunker.block_raw_bytes: must be > 0")
	}
	if c.Chunker.MaxOpenRawBytes <= 0 {
		add("chunker.max_open_raw_bytes: must be > 0")
	}
	if c.Chunker.ReadBatch < 1 {
		add("chunker.read_batch: must be >= 1")
	}
	if c.Chunker.LeaseTTL.D() <= 0 {
		add("chunker.lease_ttl: must be > 0")
	}
	if c.Chunker.UploadRetries < 1 {
		add("chunker.upload_retries: must be >= 1")
	}
	if c.Chunker.MaxOpenBuilders < 1 {
		add("chunker.max_open_builders: must be >= 1, got %d", c.Chunker.MaxOpenBuilders)
	}
	if c.Chunker.BuilderOverheadBytes <= 0 {
		add("chunker.builder_overhead_bytes: must be > 0")
	}
	if c.Chunker.MaxPendingBuilders < 1 {
		add("chunker.max_pending_builders: must be >= 1, got %d", c.Chunker.MaxPendingBuilders)
	}
	if c.Chunker.MaxPendingSpoolBytes <= 0 {
		add("chunker.max_pending_spool_bytes: must be > 0")
	}
	if strings.TrimSpace(c.Chunker.DeadLetterPrefix) == "" {
		add("chunker.dead_letter_prefix: must not be empty (default dlq/)")
	}

	// Indexer.
	if c.Indexer.BatchRows < 1 {
		add("indexer.batch_rows: must be >= 1")
	}
	if c.Indexer.ReadBatch < 1 {
		add("indexer.read_batch: must be >= 1")
	}
	if c.Indexer.LeaseTTL.D() <= 0 {
		add("indexer.lease_ttl: must be > 0")
	}
	if c.Indexer.MissingTableSkip && c.Indexer.MissingTableSkipAfter.D() <= 0 {
		add("indexer.missing_table_skip_after: must be positive when missing_table_skip is true")
	}
	if strings.TrimSpace(c.Indexer.DeadLetterPrefix) == "" {
		add("indexer.dead_letter_prefix: must not be empty (default dlq/)")
	}

	// Compactor.
	if c.Compactor.MinSegments < 2 {
		add("compactor.min_segments: must be >= 2, got %d", c.Compactor.MinSegments)
	}
	if c.Compactor.MaxMergedRawBytes <= 0 {
		add("compactor.max_merged_raw_bytes: must be > 0")
	}
	if c.Compactor.Interval.D() <= 0 {
		add("compactor.interval: must be > 0")
	}
	if c.Compactor.BatchLimit < 1 {
		add("compactor.batch_limit: must be >= 1")
	}
	if c.Compactor.BlockRawBytes <= 0 {
		add("compactor.block_raw_bytes: must be > 0")
	}
	// C1 (perf/c1-compactor): merge pipeline knobs.
	if c.Compactor.Workers < 1 {
		add("compactor.workers: must be >= 1, got %d", c.Compactor.Workers)
	}
	if c.Compactor.ReadAhead < 1 {
		add("compactor.read_ahead: must be >= 1, got %d", c.Compactor.ReadAhead)
	}
	if c.Compactor.ReadConcurrency < 1 {
		add("compactor.read_concurrency: must be >= 1, got %d", c.Compactor.ReadConcurrency)
	}
	if c.Compactor.WholeReadMaxBytes < 0 {
		add("compactor.whole_read_max_bytes: must not be negative")
	}
	if c.Compactor.MaxInflightRawBytes < 0 {
		add("compactor.max_inflight_raw_bytes: must not be negative")
	}

	// C2 (perf/c2-streaming): tiered (open-hour) compaction.
	if c.Compactor.EarlyMinSegments < 2 {
		add("compactor.early_min_segments: must be >= 2, got %d", c.Compactor.EarlyMinSegments)
	}
	if c.Compactor.EarlyAge.D() <= 0 {
		add("compactor.early_age: must be > 0")
	}

	// Query.
	if c.Query.Timeout.D() <= 0 {
		add("query.timeout: must be > 0")
	}
	if c.Query.ScanBudgetBytes < 0 || c.Query.ScanBudgetSegments < 0 {
		add("query: scan budgets must not be negative")
	}
	if c.Roles.Has(RoleQuery) {
		if len(c.Query.CursorSecret) < 16 {
			add("query.cursor_secret: required for the query role and must be at least 16 characters (or GOLOG_CURSOR_SECRET)")
		} else if !c.Dev && isWeakSecret(c.Query.CursorSecret) {
			add("query.cursor_secret: placeholder or weak secret is rejected in production; generate one or use GOLOG_CURSOR_SECRET")
		}
	}
	if c.Query.Concurrency < 1 {
		add("query.concurrency: must be >= 1")
	}
	// Q1 cold block-read pipeline (docs/perf-design.md §3).
	if c.Query.InitialWindow < 1 {
		add("query.initial_window: must be >= 1, got %d", c.Query.InitialWindow)
	}
	if c.Query.InitialWindow > c.Query.Concurrency {
		add("query.initial_window (%d) must not exceed query.concurrency (%d): the window grows up to the per-query bound",
			c.Query.InitialWindow, c.Query.Concurrency)
	}
	if c.Query.DecodeConcurrency < 0 {
		add("query.decode_concurrency: must not be negative (0 means GOMAXPROCS)")
	}
	if c.Query.CoalesceGapBytes < 1 {
		add("query.coalesce_gap_bytes: must be >= 1, got %d", c.Query.CoalesceGapBytes)
	}
	if c.Query.HedgeAfter.D() < 0 {
		add("query.hedge_after: must not be negative (0 disables hedging)")
	}
	// Q2 process-wide read gate (docs/perf-design.md §3). 0 disables the gate.
	if c.Query.GlobalConcurrency < 0 {
		add("query.global_concurrency: must not be negative (0 disables the gate)")
	}
	if c.Query.GlobalReserved < 0 {
		add("query.global_reserved: must not be negative")
	}
	if c.Query.GlobalConcurrency > 0 {
		if c.Query.GlobalReserved >= c.Query.GlobalConcurrency {
			add("query.global_reserved (%d) must be smaller than query.global_concurrency (%d): the reserved slots are part of the gate",
				c.Query.GlobalReserved, c.Query.GlobalConcurrency)
		}
		if c.Query.Concurrency > c.Query.GlobalConcurrency {
			add("query.concurrency (%d) must not exceed query.global_concurrency (%d): a single query cannot hold more shares than the whole process",
				c.Query.Concurrency, c.Query.GlobalConcurrency)
		}
	}
	if c.Query.QueueTimeout.D() < 0 {
		add("query.queue_timeout: must not be negative (0 waits until the request context ends)")
	}
	if c.Query.FooterCacheSize < 1 {
		add("query.footer_cache_size: must be >= 1")
	}
	if c.Query.FooterCacheBytes < 0 {
		add("query.footer_cache_bytes: must not be negative")
	}
	// F2 (perf/f2-footer-tier): layered footer cache, prewarm and disk L2.
	if c.Query.FooterIndexCacheBytes < 0 {
		add("query.footer_index_cache_bytes: must not be negative")
	}
	if c.Query.BlockCacheBytes < 0 {
		add("query.block_cache_bytes: must not be negative")
	}
	if c.Query.FooterWarmWindow.D() < 0 {
		add("query.footer_warm_window: must not be negative (0 disables the prewarmer)")
	}
	if c.Query.FooterWarmWindow.D() > 0 {
		if c.Query.FooterWarmConcurrency < 1 {
			add("query.footer_warm_concurrency: must be >= 1, got %d", c.Query.FooterWarmConcurrency)
		}
		if c.Query.FooterWarmInterval.D() <= 0 {
			add("query.footer_warm_interval: must be > 0 when the prewarmer is enabled")
		}
	}
	if c.Query.FooterDiskCacheBytes < 0 {
		add("query.footer_disk_cache_bytes: must not be negative")
	}
	if c.Query.FooterDiskCacheDir != "" && c.Query.FooterDiskCacheBytes == 0 {
		add("query.footer_disk_cache_bytes: must be > 0 when query.footer_disk_cache_dir is set")
	}
	if c.Query.MaxLookupFooterReads < 1 {
		add("query.max_lookup_footer_reads: must be >= 1, got %d", c.Query.MaxLookupFooterReads)
	}
	if c.Query.MaxSpansPerTrace < 1 {
		add("query.max_spans_per_trace: must be >= 1, got %d", c.Query.MaxSpansPerTrace)
	}
	if c.Query.MaxByTraceSpans < 1 {
		add("query.max_by_trace_spans: must be >= 1, got %d", c.Query.MaxByTraceSpans)
	}
	if c.Query.MaxKeywordScanRows < 1 {
		add("query.max_keyword_scan_rows: must be >= 1, got %d", c.Query.MaxKeywordScanRows)
	}
	if c.Query.MaxLimit < 1 || c.Query.MaxLimit > MaxQueryPageLimit {
		add("query.max_limit: must be in [1,%d] (the query page-size hard cap), got %d",
			MaxQueryPageLimit, c.Query.MaxLimit)
	}
	if c.Query.StreamWriteTimeout.D() <= 0 {
		add("query.stream_write_timeout: must be > 0 (a stalled Live Tail client must time out)")
	}
	if c.Query.MaxStreams < 1 {
		add("query.max_streams: must be >= 1, got %d", c.Query.MaxStreams)
	}
	for _, w := range []struct {
		name string
		d    time.Duration
	}{
		{"query.window.hot_keyword", c.Query.Window.HotKeyword.D()},
		{"query.window.cold", c.Query.Window.Cold.D()},
		{"query.window.cold_no_service", c.Query.Window.ColdNoService.D()},
		{"query.window.trace_id", c.Query.Window.TraceID.D()},
		{"query.window.trace_list", c.Query.Window.TraceList.D()},
		{"query.window.trace_detail", c.Query.Window.TraceDetail.D()},
		{"query.window.stats", c.Query.Window.Stats.D()},
		{"query.window.context", c.Query.Window.Context.D()},
	} {
		if w.d <= 0 {
			add("%s: must be > 0", w.name)
		}
	}

	// MCP endpoint (docs/mcp.md). The endpoint is off by default; its token
	// entries are validated even when disabled so a config-check catches a broken
	// rollout before it is switched on.
	c.validateMCP(add)

	// Logging.
	if _, ok := kernel.ParseLevel(c.Logging.Level); !ok {
		add("logging.level: unknown level %q (want debug/info/warn/error)", c.Logging.Level)
	}
	if len(errs) == 0 {
		return nil
	}
	return fmt.Errorf("invalid configuration:\n  - %s", joinErrors(errs))
}

// validateMCP checks the query.mcp section (docs/mcp.md §4).
func (c *Config) validateMCP(add func(string, ...any)) {
	m := c.Query.MCP
	if m.Enabled && !c.HTTP.AuthDisabled && len(m.Tokens) == 0 {
		add("query.mcp.tokens: the MCP endpoint needs at least one token (or http.auth_disabled for development)")
	}
	if m.MaxResultBytes < 0 || m.MaxResultBytes > MaxMCPResultBytes {
		add("query.mcp.max_result_bytes: must be in [0,%d], got %d", MaxMCPResultBytes, m.MaxResultBytes)
	}
	if m.MaxResultBytes > 0 && m.MaxResultBytes < 1024 {
		add("query.mcp.max_result_bytes: must be >= 1024 when set, got %d", m.MaxResultBytes)
	}
	if m.DefaultLimit < 1 || m.DefaultLimit > MaxQueryPageLimit {
		add("query.mcp.default_limit: must be in [1,%d], got %d", MaxQueryPageLimit, m.DefaultLimit)
	} else if m.Enabled && c.Query.MaxLimit > 0 && m.DefaultLimit > c.Query.MaxLimit {
		add("query.mcp.default_limit: must not exceed query.max_limit (%d), got %d", c.Query.MaxLimit, m.DefaultLimit)
	}
	if m.RateLimitPerMin < 0 {
		add("query.mcp.rate_limit_per_min: must not be negative (0 disables the limit)")
	}
	for i, origin := range m.AllowedOrigins {
		origin = strings.TrimSpace(origin)
		if origin == "" {
			add("query.mcp.allowed_origins[%d]: empty origin", i)
			continue
		}
		if origin == "*" {
			add("query.mcp.allowed_origins[%d]: \"*\" would disable the origin check; list the exact origins instead", i)
			continue
		}
		if hasURLPath(origin) {
			add("query.mcp.allowed_origins[%d]: must be an origin (scheme://host[:port]) or a host, not a URL with a path: %q", i, origin)
		}
	}
	seenNames := make(map[string]bool, len(m.Tokens))
	seenTokens := make(map[string]bool, len(m.Tokens))
	for i, tok := range m.Tokens {
		name := strings.TrimSpace(tok.Name)
		if name == "" {
			add("query.mcp.tokens[%d].name: must not be empty (it identifies the token in the audit log)", i)
		} else if seenNames[name] {
			add("query.mcp.tokens[%d].name: duplicate token name %q", i, name)
		}
		seenNames[name] = true

		token := strings.TrimSpace(tok.Token)
		switch {
		case token == "" && strings.TrimSpace(tok.TokenFile) == "":
			add("query.mcp.tokens[%d]: one of token or token_file is required", i)
		case token != "" && strings.TrimSpace(tok.TokenFile) != "" && !tok.tokenResolved:
			add("query.mcp.tokens[%d]: set only one of token and token_file", i)
		case len(token) < MinMCPTokenLen:
			add("query.mcp.tokens[%d].token: must be at least %d characters (it grants read access to the token scope)", i, MinMCPTokenLen)
		case !c.Dev && isWeakSecret(token):
			add("query.mcp.tokens[%d].token: placeholder or weak token is rejected in production; generate a real token", i)
		}
		if token != "" {
			if seenTokens[token] {
				add("query.mcp.tokens[%d].token: duplicate token value", i)
			}
			seenTokens[token] = true
		}
		if len(tok.Apps) == 0 && len(tok.Services) == 0 {
			add("query.mcp.tokens[%d] (%q): apps and services are both empty; set at least one (apps: [\"*\"] for every service)", i, name)
		}
	}
}

// containsToken reports whether list contains s.
func containsToken(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// hasURLPath reports whether origin carries a path, query or fragment.
func hasURLPath(origin string) bool {
	if !strings.Contains(origin, "://") {
		return strings.ContainsAny(origin, "/?#")
	}
	rest := origin[strings.Index(origin, "://")+3:]
	return strings.ContainsAny(rest, "/?#")
}

// joinErrors renders a list of errors one per line.
func joinErrors(errs []error) string {
	parts := make([]string, len(errs))
	for i, err := range errs {
		parts[i] = err.Error()
	}
	return strings.Join(parts, "\n  - ")
}
