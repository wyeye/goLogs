// Package config loads and validates the golog-server configuration
// (docs/architecture.md §9): one YAML file, environment overrides for secrets
// and ${ENV} expansion in every string value.
//
// The file is decoded strictly: an unknown key is an error, so a typo in a
// production config fails at startup instead of being silently ignored.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Deployment roles of the single golog-server binary (docs/architecture.md §2.2,
// docs/decisions.md D-10).
const (
	// RoleCollector ingests logs and spans into the DurableBuffer.
	RoleCollector = "collector"
	// RoleChunker seals S3 segments from the buffer.
	RoleChunker = "chunker"
	// RoleIndexer writes hot (WARN+) rows into the relational day tables.
	RoleIndexer = "indexer"
	// RoleCompactor merges small segments.
	RoleCompactor = "compactor"
	// RoleRetention expires segments and watches the day tables.
	RoleRetention = "retention"
	// RoleQuery serves the query/admin HTTP API and the Web UI.
	RoleQuery = "query"
	// RoleAll is the shorthand for every role (development).
	RoleAll = "all"
)

// AllRoles lists every deployable role in startup order.
func AllRoles() []string {
	return []string{RoleCollector, RoleChunker, RoleIndexer, RoleCompactor, RoleRetention, RoleQuery}
}

// Roles is the --roles list. YAML accepts a scalar ("all",
// "collector,chunker") or a sequence (["collector", "chunker"]).
type Roles []string

// UnmarshalYAML implements yaml.Unmarshaler.
func (r *Roles) UnmarshalYAML(node *yaml.Node) error {
	switch node.Kind {
	case yaml.ScalarNode:
		raw := strings.TrimSpace(node.Value)
		if raw == "" || raw == "null" || raw == "~" {
			*r = nil
			return nil
		}
		parts := strings.Split(raw, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
		*r = out
		return nil
	case yaml.SequenceNode:
		out := make([]string, 0, len(node.Content))
		for _, item := range node.Content {
			if item.Kind != yaml.ScalarNode {
				return fmt.Errorf("config: roles at line %d must be strings", item.Line)
			}
			if v := strings.TrimSpace(item.Value); v != "" {
				out = append(out, v)
			}
		}
		*r = out
		return nil
	default:
		return fmt.Errorf("config: roles at line %d must be a string or a list", node.Line)
	}
}

// Has reports whether the (normalised) list contains role.
func (r Roles) Has(role string) bool {
	for _, got := range r {
		if got == role {
			return true
		}
	}
	return false
}

// Names returns the roles as a plain slice.
func (r Roles) Names() []string { return []string(r) }

// ParseRoles parses a comma-separated role list ("all" expands to every role).
// It is the implementation of the --roles flag.
func ParseRoles(raw string) (Roles, error) {
	parts := strings.Split(raw, ",")
	return normalizeRoles(parts)
}

// String returns the comma-separated role list.
func (r Roles) String() string { return strings.Join(r, ",") }

// normalizeRoles lower-cases and de-duplicates the list, expands "all" and
// validates every name. The result is in AllRoles order.
func normalizeRoles(in []string) (Roles, error) {
	if len(in) == 0 {
		return nil, errors.New("config: roles must not be empty (e.g. roles: [collector, chunker] or roles: all)")
	}
	seen := make(map[string]bool, len(in))
	all := false
	for _, raw := range in {
		name := strings.ToLower(strings.TrimSpace(raw))
		switch name {
		case "":
			continue
		case RoleAll, "*":
			all = true
		case RoleCollector, RoleChunker, RoleIndexer, RoleCompactor, RoleRetention, RoleQuery:
			seen[name] = true
		default:
			return nil, fmt.Errorf("config: unknown role %q (want one of %s or %q)",
				raw, strings.Join(AllRoles(), ", "), RoleAll)
		}
	}
	if all {
		return Roles(AllRoles()), nil
	}
	if len(seen) == 0 {
		return nil, errors.New("config: roles must not be empty")
	}
	out := make(Roles, 0, len(seen))
	for _, name := range AllRoles() {
		if seen[name] {
			out = append(out, name)
		}
	}
	return out, nil
}

// Object store backend types of storage.type (docs/operations.md §2).
const (
	// StorageTypeS3 is the S3-compatible object store (the default).
	StorageTypeS3 = "s3"
	// StorageTypeLocal is the local file system store: single-node deployments
	// and development (docs/operations.md §2.3).
	StorageTypeLocal = "local"
)

// Storage selects the object store backend that holds the segments
// (docs/storage.md §5). The default, also used when type is empty, is s3.
type Storage struct {
	// Type is "s3" (default) or "local".
	Type string `yaml:"type"`
	// Local configures the local file system store (storage.type: local).
	Local LocalStorage `yaml:"local"`
}

// LocalStorage configures the local file system store.
type LocalStorage struct {
	// Dir is the root directory of the store; it is created when missing and
	// must be on a local disk (not on NFS).
	Dir string `yaml:"dir"`
}

// IsS3 reports whether the S3 backend is selected (an empty type means s3, so
// configurations written before storage.type existed keep working).
func (s Storage) IsS3() bool {
	t := strings.ToLower(strings.TrimSpace(s.Type))
	return t == "" || t == StorageTypeS3
}

// IsLocal reports whether the local file system backend is selected.
func (s Storage) IsLocal() bool {
	return strings.ToLower(strings.TrimSpace(s.Type)) == StorageTypeLocal
}

// Config is the whole golog-server configuration. See deploy/golog.example.yaml
// for a documented example and docs/operations.md for the reference.
type Config struct {
	// Dev explicitly selects development mode. Production is the default:
	// Validate rejects placeholder/weak credentials, http.auth_disabled and
	// s3.insecure_skip_verify unless Dev is true (--dev, dev: true or GOLOG_DEV).
	Dev       bool      `yaml:"dev"`
	Roles     Roles     `yaml:"roles"`
	Node      Node      `yaml:"node"`
	HTTP      HTTP      `yaml:"http"`
	Database  Database  `yaml:"database"`
	MySQL     MySQL     `yaml:"mysql"`
	Redis     Redis     `yaml:"redis"`
	Storage   Storage   `yaml:"storage"`
	S3        S3        `yaml:"s3"`
	Buffer    Buffer    `yaml:"buffer"`
	BucketTZ  string    `yaml:"bucket_tz"`
	Retention Retention `yaml:"retention"`
	Ingest    Ingest    `yaml:"ingest"`
	Chunker   Chunker   `yaml:"chunker"`
	Indexer   Indexer   `yaml:"indexer"`
	Compactor Compactor `yaml:"compactor"`
	Query     Query     `yaml:"query"`
	Logging   Logging   `yaml:"logging"`

	// validated records that Validate ran on this configuration (a loaded
	// production config). It lets the composition root distinguish a validated
	// production config from a programmatic development/test Config.
	validated bool
}

// Node identifies this process.
type Node struct {
	// ID overrides the default "<hostname>-<pid>" node name. It is the lease
	// owner of the snowflake node id and the usage_hourly.node_id, so it must be
	// unique among running processes.
	ID string `yaml:"id"`
}

// HTTP configures the one HTTP server of the process.
type HTTP struct {
	// Listen is the listen address, e.g. ":8080" or "127.0.0.1:0".
	Listen string `yaml:"listen"`
	// BasePath mounts the whole HTTP surface (console API, Web UI, /healthz,
	// /readyz, /metrics, /mcp and the Collector) under one URL prefix, e.g.
	// "/gologs" for https://host/gologs/ (docs/operations.md §2.4). Empty or
	// "/" (default) serves everything from the root. The prefix is stripped
	// inside the process, so a reverse proxy must forward it unchanged instead
	// of stripping it. The Web UI has to be built with the same prefix
	// (GOLOG_WEB_BASE) because its asset and API URLs are absolute.
	BasePath string `yaml:"base_path"`
	// ReadHeaderTimeout bounds reading the request headers.
	ReadHeaderTimeout Duration `yaml:"read_header_timeout"`
	// ReadTimeout bounds reading a whole request.
	ReadTimeout Duration `yaml:"read_timeout"`
	// WriteTimeout bounds writing a response. Keep 0 (the default) when the
	// query role is enabled: Live Tail SSE streams are long-lived and a write
	// deadline would cut them off.
	WriteTimeout Duration `yaml:"write_timeout"`
	// IdleTimeout is the keep-alive idle timeout.
	IdleTimeout Duration `yaml:"idle_timeout"`
	// ShutdownTimeout bounds the graceful shutdown.
	ShutdownTimeout Duration `yaml:"shutdown_timeout"`
	// TLSCert and TLSKey enable in-process TLS when both are set.
	TLSCert string `yaml:"tls_cert"`
	TLSKey  string `yaml:"tls_key"`
	// ConsoleTokens are the console/query API tokens (docs/architecture.md §8).
	// Prefer GOLOG_CONSOLE_TOKENS or console_tokens_file in production.
	ConsoleTokens []string `yaml:"console_tokens"`
	// ConsoleTokensFile is a file with one token per line (blank lines and
	// lines starting with '#' are ignored). Tokens from both sources are merged.
	ConsoleTokensFile string `yaml:"console_tokens_file"`
	// ReadonlyConsoleTokens grant read-only access to the console/query API.
	// Management writes (/api/v1/apps writes, retention-policies PUT and
	// /api/v1/ops/*) still require a full ConsoleTokens credential.
	ReadonlyConsoleTokens []string `yaml:"readonly_console_tokens"`
	// ReadonlyConsoleTokensFile is the file counterpart of
	// ReadonlyConsoleTokens (same format as ConsoleTokensFile).
	ReadonlyConsoleTokensFile string `yaml:"readonly_console_tokens_file"`
	// RateLimitPerMin bounds requests per console/query/admin token per minute
	// (default 600; 0 disables the limiter).
	RateLimitPerMin int `yaml:"rate_limit_per_min"`
	// AuthDisabled disables console authentication. Development only.
	AuthDisabled bool `yaml:"auth_disabled"`
	// MetricsToken protects /metrics and the detailed /readyz report
	// (docs/architecture.md §7): when set, both require
	// "Authorization: Bearer <token>". /healthz stays open and an anonymous
	// /readyz answers a bare ok/fail. Empty = no protection (development).
	MetricsToken string `yaml:"metrics_token"`
}

// Database configures the relational database (the metadata store, every
// repository and the hot day tables). It is the dialect-neutral section;
// the mysql section below is its backward-compatible alias, so an existing
// configuration keeps working unchanged.
type Database struct {
	// Driver selects the SQL dialect: "mysql" (default), "goldendb" or
	// "postgres" ("postgresql"/"pg" are accepted aliases).
	Driver string `yaml:"driver"`
	// DSN is the driver connection string: a go-sql-driver DSN for
	// mysql/goldendb, e.g.
	// "golog:secret@tcp(127.0.0.1:3306)/golog?parseTime=false", or a libpq DSN
	// for postgres, e.g.
	// "postgres://golog:secret@127.0.0.1:5432/golog?sslmode=disable".
	DSN string `yaml:"dsn"`
	// Schema is the PostgreSQL schema searched first (default "public"). It is
	// applied as the session search_path. Ignored by mysql/goldendb, which take
	// their schema from the DSN.
	Schema string `yaml:"schema"`
	// MaxOpenConns is the connection pool size (default 32).
	MaxOpenConns int `yaml:"max_open_conns"`
	// MaxIdleConns is the idle pool size (default 16).
	MaxIdleConns int `yaml:"max_idle_conns"`
	// ConnMaxLifetime is the maximum connection lifetime (default 30m).
	ConnMaxLifetime Duration `yaml:"conn_max_lifetime"`
	// ConnMaxIdleTime is the maximum idle time of a connection (default 5m).
	ConnMaxIdleTime Duration `yaml:"conn_max_idle_time"`
	// DDLDSN is the optional connection string of a dedicated DDL account
	// (same format as DSN, same driver and database). When set, golog-server
	// creates the missing hot day tables itself (at start-up and in the hourly
	// retention check) over a short-lived connection opened with this account;
	// the application account (DSN) keeps DML rights only. It only ever runs
	// CREATE TABLE IF NOT EXISTS: day tables are never dropped and static
	// tables are never created through it. Empty (default) = the DBA or
	// "golog-ddl apply" creates the tables (docs/storage.md §4.2). Prefer
	// GOLOG_DB_DDL_DSN over the file; it contains a password.
	DDLDSN string `yaml:"ddl_dsn"`
}

// MySQL configures the relational database through its legacy (MySQL 8.0 /
// GoldenDB) section. Every key is the backward-compatible alias of its database
// counterpart; prefer the database section in new configurations.
type MySQL struct {
	// DSN is the go-sql-driver DSN, e.g.
	// "golog:secret@tcp(127.0.0.1:3306)/golog?parseTime=false".
	DSN string `yaml:"dsn"`
	// Dialect is "mysql" (default) or "goldendb"; it is the alias of
	// database.driver.
	Dialect string `yaml:"dialect"`
	// MaxOpenConns is the connection pool size (default 32).
	MaxOpenConns int `yaml:"max_open_conns"`
	// MaxIdleConns is the idle pool size (default 16).
	MaxIdleConns int `yaml:"max_idle_conns"`
	// ConnMaxLifetime is the maximum connection lifetime (default 30m).
	ConnMaxLifetime Duration `yaml:"conn_max_lifetime"`
	// ConnMaxIdleTime is the maximum idle time of a connection (default 5m).
	ConnMaxIdleTime Duration `yaml:"conn_max_idle_time"`
}

// ResolveDatabase returns the effective relational database settings: the
// database section wins field by field and the legacy mysql section fills the
// rest, so both spellings configure exactly the same pool.
func (c Config) ResolveDatabase() Database {
	out := c.Database
	out.Driver = strings.ToLower(strings.TrimSpace(out.Driver))
	if out.Driver == "" {
		out.Driver = strings.ToLower(strings.TrimSpace(c.MySQL.Dialect))
	}
	if out.Driver == "" {
		out.Driver = "mysql"
	}
	if out.DSN == "" {
		out.DSN = c.MySQL.DSN
	}
	if out.MaxOpenConns == 0 {
		out.MaxOpenConns = c.MySQL.MaxOpenConns
	}
	if out.MaxIdleConns == 0 {
		out.MaxIdleConns = c.MySQL.MaxIdleConns
	}
	if out.ConnMaxLifetime == 0 {
		out.ConnMaxLifetime = c.MySQL.ConnMaxLifetime
	}
	if out.ConnMaxIdleTime == 0 {
		out.ConnMaxIdleTime = c.MySQL.ConnMaxIdleTime
	}
	out.Schema = strings.TrimSpace(out.Schema)
	return out
}

// Redis configures the Redis client (DurableBuffer, leases, quota, Live Tail).
type Redis struct {
	// Addrs are the addresses. One address means standalone; MasterName set
	// means sentinel; more than one address without MasterName means cluster.
	Addrs []string `yaml:"addrs"`
	// Username and Password authenticate the connection.
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	// DB selects the logical database (standalone only).
	DB int `yaml:"db"`
	// MasterName enables sentinel mode.
	MasterName string `yaml:"master_name"`
	// TLS enables TLS.
	TLS bool `yaml:"tls"`
	// Prefix is prepended to every key (default "golog:"; tests use
	// "golog:test:<task>:").
	Prefix string `yaml:"prefix"`
	// PoolSize is the connection pool size (default 64; app.openMiddleware raises
	// it further when the buffer consumers need more connections).
	PoolSize int `yaml:"pool_size"`
	// DialTimeout, ReadTimeout, WriteTimeout default to 5s.
	DialTimeout  Duration `yaml:"dial_timeout"`
	ReadTimeout  Duration `yaml:"read_timeout"`
	WriteTimeout Duration `yaml:"write_timeout"`
}

// S3 configures the S3-compatible object store holding glseg segments.
type S3 struct {
	// Endpoint is host[:port] without a scheme, e.g. "s3.internal:9000".
	Endpoint string `yaml:"endpoint"`
	// AccessKey and SecretKey are the static credentials.
	AccessKey string `yaml:"access_key"`
	SecretKey string `yaml:"secret_key"`
	// Region is the S3 region (default "us-east-1").
	Region string `yaml:"region"`
	// UseSSL enables TLS.
	UseSSL bool `yaml:"use_ssl"`
	// PathStyle forces path-style bucket addressing (most self-hosted stores).
	PathStyle bool `yaml:"path_style"`
	// Bucket is the single bucket all segments live in.
	Bucket string `yaml:"bucket"`
	// CAFile is an optional PEM bundle trusted in addition to the system CAs.
	CAFile string `yaml:"ca_file"`
	// InsecureSkipVerify disables TLS verification. Development only.
	InsecureSkipVerify bool `yaml:"insecure_skip_verify"`
	// CreateBucket creates the bucket at startup when missing. Development only.
	CreateBucket bool `yaml:"create_bucket"`
	// Timeout is the per-request timeout (default 60s).
	Timeout Duration `yaml:"timeout"`
	// MaxRetries is the number of retries of transient failures (default 3).
	MaxRetries int `yaml:"max_retries"`
	// MaxIdleConnsPerHost is the size of the idle connection pool per S3 host
	// (default max(64, query.global_concurrency), computed by the composition
	// root when unset). It must be at least the process-wide cold-read
	// concurrency, otherwise every read pays a reconnect/TLS handshake
	// (docs/perf-design.md §3 Q2).
	MaxIdleConnsPerHost int `yaml:"max_idle_conns_per_host"`
	// UploadPartSize is the multipart part size of known-size large uploads
	// (default 16MiB, s3.upload_part_size). Objects up to one part are uploaded
	// with a single PUT, so small objects are unaffected.
	UploadPartSize Size `yaml:"upload_part_size"`
	// UploadConcurrency is the number of parts uploaded in parallel for a
	// known-size large object (default 4, s3.upload_concurrency).
	UploadConcurrency int `yaml:"upload_concurrency"`
}

// Buffer configures the Redis Streams DurableBuffer (docs/architecture.md §3.1).
type Buffer struct {
	// Partitions is the number of streams (default 16).
	Partitions int `yaml:"partitions"`
	// Groups are the consumer groups created per partition (default
	// [chunker, indexer]).
	Groups []string `yaml:"groups"`
	// ClaimMinIdle is the minimum idle time for claiming pending entries during
	// recovery (default 0: the partition lease guarantees the previous owner is
	// gone).
	ClaimMinIdle Duration `yaml:"claim_min_idle"`
	// TrimInterval is how often the buffer trimmer removes entries every group
	// has acknowledged (default 60s).
	TrimInterval Duration `yaml:"trim_interval"`
	// MaxLenApprox is the emergency hard cap on entries per stream, enforced by
	// the trimmer with XTRIM MAXLEN (0 = derive 2× ingest.max_partition_len,
	// negative = no cap). It is NOT applied on XADD: a stream is never trimmed
	// below a group's pending entries unless the cap is exceeded, and that case
	// is logged as an ERROR and counted (docs/architecture.md §3.1).
	MaxLenApprox int64 `yaml:"max_len_approx"`
	// Compression is the payload codec written to the stream: "none" (default,
	// raw NDJSON) or "zstd" (docs/perf-design.md §5 R1). Consumers always decode
	// both, so mixed raw/zstd streams are safe. Default none: enable zstd only
	// after validating the ratio and CPU cost on real logs.
	Compression string `yaml:"compression"`
	// CompressMinBytes is the smallest payload that is compressed (default
	// 4096); smaller batches keep their raw bytes.
	CompressMinBytes int `yaml:"compress_min_bytes"`
	// ZstdLevel is the zstd compression level 1..9 (default 1), mapped to the
	// klauspost speed tiers.
	ZstdLevel int `yaml:"zstd_level"`
	// HotSplit writes the hot subset of every entry (logs at or above the
	// service's hot_min_level plus every span) to a second stream "hot:{p}" in
	// the same transaction, and makes the indexer group read that stream instead
	// of the full one (docs/perf-design.md §5 R2). Default false = today's single
	// stream. Both stream keys carry the partition hash tag in either mode, so
	// toggling the switch never moves data; draining procedure see
	// docs/operations.md.
	HotSplit bool `yaml:"hot_split"`
	// HotMaxLenApprox is the emergency hard cap (XTRIM MAXLEN) of the hot stream
	// in entries. 0 = same as buffer.max_len_approx, negative = no cap. The hot
	// stream holds only the few percent of records the indexer indexes, so a
	// proportionally smaller cap is safe; like max_len_approx it is only applied
	// by the trimmer, never on XADD.
	HotMaxLenApprox int64 `yaml:"hot_max_len_approx"`
}

// Retention configures hot/cold retention and the DBA table watch
// (docs/storage.md §4).
type Retention struct {
	// HotDays is the relational hot-table retention (default 15).
	HotDays int `yaml:"hot_days"`
	// ColdDays is the S3 segment retention (default 180).
	ColdDays int `yaml:"cold_days"`
	// HotMinLevel is the lowest level indexed into the hot tables (default WARN).
	HotMinLevel string `yaml:"hot_min_level"`
	// JanitorInterval is how often expired segments are swept (default 1h).
	JanitorInterval Duration `yaml:"janitor_interval"`
	// JanitorGracePeriod is how long a compacted source object survives
	// compaction (default 1h).
	JanitorGracePeriod Duration `yaml:"janitor_grace_period"`
	// DDLWatchInterval is how often the future day tables are checked (default
	// 1h).
	DDLWatchInterval Duration `yaml:"ddl_watch_interval"`
	// DDLLookaheadDays is how many future days of day tables are ensured
	// (default 3).
	DDLLookaheadDays int `yaml:"ddl_lookahead_days"`
}

// Ingest configures the Collector pipeline (docs/architecture.md §3.2) and the
// protocol limits (docs/protocol.md §1.1).
type Ingest struct {
	// Limits are the request/record limits.
	Limits IngestLimits `yaml:"limits"`
	// SpreadServices lists services whose records are spread over all buffer
	// partitions by hashing (service, instance) instead of service only.
	SpreadServices []string `yaml:"spread_services"`
	// MaxPartitionLen is the per-partition entry count that triggers 429
	// backpressure (default 50000; negative disables the check).
	MaxPartitionLen int `yaml:"max_partition_len"`
	// MaxServicesPerApp is the number of distinct service names one application
	// may register (default 500). A batch of an application that already reached
	// the limit with a new service name is rejected with 422 instead of growing
	// the catalog (usage rows, service cache, metadata DB) without bound.
	MaxServicesPerApp int `yaml:"max_services_per_app"`
	// MaxInflightBytes is the process-wide admission budget of concurrently
	// ingested request bytes (default 256 MiB; -1 disables the limiter).
	// Requests that would exceed it are answered 429 backpressure.
	MaxInflightBytes Size `yaml:"max_inflight_bytes"`
	// EntryTargetBytes is the NDJSON size of one buffer entry (default 3MiB).
	EntryTargetBytes Size `yaml:"entry_target_bytes"`
	// TailEnabled enables Live Tail publishing (default true).
	TailEnabled bool `yaml:"tail_enabled"`
	// RateLimitEnabled enables the in-process per-application rate limit
	// (default true).
	RateLimitEnabled bool `yaml:"rate_limit_enabled"`
	// QuotaEnabled enables the daily Redis quota (default true).
	QuotaEnabled bool `yaml:"quota_enabled"`
	// BackpressureEnabled enables the buffer/Redis backpressure checks (default
	// true).
	BackpressureEnabled bool `yaml:"backpressure_enabled"`
	// BackpressureMemoryRatio is the Redis used/maxmemory threshold (default
	// 0.85).
	BackpressureMemoryRatio float64 `yaml:"backpressure_memory_ratio"`
	// StatsTTL is the buffer stats cache lifetime (default 1s).
	StatsTTL Duration `yaml:"stats_ttl"`
	// GroupCommitWindow enables micro-batching of the buffer appends: concurrent
	// entries of the same (partition, kind, service) are merged into one entry
	// within this window (docs/perf-design.md §5 R2 item 2). 0 (the default)
	// disables it. Every request still waits for the merged append, so the window
	// is pure added latency; validated to <= 50ms. Only enable it when Redis
	// command count/CPU becomes the bottleneck.
	GroupCommitWindow Duration `yaml:"group_commit_window"`
	// GroupCommitMaxBytes is the payload size the coalescer merges up to
	// (default = ingest.entry_target_bytes). It counts the entry payload plus its
	// hot subset (both are written to Redis) and must not exceed the 4MiB entry
	// limit.
	GroupCommitMaxBytes Size `yaml:"group_commit_max_bytes"`
}

// IngestLimits mirrors ingestion/domain.Limits (docs/protocol.md §1.1).
type IngestLimits struct {
	MaxCompressedBytes    int64    `yaml:"max_compressed_bytes"`
	MaxDecompressedBytes  int64    `yaml:"max_decompressed_bytes"`
	MaxRecordsPerBatch    int      `yaml:"max_records_per_batch"`
	MaxMsgBytes           int      `yaml:"max_msg_bytes"`
	MaxStackBytes         int      `yaml:"max_stack_bytes"`
	MaxFields             int      `yaml:"max_fields"`
	MaxFieldsBytes        int      `yaml:"max_fields_bytes"`
	MaxFieldNameBytes     int      `yaml:"max_field_name_bytes"`
	MaxLoggerBytes        int      `yaml:"max_logger_bytes"`
	MaxThreadBytes        int      `yaml:"max_thread_bytes"`
	MaxCallerBytes        int      `yaml:"max_caller_bytes"`
	MaxNameBytes          int      `yaml:"max_name_bytes"`
	MaxStatusMessageBytes int      `yaml:"max_status_message_bytes"`
	MaxServiceNameBytes   int      `yaml:"max_service_name_bytes"`
	MaxInstanceNameBytes  int      `yaml:"max_instance_name_bytes"`
	MaxResourceFieldBytes int      `yaml:"max_resource_field_bytes"`
	TsFutureSkew          Duration `yaml:"ts_future_skew"`
	TsPastSkew            Duration `yaml:"ts_past_skew"`
}

// Chunker configures the Logging Chunker (segment sealing).
type Chunker struct {
	// SegmentTargetRawBytes seals a segment once its NDJSON reaches this size
	// (segment_target_raw_bytes, default 64MiB).
	SegmentTargetRawBytes Size `yaml:"segment_target_raw_bytes"`
	// SegmentMaxAge seals a segment once its oldest entry is this old
	// (segment_max_age, default 5m).
	SegmentMaxAge Duration `yaml:"segment_max_age"`
	// BlockRawBytes is the target uncompressed size of one glseg block
	// (block_raw_bytes, default 1MiB).
	BlockRawBytes Size `yaml:"block_raw_bytes"`
	// MaxOpenRawBytes caps the NDJSON bytes held by all open segments (default
	// 512MiB).
	MaxOpenRawBytes Size `yaml:"max_open_raw_bytes"`
	// MaxOpenBuilders caps the number of open segment builders per partition
	// (default 4000). Each builder costs BuilderOverheadBytes of fixed memory on
	// top of its NDJSON, so this is the second memory valve: beyond it the oldest
	// builder is sealed early (R1-029).
	MaxOpenBuilders int `yaml:"max_open_builders"`
	// BuilderOverheadBytes is the fixed memory estimated per open builder
	// (default 64KiB: chunk buffer, id set, row references, glseg builder). It is
	// what turns MaxOpenBuilders into a memory budget (R1-029).
	BuilderOverheadBytes Size `yaml:"builder_overhead_bytes"`
	// MaxPendingBuilders caps the builders whose commit failed and wait for their
	// retry (default 256). While the cap is reached the partition worker stops
	// reading new buffer entries, so an S3/manifest outage becomes backpressure
	// instead of unbounded memory growth (R1-003).
	MaxPendingBuilders int `yaml:"max_pending_builders"`
	// MaxPendingSpoolBytes caps the total spool size of the pending builders
	// (default 4GiB); the same backpressure rule applies (R1-003).
	MaxPendingSpoolBytes Size `yaml:"max_pending_spool_bytes"`
	// DeadLetterPrefix is the object key prefix of quarantined payloads (default
	// "dlq/"). Payloads the chunker can never decode are written below
	// <prefix>/chunker/<kind>/dt=<yyyymmdd>/p<n>/ by platform/dlq before the entry
	// is acknowledged (R1-016).
	DeadLetterPrefix string `yaml:"dead_letter_prefix"`
	// ReadBatch is the number of buffer entries read per XREADGROUP.
	ReadBatch int `yaml:"read_batch"`
	// ReadBlock is how long one read blocks waiting for new entries.
	ReadBlock Duration `yaml:"read_block"`
	// LeaseTTL is the per-partition consumer lease TTL (default 30s).
	LeaseTTL Duration `yaml:"lease_ttl"`
	// UploadRetries is the total number of upload attempts per segment.
	UploadRetries int `yaml:"upload_retries"`
	// UploadBackoff is the first retry delay (doubling, capped).
	UploadBackoff Duration `yaml:"upload_backoff"`
	// TempDir is the segment spool directory (default the OS temp dir).
	TempDir string `yaml:"temp_dir"`
}

// Indexer configures the Logging HotIndexer.
type Indexer struct {
	// BatchRows flushes the insert batch once it holds this many rows.
	BatchRows int      `yaml:"batch_rows"` // BatchWait flushes the insert batch once its oldest row is this old.
	BatchWait Duration `yaml:"batch_wait"`
	// ReadBatch is the number of buffer entries read per XREADGROUP.
	ReadBatch int `yaml:"read_batch"`
	// ReadBlock is how long one read blocks waiting for new entries.
	ReadBlock Duration `yaml:"read_block"`
	// LeaseTTL is the per-partition consumer lease TTL.
	LeaseTTL Duration `yaml:"lease_ttl"`
	// LevelCacheTTL caches the resolved per-service hot_min_level.
	LevelCacheTTL Duration `yaml:"level_cache_ttl"`
	// InitialBackoff is the first retry delay after a failed insert.
	InitialBackoff Duration `yaml:"initial_backoff"`
	// MaxBackoff caps the retry delay.
	MaxBackoff Duration `yaml:"max_backoff"`
	// DeadLetterPrefix is the object key prefix of quarantined payloads (default
	// "dlq/", the same area the chunker uses). An entry the indexer can never
	// index (undecodable NDJSON, unknown kind) is written below
	// <prefix>/indexer/<kind>/dt=<yyyymmdd>/p<n>/ by platform/dlq before it is
	// acknowledged (R1-016); the sink is always wired in production.
	DeadLetterPrefix string `yaml:"dead_letter_prefix"`
	// MissingTableSkip enables skipping the rows of a hot day table that stays
	// missing (default true, K-01). When false the indexer retries forever, which
	// stalls the partition (and eventually the ingest) until the DBA creates the
	// table.
	MissingTableSkip bool `yaml:"missing_table_skip"`
	// MissingTableSkipAfter is how long a missing day table blocks a partition
	// before its rows are skipped and recorded as a hot gap for
	// `golog-server backfill-hot` (default 30m).
	MissingTableSkipAfter Duration `yaml:"missing_table_skip_after"`
}

// Compactor configures segment compaction and the orphan GC.
type Compactor struct {
	// MinSegments is the smallest group that is merged (default 2).
	MinSegments int `yaml:"min_segments"`
	// MaxMergedRawBytes caps one merged segment (default 256MiB).
	MaxMergedRawBytes Size `yaml:"max_merged_raw_bytes"`
	// SettleAfter is the quiet period after a receive hour ends (default 10m).
	SettleAfter Duration `yaml:"settle_after"`
	// Interval is the time between two compaction runs (default 5m).
	Interval Duration `yaml:"interval"`
	// BatchLimit bounds the manifest rows read per run (default 500).
	BatchLimit int `yaml:"batch_limit"`
	// BlockRawBytes is the target uncompressed block size (default 1MiB).
	BlockRawBytes Size `yaml:"block_raw_bytes"`
	// OrphanAge is how old an unreferenced object must be before the GC
	// deletes it (default 2h).
	OrphanAge Duration `yaml:"orphan_age"`
	// GCInterval is how often orphans are collected (default 6h).
	GCInterval Duration `yaml:"gc_interval"`
	// LeaseTTL is the compactor singleton lease TTL (default 30s).
	LeaseTTL Duration `yaml:"lease_ttl"`
	// TempDir is the merged-segment spool directory.
	TempDir string `yaml:"temp_dir"`
	// Workers is the number of merges (of different groups or splits) the
	// compactor pool runs concurrently (default 2, docs/perf-design.md §4 C1).
	Workers int `yaml:"workers"`
	// ReadAhead is the number of source segments a merge opens ahead of the one
	// it feeds to the builder (default 3).
	ReadAhead int `yaml:"read_ahead"`
	// ReadConcurrency is the number of block batches of one source fetched and
	// decoded in parallel (default 4).
	ReadConcurrency int `yaml:"read_concurrency"`
	// WholeReadMaxBytes is the largest stored source fetched with one
	// whole-object GET; bigger sources keep the ranged read (default 16MiB).
	WholeReadMaxBytes Size `yaml:"whole_read_max_bytes"`
	// MaxInflightRawBytes is the memory budget of the concurrent merges: a split
	// reserves its estimated peak memory before it starts and a split bigger than
	// the budget runs alone (default = max_merged_raw_bytes).
	MaxInflightRawBytes Size `yaml:"max_inflight_raw_bytes"`
	// EarlyMerge enables the tiered (open-hour) compaction of C2: while a receive
	// hour is still open, a (kind, service, hour) group with at least
	// EarlyMinSegments level-0 segments whose oldest member is older than EarlyAge
	// is merged into one level-1 segment (default false; costs one extra rewrite
	// of the recent hour).
	EarlyMerge bool `yaml:"early_merge"`
	// EarlyMinSegments is the smallest number of level-0 segments of an open hour
	// that triggers an early merge (default 6).
	EarlyMinSegments int `yaml:"early_min_segments"`
	// EarlyAge is how old the oldest level-0 segment of an open hour must be
	// before the group is merged early (default 20m).
	EarlyAge Duration `yaml:"early_age"`
}

// Query configures the read-side HTTP API and the query window policy
// (docs/api.md §2).
type Query struct {
	// Timeout bounds one query request (default 30s).
	Timeout Duration `yaml:"timeout"`
	// ScanBudgetBytes is the compressed-byte budget of one cold query (default
	// 5GiB).
	ScanBudgetBytes Size `yaml:"scan_budget_bytes"`
	// ScanBudgetSegments is the segment budget of one cold query (default 5000).
	ScanBudgetSegments int `yaml:"scan_budget_segments"`
	// CursorSecret signs pagination cursors. Required for the query role and
	// must be identical on every query node.
	CursorSecret string `yaml:"cursor_secret"`
	// CursorTTL is the cursor lifetime (default 15m).
	CursorTTL Duration `yaml:"cursor_ttl"`
	// SealLag is the S3 segment seal lag used for the recent_gap warning
	// (default 5m).
	SealLag Duration `yaml:"seal_lag"`
	// TailBuffer is the per-subscriber Live Tail buffer (default 128).
	TailBuffer int `yaml:"tail_buffer"`
	// WatchTTL is the collector Live Tail watch marker TTL (default 30s).
	WatchTTL Duration `yaml:"watch_ttl"`
	// WatchRenewInterval is how often the watch markers are renewed (default
	// 10s).
	WatchRenewInterval Duration `yaml:"watch_renew_interval"`
	// HeartbeatInterval is the SSE heartbeat interval (default 15s).
	HeartbeatInterval Duration `yaml:"heartbeat_interval"`
	// StreamWriteTimeout bounds every SSE write/flush of a Live Tail stream
	// (default 30s). A client that stops reading fails the write instead of
	// blocking the handler (and leaking the Pub/Sub subscription) forever.
	StreamWriteTimeout Duration `yaml:"stream_write_timeout"`
	// MaxStreams bounds the concurrent Live Tail streams served by this node
	// (default 256). Beyond it the stream endpoint answers 503
	// TOO_MANY_STREAMS with Retry-After instead of opening another subscription.
	MaxStreams int `yaml:"max_streams"`
	// Concurrency bounds the in-flight cold-path segment reads of one query
	// (default 32).
	Concurrency int `yaml:"concurrency"`
	// ---- Q1 (perf/q1-pipeline): cold block-read pipeline ----
	// InitialWindow is the slow-start window of the cold block-read pipeline:
	// the number of in-flight block GET units one query starts with, growing by
	// one per completed fetch up to concurrency (default 2). It replaces the
	// single-block probe of the batch scan (docs/perf-design.md §3 Q1).
	InitialWindow int `yaml:"initial_window"`
	// DecodeConcurrency bounds the concurrent block decodes of one query
	// (default 0 = GOMAXPROCS). Decoding runs in its own pool and holds no I/O
	// slot, so a slow decode never blocks the range GETs.
	DecodeConcurrency int `yaml:"decode_concurrency"`
	// CoalesceGapBytes is the largest unused gap between two adjacent blocks of
	// one segment that are still fetched with ONE ranged GET (default 64KiB).
	// Raise it to trade bytes for round trips after benchmarking on real S3
	// (docs/perf-design.md §3 Q1).
	CoalesceGapBytes Size `yaml:"coalesce_gap_bytes"`
	// HedgeAfter starts ONE duplicate range GET for a block unit that has not
	// returned after that delay; the first success wins and the loser is
	// cancelled (default 0 = off). At most 5% of the block units of a query are
	// hedged (docs/perf-design.md §3 Q1 P3).
	HedgeAfter Duration `yaml:"hedge_after"`
	// ---- end Q1 ----
	// GlobalConcurrency caps the in-flight cold-path segment reads of the whole
	// process: one gate is shared by the log and the span reader, so K concurrent
	// queries no longer put K×concurrency range GETs in flight
	// (docs/perf-design.md §3 Q2). Default 128 (= 4×concurrency); 0 disables the
	// gate, which leaves only the per-query Concurrency bound.
	GlobalConcurrency int `yaml:"global_concurrency"`
	// GlobalReserved is the part of GlobalConcurrency that only point lookups
	// (GET /logs/{id}) and trace details may use (default 16), so a large search
	// can never starve them.
	GlobalReserved int `yaml:"global_reserved"`
	// QueueTimeout bounds how long one cold read waits for a global slot; beyond
	// it the query fails with 429 QUERY_BUSY instead of queueing unboundedly
	// (default 5s; 0 waits until the request context ends).
	QueueTimeout Duration `yaml:"queue_timeout"`
	// FooterCacheSize is the number of parsed segment footers kept in memory
	// (default 2048).
	FooterCacheSize int `yaml:"footer_cache_size"`
	// FooterCacheBytes bounds the estimated heap of the footer cache (default
	// 256MiB); the entry count alone would let saturated-Bloom footers pin GiBs.
	//
	// F2 (perf/f2-footer-tier): it now bounds the SUMMARY tier (metadata, block
	// table, segment-level trace Bloom) only, so it holds several times more
	// segments than the whole-footer cache it replaces (docs/perf-design.md §2 F2).
	FooterCacheBytes Size `yaml:"footer_cache_bytes"`
	// ---- F2 (perf/f2-footer-tier): layered footer cache ----
	// FooterIndexCacheBytes bounds the INDEX tier of the footer cache (default
	// 128MiB): the block-level inverted token index and the per-block trace
	// Blooms, which are only needed by keyword and trace queries and are fetched
	// lazily with one ranged GET (docs/perf-design.md §2 F2).
	FooterIndexCacheBytes Size `yaml:"footer_index_cache_bytes"`
	// BlockCacheBytes bounds the pure in-memory SLRU cache of compressed glseg
	// blocks shared by log and span cold queries (default 128MiB; 0 disables).
	// Stateless and disk-free, safe for Kubernetes Deployments.
	BlockCacheBytes Size `yaml:"block_cache_bytes"`
	// FooterWarmWindow is how far back the background footer prewarmer loads
	// segment summaries on startup (default 6h; 0 disables the prewarmer).
	FooterWarmWindow Duration `yaml:"footer_warm_window"`
	// FooterWarmConcurrency bounds the in-flight prewarm loads (default 4; the
	// prewarmer is PriorityNormal and backs off when the read gate is busy).
	FooterWarmConcurrency int `yaml:"footer_warm_concurrency"`
	// FooterWarmInterval is how often the prewarmer picks up newly published
	// segments, including compactor output (default 60s).
	FooterWarmInterval Duration `yaml:"footer_warm_interval"`
	// FooterDiskCacheDir is the optional on-disk footer L2 directory; empty means
	// off (default empty). Segments are immutable, so one file per segment holds
	// the validated footer bytes and survives a restart (docs/perf-design.md §2 F2).
	FooterDiskCacheDir string `yaml:"footer_disk_cache_dir"`
	// FooterDiskCacheBytes bounds the size of the disk L2 (default 2GiB); the
	// least recently used files are evicted.
	FooterDiskCacheBytes Size `yaml:"footer_disk_cache_bytes"`
	// ---- end F2 ----
	// MaxLookupFooterReads bounds the segment footers a cold point lookup
	// (GET /logs/{id}, log context) reads when the receive-hour window holds many
	// un-compacted segments (default 32); beyond it the lookup fails instead of
	// reading every segment of the hour.
	MaxLookupFooterReads int `yaml:"max_lookup_footer_reads"`
	// MaxSpansPerTrace caps the spans one cold trace lookup collects (default
	// 50000); beyond it the detail carries incomplete=true and the
	// spans_truncated warning. The query layer applies the same cap to the merged
	// hot+cold result (docs/api.md §4).
	MaxSpansPerTrace int `yaml:"max_spans_per_trace"`
	// MaxByTraceSpans caps the rows one hot span table query (ByTrace) loads per
	// day table (default 50000).
	MaxByTraceSpans int `yaml:"max_by_trace_spans"`
	// MaxKeywordScanRows bounds the rows one hot keyword query reads from one day
	// table (default 20000). GoldenDB cannot use a portable execution-time limit,
	// so the scan is a keyset scan with a row budget; a table that hits it is
	// reported as possibly-truncated (scan_truncated) and counted in
	// golog_hot_scan_truncated_total{table} (R1-017).
	MaxKeywordScanRows int `yaml:"max_keyword_scan_rows"`
	// MaxLimit is the largest accepted page limit (default 1000). The effective
	// limit is min(this, MaxQueryPageLimit): the domain and HTTP validators stop
	// at the same hard cap.
	MaxLimit int `yaml:"max_limit"`
	// Window overrides the per-query window limits of docs/api.md §2.
	Window Window `yaml:"window"`
	// MCP configures the read-only MCP endpoint of the query role
	// (docs/mcp.md). It is off by default.
	MCP MCP `yaml:"mcp"`
}

// MCP configures the Agent-facing MCP endpoint (docs/mcp.md).
//
// The endpoint is mounted at POST /mcp when Enabled and authenticates every
// request with its own Bearer tokens; it never reuses the console token.
type MCP struct {
	// Enabled mounts POST /mcp on the query role (default false).
	Enabled bool `yaml:"enabled"`
	// MaxResultBytes bounds one tool result (default 65536). Oversized list
	// results are cut from the tail and flagged with truncated=true + hint.
	MaxResultBytes int `yaml:"max_result_bytes"`
	// DefaultLimit is the page size used when a tool call omits `limit`
	// (default 20). Explicit values follow the page rules (min(query.max_limit,
	// 1000)).
	DefaultLimit int `yaml:"default_limit"`
	// RateLimitPerMin bounds the tools/call requests per token per minute
	// (default 60; 0 disables the limit).
	RateLimitPerMin int `yaml:"rate_limit_per_min"`
	// AllowedOrigins lists extra browser origins accepted by the Origin check
	// (scheme://host[:port] or bare host). The request's own origin is always
	// accepted; every other origin is rejected (DNS-rebinding protection).
	AllowedOrigins []string `yaml:"allowed_origins"`
	// Tokens are the MCP credentials with their service scope. At least one is
	// required when Enabled, unless http.auth_disabled is set.
	Tokens []MCPToken `yaml:"tokens"`
}

// MCPToken is one MCP credential (docs/mcp.md §4).
//
// Scope: Apps (application names) and Services (service names) are merged; at
// least one of them must be set, otherwise the configuration is rejected so a
// forgotten scope cannot silently mean "everything". Apps: ["*"] grants every
// service.
type MCPToken struct {
	// Name identifies the token in the audit log (never the token itself).
	Name string `yaml:"name"`
	// Token is the Bearer token (at least 16 characters).
	Token string `yaml:"token"`
	// TokenFile reads the token from a file (one non-comment line). Exactly one
	// of Token/TokenFile must be set.
	TokenFile string `yaml:"token_file"`
	// Apps are the application names whose services the token may read.
	Apps []string `yaml:"apps"`
	// Services are explicit service names merged into the resolved scope.
	Services []string `yaml:"services"`

	// tokenResolved marks a token loaded from TokenFile, so validation accepts
	// Token and TokenFile being set together only in that case.
	tokenResolved bool
}

// MCP defaults (docs/mcp.md §4).
const (
	// DefaultMCPMaxResultBytes bounds one MCP tool result.
	DefaultMCPMaxResultBytes = 65536
	// DefaultMCPDefaultLimit is the MCP page size when limit is omitted.
	DefaultMCPDefaultLimit = 20
	// DefaultMCPRateLimitPerMin is the per-token tools/call budget.
	DefaultMCPRateLimitPerMin = 60
	// MinMCPTokenLen is the shortest accepted MCP token.
	MinMCPTokenLen = 16
	// MaxMCPResultBytes is the largest accepted max_result_bytes (4 MiB).
	MaxMCPResultBytes = 4 << 20
)

// Window holds the query window limits (docs/api.md §2). Hot/cold retention and
// hot_min_level come from the retention section.
type Window struct {
	// HotKeyword bounds a hot keyword query (default 24h).
	HotKeyword Duration `yaml:"hot_keyword"`
	// Cold bounds a cold query with services (default 24h).
	Cold Duration `yaml:"cold"`
	// ColdNoService bounds a cold query without services (default 6h).
	ColdNoService Duration `yaml:"cold_no_service"`
	// TraceID bounds a trace_id log query (default 24h).
	TraceID Duration `yaml:"trace_id"`
	// TraceList bounds GET /traces (default 168h = 7d).
	TraceList Duration `yaml:"trace_list"`
	// TraceDetail bounds GET /traces/{id} (default 24h).
	TraceDetail Duration `yaml:"trace_detail"`
	// Stats bounds GET /services and /stats/* (default 744h = 31d).
	Stats Duration `yaml:"stats"`
	// Context is the radius of GET /logs/{id}/context (default 5m).
	Context Duration `yaml:"context"`
}

// MaxQueryPageLimit is the hard cap of query.max_limit. The /logs and /traces
// validators stop at 1000 (loggingdomain.MaxLogLimit, query/application
// MaxTraceLimit); a larger configured value would be accepted by the HTTP
// parser and then rejected by the application, so the configuration refuses it
// and the HTTP layer clamps to this value.
const MaxQueryPageLimit = 1000

// Logging configures the process logger.
type Logging struct {
	// Level is debug, info, warn or error (default info).
	Level string `yaml:"level"`
	// JSON selects the JSON handler instead of the text handler.
	JSON bool `yaml:"json"`
}

// Default returns the documented defaults (docs/architecture.md §9 plus the
// package defaults). Load overlays the YAML file on top of it.
func Default() Config {
	cfg := Config{
		Node: Node{},
		HTTP: HTTP{
			Listen:            ":8080",
			ReadHeaderTimeout: Duration(10 * 1e9),
			ReadTimeout:       Duration(30 * 1e9),
			IdleTimeout:       Duration(120 * 1e9),
			ShutdownTimeout:   Duration(30 * 1e9),
			RateLimitPerMin:   600,
		},
		MySQL: MySQL{
			Dialect:         "mysql",
			MaxOpenConns:    32,
			MaxIdleConns:    16,
			ConnMaxLifetime: Duration(30 * 60 * 1e9),
			ConnMaxIdleTime: Duration(5 * 60 * 1e9),
		},
		// The pool defaults live in the mysql section (see ResolveDatabase), so
		// an existing configuration keeps the exact same numbers and the keys
		// `database: {}` stays empty.
		Redis: Redis{
			Addrs:        []string{"127.0.0.1:6379"},
			Prefix:       "golog:",
			PoolSize:     64,
			DialTimeout:  Duration(5 * 1e9),
			ReadTimeout:  Duration(5 * 1e9),
			WriteTimeout: Duration(5 * 1e9),
		},
		S3: S3{
			Region:     "us-east-1",
			PathStyle:  true,
			Timeout:    Duration(60 * 1e9),
			MaxRetries: 3,
		},
		// storage.type defaults to the S3-compatible store, so a configuration
		// written before the storage section existed behaves unchanged.
		Storage: Storage{Type: StorageTypeS3},
		Buffer: Buffer{
			Partitions:       16,
			Groups:           []string{"chunker", "indexer"},
			TrimInterval:     Duration(60 * 1e9),
			Compression:      "none",
			CompressMinBytes: 4096,
			ZstdLevel:        1,
			HotSplit:         false,
		},
		BucketTZ: "Asia/Shanghai",
		Retention: Retention{
			HotDays:            15,
			ColdDays:           180,
			HotMinLevel:        "WARN",
			JanitorInterval:    Duration(3600 * 1e9),
			JanitorGracePeriod: Duration(3600 * 1e9),
			DDLWatchInterval:   Duration(3600 * 1e9),
			DDLLookaheadDays:   3,
		},
		Ingest: Ingest{
			Limits: IngestLimits{
				MaxCompressedBytes:    4 << 20,
				MaxDecompressedBytes:  16 << 20,
				MaxRecordsPerBatch:    5000,
				MaxMsgBytes:           32 << 10,
				MaxStackBytes:         32 << 10,
				MaxFields:             64,
				MaxFieldsBytes:        16 << 10,
				MaxFieldNameBytes:     64,
				MaxLoggerBytes:        255,
				MaxThreadBytes:        128,
				MaxCallerBytes:        255,
				MaxNameBytes:          255,
				MaxStatusMessageBytes: 512,
				MaxServiceNameBytes:   128,
				MaxInstanceNameBytes:  128,
				MaxResourceFieldBytes: 255,
				TsFutureSkew:          Duration(5 * 60 * 1e9),
				TsPastSkew:            Duration(24 * 3600 * 1e9),
			},
			MaxPartitionLen:         50_000,
			MaxServicesPerApp:       500,
			MaxInflightBytes:        Size(256 << 20),
			EntryTargetBytes:        Size(3 << 20),
			TailEnabled:             true,
			RateLimitEnabled:        true,
			QuotaEnabled:            true,
			BackpressureEnabled:     true,
			BackpressureMemoryRatio: 0.85,
			StatsTTL:                Duration(1e9),
		},
		Chunker: Chunker{
			SegmentTargetRawBytes: Size(64 << 20),
			SegmentMaxAge:         Duration(5 * 60 * 1e9),
			BlockRawBytes:         Size(1 << 20),
			MaxOpenRawBytes:       Size(512 << 20),
			MaxOpenBuilders:       4000,
			BuilderOverheadBytes:  Size(64 << 10),
			MaxPendingBuilders:    256,
			MaxPendingSpoolBytes:  Size(4 << 30),
			DeadLetterPrefix:      "dlq/",
			ReadBatch:             64,
			ReadBlock:             Duration(500 * 1e6),
			LeaseTTL:              Duration(30 * 1e9),
			UploadRetries:         5,
			UploadBackoff:         Duration(500 * 1e6),
		},
		Indexer: Indexer{
			BatchRows:        2000,
			BatchWait:        Duration(100 * 1e6),
			ReadBatch:        64,
			ReadBlock:        Duration(500 * 1e6),
			LeaseTTL:         Duration(30 * 1e9),
			LevelCacheTTL:    Duration(30 * 1e9),
			InitialBackoff:   Duration(1e9),
			MaxBackoff:       Duration(30 * 1e9),
			DeadLetterPrefix: "dlq/",

			MissingTableSkip:      true,
			MissingTableSkipAfter: Duration(30 * 60 * 1e9),
		},
		Compactor: Compactor{
			MinSegments:       2,
			MaxMergedRawBytes: Size(256 << 20),
			SettleAfter:       Duration(10 * 60 * 1e9),
			Interval:          Duration(5 * 60 * 1e9),
			BatchLimit:        500,
			BlockRawBytes:     Size(1 << 20),
			OrphanAge:         Duration(2 * 3600 * 1e9),
			GCInterval:        Duration(6 * 3600 * 1e9),
			LeaseTTL:          Duration(30 * 1e9),
		},
		Query: Query{
			Timeout:              Duration(30 * 1e9),
			ScanBudgetBytes:      Size(5 << 30),
			ScanBudgetSegments:   5000,
			CursorTTL:            Duration(15 * 60 * 1e9),
			SealLag:              Duration(5 * 60 * 1e9),
			TailBuffer:           128,
			WatchTTL:             Duration(30 * 1e9),
			WatchRenewInterval:   Duration(10 * 1e9),
			HeartbeatInterval:    Duration(15 * 1e9),
			StreamWriteTimeout:   Duration(30 * 1e9),
			MaxStreams:           256,
			Concurrency:          32,
			GlobalConcurrency:    128, // 4×Concurrency
			GlobalReserved:       16,
			QueueTimeout:         Duration(5 * 1e9),
			FooterCacheSize:      2048,
			FooterCacheBytes:     Size(256 << 20),
			MaxLookupFooterReads: 32,
			MaxSpansPerTrace:     50_000,
			MaxByTraceSpans:      50_000,
			MaxKeywordScanRows:   20_000,
			MaxLimit:             MaxQueryPageLimit,
			Window: Window{
				HotKeyword:    Duration(24 * 3600 * 1e9),
				Cold:          Duration(24 * 3600 * 1e9),
				ColdNoService: Duration(6 * 3600 * 1e9),
				TraceID:       Duration(24 * 3600 * 1e9),
				TraceList:     Duration(168 * 3600 * 1e9),
				TraceDetail:   Duration(24 * 3600 * 1e9),
				Stats:         Duration(744 * 3600 * 1e9),
				Context:       Duration(5 * 60 * 1e9),
			},

			// Q1 cold block-read pipeline (docs/perf-design.md §3 Q1): slow-start
			// window, its own decode pool, the block coalescing gap and hedging.
			InitialWindow:     2,              // slow start
			DecodeConcurrency: 0,              // GOMAXPROCS
			CoalesceGapBytes:  Size(64 << 10), // block coalescing
			HedgeAfter:        Duration(0),    // hedging off

			// F2 (perf/f2-footer-tier): layered footer cache, background prewarm
			// and the (off by default) on-disk L2 (docs/perf-design.md §2 F2).
			FooterIndexCacheBytes: Size(128 << 20), // index tier: token index + block blooms
			BlockCacheBytes:       Size(128 << 20), // pure RAM SLRU compressed block cache
			FooterWarmWindow:      Duration(6 * 3600 * 1e9),
			FooterWarmConcurrency: 4,
			FooterWarmInterval:    Duration(60 * 1e9),
			FooterDiskCacheDir:    "", // disk L2 off
			FooterDiskCacheBytes:  Size(2 << 30),

			// Agent-facing MCP endpoint (docs/mcp.md): off unless configured.
			MCP: MCP{
				Enabled:         false,
				MaxResultBytes:  DefaultMCPMaxResultBytes,
				DefaultLimit:    DefaultMCPDefaultLimit,
				RateLimitPerMin: DefaultMCPRateLimitPerMin,
			},
		},
		Logging: Logging{Level: "info"},
	}
	// C1 (perf/c1-compactor): merge pipeline knobs of docs/perf-design.md §4 and
	// the multipart upload settings of an object of known size.
	cfg.Compactor.Workers = 2
	cfg.Compactor.ReadAhead = 3
	cfg.Compactor.ReadConcurrency = 4
	cfg.Compactor.WholeReadMaxBytes = Size(16 << 20)
	cfg.Compactor.MaxInflightRawBytes = Size(256 << 20)
	// C2 (perf/c2-streaming): tiered (open-hour) compaction knobs.
	cfg.Compactor.EarlyMerge = false
	cfg.Compactor.EarlyMinSegments = 6
	cfg.Compactor.EarlyAge = Duration(20 * 60 * 1e9)
	cfg.S3.UploadPartSize = Size(16 << 20)
	cfg.S3.UploadConcurrency = 4
	return cfg
}

// Load reads, expands, decodes and validates the YAML file at path.
func Load(path string) (*Config, error) { return LoadWithRoles(path, nil) }

// LoadOptions are the command-line overrides applied while loading a config.
type LoadOptions struct {
	// Roles replaces the roles of the document when non-nil.
	Roles []string
	// Dev overrides the document's dev setting when non-nil (--dev / --auto-migrate).
	Dev *bool
}

// LoadWithOptions is Load with command-line overrides.
func LoadWithOptions(path string, opts LoadOptions) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %q: %w", path, err)
	}
	cfg, err := parse(data, opts.Roles, opts.Dev)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	return cfg, nil
}

// LoadWithRoles is Load with a --roles override: the file does not need a
// non-empty roles list when the override supplies one.
func LoadWithRoles(path string, roles []string) (*Config, error) {
	return LoadWithOptions(path, LoadOptions{Roles: roles})
}

// Parse decodes and validates a YAML configuration document. It applies
// environment overrides (see applyEnv) after decoding and expands ${ENV}
// references in every string value before decoding.
func Parse(data []byte) (*Config, error) { return parse(data, nil, nil) }

// parse is the shared implementation of Parse/LoadWithRoles. roleOverride and
// devOverride, when non-nil, override the document before validation.
func parse(data []byte, roleOverride []string, devOverride *bool) (*Config, error) {
	cfg := Default()
	if len(bytes.TrimSpace(data)) > 0 {
		var doc yaml.Node
		if err := yaml.Unmarshal(data, &doc); err != nil {
			return nil, fmt.Errorf("parse YAML: %w", err)
		}
		if doc.Kind != 0 {
			if err := expandEnvNode(&doc); err != nil {
				return nil, err
			}
			expanded, err := yaml.Marshal(&doc)
			if err != nil {
				return nil, fmt.Errorf("re-encode YAML after ${ENV} expansion: %w", err)
			}
			dec := yaml.NewDecoder(bytes.NewReader(expanded))
			dec.KnownFields(true)
			if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("decode YAML: %w", err)
			}
		}
	}
	if err := applyEnv(&cfg); err != nil {
		return nil, err
	}
	if roleOverride != nil {
		cfg.Roles = append(Roles(nil), roleOverride...)
	}
	if devOverride != nil {
		cfg.Dev = *devOverride
	}
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// normalize fills in the values that are derived from other values or from the
// environment (node id, console tokens file, key prefix, roles).
func (c *Config) normalize() error {
	roles, err := normalizeRoles(c.Roles)
	if err != nil {
		return err
	}
	c.Roles = roles

	if strings.TrimSpace(c.Node.ID) == "" {
		host, err := os.Hostname()
		if err != nil || host == "" {
			host = "golog"
		}
		c.Node.ID = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	c.Node.ID = strings.TrimSpace(c.Node.ID)

	if c.HTTP.ConsoleTokensFile != "" {
		tokens, err := readTokensFile(c.HTTP.ConsoleTokensFile)
		if err != nil {
			return fmt.Errorf("http.console_tokens_file: %w", err)
		}
		c.HTTP.ConsoleTokens = append(c.HTTP.ConsoleTokens, tokens...)
	}
	if c.HTTP.ReadonlyConsoleTokensFile != "" {
		tokens, err := readTokensFile(c.HTTP.ReadonlyConsoleTokensFile)
		if err != nil {
			return fmt.Errorf("http.readonly_console_tokens_file: %w", err)
		}
		c.HTTP.ReadonlyConsoleTokens = append(c.HTTP.ReadonlyConsoleTokens, tokens...)
	}
	c.HTTP.ConsoleTokens = normalizeTokens(c.HTTP.ConsoleTokens)
	c.HTTP.ReadonlyConsoleTokens = normalizeTokens(c.HTTP.ReadonlyConsoleTokens)
	c.HTTP.BasePath = NormalizeBasePath(c.HTTP.BasePath)
	if err := c.normalizeMCP(); err != nil {
		return err
	}

	if c.Redis.Prefix == "" {
		c.Redis.Prefix = "golog:"
	}
	if !strings.HasSuffix(c.Redis.Prefix, ":") {
		c.Redis.Prefix += ":"
	}
	if c.Buffer.Partitions == 0 {
		c.Buffer.Partitions = 16
	}
	if len(c.Buffer.Groups) == 0 {
		c.Buffer.Groups = []string{"chunker", "indexer"}
	}
	if strings.TrimSpace(c.BucketTZ) == "" {
		c.BucketTZ = "Asia/Shanghai"
	}
	if strings.TrimSpace(c.Retention.HotMinLevel) == "" {
		c.Retention.HotMinLevel = "WARN"
	}
	if strings.TrimSpace(c.Logging.Level) == "" {
		c.Logging.Level = "info"
	}
	if strings.TrimSpace(c.MySQL.Dialect) == "" {
		c.MySQL.Dialect = "mysql"
	}
	c.Database.Driver = strings.ToLower(strings.TrimSpace(c.Database.Driver))
	c.Database.Schema = strings.TrimSpace(c.Database.Schema)
	if c.Buffer.TrimInterval == 0 {
		c.Buffer.TrimInterval = Duration(60 * 1e9)
	}
	// Payload compression defaults (R1): raw unless explicitly enabled, 4KiB
	// threshold and zstd level 1 (the fastest tier).
	if strings.TrimSpace(c.Buffer.Compression) == "" {
		c.Buffer.Compression = "none"
	}
	if c.Buffer.CompressMinBytes == 0 {
		c.Buffer.CompressMinBytes = 4096
	}
	if c.Buffer.ZstdLevel == 0 {
		c.Buffer.ZstdLevel = 1
	}
	// max_len_approx 0 means "derive the emergency cap from the backpressure
	// threshold": backpressure must always fire before the hard cap drops an
	// entry that a consumer still needs.
	if c.Buffer.MaxLenApprox == 0 && c.Ingest.MaxPartitionLen > 0 {
		c.Buffer.MaxLenApprox = 2 * int64(c.Ingest.MaxPartitionLen)
	}
	// R2 micro-batching: the merge target defaults to the entry target size, so a
	// merged entry is as large as an ordinary one (buffer.MaxEntryBytes bound).
	if c.Ingest.GroupCommitMaxBytes == 0 {
		c.Ingest.GroupCommitMaxBytes = c.Ingest.EntryTargetBytes
	}
	if c.Ingest.MaxServicesPerApp == 0 {
		c.Ingest.MaxServicesPerApp = 500
	}
	if c.Ingest.MaxInflightBytes == 0 {
		c.Ingest.MaxInflightBytes = Size(256 << 20)
	}
	if strings.TrimSpace(c.S3.Region) == "" && c.S3.Endpoint != "" {
		c.S3.Region = "us-east-1"
	}
	// Object store selection: an empty storage.type means s3 (backward
	// compatible), and the local directory is used verbatim (it must not be
	// rewritten to an absolute path here: the composition root resolves it).
	c.Storage.Type = strings.ToLower(strings.TrimSpace(c.Storage.Type))
	if c.Storage.Type == "" {
		c.Storage.Type = StorageTypeS3
	}
	c.Storage.Local.Dir = strings.TrimSpace(c.Storage.Local.Dir)
	// Memory/backlog safety valves: 0 means "use the code default" (the values in
	// Default) so an explicit `key: 0` cannot silently disable a limit.
	if c.Chunker.MaxOpenBuilders == 0 {
		c.Chunker.MaxOpenBuilders = 4000
	}
	if c.Chunker.BuilderOverheadBytes == 0 {
		c.Chunker.BuilderOverheadBytes = Size(64 << 10)
	}
	if c.Chunker.MaxPendingBuilders == 0 {
		c.Chunker.MaxPendingBuilders = 256
	}
	if c.Chunker.MaxPendingSpoolBytes == 0 {
		c.Chunker.MaxPendingSpoolBytes = Size(4 << 30)
	}
	if c.Query.MaxLookupFooterReads == 0 {
		c.Query.MaxLookupFooterReads = 32
	}
	if c.Query.MaxSpansPerTrace == 0 {
		c.Query.MaxSpansPerTrace = 50_000
	}
	if c.Query.MaxByTraceSpans == 0 {
		c.Query.MaxByTraceSpans = 50_000
	}
	if c.Query.MaxKeywordScanRows == 0 {
		c.Query.MaxKeywordScanRows = 20_000
	}
	// Live Tail safety valves: 0 means "use the code default" so an explicit
	// `key: 0` cannot disable the write deadline or the stream cap.
	if c.Query.StreamWriteTimeout == 0 {
		c.Query.StreamWriteTimeout = Duration(30 * 1e9)
	}
	if c.Query.MaxStreams == 0 {
		c.Query.MaxStreams = 256
	}
	c.Chunker.DeadLetterPrefix = normalizeKeyPrefix(c.Chunker.DeadLetterPrefix)
	c.Indexer.DeadLetterPrefix = normalizeKeyPrefix(c.Indexer.DeadLetterPrefix)
	return nil
}

// normalizeKeyPrefix turns an object key prefix into "a/b/" form ("" becomes the
// dead-letter default "dlq/").
func normalizeKeyPrefix(raw string) string {
	p := strings.Trim(strings.TrimSpace(raw), "/")
	if p == "" {
		return "dlq/"
	}
	return p + "/"
}

// normalizeMCP trims the MCP token entries and resolves every token_file. An
// entry with both token and token_file, or neither, is left for Validate to
// report.
func (c *Config) normalizeMCP() error {
	for i := range c.Query.MCP.Tokens {
		tok := &c.Query.MCP.Tokens[i]
		tok.Name = strings.TrimSpace(tok.Name)
		tok.Apps = normalizeTokens(tok.Apps)
		tok.Services = normalizeTokens(tok.Services)
		tok.TokenFile = strings.TrimSpace(tok.TokenFile)
		tok.Token = strings.TrimSpace(tok.Token)
		if tok.TokenFile != "" && tok.Token != "" {
			return fmt.Errorf("config: query.mcp.tokens[%d]: set only one of token and token_file", i)
		}
		if tok.TokenFile == "" {
			continue
		}
		lines, err := readTokensFile(tok.TokenFile)
		if err != nil {
			return fmt.Errorf("config: query.mcp.tokens[%d].token_file: %w", i, err)
		}
		if len(lines) != 1 {
			return fmt.Errorf("config: query.mcp.tokens[%d].token_file %q: want exactly one token, got %d", i, tok.TokenFile, len(lines))
		}
		tok.Token = lines[0]
		tok.tokenResolved = true
	}
	return nil
}

// readTokensFile reads one token per line, ignoring blank lines and comments.
// Token files are credentials: they must be regular files and not accessible by
// group or other users (mode 0600 recommended).
func readTokensFile(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("config: read token file %q: %w", path, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("config: stat token file %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("config: token file %q is not a regular file", path)
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return nil, fmt.Errorf("config: token file %q is accessible by group/other (mode %04o); chmod 0600 %q", path, perm, path)
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("config: read token file %q: %w", path, err)
	}
	var out []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		out = append(out, line)
	}
	return out, nil
}

// normalizeTokens trims, drops empties and de-duplicates the token list.
func normalizeTokens(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		t := strings.TrimSpace(raw)
		if t == "" || seen[t] {
			continue
		}
		seen[t] = true
		out = append(out, t)
	}
	return out
}

// BoolOr returns fallback when raw is empty.
func parseBool(raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true, nil
	case "0", "false", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("invalid boolean %q", raw)
	}
}

// IntOr parses raw as an integer.
func parseInt(raw string) (int, error) {
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("invalid integer %q", raw)
	}
	return v, nil
}
