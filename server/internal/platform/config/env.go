package config

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// Environment override names. The generic rule is GOLOG_<SECTION>_<KEY>; only
// the keys that are secrets or that must differ per deployment are supported,
// because every override is reviewed code.
const (
	// EnvMySQLDSN overrides mysql.dsn (contains the DB password).
	EnvMySQLDSN = "GOLOG_MYSQL_DSN"
	// EnvDBDSN overrides database.dsn (contains the DB password). It is the
	// dialect-neutral successor of GOLOG_MYSQL_DSN.
	EnvDBDSN = "GOLOG_DB_DSN"
	// EnvDBDDLDSN overrides database.ddl_dsn (the dedicated DDL account used to
	// create the hot day tables; contains its password).
	EnvDBDDLDSN = "GOLOG_DB_DDL_DSN"
	// EnvDBDriver overrides database.driver (mysql|goldendb|postgres).
	EnvDBDriver = "GOLOG_DB_DRIVER"
	// EnvDBSchema overrides database.schema (the PostgreSQL schema).
	EnvDBSchema = "GOLOG_DB_SCHEMA"
	// EnvRedisAddrs overrides redis.addrs (comma separated).
	EnvRedisAddrs = "GOLOG_REDIS_ADDRS"
	// EnvRedisPassword overrides redis.password.
	EnvRedisPassword = "GOLOG_REDIS_PASSWORD"
	// EnvS3Endpoint overrides s3.endpoint.
	EnvS3Endpoint = "GOLOG_S3_ENDPOINT"
	// EnvS3AccessKey overrides s3.access_key.
	EnvS3AccessKey = "GOLOG_S3_ACCESS_KEY"
	// EnvS3SecretKey overrides s3.secret_key.
	EnvS3SecretKey = "GOLOG_S3_SECRET_KEY"
	// EnvS3Bucket overrides s3.bucket.
	EnvS3Bucket = "GOLOG_S3_BUCKET"
	// EnvStorageType overrides storage.type ("s3" or "local").
	EnvStorageType = "GOLOG_STORAGE_TYPE"
	// EnvStorageLocalDir overrides storage.local.dir (the local store root).
	EnvStorageLocalDir = "GOLOG_STORAGE_LOCAL_DIR"
	// EnvConsoleTokens overrides http.console_tokens (comma separated).
	EnvConsoleTokens = "GOLOG_CONSOLE_TOKENS"
	// EnvReadonlyConsoleTokens overrides http.readonly_console_tokens.
	EnvReadonlyConsoleTokens = "GOLOG_READONLY_CONSOLE_TOKENS"
	// EnvDev overrides the explicit development-mode flag.
	EnvDev = "GOLOG_DEV"
	// EnvCursorSecret overrides query.cursor_secret.
	EnvCursorSecret = "GOLOG_CURSOR_SECRET"
	// EnvNodeID overrides node.id.
	EnvNodeID = "GOLOG_NODE_ID"
	// EnvLogLevel overrides logging.level.
	EnvLogLevel = "GOLOG_LOG_LEVEL"
	// EnvHTTPListen overrides http.listen.
	EnvHTTPListen = "GOLOG_HTTP_LISTEN"
	// EnvHTTPBasePath overrides http.base_path (the URL prefix the whole HTTP
	// surface is mounted under, e.g. "/gologs").
	EnvHTTPBasePath = "GOLOG_HTTP_BASE_PATH"
	// EnvHTTPMetricsToken protects /metrics and the detailed /readyz.
	EnvHTTPMetricsToken = "GOLOG_HTTP_METRICS_TOKEN"
	// EnvBucketTZ overrides bucket_tz.
	EnvBucketTZ = "GOLOG_BUCKET_TZ"
	// EnvChunkerDeadLetterPrefix overrides chunker.dead_letter_prefix (where the
	// Chunker quarantines undecodable payloads).
	EnvChunkerDeadLetterPrefix = "GOLOG_CHUNKER_DEAD_LETTER_PREFIX"
	// EnvIndexerDeadLetterPrefix overrides indexer.dead_letter_prefix.
	EnvIndexerDeadLetterPrefix = "GOLOG_INDEXER_DEAD_LETTER_PREFIX"
)

// applyEnv overlays the supported environment variables on cfg. An empty
// variable means "not set".
func applyEnv(c *Config) error {
	for _, o := range envOverrides {
		raw, ok := os.LookupEnv(o.name)
		if !ok || strings.TrimSpace(raw) == "" {
			continue
		}
		if err := o.apply(c, raw); err != nil {
			return fmt.Errorf("config: %s: %w", o.name, err)
		}
	}
	return nil
}

// envOverride is one environment variable and its setter.
type envOverride struct {
	name  string
	apply func(*Config, string) error
}

// stringSetter returns an override setter that stores a trimmed string.
func stringSetter(field func(*Config) *string) func(*Config, string) error {
	return func(c *Config, raw string) error {
		*field(c) = strings.TrimSpace(raw)
		return nil
	}
}

// boolSetter returns an override setter that parses a boolean.
func boolSetter(field func(*Config) *bool) func(*Config, string) error {
	return func(c *Config, raw string) error {
		v, err := parseBool(raw)
		if err != nil {
			return err
		}
		*field(c) = v
		return nil
	}
}

// intSetter returns an override setter that parses an integer.
func intSetter(field func(*Config) *int) func(*Config, string) error {
	return func(c *Config, raw string) error {
		v, err := parseInt(raw)
		if err != nil {
			return err
		}
		*field(c) = v
		return nil
	}
}

// listSetter returns an override setter for a comma-separated list.
func listSetter(field func(*Config) *[]string) func(*Config, string) error {
	return func(c *Config, raw string) error {
		parts := strings.Split(raw, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
		*field(c) = out
		return nil
	}
}

// envOverrides is the reviewed set of GOLOG_<SECTION>_<KEY> overrides.
var envOverrides = []envOverride{
	{EnvMySQLDSN, stringSetter(func(c *Config) *string { return &c.MySQL.DSN })},
	{"GOLOG_MYSQL_DIALECT", stringSetter(func(c *Config) *string { return &c.MySQL.Dialect })},
	{EnvDBDSN, stringSetter(func(c *Config) *string { return &c.Database.DSN })},
	{EnvDBDDLDSN, stringSetter(func(c *Config) *string { return &c.Database.DDLDSN })},
	{EnvDBDriver, stringSetter(func(c *Config) *string { return &c.Database.Driver })},
	{EnvDBSchema, stringSetter(func(c *Config) *string { return &c.Database.Schema })},
	{EnvRedisAddrs, listSetter(func(c *Config) *[]string { return &c.Redis.Addrs })},
	{"GOLOG_REDIS_USERNAME", stringSetter(func(c *Config) *string { return &c.Redis.Username })},
	{EnvRedisPassword, stringSetter(func(c *Config) *string { return &c.Redis.Password })},
	{"GOLOG_REDIS_DB", intSetter(func(c *Config) *int { return &c.Redis.DB })},
	{"GOLOG_REDIS_PREFIX", stringSetter(func(c *Config) *string { return &c.Redis.Prefix })},
	{EnvS3Endpoint, stringSetter(func(c *Config) *string { return &c.S3.Endpoint })},
	{EnvS3AccessKey, stringSetter(func(c *Config) *string { return &c.S3.AccessKey })},
	{EnvS3SecretKey, stringSetter(func(c *Config) *string { return &c.S3.SecretKey })},
	{EnvS3Bucket, stringSetter(func(c *Config) *string { return &c.S3.Bucket })},
	{"GOLOG_S3_REGION", stringSetter(func(c *Config) *string { return &c.S3.Region })},
	{"GOLOG_S3_USE_SSL", boolSetter(func(c *Config) *bool { return &c.S3.UseSSL })},
	{"GOLOG_S3_PATH_STYLE", boolSetter(func(c *Config) *bool { return &c.S3.PathStyle })},
	{EnvStorageType, stringSetter(func(c *Config) *string { return &c.Storage.Type })},
	{EnvStorageLocalDir, stringSetter(func(c *Config) *string { return &c.Storage.Local.Dir })},
	{EnvConsoleTokens, listSetter(func(c *Config) *[]string { return &c.HTTP.ConsoleTokens })},
	{EnvReadonlyConsoleTokens, listSetter(func(c *Config) *[]string { return &c.HTTP.ReadonlyConsoleTokens })},
	{EnvDev, boolSetter(func(c *Config) *bool { return &c.Dev })},
	{EnvCursorSecret, stringSetter(func(c *Config) *string { return &c.Query.CursorSecret })},
	{EnvNodeID, stringSetter(func(c *Config) *string { return &c.Node.ID })},
	{EnvLogLevel, stringSetter(func(c *Config) *string { return &c.Logging.Level })},
	{EnvHTTPListen, stringSetter(func(c *Config) *string { return &c.HTTP.Listen })},
	{EnvHTTPBasePath, stringSetter(func(c *Config) *string { return &c.HTTP.BasePath })},
	{EnvHTTPMetricsToken, stringSetter(func(c *Config) *string { return &c.HTTP.MetricsToken })},
	{EnvBucketTZ, stringSetter(func(c *Config) *string { return &c.BucketTZ })},
	{EnvChunkerDeadLetterPrefix, stringSetter(func(c *Config) *string { return &c.Chunker.DeadLetterPrefix })},
	{EnvIndexerDeadLetterPrefix, stringSetter(func(c *Config) *string { return &c.Indexer.DeadLetterPrefix })},
}

// expandEnvNode expands ${NAME} and ${NAME:-default} in every string scalar of
// the YAML document, in place. Missing variables without a default are an error
// so a broken deployment fails at startup instead of silently using an empty
// secret. Plain (unquoted) scalars are re-tagged so the decoder re-resolves
// their type after expansion (a quoted `${PORT}` stays a string).
func expandEnvNode(node *yaml.Node) error {
	if node == nil {
		return nil
	}
	switch node.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, child := range node.Content {
			if err := expandEnvNode(child); err != nil {
				return err
			}
		}
		return nil
	case yaml.MappingNode:
		for i := 0; i < len(node.Content); i += 2 {
			if err := expandEnvNode(node.Content[i+1]); err != nil {
				return err
			}
		}
		return nil
	case yaml.ScalarNode:
		if !strings.Contains(node.Value, "${") {
			return nil
		}
		expanded, err := expandString(node.Value)
		if err != nil {
			return fmt.Errorf("line %d: %w", node.Line, err)
		}
		node.Value = expanded
		if node.Style == 0 {
			// Re-resolve the tag on decode (e.g. "${PORT}" -> !!int).
			node.Tag = ""
		}
		return nil
	default:
		return nil
	}
}

// expandString expands ${NAME} and ${NAME:-default} in raw.
func expandString(raw string) (string, error) {
	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); {
		if raw[i] != '$' || i+1 >= len(raw) || raw[i+1] != '{' {
			b.WriteByte(raw[i])
			i++
			continue
		}
		end := strings.IndexByte(raw[i+2:], '}')
		if end < 0 {
			return "", fmt.Errorf("unterminated ${...} reference in %q", raw)
		}
		ref := raw[i+2 : i+2+end]
		i += 2 + end + 1
		name, def, hasDef := strings.Cut(ref, ":-")
		name = strings.TrimSpace(name)
		if name == "" {
			return "", fmt.Errorf("empty ${} reference in %q", raw)
		}
		value, ok := os.LookupEnv(name)
		if !ok || value == "" {
			if hasDef {
				value = def
			} else if !ok {
				return "", fmt.Errorf("environment variable %q is not set (use ${%s:-default} for an optional value)", name, name)
			}
		}
		b.WriteString(value)
	}
	return b.String(), nil
}
