package golog

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Compress selects the request body encoding.
type Compress string

const (
	// CompressGzip gzips request bodies (Content-Encoding: gzip). Default.
	CompressGzip Compress = "gzip"
	// CompressNone sends JSON bodies uncompressed.
	CompressNone Compress = "none"
)

// CallerMode controls whether the "caller" field (file.go:line) is captured.
type CallerMode int

const (
	// CallerAuto captures the caller for WARN and above (default).
	CallerAuto CallerMode = iota
	// CallerAlways captures the caller for every record.
	CallerAlways
	// CallerNever disables caller capture.
	CallerNever
)

// Default values from docs/sdk-design.md §1.2.
const (
	DefaultBatchMaxRecords = 500
	DefaultBatchMaxBytes   = 1 << 20 // 1 MiB
	DefaultFlushInterval   = time.Second
	DefaultQueueSize       = 10000
	DefaultTimeout         = 5 * time.Second
	DefaultMaxRetries      = 5
	DefaultMaxRetryAge     = 2 * time.Minute
	DefaultTraceSampleRate = 1.0
	// QueueFullReservePct is the extra queue capacity available to WARN+ records.
	QueueFullReservePct = 10
)

// DefaultMaskKeys are masked when Config.MaskKeys is nil.
var DefaultMaskKeys = []string{"password", "passwd", "secret", "token", "authorization", "card"}

// Config configures a Client. The zero value of every field selects the
// documented default; only Endpoint, APIKey and Service are required.
type Config struct {
	// Endpoint is the Collector base URL, e.g. "https://logs.example.com".
	Endpoint string
	// APIKey is the ingest key sent as "Authorization: Bearer <key>".
	APIKey string
	// Service names the logical service (1..128 chars of [A-Za-z0-9._-]).
	Service string
	// Instance identifies this process. Defaults to the hostname.
	Instance string
	// Env is a deployment label such as "prod" or "test".
	Env string
	// Version is the application version.
	Version string
	// MinLevel drops records below this level. Default INFO.
	MinLevel slog.Level
	// BatchMaxRecords is the maximum number of records per batch. Default 500.
	BatchMaxRecords int
	// BatchMaxBytes is the maximum uncompressed payload size per batch.
	// Default 1 MiB.
	BatchMaxBytes int
	// FlushInterval is the maximum time a partially filled batch waits before
	// it is sent. Default 1s.
	FlushInterval time.Duration
	// QueueSize is the record queue capacity. Default 10000.
	QueueSize int
	// Compress selects gzip (default) or no compression.
	Compress Compress
	// Timeout is the per-request HTTP timeout. Default 5s.
	Timeout time.Duration
	// MaxRetries is the number of retries per batch before it is dropped.
	// Default 5. Because 0 is also the zero value of an omitted field, an
	// explicit MaxRetries: 0 keeps the default; set DisableRetries to true
	// (or GOLOG_MAX_RETRIES=0) to disable retries.
	MaxRetries int
	// DisableRetries explicitly disables retries (equivalent to MaxRetries 0)
	// without changing the meaning of an omitted MaxRetries field.
	DisableRetries bool
	// MaxRetryAge drops a batch that could not be delivered within this age.
	// Default 2min.
	MaxRetryAge time.Duration
	// TraceSampleRatio is the head sampling ratio for root spans, in [0,1].
	// nil selects the default 1.0.
	TraceSampleRatio *float64
	// AlwaysReportErrorSpans reports unsampled spans whose status is ERROR.
	// nil selects the default true.
	AlwaysReportErrorSpans *bool
	// MaskKeys lists field names whose values are replaced by "***"
	// (case-insensitive, also matched as a dotted suffix). nil selects
	// DefaultMaskKeys; an empty non-nil slice disables masking.
	MaskKeys []string
	// Enabled is the master switch. nil selects the default true.
	Enabled *bool
	// CaptureCaller selects caller capture (default: WARN and above).
	CaptureCaller CallerMode
	// HTTPClient is used to talk to the Collector. Default: a client with
	// Timeout set from Config.Timeout.
	HTTPClient *http.Client
	// Logger receives SDK self-diagnostics (rate limited to one summary per
	// 60s). Default: a text logger on stderr.
	Logger *slog.Logger

	// maxRetriesSet records that ConfigFromEnv saw GOLOG_MAX_RETRIES, so an
	// explicit 0 from the environment is not mistaken for an omitted value.
	maxRetriesSet bool
}

// Bool returns a pointer to v, for Config fields that default to true.
func Bool(v bool) *bool { return &v }

// Float64 returns a pointer to v, for Config fields with a non-zero default.
func Float64(v float64) *float64 { return &v }

// DefaultConfig returns a Config with every default filled in.
func DefaultConfig() Config {
	return Config{
		MinLevel:               slog.LevelInfo,
		BatchMaxRecords:        DefaultBatchMaxRecords,
		BatchMaxBytes:          DefaultBatchMaxBytes,
		FlushInterval:          DefaultFlushInterval,
		QueueSize:              DefaultQueueSize,
		Compress:               CompressGzip,
		Timeout:                DefaultTimeout,
		MaxRetries:             DefaultMaxRetries,
		MaxRetryAge:            DefaultMaxRetryAge,
		TraceSampleRatio:       Float64(DefaultTraceSampleRate),
		AlwaysReportErrorSpans: Bool(true),
		Enabled:                Bool(true),
		CaptureCaller:          CallerAuto,
	}
}

var serviceRe = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// normalize fills defaults, resolves the instance name and validates the
// configuration. It returns an error only for invalid configuration.
func normalize(cfg Config) (Config, error) {
	def := DefaultConfig()
	if cfg.MinLevel == 0 {
		cfg.MinLevel = def.MinLevel
	}
	if cfg.BatchMaxRecords == 0 {
		cfg.BatchMaxRecords = def.BatchMaxRecords
	}
	if cfg.BatchMaxBytes == 0 {
		cfg.BatchMaxBytes = def.BatchMaxBytes
	}
	if cfg.FlushInterval == 0 {
		cfg.FlushInterval = def.FlushInterval
	}
	if cfg.QueueSize == 0 {
		cfg.QueueSize = def.QueueSize
	}
	if cfg.Compress == "" {
		cfg.Compress = def.Compress
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = def.Timeout
	}
	if cfg.DisableRetries {
		if cfg.MaxRetries < 0 {
			return cfg, fmt.Errorf("golog: invalid MaxRetries %d: must be >= 0", cfg.MaxRetries)
		}
		cfg.MaxRetries = 0
	} else if cfg.MaxRetries == 0 && !cfg.maxRetriesSet {
		cfg.MaxRetries = def.MaxRetries
	}
	if cfg.MaxRetryAge == 0 {
		cfg.MaxRetryAge = def.MaxRetryAge
	}
	if cfg.TraceSampleRatio == nil {
		cfg.TraceSampleRatio = def.TraceSampleRatio
	}
	if cfg.AlwaysReportErrorSpans == nil {
		cfg.AlwaysReportErrorSpans = def.AlwaysReportErrorSpans
	}
	if cfg.Enabled == nil {
		cfg.Enabled = def.Enabled
	}
	if cfg.MaskKeys == nil {
		cfg.MaskKeys = append([]string(nil), DefaultMaskKeys...)
	}
	if cfg.Logger == nil {
		cfg.Logger = defaultLogger()
	}

	cfg.Endpoint = strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	cfg.APIKey = strings.TrimSpace(cfg.APIKey)
	cfg.Service = strings.TrimSpace(cfg.Service)

	if cfg.Endpoint == "" {
		return cfg, errors.New("golog: Endpoint is required")
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil {
		return cfg, fmt.Errorf("golog: invalid Endpoint %q: %w", cfg.Endpoint, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return cfg, fmt.Errorf("golog: invalid Endpoint %q: scheme must be http or https", cfg.Endpoint)
	}
	if u.Host == "" {
		return cfg, fmt.Errorf("golog: invalid Endpoint %q: missing host", cfg.Endpoint)
	}
	if cfg.APIKey == "" {
		return cfg, errors.New("golog: APIKey is required")
	}
	if strings.ContainsAny(cfg.APIKey, "\r\n") {
		return cfg, errors.New("golog: APIKey must not contain CR or LF")
	}
	if cfg.Service == "" {
		return cfg, errors.New("golog: Service is required")
	}
	if cfg.Service == "." || cfg.Service == ".." {
		return cfg, fmt.Errorf("golog: invalid Service %q: must not be \".\" or \"..\"", cfg.Service)
	}
	if len(cfg.Service) > 128 || !serviceRe.MatchString(cfg.Service) {
		return cfg, fmt.Errorf("golog: invalid Service %q: want 1..128 chars of [A-Za-z0-9._-]", cfg.Service)
	}
	if cfg.Instance == "" {
		host, herr := os.Hostname()
		if herr != nil || host == "" {
			host = "unknown"
		}
		cfg.Instance = host
	}
	if len(cfg.Instance) > 128 {
		return cfg, fmt.Errorf("golog: invalid Instance: longer than 128 characters")
	}
	if cfg.BatchMaxRecords < 1 {
		return cfg, fmt.Errorf("golog: invalid BatchMaxRecords %d: must be >= 1", cfg.BatchMaxRecords)
	}
	if cfg.BatchMaxRecords > 5000 {
		return cfg, fmt.Errorf("golog: invalid BatchMaxRecords %d: protocol limit is 5000", cfg.BatchMaxRecords)
	}
	if cfg.BatchMaxBytes < 1 {
		return cfg, fmt.Errorf("golog: invalid BatchMaxBytes %d: must be >= 1", cfg.BatchMaxBytes)
	}
	if cfg.FlushInterval < 0 {
		return cfg, fmt.Errorf("golog: invalid FlushInterval %v: must be > 0", cfg.FlushInterval)
	}
	if cfg.QueueSize < 1 {
		return cfg, fmt.Errorf("golog: invalid QueueSize %d: must be >= 1", cfg.QueueSize)
	}
	if cfg.Compress != CompressGzip && cfg.Compress != CompressNone {
		return cfg, fmt.Errorf("golog: invalid Compress %q: want %q or %q", cfg.Compress, CompressGzip, CompressNone)
	}
	if cfg.Timeout < 0 {
		return cfg, fmt.Errorf("golog: invalid Timeout %v: must be > 0", cfg.Timeout)
	}
	if cfg.MaxRetries < 0 {
		return cfg, fmt.Errorf("golog: invalid MaxRetries %d: must be >= 0", cfg.MaxRetries)
	}
	if cfg.MaxRetryAge < 0 {
		return cfg, fmt.Errorf("golog: invalid MaxRetryAge %v: must be > 0", cfg.MaxRetryAge)
	}
	if ratio := *cfg.TraceSampleRatio; ratio < 0 || ratio > 1 {
		return cfg, fmt.Errorf("golog: invalid TraceSampleRatio %v: must be within [0,1]", ratio)
	}
	switch cfg.CaptureCaller {
	case CallerAuto, CallerAlways, CallerNever:
	default:
		return cfg, fmt.Errorf("golog: invalid CaptureCaller %d", cfg.CaptureCaller)
	}
	return cfg, nil
}

// defaultLogger writes SDK self-diagnostics to stderr.
func defaultLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
}

// Environment variable names read by ConfigFromEnv (docs/sdk-design.md §1.2).
const (
	envEndpoint          = "GOLOG_ENDPOINT"
	envAPIKey            = "GOLOG_API_KEY"
	envService           = "GOLOG_SERVICE"
	envInstance          = "GOLOG_INSTANCE"
	envEnv               = "GOLOG_ENV"
	envVersion           = "GOLOG_VERSION"
	envMinLevel          = "GOLOG_MIN_LEVEL"
	envBatchMaxRecords   = "GOLOG_BATCH_MAX_RECORDS"
	envBatchMaxBytes     = "GOLOG_BATCH_MAX_BYTES"
	envFlushInterval     = "GOLOG_FLUSH_INTERVAL"
	envQueueSize         = "GOLOG_QUEUE_SIZE"
	envCompress          = "GOLOG_COMPRESS"
	envTimeout           = "GOLOG_TIMEOUT"
	envMaxRetries        = "GOLOG_MAX_RETRIES"
	envMaxRetryAge       = "GOLOG_MAX_RETRY_AGE"
	envTraceSampleRatio  = "GOLOG_TRACE_SAMPLE_RATIO"
	envAlwaysReportError = "GOLOG_ALWAYS_REPORT_ERROR_SPANS"
	envMaskKeys          = "GOLOG_MASK_KEYS"
	envEnabled           = "GOLOG_ENABLED"
	envCaptureCaller     = "GOLOG_CAPTURE_CALLER"
)

// ConfigFromEnv builds a Config from the GOLOG_* environment variables.
// Unset or empty variables keep their default; malformed values return an
// error. The returned config is not yet validated (New does that).
func ConfigFromEnv() (Config, error) {
	cfg := Config{
		Endpoint: os.Getenv(envEndpoint),
		APIKey:   os.Getenv(envAPIKey),
		Service:  os.Getenv(envService),
		Instance: os.Getenv(envInstance),
		Env:      os.Getenv(envEnv),
		Version:  os.Getenv(envVersion),
	}
	var err error
	if v := os.Getenv(envMinLevel); v != "" {
		if cfg.MinLevel, err = ParseLevel(v); err != nil {
			return cfg, fmt.Errorf("golog: %s: %w", envMinLevel, err)
		}
	}
	if cfg.BatchMaxRecords, err = envInt(envBatchMaxRecords, 0); err != nil {
		return cfg, err
	}
	if cfg.BatchMaxBytes, err = envInt(envBatchMaxBytes, 0); err != nil {
		return cfg, err
	}
	if cfg.QueueSize, err = envInt(envQueueSize, 0); err != nil {
		return cfg, err
	}
	if v := strings.TrimSpace(os.Getenv(envMaxRetries)); v != "" {
		n, perr := strconv.Atoi(v)
		if perr != nil {
			return cfg, fmt.Errorf("golog: %s: %w", envMaxRetries, perr)
		}
		cfg.MaxRetries = n
		cfg.maxRetriesSet = true
	}
	if cfg.FlushInterval, err = envDuration(envFlushInterval, 0); err != nil {
		return cfg, err
	}
	if cfg.Timeout, err = envDuration(envTimeout, 0); err != nil {
		return cfg, err
	}
	if cfg.MaxRetryAge, err = envDuration(envMaxRetryAge, 0); err != nil {
		return cfg, err
	}
	if v := os.Getenv(envCompress); v != "" {
		cfg.Compress = Compress(strings.ToLower(strings.TrimSpace(v)))
	}
	if v := os.Getenv(envTraceSampleRatio); v != "" {
		f, perr := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if perr != nil {
			return cfg, fmt.Errorf("golog: %s: %w", envTraceSampleRatio, perr)
		}
		cfg.TraceSampleRatio = Float64(f)
	}
	if v := os.Getenv(envAlwaysReportError); v != "" {
		b, perr := parseBool(v)
		if perr != nil {
			return cfg, fmt.Errorf("golog: %s: %w", envAlwaysReportError, perr)
		}
		cfg.AlwaysReportErrorSpans = Bool(b)
	}
	if v := os.Getenv(envEnabled); v != "" {
		b, perr := parseBool(v)
		if perr != nil {
			return cfg, fmt.Errorf("golog: %s: %w", envEnabled, perr)
		}
		cfg.Enabled = Bool(b)
	}
	if v, ok := os.LookupEnv(envMaskKeys); ok {
		cfg.MaskKeys = splitList(v)
		if cfg.MaskKeys == nil {
			cfg.MaskKeys = []string{}
		}
	}
	if v := os.Getenv(envCaptureCaller); v != "" {
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "auto":
			cfg.CaptureCaller = CallerAuto
		case "always", "true", "1":
			cfg.CaptureCaller = CallerAlways
		case "never", "false", "0", "off":
			cfg.CaptureCaller = CallerNever
		default:
			return cfg, fmt.Errorf("golog: %s: invalid value %q (want auto, always or never)", envCaptureCaller, v)
		}
	}
	return cfg, nil
}

func envInt(name string, def int) (int, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def, fmt.Errorf("golog: %s: %w", name, err)
	}
	return n, nil
}

// envDuration parses a Go duration ("1s", "500ms") or a plain number of
// seconds ("30"), which is what most deployment manifests use.
func envDuration(name string, def time.Duration) (time.Duration, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def, nil
	}
	if d, err := time.ParseDuration(v); err == nil {
		return d, nil
	}
	if f, err := strconv.ParseFloat(v, 64); err == nil {
		return time.Duration(f * float64(time.Second)), nil
	}
	return def, fmt.Errorf("golog: %s: invalid duration %q", name, v)
}

func parseBool(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "true", "yes", "on", "y":
		return true, nil
	case "0", "false", "no", "off", "n":
		return false, nil
	}
	return false, fmt.Errorf("invalid boolean %q", s)
}

func splitList(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
