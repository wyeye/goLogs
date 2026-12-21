package cn.wyeye.golog;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Immutable SDK configuration (docs/sdk-design.md §1.2).
 *
 * <p>Every option is optional except {@code endpoint}, {@code apiKey} and
 * {@code service}; the zero value of every field selects the documented
 * default. Values can be supplied explicitly through the {@link Builder},
 * from system properties ({@code golog.endpoint}, …) or from environment
 * variables ({@code GOLOG_ENDPOINT}, …); precedence is
 * <em>explicit &gt; system property &gt; environment variable</em>.</p>
 *
 * <p>Validation happens in {@link Builder#build()}, so configuration errors
 * surface as {@link IllegalArgumentException} at construction time and never
 * on a logging path.</p>
 */
public final class GologConfig {

    /** Prefix of the system properties read by {@link #fromEnv()}. */
    public static final String PROPERTY_PREFIX = "golog.";
    /** Prefix of the environment variables read by {@link #fromEnv()}. */
    public static final String ENV_PREFIX = "GOLOG_";

    /** Default {@code batch_max_records} (protocol maximum is 5000). */
    public static final int DEFAULT_BATCH_MAX_RECORDS = 500;
    /** Default {@code batch_max_bytes} (1 MiB uncompressed). */
    public static final int DEFAULT_BATCH_MAX_BYTES = 1 << 20;
    /** Default {@code flush_interval} in milliseconds (1s). */
    public static final long DEFAULT_FLUSH_INTERVAL_MILLIS = 1000L;
    /** Default {@code queue_size} in records. */
    public static final int DEFAULT_QUEUE_SIZE = 10000;
    /** Default per-request HTTP timeout in milliseconds (5s). */
    public static final long DEFAULT_TIMEOUT_MILLIS = 5000L;
    /** Default {@code max_retries}. */
    public static final int DEFAULT_MAX_RETRIES = 5;
    /** Default {@code max_retry_age} in milliseconds (2min). */
    public static final long DEFAULT_MAX_RETRY_AGE_MILLIS = 120000L;
    /** Default root span {@code trace_sample_ratio}. */
    public static final double DEFAULT_TRACE_SAMPLE_RATIO = 1.0d;
    /** Default {@code always_report_error_spans}. */
    public static final boolean DEFAULT_ALWAYS_REPORT_ERROR_SPANS = true;
    /** Default {@code enabled}. */
    public static final boolean DEFAULT_ENABLED = true;
    /** Default {@code shutdown_hook}. */
    public static final boolean DEFAULT_SHUTDOWN_HOOK = true;
    /** Default time budget of the JVM shutdown hook (5s). */
    public static final long DEFAULT_SHUTDOWN_TIMEOUT_MILLIS = 5000L;

    /** Field names masked by default (case-insensitive). */
    public static final List<String> DEFAULT_MASK_KEYS = Collections.unmodifiableList(
            Arrays.asList("password", "passwd", "secret", "token", "authorization", "card"));

    /** Ordered property names (without prefix) and their environment variables. */
    private static final String[][] SOURCES = {
            {"endpoint", "GOLOG_ENDPOINT"},
            {"api-key", "GOLOG_API_KEY"},
            {"service", "GOLOG_SERVICE"},
            {"instance", "GOLOG_INSTANCE"},
            {"env", "GOLOG_ENV"},
            {"version", "GOLOG_VERSION"},
            {"host", "GOLOG_HOST"},
            {"min-level", "GOLOG_MIN_LEVEL"},
            {"batch-max-records", "GOLOG_BATCH_MAX_RECORDS"},
            {"batch-max-bytes", "GOLOG_BATCH_MAX_BYTES"},
            {"flush-interval", "GOLOG_FLUSH_INTERVAL"},
            {"queue-size", "GOLOG_QUEUE_SIZE"},
            {"compress", "GOLOG_COMPRESS"},
            {"timeout", "GOLOG_TIMEOUT"},
            {"max-retries", "GOLOG_MAX_RETRIES"},
            {"max-retry-age", "GOLOG_MAX_RETRY_AGE"},
            {"trace-sample-ratio", "GOLOG_TRACE_SAMPLE_RATIO"},
            {"always-report-error-spans", "GOLOG_ALWAYS_REPORT_ERROR_SPANS"},
            {"mask-keys", "GOLOG_MASK_KEYS"},
            {"enabled", "GOLOG_ENABLED"},
            {"capture-caller", "GOLOG_CAPTURE_CALLER"},
            {"shutdown-hook", "GOLOG_SHUTDOWN_HOOK"},
            {"shutdown-timeout", "GOLOG_SHUTDOWN_TIMEOUT"},
    };

    private final String endpoint;
    private final String apiKey;
    private final String service;
    private final String instance;
    private final String env;
    private final String version;
    private final String host;
    private final Level minLevel;
    private final int batchMaxRecords;
    private final int batchMaxBytes;
    private final long flushIntervalMillis;
    private final int queueSize;
    private final Compress compress;
    private final long timeoutMillis;
    private final int maxRetries;
    private final long maxRetryAgeMillis;
    private final double traceSampleRatio;
    private final boolean alwaysReportErrorSpans;
    private final List<String> maskKeys;
    private final boolean enabled;
    private final CallerMode captureCaller;
    private final boolean shutdownHook;
    private final long shutdownTimeoutMillis;

    private GologConfig(Builder b) {
        this.endpoint = b.endpoint;
        this.apiKey = b.apiKey;
        this.service = b.service;
        this.instance = b.instance;
        this.env = b.env;
        this.version = b.version;
        this.host = b.host;
        this.minLevel = b.minLevel;
        this.batchMaxRecords = b.batchMaxRecords;
        this.batchMaxBytes = b.batchMaxBytes;
        this.flushIntervalMillis = b.flushIntervalMillis;
        this.queueSize = b.queueSize;
        this.compress = b.compress;
        this.timeoutMillis = b.timeoutMillis;
        this.maxRetries = b.maxRetries;
        this.maxRetryAgeMillis = b.maxRetryAgeMillis;
        this.traceSampleRatio = b.traceSampleRatio;
        this.alwaysReportErrorSpans = b.alwaysReportErrorSpans;
        this.maskKeys = Collections.unmodifiableList(new ArrayList<String>(b.maskKeys));
        this.enabled = b.enabled;
        this.captureCaller = b.captureCaller;
        this.shutdownHook = b.shutdownHook;
        this.shutdownTimeoutMillis = b.shutdownTimeoutMillis;
    }

    /** A builder with all defaults. */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * A builder pre-filled from system properties ({@code golog.*}) and
     * environment variables ({@code GOLOG_*}); system properties win over
     * environment variables and later explicit setters win over both.
     *
     * <p>Malformed values are collected and reported by {@link Builder#build()}
     * as {@link IllegalArgumentException}, so this method never throws.</p>
     */
    public static Builder fromEnv() {
        Map<String, String> props = new LinkedHashMap<String, String>();
        Map<String, String> envs = new LinkedHashMap<String, String>();
        for (String[] source : SOURCES) {
            String prop = System.getProperty(PROPERTY_PREFIX + source[0]);
            if (prop != null) {
                props.put(PROPERTY_PREFIX + source[0], prop);
            }
            String env = System.getenv(source[1]);
            if (env != null) {
                envs.put(source[1], env);
            }
        }
        return fromSources(props, envs);
    }

    /** Test/embedding hook: build from explicit property/env maps. */
    static Builder fromSources(Map<String, String> props, Map<String, String> envs) {
        Builder b = new Builder();
        for (String[] source : SOURCES) {
            String propName = PROPERTY_PREFIX + source[0];
            String envName = source[1];
            if (props != null && props.containsKey(propName)) {
                b.set(propName, props.get(propName));
            } else if (envs != null && envs.containsKey(envName)) {
                b.set(envName, envs.get(envName));
            }
        }
        return b;
    }

    /** Collector base URL, e.g. {@code https://logs.example.com}. */
    public String endpoint() {
        return endpoint;
    }

    /** Ingest key sent as {@code Authorization: Bearer <key>}. */
    public String apiKey() {
        return apiKey;
    }

    /** Logical service name (1..128 chars of {@code [A-Za-z0-9._-]}). */
    public String service() {
        return service;
    }

    /** Process/pod identity; defaults to the host name. */
    public String instance() {
        return instance;
    }

    /** Deployment environment label, or empty. */
    public String env() {
        return env;
    }

    /** Application version, or empty. */
    public String version() {
        return version;
    }

    /** Host name reported in the resource block. */
    public String host() {
        return host;
    }

    /** Records below this level are dropped. */
    public Level minLevel() {
        return minLevel;
    }

    /** Maximum records per batch. */
    public int batchMaxRecords() {
        return batchMaxRecords;
    }

    /** Maximum uncompressed bytes per batch. */
    public int batchMaxBytes() {
        return batchMaxBytes;
    }

    /** Maximum time a partial batch waits before it is sent. */
    public long flushIntervalMillis() {
        return flushIntervalMillis;
    }

    /** Bounded queue capacity in records (WARN+ gets a 10% reserve). */
    public int queueSize() {
        return queueSize;
    }

    /** Request body encoding. */
    public Compress compress() {
        return compress;
    }

    /** Per-attempt HTTP timeout. */
    public long timeoutMillis() {
        return timeoutMillis;
    }

    /** Retries per batch before it is dropped. */
    public int maxRetries() {
        return maxRetries;
    }

    /** Age after which an undeliverable batch is dropped. */
    public long maxRetryAgeMillis() {
        return maxRetryAgeMillis;
    }

    /** Head sampling ratio for root spans, in {@code [0,1]}. */
    public double traceSampleRatio() {
        return traceSampleRatio;
    }

    /** Whether unsampled ERROR spans are reported anyway. */
    public boolean alwaysReportErrorSpans() {
        return alwaysReportErrorSpans;
    }

    /** Unmodifiable list of masked field names (empty disables masking). */
    public List<String> maskKeys() {
        return maskKeys;
    }

    /** Master switch; when false the SDK does nothing. */
    public boolean enabled() {
        return enabled;
    }

    /** Caller capture policy. */
    public CallerMode captureCaller() {
        return captureCaller;
    }

    /** Whether a JVM shutdown hook flushes on exit. */
    public boolean shutdownHook() {
        return shutdownHook;
    }

    /** Time budget of the shutdown hook / close. */
    public long shutdownTimeoutMillis() {
        return shutdownTimeoutMillis;
    }

    /**
     * Compares every effective option (not the identity) with {@code other}.
     *
     * <p>Used by {@link Golog#initOrReuse} to decide whether an already
     * initialised client can be shared: only an identical configuration is
     * considered equivalent, so any explicit difference re-initialises.</p>
     *
     * @param other the configuration to compare with, may be {@code null}
     * @return true when both configurations would behave identically
     */
    public boolean sameAs(GologConfig other) {
        if (this == other) {
            return true;
        }
        if (other == null) {
            return false;
        }
        return equal(endpoint, other.endpoint)
                && equal(apiKey, other.apiKey)
                && equal(service, other.service)
                && equal(instance, other.instance)
                && equal(env, other.env)
                && equal(version, other.version)
                && equal(host, other.host)
                && minLevel == other.minLevel
                && batchMaxRecords == other.batchMaxRecords
                && batchMaxBytes == other.batchMaxBytes
                && flushIntervalMillis == other.flushIntervalMillis
                && queueSize == other.queueSize
                && compress == other.compress
                && timeoutMillis == other.timeoutMillis
                && maxRetries == other.maxRetries
                && maxRetryAgeMillis == other.maxRetryAgeMillis
                && Double.compare(traceSampleRatio, other.traceSampleRatio) == 0
                && alwaysReportErrorSpans == other.alwaysReportErrorSpans
                && maskKeys.equals(other.maskKeys)
                && enabled == other.enabled
                && captureCaller == other.captureCaller
                && shutdownHook == other.shutdownHook
                && shutdownTimeoutMillis == other.shutdownTimeoutMillis;
    }

    private static boolean equal(String a, String b) {
        return a == null ? b == null : a.equals(b);
    }

    @Override
    public String toString() {
        return "GologConfig{endpoint=" + endpoint
                + ", service=" + service
                + ", instance=" + instance
                + ", env=" + env
                + ", version=" + version
                + ", minLevel=" + minLevel
                + ", queueSize=" + queueSize
                + ", batchMaxRecords=" + batchMaxRecords
                + ", compress=" + compress
                + ", enabled=" + enabled + '}';
    }

    /** Mutable builder for {@link GologConfig}; not thread safe. */
    public static final class Builder {

        private final List<String> problems = new ArrayList<String>();

        private String endpoint;
        private String apiKey;
        private boolean apiKeyHasCrLf;
        private String service;
        private String instance;
        private String env = "";
        private String version = "";
        private String host;
        private Level minLevel = Level.INFO;
        private int batchMaxRecords = DEFAULT_BATCH_MAX_RECORDS;
        private int batchMaxBytes = DEFAULT_BATCH_MAX_BYTES;
        private long flushIntervalMillis = DEFAULT_FLUSH_INTERVAL_MILLIS;
        private int queueSize = DEFAULT_QUEUE_SIZE;
        private Compress compress = Compress.GZIP;
        private long timeoutMillis = DEFAULT_TIMEOUT_MILLIS;
        private int maxRetries = DEFAULT_MAX_RETRIES;
        private long maxRetryAgeMillis = DEFAULT_MAX_RETRY_AGE_MILLIS;
        private double traceSampleRatio = DEFAULT_TRACE_SAMPLE_RATIO;
        private boolean alwaysReportErrorSpans = DEFAULT_ALWAYS_REPORT_ERROR_SPANS;
        private List<String> maskKeys = new ArrayList<String>(DEFAULT_MASK_KEYS);
        private boolean enabled = DEFAULT_ENABLED;
        private CallerMode captureCaller = CallerMode.AUTO;
        private boolean shutdownHook = DEFAULT_SHUTDOWN_HOOK;
        private long shutdownTimeoutMillis = DEFAULT_SHUTDOWN_TIMEOUT_MILLIS;

        private Builder() {
        }

        /** Collector base URL; required. */
        public Builder endpoint(String endpoint) {
            this.endpoint = endpoint == null ? null : endpoint.trim();
            return this;
        }

        /** Ingest API key; required. */
        public Builder apiKey(String apiKey) {
            this.apiKeyHasCrLf = apiKey != null
                    && (apiKey.indexOf('\r') >= 0 || apiKey.indexOf('\n') >= 0);
            this.apiKey = apiKey == null ? null : apiKey.trim();
            return this;
        }

        /** Logical service name; required. */
        public Builder service(String service) {
            this.service = service == null ? null : service.trim();
            return this;
        }

        /** Instance name; defaults to the host name. */
        public Builder instance(String instance) {
            this.instance = instance == null ? null : instance.trim();
            return this;
        }

        /** Deployment environment label. */
        public Builder env(String env) {
            this.env = env == null ? "" : env.trim();
            return this;
        }

        /** Application version. */
        public Builder version(String version) {
            this.version = version == null ? "" : version.trim();
            return this;
        }

        /** Host name overrides the local host name in the resource block. */
        public Builder host(String host) {
            this.host = host == null ? null : host.trim();
            return this;
        }

        /** Minimum reported level ({@code DEBUG} … {@code FATAL}). */
        public Builder minLevel(Level level) {
            if (level != null) {
                this.minLevel = level;
            }
            return this;
        }

        /** Minimum reported level by name; malformed values fail at build time. */
        public Builder minLevel(String level) {
            try {
                this.minLevel = Level.parse(level);
            } catch (IllegalArgumentException e) {
                problems.add(e.getMessage());
            }
            return this;
        }

        /** Maximum records per batch (1..5000). */
        public Builder batchMaxRecords(int batchMaxRecords) {
            this.batchMaxRecords = batchMaxRecords;
            return this;
        }

        /** Maximum uncompressed bytes per batch. */
        public Builder batchMaxBytes(int batchMaxBytes) {
            this.batchMaxBytes = batchMaxBytes;
            return this;
        }

        /** Maximum time a partial batch waits (milliseconds). */
        public Builder flushIntervalMillis(long flushIntervalMillis) {
            this.flushIntervalMillis = flushIntervalMillis;
            return this;
        }

        /** Bounded queue capacity in records. */
        public Builder queueSize(int queueSize) {
            this.queueSize = queueSize;
            return this;
        }

        /** Body encoding ({@code gzip} or {@code none}). */
        public Builder compress(Compress compress) {
            if (compress != null) {
                this.compress = compress;
            }
            return this;
        }

        /** Body encoding by name; malformed values fail at build time. */
        public Builder compress(String compress) {
            try {
                this.compress = Compress.parse(compress);
            } catch (IllegalArgumentException e) {
                problems.add(e.getMessage());
            }
            return this;
        }

        /** Per-attempt HTTP timeout (milliseconds). */
        public Builder timeoutMillis(long timeoutMillis) {
            this.timeoutMillis = timeoutMillis;
            return this;
        }

        /** Retries per batch (>= 0). */
        public Builder maxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
            return this;
        }

        /** Maximum age of a retried batch (milliseconds). */
        public Builder maxRetryAgeMillis(long maxRetryAgeMillis) {
            this.maxRetryAgeMillis = maxRetryAgeMillis;
            return this;
        }

        /** Root span sampling ratio in {@code [0,1]}. */
        public Builder traceSampleRatio(double traceSampleRatio) {
            this.traceSampleRatio = traceSampleRatio;
            return this;
        }

        /** Whether unsampled ERROR spans are reported anyway. */
        public Builder alwaysReportErrorSpans(boolean alwaysReportErrorSpans) {
            this.alwaysReportErrorSpans = alwaysReportErrorSpans;
            return this;
        }

        /** Masked field names; {@code null} keeps the defaults, empty disables. */
        public Builder maskKeys(List<String> maskKeys) {
            if (maskKeys != null) {
                this.maskKeys = new ArrayList<String>(maskKeys);
            }
            return this;
        }

        /** Masked field names as a comma separated list; blank disables masking. */
        public Builder maskKeys(String csv) {
            List<String> keys = new ArrayList<String>();
            if (csv != null) {
                for (String part : csv.split(",")) {
                    String p = part.trim();
                    if (!p.isEmpty()) {
                        keys.add(p);
                    }
                }
            }
            this.maskKeys = keys;
            return this;
        }

        /** Master switch. */
        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        /** Caller capture policy. */
        public Builder captureCaller(CallerMode mode) {
            if (mode != null) {
                this.captureCaller = mode;
            }
            return this;
        }

        /** Caller capture policy by name; malformed values fail at build time. */
        public Builder captureCaller(String mode) {
            try {
                this.captureCaller = CallerMode.parse(mode);
            } catch (IllegalArgumentException e) {
                problems.add(e.getMessage());
            }
            return this;
        }

        /** Whether the SDK registers a JVM shutdown hook (default on). */
        public Builder shutdownHook(boolean shutdownHook) {
            this.shutdownHook = shutdownHook;
            return this;
        }

        /** JVM shutdown hook / close time budget (milliseconds). */
        public Builder shutdownTimeoutMillis(long shutdownTimeoutMillis) {
            this.shutdownTimeoutMillis = shutdownTimeoutMillis;
            return this;
        }

        /**
         * Applies one property value, for property-source based configuration
         * (Spring {@code golog.endpoint=…}, environment, system properties).
         * Accepts {@code golog.endpoint}, {@code endpoint}, {@code api-key},
         * {@code apiKey} and similar spellings; malformed values are collected
         * and reported by {@link #build()}.
         */
        public Builder set(String name, String value) {
            if (name == null || name.isEmpty()) {
                problems.add("empty property name");
                return this;
            }
            String key = normalizeKey(name);
            switch (key) {
                case "endpoint":
                    return endpoint(value);
                case "apikey":
                    return apiKey(value);
                case "service":
                    return service(value);
                case "instance":
                    return instance(value);
                case "env":
                    return env(value);
                case "version":
                    return version(value);
                case "host":
                    return host(value);
                case "minlevel":
                    return minLevel(value);
                case "batchmaxrecords":
                    return batchMaxRecords(intValue(name, value));
                case "batchmaxbytes":
                    return batchMaxBytes(intValue(name, value));
                case "flushinterval":
                    return flushIntervalMillis(durationValue(name, value));
                case "queuesize":
                    return queueSize(intValue(name, value));
                case "compress":
                    return compress(value);
                case "timeout":
                    return timeoutMillis(durationValue(name, value));
                case "maxretries":
                    return maxRetries(intValue(name, value));
                case "maxretryage":
                    return maxRetryAgeMillis(durationValue(name, value));
                case "tracesampleratio":
                    return traceSampleRatio(doubleValue(name, value));
                case "alwaysreporterrorspans":
                    return alwaysReportErrorSpans(booleanValue(name, value));
                case "maskkeys":
                    return maskKeys(value);
                case "enabled":
                    return enabled(booleanValue(name, value));
                case "capturecaller":
                    return captureCaller(value);
                case "shutdownhook":
                    return shutdownHook(booleanValue(name, value));
                case "shutdowntimeout":
                    return shutdownTimeoutMillis(durationValue(name, value));
                default:
                    problems.add("unknown configuration property \"" + name + "\"");
                    return this;
            }
        }

        private int intValue(String name, String value) {
            try {
                return Integer.parseInt(value.trim());
            } catch (RuntimeException e) {
                problems.add(name + ": invalid integer \"" + value + "\"");
                return 0;
            }
        }

        private double doubleValue(String name, String value) {
            try {
                return Double.parseDouble(value.trim());
            } catch (RuntimeException e) {
                problems.add(name + ": invalid number \"" + value + "\"");
                return 0d;
            }
        }

        private boolean booleanValue(String name, String value) {
            String v = value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
            switch (v) {
                case "1":
                case "true":
                case "yes":
                case "on":
                case "y":
                    return true;
                case "0":
                case "false":
                case "no":
                case "off":
                case "n":
                    return false;
                default:
                    problems.add(name + ": invalid boolean \"" + value + "\"");
                    return false;
            }
        }

        /**
         * Parses a duration: {@code 1s}, {@code 500ms}, {@code 2m}, {@code 1h}
         * or a plain number of seconds ({@code 5}).
         */
        private long durationValue(String name, String value) {
            Long millis = parseDurationMillis(value);
            if (millis == null) {
                problems.add(name + ": invalid duration \"" + value + "\"");
                return 0L;
            }
            return millis;
        }

        /**
         * Builds and validates the configuration.
         *
         * @throws IllegalArgumentException when the configuration is invalid
         */
        public GologConfig build() {
            String normalizedEndpoint = endpoint == null ? "" : endpoint;
            while (normalizedEndpoint.endsWith("/")) {
                normalizedEndpoint = normalizedEndpoint.substring(0, normalizedEndpoint.length() - 1);
            }
            if (normalizedEndpoint.isEmpty()) {
                problems.add("endpoint is required");
            } else if (!isValidEndpoint(normalizedEndpoint)) {
                problems.add("invalid endpoint \"" + normalizedEndpoint
                        + "\": want http(s)://host[:port][/path]");
            }
            if (apiKeyHasCrLf) {
                problems.add("invalid apiKey: must not contain CR or LF");
            }
            if (apiKey == null || apiKey.isEmpty()) {
                problems.add("apiKey is required");
            }
            if (service == null || service.isEmpty()) {
                problems.add("service is required");
            } else if (".".equals(service) || "..".equals(service)) {
                problems.add("invalid service \"" + service
                        + "\": must not be \".\" or \"..\"");
            } else if (service.length() > 128 || !service.matches("[A-Za-z0-9._-]+")) {
                problems.add("invalid service \"" + service
                        + "\": want 1..128 chars of [A-Za-z0-9._-]");
            }
            if (instance == null || instance.isEmpty()) {
                instance = defaultHostname();
            }
            if (instance.length() > 128) {
                problems.add("invalid instance: longer than 128 characters");
            }
            if (batchMaxRecords < 1 || batchMaxRecords > 5000) {
                problems.add("invalid batchMaxRecords " + batchMaxRecords
                        + ": want 1..5000 (protocol limit)");
            }
            if (batchMaxBytes < 1) {
                problems.add("invalid batchMaxBytes " + batchMaxBytes + ": want >= 1");
            }
            if (flushIntervalMillis < 1) {
                problems.add("invalid flushInterval " + flushIntervalMillis + "ms: want > 0");
            }
            if (queueSize < 1) {
                problems.add("invalid queueSize " + queueSize + ": want >= 1");
            }
            if (timeoutMillis < 1) {
                problems.add("invalid timeout " + timeoutMillis + "ms: want > 0");
            }
            if (maxRetries < 0) {
                problems.add("invalid maxRetries " + maxRetries + ": want >= 0");
            }
            if (maxRetryAgeMillis < 1) {
                problems.add("invalid maxRetryAge " + maxRetryAgeMillis + "ms: want > 0");
            }
            if (Double.isNaN(traceSampleRatio) || traceSampleRatio < 0d || traceSampleRatio > 1d) {
                problems.add("invalid traceSampleRatio " + traceSampleRatio + ": want [0,1]");
            }
            if (shutdownTimeoutMillis < 0) {
                problems.add("invalid shutdownTimeout " + shutdownTimeoutMillis + "ms: want >= 0");
            }
            if (!problems.isEmpty()) {
                StringBuilder sb = new StringBuilder("invalid goLogs configuration: ");
                for (int i = 0; i < problems.size(); i++) {
                    if (i > 0) {
                        sb.append("; ");
                    }
                    sb.append(problems.get(i));
                }
                throw new IllegalArgumentException(sb.toString());
            }
            endpoint = normalizedEndpoint;
            host = (host == null || host.isEmpty()) ? defaultHostname() : host;
            return new GologConfig(this);
        }

        /**
         * Normalizes a property name: strips the {@code golog.} prefix and all
         * {@code -}/{@code _}/{@code .} separators, lowercases the rest.
         */
        private static String normalizeKey(String name) {
            String key = name.trim();
            String lower = key.toLowerCase(Locale.ROOT);
            if (lower.startsWith(PROPERTY_PREFIX)) {
                key = key.substring(PROPERTY_PREFIX.length());
            } else if (lower.startsWith("golog_")) {
                key = key.substring("golog_".length());
            }
            StringBuilder sb = new StringBuilder(key.length());
            for (int i = 0; i < key.length(); i++) {
                char c = key.charAt(i);
                if (c == '-' || c == '_' || c == '.' || Character.isWhitespace(c)) {
                    continue;
                }
                sb.append(Character.toLowerCase(c));
            }
            return sb.toString();
        }
    }

    /** Parses a duration per {@link Builder#set(String, String)}. */
    public static Long parseDurationMillis(String value) {
        if (value == null) {
            return null;
        }
        String v = value.trim().toLowerCase(Locale.ROOT);
        if (v.isEmpty()) {
            return null;
        }
        try {
            long multiplier = 1000L;
            boolean hasUnit = false;
            String number = v;
            if (v.endsWith("ms")) {
                hasUnit = true;
                multiplier = 1L;
                number = v.substring(0, v.length() - 2);
            } else if (v.endsWith("s")) {
                hasUnit = true;
                multiplier = 1000L;
                number = v.substring(0, v.length() - 1);
            } else if (v.endsWith("m")) {
                hasUnit = true;
                multiplier = 60_000L;
                number = v.substring(0, v.length() - 1);
            } else if (v.endsWith("h")) {
                hasUnit = true;
                multiplier = 3_600_000L;
                number = v.substring(0, v.length() - 1);
            }
            if (!hasUnit) {
                multiplier = 1000L;
            }
            number = number.trim();
            if (number.isEmpty()) {
                return null;
            }
            double d = Double.parseDouble(number);
            long millis = (long) (d * multiplier);
            return millis < 0 ? null : millis;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static boolean isValidEndpoint(String endpoint) {
        try {
            URI uri = new URI(endpoint);
            String scheme = uri.getScheme();
            boolean schemeOk = "http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme);
            return schemeOk && uri.getHost() != null && !uri.getHost().isEmpty();
        } catch (URISyntaxException e) {
            return false;
        }
    }

    /** Resolves the local host name, falling back to {@code unknown}. */
    static String defaultHostname() {
        try {
            String host = java.net.InetAddress.getLocalHost().getHostName();
            if (host != null && !host.isEmpty()) {
                return host;
            }
        } catch (Throwable ignored) {
            // fall through
        }
        String env = System.getenv("HOSTNAME");
        return env == null || env.isEmpty() ? "unknown" : env;
    }
}
