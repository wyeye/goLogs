package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.servlet.jakarta.GologFilter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.info.BuildProperties;
import org.springframework.core.env.Environment;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * All goLogs options, bound from {@code golog.*}
 * (docs/sdk-design.md §1.2, §3).
 *
 * <pre>{@code
 * golog:
 *   endpoint: ${GOLOG_ENDPOINT}
 *   api-key: ${GOLOG_API_KEY}
 *   service: order-svc          # defaults to spring.application.name
 *   env: prod                   # defaults to the first active profile
 *   trace-sample-ratio: 0.1
 *   web:
 *     exclude-paths: [/actuator/**, /health]
 *   client:
 *     rest-template:
 *       enabled: true
 *     okhttp:
 *       enabled: true
 * }</pre>
 *
 * <p>Environment variables are supported through Boot's relaxed binding
 * ({@code GOLOG_ENDPOINT} → {@code golog.endpoint}), so the core SDK's
 * {@code GOLOG_*} variables keep working unchanged. {@code service},
 * {@code env} and {@code version} fall back to {@code spring.application.name},
 * the first active profile and {@link BuildProperties}.</p>
 */
@ConfigurationProperties(prefix = "golog")
public class GologProperties {

    /** Master switch; false disables the whole starter (no client, no filter). */
    private boolean enabled = GologConfig.DEFAULT_ENABLED;

    /** Collector base URL, e.g. {@code https://logs.example.com}. Required to activate the SDK. */
    private String endpoint;

    /** Ingest key sent as {@code Authorization: Bearer}. */
    private String apiKey;

    /** Logical service name; defaults to {@code spring.application.name}. */
    private String service;

    /** Instance name; defaults to the host name. */
    private String instance;

    /** Deployment environment; defaults to the first active Spring profile. */
    private String env;

    /** Application version; defaults to {@link BuildProperties#getVersion()}. */
    private String version;

    /** Host name reported in the resource block. */
    private String host;

    /** Records below this level are dropped ({@code DEBUG} … {@code FATAL}). */
    private String minLevel = "INFO";

    /** Maximum records per batch (1..5000). */
    private int batchMaxRecords = GologConfig.DEFAULT_BATCH_MAX_RECORDS;

    /** Maximum uncompressed bytes per batch. */
    private int batchMaxBytes = GologConfig.DEFAULT_BATCH_MAX_BYTES;

    /** Maximum time a partial batch waits before it is sent. */
    private Duration flushInterval = Duration.ofMillis(GologConfig.DEFAULT_FLUSH_INTERVAL_MILLIS);

    /** Bounded queue capacity in records. */
    private int queueSize = GologConfig.DEFAULT_QUEUE_SIZE;

    /** Request body encoding: {@code gzip} or {@code none}. */
    private String compress = "gzip";

    /** Per-attempt HTTP timeout. */
    private Duration timeout = Duration.ofMillis(GologConfig.DEFAULT_TIMEOUT_MILLIS);

    /** Retries per batch before it is dropped. */
    private int maxRetries = GologConfig.DEFAULT_MAX_RETRIES;

    /** Age after which an undeliverable batch is dropped. */
    private Duration maxRetryAge = Duration.ofMillis(GologConfig.DEFAULT_MAX_RETRY_AGE_MILLIS);

    /** Head sampling ratio for root spans, in {@code [0,1]}. */
    private double traceSampleRatio = GologConfig.DEFAULT_TRACE_SAMPLE_RATIO;

    /** Whether unsampled ERROR spans are reported anyway. */
    private boolean alwaysReportErrorSpans = GologConfig.DEFAULT_ALWAYS_REPORT_ERROR_SPANS;

    /** Masked field names; an empty list disables masking. */
    private List<String> maskKeys = new ArrayList<String>(GologConfig.DEFAULT_MASK_KEYS);

    /** Caller capture policy: {@code auto}, {@code always} or {@code never}. */
    private String captureCaller = "auto";

    /** Whether the SDK registers its own JVM shutdown hook (Boot shuts it down anyway). */
    private boolean shutdownHook = GologConfig.DEFAULT_SHUTDOWN_HOOK;

    /** Time budget of the graceful shutdown (flush) performed by the starter. */
    private Duration shutdownTimeout = Duration.ofMillis(GologConfig.DEFAULT_SHUTDOWN_TIMEOUT_MILLIS);

    /** Servlet filter options. */
    private final Web web = new Web();

    /** Outbound client integrations. */
    private final Client client = new Client();

    /** Programmatic appender attachment. */
    private final Appender appender = new Appender();

    // --- binding ------------------------------------------------------------

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getEndpoint() {
        return endpoint;
    }

    public void setEndpoint(String endpoint) {
        this.endpoint = endpoint;
    }

    public String getApiKey() {
        return apiKey;
    }

    public void setApiKey(String apiKey) {
        this.apiKey = apiKey;
    }

    public String getService() {
        return service;
    }

    public void setService(String service) {
        this.service = service;
    }

    public String getInstance() {
        return instance;
    }

    public void setInstance(String instance) {
        this.instance = instance;
    }

    public String getEnv() {
        return env;
    }

    public void setEnv(String env) {
        this.env = env;
    }

    public String getVersion() {
        return version;
    }

    public void setVersion(String version) {
        this.version = version;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public String getMinLevel() {
        return minLevel;
    }

    public void setMinLevel(String minLevel) {
        this.minLevel = minLevel;
    }

    public int getBatchMaxRecords() {
        return batchMaxRecords;
    }

    public void setBatchMaxRecords(int batchMaxRecords) {
        this.batchMaxRecords = batchMaxRecords;
    }

    public int getBatchMaxBytes() {
        return batchMaxBytes;
    }

    public void setBatchMaxBytes(int batchMaxBytes) {
        this.batchMaxBytes = batchMaxBytes;
    }

    public Duration getFlushInterval() {
        return flushInterval;
    }

    public void setFlushInterval(Duration flushInterval) {
        this.flushInterval = flushInterval;
    }

    public int getQueueSize() {
        return queueSize;
    }

    public void setQueueSize(int queueSize) {
        this.queueSize = queueSize;
    }

    public String getCompress() {
        return compress;
    }

    public void setCompress(String compress) {
        this.compress = compress;
    }

    public Duration getTimeout() {
        return timeout;
    }

    public void setTimeout(Duration timeout) {
        this.timeout = timeout;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }

    public Duration getMaxRetryAge() {
        return maxRetryAge;
    }

    public void setMaxRetryAge(Duration maxRetryAge) {
        this.maxRetryAge = maxRetryAge;
    }

    public double getTraceSampleRatio() {
        return traceSampleRatio;
    }

    public void setTraceSampleRatio(double traceSampleRatio) {
        this.traceSampleRatio = traceSampleRatio;
    }

    public boolean isAlwaysReportErrorSpans() {
        return alwaysReportErrorSpans;
    }

    public void setAlwaysReportErrorSpans(boolean alwaysReportErrorSpans) {
        this.alwaysReportErrorSpans = alwaysReportErrorSpans;
    }

    public List<String> getMaskKeys() {
        return maskKeys;
    }

    public void setMaskKeys(List<String> maskKeys) {
        this.maskKeys = maskKeys;
    }

    public String getCaptureCaller() {
        return captureCaller;
    }

    public void setCaptureCaller(String captureCaller) {
        this.captureCaller = captureCaller;
    }

    public boolean isShutdownHook() {
        return shutdownHook;
    }

    public void setShutdownHook(boolean shutdownHook) {
        this.shutdownHook = shutdownHook;
    }

    public Duration getShutdownTimeout() {
        return shutdownTimeout;
    }

    public void setShutdownTimeout(Duration shutdownTimeout) {
        this.shutdownTimeout = shutdownTimeout;
    }

    public Web getWeb() {
        return web;
    }

    public Client getClient() {
        return client;
    }

    public Appender getAppender() {
        return appender;
    }

    // --- conversion ---------------------------------------------------------

    /**
     * Builds the core configuration, applying the documented Spring defaults
     * ({@code spring.application.name}, active profile, build version).
     *
     * @param environment    the application environment, or {@code null}
     * @param buildProperties optional {@code BuildProperties} (null when the
     *                        application was not built by Spring Boot's plugin)
     * @throws IllegalArgumentException when the configuration is invalid
     */
    public GologConfig toConfig(Environment environment, BuildProperties buildProperties) {
        GologConfig.Builder b = GologConfig.builder();
        if (endpoint != null) {
            b.endpoint(endpoint);
        }
        if (apiKey != null) {
            b.apiKey(apiKey);
        }
        String effectiveService = service(environment);
        if (effectiveService != null) {
            b.service(effectiveService);
        }
        if (instance != null) {
            b.instance(instance);
        }
        String effectiveEnv = env(environment);
        if (effectiveEnv != null) {
            b.env(effectiveEnv);
        }
        String effectiveVersion = version(buildProperties);
        if (effectiveVersion != null) {
            b.version(effectiveVersion);
        }
        if (host != null) {
            b.host(host);
        }
        if (minLevel != null) {
            b.minLevel(minLevel);
        }
        b.batchMaxRecords(batchMaxRecords);
        b.batchMaxBytes(batchMaxBytes);
        if (flushInterval != null) {
            b.flushIntervalMillis(flushInterval.toMillis());
        }
        b.queueSize(queueSize);
        if (compress != null) {
            b.compress(compress);
        }
        if (timeout != null) {
            b.timeoutMillis(timeout.toMillis());
        }
        b.maxRetries(maxRetries);
        if (maxRetryAge != null) {
            b.maxRetryAgeMillis(maxRetryAge.toMillis());
        }
        b.traceSampleRatio(traceSampleRatio);
        b.alwaysReportErrorSpans(alwaysReportErrorSpans);
        if (maskKeys != null) {
            b.maskKeys(maskKeys);
        }
        if (captureCaller != null) {
            b.captureCaller(captureCaller);
        }
        b.shutdownHook(shutdownHook);
        b.enabled(enabled);
        if (shutdownTimeout != null) {
            b.shutdownTimeoutMillis(shutdownTimeout.toMillis());
        }
        return b.build();
    }

    /** Service name: explicit, then {@code spring.application.name}. */
    private String service(Environment environment) {
        if (hasText(service)) {
            return service.trim();
        }
        if (environment != null) {
            String name = environment.getProperty("spring.application.name");
            if (hasText(name)) {
                return name.trim();
            }
        }
        return null;
    }

    /** Environment: explicit, then the first active profile. */
    private String env(Environment environment) {
        if (hasText(env)) {
            return env.trim();
        }
        if (environment != null) {
            String[] profiles = environment.getActiveProfiles();
            if (profiles.length > 0 && hasText(profiles[0])) {
                return profiles[0].trim();
            }
        }
        return null;
    }

    /** Version: explicit, then {@link BuildProperties}, then {@code info.app.version}. */
    private String version(BuildProperties buildProperties) {
        if (hasText(version)) {
            return version.trim();
        }
        try {
            if (buildProperties != null && hasText(buildProperties.getVersion())) {
                return buildProperties.getVersion();
            }
        } catch (Throwable ignored) {
            // BuildProperties is optional; fall through.
        }
        return null;
    }

    private static boolean hasText(String value) {
        return value != null && !value.trim().isEmpty();
    }

    /** Servlet filter options ({@code golog.web.*}). */
    public static class Web {

        /** Whether the servlet filter is registered (servlet web apps only). */
        private boolean enabled = true;

        /** Paths never traced; defaults to the filter's built-in exclude list. */
        private List<String> excludePaths;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /**
         * Excluded paths, or the {@link GologFilter#DEFAULT_EXCLUDE_PATHS default
         * list} when the property is absent. An explicit empty list traces every
         * request.
         */
        public List<String> getExcludePaths() {
            if (excludePaths == null) {
                return new ArrayList<String>(Arrays.asList(GologFilter.DEFAULT_EXCLUDE_PATHS));
            }
            return excludePaths;
        }

        public void setExcludePaths(List<String> excludePaths) {
            this.excludePaths = excludePaths;
        }
    }

    /** Outbound client integrations ({@code golog.client.*}). */
    public static class Client {

        /** Master switch of every outbound integration. */
        private boolean enabled = true;

        private final Protocol restTemplate = new Protocol();
        private final Protocol webClient = new Protocol();
        private final Protocol feign = new Protocol();
        private final Protocol okHttp = new Protocol();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Protocol getRestTemplate() {
            return restTemplate;
        }

        public Protocol getWebClient() {
            return webClient;
        }

        public Protocol getFeign() {
            return feign;
        }

        public Protocol getOkHttp() {
            return okHttp;
        }
    }

    /** Enable switch of one outbound integration. */
    public static class Protocol {

        private boolean enabled = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }
    }

    /** Appender injection options ({@code golog.appender.*}). */
    public static class Appender {

        /** Whether the starter attaches the appender to the root logger. */
        private boolean enabled = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }
    }
}
