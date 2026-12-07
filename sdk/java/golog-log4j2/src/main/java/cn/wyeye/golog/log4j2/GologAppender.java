package cn.wyeye.golog.log4j2;

import cn.wyeye.golog.CallerMode;
import cn.wyeye.golog.ContextListener;
import cn.wyeye.golog.ErrorInfo;
import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.Limits;
import cn.wyeye.golog.LogEvent;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.TraceContextHolder;
import org.apache.logging.log4j.ThreadContext;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.Filter;
import org.apache.logging.log4j.core.Layout;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Node;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.config.plugins.Plugin;
import org.apache.logging.log4j.core.config.plugins.PluginBuilderAttribute;
import org.apache.logging.log4j.core.config.plugins.PluginBuilderFactory;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Log4j2 appender plugin that reports log events to the goLogs Collector
 * (docs/sdk-design.md §3).
 *
 * <pre>{@code
 * <Configuration>
 *   <Appenders>
 *     <Golog name="GOLOG" endpoint="${sys:GOLOG_ENDPOINT}" apiKey="..."
 *            service="order-svc" minLevel="INFO"/>
 *   </Appenders>
 *   <Loggers>
 *     <Root level="INFO"><AppenderRef ref="GOLOG"/></Root>
 *   </Loggers>
 * </Configuration>
 * }</pre>
 *
 * <p>ThreadContext entries become {@code fields}; the keys {@code trace_id}
 * and {@code span_id} become the record's ids (falling back to the current
 * {@link TraceContextHolder} context). The appender mirrors the current trace
 * ids back into {@link ThreadContext} through a {@link ContextListener} and
 * never throws into the logging framework.</p>
 *
 * <p>The target client is resolved on <em>every</em> record through
 * {@link Golog#liveOr(Golog)}: when the application (or a Spring Boot starter)
 * initialises its own client after the logging configuration created this
 * appender, records are still delivered instead of going to a stale, already
 * closed client.</p>
 */
@Plugin(name = "Golog", category = Node.CATEGORY, elementType = Appender.ELEMENT_TYPE,
        printObject = true)
public final class GologAppender extends AbstractAppender {

    /** ThreadContext key carrying the trace id. */
    public static final String THREAD_CONTEXT_TRACE_ID = "trace_id";
    /** ThreadContext key carrying the span id. */
    public static final String THREAD_CONTEXT_SPAN_ID = "span_id";

    private static final long ERROR_LINE_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);

    private final Options options;
    private final AtomicLong lastErrorNanos = new AtomicLong();

    private volatile Golog client;
    private volatile boolean ownClient;
    private volatile CallerMode callerMode = CallerMode.AUTO;

    private final ContextListener threadContextListener = new ContextListener() {
        @Override
        public void onContextChange(TraceContext previous, TraceContext current) {
            try {
                if (current == null) {
                    ThreadContext.remove(THREAD_CONTEXT_TRACE_ID);
                    ThreadContext.remove(THREAD_CONTEXT_SPAN_ID);
                } else {
                    ThreadContext.put(THREAD_CONTEXT_TRACE_ID, current.traceId());
                    ThreadContext.put(THREAD_CONTEXT_SPAN_ID, current.spanId());
                }
            } catch (Throwable ignored) {
                // Mirroring into the framework context must never break logging.
            }
        }
    };

    private GologAppender(String name, Filter filter, Layout<? extends Serializable> layout,
                          boolean ignoreExceptions, Options options) {
        super(name, filter, layout, ignoreExceptions, Property.EMPTY_ARRAY);
        this.options = options;
    }

    /** Log4j2 plugin builder factory. */
    @PluginBuilderFactory
    public static Builder newBuilder() {
        return new Builder();
    }

    @Override
    public void start() {
        if (client != null) {
            // Re-configuration may call start() again: keep the existing client.
            super.start();
            return;
        }
        try {
            // Reuse an already initialised client (e.g. a Spring Boot starter)
            // without building config from env: a malformed unrelated GOLOG_*
            // variable must not stop the appender from attaching.
            if (Golog.isInitialized()) {
                client = Golog.get();
                ownClient = false;
                GologConfig existing = client.config();
                callerMode = existing == null || existing.captureCaller() == null
                        ? CallerMode.AUTO : existing.captureCaller();
            } else {
                GologConfig config = options.toConfig();
                client = Golog.init(config);
                ownClient = true;
                callerMode = config.captureCaller();
            }
            TraceContextHolder.addListener(threadContextListener);
            threadContextListener.onContextChange(null, TraceContextHolder.current());
            super.start();
        } catch (Throwable t) {
            error("golog: cannot start GologAppender: " + t.getMessage(), t);
        }
    }

    @Override
    public void stop() {
        TraceContextHolder.removeListener(threadContextListener);
        try {
            ThreadContext.remove(THREAD_CONTEXT_TRACE_ID);
            ThreadContext.remove(THREAD_CONTEXT_SPAN_ID);
        } catch (Throwable ignored) {
            // ignore
        }
        if (client != null && ownClient && client.isRegistered()) {
            try {
                Golog.shutdown(options.closeTimeoutMillis);
            } catch (Throwable ignored) {
                // ignore
            }
        }
        client = null;
        ownClient = false;
        super.stop();
    }

    /** The client used by this appender, or {@code null} before start. */
    public Golog client() {
        return client;
    }

    @Override
    public void append(org.apache.logging.log4j.core.LogEvent event) {
        try {
            if (event == null) {
                return;
            }
            Golog target = Golog.liveOr(client);
            if (target == null || !target.enabled()) {
                return;
            }
            Level level = Level.fromLog4j(event.getLevel() == null ? null : event.getLevel().name());
            LogEvent.Builder b = LogEvent.builder()
                    .tsUs(event.getTimeMillis() * 1000L)
                    .level(level)
                    .message(event.getMessage() == null ? ""
                            : event.getMessage().getFormattedMessage())
                    .logger(event.getLoggerName())
                    .thread(event.getThreadName());

            String traceId = null;
            String spanId = null;
            Map<String, Object> fields = new LinkedHashMap<String, Object>();
            Map<String, String> contextData = null;
            try {
                contextData = event.getContextData() == null ? null : event.getContextData().toMap();
            } catch (Throwable ignored) {
                contextData = null;
            }
            if (contextData != null) {
                for (Map.Entry<String, String> e : contextData.entrySet()) {
                    String key = e.getKey();
                    if (THREAD_CONTEXT_TRACE_ID.equals(key)) {
                        traceId = e.getValue();
                    } else if (THREAD_CONTEXT_SPAN_ID.equals(key)) {
                        spanId = e.getValue();
                    } else {
                        fields.put(key, e.getValue());
                    }
                }
            }
            TraceContext current = TraceContextHolder.current();
            if (traceId == null && current != null) {
                traceId = current.traceId();
                if (spanId == null) {
                    spanId = current.spanId();
                }
            }
            if (traceId != null) {
                b.traceId(traceId);
            }
            if (spanId != null) {
                b.spanId(spanId);
            }
            if (!fields.isEmpty()) {
                b.fields(fields);
            }
            if (callerMode.captures(level)) {
                b.caller(caller(event.getSource()));
            }
            Throwable thrown = event.getThrown();
            if (thrown != null) {
                b.error(ErrorInfo.fromThrowable(thrown));
            }
            target.log(b.build());
        } catch (Throwable t) {
            reportError("golog: failed to map log4j2 event", t);
        }
    }

    private static String caller(StackTraceElement frame) {
        if (frame == null) {
            return null;
        }
        String location;
        if (frame.getFileName() != null && !frame.getFileName().isEmpty()) {
            location = frame.getFileName() + ":" + frame.getLineNumber();
        } else {
            location = frame.getClassName() + "." + frame.getMethodName()
                    + ":" + frame.getLineNumber();
        }
        return Limits.truncateUtf8(location, Limits.MAX_CALLER_BYTES);
    }

    private void reportError(String message, Throwable t) {
        long now = System.nanoTime();
        long previous = lastErrorNanos.get();
        if (previous != 0L && now - previous < ERROR_LINE_INTERVAL_NANOS) {
            return;
        }
        if (lastErrorNanos.compareAndSet(previous, now)) {
            error(message, t);
        }
    }

    /**
     * Immutable copy of the plugin attributes; separates the configuration
     * surface from the runtime appender.
     */
    private static final class Options {

        final String endpoint;
        final String apiKey;
        final String service;
        final String instance;
        final String env;
        final String version;
        final String minLevel;
        final int queueSize;
        final int batchMaxRecords;
        final int batchMaxBytes;
        final long flushIntervalMillis;
        final long timeoutMillis;
        final int maxRetries;
        final long maxRetryAgeMillis;
        final String captureCaller;
        final String maskKeys;
        final double traceSampleRatio;
        final String compress;
        final Boolean alwaysReportErrorSpans;
        final Boolean enabled;
        final long closeTimeoutMillis;

        Options(Builder b) {
            this.endpoint = b.endpoint;
            this.apiKey = b.apiKey;
            this.service = b.service;
            this.instance = b.instance;
            this.env = b.env;
            this.version = b.version;
            this.minLevel = b.minLevel;
            this.queueSize = b.queueSize;
            this.batchMaxRecords = b.batchMaxRecords;
            this.batchMaxBytes = b.batchMaxBytes;
            this.flushIntervalMillis = b.flushIntervalMillis;
            this.timeoutMillis = b.timeoutMillis;
            this.maxRetries = b.maxRetries;
            this.maxRetryAgeMillis = b.maxRetryAgeMillis;
            this.captureCaller = b.captureCaller;
            this.maskKeys = b.maskKeys;
            this.traceSampleRatio = b.traceSampleRatio;
            this.compress = b.compress;
            this.alwaysReportErrorSpans = b.alwaysReportErrorSpans;
            this.enabled = b.enabled;
            this.closeTimeoutMillis = b.closeTimeoutMillis > 0 ? b.closeTimeoutMillis : 5000L;
        }

        GologConfig toConfig() {
            GologConfig.Builder b = GologConfig.fromEnv();
            if (endpoint != null) {
                b.endpoint(endpoint);
            }
            if (apiKey != null) {
                b.apiKey(apiKey);
            }
            if (service != null) {
                b.service(service);
            }
            if (instance != null) {
                b.instance(instance);
            }
            if (env != null) {
                b.env(env);
            }
            if (version != null) {
                b.version(version);
            }
            if (minLevel != null) {
                b.minLevel(minLevel);
            }
            if (queueSize > 0) {
                b.queueSize(queueSize);
            }
            if (batchMaxRecords > 0) {
                b.batchMaxRecords(batchMaxRecords);
            }
            if (batchMaxBytes > 0) {
                b.batchMaxBytes(batchMaxBytes);
            }
            if (flushIntervalMillis > 0) {
                b.flushIntervalMillis(flushIntervalMillis);
            }
            if (timeoutMillis > 0) {
                b.timeoutMillis(timeoutMillis);
            }
            if (maxRetries >= 0) {
                b.maxRetries(maxRetries);
            }
            if (maxRetryAgeMillis > 0) {
                b.maxRetryAgeMillis(maxRetryAgeMillis);
            }
            if (captureCaller != null) {
                b.captureCaller(captureCaller);
            }
            if (maskKeys != null) {
                b.maskKeys(maskKeys);
            }
            if (traceSampleRatio >= 0.0d) {
                b.traceSampleRatio(traceSampleRatio);
            }
            if (compress != null) {
                b.compress(compress);
            }
            if (alwaysReportErrorSpans != null) {
                b.alwaysReportErrorSpans(alwaysReportErrorSpans.booleanValue());
            }
            if (enabled != null) {
                b.enabled(enabled.booleanValue());
            }
            return b.build();
        }
    }

    /** Builder for the {@code Golog} plugin. */
    public static final class Builder extends AbstractAppender.Builder<Builder>
            implements org.apache.logging.log4j.core.util.Builder<GologAppender> {

        @PluginBuilderAttribute("endpoint")
        private String endpoint;
        @PluginBuilderAttribute("apiKey")
        private String apiKey;
        @PluginBuilderAttribute("service")
        private String service;
        @PluginBuilderAttribute("instance")
        private String instance;
        @PluginBuilderAttribute("env")
        private String env;
        @PluginBuilderAttribute("version")
        private String version;
        @PluginBuilderAttribute("minLevel")
        private String minLevel;
        @PluginBuilderAttribute("queueSize")
        private int queueSize;
        @PluginBuilderAttribute("batchMaxRecords")
        private int batchMaxRecords;
        @PluginBuilderAttribute("batchMaxBytes")
        private int batchMaxBytes;
        @PluginBuilderAttribute("flushIntervalMillis")
        private long flushIntervalMillis;
        @PluginBuilderAttribute("timeoutMillis")
        private long timeoutMillis;
        @PluginBuilderAttribute("maxRetries")
        private int maxRetries = -1;
        @PluginBuilderAttribute("maxRetryAgeMillis")
        private long maxRetryAgeMillis;
        @PluginBuilderAttribute("captureCaller")
        private String captureCaller;
        @PluginBuilderAttribute("maskKeys")
        private String maskKeys;
        @PluginBuilderAttribute("traceSampleRatio")
        private double traceSampleRatio = -1.0d;
        @PluginBuilderAttribute("compress")
        private String compress;
        @PluginBuilderAttribute("alwaysReportErrorSpans")
        private Boolean alwaysReportErrorSpans;
        @PluginBuilderAttribute("enabled")
        private Boolean enabled;
        @PluginBuilderAttribute("closeTimeoutMillis")
        private long closeTimeoutMillis = 5000L;

        /** Collector base URL; falls back to {@code GOLOG_ENDPOINT}. */
        public Builder setEndpoint(String endpoint) {
            this.endpoint = endpoint;
            return this;
        }

        /** Ingest key; falls back to {@code GOLOG_API_KEY}. */
        public Builder setApiKey(String apiKey) {
            this.apiKey = apiKey;
            return this;
        }

        /** Service name; falls back to {@code GOLOG_SERVICE}. */
        public Builder setService(String service) {
            this.service = service;
            return this;
        }

        /** Instance name; defaults to the host name. */
        public Builder setInstance(String instance) {
            this.instance = instance;
            return this;
        }

        /** Environment label. */
        public Builder setEnv(String env) {
            this.env = env;
            return this;
        }

        /** Application version. */
        public Builder setVersion(String version) {
            this.version = version;
            return this;
        }

        /** Minimum reported level. */
        public Builder setMinLevel(String minLevel) {
            this.minLevel = minLevel;
            return this;
        }

        /** Queue capacity in records. */
        public Builder setQueueSize(int queueSize) {
            this.queueSize = queueSize;
            return this;
        }

        /** Maximum records per batch. */
        public Builder setBatchMaxRecords(int batchMaxRecords) {
            this.batchMaxRecords = batchMaxRecords;
            return this;
        }

        /** Maximum uncompressed bytes per batch. */
        public Builder setBatchMaxBytes(int batchMaxBytes) {
            this.batchMaxBytes = batchMaxBytes;
            return this;
        }

        /** Maximum time a partial batch waits (milliseconds). */
        public Builder setFlushIntervalMillis(long flushIntervalMillis) {
            this.flushIntervalMillis = flushIntervalMillis;
            return this;
        }

        /** HTTP timeout in milliseconds. */
        public Builder setTimeoutMillis(long timeoutMillis) {
            this.timeoutMillis = timeoutMillis;
            return this;
        }

        /** Retries per batch. */
        public Builder setMaxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
            return this;
        }

        /** Maximum age of a retried batch in milliseconds. */
        public Builder setMaxRetryAgeMillis(long maxRetryAgeMillis) {
            this.maxRetryAgeMillis = maxRetryAgeMillis;
            return this;
        }

        /** Caller capture mode: {@code auto}, {@code always} or {@code never}. */
        public Builder setCaptureCaller(String captureCaller) {
            this.captureCaller = captureCaller;
            return this;
        }

        /** Comma separated mask keys. */
        public Builder setMaskKeys(String maskKeys) {
            this.maskKeys = maskKeys;
            return this;
        }

        /** Head sampling ratio for root spans. */
        public Builder setTraceSampleRatio(double traceSampleRatio) {
            this.traceSampleRatio = traceSampleRatio;
            return this;
        }

        /** Body encoding: {@code gzip} or {@code none}. */
        public Builder setCompress(String compress) {
            this.compress = compress;
            return this;
        }

        /** Whether unsampled ERROR spans are reported anyway. */
        public Builder setAlwaysReportErrorSpans(boolean alwaysReportErrorSpans) {
            this.alwaysReportErrorSpans = Boolean.valueOf(alwaysReportErrorSpans);
            return this;
        }

        /** Master switch. */
        public Builder setEnabled(boolean enabled) {
            this.enabled = Boolean.valueOf(enabled);
            return this;
        }

        /** Time budget used when the appender shuts its own client down. */
        public Builder setCloseTimeoutMillis(long closeTimeoutMillis) {
            this.closeTimeoutMillis = closeTimeoutMillis;
            return this;
        }

        @Override
        public GologAppender build() {
            return new GologAppender(getName(), getFilter(), getLayout(), isIgnoreExceptions(),
                    new Options(this));
        }
    }
}
