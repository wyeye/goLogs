package cn.wyeye.golog.logback;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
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
import org.slf4j.MDC;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Logback appender that reports log events to the goLogs Collector
 * (docs/sdk-design.md §3).
 *
 * <p>Configure it in {@code logback.xml}:</p>
 *
 * <pre>{@code
 * <appender name="GOLOG" class="cn.wyeye.golog.logback.GologAppender">
 *   <endpoint>${GOLOG_ENDPOINT}</endpoint>
 *   <apiKey>${GOLOG_API_KEY}</apiKey>
 *   <service>order-svc</service>
 *   <minLevel>INFO</minLevel>
 * </appender>
 * <root level="INFO"><appender-ref ref="GOLOG"/></root>
 * }</pre>
 *
 * <p>MDC entries become {@code fields}; the MDC keys {@code trace_id} and
 * {@code span_id} become the record's ids (with a fallback to the current
 * {@link TraceContextHolder} context). The appender registers a
 * {@link ContextListener} that mirrors the current trace ids back into
 * {@link MDC} so that {@code %X{trace_id}} works in the user's own pattern.
 * It never throws into the logging framework.</p>
 *
 * <p>The target client is resolved on <em>every</em> record through
 * {@link Golog#liveOr(Golog)}: when the application (or a Spring Boot starter)
 * initialises its own client after logback started this appender, records are
 * still delivered instead of going to a stale, already closed client.</p>
 */
public class GologAppender extends UnsynchronizedAppenderBase<ILoggingEvent> {

    /** MDC key carrying the trace id. */
    public static final String MDC_TRACE_ID = "trace_id";
    /** MDC key carrying the span id. */
    public static final String MDC_SPAN_ID = "span_id";

    private static final long ERROR_LINE_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);

    // --- logback configuration properties -----------------------------------

    private String endpoint;
    private String apiKey;
    private String service;
    private String instance;
    private String env;
    private String version;
    private String minLevel;
    private int queueSize;
    private int batchMaxRecords;
    private int batchMaxBytes;
    private long flushIntervalMillis;
    private String flushInterval;
    private long timeoutMillis;
    private String timeout;
    private int maxRetries = -1;
    private long maxRetryAgeMillis;
    private String maxRetryAge;
    private String captureCaller;
    private String maskKeys;
    private double traceSampleRatio = -1.0d;
    private String compress;
    private Boolean alwaysReportErrorSpans;
    private Boolean enabled;
    private long closeTimeoutMillis = 5000L;

    // --- runtime state ------------------------------------------------------

    private final AtomicLong lastErrorNanos = new AtomicLong();

    private volatile Golog client;
    private volatile boolean ownClient;
    private volatile CallerMode callerMode = CallerMode.AUTO;

    private final ContextListener mdcListener = new ContextListener() {
        @Override
        public void onContextChange(TraceContext previous, TraceContext current) {
            try {
                if (current == null) {
                    MDC.remove(MDC_TRACE_ID);
                    MDC.remove(MDC_SPAN_ID);
                } else {
                    MDC.put(MDC_TRACE_ID, current.traceId());
                    MDC.put(MDC_SPAN_ID, current.spanId());
                }
            } catch (Throwable ignored) {
                // Mirroring into MDC must never break logging.
            }
        }
    };

    // --- setters used by Joran (logback.xml) --------------------------------

    /** Collector base URL; falls back to {@code GOLOG_ENDPOINT}. */
    public void setEndpoint(String endpoint) {
        this.endpoint = endpoint;
    }

    /** Ingest key; falls back to {@code GOLOG_API_KEY}. */
    public void setApiKey(String apiKey) {
        this.apiKey = apiKey;
    }

    /** Service name; falls back to {@code GOLOG_SERVICE}. */
    public void setService(String service) {
        this.service = service;
    }

    /** Instance name; defaults to the host name. */
    public void setInstance(String instance) {
        this.instance = instance;
    }

    /** Environment label. */
    public void setEnv(String env) {
        this.env = env;
    }

    /** Application version. */
    public void setVersion(String version) {
        this.version = version;
    }

    /** Minimum reported level ({@code DEBUG} … {@code FATAL}). */
    public void setMinLevel(String minLevel) {
        this.minLevel = minLevel;
    }

    /** Queue capacity in records. */
    public void setQueueSize(int queueSize) {
        this.queueSize = queueSize;
    }

    /** Maximum records per batch. */
    public void setBatchMaxRecords(int batchMaxRecords) {
        this.batchMaxRecords = batchMaxRecords;
    }

    /** Maximum uncompressed bytes per batch. */
    public void setBatchMaxBytes(int batchMaxBytes) {
        this.batchMaxBytes = batchMaxBytes;
    }

    /** Maximum time a partial batch waits (milliseconds). */
    public void setFlushIntervalMillis(long flushIntervalMillis) {
        this.flushIntervalMillis = flushIntervalMillis;
    }

    /** Maximum time a partial batch waits, with unit ({@code 1s}, {@code 500ms}). */
    public void setFlushInterval(String flushInterval) {
        this.flushInterval = flushInterval;
    }

    /** HTTP timeout in milliseconds. */
    public void setTimeoutMillis(long timeoutMillis) {
        this.timeoutMillis = timeoutMillis;
    }

    /** HTTP timeout with unit ({@code 5s}). */
    public void setTimeout(String timeout) {
        this.timeout = timeout;
    }

    /** Retries per batch before it is dropped. */
    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }

    /** Maximum age of a retried batch in milliseconds. */
    public void setMaxRetryAgeMillis(long maxRetryAgeMillis) {
        this.maxRetryAgeMillis = maxRetryAgeMillis;
    }

    /** Maximum age of a retried batch with unit ({@code 2m}). */
    public void setMaxRetryAge(String maxRetryAge) {
        this.maxRetryAge = maxRetryAge;
    }

    /** Caller capture mode: {@code auto}, {@code always} or {@code never}. */
    public void setCaptureCaller(String captureCaller) {
        this.captureCaller = captureCaller;
    }

    /** Comma separated mask keys; an empty value disables masking. */
    public void setMaskKeys(String maskKeys) {
        this.maskKeys = maskKeys;
    }

    /** Head sampling ratio for root spans, in {@code [0,1]}. */
    public void setTraceSampleRatio(double traceSampleRatio) {
        this.traceSampleRatio = traceSampleRatio;
    }

    /** Body encoding: {@code gzip} (default) or {@code none}. */
    public void setCompress(String compress) {
        this.compress = compress;
    }

    /** Whether unsampled ERROR spans are reported anyway. */
    public void setAlwaysReportErrorSpans(boolean alwaysReportErrorSpans) {
        this.alwaysReportErrorSpans = Boolean.valueOf(alwaysReportErrorSpans);
    }

    /** Master switch. */
    public void setEnabled(boolean enabled) {
        this.enabled = Boolean.valueOf(enabled);
    }

    /** Time budget used when the appender shuts its own client down. */
    public void setCloseTimeoutMillis(long closeTimeoutMillis) {
        this.closeTimeoutMillis = closeTimeoutMillis;
    }

    // --- lifecycle ----------------------------------------------------------

    @Override
    public void start() {
        if (client != null) {
            // Re-configuration may call start() again: keep the existing client.
            super.start();
            return;
        }
        try {
            // Reuse an already initialised client (e.g. a Spring Boot starter or
            // another appender) instead of replacing it. Build the appender's
            // own config lazily: an unrelated malformed GOLOG_* variable must
            // not stop the appender from attaching to a valid client.
            if (Golog.isInitialized()) {
                client = Golog.get();
                ownClient = false;
                GologConfig existing = client.config();
                callerMode = existing == null || existing.captureCaller() == null
                        ? CallerMode.AUTO : existing.captureCaller();
            } else {
                GologConfig config = buildConfig();
                client = Golog.init(config);
                ownClient = true;
                callerMode = config.captureCaller();
            }
            TraceContextHolder.addListener(mdcListener);
            mdcListener.onContextChange(null, TraceContextHolder.current());
            super.start();
        } catch (Throwable t) {
            addError("golog: cannot start GologAppender: " + t.getMessage(), t);
        }
    }

    @Override
    public void stop() {
        TraceContextHolder.removeListener(mdcListener);
        try {
            MDC.remove(MDC_TRACE_ID);
            MDC.remove(MDC_SPAN_ID);
        } catch (Throwable ignored) {
            // ignore
        }
        if (client != null && ownClient && client.isRegistered()) {
            try {
                Golog.shutdown(closeTimeoutMillis);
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

    private GologConfig buildConfig() {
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
        if (flushInterval != null) {
            b.set("golog.flush-interval", flushInterval);
        }
        if (timeoutMillis > 0) {
            b.timeoutMillis(timeoutMillis);
        }
        if (timeout != null) {
            b.set("golog.timeout", timeout);
        }
        if (maxRetries >= 0) {
            b.maxRetries(maxRetries);
        }
        if (maxRetryAgeMillis > 0) {
            b.maxRetryAgeMillis(maxRetryAgeMillis);
        }
        if (maxRetryAge != null) {
            b.set("golog.max-retry-age", maxRetryAge);
        }
        if (captureCaller != null) {
            b.captureCaller(captureCaller);
        }
        if (maskKeys != null) {
            b.maskKeys(maskKeys);
        }
        if (traceSampleRatio < 0.0d) {
            // keep the default
        } else {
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

    // --- event mapping ------------------------------------------------------

    @Override
    protected void append(ILoggingEvent event) {
        try {
            if (event == null) {
                return;
            }
            Golog target = Golog.liveOr(client);
            if (target == null || !target.enabled()) {
                return;
            }
            Level level = Level.fromLogback(event.getLevel() == null
                    ? null : event.getLevel().toString());
            LogEvent.Builder b = LogEvent.builder()
                    .tsUs(event.getTimeStamp() * 1000L)
                    .level(level)
                    .message(event.getFormattedMessage())
                    .logger(event.getLoggerName())
                    .thread(event.getThreadName());

            String traceId = null;
            String spanId = null;
            Map<String, Object> fields = new LinkedHashMap<String, Object>();
            Map<String, String> mdc = event.getMDCPropertyMap();
            if (mdc != null) {
                for (Map.Entry<String, String> e : mdc.entrySet()) {
                    String key = e.getKey();
                    if (MDC_TRACE_ID.equals(key)) {
                        traceId = e.getValue();
                    } else if (MDC_SPAN_ID.equals(key)) {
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
                b.caller(caller(event));
            }
            IThrowableProxy throwable = event.getThrowableProxy();
            if (throwable != null) {
                b.error(error(throwable));
            }
            target.log(b.build());
        } catch (Throwable t) {
            reportError("golog: failed to map logback event", t);
        }
    }

    private static String caller(ILoggingEvent event) {
        try {
            StackTraceElement[] data = event.getCallerData();
            if (data == null || data.length == 0) {
                return null;
            }
            StackTraceElement frame = data[0];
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
        } catch (Throwable t) {
            return null;
        }
    }

    private static ErrorInfo error(IThrowableProxy throwable) {
        try {
            String stack = ThrowableProxyUtil.asString(throwable);
            return new ErrorInfo(throwable.getClassName(), throwable.getMessage(), stack);
        } catch (Throwable t) {
            return new ErrorInfo(throwable.getClassName(), throwable.getMessage(), null);
        }
    }

    private void reportError(String message, Throwable t) {
        long now = System.nanoTime();
        long previous = lastErrorNanos.get();
        if (previous != 0L && now - previous < ERROR_LINE_INTERVAL_NANOS) {
            return;
        }
        if (lastErrorNanos.compareAndSet(previous, now)) {
            addError(message, t);
        }
    }
}
