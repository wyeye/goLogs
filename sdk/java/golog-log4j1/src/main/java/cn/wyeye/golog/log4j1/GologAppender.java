package cn.wyeye.golog.log4j1;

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
import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.MDC;
import org.apache.log4j.spi.ErrorCode;
import org.apache.log4j.spi.ErrorHandler;
import org.apache.log4j.spi.LocationInfo;
import org.apache.log4j.spi.LoggingEvent;
import org.apache.log4j.spi.ThrowableInformation;

import java.lang.reflect.Method;
import java.util.Hashtable;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Apache log4j 1.x appender that reports log events to the goLogs Collector
 * (docs/sdk-design.md §3).
 *
 * <p>This is the integration for applications that still ship the legacy
 * log4j 1.2 jar (1.2.11 - 1.2.17) and cannot switch to logback or log4j2. It
 * uses only APIs that exist in all of those releases, so no backend change is
 * required: drop {@code golog-all.jar} (or {@code golog-core} +
 * {@code golog-log4j1}) into {@code WEB-INF/lib} and add the appender to
 * {@code log4j.properties} or {@code log4j.xml}:</p>
 *
 * <pre>{@code
 * log4j.rootLogger=INFO, GOLOG
 * log4j.appender.GOLOG=cn.wyeye.golog.log4j1.GologAppender
 * log4j.appender.GOLOG.endpoint=${GOLOG_ENDPOINT}
 * log4j.appender.GOLOG.apiKey=${GOLOG_API_KEY}
 * log4j.appender.GOLOG.service=order-svc
 * log4j.appender.GOLOG.minLevel=INFO
 * }</pre>
 *
 * <p>A configured {@code Layout} is ignored: {@code msg} is the rendered
 * message. The appender requires no layout.</p>
 *
 * <p>MDC entries become {@code fields}; the keys {@code trace_id} and
 * {@code span_id} become the record's ids (with a fallback to the current
 * {@link TraceContextHolder} context). The appender mirrors the current trace
 * ids back into {@link MDC} so {@code %X{trace_id}} keeps working in the
 * application's own layouts, and it never throws into the logging
 * framework.</p>
 *
 * <p>The target client is resolved on <em>every</em> record through
 * {@link Golog#liveOr(Golog)}: when the application initialises its own client
 * after log4j configured this appender, records are still delivered instead of
 * going to a stale, already closed client.</p>
 *
 * <p>{@code log4j.properties}, {@code log4j.xml} and programmatic
 * configuration all work: {@link #activateOptions()} (called by log4j after
 * the setters ran) initialises the client, and {@link #append(LoggingEvent)}
 * starts it lazily when the appender was added through
 * {@code Logger.addAppender} without activation.</p>
 */
public final class GologAppender extends AppenderSkeleton {

    /** MDC key carrying the trace id. */
    public static final String MDC_TRACE_ID = "trace_id";
    /** MDC key carrying the span id. */
    public static final String MDC_SPAN_ID = "span_id";

    private static final long ERROR_LINE_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);

    /**
     * {@code LoggingEvent.getTimeStamp()} only exists in log4j 1.2.15+; 1.2.11
     * - 1.2.14 fall back to the wall clock at append time.
     */
    private static final Method GET_TIME_STAMP = lookupGetTimeStamp();

    // --- log4j 1.x configuration properties --------------------------------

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
    private volatile boolean startFailed;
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

    // --- setters used by PropertyConfigurator / DOMConfigurator -------------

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

    /**
     * Head sampling ratio for root spans, in {@code [0,1]}. Declared as a
     * {@code String} because log4j 1.x {@code PropertySetter} has no
     * {@code double} conversion, so {@code log4j.properties} can set it.
     */
    public void setTraceSampleRatio(String traceSampleRatio) {
        if (traceSampleRatio == null || traceSampleRatio.trim().isEmpty()) {
            this.traceSampleRatio = -1.0d;
            return;
        }
        this.traceSampleRatio = Double.parseDouble(traceSampleRatio.trim());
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

    /**
     * log4j calls this once after all setters ran (properties and XML
     * configuration). Programmatic users call it themselves; {@link #append}
     * also starts the appender lazily.
     */
    @Override
    public void activateOptions() {
        startFailed = false;
        ensureStarted();
    }

    private synchronized boolean ensureStarted() {
        if (client != null) {
            return true;
        }
        if (closed || startFailed) {
            return false;
        }
        try {
            // Reuse an already initialised client (e.g. a Spring Boot starter or
            // programmatic Golog.init) instead of replacing it. Build this
            // appender's own config lazily: an unrelated malformed GOLOG_*
            // variable must not stop the appender from attaching to a valid
            // client.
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
            return true;
        } catch (Throwable t) {
            startFailed = true;
            error("golog: cannot start GologAppender: " + t.getMessage(), t);
            return false;
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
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
    }

    /** The client used by this appender, or {@code null} before start. */
    public Golog client() {
        return client;
    }

    @Override
    public boolean requiresLayout() {
        return false;
    }

    // --- configuration ------------------------------------------------------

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

    // --- event mapping ------------------------------------------------------

    @Override
    protected void append(LoggingEvent event) {
        try {
            if (event == null) {
                return;
            }
            if (client == null && !ensureStarted()) {
                return;
            }
            Golog target = Golog.liveOr(client);
            if (target == null || !target.enabled()) {
                return;
            }
            Level level = Level.fromLog4j(event.getLevel() == null
                    ? null : event.getLevel().toString());
            LogEvent.Builder b = LogEvent.builder()
                    .tsUs(timestampUs(event))
                    .level(level)
                    .message(message(event))
                    .logger(event.getLoggerName())
                    .thread(event.getThreadName());

            String traceId = null;
            String spanId = null;
            Map<String, Object> fields = new LinkedHashMap<String, Object>();
            for (Map.Entry<?, ?> e : mdcEntries()) {
                String key = String.valueOf(e.getKey());
                Object value = e.getValue();
                if (MDC_TRACE_ID.equals(key)) {
                    traceId = value == null ? null : String.valueOf(value);
                } else if (MDC_SPAN_ID.equals(key)) {
                    spanId = value == null ? null : String.valueOf(value);
                } else {
                    fields.put(key, value);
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
            ErrorInfo errorInfo = errorInfo(event);
            if (errorInfo != null) {
                b.error(errorInfo);
            }
            target.log(b.build());
        } catch (Throwable t) {
            reportError("golog: failed to map log4j 1.x event", t);
        }
    }

    private static Method lookupGetTimeStamp() {
        try {
            return LoggingEvent.class.getMethod("getTimeStamp");
        } catch (Throwable t) {
            return null;
        }
    }

    private static long timestampUs(LoggingEvent event) {
        if (GET_TIME_STAMP != null) {
            try {
                Object value = GET_TIME_STAMP.invoke(event);
                if (value instanceof Long) {
                    return ((Long) value).longValue() * 1000L;
                }
            } catch (Throwable ignored) {
                // fall through to the wall clock
            }
        }
        return System.currentTimeMillis() * 1000L;
    }

    private String message(LoggingEvent event) {
        // A configured Layout (often copied from another appender) is
        // deliberately ignored: the protocol wants the rendered message, not a
        // line with timestamp/level prepended.
        try {
            String rendered = event.getRenderedMessage();
            return rendered == null ? "" : rendered;
        } catch (Throwable t) {
            return "";
        }
    }

    private static Hashtable<?, ?> mdc() {
        try {
            return MDC.getContext();
        } catch (Throwable t) {
            return null;
        }
    }

    private static java.util.Set<? extends Map.Entry<?, ?>> mdcEntries() {
        Hashtable<?, ?> context = mdc();
        if (context == null) {
            return java.util.Collections.emptySet();
        }
        return context.entrySet();
    }

    private static String caller(LoggingEvent event) {
        try {
            LocationInfo location = event.getLocationInformation();
            if (location == null) {
                return null;
            }
            String file = location.getFileName();
            String line = location.getLineNumber();
            if (file == null || file.isEmpty() || LocationInfo.NA.equals(file)) {
                String className = location.getClassName();
                if (className == null || className.isEmpty()
                        || LocationInfo.NA.equals(className)) {
                    return null;
                }
                return Limits.truncateUtf8(className + "." + location.getMethodName()
                        + ":" + line, Limits.MAX_CALLER_BYTES);
            }
            return Limits.truncateUtf8(file + ":" + line, Limits.MAX_CALLER_BYTES);
        } catch (Throwable t) {
            return null;
        }
    }

    private static ErrorInfo errorInfo(LoggingEvent event) {
        try {
            ThrowableInformation information = event.getThrowableInformation();
            if (information != null) {
                Throwable thrown = information.getThrowable();
                if (thrown != null) {
                    return ErrorInfo.fromThrowable(thrown);
                }
                String[] lines = information.getThrowableStrRep();
                if (lines != null && lines.length > 0) {
                    StringBuilder stack = new StringBuilder(256);
                    for (int i = 0; i < lines.length; i++) {
                        if (i > 0) {
                            stack.append('\n');
                        }
                        stack.append(lines[i]);
                    }
                    return new ErrorInfo(null, null, stack.toString());
                }
            }
        } catch (Throwable ignored) {
            // ignore broken throwable information
        }
        return null;
    }

    /** Reports through the appender's error handler (the log4j 1.x way). */
    private void error(String message, Throwable t) {
        try {
            ErrorHandler handler = getErrorHandler();
            if (handler != null) {
                Exception exception = t == null ? null
                        : (t instanceof Exception ? (Exception) t : new RuntimeException(t));
                handler.error(message, exception, ErrorCode.GENERIC_FAILURE);
            }
        } catch (Throwable ignored) {
            // never throw from the logging path
        }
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
}
