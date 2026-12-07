package cn.wyeye.golog;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * An immutable log event handed to {@link Golog#log(LogEvent)}.
 *
 * <p>Limits, masking and the {@code trace_id}/{@code span_id} fallback are
 * applied by the SDK when the event is submitted, so callers can pass values
 * unchecked (the SDK never throws from a logging path).</p>
 *
 * <pre>{@code
 * Golog.get().log(LogEvent.builder()
 *         .level(Level.ERROR)
 *         .message("create order failed")
 *         .logger("com.acme.OrderService")
 *         .field("order_id", 10086)
 *         .error(ErrorInfo.fromThrowable(e))
 *         .build());
 * }</pre>
 */
public final class LogEvent {

    private final long tsUs;
    private final Level level;
    private final String message;
    private final String traceId;
    private final String spanId;
    private final String logger;
    private final String thread;
    private final String caller;
    private final Map<String, Object> fields;
    private final ErrorInfo error;

    private LogEvent(Builder b) {
        this.tsUs = b.tsUs;
        this.level = b.level;
        this.message = b.message;
        this.traceId = b.traceId;
        this.spanId = b.spanId;
        this.logger = b.logger;
        this.thread = b.thread;
        this.caller = b.caller;
        this.fields = b.fields == null
                ? Collections.<String, Object>emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<String, Object>(b.fields));
        this.error = b.error;
    }

    /** A new builder. */
    public static Builder builder() {
        return new Builder();
    }

    /** Shorthand for {@code builder().level(level).message(message).build()}. */
    public static LogEvent of(Level level, String message) {
        return builder().level(level).message(message).build();
    }

    /** Event time in UTC epoch microseconds; 0 means "now" (filled by the SDK). */
    public long tsUs() {
        return tsUs;
    }

    /** Severity (never null on a built event). */
    public Level level() {
        return level;
    }

    /** Log body; may be empty. */
    public String message() {
        return message;
    }

    /** Explicit trace id, or {@code null} to use {@link TraceContextHolder#current()}. */
    public String traceId() {
        return traceId;
    }

    /** Explicit span id, or {@code null} to use {@link TraceContextHolder#current()}. */
    public String spanId() {
        return spanId;
    }

    /** Logger/package name. */
    public String logger() {
        return logger;
    }

    /** Thread name. */
    public String thread() {
        return thread;
    }

    /** Caller, e.g. {@code OrderService.java:142}. */
    public String caller() {
        return caller;
    }

    /** Immutable flat key/value map; keys starting/ending with blanks are kept. */
    public Map<String, Object> fields() {
        return fields;
    }

    /** Structured error, or {@code null}. */
    public ErrorInfo error() {
        return error;
    }

    /** Mutable builder for {@link LogEvent}. Not thread safe. */
    public static final class Builder {

        private long tsUs;
        private Level level = Level.INFO;
        private String message = "";
        private String traceId;
        private String spanId;
        private String logger;
        private String thread;
        private String caller;
        private Map<String, Object> fields = new LinkedHashMap<String, Object>();
        private ErrorInfo error;

        private Builder() {
        }

        /** Event time in UTC epoch microseconds. */
        public Builder tsUs(long tsUs) {
            this.tsUs = tsUs;
            return this;
        }

        /** Severity; required, defaults to INFO. */
        public Builder level(Level level) {
            if (level != null) {
                this.level = level;
            }
            return this;
        }

        /** Log body. */
        public Builder message(String message) {
            this.message = message == null ? "" : message;
            return this;
        }

        /** Explicit trace id (32 lowercase hex). */
        public Builder traceId(String traceId) {
            this.traceId = traceId;
            return this;
        }

        /** Explicit span id (16 lowercase hex). */
        public Builder spanId(String spanId) {
            this.spanId = spanId;
            return this;
        }

        /** Logger/package name. */
        public Builder logger(String logger) {
            this.logger = logger;
            return this;
        }

        /** Thread name. */
        public Builder thread(String thread) {
            this.thread = thread;
            return this;
        }

        /** Caller, e.g. {@code OrderService.java:142}. */
        public Builder caller(String caller) {
            this.caller = caller;
            return this;
        }

        /** Replaces all fields. */
        public Builder fields(Map<String, ?> fields) {
            this.fields = new LinkedHashMap<String, Object>();
            if (fields != null) {
                for (Map.Entry<String, ?> e : fields.entrySet()) {
                    this.fields.put(e.getKey(), e.getValue());
                }
            }
            return this;
        }

        /** Adds one field. */
        public Builder field(String key, Object value) {
            if (key != null) {
                this.fields.put(key, value);
            }
            return this;
        }

        /** Structured error object. */
        public Builder error(ErrorInfo error) {
            this.error = error;
            return this;
        }

        /** Builds the immutable event. */
        public LogEvent build() {
            return new LogEvent(this);
        }
    }
}
