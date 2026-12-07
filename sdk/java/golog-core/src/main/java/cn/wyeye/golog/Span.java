package cn.wyeye.golog;

import cn.wyeye.golog.internal.Fields;
import cn.wyeye.golog.internal.Sanitize;
import cn.wyeye.golog.internal.SpanSink;
import cn.wyeye.golog.internal.WireSpan;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * An in-flight operation of a trace (docs/protocol.md §3, docs/sdk-design.md
 * §1.6).
 *
 * <p>Spans are created through a {@link Tracer} (or {@link Golog#startSpan}).
 * All methods are safe on any thread; {@link #end()} is idempotent and reports
 * the span at most once. Exceptions thrown by a span never reach the caller.</p>
 *
 * <pre>{@code
 * Span span = Golog.get().tracer().startSpan("createOrder");
 * try (Scope ignored = span.makeCurrent()) {
 *     span.setAttribute("order_id", id);
 *     // logs inside carry this span's trace_id/span_id
 * } finally {
 *     span.end();
 * }
 * }</pre>
 */
public final class Span {

    private static final ThreadLocal<Span> CURRENT = new ThreadLocal<Span>();

    private final SpanSink sink;
    private final String traceId;
    private final String spanId;
    private final String parentSpanId;
    private final SpanKind kind;
    private final boolean sampled;
    private final String tracestate;
    private final long startUs;
    private final long startNanos;

    private final Object lock = new Object();
    private volatile String name;
    private final Map<String, Object> attributes = new LinkedHashMap<String, Object>();
    private SpanStatus status = SpanStatus.UNSET;
    private String statusMessage;
    private boolean ended;

    Span(SpanSink sink, String traceId, String spanId, String parentSpanId, String name,
         SpanKind kind, boolean sampled, String tracestate, long startUs, long startNanos) {
        this.sink = sink;
        this.traceId = traceId;
        this.spanId = spanId;
        this.parentSpanId = parentSpanId;
        this.name = name;
        this.kind = kind;
        this.sampled = sampled;
        this.tracestate = tracestate == null ? "" : tracestate;
        this.startUs = startUs;
        this.startNanos = startNanos;
    }

    /** The span that is current on this thread, or {@code null}. */
    public static Span current() {
        return CURRENT.get();
    }

    /** 32 character lowercase hex trace id. */
    public String traceId() {
        return traceId;
    }

    /** 16 character lowercase hex span id. */
    public String spanId() {
        return spanId;
    }

    /** Parent span id, or {@code null} for a root span. */
    public String parentSpanId() {
        return parentSpanId;
    }

    /** Span name. */
    public String name() {
        return name;
    }

    /**
     * Replaces the span name, for example once the router resolved the route
     * template (servlet filters name SERVER spans after the chain ran).
     *
     * <p>Thread safe; the change is ignored once {@link #end()} was called, so
     * the reported name is always stable.</p>
     *
     * @param name the new name, {@code null} is stored as the empty string
     * @return this span
     */
    public Span updateName(String name) {
        synchronized (lock) {
            if (!ended) {
                this.name = name == null ? "" : name;
            }
        }
        return this;
    }

    /** Span kind. */
    public SpanKind kind() {
        return kind;
    }

    /** Whether the trace is sampled (head sampling). */
    public boolean isSampled() {
        return sampled;
    }

    /** Start time, UTC epoch microseconds. */
    public long startUs() {
        return startUs;
    }

    /** Current status. */
    public SpanStatus status() {
        synchronized (lock) {
            return status;
        }
    }

    /** True after {@link #end()} was called. */
    public boolean isEnded() {
        synchronized (lock) {
            return ended;
        }
    }

    /** The tracing context of this span (never {@code null}). */
    public TraceContext context() {
        return new TraceContext(traceId, spanId, sampled, tracestate);
    }

    /** Adds or replaces one attribute (span attributes are masked on report). */
    public Span setAttribute(String key, Object value) {
        if (key != null && !key.isEmpty()) {
            synchronized (lock) {
                attributes.put(key, value);
            }
        }
        return this;
    }

    /** Sets the status without a message. */
    public Span setStatus(SpanStatus status) {
        return setStatus(status, null);
    }

    /** Sets the status and an optional status message (truncated to 512 bytes). */
    public Span setStatus(SpanStatus status, String message) {
        synchronized (lock) {
            if (status != null) {
                this.status = status;
            }
            this.statusMessage = message;
        }
        return this;
    }

    /**
     * Marks the span as failed and records {@code error.type}/{@code error.message}
     * attributes; the first exception also becomes the status message.
     */
    public Span recordException(Throwable t) {
        if (t == null) {
            return this;
        }
        // Transport errors commonly embed the request URL (including ?query) in
        // their message. Both status_message and error.message are persisted, so
        // sanitize them before taking the lock; the exception type is unchanged.
        String message = Sanitize.message(t.getMessage() == null ? "" : t.getMessage());
        String rendered = Sanitize.message(t.toString());
        synchronized (lock) {
            status = SpanStatus.ERROR;
            if (statusMessage == null || statusMessage.isEmpty()) {
                statusMessage = rendered;
            }
            attributes.put("error.type", t.getClass().getName());
            attributes.put("error.message", message);
        }
        return this;
    }

    /**
     * Makes this span current for the calling thread (tracing context and
     * {@link #current()}); the returned scope restores the previous state and
     * is idempotent.
     */
    public Scope makeCurrent() {
        final TraceContext previousContext = TraceContextHolder.current();
        final Span previousSpan = CURRENT.get();
        TraceContextHolder.restore(context());
        CURRENT.set(this);
        return new Scope() {
            private boolean closed;

            @Override
            public void close() {
                if (closed) {
                    return;
                }
                closed = true;
                if (previousSpan == null) {
                    CURRENT.remove();
                } else {
                    CURRENT.set(previousSpan);
                }
                TraceContextHolder.restore(previousContext);
            }
        };
    }

    /**
     * Finishes the span. Only the first call reports; the duration uses the
     * monotonic clock. A span is reported when its trace is sampled, or when it
     * failed and {@code alwaysReportErrorSpans} is enabled.
     */
    public void end() {
        long durationUs;
        SpanStatus finalStatus;
        String finalMessage;
        String finalName;
        Map<String, Object> attrs;
        synchronized (lock) {
            if (ended) {
                return;
            }
            ended = true;
            long elapsed = System.nanoTime() - startNanos;
            durationUs = elapsed <= 0L ? 0L : elapsed / 1000L;
            finalStatus = status;
            finalMessage = statusMessage;
            finalName = name;
            attrs = new LinkedHashMap<String, Object>(attributes);
        }
        SpanSink target = sink;
        if (target == null) {
            return;
        }
        try {
            boolean report = sampled
                    || (finalStatus == SpanStatus.ERROR && target.alwaysReportErrorSpans());
            if (!report || !target.accepting()) {
                return;
            }
            WireSpan w = new WireSpan();
            w.traceId = traceId;
            w.spanId = spanId;
            w.parentSpanId = parentSpanId;
            w.name = finalName;
            w.kind = kind;
            w.startUs = startUs;
            w.durationUs = durationUs;
            w.status = finalStatus;
            w.statusMessage = finalMessage;
            w.attrs = Fields.build(attrs, target.maskKeys());
            target.submitSpan(w, finalStatus == SpanStatus.ERROR ? Level.WARN : Level.INFO);
        } catch (Throwable ignored) {
            // Reporting a span must never affect the application.
        }
    }
}
