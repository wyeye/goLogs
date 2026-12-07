package cn.wyeye.golog;

import cn.wyeye.golog.internal.Ids;
import cn.wyeye.golog.internal.Sampling;
import cn.wyeye.golog.internal.SpanSink;

import java.util.function.BiConsumer;
import java.util.function.Function;

/**
 * Creates spans and propagates the W3C tracing context
 * (docs/protocol.md §7).
 *
 * <p>Obtain the tracer with {@link Golog#tracer()}. The class is also the
 * extension point for framework integrations (servlet filters, Spring Boot
 * starters): {@link #extract(Function)}, {@link #inject(TraceContext,
 * BiConsumer)}, {@link #startServerSpan(String, TraceContext)} and
 * {@link #startClientSpan(String)}.</p>
 *
 * <pre>{@code
 * TraceContext remote = tracer.extract(headerName -> request.getHeader(headerName));
 * Span span = tracer.startServerSpan("POST /orders", remote);
 * try (Scope ignored = span.makeCurrent()) {
 *     TraceContextHolder.current();          // -> this span
 *     tracer.inject(span.context(), headerSetter); // outbound calls
 * } finally {
 *     span.end();
 * }
 * }</pre>
 */
public final class Tracer {

    /** W3C header carrying the tracing context. */
    public static final String HEADER_TRACEPARENT = TraceContext.HEADER_TRACEPARENT;
    /** Response header exposing the trace id. */
    public static final String HEADER_TRACE_ID_RESPONSE = TraceContext.HEADER_TRACE_ID_RESPONSE;

    private final SpanSink sink;

    Tracer(SpanSink sink) {
        this.sink = sink;
    }

    /**
     * Starts an INTERNAL span as a child of the {@linkplain
     * TraceContextHolder#current() current context}. Without a parent it
     * starts a root span and decides sampling from the new trace id.
     */
    public Span startSpan(String name) {
        return startSpan(name, SpanKind.INTERNAL);
    }

    /** Starts a span of the given kind as a child of the current context. */
    public Span startSpan(String name, SpanKind kind) {
        return newSpan(name, kind == null ? SpanKind.INTERNAL : kind, TraceContextHolder.current());
    }

    /**
     * Starts a SERVER span. {@code remoteParent} is normally the result of
     * {@link #extract(Function)}: when it is a valid context the span continues
     * that trace (parent = remote span id, sampling inherited); otherwise a new
     * root trace is started.
     */
    public Span startServerSpan(String name, TraceContext remoteParent) {
        // An absent/invalid inbound traceparent always starts a NEW root trace;
        // it must never inherit the ambient thread-local context of a pooled
        // server thread (that would join an unrelated trace).
        TraceContext parent = remoteParent != null && remoteParent.isValid()
                ? remoteParent
                : null;
        return newSpan(name, SpanKind.SERVER, parent);
    }

    /** Starts a CLIENT span as a child of the current context. */
    public Span startClientSpan(String name) {
        return newSpan(name, SpanKind.CLIENT, TraceContextHolder.current());
    }

    /**
     * Starts a CLIENT span as a child of {@code parent}. Reactive clients
     * capture their parent when the request is assembled and use this overload
     * on the subscription thread.
     */
    public Span startClientSpan(String name, TraceContext parent) {
        return newSpan(name, SpanKind.CLIENT, parent);
    }

    /**
     * Extracts a tracing context from headers. The getter is called with
     * {@code traceparent} (and, if that returns {@code null}, with
     * {@code Traceparent} for case-sensitive header maps).
     *
     * @return the parsed context, or {@code null} when absent/invalid
     */
    public TraceContext extract(Function<String, String> headerGetter) {
        if (headerGetter == null) {
            return null;
        }
        String value = null;
        try {
            value = headerGetter.apply(HEADER_TRACEPARENT);
        } catch (Throwable ignored) {
            // treat as absent
        }
        if (value == null) {
            try {
                value = headerGetter.apply("Traceparent");
            } catch (Throwable ignored) {
                // treat as absent
            }
        }
        TraceContext context = TraceContext.parse(value);
        if (context == null) {
            return null;
        }
        String tracestate = header(headerGetter, TraceContext.HEADER_TRACESTATE);
        if (tracestate == null) {
            tracestate = header(headerGetter, "Tracestate");
        }
        return context.withTracestate(tracestate == null ? "" : tracestate);
    }

    private static String header(Function<String, String> getter, String name) {
        try {
            return getter.apply(name);
        } catch (Throwable ignored) {
            return null;
        }
    }

    /**
     * Injects the tracing context into outgoing headers through {@code setter}
     * (typically {@code (name, value) -> request.setHeader(name, value)}).
     * Invalid contexts are ignored.
     */
    public void inject(TraceContext context, BiConsumer<String, String> setter) {
        if (context == null || !context.isValid() || setter == null) {
            return;
        }
        try {
            setter.accept(HEADER_TRACEPARENT, context.toTraceparent());
            if (!context.tracestate().isEmpty()) {
                // Opaque passthrough: never parsed, trimmed or reordered.
                setter.accept(TraceContext.HEADER_TRACESTATE, context.tracestate());
            }
        } catch (Throwable ignored) {
            // Header injection must never break a request.
        }
    }

    /** The current context of the calling thread, or {@code null}. */
    public TraceContext currentContext() {
        return TraceContextHolder.current();
    }

    /** The current span of the calling thread, or {@code null}. */
    public Span currentSpan() {
        return Span.current();
    }

    /** The current trace id of the calling thread, or {@code null}. */
    public String currentTraceId() {
        TraceContext ctx = TraceContextHolder.current();
        return ctx == null ? null : ctx.traceId();
    }

    private Span newSpan(String name, SpanKind kind, TraceContext parent) {
        long startNanos = System.nanoTime();
        long startUs = System.currentTimeMillis() * 1000L;
        String traceId;
        String parentSpanId = null;
        boolean sampled;
        if (parent != null && parent.isValid()) {
            traceId = parent.traceId();
            parentSpanId = parent.spanId();
            sampled = parent.sampled();
        } else {
            traceId = Ids.newTraceId();
            sampled = sink != null && sink.accepting()
                    && Sampling.sample(traceId, sink.traceSampleRatio());
        }
        String tracestate = parent == null ? "" : parent.tracestate();
        String spanName = Limits.truncateUtf8(name == null ? "" : name, Limits.MAX_NAME_BYTES);
        return new Span(sink, traceId, Ids.newSpanId(), parentSpanId, spanName, kind, sampled,
                tracestate, startUs, startNanos);
    }
}
