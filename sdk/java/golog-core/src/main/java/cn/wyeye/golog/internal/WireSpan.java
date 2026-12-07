package cn.wyeye.golog.internal;

import cn.wyeye.golog.SpanKind;
import cn.wyeye.golog.SpanStatus;

import java.util.List;

/**
 * SDK-internal canonical form of one span before JSON encoding; mirrors the
 * {@code records} form of the conformance vectors.
 */
public final class WireSpan {

    /** 32 char lowercase hex trace id. */
    public String traceId;
    /** 16 char lowercase hex span id. */
    public String spanId;
    /** Parent span id, or {@code null} for a root span. */
    public String parentSpanId;
    /** Span name. */
    public String name = "";
    /** Span kind; INTERNAL is omitted on the wire. */
    public SpanKind kind = SpanKind.INTERNAL;
    /** Start time, UTC epoch microseconds. */
    public long startUs;
    /** Duration in microseconds, negative values are clamped to 0. */
    public long durationUs;
    /** Status; UNSET is omitted on the wire. */
    public SpanStatus status = SpanStatus.UNSET;
    /** Status message, or {@code null}. */
    public String statusMessage;
    /** Final attributes (masked/limited), or {@code null}. */
    public List<Field> attrs;
}
