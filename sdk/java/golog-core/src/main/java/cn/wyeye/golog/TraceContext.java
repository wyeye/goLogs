package cn.wyeye.golog;

/**
 * Immutable cross-process tracing context: the W3C {@code traceparent} fields
 * (docs/protocol.md §7, docs/glossary.md).
 *
 * <p>Parsing and formatting follow W3C Trace Context: exactly 32/16 lowercase
 * hex characters, ids not all zero, 2 lowercase hex flag characters. Version
 * {@code 00} is exactly 55 characters; a higher, known-shape version (except
 * {@code ff}) is accepted and trailing fields are ignored. The opaque
 * {@code tracestate} value is carried alongside the {@code traceparent} fields.</p>
 */
public final class TraceContext {

    /** Header name used to propagate the tracing context. */
    public static final String HEADER_TRACEPARENT = "traceparent";
    /** Header name that may carry the vendor specific trace state. */
    public static final String HEADER_TRACESTATE = "tracestate";
    /** Response header that exposes the trace id to callers/gateways. */
    public static final String HEADER_TRACE_ID_RESPONSE = "X-Trace-Id";

    private static final String ZERO_TRACE_ID = "00000000000000000000000000000000";
    private static final String ZERO_SPAN_ID = "0000000000000000";

    private final String traceId;
    private final String spanId;
    private final boolean sampled;
    private final String tracestate;

    /**
     * Creates a context without {@code tracestate}. The ids are not validated
     * here; use {@link #isValid()} or {@link #parse(String)} when validity
     * matters.
     *
     * @param traceId 32 lowercase hex characters, or {@code null}
     * @param spanId  16 lowercase hex characters, or {@code null}
     * @param sampled sampled flag (W3C traceparent flags bit 0)
     */
    public TraceContext(String traceId, String spanId, boolean sampled) {
        this(traceId, spanId, sampled, "");
    }

    /**
     * Creates a context carrying the opaque W3C {@code tracestate} value.
     *
     * @param traceId    32 lowercase hex characters, or {@code null}
     * @param spanId     16 lowercase hex characters, or {@code null}
     * @param sampled    sampled flag (W3C traceparent flags bit 0)
     * @param tracestate raw {@code tracestate} header value, propagated
     *                   opaquely (may be {@code null}/empty)
     */
    public TraceContext(String traceId, String spanId, boolean sampled, String tracestate) {
        this.traceId = traceId == null ? "" : traceId;
        this.spanId = spanId == null ? "" : spanId;
        this.sampled = sampled;
        this.tracestate = tracestate == null ? "" : tracestate;
    }

    /** The 32 character lowercase hex trace id (possibly empty). */
    public String traceId() {
        return traceId;
    }

    /** The 16 character lowercase hex span id (possibly empty). */
    public String spanId() {
        return spanId;
    }

    /** Whether the trace is sampled (head sampling decision). */
    public boolean sampled() {
        return sampled;
    }

    /** The raw W3C {@code tracestate} value, propagated opaquely (may be empty). */
    public String tracestate() {
        return tracestate;
    }

    /** True when both ids have the strict protocol format. */
    public boolean isValid() {
        return isValidTraceId(traceId) && isValidSpanId(spanId);
    }

    /** Returns a copy with a different span id (tracestate preserved). */
    public TraceContext withSpanId(String newSpanId) {
        return new TraceContext(traceId, newSpanId, sampled, tracestate);
    }

    /** Returns a copy with a different opaque {@code tracestate} value. */
    public TraceContext withTracestate(String newTracestate) {
        return new TraceContext(traceId, spanId, sampled, newTracestate);
    }

    /**
     * Renders this context as a W3C {@code traceparent} value.
     *
     * @return the header value, or {@code ""} when the ids are invalid
     */
    public String toTraceparent() {
        if (!isValid()) {
            return "";
        }
        return "00-" + traceId + "-" + spanId + "-" + (sampled ? "01" : "00");
    }

    /**
     * Parses a W3C {@code traceparent} header value:
     * {@code version-trace_id-span_id-flags}.
     *
     * <p>Version {@code 00} must be exactly 55 characters. A higher version is
     * accepted when the first 55 characters have the known shape (the only
     * exception is {@code ff}, which is invalid) and any trailing fields are
     * ignored, as W3C Trace Context requires of consumers that do not
     * understand the version.</p>
     *
     * @return the parsed context (without tracestate; see
     *         {@link Tracer#extract(java.util.function.Function)}), or
     *         {@code null} when the value is missing or malformed
     */
    public static TraceContext parse(String header) {
        if (header == null) {
            return null;
        }
        String s = header.trim();
        if (s.length() < 55 || s.charAt(2) != '-' || s.charAt(35) != '-' || s.charAt(52) != '-') {
            return null;
        }
        int version = lowerHexValue(s.charAt(0), s.charAt(1));
        if (version < 0 || version == 0xff) {
            return null;
        }
        if (version == 0 && s.length() != 55) {
            // Version 00 has no extension point: extra data is invalid.
            return null;
        }
        String traceId = s.substring(3, 35);
        String spanId = s.substring(36, 52);
        if (!isValidTraceId(traceId) || !isValidSpanId(spanId)) {
            return null;
        }
        String flags = s.substring(53, 55);
        if (!isLowerHex2(flags)) {
            return null;
        }
        int flagBits = Integer.parseInt(flags, 16);
        return new TraceContext(traceId, spanId, (flagBits & 1) == 1);
    }

    /** True when {@code id} is 32 lowercase hex chars and not all zero. */
    public static boolean isValidTraceId(String id) {
        return isLowerHex(id, 32) && !ZERO_TRACE_ID.equals(id);
    }

    /** True when {@code id} is 16 lowercase hex chars and not all zero. */
    public static boolean isValidSpanId(String id) {
        return isLowerHex(id, 16) && !ZERO_SPAN_ID.equals(id);
    }

    private static boolean isLowerHex(String s, int len) {
        if (s == null || s.length() != len) {
            return false;
        }
        for (int i = 0; i < len; i++) {
            char c = s.charAt(i);
            boolean digit = c >= '0' && c <= '9';
            boolean lower = c >= 'a' && c <= 'f';
            if (!digit && !lower) {
                return false;
            }
        }
        return true;
    }

    private static boolean isLowerHex2(String s) {
        return s != null && s.length() == 2
                && isLowerHexChar(s.charAt(0)) && isLowerHexChar(s.charAt(1));
    }

    private static boolean isLowerHexChar(char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
    }

    private static int lowerHexValue(char high, char low) {
        if (!isLowerHexChar(high) || !isLowerHexChar(low)) {
            return -1;
        }
        return (Character.digit(high, 16) << 4) | Character.digit(low, 16);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof TraceContext)) {
            return false;
        }
        TraceContext that = (TraceContext) o;
        return sampled == that.sampled && traceId.equals(that.traceId)
                && spanId.equals(that.spanId) && tracestate.equals(that.tracestate);
    }

    @Override
    public int hashCode() {
        int h = traceId.hashCode();
        h = 31 * h + spanId.hashCode();
        h = 31 * h + (sampled ? 1 : 0);
        return 31 * h + tracestate.hashCode();
    }

    @Override
    public String toString() {
        return "TraceContext{trace_id=" + traceId + ", span_id=" + spanId
                + ", sampled=" + sampled + ", tracestate=" + tracestate + '}';
    }
}
