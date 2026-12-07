package cn.wyeye.golog.internal;

import cn.wyeye.golog.ErrorInfo;
import cn.wyeye.golog.Limits;
import cn.wyeye.golog.SpanKind;
import cn.wyeye.golog.SpanStatus;

import java.nio.charset.Charset;
import java.util.List;

/**
 * Hand-written JSON encoder for request bodies (no Jackson/Gson, docs/
 * protocol.md §1–§3). Field order and omission rules follow the
 * cross-language conformance vectors in {@code sdk/testdata/protocol/
 * serialization.json}.
 */
public final class Encoder {

    /** UTF-8, the only encoding used on the wire. */
    public static final Charset UTF_8 = Charset.forName("UTF-8");

    private Encoder() {
    }

    /** Encodes one log record as a JSON object. */
    public static byte[] encodeLog(WireLog r) {
        StringBuilder sb = new StringBuilder(256);
        appendLog(sb, r);
        return sb.toString().getBytes(UTF_8);
    }

    /** Encodes one span as a JSON object. */
    public static byte[] encodeSpan(WireSpan s) {
        StringBuilder sb = new StringBuilder(256);
        appendSpan(sb, s);
        return sb.toString().getBytes(UTF_8);
    }

    /**
     * Encodes a complete request body.
     *
     * @param batchId ULID batch id (also sent as {@code X-Golog-Batch-Id})
     * @param res     resource block
     * @param kind    log or span batch
     * @param items   already encoded record objects
     */
    public static byte[] encodeBody(String batchId, Resource res, EntryKind kind, List<byte[]> items) {
        StringBuilder sb = new StringBuilder(4096);
        sb.append("{\"v\":").append(Limits.PROTOCOL_VERSION);
        sb.append(",\"batch_id\":");
        Json.appendString(sb, batchId);
        sb.append(",\"resource\":");
        res.appendJson(sb);
        sb.append(",\"").append(kind.bodyKey()).append("\":[");
        for (int i = 0; i < items.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            // Items are UTF-8 JSON objects; decode so the final UTF-8 encoding
            // keeps multi-byte characters intact.
            sb.append(new String(items.get(i), UTF_8));
        }
        sb.append("]}");
        return sb.toString().getBytes(UTF_8);
    }

    /** Appends a log record object. */
    static void appendLog(StringBuilder sb, WireLog r) {
        sb.append("{\"ts_us\":").append(r.tsUs);
        sb.append(",\"level\":");
        Json.appendString(sb, r.level == null ? "INFO" : r.level.wireName());
        sb.append(",\"msg\":");
        Json.appendString(sb, Limits.truncateUtf8(r.msg, Limits.MAX_MSG_BYTES));
        appendOptionalString(sb, "trace_id", r.traceId);
        appendOptionalString(sb, "span_id", r.spanId);
        appendOptionalString(sb, "logger", Limits.truncateUtf8(r.logger, Limits.MAX_LOGGER_BYTES));
        appendOptionalString(sb, "thread", Limits.truncateUtf8(r.thread, Limits.MAX_THREAD_BYTES));
        appendOptionalString(sb, "caller", Limits.truncateUtf8(r.caller, Limits.MAX_CALLER_BYTES));
        appendFields(sb, "fields", r.fields);
        appendError(sb, r.error);
        sb.append('}');
    }

    private static void appendError(StringBuilder sb, ErrorInfo e) {
        if (e == null || e.isEmpty()) {
            return;
        }
        sb.append(",\"error\":{");
        boolean first = true;
        first = appendErrorPart(sb, first, "type",
                Limits.truncateUtf8(e.type(), Limits.MAX_ERROR_TYPE_BYTES));
        first = appendErrorPart(sb, first, "message",
                Limits.truncateUtf8(e.message(), Limits.MAX_MSG_BYTES));
        appendErrorPart(sb, first, "stack",
                Limits.truncateUtf8(e.stack(), Limits.MAX_STACK_BYTES));
        sb.append('}');
    }

    private static boolean appendErrorPart(StringBuilder sb, boolean first, String name, String value) {
        if (value == null || value.isEmpty()) {
            return first;
        }
        if (!first) {
            sb.append(',');
        }
        Json.appendString(sb, name);
        sb.append(':');
        Json.appendString(sb, value);
        return false;
    }

    /** Appends a span object. */
    static void appendSpan(StringBuilder sb, WireSpan s) {
        sb.append("{\"trace_id\":");
        Json.appendString(sb, s.traceId);
        sb.append(",\"span_id\":");
        Json.appendString(sb, s.spanId);
        appendOptionalString(sb, "parent_span_id", s.parentSpanId);
        sb.append(",\"name\":");
        Json.appendString(sb, Limits.truncateUtf8(s.name, Limits.MAX_NAME_BYTES));
        if (s.kind != null && s.kind != SpanKind.INTERNAL) {
            sb.append(",\"kind\":");
            Json.appendString(sb, s.kind.name());
        }
        sb.append(",\"start_us\":").append(s.startUs);
        sb.append(",\"duration_us\":").append(Math.max(0L, s.durationUs));
        if (s.status != null && s.status != SpanStatus.UNSET) {
            sb.append(",\"status\":");
            Json.appendString(sb, s.status.name());
        }
        appendOptionalString(sb, "status_message",
                Limits.truncateUtf8(s.statusMessage, Limits.MAX_STATUS_MESSAGE_BYTES));
        appendFields(sb, "attrs", s.attrs);
        sb.append('}');
    }

    private static void appendOptionalString(StringBuilder sb, String name, String value) {
        if (value == null || value.isEmpty()) {
            return;
        }
        sb.append(',');
        Json.appendString(sb, name);
        sb.append(':');
        Json.appendString(sb, value);
    }

    private static void appendFields(StringBuilder sb, String name, List<Field> fields) {
        if (fields == null || fields.isEmpty()) {
            return;
        }
        sb.append(',');
        Json.appendString(sb, name);
        sb.append(':').append('{');
        for (int i = 0; i < fields.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            appendKeyValue(sb, fields.get(i).key(), fields.get(i).value());
        }
        sb.append('}');
    }

    /** Appends {@code "key":value} for an already canonical field value. */
    public static void appendKeyValue(StringBuilder sb, String key, Object value) {
        Json.appendString(sb, key);
        sb.append(':');
        appendFieldValue(sb, value);
    }

    /**
     * Appends a canonical field value: scalars keep their JSON type, nested
     * structures become compact JSON strings.
     */
    public static void appendFieldValue(StringBuilder sb, Object v) {
        if (v == null) {
            sb.append("null");
        } else if (v instanceof String) {
            Json.appendString(sb, (String) v);
        } else if (v instanceof Boolean) {
            sb.append(((Boolean) v).booleanValue() ? "true" : "false");
        } else if (v instanceof Number) {
            Json.appendNumber(sb, (Number) v);
        } else {
            Json.appendString(sb, Json.toCompactJson(v));
        }
    }
}
