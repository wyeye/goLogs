package cn.wyeye.golog.internal;

import cn.wyeye.golog.ErrorInfo;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.SpanKind;
import cn.wyeye.golog.SpanStatus;
import cn.wyeye.golog.TraceContext;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cross-language protocol conformance: drives the encoder with the shared
 * vectors in {@code sdk/testdata/protocol/serialization.json} and compares the
 * parsed request bodies (docs/sdk-design.md §1.9).
 */
class ConformanceTest {

    @Test
    void requestBodiesMatchVectors() throws IOException {
        Map<String, Object> doc = vectors();
        List<?> cases = (List<?>) doc.get("cases");
        assertNotNull(cases);
        assertFalse(cases.isEmpty(), "vectors must contain cases");
        for (Object o : cases) {
            Map<String, Object> c = asMap(o);
            verifyCase(c);
        }
    }

    @Test
    void levelMappingMatchesVectors() throws IOException {
        Map<String, Object> mapping = asMap(vectors().get("level_mapping"));
        Map<String, Object> framework = asMap(mapping.get("logback_log4j2"));
        for (Map.Entry<String, Object> e : framework.entrySet()) {
            String expected = String.valueOf(e.getValue());
            assertEquals(expected, Level.fromLogback(e.getKey()).wireName(), "logback " + e.getKey());
            assertEquals(expected, Level.fromLog4j(e.getKey()).wireName(), "log4j2 " + e.getKey());
        }
    }

    @Test
    void traceparentVectors() throws IOException {
        Map<String, Object> tp = asMap(vectors().get("traceparent"));

        List<?> valid = (List<?>) tp.get("valid");
        assertTrue(valid != null && !valid.isEmpty());
        for (Object o : valid) {
            Map<String, Object> v = asMap(o);
            String header = String.valueOf(v.get("header"));
            TraceContext ctx = TraceContext.parse(header);
            assertNotNull(ctx, "should parse " + header);
            assertEquals(v.get("trace_id"), ctx.traceId());
            assertEquals(v.get("span_id"), ctx.spanId());
            assertEquals(Boolean.TRUE.equals(v.get("sampled")), ctx.sampled());
            assertEquals(header, ctx.toTraceparent(), "round trip " + header);
        }

        List<?> invalid = (List<?>) tp.get("invalid");
        assertTrue(invalid != null && !invalid.isEmpty());
        for (Object o : invalid) {
            assertNull(TraceContext.parse(String.valueOf(o)), "should reject " + o);
        }
    }

    private void verifyCase(Map<String, Object> c) {
        String name = String.valueOf(c.get("name"));
        String kind = String.valueOf(c.get("kind"));
        String batchId = String.valueOf(c.get("batch_id"));
        Resource resource = resource(asMap(c.get("resource")));
        List<?> records = (List<?>) c.get("records");
        assertNotNull(records, name);

        EntryKind entryKind;
        List<byte[]> encoded = new ArrayList<byte[]>();
        if ("spans".equals(kind)) {
            entryKind = EntryKind.SPAN;
            for (Object o : records) {
                encoded.add(Encoder.encodeSpan(wireSpan(asMap(o))));
            }
        } else {
            entryKind = EntryKind.LOG;
            for (Object o : records) {
                encoded.add(Encoder.encodeLog(wireLog(asMap(o))));
            }
        }
        byte[] body = Encoder.encodeBody(batchId, resource, entryKind, encoded);
        Object actual = normalize(Json.parse(new String(body, Encoder.UTF_8)));
        Object expected = normalize(c.get("expected_body"));
        assertJsonEquals(expected, actual, name);
    }

    private static WireLog wireLog(Map<String, Object> m) {
        WireLog w = new WireLog();
        w.tsUs = number(m.get("ts_us"));
        w.level = Level.parse(String.valueOf(m.get("level")));
        w.msg = m.get("msg") == null ? "" : String.valueOf(m.get("msg"));
        w.traceId = optional(m.get("trace_id"));
        w.spanId = optional(m.get("span_id"));
        w.logger = optional(m.get("logger"));
        w.thread = optional(m.get("thread"));
        w.caller = optional(m.get("caller"));
        Object fields = m.get("fields");
        if (fields instanceof Map) {
            w.fields = fields((Map<?, ?>) fields);
        }
        Object error = m.get("error");
        if (error instanceof Map) {
            Map<?, ?> e = (Map<?, ?>) error;
            w.error = new ErrorInfo(optional(e.get("type")), optional(e.get("message")),
                    optional(e.get("stack")));
        }
        return w;
    }

    private static WireSpan wireSpan(Map<String, Object> m) {
        WireSpan s = new WireSpan();
        s.traceId = optional(m.get("trace_id"));
        s.spanId = optional(m.get("span_id"));
        s.parentSpanId = optional(m.get("parent_span_id"));
        s.name = m.get("name") == null ? "" : String.valueOf(m.get("name"));
        s.kind = m.get("kind") == null ? SpanKind.INTERNAL
                : SpanKind.valueOf(String.valueOf(m.get("kind")));
        s.startUs = number(m.get("start_us"));
        s.durationUs = number(m.get("duration_us"));
        s.status = m.get("status") == null ? SpanStatus.UNSET
                : SpanStatus.valueOf(String.valueOf(m.get("status")));
        s.statusMessage = optional(m.get("status_message"));
        Object attrs = m.get("attrs");
        if (attrs instanceof Map) {
            s.attrs = fields((Map<?, ?>) attrs);
        }
        return s;
    }

    private static List<Field> fields(Map<?, ?> raw) {
        List<Field> out = new ArrayList<Field>();
        for (Map.Entry<?, ?> e : raw.entrySet()) {
            out.add(new Field(String.valueOf(e.getKey()), Fields.canonicalValue(e.getValue())));
        }
        return out;
    }

    private static Resource resource(Map<String, Object> m) {
        return new Resource(optional(m.get("service")), optional(m.get("instance")),
                optional(m.get("version")), optional(m.get("env")), optional(m.get("host")),
                optional(m.get("lang")), optional(m.get("sdk")));
    }

    private static long number(Object value) {
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        return Long.parseLong(String.valueOf(value));
    }

    private static String optional(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object o) {
        assertTrue(o instanceof Map, "expected a JSON object but got " + o);
        return (Map<String, Object>) o;
    }

    private static Map<String, Object> vectors() throws IOException {
        return Json.parseObject(TestSupport.readFile(TestSupport.conformanceFile()));
    }

    /** Applies the vector's tolerant field normalisation (omission rules). */
    private static Object normalize(Object value) {
        if (value instanceof Map) {
            Map<String, Object> out = new LinkedHashMap<String, Object>();
            for (Map.Entry<?, ?> e : ((Map<?, ?>) value).entrySet()) {
                String key = String.valueOf(e.getKey());
                Object v = e.getValue();
                if ("parent_span_id".equals(key) && (v == null || String.valueOf(v).isEmpty())) {
                    continue;
                }
                if ("status".equals(key) && "UNSET".equals(String.valueOf(v))) {
                    continue;
                }
                if ("kind".equals(key) && "INTERNAL".equals(String.valueOf(v))) {
                    continue;
                }
                if (("trace_id".equals(key) || "span_id".equals(key) || "logger".equals(key)
                        || "thread".equals(key) || "caller".equals(key)
                        || "status_message".equals(key)) && (v == null || "".equals(v))) {
                    continue;
                }
                out.put(key, normalize(v));
            }
            return out;
        }
        if (value instanceof List) {
            List<Object> out = new ArrayList<Object>();
            for (Object item : (List<?>) value) {
                out.add(normalize(item));
            }
            return out;
        }
        return value;
    }

    private static void assertJsonEquals(Object expected, Object actual, String context) {
        if (expected == null || actual == null) {
            assertEquals(expected, actual, context);
            return;
        }
        if (expected instanceof Map && actual instanceof Map) {
            Map<?, ?> e = (Map<?, ?>) expected;
            Map<?, ?> a = (Map<?, ?>) actual;
            assertEquals(e.keySet(), a.keySet(), context + ": keys of " + e.keySet() + " vs " + a.keySet());
            for (Object key : e.keySet()) {
                assertJsonEquals(e.get(key), a.get(key), context + "." + key);
            }
            return;
        }
        if (expected instanceof List && actual instanceof List) {
            List<?> e = (List<?>) expected;
            List<?> a = (List<?>) actual;
            assertEquals(e.size(), a.size(), context + ": list size");
            for (int i = 0; i < e.size(); i++) {
                assertJsonEquals(e.get(i), a.get(i), context + "[" + i + "]");
            }
            return;
        }
        if (expected instanceof Number && actual instanceof Number) {
            assertEquals(((Number) expected).doubleValue(), ((Number) actual).doubleValue(),
                    0.0000001d, context);
            return;
        }
        assertEquals(expected, actual, context);
    }
}
