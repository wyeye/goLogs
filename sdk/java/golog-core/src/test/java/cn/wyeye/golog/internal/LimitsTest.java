package cn.wyeye.golog.internal;

import cn.wyeye.golog.ErrorInfo;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.Limits;
import cn.wyeye.golog.SpanKind;
import cn.wyeye.golog.TraceContext;
import org.junit.jupiter.api.Test;

import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Protocol limits, masking and encoder omission tests (docs/protocol.md §1.1). */
class LimitsTest {

    private static final Charset UTF_8 = Charset.forName("UTF-8");

    private static Map<String, Object> encodeAndParse(WireLog w) {
        return Json.parseObject(new String(Encoder.encodeLog(w), UTF_8));
    }

    @Test
    void truncatesMsgTo32KiBOnRuneBoundary() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 11000; i++) {
            sb.append('中'); // 3 bytes each -> 33000 bytes
        }
        WireLog w = new WireLog();
        w.tsUs = 1;
        w.level = Level.INFO;
        w.msg = sb.toString();
        String msg = (String) encodeAndParse(w).get("msg");
        assertTrue(msg.getBytes(UTF_8).length <= Limits.MAX_MSG_BYTES);
        assertFalse(msg.endsWith("\uFFFD"));
        assertEquals(32766, msg.getBytes(UTF_8).length); // 10922 runes x 3 bytes
    }

    @Test
    void truncatesStackTo32KiB() {
        char[] big = new char[100 * 1024];
        Arrays.fill(big, 'x');
        ErrorInfo e = new ErrorInfo("T", "m", new String(big));
        assertEquals(Limits.MAX_STACK_BYTES, e.stack().getBytes(UTF_8).length);
    }

    @Test
    void truncatesLoggerThreadCaller() {
        WireLog w = new WireLog();
        w.tsUs = 1;
        w.level = Level.WARN;
        w.msg = "x";
        w.logger = repeat('L', 300);
        w.thread = repeat('T', 200);
        w.caller = repeat('C', 300);
        Map<String, Object> out = encodeAndParse(w);
        assertEquals(Limits.MAX_LOGGER_BYTES, ((String) out.get("logger")).length());
        assertEquals(Limits.MAX_THREAD_BYTES, ((String) out.get("thread")).length());
        assertEquals(Limits.MAX_CALLER_BYTES, ((String) out.get("caller")).length());
    }

    @Test
    void fieldLimitsAndMasking() {
        Map<String, Object> raw = new LinkedHashMap<String, Object>();
        raw.put("Password", "hunter2");
        raw.put("db.secret", "s3cr3t");
        raw.put("ok", "visible");
        raw.put("long_" + repeat('k', 70), "value");
        for (int i = 0; i < 100; i++) {
            raw.put("k" + i, i);
        }
        List<Field> fields = Fields.build(raw, Arrays.asList("password", "SECRET"));
        assertTrue(fields.size() <= Limits.MAX_FIELDS_KEYS);
        Map<String, Object> byKey = new LinkedHashMap<String, Object>();
        for (Field f : fields) {
            byKey.put(f.key(), f.value());
        }
        assertEquals(Limits.MASKED, byKey.get("Password"));
        assertEquals(Limits.MASKED, byKey.get("db.secret"));
        assertEquals("visible", byKey.get("ok"));
        for (String key : byKey.keySet()) {
            assertTrue(key.length() <= Limits.MAX_FIELD_KEY_CHARS, key);
        }
        assertFalse(byKey.containsKey("Password") && !Limits.MASKED.equals(byKey.get("Password")));
    }

    @Test
    void fieldsTotalSizeIsLimited() {
        Map<String, Object> raw = new LinkedHashMap<String, Object>();
        for (int i = 0; i < 64; i++) {
            raw.put("k" + i, repeat('v', 1000));
        }
        List<Field> fields = Fields.build(raw, null);
        int size = 0;
        for (Field f : fields) {
            size += Fields.encodedSize(f.key(), f.value());
        }
        assertTrue(size <= Limits.MAX_FIELDS_BYTES + 1, "size=" + size);
        assertTrue(fields.size() < 64);
    }

    @Test
    void emptyFieldsAndOmittedOptionalsAreNotSent() {
        WireLog w = new WireLog();
        w.tsUs = 9;
        w.level = Level.DEBUG;
        w.msg = "";
        Map<String, Object> out = encodeAndParse(w);
        assertEquals(9L, out.get("ts_us"));
        assertEquals("DEBUG", out.get("level"));
        assertEquals("", out.get("msg"));
        assertFalse(out.containsKey("trace_id"));
        assertFalse(out.containsKey("logger"));
        assertFalse(out.containsKey("fields"));
        assertFalse(out.containsKey("error"));
    }

    @Test
    void errorObjectOmittedWhenEmpty() {
        WireLog w = new WireLog();
        w.tsUs = 1;
        w.level = Level.ERROR;
        w.msg = "x";
        w.error = new ErrorInfo(null, null, null);
        assertFalse(encodeAndParse(w).containsKey("error"));

        w.error = new ErrorInfo("java.io.IOException", null, null);
        Map<String, Object> out = encodeAndParse(w);
        Map<String, Object> error = JsonTest.asMap(out.get("error"));
        assertEquals("java.io.IOException", error.get("type"));
        assertFalse(error.containsKey("message"));

        w.error = ErrorInfo.fromThrowable(new IllegalStateException("boom"));
        Map<String, Object> full = JsonTest.asMap(encodeAndParse(w).get("error"));
        assertEquals("java.lang.IllegalStateException", full.get("type"));
        assertEquals("boom", full.get("message"));
        assertTrue(((String) full.get("stack")).contains("IllegalStateException"));
    }

    @Test
    void errorStackIncludesCauseChain() {
        Exception cause = new IllegalArgumentException("root cause");
        RuntimeException top = new RuntimeException("top", cause);
        ErrorInfo info = ErrorInfo.fromThrowable(top);
        assertTrue(info.stack().contains("root cause"));
        assertTrue(info.stack().contains("Caused by"));
        assertTrue(info.stack().contains("RuntimeException"));
    }

    @Test
    void errorTypeAndMessageAreTruncatedLikeMsg() {
        WireLog w = new WireLog();
        w.tsUs = 1;
        w.level = Level.ERROR;
        w.msg = "x";
        w.error = new ErrorInfo(repeat('中', 200), repeat('中', 20000), null);
        Map<String, Object> error = JsonTest.asMap(encodeAndParse(w).get("error"));
        String type = (String) error.get("type");
        String message = (String) error.get("message");
        assertTrue(type.getBytes(UTF_8).length <= Limits.MAX_ERROR_TYPE_BYTES);
        assertTrue(message.getBytes(UTF_8).length <= Limits.MAX_MSG_BYTES);
        assertFalse(type.endsWith("\uFFFD"));
        assertFalse(message.endsWith("\uFFFD"));
    }

    @Test
    void maskedFieldsAreMaskedBeforeToString() {
        CharSequence bomb = new CharSequence() {
            @Override
            public int length() {
                return 1;
            }

            @Override
            public char charAt(int index) {
                return 'x';
            }

            @Override
            public CharSequence subSequence(int start, int end) {
                return this;
            }

            @Override
            public String toString() {
                throw new IllegalStateException("toString must not run for a masked field");
            }
        };
        Map<String, Object> raw = new LinkedHashMap<String, Object>();
        raw.put("password", bomb);
        List<Field> fields = Fields.build(raw, Arrays.asList("password"));
        assertEquals(1, fields.size());
        assertEquals(Limits.MASKED, fields.get(0).value());
    }

    @Test
    void oversizedResponseIsDrainedForKeepAlive() throws Exception {
        byte[] data = new byte[128 * 1024];
        Arrays.fill(data, (byte) 'x');
        java.io.ByteArrayInputStream in = new java.io.ByteArrayInputStream(data);
        byte[] kept = HttpTransport.readLimited(in, 1024);
        assertEquals(1024, kept.length);
        assertEquals(0, in.available(), "the remainder must be consumed so the connection is reusable");
    }

    @Test
    void spanEncoderOmitsInternalKindAndUnsetStatus() {
        WireSpan s = new WireSpan();
        s.traceId = "4bf92f3577b34da6a3ce929d0e0e4736";
        s.spanId = "00f067aa0ba902b7";
        s.name = "root";
        s.kind = SpanKind.INTERNAL;
        s.startUs = 100;
        s.durationUs = -5;
        s.status = cn.wyeye.golog.SpanStatus.UNSET;
        Map<String, Object> out = Json.parseObject(new String(Encoder.encodeSpan(s), UTF_8));
        assertEquals(0L, out.get("duration_us"));
        assertFalse(out.containsKey("kind"));
        assertFalse(out.containsKey("status"));
        assertFalse(out.containsKey("parent_span_id"));
        assertFalse(out.containsKey("attrs"));

        s.kind = SpanKind.CLIENT;
        s.status = cn.wyeye.golog.SpanStatus.ERROR;
        s.parentSpanId = "1111111111111111";
        s.statusMessage = "boom";
        Map<String, Object> full = Json.parseObject(new String(Encoder.encodeSpan(s), UTF_8));
        assertEquals("CLIENT", full.get("kind"));
        assertEquals("ERROR", full.get("status"));
        assertEquals("1111111111111111", full.get("parent_span_id"));
        assertEquals("boom", full.get("status_message"));
    }

    @Test
    void fieldTypesSurviveEncoding() {
        Map<String, Object> raw = new LinkedHashMap<String, Object>();
        raw.put("i", 42);
        raw.put("neg", -7);
        raw.put("f", 1.5);
        raw.put("t", true);
        raw.put("n", null);
        raw.put("s", "text");
        raw.put("obj", nested());
        WireLog w = new WireLog();
        w.tsUs = 1;
        w.level = Level.WARN;
        w.msg = "types";
        w.fields = Fields.build(raw, null);
        Map<String, Object> fields = JsonTest.asMap(encodeAndParse(w).get("fields"));
        assertEquals(42L, fields.get("i"));
        assertEquals(-7L, fields.get("neg"));
        assertEquals(1.5d, fields.get("f"));
        assertEquals(Boolean.TRUE, fields.get("t"));
        assertTrue(fields.containsKey("n"));
        assertNull(fields.get("n"));
        assertEquals("text", fields.get("s"));
        assertEquals("{\"a\":{\"b\":1},\"c\":[1,2]}", fields.get("obj"));
    }

    private static Map<String, Object> nested() {
        Map<String, Object> a = new LinkedHashMap<String, Object>();
        a.put("b", 1);
        Map<String, Object> obj = new LinkedHashMap<String, Object>();
        obj.put("a", a);
        obj.put("c", Arrays.asList(1, 2));
        return obj;
    }

    @Test
    void idsAndSampling() {
        String batchId = Ids.newBatchId();
        assertEquals(26, batchId.length());
        assertTrue(batchId.matches("[0-9A-HJKMNP-TV-Z]{26}"), batchId);
        assertNotEquals(batchId, Ids.newBatchId());
        // The first 10 Crockford characters encode the 48-bit creation time.
        long encodedMillis = 0L;
        String crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
        for (int i = 0; i < 10; i++) {
            encodedMillis = (encodedMillis << 5) | crockford.indexOf(batchId.charAt(i));
        }
        long delta = Math.abs(encodedMillis - System.currentTimeMillis());
        assertTrue(delta < 5000L, "ULID timestamp off by " + delta + "ms");

        String traceId = Ids.newTraceId();
        assertEquals(32, traceId.length());
        assertTrue(TraceContext.isValidTraceId(traceId));
        assertNotEquals("00000000000000000000000000000000", traceId);
        String spanId = Ids.newSpanId();
        assertEquals(16, spanId.length());
        assertTrue(TraceContext.isValidSpanId(spanId));

        // normalisation
        assertEquals("4bf92f3577b34da6a3ce929d0e0e4736",
                Ids.normalizeHex("4BF92F3577B34DA6A3CE929D0E0E4736", 32));
        assertNull(Ids.normalizeHex("xyz", 32));

        for (int i = 0; i < 200; i++) {
            String id = Ids.newTraceId();
            boolean a = Sampling.sample(id, 0.25d);
            boolean b = Sampling.sample(id, 0.25d);
            assertEquals(a, b, "sampling must be deterministic");
        }
        assertFalse(Sampling.sample("4bf92f3577b34da6a3ce929d0e0e4736", 0d));
        assertTrue(Sampling.sample("4bf92f3577b34da6a3ce929d0e0e4736", 1d));
    }

    @Test
    void levelParsing() {
        assertEquals(Level.DEBUG, Level.parse("TRACE"));
        assertEquals(Level.WARN, Level.parse("warning"));
        assertEquals(Level.FATAL, Level.parse("critical"));
        assertThrows(IllegalArgumentException.class, () -> Level.parse("nope"));
        assertTrue(Level.ERROR.isAtLeast(Level.WARN));
        assertFalse(Level.INFO.isAtLeast(Level.WARN));
        assertTrue(Level.WARN.isWarnOrAbove());
    }

    @Test
    void retryAfterParsing() {
        assertEquals(1000L, HttpTransport.parseRetryAfter("1"));
        assertEquals(0L, HttpTransport.parseRetryAfter(""));
        assertEquals(0L, HttpTransport.parseRetryAfter(null));
        assertEquals(0L, HttpTransport.parseRetryAfter("garbage"));
        assertEquals(0L, HttpTransport.parseRetryAfter("-5"));
        java.text.SimpleDateFormat fmt = new java.text.SimpleDateFormat(
                "EEE, dd MMM yyyy HH:mm:ss zzz", java.util.Locale.US);
        fmt.setTimeZone(java.util.TimeZone.getTimeZone("GMT"));
        String future = fmt.format(new java.util.Date(System.currentTimeMillis() + 5000L));
        long delta = HttpTransport.parseRetryAfter(future);
        assertTrue(delta > 0L && delta <= 6000L, "delta=" + delta);
    }

    @Test
    void gzipRoundTrip() throws Exception {
        byte[] body = "{\"msg\":\"中文 😀\"}".getBytes(UTF_8);
        byte[] gz = HttpTransport.gzip(body);
        assertTrue(gz.length > 0);
        assertNotEquals(body.length, gz.length);
        assertEquals(new String(body, UTF_8), new String(HttpTransport.gunzip(gz), UTF_8));
    }

    private static String repeat(char c, int n) {
        StringBuilder sb = new StringBuilder(n);
        for (int i = 0; i < n; i++) {
            sb.append(c);
        }
        return sb.toString();
    }

    @Test
    void textHelpers() {
        String s = repeat('a', 10) + "中";
        assertEquals(10, Limits.truncateUtf8(s, 10).length());
        assertEquals(13, Limits.utf8Length(s));
        assertEquals(3, Limits.utf8Length("中"));
        assertNull(Limits.truncateUtf8(null, 10));
        assertEquals("abc", Limits.truncateUtf8("abc", 100));
    }
}
