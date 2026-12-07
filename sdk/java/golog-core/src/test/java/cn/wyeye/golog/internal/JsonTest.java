package cn.wyeye.golog.internal;

import cn.wyeye.golog.Level;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JSON writer/reader and field canonicalization tests. */
class JsonTest {

    static WireLog log(String msg) {
        WireLog w = new WireLog();
        w.tsUs = 1735689603000000L;
        w.level = Level.INFO;
        w.msg = msg;
        return w;
    }

    static String encodedMsg(String msg) {
        return new String(Encoder.encodeLog(log(msg)), Encoder.UTF_8);
    }

    @Test
    void escapesControlCharactersAndQuotes() {
        String raw = encodedMsg("a\"b\\c\nd\te\rf\bg\fh\u0001i\u001f");
        assertTrue(raw.contains("\\\""), raw);
        assertTrue(raw.contains("\\\\"), raw);
        assertTrue(raw.contains("\\n"), raw);
        assertTrue(raw.contains("\\t"), raw);
        assertTrue(raw.contains("\\r"), raw);
        assertTrue(raw.contains("\\b"), raw);
        assertTrue(raw.contains("\\f"), raw);
        assertTrue(raw.contains("\\u0001"), raw);
        assertTrue(raw.contains("\\u001f"), raw);
        Object parsed = Json.parse(raw);
        assertEquals("a\"b\\c\nd\te\rf\bg\fh\u0001i\u001f", asMap(parsed).get("msg"));
    }

    @Test
    void keepsUnicodeAndSurrogatePairsVerbatim() {
        String msg = "中文 \"quoted\" 😀 \uD83D\uDE00 end";
        String raw = encodedMsg(msg);
        assertTrue(raw.contains("中文"), raw);
        assertTrue(raw.contains("\uD83D\uDE00"), raw);
        assertEquals(msg, asMap(Json.parse(raw)).get("msg"));
    }

    @Test
    void replacesUnpairedSurrogates() {
        String raw = encodedMsg("a\uD800b");
        assertTrue(raw.contains("\\ufffd"), raw);
        assertFalse(raw.contains("\uD800"));
        assertEquals("a\uFFFDb", asMap(Json.parse(raw)).get("msg"));
        String raw2 = encodedMsg("a\uDC00b");
        assertTrue(raw2.contains("\\ufffd"), raw2);
        assertEquals("a\uFFFDb", asMap(Json.parse(raw2)).get("msg"));
    }

    @Test
    void nestedValuesBecomeCompactJsonStrings() {
        Map<String, Object> nested = new LinkedHashMap<String, Object>();
        Map<String, Object> a = new LinkedHashMap<String, Object>();
        a.put("b", 1);
        nested.put("a", a);
        nested.put("c", Arrays.asList(1, 2));
        assertEquals("{\"a\":{\"b\":1},\"c\":[1,2]}", Json.toCompactJson(nested));
        assertEquals("{\"a\":{\"b\":1},\"c\":[1,2]}", Fields.canonicalValue(nested));
        assertEquals("[1,\"x\",null]", Fields.canonicalValue(new Object[]{1, "x", null}));
        assertEquals("[1,2,3]", Fields.canonicalValue(Arrays.asList(1, 2, 3)));
        assertEquals("[1,2,3]", Fields.canonicalValue(new int[]{1, 2, 3}));
    }

    @Test
    void canonicalizesScalarTypes() {
        assertEquals(Long.valueOf(42), Fields.canonicalValue(42));
        assertEquals(Long.valueOf(-7), Fields.canonicalValue(-7L));
        assertEquals(1.5d, Fields.canonicalValue(1.5f));
        assertEquals(Boolean.TRUE, Fields.canonicalValue(true));
        assertNull(Fields.canonicalValue(null));
        assertEquals("text", Fields.canonicalValue("text"));
        assertEquals("A", Fields.canonicalValue(SomeEnum.A));
        assertTrue(String.valueOf(Fields.canonicalValue(new java.util.Date(0L))).startsWith("1970-01-01T"));
    }

    @Test
    void plainObjectsUsePublicFields() {
        assertEquals("{\"name\":\"x\",\"value\":3}", Json.toCompactJson(new Pojo("x", 3)));
        // No public fields: falls back to toString as a JSON string.
        assertEquals("\"hidden\"", Json.toCompactJson(new Hidden()));
    }

    @Test
    void parserHandlesNumbersStringsAndNesting() {
        Object v = Json.parse("{\"i\":42,\"neg\":-7,\"f\":1.5,\"t\":true,\"n\":null,"
                + "\"s\":\"a\\u00e9\\n\",\"arr\":[1,2],\"obj\":{\"k\":\"v\"}}");
        Map<String, Object> map = asMap(v);
        assertEquals(Long.valueOf(42), map.get("i"));
        assertEquals(Long.valueOf(-7), map.get("neg"));
        assertEquals(Double.valueOf(1.5), map.get("f"));
        assertEquals(Boolean.TRUE, map.get("t"));
        assertTrue(map.containsKey("n"));
        assertNull(map.get("n"));
        assertEquals("a\u00e9\n", map.get("s"));
        assertEquals(2, ((List<?>) map.get("arr")).size());
        assertEquals("v", asMap(map.get("obj")).get("k"));
    }

    @Test
    void parserRejectsMalformedInput() {
        assertThrows(Json.JsonException.class, () -> Json.parse("{"));
        assertThrows(Json.JsonException.class, () -> Json.parse("{\"a\":}"));
        assertThrows(Json.JsonException.class, () -> Json.parse("[] extra"));
        assertThrows(Json.JsonException.class, () -> Json.parse("\"unterminated"));
    }

    @Test
    void nonFiniteNumbersBecomeStrings() {
        StringBuilder sb = new StringBuilder();
        Json.appendNumber(sb, Double.NaN);
        assertEquals("\"NaN\"", sb.toString());
        sb.setLength(0);
        Json.appendNumber(sb, Double.POSITIVE_INFINITY);
        assertEquals("\"Infinity\"", sb.toString());
        sb.setLength(0);
        Json.appendNumber(sb, 1.5d);
        assertEquals("1.5", sb.toString());
        sb.setLength(0);
        Json.appendNumber(sb, 42L);
        assertEquals("42", sb.toString());
    }

    @Test
    void appendStringNullBecomesJsonNull() {
        StringBuilder sb = new StringBuilder();
        Json.appendString(sb, null);
        assertEquals("null", sb.toString());
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> asMap(Object o) {
        return (Map<String, Object>) o;
    }

    /** Public fields are serialized. */
    public static final class Pojo {
        public final String name;
        public final int value;

        Pojo(String name, int value) {
            this.name = name;
            this.value = value;
        }
    }

    /** No public fields. */
    public static final class Hidden {
        @Override
        public String toString() {
            return "hidden";
        }
    }

    enum SomeEnum {
        A
    }
}
