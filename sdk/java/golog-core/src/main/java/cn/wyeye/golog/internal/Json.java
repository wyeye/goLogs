package cn.wyeye.golog.internal;

import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.temporal.Temporal;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;

/**
 * Hand-written JSON support: a strict writer (no Jackson/Gson) and a small
 * reader used for Collector responses and by the conformance tests.
 *
 * <p>The writer produces compact JSON, keeps non-ASCII text verbatim (valid
 * UTF-8), escapes control characters and quotes/backslashes, replaces unpaired
 * surrogates with U+FFFD and never emits {@code NaN}/{@code Infinity}
 * (non-finite numbers become strings). Nested values are serialized to compact
 * JSON strings, as required by docs/protocol.md §2.2.</p>
 */
public final class Json {

    private static final char[] HEX = "0123456789abcdef".toCharArray();
    private static final int MAX_DEPTH = 32;

    private Json() {
    }

    /** Appends {@code s} as a JSON string literal. */
    public static void appendString(StringBuilder sb, String s) {
        if (s == null) {
            sb.append("null");
            return;
        }
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                case '\b':
                    sb.append("\\b");
                    break;
                case '\f':
                    sb.append("\\f");
                    break;
                default:
                    if (c < 0x20) {
                        sb.append("\\u00").append(HEX[(c >> 4) & 0xF]).append(HEX[c & 0xF]);
                    } else if (Character.isHighSurrogate(c)) {
                        if (i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1))) {
                            sb.append(c).append(s.charAt(++i));
                        } else {
                            sb.append("\\ufffd");
                        }
                    } else if (Character.isLowSurrogate(c)) {
                        sb.append("\\ufffd");
                    } else {
                        sb.append(c);
                    }
            }
        }
        sb.append('"');
    }

    /** Appends a number; non-finite values are appended as JSON strings. */
    public static void appendNumber(StringBuilder sb, Number n) {
        if (n instanceof Double || n instanceof Float) {
            double d = n.doubleValue();
            if (Double.isNaN(d)) {
                sb.append("\"NaN\"");
            } else if (Double.isInfinite(d)) {
                sb.append(d > 0 ? "\"Infinity\"" : "\"-Infinity\"");
            } else {
                sb.append(n.toString());
            }
            return;
        }
        if (n instanceof BigDecimal) {
            sb.append(((BigDecimal) n).toPlainString());
            return;
        }
        if (n instanceof BigInteger) {
            sb.append(n.toString());
            return;
        }
        sb.append(n.toString());
    }

    /**
     * Serializes an arbitrary value to compact JSON (no spaces). Maps,
     * iterables and arrays become objects/arrays; public fields of plain
     * objects are used, everything else falls back to its string form.
     */
    public static String toCompactJson(Object value) {
        StringBuilder sb = new StringBuilder(64);
        writeValue(sb, value, 0, new IdentityHashMap<Object, Boolean>());
        return sb.toString();
    }

    private static void writeValue(StringBuilder sb, Object v, int depth,
                                   IdentityHashMap<Object, Boolean> seen) {
        if (v == null) {
            sb.append("null");
            return;
        }
        if (v instanceof CharSequence || v instanceof Character) {
            appendString(sb, v.toString());
            return;
        }
        if (v instanceof Boolean) {
            sb.append(((Boolean) v).booleanValue() ? "true" : "false");
            return;
        }
        if (v instanceof Number) {
            appendNumber(sb, (Number) v);
            return;
        }
        if (v instanceof Enum) {
            appendString(sb, ((Enum<?>) v).name());
            return;
        }
        if (v instanceof Optional) {
            Optional<?> opt = (Optional<?>) v;
            if (opt.isPresent()) {
                writeValue(sb, opt.get(), depth, seen);
            } else {
                sb.append("null");
            }
            return;
        }
        if (v instanceof Date) {
            appendString(sb, java.time.Instant.ofEpochMilli(((Date) v).getTime()).toString());
            return;
        }
        if (v instanceof TimeZone) {
            appendString(sb, ((TimeZone) v).getID());
            return;
        }
        if (v instanceof Temporal) {
            appendString(sb, v.toString());
            return;
        }
        if (v instanceof byte[]) {
            appendString(sb, Base64.getEncoder().encodeToString((byte[]) v));
            return;
        }
        if (depth >= MAX_DEPTH) {
            sb.append("null");
            return;
        }
        if (seen.containsKey(v)) {
            sb.append("null");
            return;
        }
        seen.put(v, Boolean.TRUE);
        try {
            if (v instanceof Map) {
                writeMap(sb, (Map<?, ?>) v, depth, seen);
            } else if (v instanceof Iterable) {
                writeIterable(sb, (Iterable<?>) v, depth, seen);
            } else if (v.getClass().isArray()) {
                writeArray(sb, v, depth, seen);
            } else {
                writeObject(sb, v, depth, seen);
            }
        } finally {
            seen.remove(v);
        }
    }

    private static void writeMap(StringBuilder sb, Map<?, ?> map, int depth,
                                 IdentityHashMap<Object, Boolean> seen) {
        sb.append('{');
        boolean first = true;
        for (Map.Entry<?, ?> e : map.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            appendString(sb, String.valueOf(e.getKey()));
            sb.append(':');
            writeValue(sb, e.getValue(), depth + 1, seen);
        }
        sb.append('}');
    }

    private static void writeIterable(StringBuilder sb, Iterable<?> it, int depth,
                                      IdentityHashMap<Object, Boolean> seen) {
        sb.append('[');
        boolean first = true;
        for (Object o : it) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            writeValue(sb, o, depth + 1, seen);
        }
        sb.append(']');
    }

    private static void writeArray(StringBuilder sb, Object array, int depth,
                                   IdentityHashMap<Object, Boolean> seen) {
        sb.append('[');
        int n = Array.getLength(array);
        for (int i = 0; i < n; i++) {
            if (i > 0) {
                sb.append(',');
            }
            writeValue(sb, Array.get(array, i), depth + 1, seen);
        }
        sb.append(']');
    }

    private static void writeObject(StringBuilder sb, Object o, int depth,
                                    IdentityHashMap<Object, Boolean> seen) {
        Field[] fields = o.getClass().getFields();
        List<Field> usable = new ArrayList<Field>();
        for (Field f : fields) {
            if (Modifier.isStatic(f.getModifiers()) || f.isSynthetic()) {
                continue;
            }
            usable.add(f);
        }
        if (usable.isEmpty()) {
            appendString(sb, String.valueOf(o));
            return;
        }
        sb.append('{');
        boolean first = true;
        for (Field f : usable) {
            Object value;
            try {
                value = f.get(o);
            } catch (IllegalAccessException e) {
                continue;
            }
            if (!first) {
                sb.append(',');
            }
            first = false;
            appendString(sb, f.getName());
            sb.append(':');
            writeValue(sb, value, depth + 1, seen);
        }
        sb.append('}');
    }

    /**
     * Parses a JSON document into {@link Map}, {@link List}, {@link String},
     * {@link Long}, {@link Double}, {@link Boolean} or {@code null}.
     *
     * @throws JsonException when the document is malformed
     */
    public static Object parse(String json) {
        if (json == null) {
            throw new JsonException("null JSON document");
        }
        Parser p = new Parser(json);
        Object v = p.parseValue();
        p.skipWhitespace();
        if (!p.atEnd()) {
            throw new JsonException("trailing data at offset " + p.pos);
        }
        return v;
    }

    /** Parses a JSON object and returns it as a string-keyed map. */
    @SuppressWarnings("unchecked")
    public static Map<String, Object> parseObject(String json) {
        Object v = parse(json);
        if (!(v instanceof Map)) {
            throw new JsonException("expected a JSON object");
        }
        return (Map<String, Object>) v;
    }

    /** Thrown for malformed JSON input. */
    public static final class JsonException extends IllegalArgumentException {

        private static final long serialVersionUID = 1L;

        JsonException(String message) {
            super(message);
        }
    }

    private static final class Parser {

        private final String s;
        private int pos;

        Parser(String s) {
            this.s = s;
        }

        boolean atEnd() {
            return pos >= s.length();
        }

        void skipWhitespace() {
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                    pos++;
                } else {
                    break;
                }
            }
        }

        Object parseValue() {
            skipWhitespace();
            if (atEnd()) {
                throw new JsonException("unexpected end of input");
            }
            char c = s.charAt(pos);
            switch (c) {
                case '{':
                    return parseObjectValue();
                case '[':
                    return parseArray();
                case '"':
                    return parseString();
                case 't':
                    expect("true");
                    return Boolean.TRUE;
                case 'f':
                    expect("false");
                    return Boolean.FALSE;
                case 'n':
                    expect("null");
                    return null;
                default:
                    return parseNumber();
            }
        }

        private Map<String, Object> parseObjectValue() {
            Map<String, Object> map = new LinkedHashMap<String, Object>();
            pos++;
            skipWhitespace();
            if (!atEnd() && s.charAt(pos) == '}') {
                pos++;
                return map;
            }
            while (true) {
                skipWhitespace();
                if (atEnd() || s.charAt(pos) != '"') {
                    throw new JsonException("expected a string key at offset " + pos);
                }
                String key = parseString();
                skipWhitespace();
                expectChar(':');
                map.put(key, parseValue());
                skipWhitespace();
                if (atEnd()) {
                    throw new JsonException("unterminated object");
                }
                char c = s.charAt(pos);
                if (c == ',') {
                    pos++;
                    continue;
                }
                if (c == '}') {
                    pos++;
                    return map;
                }
                throw new JsonException("expected ',' or '}' at offset " + pos);
            }
        }

        private List<Object> parseArray() {
            List<Object> list = new ArrayList<Object>();
            pos++;
            skipWhitespace();
            if (!atEnd() && s.charAt(pos) == ']') {
                pos++;
                return list;
            }
            while (true) {
                list.add(parseValue());
                skipWhitespace();
                if (atEnd()) {
                    throw new JsonException("unterminated array");
                }
                char c = s.charAt(pos);
                if (c == ',') {
                    pos++;
                    continue;
                }
                if (c == ']') {
                    pos++;
                    return list;
                }
                throw new JsonException("expected ',' or ']' at offset " + pos);
            }
        }

        private String parseString() {
            expectChar('"');
            StringBuilder sb = new StringBuilder();
            while (true) {
                if (atEnd()) {
                    throw new JsonException("unterminated string");
                }
                char c = s.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c != '\\') {
                    sb.append(c);
                    continue;
                }
                if (atEnd()) {
                    throw new JsonException("unterminated escape");
                }
                char e = s.charAt(pos++);
                switch (e) {
                    case '"':
                    case '\\':
                    case '/':
                        sb.append(e);
                        break;
                    case 'b':
                        sb.append('\b');
                        break;
                    case 'f':
                        sb.append('\f');
                        break;
                    case 'n':
                        sb.append('\n');
                        break;
                    case 'r':
                        sb.append('\r');
                        break;
                    case 't':
                        sb.append('\t');
                        break;
                    case 'u':
                        if (pos + 4 > s.length()) {
                            throw new JsonException("truncated \\u escape");
                        }
                        int cp = 0;
                        for (int i = 0; i < 4; i++) {
                            int d = Character.digit(s.charAt(pos + i), 16);
                            if (d < 0) {
                                throw new JsonException("invalid \\u escape");
                            }
                            cp = cp * 16 + d;
                        }
                        pos += 4;
                        sb.append((char) cp);
                        break;
                    default:
                        throw new JsonException("invalid escape \\" + e);
                }
            }
        }

        private Object parseNumber() {
            int start = pos;
            if (!atEnd() && (s.charAt(pos) == '-' || s.charAt(pos) == '+')) {
                pos++;
            }
            boolean floating = false;
            while (!atEnd()) {
                char c = s.charAt(pos);
                if (c >= '0' && c <= '9') {
                    pos++;
                } else if (c == '.' || c == 'e' || c == 'E' || c == '+' || c == '-') {
                    floating = true;
                    pos++;
                } else {
                    break;
                }
            }
            String token = s.substring(start, pos);
            if (token.isEmpty()) {
                throw new JsonException("expected a value at offset " + start);
            }
            try {
                if (floating) {
                    return Double.valueOf(token);
                }
                try {
                    return Long.valueOf(token);
                } catch (NumberFormatException e) {
                    return Double.valueOf(token);
                }
            } catch (NumberFormatException e) {
                throw new JsonException("invalid number \"" + token + "\"");
            }
        }

        private void expect(String literal) {
            if (!s.startsWith(literal, pos)) {
                throw new JsonException("expected \"" + literal + "\" at offset " + pos);
            }
            pos += literal.length();
        }

        private void expectChar(char c) {
            if (atEnd() || s.charAt(pos) != c) {
                throw new JsonException("expected '" + c + "' at offset " + pos);
            }
            pos++;
        }
    }
}
