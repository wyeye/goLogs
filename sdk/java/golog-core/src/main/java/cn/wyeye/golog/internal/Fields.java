package cn.wyeye.golog.internal;

import cn.wyeye.golog.Limits;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.temporal.Temporal;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Canonicalizes, masks and limits {@code fields}/{@code attrs}
 * (docs/protocol.md §1.1, §2.2).
 *
 * <ul>
 *   <li>scalar values keep their JSON type ({@code String}, number, boolean,
 *       {@code null});</li>
 *   <li>nested maps/collections/arrays and plain objects become compact JSON
 *       strings;</li>
 *   <li>keys matching a mask key (case-insensitive, exact or dotted suffix)
 *       get the value {@code ***};</li>
 *   <li>keys longer than 64 chars are dropped, at most 64 entries and at most
 *       16 KiB serialized are kept, in insertion order.</li>
 * </ul>
 */
public final class Fields {

    private Fields() {
    }

    /**
     * Converts an arbitrary value into a canonical protocol field value.
     */
    public static Object canonicalValue(Object v) {
        if (v == null || v instanceof String || v instanceof Boolean) {
            return v;
        }
        if (v instanceof Number) {
            if (v instanceof Byte || v instanceof Short || v instanceof Integer || v instanceof Long) {
                return ((Number) v).longValue();
            }
            if (v instanceof AtomicInteger || v instanceof AtomicLong) {
                return ((Number) v).longValue();
            }
            if (v instanceof Float) {
                return ((Float) v).doubleValue();
            }
            if (v instanceof Double || v instanceof BigDecimal || v instanceof BigInteger) {
                return v;
            }
            return ((Number) v).longValue();
        }
        if (v instanceof Character) {
            return v.toString();
        }
        if (v instanceof Enum) {
            return ((Enum<?>) v).name();
        }
        if (v instanceof Date) {
            return java.time.Instant.ofEpochMilli(((Date) v).getTime()).toString();
        }
        if (v instanceof TimeZone) {
            return ((TimeZone) v).getID();
        }
        if (v instanceof Temporal) {
            return v.toString();
        }
        if (v instanceof Throwable) {
            return v.toString();
        }
        if (v instanceof byte[]) {
            return Base64.getEncoder().encodeToString((byte[]) v);
        }
        if (v instanceof Optional) {
            Optional<?> opt = (Optional<?>) v;
            return opt.isPresent() ? canonicalValue(opt.get()) : null;
        }
        if (v instanceof Map || v instanceof Iterable || v.getClass().isArray()) {
            return Json.toCompactJson(v);
        }
        if (v instanceof CharSequence) {
            return v.toString();
        }
        return Json.toCompactJson(v);
    }

    /**
     * Builds the final field list: canonicalized, masked and limited.
     *
     * @param raw      raw key/value pairs in insertion order (may be {@code null})
     * @param maskKeys field names to mask; {@code null}/empty disables masking
     */
    public static List<Field> build(Map<String, ?> raw, List<String> maskKeys) {
        List<Field> out = new ArrayList<Field>();
        if (raw == null || raw.isEmpty()) {
            return out;
        }
        int total = 0;
        for (Map.Entry<String, ?> entry : raw.entrySet()) {
            String key = entry.getKey();
            if (key == null || key.isEmpty()) {
                continue;
            }
            if (key.length() > Limits.MAX_FIELD_KEY_CHARS) {
                continue;
            }
            // Mask before canonicalizing so a masked value never reaches
            // toString()/JSON serialization (and cannot leak through it).
            Object value = isMasked(key, maskKeys)
                    ? Limits.MASKED : canonicalValue(entry.getValue());
            int size = encodedSize(key, value);
            if (out.size() >= Limits.MAX_FIELDS_KEYS) {
                break;
            }
            if (total + size > Limits.MAX_FIELDS_BYTES) {
                break;
            }
            total += size;
            out.add(new Field(key, value));
        }
        return out;
    }

    /** True when {@code key} matches a mask key (case-insensitive, dotted suffix). */
    public static boolean isMasked(String key, List<String> maskKeys) {
        if (key == null || maskKeys == null || maskKeys.isEmpty()) {
            return false;
        }
        String lower = key.toLowerCase(Locale.ROOT);
        for (String mask : maskKeys) {
            if (mask == null) {
                continue;
            }
            String m = mask.trim().toLowerCase(Locale.ROOT);
            if (m.isEmpty()) {
                continue;
            }
            if (lower.equals(m) || lower.endsWith("." + m)) {
                return true;
            }
        }
        return false;
    }

    /** Serialized JSON size (+1 for the separating comma) of one field. */
    public static int encodedSize(String key, Object value) {
        StringBuilder sb = new StringBuilder(64);
        Encoder.appendKeyValue(sb, key, value);
        return Limits.utf8Length(sb.toString()) + 1;
    }

}
