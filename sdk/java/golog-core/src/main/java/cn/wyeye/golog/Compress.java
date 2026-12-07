package cn.wyeye.golog;

import java.util.Locale;

/** Request body encoding (docs/sdk-design.md §1.2). */
public enum Compress {

    /** Gzip the request body and set {@code Content-Encoding: gzip}. */
    GZIP("gzip"),
    /** Send plain JSON. */
    NONE("none");

    private final String value;

    Compress(String value) {
        this.value = value;
    }

    /** Configuration/header value. */
    public String value() {
        return value;
    }

    /**
     * Parses {@code gzip} or {@code none} (case-insensitive).
     *
     * @throws IllegalArgumentException for any other value
     */
    public static Compress parse(String s) {
        String v = s == null ? "" : s.trim().toLowerCase(Locale.ROOT);
        if ("gzip".equals(v)) {
            return GZIP;
        }
        if ("none".equals(v)) {
            return NONE;
        }
        throw new IllegalArgumentException("invalid compress \"" + s + "\" (want gzip or none)");
    }
}
