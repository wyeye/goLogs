package cn.wyeye.golog.internal;

/**
 * One resolved {@code fields}/{@code attrs} entry. The value is already
 * canonical: a protocol scalar ({@code String}, {@code Boolean}, {@code Number},
 * {@code null}) or a compact JSON string for nested values.
 */
public final class Field {

    private final String key;
    private final Object value;

    /** Creates a field. */
    public Field(String key, Object value) {
        this.key = key;
        this.value = value;
    }

    /** Field key. */
    public String key() {
        return key;
    }

    /** Canonical field value. */
    public Object value() {
        return value;
    }

    @Override
    public String toString() {
        return key + '=' + value;
    }
}
