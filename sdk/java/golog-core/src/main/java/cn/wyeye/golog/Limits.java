package cn.wyeye.golog;

/**
 * Protocol limits and text helpers (docs/protocol.md §1.1, §2.2, §3).
 *
 * <p>Integrations use this class to truncate caller/logger/thread strings the
 * same way the core does.</p>
 */
public final class Limits {

    /** Protocol version written as {@code v} in every body. */
    public static final int PROTOCOL_VERSION = 1;

    /** Maximum UTF-8 bytes of {@code msg}; longer messages are truncated. */
    public static final int MAX_MSG_BYTES = 32 * 1024;
    /** Maximum UTF-8 bytes of {@code error.stack}. */
    public static final int MAX_STACK_BYTES = 32 * 1024;
    /** Maximum number of entries in {@code fields}/{@code attrs}. */
    public static final int MAX_FIELDS_KEYS = 64;
    /** Maximum length of a field key (characters, per the protocol). */
    public static final int MAX_FIELD_KEY_CHARS = 64;
    /** Maximum serialized size of the {@code fields} object (JSON bytes). */
    public static final int MAX_FIELDS_BYTES = 16 * 1024;
    /** Maximum UTF-8 bytes of a span/log {@code name}. */
    public static final int MAX_NAME_BYTES = 255;
    /** Maximum UTF-8 bytes of {@code status_message}. */
    public static final int MAX_STATUS_MESSAGE_BYTES = 512;
    /** Maximum UTF-8 bytes of {@code caller}. */
    public static final int MAX_CALLER_BYTES = 255;
    /** Maximum UTF-8 bytes of {@code logger}. */
    public static final int MAX_LOGGER_BYTES = 255;
    /** Maximum UTF-8 bytes of {@code thread}. */
    public static final int MAX_THREAD_BYTES = 128;
    /** Maximum UTF-8 bytes of {@code error.type}. */
    public static final int MAX_ERROR_TYPE_BYTES = 255;
    /** Value substituted for masked field values. */
    public static final String MASKED = "***";

    private Limits() {
    }

    /**
     * Truncates {@code s} to at most {@code maxBytes} UTF-8 bytes without
     * splitting a surrogate pair.
     */
    public static String truncateUtf8(String s, int maxBytes) {
        if (s == null || s.isEmpty()) {
            return s;
        }
        int bytes = 0;
        for (int i = 0; i < s.length(); ) {
            int cp = s.codePointAt(i);
            int len = utf8Length(cp);
            if (bytes + len > maxBytes) {
                return s.substring(0, i);
            }
            bytes += len;
            i += Character.charCount(cp);
        }
        return s;
    }

    /** UTF-8 byte length of a single code point. */
    public static int utf8Length(int codePoint) {
        if (codePoint < 0x80) {
            return 1;
        }
        if (codePoint < 0x800) {
            return 2;
        }
        if (codePoint < 0x10000) {
            return 3;
        }
        return 4;
    }

    /** UTF-8 byte length of a string (unpaired surrogates count as 3). */
    public static int utf8Length(String s) {
        if (s == null) {
            return 0;
        }
        int bytes = 0;
        for (int i = 0; i < s.length(); ) {
            int cp = s.codePointAt(i);
            bytes += utf8Length(cp);
            i += Character.charCount(cp);
        }
        return bytes;
    }
}
