package cn.wyeye.golog;

import java.util.Locale;

/**
 * Canonical log level of the goLogs protocol (docs/protocol.md §2.3).
 *
 * <p>The protocol has five levels. Framework levels above them are mapped onto
 * this enum: {@code TRACE -> DEBUG}, {@code CRITICAL/PANIC -> FATAL}.</p>
 */
public enum Level {

    /** DEBUG (10); also the target of {@code TRACE}. */
    DEBUG(10),
    /** INFO (20). */
    INFO(20),
    /** WARN (30). */
    WARN(30),
    /** ERROR (40). */
    ERROR(40),
    /** FATAL (50). */
    FATAL(50);

    private final int code;

    Level(int code) {
        this.code = code;
    }

    /** Numeric severity used for ordering and {@code minLevel} comparisons. */
    public int code() {
        return code;
    }

    /** The exact string sent on the wire ({@code DEBUG} … {@code FATAL}). */
    public String wireName() {
        return name();
    }

    /** True when this level is at least as severe as {@code other}. */
    public boolean isAtLeast(Level other) {
        return other != null && code >= other.code;
    }

    /** True for WARN and above (records that may use the queue reserve). */
    public boolean isWarnOrAbove() {
        return code >= WARN.code;
    }

    /**
     * Parses a protocol/framework level name, case-insensitively.
     * {@code TRACE} maps to {@code DEBUG}, {@code WARN}/{@code WARNING} to
     * {@code WARN}, {@code CRITICAL}/{@code PANIC} to {@code FATAL}.
     *
     * @throws IllegalArgumentException when the name is not a known level
     */
    public static Level parse(String name) {
        String n = normalize(name);
        switch (n) {
            case "TRACE":
            case "DEBUG":
            case "FINE":
            case "FINEST":
                return DEBUG;
            case "INFO":
            case "INFORMATION":
                return INFO;
            case "WARN":
            case "WARNING":
                return WARN;
            case "ERROR":
            case "ERR":
            case "SEVERE":
                return ERROR;
            case "FATAL":
            case "CRITICAL":
            case "PANIC":
                return FATAL;
            default:
                throw new IllegalArgumentException(
                        "invalid level \"" + name + "\" (want DEBUG, INFO, WARN, ERROR or FATAL)");
        }
    }

    /**
     * Maps a logback (or log4j2) level name onto the protocol level, per the
     * conformance vectors ({@code TRACE -> DEBUG}). Unknown names map to
     * {@code INFO}; {@code null} maps to {@code INFO}.
     */
    public static Level fromLogback(String level) {
        return fromFrameworkLevel(level);
    }

    /**
     * Maps a log4j2 level name onto the protocol level, per the conformance
     * vectors ({@code TRACE -> DEBUG}, {@code FATAL -> FATAL}).
     */
    public static Level fromLog4j(String level) {
        return fromFrameworkLevel(level);
    }

    private static Level fromFrameworkLevel(String level) {
        if (level == null) {
            return INFO;
        }
        switch (normalize(level)) {
            case "ALL":
            case "TRACE":
            case "DEBUG":
            case "FINE":
            case "FINER":
            case "FINEST":
                return DEBUG;
            case "INFO":
                return INFO;
            case "WARN":
            case "WARNING":
                return WARN;
            case "ERROR":
            case "SEVERE":
                return ERROR;
            case "FATAL":
            case "CRITICAL":
            case "PANIC":
                return FATAL;
            default:
                return INFO;
        }
    }

    private static String normalize(String s) {
        return s == null ? "" : s.trim().toUpperCase(Locale.ROOT);
    }
}
