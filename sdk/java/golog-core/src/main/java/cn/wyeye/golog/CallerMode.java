package cn.wyeye.golog;

import java.util.Locale;

/**
 * Whether the {@code caller} field is captured (docs/sdk-design.md §1.7).
 * Capturing a caller is comparatively expensive, so the default only does it
 * for WARN and above.
 */
public enum CallerMode {

    /** Capture for WARN and above (default). */
    AUTO,
    /** Capture for every record. */
    ALWAYS,
    /** Never capture. */
    NEVER;

    /**
     * Parses {@code auto}, {@code always}, {@code never} plus the boolean
     * spellings {@code true}/{@code 1} and {@code false}/{@code 0}/{@code off}.
     *
     * @throws IllegalArgumentException for unknown values
     */
    public static CallerMode parse(String s) {
        String v = s == null ? "" : s.trim().toLowerCase(Locale.ROOT);
        switch (v) {
            case "auto":
            case "":
                return AUTO;
            case "always":
            case "true":
            case "1":
            case "on":
                return ALWAYS;
            case "never":
            case "false":
            case "0":
            case "off":
                return NEVER;
            default:
                throw new IllegalArgumentException(
                        "invalid captureCaller \"" + s + "\" (want auto, always or never)");
        }
    }

    /** True when a record of {@code level} should carry a caller. */
    public boolean captures(Level level) {
        switch (this) {
            case ALWAYS:
                return true;
            case NEVER:
                return false;
            default:
                return level != null && level.isWarnOrAbove();
        }
    }
}
