package cn.wyeye.golog.servlet.jakarta;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

/**
 * Simple ant-style path matcher used to keep static resources and health
 * probes out of tracing (docs/sdk-design.md §3).
 *
 * <p>Supported pattern forms:</p>
 * <ul>
 *   <li>exact match: {@code /favicon.ico}, {@code /api/v1/health}</li>
 *   <li>suffix match: {@code *.css}, {@code *.map}</li>
 *   <li>prefix match: {@code /actuator/**} (matches {@code /actuator} and
 *       everything below it)</li>
 *   <li>single path segments with a {@code *} wildcard: {@code /static/*.js}</li>
 * </ul>
 *
 * <p>Matching never throws; blank/duplicate patterns are ignored. A leading
 * slash is optional in patterns, and the path is matched both with and without
 * a leading slash, so {@code actuator/**} and {@code /actuator/**} behave the
 * same.</p>
 */
public final class ExcludeMatcher {

    private final List<String> patterns;

    /**
     * Creates a matcher from patterns.
     *
     * @param patterns the patterns; {@code null} entries and blanks are ignored
     */
    private ExcludeMatcher(Collection<String> patterns) {
        List<String> cleaned = new ArrayList<String>();
        if (patterns != null) {
            for (String pattern : patterns) {
                if (pattern == null) {
                    continue;
                }
                for (String part : pattern.split(",")) {
                    String trimmed = part.trim();
                    if (!trimmed.isEmpty() && !cleaned.contains(trimmed)) {
                        cleaned.add(trimmed);
                    }
                }
            }
        }
        this.patterns = Collections.unmodifiableList(cleaned);
    }

    /** Creates a matcher from the given patterns. */
    public static ExcludeMatcher of(String... patterns) {
        return new ExcludeMatcher(patterns == null ? null : Arrays.asList(patterns));
    }

    /** Creates a matcher from the given patterns (a comma separated value is split too). */
    public static ExcludeMatcher of(Collection<String> patterns) {
        return new ExcludeMatcher(patterns);
    }

    /** An empty matcher that never matches. */
    public static ExcludeMatcher empty() {
        return new ExcludeMatcher(null);
    }

    /** The configured patterns (unmodifiable). */
    public List<String> patterns() {
        return patterns;
    }

    /** True when no pattern is configured. */
    public boolean isEmpty() {
        return patterns.isEmpty();
    }

    /**
     * True when {@code path} matches one of the configured patterns.
     *
     * @param path the request path (query string already removed)
     */
    public boolean matches(String path) {
        if (path == null || path.isEmpty() || patterns.isEmpty()) {
            return false;
        }
        String withSlash = path.startsWith("/") ? path : "/" + path;
        String withoutSlash = path.startsWith("/") ? path.substring(1) : path;
        for (String pattern : patterns) {
            try {
                if (matchesOne(pattern, withSlash, withoutSlash)) {
                    return true;
                }
            } catch (RuntimeException ignored) {
                // A broken pattern must never break request handling.
            }
        }
        return false;
    }

    private boolean matchesOne(String pattern, String withSlash, String withoutSlash) {
        if (pattern.endsWith("/**")) {
            String prefix = pattern.substring(0, pattern.length() - 3);
            if (prefix.startsWith("/")) {
                prefix = prefix.substring(1);
            }
            return withoutSlash.equals(prefix) || withoutSlash.startsWith(prefix + "/");
        }
        if (pattern.startsWith("*.") || pattern.startsWith("/*.")) {
            String suffix = pattern.substring(pattern.indexOf('*') + 1);
            return withSlash.endsWith(suffix);
        }
        String normalized = pattern.startsWith("/") ? pattern.substring(1) : pattern;
        return withoutSlash.equals(normalized) || segmentMatch(normalized, withoutSlash);
    }

    /** Matches {@code *} within single path segments. */
    private boolean segmentMatch(String pattern, String path) {
        String[] patternSegments = pattern.split("/", -1);
        String[] pathSegments = path.split("/", -1);
        if (patternSegments.length != pathSegments.length) {
            return false;
        }
        for (int i = 0; i < patternSegments.length; i++) {
            if (!segmentEquals(patternSegments[i], pathSegments[i])) {
                return false;
            }
        }
        return true;
    }

    private boolean segmentEquals(String pattern, String value) {
        if (pattern.equals("*")) {
            return true;
        }
        int star = pattern.indexOf('*');
        if (star < 0) {
            return pattern.equals(value);
        }
        String head = pattern.substring(0, star);
        String tail = pattern.substring(star + 1);
        return value.length() >= head.length() + tail.length()
                && value.startsWith(head) && value.endsWith(tail);
    }

    @Override
    public String toString() {
        return "ExcludeMatcher" + patterns;
    }
}
