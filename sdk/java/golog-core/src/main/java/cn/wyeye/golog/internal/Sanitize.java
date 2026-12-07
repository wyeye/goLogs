package cn.wyeye.golog.internal;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Removes credentials that transport exceptions routinely embed in their
 * message (the full request URL, including {@code ?token=...}).
 *
 * <p>Used by {@link cn.wyeye.golog.Span#recordException(Throwable)} before the
 * message becomes {@code error.message}/{@code status_message}: the query string
 * would otherwise be persisted with the span even though the SDK never records
 * {@code http.target} for outbound calls (R3-003). Path-only forms starting with
 * {@code /} are sanitized as well (for example messages from proxy/HTTP
 * clients), while ordinary text such as {@code a/b} is left alone.</p>
 */
public final class Sanitize {

    // Absolute URLs (scheme://...) or path-only strings that start with a single
    // "/" (not embedded in a word and not the "//" of a scheme). The scheme
    // alternative is anchored on a non-scheme-character lookbehind so the engine
    // cannot try (and backtrack over) a scheme match at every offset inside a
    // long run of word characters, which made the scan quadratic.
    private static final Pattern URL = Pattern.compile(
            "(?<![A-Za-z0-9+.\\-])[A-Za-z][A-Za-z0-9+.\\-]*://[^\\s'\"<>]+"
                    + "|(?<![\\w:/])/[^\\s'\"<>]*");

    /**
     * Upper bound on the text handed to {@link #URL}. Span messages are bounded
     * anyway ({@code status_message} 512 bytes, {@code error.message} 32 KiB), and
     * the scan has to stay linear in the input length for pathological
     * exceptions; dropping the tail cannot leak a credential either.
     */
    private static final int MAX_INPUT_CHARS = 8192;

    private Sanitize() {
    }

    /** Returns {@code message} without URL query strings, fragments and userinfo passwords. */
    public static String message(String message) {
        if (message == null || message.isEmpty()) {
            return message;
        }
        if (message.length() > MAX_INPUT_CHARS) {
            message = message.substring(0, MAX_INPUT_CHARS);
        }
        Matcher matcher = URL.matcher(message);
        StringBuffer out = new StringBuffer(message.length());
        while (matcher.find()) {
            matcher.appendReplacement(out, Matcher.quoteReplacement(sanitizeUrl(matcher.group())));
        }
        matcher.appendTail(out);
        return out.toString();
    }

    private static String sanitizeUrl(String raw) {
        String clean = cutAtQueryOrFragment(raw);
        int scheme = clean.indexOf("://");
        if (scheme < 0) {
            return clean;
        }
        int authorityStart = scheme + 3;
        int authorityEnd = clean.length();
        int slash = clean.indexOf('/', authorityStart);
        if (slash >= 0) {
            authorityEnd = slash;
        }
        String authority = clean.substring(authorityStart, authorityEnd);
        int at = authority.lastIndexOf('@');
        if (at < 0) {
            return clean;
        }
        String userinfo = authority.substring(0, at);
        int colon = userinfo.indexOf(':');
        if (colon >= 0) {
            userinfo = userinfo.substring(0, colon);
        }
        return clean.substring(0, authorityStart) + userinfo + authority.substring(at)
                + clean.substring(authorityEnd);
    }

    private static String cutAtQueryOrFragment(String raw) {
        int cut = raw.length();
        int query = raw.indexOf('?');
        if (query >= 0 && query < cut) {
            cut = query;
        }
        int fragment = raw.indexOf('#');
        if (fragment >= 0 && fragment < cut) {
            cut = fragment;
        }
        return raw.substring(0, cut);
    }
}
