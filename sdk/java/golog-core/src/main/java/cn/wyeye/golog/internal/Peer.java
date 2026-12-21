package cn.wyeye.golog.internal;

import java.net.URI;
import java.util.Locale;

/**
 * Downstream peer address helpers for CLIENT spans (docs/protocol.md §3).
 *
 * <p>{@code net.peer.name} is the host only: lowercase, no userinfo, port,
 * path or query, and an IPv6 literal without brackets. {@code net.peer.port}
 * is returned only when the URL names an explicit port.</p>
 */
public final class Peer {

    private Peer() {
    }

    /** Host-only peer name of {@code uri}, or {@code null} when absent. */
    public static String host(URI uri) {
        if (uri == null) {
            return null;
        }
        String host = uri.getHost();
        if (host != null && !host.isEmpty()) {
            return normalizeHost(host);
        }
        String authority = uri.getAuthority();
        if (authority == null || authority.isEmpty()) {
            return null;
        }
        int at = authority.lastIndexOf('@');
        if (at >= 0) {
            authority = authority.substring(at + 1);
        }
        return normalizeHost(stripPort(authority));
    }

    /** Host-only peer name of {@code url}, or {@code null} when absent/invalid. */
    public static String host(String url) {
        return host(uriOf(url));
    }

    /** Explicit port of {@code uri}, or {@code -1} when the URL does not name one. */
    public static int port(URI uri) {
        if (uri == null) {
            return -1;
        }
        int port = uri.getPort();
        if (port > 0) {
            return port;
        }
        String authority = uri.getAuthority();
        if (authority == null) {
            return -1;
        }
        int at = authority.lastIndexOf('@');
        if (at >= 0) {
            authority = authority.substring(at + 1);
        }
        int colon;
        if (authority.startsWith("[")) {
            int end = authority.indexOf(']');
            colon = end >= 0 ? authority.indexOf(':', end) : -1;
        } else {
            colon = authority.lastIndexOf(':');
        }
        if (colon < 0 || colon == authority.length() - 1) {
            return -1;
        }
        String digits = authority.substring(colon + 1);
        for (int i = 0; i < digits.length(); i++) {
            if (digits.charAt(i) < '0' || digits.charAt(i) > '9') {
                return -1;
            }
        }
        try {
            int value = Integer.parseInt(digits);
            return value > 0 && value <= 65535 ? value : -1;
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    /** Explicit port of {@code url}, or {@code -1}. */
    public static int port(String url) {
        return port(uriOf(url));
    }

    /**
     * Path-only {@code http.target} of {@code uri}: the raw path without query
     * string, fragment or userinfo; {@code "/"} when the URI has no path.
     */
    public static String target(URI uri) {
        if (uri == null) {
            return "/";
        }
        String path = uri.getRawPath();
        return path == null || path.isEmpty() ? "/" : path;
    }

    /** Path-only {@code http.target} of {@code url}, or {@code "/"}. */
    public static String target(String url) {
        return target(uriOf(url));
    }

    private static URI uriOf(String url) {
        if (url == null || url.isEmpty()) {
            return null;
        }
        try {
            return URI.create(url);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static String normalizeHost(String host) {
        if (host == null) {
            return null;
        }
        String value = host.trim();
        if (value.length() >= 2 && value.charAt(0) == '[' && value.charAt(value.length() - 1) == ']') {
            value = value.substring(1, value.length() - 1);
        }
        return value.isEmpty() ? null : value.toLowerCase(Locale.ROOT);
    }

    private static String stripPort(String authority) {
        if (authority.startsWith("[")) {
            int end = authority.indexOf(']');
            if (end >= 0) {
                return authority.substring(0, end + 1);
            }
            return authority;
        }
        int colon = authority.lastIndexOf(':');
        return colon >= 0 ? authority.substring(0, colon) : authority;
    }
}
