package cn.wyeye.golog.internal;

import cn.wyeye.golog.GologConfig;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;
import java.util.zip.GZIPOutputStream;

/**
 * HTTP transport on {@link HttpURLConnection} (docs/protocol.md §1).
 *
 * <p>One attempt per call, with connect/read timeouts, keep-alive friendly
 * connection reuse (streams are fully consumed, the connection is not
 * disconnected), gzip bodies and the protocol headers. All failures are
 * reported as {@link PostResult}s; nothing is thrown to the caller.</p>
 */
public final class HttpTransport implements Transport {

    private static final int MAX_RESPONSE_BYTES = 64 * 1024;
    /** Upper bound of the remainder we discard so a connection stays reusable. */
    private static final int MAX_DRAIN_BYTES = 4 * 1024 * 1024;

    private final String endpoint;
    private final String apiKey;
    private final int timeoutMillis;
    private final boolean gzip;

    /** Creates a transport from the SDK configuration. */
    public HttpTransport(GologConfig cfg) {
        this.endpoint = cfg.endpoint();
        this.apiKey = cfg.apiKey();
        long timeout = cfg.timeoutMillis();
        this.timeoutMillis = (int) Math.max(1L, Math.min(Integer.MAX_VALUE, timeout));
        this.gzip = cfg.compress() == cn.wyeye.golog.Compress.GZIP;
    }

    /** Base URL (no trailing slash). */
    public String endpoint() {
        return endpoint;
    }

    @Override
    public PostResult post(EntryKind kind, String batchId, byte[] body) {
        HttpURLConnection conn = null;
        try {
            byte[] payload = gzip ? gzip(body) : body;
            URL url = new URL(endpoint + kind.path());
            conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("POST");
            conn.setConnectTimeout(timeoutMillis);
            conn.setReadTimeout(timeoutMillis);
            conn.setDoOutput(true);
            conn.setUseCaches(false);
            conn.setInstanceFollowRedirects(false);
            conn.setFixedLengthStreamingMode(payload.length);
            conn.setRequestProperty("Authorization", "Bearer " + apiKey);
            conn.setRequestProperty("Content-Type", "application/json; charset=utf-8");
            conn.setRequestProperty("User-Agent", Sdk.ID);
            conn.setRequestProperty("X-Golog-Batch-Id", batchId);
            if (gzip) {
                conn.setRequestProperty("Content-Encoding", "gzip");
            }
            OutputStream out = conn.getOutputStream();
            try {
                out.write(payload);
                out.flush();
            } finally {
                out.close();
            }
            int status = conn.getResponseCode();
            byte[] raw = readBody(conn, status);
            String reasonHeader = conn.getHeaderField("X-Golog-Reason");
            if (status >= 200 && status < 300) {
                return PostResult.ok(status, countRejected(raw));
            }
            long retryAfter = 0L;
            if (status == 429) {
                retryAfter = parseRetryAfter(conn.getHeaderField("Retry-After"));
            }
            String reason = reasonHeader;
            if (reason == null || reason.isEmpty()) {
                reason = errorSummary(raw);
            }
            return PostResult.httpError(status, retryAfter, reason);
        } catch (IOException e) {
            return PostResult.ioError(e.toString());
        } catch (Throwable t) {
            return PostResult.ioError(t.toString());
        }
    }

    private byte[] readBody(HttpURLConnection conn, int status) {
        InputStream in = null;
        try {
            in = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
            if (in == null) {
                return new byte[0];
            }
            return readLimited(in, MAX_RESPONSE_BYTES);
        } catch (IOException e) {
            return new byte[0];
        } finally {
            if (in != null) {
                try {
                    in.close();
                } catch (IOException ignored) {
                    // ignore
                }
            }
        }
    }

    static byte[] readLimited(InputStream in, int limit) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(limit, 4096));
        byte[] buf = new byte[4096];
        int total = 0;
        int n;
        while ((n = in.read(buf)) > 0) {
            int keep = Math.min(n, limit - total);
            if (keep > 0) {
                out.write(buf, 0, keep);
                total += keep;
            }
            if (total >= limit) {
                // The interesting bytes are complete; consume the rest (bounded)
                // so HttpURLConnection can keep the connection alive for the next
                // batch instead of closing it.
                drainRest(in, MAX_DRAIN_BYTES);
                break;
            }
        }
        return out.toByteArray();
    }

    private static void drainRest(InputStream in, int maxBytes) {
        byte[] buf = new byte[4096];
        int drained = 0;
        try {
            int n;
            while (drained < maxBytes && (n = in.read(buf)) > 0) {
                drained += n;
            }
        } catch (IOException ignored) {
            // A failed drain only costs connection reuse.
        }
    }

    private static int countRejected(byte[] raw) {
        if (raw.length == 0) {
            return 0;
        }
        try {
            Map<String, Object> obj = Json.parseObject(new String(raw, Encoder.UTF_8));
            Object rejected = obj.get("rejected");
            if (rejected instanceof List) {
                return ((List<?>) rejected).size();
            }
        } catch (RuntimeException ignored) {
            // A malformed 202 body is not fatal.
        }
        return 0;
    }

    private static String errorSummary(byte[] raw) {
        if (raw.length == 0) {
            return "";
        }
        try {
            Map<String, Object> obj = Json.parseObject(new String(raw, Encoder.UTF_8));
            Object error = obj.get("error");
            if (error instanceof Map) {
                Map<?, ?> e = (Map<?, ?>) error;
                Object code = e.get("code");
                Object message = e.get("message");
                String s = (code == null ? "" : code + " ") + (message == null ? "" : message);
                return s.trim();
            }
        } catch (RuntimeException ignored) {
            // fall through
        }
        return "";
    }

    /**
     * Parses {@code Retry-After} as delta seconds or HTTP date; a missing or
     * malformed value yields 0 (the sender then uses its 1s default).
     */
    static long parseRetryAfter(String value) {
        if (value == null) {
            return 0L;
        }
        String v = value.trim();
        if (v.isEmpty()) {
            return 0L;
        }
        try {
            long seconds = Long.parseLong(v);
            return seconds < 0 ? 0L : seconds * 1000L;
        } catch (NumberFormatException ignored) {
            // try HTTP dates below
        }
        String[] patterns = {
                "EEE, dd MMM yyyy HH:mm:ss zzz",
                "EEEE, dd-MMM-yy HH:mm:ss zzz",
                "EEE MMM d HH:mm:ss yyyy",
        };
        for (String pattern : patterns) {
            try {
                SimpleDateFormat fmt = new SimpleDateFormat(pattern, Locale.US);
                fmt.setTimeZone(TimeZone.getTimeZone("GMT"));
                long at = fmt.parse(v).getTime();
                long delta = at - System.currentTimeMillis();
                return delta < 0 ? 0L : delta;
            } catch (ParseException ignored) {
                // try the next pattern
            }
        }
        return 0L;
    }

    /** Gzip compression of the request body. */
    static byte[] gzip(byte[] body) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(64, body.length / 3));
        GZIPOutputStream gz = new GZIPOutputStream(out, 8192);
        try {
            gz.write(body);
            gz.finish();
        } finally {
            gz.close();
        }
        return out.toByteArray();
    }

    /** Decompresses a gzip body (used by tests and by future features). */
    public static byte[] gunzip(byte[] gzBody) throws IOException {
        java.util.zip.GZIPInputStream in = new java.util.zip.GZIPInputStream(
                new ByteArrayInputStream(gzBody));
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(64, gzBody.length * 4));
        byte[] buf = new byte[4096];
        int n;
        try {
            while ((n = in.read(buf)) > 0) {
                out.write(buf, 0, n);
            }
        } finally {
            in.close();
        }
        return out.toByteArray();
    }
}
