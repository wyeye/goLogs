package cn.wyeye.golog.internal;

/** Outcome of one delivery attempt (docs/protocol.md §4). */
public final class PostResult {

    /** HTTP status, or {@code 0} for an I/O error. */
    public final int status;
    /** True for any 2xx response. */
    public final boolean ok;
    /** Parsed {@code Retry-After} for 429 responses (0 when absent). */
    public final long retryAfterMillis;
    /** {@code X-Golog-Reason} or the error body summary. */
    public final String reason;
    /** Number of records listed in a 202 {@code rejected[]} array. */
    public final int rejected;
    /** I/O error description, or {@code null}. */
    public final String error;

    private PostResult(int status, boolean ok, long retryAfterMillis, String reason,
                       int rejected, String error) {
        this.status = status;
        this.ok = ok;
        this.retryAfterMillis = retryAfterMillis;
        this.reason = reason == null ? "" : reason;
        this.rejected = rejected;
        this.error = error;
    }

    /** A successful (2xx) response. */
    public static PostResult ok(int status, int rejected) {
        return new PostResult(status, true, 0L, "", rejected, null);
    }

    /** A non-2xx response. */
    public static PostResult httpError(int status, long retryAfterMillis, String reason) {
        return new PostResult(status, false, retryAfterMillis, reason, 0, null);
    }

    /** A network/timeout error (no HTTP status). */
    public static PostResult ioError(String error) {
        return new PostResult(0, false, 0L, "", 0, error);
    }

    /** True when the batch must be retried (408, 429, 5xx or I/O error). */
    public boolean isRetryable() {
        return error != null || status == 408 || status == 429 || status >= 500;
    }

    /** Human readable description for {@code stats.lastError}. */
    public String describe() {
        if (error != null) {
            return error;
        }
        if (!reason.isEmpty()) {
            return "HTTP " + status + ": " + reason;
        }
        return "HTTP " + status;
    }
}
