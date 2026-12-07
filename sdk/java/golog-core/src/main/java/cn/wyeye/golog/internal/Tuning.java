package cn.wyeye.golog.internal;

/**
 * Tunables that unit tests override to keep retry/backoff behaviour fast.
 * Not part of the public API: values are process wide and must not be changed
 * by applications.
 */
final class Tuning {

    /** First retry backoff (doubles per attempt); protocol default 200ms. */
    static volatile long backoffBaseMillis = 200L;
    /** Caps the exponential backoff; protocol default 30s. */
    static volatile long maxBackoffMillis = 30_000L;
    /** How long the sender pauses after 401/403; protocol default 30s. */
    static volatile long authPauseMillis = 30_000L;
    /** Fallback for a 429 without {@code Retry-After}; default 1s. */
    static volatile long retryAfterDefaultMillis = 1_000L;
    /** Self-monitoring summary period; default 60s. */
    static volatile long monitorIntervalMillis = 60_000L;
    /** Optional transport override (tests); {@code null} uses HTTP. */
    static volatile TransportFactory transportFactory;

    private Tuning() {
    }

    /** Restores production defaults. */
    static void reset() {
        backoffBaseMillis = 200L;
        maxBackoffMillis = 30_000L;
        authPauseMillis = 30_000L;
        retryAfterDefaultMillis = 1_000L;
        monitorIntervalMillis = 60_000L;
        transportFactory = null;
    }

    /** Creates a transport for a pipeline (tests replace the HTTP transport). */
    interface TransportFactory {
        Transport create(cn.wyeye.golog.GologConfig config, Resource resource);
    }
}
