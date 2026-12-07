package cn.wyeye.golog.spring.boot2;

import cn.wyeye.golog.Golog;
import org.springframework.beans.factory.DisposableBean;

import java.time.Duration;

/**
 * Flushes and closes the goLogs client when the application context shuts down
 * (docs/sdk-design.md §1.5).
 *
 * <p>Spring calls {@link #destroy()} after all singletons were destroyed, so the
 * last log statements of the application are still shipped. The time budget is
 * {@code golog.shutdown-timeout} (5s by default); nothing is thrown when the
 * flush cannot complete within it.</p>
 */
public class GologShutdown implements DisposableBean {

    private final Golog client;
    private final long timeoutMillis;

    /**
     * Creates the shutdown hook bean.
     *
     * @param client        the client to close
     * @param shutdownTimeout time budget, {@code null} means the 5s default
     */
    public GologShutdown(Golog client, Duration shutdownTimeout) {
        this.client = client;
        this.timeoutMillis = shutdownTimeout == null || shutdownTimeout.isNegative()
                ? 5000L
                : shutdownTimeout.toMillis();
    }

    /** Waits until everything queued has been handed to the transport. */
    public boolean flush() {
        try {
            return client.flush(timeoutMillis);
        } catch (Throwable ignored) {
            return false;
        }
    }

    /** Flushes best effort and stops the sender thread. Idempotent. */
    @Override
    public void destroy() {
        try {
            client.close(timeoutMillis);
        } catch (Throwable ignored) {
            // Shutdown must never fail the application context.
        }
    }

    /** The managed client. */
    public Golog client() {
        return client;
    }

    /** The shutdown time budget in milliseconds. */
    public long timeoutMillis() {
        return timeoutMillis;
    }
}
