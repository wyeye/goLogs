package cn.wyeye.golog.internal;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** One {@code flush()} waiter; completed when the queue has been handed off. */
final class Drain {

    private final CountDownLatch done = new CountDownLatch(1);
    private volatile boolean cancelled;
    /** Sender-owned: true once this drain has had its single forced round. */
    boolean forced;

    void complete() {
        done.countDown();
    }

    /**
     * Marks the drain as abandoned by its {@code flush()} caller (timeout or
     * interrupt). The sender drops it without another forced attempt.
     */
    void cancel() {
        cancelled = true;
        done.countDown();
    }

    boolean isCancelled() {
        return cancelled;
    }

    boolean isDone() {
        return done.getCount() == 0L;
    }

    boolean await(long timeoutMillis) throws InterruptedException {
        return done.await(Math.max(0L, timeoutMillis), TimeUnit.MILLISECONDS);
    }
}
