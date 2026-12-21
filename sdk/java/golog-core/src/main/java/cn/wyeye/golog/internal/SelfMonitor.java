package cn.wyeye.golog.internal;

import cn.wyeye.golog.Stats;

import java.util.concurrent.TimeUnit;

/**
 * Self-monitoring: writes at most one summary line to {@code System.err} per
 * period (docs/sdk-design.md §1.3, §1.8). A separate stream is used so a broken
 * Collector cannot create a logging loop.
 */
final class SelfMonitor implements Runnable {

    private final Pipeline pipeline;
    private long lastReportNanos;
    private long lastDropped = -1L;
    private long lastInternalErrors = -1L;
    private String lastError = "";

    SelfMonitor(Pipeline pipeline) {
        this.pipeline = pipeline;
    }

    @Override
    public void run() {
        while (!pipeline.isClosing()) {
            try {
                if (pipeline.monitorStop.await(Tuning.monitorIntervalMillis, TimeUnit.MILLISECONDS)) {
                    return;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            report(false);
        }
    }

    /**
     * Emits a summary line when something changed since the previous report.
     *
     * @param force bypasses the rate limit (used by tests)
     * @return true when a line was written
     */
    boolean report(boolean force) {
        long now = System.nanoTime();
        long intervalNanos = Math.max(0L, Tuning.monitorIntervalMillis) * 1_000_000L;
        if (!force && lastReportNanos != 0L && now - lastReportNanos < intervalNanos) {
            return false;
        }
        Stats s = pipeline.stats();
        long dropped = s.droppedTotal();
        boolean changed = lastDropped < 0 || dropped > lastDropped
                || s.internalErrors() > lastInternalErrors
                || !s.lastError().equals(lastError);
        if (!changed && !force) {
            return false;
        }
        lastDropped = dropped;
        lastInternalErrors = s.internalErrors();
        lastError = s.lastError();
        lastReportNanos = now;
        System.err.println("golog: self-monitor enqueued=" + s.enqueued()
                + " dropped_queue=" + s.droppedQueue()
                + " dropped_retry=" + s.droppedRetry()
                + " dropped_rejected=" + s.droppedRejected()
                + " internal_errors=" + s.internalErrors()
                + " sent_batches=" + s.sentBatches()
                + " sent_records=" + s.sentRecords()
                + " retry_count=" + s.retries()
                + " queued=" + s.queued()
                + " last_error=\"" + s.lastError() + '"');
        return true;
    }
}
