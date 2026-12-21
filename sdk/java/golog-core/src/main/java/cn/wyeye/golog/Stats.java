package cn.wyeye.golog;

/**
 * Immutable snapshot of the SDK counters (docs/sdk-design.md §1.8).
 * Obtain one with {@link Golog#stats()}.
 */
public final class Stats {

    /** An all-zero snapshot. */
    public static final Stats EMPTY = new Stats(0, 0, 0, 0, 0, 0, 0, 0, "", 0);

    private final long enqueued;
    private final long droppedQueue;
    private final long droppedRetry;
    private final long droppedRejected;
    private final long sentBatches;
    private final long sentRecords;
    private final long retries;
    private final int queued;
    private final String lastError;
    private final long internalErrors;

    /** Creates a snapshot (backwards-compatible constructor without internal errors). */
    public Stats(long enqueued, long droppedQueue, long droppedRetry, long droppedRejected,
                 long sentBatches, long sentRecords, long retries, int queued, String lastError) {
        this(enqueued, droppedQueue, droppedRetry, droppedRejected, sentBatches,
                sentRecords, retries, queued, lastError, 0L);
    }

    /** Creates a snapshot including SDK internal errors. */
    public Stats(long enqueued, long droppedQueue, long droppedRetry, long droppedRejected,
                 long sentBatches, long sentRecords, long retries, int queued, String lastError,
                 long internalErrors) {
        this.enqueued = enqueued;
        this.droppedQueue = droppedQueue;
        this.droppedRetry = droppedRetry;
        this.droppedRejected = droppedRejected;
        this.sentBatches = sentBatches;
        this.sentRecords = sentRecords;
        this.retries = retries;
        this.queued = queued;
        this.lastError = lastError == null ? "" : lastError;
        this.internalErrors = internalErrors;
    }

    /** Records accepted into the queue. */
    public long enqueued() {
        return enqueued;
    }

    /** Records dropped because the bounded queue was full. */
    public long droppedQueue() {
        return droppedQueue;
    }

    /** Records dropped after exhausting retries, age or on shutdown. */
    public long droppedRetry() {
        return droppedRetry;
    }

    /** Records dropped because the Collector rejected them (400/413/401/403). */
    public long droppedRejected() {
        return droppedRejected;
    }

    /** Successfully delivered batches. */
    public long sentBatches() {
        return sentBatches;
    }

    /** Successfully delivered records (logs and spans). */
    public long sentRecords() {
        return sentRecords;
    }

    /** Scheduled retries. */
    public long retries() {
        return retries;
    }

    /** Records currently waiting in the queue/sender. */
    public int queued() {
        return queued;
    }

    /** Most recent transport error, or {@code ""}. */
    public String lastError() {
        return lastError;
    }

    /** SDK internal failures swallowed on logging/span paths. */
    public long internalErrors() {
        return internalErrors;
    }

    /** Total dropped records (queue + retry + rejected). */
    public long droppedTotal() {
        return droppedQueue + droppedRetry + droppedRejected;
    }

    @Override
    public String toString() {
        return "Stats{enqueued=" + enqueued
                + ", dropped_queue=" + droppedQueue
                + ", dropped_retry=" + droppedRetry
                + ", dropped_rejected=" + droppedRejected
                + ", sent_batches=" + sentBatches
                + ", sent_records=" + sentRecords
                + ", retry_count=" + retries
                + ", queued=" + queued
                + ", internal_errors=" + internalErrors
                + ", last_error=\"" + lastError + "\"}";
    }
}
