package cn.wyeye.golog.internal;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * The single background sender: batches queued records, delivers them and owns
 * the bounded retry list (docs/sdk-design.md §1.3–§1.5, docs/protocol.md §4.2).
 *
 * <p>All mutable state except the pipeline counters is confined to this
 * thread, so no locks are needed around batching and retry scheduling.</p>
 */
final class Sender implements Runnable {

    private final Pipeline p;
    private final List<Batch> pending = new ArrayList<Batch>();
    private final Random random = new Random();

    private long pendingBytes;
    private double avgRecordBytes;
    private boolean paused;
    private long pausedUntilNanos;

    Sender(Pipeline p) {
        this.p = p;
    }

    @Override
    public void run() {
        Batch current = null;
        Entry carry = null;
        List<Drain> drains = new ArrayList<Drain>();
        try {
            while (true) {
                boolean closing = p.isClosing();
                long now = System.nanoTime();
                if (!pauseActive(paused, now, pausedUntilNanos)) {
                    paused = false;
                }
                p.drainRequests.drainTo(drains);
                dropCancelled(drains);
                boolean progress = false;

                // 1. Retries. Flush/Close force at most one attempt per batch
                // that was pending when the request arrived; Close keeps going
                // until the deadline because a failed batch is dropped instead
                // of being re-queued.
                if (closing) {
                    while (!pending.isEmpty()) {
                        if (p.pastCloseDeadline()) {
                            break;
                        }
                        dispatch(removeFirst(), now);
                        progress = true;
                        now = System.nanoTime();
                    }
                } else {
                    boolean forceRound = false;
                    for (Drain d : drains) {
                        if (!d.forced) {
                            forceRound = true;
                            break;
                        }
                    }
                    if (forceRound) {
                        // Snapshot the retry list: a batch re-queued by a
                        // failure (or split from a 413) must not be sent again
                        // in the same round, or one flush() during an outage
                        // would exhaust maxRetries for every pending batch.
                        List<Batch> snapshot = new ArrayList<Batch>(pending);
                        for (Batch b : snapshot) {
                            if (removeQueued(b)) {
                                dispatch(b, System.nanoTime());
                                progress = true;
                            }
                        }
                        for (Drain d : drains) {
                            d.forced = true;
                        }
                    }
                    // While a drain request is in flight the normal retry path
                    // stays disabled: its single forced attempt was the only
                    // one it may make, and the caller must not wait for all
                    // retries to succeed.
                    if (drains.isEmpty()) {
                        while (!pending.isEmpty() && now >= pending.get(0).nextAtNanos) {
                            dispatch(removeFirst(), now);
                            progress = true;
                            now = System.nanoTime();
                        }
                    }
                }

                // 2. Accumulate fresh batches unless paused after a 401/403.
                if (closing || !paused) {
                    if (current == null) {
                        Entry e = carry;
                        carry = null;
                        if (e == null) {
                            e = p.logQueue.poll();
                        }
                        if (e == null) {
                            e = p.spanQueue.poll();
                        }
                        if (e != null) {
                            current = newBatch(e, now);
                            progress = true;
                        }
                    }
                    if (current != null) {
                        while (current.count() < p.config.batchMaxRecords() && carry == null) {
                            Entry e = p.pollEntry(current.kind);
                            if (e == null) {
                                break;
                            }
                            // Keep the batch within batch_max_bytes unless a
                            // single record is already larger; the overflow
                            // record seeds the next batch. The limit also
                            // applies during close so shutdown does not create
                            // needless 413 responses.
                            if (current.size + e.size() > p.config.batchMaxBytes()) {
                                carry = e;
                                break;
                            }
                            current.add(e);
                            progress = true;
                        }
                        boolean full = current.count() >= p.config.batchMaxRecords()
                                || current.size >= p.config.batchMaxBytes();
                        boolean deadline = System.nanoTime() - current.createdNanos
                                >= p.config.flushIntervalMillis() * 1_000_000L;
                        if (full || deadline || closing || !drains.isEmpty()) {
                            Batch b = current;
                            current = null;
                            dispatch(b, System.nanoTime());
                            progress = true;
                        }
                    }
                }

                // 3. Answer flush() waiters once everything that was queued at
                // request time has been attempted at least once. Retries do not
                // have to succeed: a flush during an outage returns after one
                // attempt instead of waiting for the backoff schedule.
                if (!drains.isEmpty() && allForced(drains)
                        && current == null && carry == null
                        && p.logQueue.isEmpty() && p.spanQueue.isEmpty()) {
                    completeAll(drains);
                }

                // 4. Shutdown: drain the remainders (failures are dropped, not
                // rescheduled) and exit; honour the close deadline.
                if (closing) {
                    boolean idle = current == null && carry == null
                            && p.logQueue.isEmpty() && p.spanQueue.isEmpty();
                    if (idle && pending.isEmpty()) {
                        completeAll(drains);
                        return;
                    }
                    if (p.pastCloseDeadline()) {
                        if (carry != null) {
                            p.counters.droppedRetry.incrementAndGet();
                            carry = null;
                        }
                        p.abandonQueued();
                        for (Batch b : pending) {
                            p.counters.droppedRetry.addAndGet(b.count());
                        }
                        pending.clear();
                        pendingBytes = 0;
                        completeAll(drains);
                        return;
                    }
                }

                if (progress) {
                    continue;
                }

                // 5. Nothing to do: wait for a record, a drain, Close or the
                // next retry/flush deadline.
                long waitNanos = computeWaitNanos(current);
                if (closing) {
                    waitNanos = Math.min(waitNanos, 20_000_000L);
                }
                try {
                    if (waitNanos == Long.MAX_VALUE) {
                        p.wake.take();
                    } else {
                        long millis = Math.max(1L, waitNanos / 1_000_000L);
                        p.wake.poll(millis, TimeUnit.MILLISECONDS);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        } finally {
            // Never leave flush() callers blocked when the sender exits.
            List<Drain> leftover = new ArrayList<Drain>();
            p.drainRequests.drainTo(leftover);
            for (Drain d : leftover) {
                d.complete();
            }
        }
    }

    /**
     * True while the auth pause is active. An explicit flag is used instead of
     * a zero sentinel because {@link System#nanoTime()} may legitimately be
     * negative.
     */
    static boolean pauseActive(boolean paused, long now, long untilNanos) {
        return paused && now < untilNanos;
    }

    private static void dropCancelled(List<Drain> drains) {
        for (int i = drains.size() - 1; i >= 0; i--) {
            if (drains.get(i).isCancelled()) {
                drains.remove(i);
            }
        }
    }

    private static boolean allForced(List<Drain> drains) {
        for (Drain d : drains) {
            if (!d.forced) {
                return false;
            }
        }
        return true;
    }

    private static void completeAll(List<Drain> drains) {
        for (Drain d : drains) {
            d.complete();
        }
        drains.clear();
    }

    private boolean removeQueued(Batch b) {
        if (pending.remove(b)) {
            pendingBytes -= b.size;
            return true;
        }
        return false;
    }

    private long computeWaitNanos(Batch current) {
        long now = System.nanoTime();
        long wait = Long.MAX_VALUE;
        if (current != null) {
            long deadline = current.createdNanos + p.config.flushIntervalMillis() * 1_000_000L;
            wait = Math.min(wait, deadline - now);
        }
        if (!pending.isEmpty()) {
            wait = Math.min(wait, pending.get(0).nextAtNanos - now);
        }
        if (paused) {
            wait = Math.min(wait, pausedUntilNanos - now);
        }
        return wait;
    }

    private Batch newBatch(Entry e, long now) {
        Batch b = new Batch(e.kind, Ids.newBatchId(), now);
        b.add(e);
        return b;
    }

    private Batch removeFirst() {
        Batch b = pending.remove(0);
        pendingBytes -= b.size;
        return b;
    }

    /** Performs one delivery attempt and applies the protocol status rules. */
    private void dispatch(Batch b, long now) {
        PostResult result;
        try {
            byte[] body = Encoder.encodeBody(b.id, p.resource, b.kind, b.items);
            result = p.transport.post(b.kind, b.id, body);
        } catch (Throwable t) {
            result = PostResult.ioError(String.valueOf(t));
        }
        int n = b.count();
        if (result.ok) {
            p.counters.sentBatches.incrementAndGet();
            p.counters.sentRecords.addAndGet(n);
            if (result.rejected > 0) {
                p.counters.droppedRejected.addAndGet(result.rejected);
                p.setLastError(result.rejected + " record(s) rejected by collector");
            }
            return;
        }
        if (result.status == 400) {
            // Whole batch invalid: drop, never retry.
            p.counters.droppedRejected.addAndGet(n);
            p.setLastError("batch dropped: " + result.describe());
            return;
        }
        if (result.status == 401 || result.status == 403) {
            // Invalid/revoked key or disabled app: drop and slow down.
            p.counters.droppedRejected.addAndGet(n);
            paused = true;
            pausedUntilNanos = now + Tuning.authPauseMillis * 1_000_000L;
            p.setLastError("batch dropped and sender paused: " + result.describe());
            return;
        }
        if (result.status == 413) {
            splitTooLarge(b);
            return;
        }
        if (result.status == 429) {
            long delay = result.retryAfterMillis > 0
                    ? result.retryAfterMillis
                    : Tuning.retryAfterDefaultMillis;
            long cap = Tuning.maxBackoffMillis > 0 ? Tuning.maxBackoffMillis : 30_000L;
            if (delay > cap) {
                delay = cap;
            }
            p.setLastError("rate limited (" + result.describe() + "), retrying in " + delay + "ms");
            scheduleRetry(b, delay);
            return;
        }
        if (result.status == 408 || result.status >= 500 || result.error != null) {
            // Timeouts, 5xx and network errors: exponential backoff.
            p.setLastError("retrying: " + result.describe());
            scheduleRetry(b, 0L);
            return;
        }
        // Other non-retryable 4xx (404, 405, 415, 422, ...): drop and count.
        p.counters.droppedRejected.addAndGet(n);
        p.setLastError("batch dropped: " + result.describe());
    }

    /** Halves an oversized batch; a single record that is too large is dropped. */
    private void splitTooLarge(Batch b) {
        if (b.count() <= 1) {
            p.counters.droppedRejected.addAndGet(b.count());
            p.setLastError("record dropped: too large for the collector");
            return;
        }
        int mid = b.count() / 2;
        long now = System.nanoTime();
        p.counters.retries.incrementAndGet();
        for (int part = 0; part < 2; part++) {
            List<byte[]> slice = part == 0
                    ? b.items.subList(0, mid)
                    : b.items.subList(mid, b.items.size());
            Batch half = new Batch(b.kind, Ids.newBatchId(), b.createdNanos);
            for (byte[] item : slice) {
                half.items.add(item);
                half.size += item.length;
            }
            half.attempts = b.attempts;
            half.nextAtNanos = now;
            pushPending(half);
        }
    }

    /**
     * Re-queues a batch after a delay (0 selects exponential backoff) unless
     * the retry budget or the batch age is exhausted.
     */
    private void scheduleRetry(Batch b, long delayMillis) {
        if (p.isClosing()) {
            // During shutdown a failed batch is given up immediately so that
            // close() cannot hang on a broken collector.
            p.counters.droppedRetry.addAndGet(b.count());
            return;
        }
        b.attempts++;
        if (b.attempts > p.config.maxRetries()) {
            p.counters.droppedRetry.addAndGet(b.count());
            p.setLastError("batch dropped after " + p.config.maxRetries() + " retries");
            return;
        }
        long cap = Tuning.maxBackoffMillis > 0 ? Tuning.maxBackoffMillis : 30_000L;
        if (delayMillis > cap) {
            delayMillis = cap;
        }
        long delayNanos = delayMillis > 0
                ? delayMillis * 1_000_000L
                : backoffNanos(b.attempts);
        long nowNanos = System.nanoTime();
        long maxAgeNanos = p.config.maxRetryAgeMillis() * 1_000_000L;
        long ageNanos = nowNanos - b.createdNanos;
        if (ageNanos < 0L) {
            ageNanos = 0L;
        }
        // Drop when the next attempt itself would be older than max_retry_age
        // (this is what makes a long Retry-After harmless).
        if (ageNanos >= maxAgeNanos || delayNanos > maxAgeNanos - ageNanos) {
            p.counters.droppedRetry.addAndGet(b.count());
            p.setLastError("batch dropped: older than " + p.config.maxRetryAgeMillis() + "ms");
            return;
        }
        b.nextAtNanos = nowNanos + delayNanos;
        p.counters.retries.incrementAndGet();
        pushPending(b);
    }

    /** 200ms × 2^(attempt-1) with ±20% jitter, capped at 30s, at least 1ms. */
    private long backoffNanos(int attempt) {
        long base = Tuning.backoffBaseMillis > 0 ? Tuning.backoffBaseMillis : 200L;
        double nanos = base * 1_000_000d * Math.pow(2d, attempt - 1);
        nanos *= 0.8d + 0.4d * random.nextDouble();
        long cap = (Tuning.maxBackoffMillis > 0 ? Tuning.maxBackoffMillis : 30_000L) * 1_000_000L;
        if (nanos > cap) {
            nanos = cap;
        }
        if (nanos < 1_000_000d) {
            nanos = 1_000_000d;
        }
        return (long) nanos;
    }

    /**
     * Adds a batch to the retry list (sorted by next attempt) and enforces the
     * retry memory budget {@code 2 × queue_size × average record size}; the
     * oldest retry batch is dropped first.
     */
    private void pushPending(Batch b) {
        int index = pending.size();
        while (index > 0 && pending.get(index - 1).nextAtNanos > b.nextAtNanos) {
            index--;
        }
        pending.add(index, b);
        pendingBytes += b.size;
        double perRecord = b.count() == 0 ? 0d : (double) b.size / (double) b.count();
        avgRecordBytes = avgRecordBytes == 0d ? perRecord : avgRecordBytes * 0.8d + perRecord * 0.2d;
        double budget = 2d * p.config.queueSize() * Math.max(avgRecordBytes, 1d);
        if (budget < p.config.batchMaxBytes()) {
            budget = p.config.batchMaxBytes();
        }
        while (pendingBytes > budget && pending.size() > 1) {
            Batch oldest = pending.remove(0);
            pendingBytes -= oldest.size;
            p.counters.droppedRetry.addAndGet(oldest.count());
        }
    }

}
