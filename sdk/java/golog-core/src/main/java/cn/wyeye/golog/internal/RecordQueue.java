package cn.wyeye.golog.internal;

import java.util.concurrent.ArrayBlockingQueue;

/**
 * Bounded, non-blocking FIFO of encoded records (docs/sdk-design.md §1.3).
 *
 * <p>{@link #offer(Entry, boolean)} never blocks: it takes a short lock
 * inside {@link ArrayBlockingQueue} and returns {@code false} when full.
 * DEBUG/INFO are limited to the nominal capacity; WARN and above may use an
 * additional 10% reserve.</p>
 */
public final class RecordQueue {

    /** Extra capacity percentage available to WARN and above. */
    static final int RESERVE_PERCENT = 10;

    private final ArrayBlockingQueue<Entry> queue;
    private final int limit;

    /** Creates a queue with a nominal capacity of {@code limit} records. */
    public RecordQueue(int limit) {
        this.limit = Math.max(1, limit);
        int reserve = Math.max(1, (this.limit * RESERVE_PERCENT + 99) / 100);
        this.queue = new ArrayBlockingQueue<Entry>(this.limit + reserve);
    }

    /**
     * Offers one entry without blocking.
     *
     * @param allowReserve whether the extra WARN reserve may be used
     * @return true when the entry was accepted
     */
    public boolean offer(Entry e, boolean allowReserve) {
        // The size check and the offer must be atomic, otherwise concurrent
        // DEBUG/INFO records can all observe a free normal slot and spill into
        // the WARN+ reserve.
        synchronized (queue) {
            if (!allowReserve && queue.size() >= limit) {
                return false;
            }
            return queue.offer(e);
        }
    }

    /** Non-blocking removal of the oldest entry. */
    public Entry poll() {
        return queue.poll();
    }

    /** Number of queued entries. */
    public int size() {
        return queue.size();
    }

    /** True when no entry is queued. */
    public boolean isEmpty() {
        return queue.isEmpty();
    }

    /** Nominal capacity (excluding the WARN reserve). */
    public int limit() {
        return limit;
    }

    /** Maximum capacity including the reserve. */
    public int capacity() {
        return queue.size() + queue.remainingCapacity();
    }
}
