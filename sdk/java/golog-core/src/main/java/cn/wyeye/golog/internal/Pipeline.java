package cn.wyeye.golog.internal;

import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.LogEvent;
import cn.wyeye.golog.Stats;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.TraceContextHolder;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The SDK pipeline: bounded queues, one daemon sender thread, batching,
 * retries, HTTP transport and counters (docs/sdk-design.md §1.3–§1.5).
 *
 * <p>Enqueueing never blocks and never throws; delivery errors are recorded in
 * the counters and the rate limited self-monitor.</p>
 */
public final class Pipeline implements SpanSink {

    private static final Object WAKE_TOKEN = new Object();

    final GologConfig config;
    final Resource resource;
    final RecordQueue logQueue;
    final RecordQueue spanQueue;
    final LinkedBlockingQueue<Drain> drainRequests = new LinkedBlockingQueue<Drain>();
    final BlockingQueue<Object> wake = new ArrayBlockingQueue<Object>(1);
    final Counters counters = new Counters();
    final Transport transport;
    final CountDownLatch monitorStop = new CountDownLatch(1);

    private final AtomicBoolean closing = new AtomicBoolean();
    private final AtomicLong closeDeadlineNanos = new AtomicLong();
    private final Thread senderThread;
    private final Thread monitorThread;
    private volatile String lastError = "";

    private Pipeline(GologConfig config) {
        this.config = config;
        this.resource = new Resource(config.service(), config.instance(), config.version(),
                config.env(), config.host(), Sdk.LANG, Sdk.ID);
        this.logQueue = new RecordQueue(config.queueSize());
        this.spanQueue = new RecordQueue(config.queueSize());
        Tuning.TransportFactory factory = Tuning.transportFactory;
        this.transport = factory != null ? factory.create(config, resource) : new HttpTransport(config);
        this.senderThread = new Thread(new Sender(this), "golog-sender");
        this.monitorThread = new Thread(new SelfMonitor(this), "golog-monitor");
    }

    /**
     * Creates a pipeline. When {@link GologConfig#enabled()} is false no
     * threads are started and every record is ignored.
     */
    public static Pipeline start(GologConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config is required");
        }
        Pipeline p = new Pipeline(config);
        p.startThreads();
        return p;
    }

    private void startThreads() {
        if (!config.enabled()) {
            return;
        }
        senderThread.setDaemon(true);
        senderThread.start();
        if (Tuning.monitorIntervalMillis > 0) {
            monitorThread.setDaemon(true);
            monitorThread.start();
        }
    }

    /** Module configuration. */
    public GologConfig config() {
        return config;
    }

    /** Per-batch resource block. */
    public Resource resource() {
        return resource;
    }

    /** True while records are accepted. */
    public boolean accepting() {
        return config.enabled() && !closing.get();
    }

    /** True after {@link #close(long)} started. */
    public boolean isClosing() {
        return closing.get();
    }

    /** True when the close deadline has passed. */
    boolean pastCloseDeadline() {
        long deadline = closeDeadlineNanos.get();
        return deadline != 0L && System.nanoTime() >= deadline;
    }

    /** Wakes the sender thread (never blocks). */
    void signal() {
        wake.offer(WAKE_TOKEN);
    }

    /** Removes the oldest queued entry of the given kind. */
    Entry pollEntry(EntryKind kind) {
        return kind == EntryKind.SPAN ? spanQueue.poll() : logQueue.poll();
    }

    /** Counts everything still queued as dropped (used when Close runs out of time). */
    void abandonQueued() {
        while (logQueue.poll() != null) {
            noteDroppedRetry(1L);
        }
        while (spanQueue.poll() != null) {
            noteDroppedRetry(1L);
        }
    }

    /** Records queue-full drops and queues them for the next WARN+ marker. */
    void noteDroppedQueue(long count) {
        if (count <= 0L) {
            return;
        }
        counters.droppedQueue.addAndGet(count);
        counters.pendingDropReport.addAndGet(count);
    }

    /** Records retry/budget/shutdown drops and the WARN+ marker. */
    void noteDroppedRetry(long count) {
        if (count <= 0L) {
            return;
        }
        counters.droppedRetry.addAndGet(count);
        counters.pendingDropReport.addAndGet(count);
    }

    /** Records rejected/4xx drops and the WARN+ marker. */
    void noteDroppedRejected(long count) {
        if (count <= 0L) {
            return;
        }
        counters.droppedRejected.addAndGet(count);
        counters.pendingDropReport.addAndGet(count);
    }

    /** Records the most recent transport error. */
    void setLastError(String message) {
        this.lastError = message == null ? "" : message;
    }

    /** Most recent transport error. */
    public String lastError() {
        return lastError;
    }

    /**
     * Submits one log event: level filter, canonicalization/masking/limits,
     * encoding and a non-blocking enqueue.
     *
     * @return true when the record was queued
     */
    public boolean log(LogEvent event) {
        if (event == null || !accepting()) {
            return false;
        }
        Level level = event.level() == null ? Level.INFO : event.level();
        if (!level.isAtLeast(config.minLevel())) {
            return false;
        }
        long pendingDrops = 0L;
        if (level.isWarnOrAbove()) {
            pendingDrops = counters.pendingDropReport.getAndSet(0L);
        }
        Long dropped = pendingDrops > 0L ? Long.valueOf(pendingDrops) : null;
        try {
            WireLog wire = toWire(event, level, dropped);
            byte[] data = Encoder.encodeLog(wire);
            boolean accepted = offer(EntryKind.LOG, level, data);
            if (!accepted && dropped != null) {
                counters.pendingDropReport.addAndGet(pendingDrops);
            }
            return accepted;
        } catch (Throwable t) {
            counters.internalErrors.incrementAndGet();
            setLastError("log event dropped: " + t);
            if (dropped != null) {
                counters.pendingDropReport.addAndGet(pendingDrops);
            }
            return false;
        }
    }

    private WireLog toWire(LogEvent e, Level level, Long dropped) {
        WireLog w = new WireLog();
        w.tsUs = e.tsUs() > 0L ? e.tsUs() : System.currentTimeMillis() * 1000L;
        w.level = level;
        w.msg = e.message() == null ? "" : e.message();
        w.traceId = validTraceId(e.traceId());
        w.spanId = w.traceId == null ? null : validSpanId(e.spanId());
        TraceContext current = TraceContextHolder.current();
        if (current != null) {
            if (w.traceId == null) {
                w.traceId = current.traceId();
                w.spanId = current.spanId();
            } else if (w.spanId == null && current.traceId().equals(w.traceId)) {
                w.spanId = current.spanId();
            }
        }
        w.logger = e.logger();
        w.thread = e.thread();
        w.caller = e.caller();
        Map<String, Object> raw = new LinkedHashMap<String, Object>();
        // The drop marker is inserted before user fields so the 64-field limit
        // can never squeeze it out; a user "dropped" field is not allowed to
        // replace the SDK marker.
        if (dropped != null) {
            raw.put("dropped", dropped);
        }
        if (!e.fields().isEmpty()) {
            for (Map.Entry<String, Object> entry : e.fields().entrySet()) {
                if (dropped != null && "dropped".equals(entry.getKey())) {
                    continue;
                }
                raw.put(entry.getKey(), entry.getValue());
            }
        }
        w.fields = Fields.build(raw, config.maskKeys());
        w.error = e.error() == null || e.error().isEmpty() ? null : e.error();
        return w;
    }

    private static String validTraceId(String id) {
        String normalized = Ids.normalizeHex(id, 32);
        return TraceContext.isValidTraceId(normalized) ? normalized : null;
    }

    private static String validSpanId(String id) {
        String normalized = Ids.normalizeHex(id, 16);
        return TraceContext.isValidSpanId(normalized) ? normalized : null;
    }

    /** Non-blocking enqueue of one encoded record. */
    boolean offer(EntryKind kind, Level level, byte[] data) {
        RecordQueue queue = kind == EntryKind.SPAN ? spanQueue : logQueue;
        boolean allowReserve = level != null && level.isWarnOrAbove();
        if (!queue.offer(new Entry(kind, level, data), allowReserve)) {
            noteDroppedQueue(1L);
            return false;
        }
        counters.enqueued.incrementAndGet();
        signal();
        return true;
    }

    @Override
    public void submitSpan(WireSpan span, Level level) {
        if (span == null || !accepting()) {
            return;
        }
        try {
            offer(EntryKind.SPAN, level, Encoder.encodeSpan(span));
        } catch (Throwable t) {
            counters.internalErrors.incrementAndGet();
            setLastError("span dropped: " + t);
        }
    }

    @Override
    public double traceSampleRatio() {
        return config.traceSampleRatio();
    }

    @Override
    public boolean alwaysReportErrorSpans() {
        return config.alwaysReportErrorSpans();
    }

    @Override
    public List<String> maskKeys() {
        return config.maskKeys();
    }

    /**
     * Waits until everything queued has been handed to the transport.
     *
     * @param timeoutMillis wait budget; {@code <= 0} waits without limit
     * @return true when the queue was drained within the budget
     */
    public boolean flush(long timeoutMillis) {
        if (!config.enabled()) {
            return true;
        }
        if (closing.get()) {
            return !senderThread.isAlive();
        }
        Drain drain = new Drain();
        drainRequests.add(drain);
        signal();
        // Close (or an interrupt) may have stopped the sender between the
        // closing check above and the add; nobody would ever complete the
        // drain then, so check again instead of waiting forever.
        if (closing.get() || !senderThread.isAlive()) {
            drain.cancel();
            return !senderThread.isAlive();
        }
        long timeoutNanos = timeoutMillis <= 0L ? Long.MAX_VALUE : timeoutMillis * 1_000_000L;
        long deadline = timeoutNanos == Long.MAX_VALUE
                ? Long.MAX_VALUE : System.nanoTime() + timeoutNanos;
        try {
            // Wait in bounded slices and re-check the sender: a thread that
            // exits without seeing the drain must never hang flush().
            while (true) {
                long sliceMillis = 50L;
                if (deadline != Long.MAX_VALUE) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0L) {
                        if (drain.isDone()) {
                            return true;
                        }
                        drain.cancel();
                        return !senderThread.isAlive();
                    }
                    sliceMillis = Math.min(sliceMillis,
                            Math.max(1L, remaining / 1_000_000L));
                }
                if (drain.await(sliceMillis)) {
                    return true;
                }
                if (closing.get() || !senderThread.isAlive()) {
                    drain.cancel();
                    return !senderThread.isAlive();
                }
            }
        } catch (InterruptedException e) {
            drain.cancel();
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * Stops accepting records, drains the queue best-effort and shuts the
     * sender down. Idempotent and safe to call concurrently.
     *
     * @param timeoutMillis time budget; {@code <= 0} waits until the sender
     *                      finishes (bounded by the retry policy)
     * @return true when the sender stopped in time
     */
    public boolean close(long timeoutMillis) {
        if (!config.enabled()) {
            return true;
        }
        if (closing.compareAndSet(false, true)) {
            if (timeoutMillis > 0L) {
                closeDeadlineNanos.set(System.nanoTime() + timeoutMillis * 1_000_000L);
            }
            signal();
        }
        monitorStop.countDown();
        Thread sender = senderThread;
        if (sender == null || !sender.isAlive()) {
            return true;
        }
        try {
            if (timeoutMillis > 0L) {
                sender.join(Math.max(1L, timeoutMillis));
            } else {
                sender.join();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        return !sender.isAlive();
    }

    /** Current counter snapshot. */
    public Stats stats() {
        return new Stats(
                counters.enqueued.get(),
                counters.droppedQueue.get(),
                counters.droppedRetry.get(),
                counters.droppedRejected.get(),
                counters.sentBatches.get(),
                counters.sentRecords.get(),
                counters.retries.get(),
                logQueue.size() + spanQueue.size(),
                lastError,
                counters.internalErrors.get());
    }

    /** SDK counters; all fields are atomic. */
    static final class Counters {

        final AtomicLong enqueued = new AtomicLong();
        final AtomicLong droppedQueue = new AtomicLong();
        final AtomicLong droppedRetry = new AtomicLong();
        final AtomicLong droppedRejected = new AtomicLong();
        final AtomicLong sentBatches = new AtomicLong();
        final AtomicLong sentRecords = new AtomicLong();
        final AtomicLong retries = new AtomicLong();
        final AtomicLong pendingDropReport = new AtomicLong();
        final AtomicLong internalErrors = new AtomicLong();
    }
}
