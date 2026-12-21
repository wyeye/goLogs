package cn.wyeye.golog.internal;

import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.LogEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Level-aware drop policy and the {@code fields.dropped} hint (docs/sdk-design.md §1.3). */
class PipelineQueueTest {

    /** Transport that records bodies and can block the sender on demand. */
    static final class RecordingTransport implements Transport {

        final List<byte[]> bodies = Collections.synchronizedList(new ArrayList<byte[]>());
        final CountDownLatch firstPost = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        volatile boolean blocking = true;

        @Override
        public PostResult post(EntryKind kind, String batchId, byte[] body) {
            bodies.add(body);
            firstPost.countDown();
            if (blocking) {
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return PostResult.ok(202, 0);
        }
    }

    private RecordingTransport transport;
    private Pipeline pipeline;

    @BeforeEach
    void setUp() {
        TestSupport.resetTuning();
        transport = new RecordingTransport();
        Tuning.transportFactory = new Tuning.TransportFactory() {
            @Override
            public Transport create(GologConfig config, Resource resource) {
                return transport;
            }
        };
    }

    @AfterEach
    void tearDown() {
        TestSupport.resetTuning();
        if (pipeline != null) {
            transport.blocking = false;
            transport.release.countDown();
            pipeline.close(1000);
            pipeline = null;
        }
    }

    private Pipeline start(int queueSize) {
        GologConfig cfg = GologConfig.builder()
                .endpoint("http://127.0.0.1:1")
                .apiKey("k")
                .service("svc")
                .instance("inst")
                .host("host")
                .queueSize(queueSize)
                .batchMaxRecords(1)
                .flushIntervalMillis(5L)
                .build();
        return Pipeline.start(cfg);
    }

    @Test
    void debugAndInfoDropWhenFullButWarnUsesReserve() throws Exception {
        pipeline = start(5);
        assertTrue(pipeline.log(LogEvent.of(Level.WARN, "first")));
        assertTrue(transport.firstPost.await(3, TimeUnit.SECONDS), "sender must reach the transport");

        // The sender is blocked inside the transport, so the queue is stable.
        for (int i = 0; i < 5; i++) {
            assertTrue(pipeline.log(LogEvent.of(Level.INFO, "queued" + i)));
        }
        // DEBUG/INFO cannot use the reserve: the 6th INFO is dropped.
        assertEquals(false, pipeline.log(LogEvent.of(Level.INFO, "dropped-info")));

        // WARN may use the 10% reserve (1 extra slot for queue_size 5).
        assertTrue(pipeline.log(LogEvent.of(Level.WARN, "reserve")));
        assertEquals(false, pipeline.log(LogEvent.of(Level.WARN, "dropped-warn")));

        cn.wyeye.golog.Stats stats = pipeline.stats();
        assertEquals(7, stats.enqueued());
        assertEquals(2, stats.droppedQueue());
        assertEquals(6, stats.queued());

        transport.blocking = false;
        transport.release.countDown();
        assertTrue(pipeline.flush(3000));
    }

    @Test
    void droppedCountIsAttachedToTheNextRecord() throws Exception {
        pipeline = start(3);
        assertTrue(pipeline.log(LogEvent.of(Level.WARN, "first")));
        assertTrue(transport.firstPost.await(3, TimeUnit.SECONDS));
        for (int i = 0; i < 3; i++) {
            pipeline.log(LogEvent.of(Level.INFO, "queued" + i));
        }
        while (pipeline.log(LogEvent.of(Level.INFO, "drop"))) {
            // fill up to the limit
        }
        long dropped = pipeline.stats().droppedQueue();
        assertTrue(dropped >= 1, "expected drops, stats=" + pipeline.stats());

        transport.blocking = false;
        transport.release.countDown();
        assertTrue(pipeline.flush(3000));

        // INFO must not consume the marker; the next WARN+ record carries it.
        pipeline.log(LogEvent.of(Level.INFO, "after-drops-info"));
        LogEvent.Builder full = LogEvent.builder().level(Level.WARN).message("after-drops-warn");
        for (int i = 0; i < 80; i++) {
            full.field("k" + i, Integer.valueOf(i));
        }
        pipeline.log(full.build());
        assertTrue(pipeline.flush(3000));

        boolean found = false;
        synchronized (transport.bodies) {
            for (byte[] body : transport.bodies) {
                Map<String, Object> json = Json.parseObject(new String(body, Encoder.UTF_8));
                Object records = json.get("logs");
                if (!(records instanceof List)) {
                    continue;
                }
                for (Object o : (List<?>) records) {
                    if (!(o instanceof Map)) {
                        continue;
                    }
                    Map<?, ?> rec = (Map<?, ?>) o;
                    Object fields = rec.get("fields");
                    boolean hasDropped = fields instanceof Map && ((Map<?, ?>) fields).containsKey("dropped");
                    if ("after-drops-info".equals(rec.get("msg"))) {
                        assertTrue(!hasDropped, "INFO must not consume fields.dropped");
                    }
                    if ("after-drops-warn".equals(rec.get("msg"))) {
                        assertTrue(hasDropped, "WARN must carry fields.dropped");
                        assertEquals(dropped,
                                ((Number) ((Map<?, ?>) fields).get("dropped")).longValue());
                        assertTrue(((Map<?, ?>) fields).size() <= cn.wyeye.golog.Limits.MAX_FIELDS_KEYS,
                                "fields limit exceeded: " + ((Map<?, ?>) fields).size());
                        found = true;
                    }
                }
            }
        }
        assertTrue(found, "a WARN record must carry fields.dropped");
    }

    private static long droppedInWarn(List<byte[]> bodies, String msg) {
        long found = -1L;
        synchronized (bodies) {
            for (byte[] body : bodies) {
                Map<String, Object> json = Json.parseObject(new String(body, Encoder.UTF_8));
                Object records = json.get("logs");
                if (!(records instanceof List)) {
                    continue;
                }
                for (Object o : (List<?>) records) {
                    if (!(o instanceof Map)) {
                        continue;
                    }
                    Map<?, ?> rec = (Map<?, ?>) o;
                    if (!msg.equals(rec.get("msg"))) {
                        continue;
                    }
                    Object fields = rec.get("fields");
                    if (fields instanceof Map && ((Map<?, ?>) fields).get("dropped") instanceof Number) {
                        found = ((Number) ((Map<?, ?>) fields).get("dropped")).longValue();
                    }
                }
            }
        }
        return found;
    }

    @Test
    void rejectedAndRetryDropsAlsoFeedTheMarker() {
        final List<byte[]> bodies = Collections.synchronizedList(new ArrayList<byte[]>());
        Tuning.transportFactory = new Tuning.TransportFactory() {
            @Override
            public Transport create(GologConfig config, Resource resource) {
                return new Transport() {
                    @Override
                    public PostResult post(EntryKind kind, String batchId, byte[] body) {
                        bodies.add(body);
                        return PostResult.httpError(400, 0L, "bad");
                    }
                };
            }
        };
        pipeline = Pipeline.start(GologConfig.builder()
                .endpoint("http://127.0.0.1:1").apiKey("k").service("svc").instance("i").host("h")
                .batchMaxRecords(1).flushIntervalMillis(5L)
                .maxRetries(0).maxRetryAgeMillis(60_000L).build());
        pipeline.log(LogEvent.of(Level.INFO, "rejected"));
        assertTrue(pipeline.flush(3000));
        long rejected = pipeline.stats().droppedRejected();
        assertTrue(rejected >= 1, "expected a rejected drop: " + pipeline.stats());
        pipeline.log(LogEvent.of(Level.WARN, "after-rejected"));
        assertTrue(pipeline.flush(3000));
        assertEquals(rejected, droppedInWarn(bodies, "after-rejected"));

        pipeline.close(1000);
        bodies.clear();
        Tuning.transportFactory = new Tuning.TransportFactory() {
            @Override
            public Transport create(GologConfig config, Resource resource) {
                return new Transport() {
                    @Override
                    public PostResult post(EntryKind kind, String batchId, byte[] body) {
                        bodies.add(body);
                        return PostResult.httpError(503, 0L, "down");
                    }
                };
            }
        };
        pipeline = Pipeline.start(GologConfig.builder()
                .endpoint("http://127.0.0.1:1").apiKey("k").service("svc").instance("i").host("h")
                .batchMaxRecords(1).flushIntervalMillis(5L)
                .maxRetries(0).maxRetryAgeMillis(60_000L).build());
        pipeline.log(LogEvent.of(Level.INFO, "retry-dropped"));
        assertTrue(pipeline.flush(3000));
        long retry = pipeline.stats().droppedRetry();
        assertTrue(retry >= 1, "expected a retry drop: " + pipeline.stats());
        pipeline.log(LogEvent.of(Level.WARN, "after-retry"));
        assertTrue(pipeline.flush(3000));
        assertEquals(retry, droppedInWarn(bodies, "after-retry"));
    }
}
