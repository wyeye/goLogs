package cn.wyeye.golog.internal;

import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.LogEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The logging path must never block, even when the Collector hangs. */
class NeverBlocksTest {

    private FakeCollector collector;
    private Pipeline pipeline;

    @BeforeEach
    void setUp() throws Exception {
        TestSupport.resetTuning();
        collector = new FakeCollector();
        collector.handler(new FakeCollector.Handler() {
            @Override
            public FakeCollector.Response handle(FakeCollector.Request request) {
                TestSupport.sleep(1500);
                return FakeCollector.Response.accepted(request.records().size());
            }
        });
    }

    @AfterEach
    void tearDown() {
        if (pipeline != null) {
            pipeline.close(5000);
            pipeline = null;
        }
        if (collector != null) {
            collector.close();
            collector = null;
        }
        TestSupport.resetTuning();
    }

    @Test
    void logNeverBlocksOnAHangingCollector() {
        GologConfig cfg = GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("svc")
                .instance("inst")
                .host("host")
                .queueSize(50)
                .batchMaxRecords(1)
                .flushIntervalMillis(10L)
                .timeoutMillis(700L)
                .build();
        pipeline = Pipeline.start(cfg);

        long worstNanos = 0L;
        for (int i = 0; i < 400; i++) {
            long start = System.nanoTime();
            pipeline.log(LogEvent.of(Level.INFO, "hello " + i));
            worstNanos = Math.max(worstNanos, System.nanoTime() - start);
        }
        long worstMillis = worstNanos / 1_000_000L;
        assertTrue(worstMillis < 100L, "a single log() call took " + worstMillis + "ms");
        assertTrue(pipeline.stats().droppedQueue() > 0, "the bounded queue must drop when full");
        assertTrue(pipeline.stats().queued() <= 55);

        // flush/close respect their budgets even while the sender is stuck.
        long flushStart = System.nanoTime();
        assertFalse(pipeline.flush(100));
        long flushMs = (System.nanoTime() - flushStart) / 1_000_000L;
        assertTrue(flushMs < 800L, "flush took " + flushMs + "ms");

        long closeStart = System.nanoTime();
        assertFalse(pipeline.close(200));
        long closeMs = (System.nanoTime() - closeStart) / 1_000_000L;
        assertTrue(closeMs < 1200L, "close took " + closeMs + "ms");
    }
}
