package cn.wyeye.golog.internal;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.LogEvent;
import cn.wyeye.golog.TraceContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Shutdown/flush behaviour and the singleton lifecycle (docs/sdk-design.md §1.5). */
class ShutdownTest {

    private FakeCollector collector;
    private Pipeline pipeline;

    @BeforeEach
    void setUp() throws Exception {
        TestSupport.resetTuning();
        Golog.shutdown(1000);
        collector = new FakeCollector();
    }

    @AfterEach
    void tearDown() {
        if (pipeline != null) {
            pipeline.close(1000);
            pipeline = null;
        }
        Golog.shutdown(1000);
        if (collector != null) {
            collector.close();
            collector = null;
        }
        TestSupport.resetTuning();
    }

    private GologConfig config() {
        return GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("svc")
                .instance("inst")
                .host("host")
                .batchMaxRecords(500)
                .flushIntervalMillis(60000L) // do not flush on a timer
                .timeoutMillis(500L)
                .build();
    }

    @Test
    void closeDrainsQueuedRecordsAndIsIdempotent() {
        pipeline = Pipeline.start(config());
        for (int i = 0; i < 50; i++) {
            pipeline.log(LogEvent.of(Level.INFO, "m" + i));
        }
        assertEquals(0, collector.requestCount(), "flush interval not elapsed yet");
        assertTrue(pipeline.close(5000));
        assertEquals(50, pipeline.stats().sentRecords());
        assertEquals(50, collector.recordsReceived());
        assertTrue(pipeline.close(5000), "second close must succeed");
        // Logging after close is ignored, not an error.
        assertFalse(pipeline.log(LogEvent.of(Level.INFO, "late")));
    }

    @Test
    void closeWithExpiredBudgetReturnsFalse() {
        collector.handler(new FakeCollector.Handler() {
            @Override
            public FakeCollector.Response handle(FakeCollector.Request request) {
                TestSupport.sleep(1200);
                return FakeCollector.Response.accepted(request.records().size());
            }
        });
        pipeline = Pipeline.start(config());
        pipeline.log(LogEvent.of(Level.INFO, "blocked"));
        long start = System.nanoTime();
        boolean closed = pipeline.close(200);
        long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
        assertFalse(closed, "close must report an expired budget");
        assertTrue(elapsedMs < 1000, "close must respect its budget, was " + elapsedMs + "ms");
    }

    @Test
    void flushReturnsFalseWhenTheCollectorHangs() {
        collector.handler(new FakeCollector.Handler() {
            @Override
            public FakeCollector.Response handle(FakeCollector.Request request) {
                TestSupport.sleep(1000);
                return FakeCollector.Response.accepted(request.records().size());
            }
        });
        pipeline = Pipeline.start(config());
        pipeline.log(LogEvent.of(Level.INFO, "blocked"));
        long start = System.nanoTime();
        boolean flushed = pipeline.flush(100);
        long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
        assertFalse(flushed);
        assertTrue(elapsedMs < 800, "flush must respect its budget, was " + elapsedMs + "ms");
    }

    @Test
    void singletonLifecycleAndShutdownHook() {
        assertFalse(Golog.isInitialized());
        Golog disabled = Golog.get();
        assertNotNull(disabled);
        assertFalse(disabled.enabled());
        disabled.log(LogEvent.of(Level.INFO, "ignored"));
        assertEquals(0, disabled.stats().enqueued());

        Golog client = Golog.init(config());
        assertTrue(Golog.isInitialized());
        assertTrue(client.enabled());
        assertEquals(client, Golog.get());
        client.log(LogEvent.builder().level(Level.INFO).message("hello")
                .traceId("4bf92f3577b34da6a3ce929d0e0e4736")
                .spanId("00f067aa0ba902b7").build());
        assertTrue(client.flush(3000));
        assertTrue(collector.recordsReceived() >= 1);

        assertTrue(Golog.shutdown(3000));
        assertFalse(Golog.isInitialized());
        assertFalse(Golog.get().enabled());
        // Idempotent shutdown and safe logging after shutdown.
        assertTrue(Golog.shutdown(1000));
        Golog.get().log(LogEvent.of(Level.ERROR, "after shutdown"));

        // Re-init registers a fresh client.
        Golog second = Golog.init(config());
        assertTrue(second.enabled());
        assertTrue(Golog.shutdown(3000));
    }

    @Test
    void shutdownHookCanBeDisabled() {
        GologConfig cfg = GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("svc")
                .instance("inst")
                .host("host")
                .shutdownHook(false)
                .build();
        Golog client = Golog.init(cfg);
        assertTrue(client.enabled());
        assertTrue(client.close(2000));
        assertFalse(client.enabled());
    }

    @Test
    void traceContextParsingIsStrict() {
        assertNull(TraceContext.parse("00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01"));
        assertNull(TraceContext.parse("00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"));
        assertNull(TraceContext.parse("ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"));
        TraceContext ctx = TraceContext.parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        assertNotNull(ctx);
        assertTrue(ctx.isValid());
        assertTrue(ctx.sampled());
        assertEquals("4bf92f3577b34da6a3ce929d0e0e4736", ctx.traceId());
        assertEquals("00f067aa0ba902b7", ctx.spanId());
        assertTrue(ctx.toTraceparent().startsWith("00-4bf92f3577b34da6a3ce929d0e0e4736-"));
        assertNull(TraceContext.parse(null));
    }

    @Test
    void flushReturnsWhenTheSenderThreadAlreadyExited() throws Exception {
        pipeline = Pipeline.start(config());
        java.lang.reflect.Field field = Pipeline.class.getDeclaredField("senderThread");
        field.setAccessible(true);
        Thread sender = (Thread) field.get(pipeline);
        sender.interrupt();
        sender.join(5000L);
        assertFalse(sender.isAlive());
        long start = System.nanoTime();
        assertTrue(pipeline.flush(1000L),
                "flush must not wait for a drain that the dead sender can never complete");
        long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
        assertTrue(elapsedMs < 500L, "flush must return promptly, was " + elapsedMs + "ms");
    }

    @Test
    void countsLogAndSpanBatchesSeparately() {
        pipeline = Pipeline.start(config());
        pipeline.log(LogEvent.of(Level.INFO, "a"));
        WireSpan span = new WireSpan();
        span.traceId = "4bf92f3577b34da6a3ce929d0e0e4736";
        span.spanId = "00f067aa0ba902b7";
        span.name = "s";
        span.startUs = 1L;
        span.durationUs = 2L;
        pipeline.submitSpan(span, Level.INFO);
        assertTrue(pipeline.flush(3000));
        List<FakeCollector.Request> requests = collector.requests();
        assertEquals(2, requests.size());
        assertEquals(2, pipeline.stats().sentRecords());
    }
}
