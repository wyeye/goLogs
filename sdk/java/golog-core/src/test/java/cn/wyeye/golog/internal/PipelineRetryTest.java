package cn.wyeye.golog.internal;

import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.LogEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Retry/backoff/status handling (docs/protocol.md §4.2). */
class PipelineRetryTest {

    private FakeCollector collector;
    private Pipeline pipeline;

    /** Handler that answers with a scripted sequence and then 202. */
    static FakeCollector.Handler scripted(final FakeCollector.Response... responses) {
        return new FakeCollector.Handler() {
            private int index;

            @Override
            public synchronized FakeCollector.Response handle(FakeCollector.Request request) {
                if (index < responses.length) {
                    return responses[index++];
                }
                return FakeCollector.Response.accepted(request.records().size());
            }
        };
    }

    /** Handler that answers every request with the same response. */
    static FakeCollector.Handler always(final FakeCollector.Response response) {
        return new FakeCollector.Handler() {
            @Override
            public FakeCollector.Response handle(FakeCollector.Request request) {
                return response;
            }
        };
    }

    @BeforeEach
    void setUp() throws Exception {
        TestSupport.resetTuning();
        Tuning.backoffBaseMillis = 5L;
        Tuning.retryAfterDefaultMillis = 20L;
        Tuning.authPauseMillis = 300L;
        collector = new FakeCollector();
    }

    @AfterEach
    void tearDown() {
        if (pipeline != null) {
            pipeline.close(2000);
            pipeline = null;
        }
        if (collector != null) {
            collector.close();
            collector = null;
        }
        TestSupport.resetTuning();
    }

    private Pipeline start(int batchMaxRecords) {
        GologConfig cfg = GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("svc")
                .instance("inst")
                .host("host")
                .batchMaxRecords(batchMaxRecords)
                .flushIntervalMillis(20L)
                .maxRetries(5)
                .build();
        return Pipeline.start(cfg);
    }

    private void await(String what, long timeoutMillis, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            TestSupport.sleep(2);
        }
        assertTrue(condition.getAsBoolean(), what + " (stats=" + pipeline.stats() + ")");
    }

    private void logN(Pipeline p, int n) {
        for (int i = 0; i < n; i++) {
            p.log(LogEvent.of(Level.INFO, "m" + i));
        }
    }

    @Test
    void badRequestDropsTheBatchWithoutRetrying() {
        collector.handler(scripted(FakeCollector.Response.status(400)));
        pipeline = start(10);
        logN(pipeline, 4);
        assertTrue(pipeline.flush(3000));
        assertEquals(1, collector.requestCount());
        assertEquals(4, pipeline.stats().droppedRejected());
        assertEquals(0, pipeline.stats().retries());
        assertEquals(0, pipeline.stats().sentBatches());
        assertTrue(pipeline.stats().lastError().contains("400"), pipeline.stats().lastError());
    }

    @Test
    void unauthorizedPausesTheSenderAndDropsTheBatch() {
        collector.handler(scripted(FakeCollector.Response.status(401),
                FakeCollector.Response.accepted(1)));
        pipeline = start(1);
        pipeline.log(LogEvent.of(Level.INFO, "first"));
        assertTrue(pipeline.flush(3000));
        assertEquals(1, collector.requestCount());
        assertEquals(1, pipeline.stats().droppedRejected());
        assertTrue(pipeline.stats().lastError().contains("paused"), pipeline.stats().lastError());

        // While paused, new records are queued but not sent.
        pipeline.log(LogEvent.of(Level.INFO, "second"));
        TestSupport.sleep(80);
        assertEquals(1, collector.requestCount(), "sender must be paused after 401");
        assertTrue(pipeline.flush(3000), "flush waits for the pause to end");
        assertEquals(2, collector.requestCount());
        assertEquals(1, pipeline.stats().sentRecords());
    }

    @Test
    void forbiddenPausesTheSender() {
        collector.handler(scripted(FakeCollector.Response.status(403),
                FakeCollector.Response.accepted(1)));
        pipeline = start(1);
        pipeline.log(LogEvent.of(Level.INFO, "first"));
        assertTrue(pipeline.flush(3000));
        assertEquals(1, pipeline.stats().droppedRejected());
        assertTrue(pipeline.stats().lastError().contains("paused"));
    }

    @Test
    void payloadTooLargeIsSplitAndRetried() {
        collector.handler(new FakeCollector.Handler() {
            @Override
            public FakeCollector.Response handle(FakeCollector.Request request) {
                if (request.records().size() > 2) {
                    return FakeCollector.Response.status(413);
                }
                return FakeCollector.Response.accepted(request.records().size());
            }
        });
        pipeline = start(10);
        logN(pipeline, 5);
        assertTrue(pipeline.flush(5000));
        // flush() returns after the first attempt of everything queued; the 413
        // split halves then continue through the normal retry path.
        await("split halves delivered", 5000,
                () -> pipeline.stats().sentRecords() == 5);
        assertEquals(5, pipeline.stats().sentRecords());
        assertEquals(0, pipeline.stats().droppedTotal());
        assertTrue(pipeline.stats().retries() >= 1, "413 must cause a split retry");
        assertTrue(collector.requestCount() > 1);
    }

    @Test
    void tooManyRequestsUsesDefaultDelayWithoutRetryAfter() {
        collector.handler(scripted(FakeCollector.Response.status(429)));
        pipeline = start(10);
        logN(pipeline, 3);
        assertTrue(pipeline.flush(5000));
        await("429 retry delivered", 5000, () -> pipeline.stats().sentRecords() == 3);
        assertEquals(3, pipeline.stats().sentRecords());
        assertTrue(pipeline.stats().retries() >= 1);
        assertTrue(pipeline.stats().lastError().contains("429"), pipeline.stats().lastError());
    }

    @Test
    void tooManyRequestsHonoursRetryAfterAndReason() {
        FakeCollector.Response limited = FakeCollector.Response.status(429);
        limited.headers.put("Retry-After", "0");
        limited.headers.put("X-Golog-Reason", "quota");
        collector.handler(scripted(limited));
        pipeline = start(10);
        pipeline.log(LogEvent.of(Level.INFO, "x"));
        assertTrue(pipeline.flush(5000));
        await("429 retry delivered", 5000, () -> pipeline.stats().sentRecords() == 1);
        assertEquals(1, pipeline.stats().sentRecords());
        assertTrue(pipeline.stats().lastError().contains("quota"), pipeline.stats().lastError());
    }

    @Test
    void serverErrorsBackoffAndRetry() {
        collector.handler(scripted(FakeCollector.Response.status(503),
                FakeCollector.Response.status(500)));
        pipeline = start(10);
        logN(pipeline, 2);
        assertTrue(pipeline.flush(5000));
        await("backoff retries delivered", 5000, () -> pipeline.stats().sentRecords() == 2);
        assertEquals(3, collector.requestCount());
        assertEquals(2, pipeline.stats().sentRecords());
        assertEquals(2, pipeline.stats().retries());
        assertTrue(pipeline.stats().lastError().contains("500")
                || pipeline.stats().lastError().contains("503"), pipeline.stats().lastError());
    }

    @Test
    void retriesAreBoundedByMaxRetries() {
        collector.handler(always(FakeCollector.Response.status(503)));
        pipeline = Pipeline.start(GologConfig.builder()
                .endpoint(collector.endpoint()).apiKey("k").service("svc").instance("i").host("h")
                .batchMaxRecords(10).flushIntervalMillis(20L).maxRetries(2).build());
        logN(pipeline, 3);
        assertTrue(pipeline.flush(5000));
        await("retry budget exhausted", 5000,
                () -> pipeline.stats().droppedRetry() == 3);
        assertEquals(3, pipeline.stats().droppedRetry());
        assertEquals(2, pipeline.stats().retries());
        assertEquals(3, collector.requestCount()); // initial + 2 retries
        assertTrue(pipeline.stats().lastError().contains("retries"), pipeline.stats().lastError());
    }

    @Test
    void retriesAreBoundedByMaxRetryAge() {
        Tuning.backoffBaseMillis = 10L;
        collector.handler(always(FakeCollector.Response.status(503)));
        pipeline = Pipeline.start(GologConfig.builder()
                .endpoint(collector.endpoint()).apiKey("k").service("svc").instance("i").host("h")
                .batchMaxRecords(10).flushIntervalMillis(20L)
                .maxRetries(100).maxRetryAgeMillis(40L).build());
        logN(pipeline, 2);
        assertTrue(pipeline.flush(5000));
        await("retry age exhausted", 5000,
                () -> pipeline.stats().droppedRetry() == 2);
        assertEquals(2, pipeline.stats().droppedRetry());
        assertTrue(pipeline.stats().lastError().contains("older than"),
                pipeline.stats().lastError());
    }

    @Test
    void rejectedRecordsAreCountedButNotRetried() {
        collector.handler(new FakeCollector.Handler() {
            @Override
            public FakeCollector.Response handle(FakeCollector.Request request) {
                FakeCollector.Response r = FakeCollector.Response.accepted(request.records().size() - 1);
                r.body = "{\"accepted\":0,\"dropped\":0,\"rejected\":[{\"index\":0,"
                        + "\"reason\":\"invalid_level\"}]}";
                return r;
            }
        });
        pipeline = start(10);
        logN(pipeline, 2);
        assertTrue(pipeline.flush(5000));
        assertEquals(2, pipeline.stats().sentRecords());
        assertEquals(1, pipeline.stats().droppedRejected());
        assertTrue(pipeline.stats().lastError().contains("rejected"), pipeline.stats().lastError());
    }

    @Test
    void ioErrorsAreRetriedAndCounted() {
        Tuning.transportFactory = new Tuning.TransportFactory() {
            @Override
            public Transport create(GologConfig config, Resource resource) {
                return new Transport() {
                    @Override
                    public PostResult post(EntryKind kind, String batchId, byte[] body) {
                        return PostResult.ioError("java.net.NoRouteToHostException: test");
                    }
                };
            }
        };
        pipeline = Pipeline.start(GologConfig.builder()
                .endpoint("http://127.0.0.1:1").apiKey("k").service("svc").instance("i").host("h")
                .batchMaxRecords(10).flushIntervalMillis(20L).maxRetries(1).build());
        logN(pipeline, 3);
        assertTrue(pipeline.flush(5000));
        await("io retries exhausted", 5000,
                () -> pipeline.stats().droppedRetry() == 3);
        assertEquals(3, pipeline.stats().droppedRetry());
        assertEquals(1, pipeline.stats().retries());
        assertFalse(pipeline.stats().lastError().isEmpty());
    }

    @Test
    void httpTransportReportsConnectionFailuresWithoutThrowing() throws Exception {
        FakeCollector dead = new FakeCollector();
        String endpoint = dead.endpoint();
        dead.close();
        HttpTransport transport = new HttpTransport(GologConfig.builder()
                .endpoint(endpoint).apiKey("k").service("svc").instance("i").host("h")
                .timeoutMillis(300L).build());
        PostResult result = transport.post(EntryKind.LOG, "b1", "{\"v\":1}".getBytes(Encoder.UTF_8));
        assertFalse(result.ok);
        assertNotNull(result.error);
        assertTrue(result.isRetryable());
        assertTrue(result.describe().length() > 0);
    }

    @Test
    void nonRetryable4xxIsDroppedWithoutRetrying() {
        collector.handler(scripted(FakeCollector.Response.status(404),
                FakeCollector.Response.accepted(3)));
        pipeline = start(10);
        logN(pipeline, 3);
        assertTrue(pipeline.flush(3000));
        assertEquals(1, collector.requestCount(), "404 must not be retried");
        assertEquals(3, pipeline.stats().droppedRejected());
        assertEquals(0, pipeline.stats().retries());
        assertTrue(pipeline.stats().lastError().contains("404"), pipeline.stats().lastError());
    }

    @Test
    void requestTimeout408IsRetried() {
        collector.handler(scripted(FakeCollector.Response.status(408),
                FakeCollector.Response.accepted(1)));
        pipeline = start(10);
        pipeline.log(LogEvent.of(Level.INFO, "x"));
        assertTrue(pipeline.flush(3000));
        await("408 retry delivered", 3000, () -> pipeline.stats().sentRecords() == 1);
        assertEquals(2, collector.requestCount());
        assertTrue(pipeline.stats().retries() >= 1);
    }

    @Test
    void flushDuringOutageAttemptsEachPendingBatchOnlyOnce() throws Exception {
        Tuning.backoffBaseMillis = 10_000L;
        final AtomicInteger posts = new AtomicInteger();
        final CountDownLatch initialSends = new CountDownLatch(4);
        Tuning.transportFactory = new Tuning.TransportFactory() {
            @Override
            public Transport create(GologConfig config, Resource resource) {
                return new Transport() {
                    @Override
                    public PostResult post(EntryKind kind, String batchId, byte[] body) {
                        posts.incrementAndGet();
                        initialSends.countDown();
                        return PostResult.httpError(503, 0L, "down");
                    }
                };
            }
        };
        pipeline = Pipeline.start(GologConfig.builder()
                .endpoint("http://127.0.0.1:1").apiKey("k").service("svc").instance("i").host("h")
                .batchMaxRecords(1).flushIntervalMillis(10L)
                .maxRetries(10).maxRetryAgeMillis(600_000L).build());
        logN(pipeline, 4);
        assertTrue(initialSends.await(3, TimeUnit.SECONDS), "initial attempts must happen");
        int before = posts.get();
        assertEquals(4, before);
        assertTrue(pipeline.flush(3000));
        assertEquals(before + 4, posts.get(),
                "flush must attempt each pending batch exactly once");
        assertEquals(0, pipeline.stats().droppedRetry(),
                "a single flush must not exhaust the retry budget");
        assertEquals(8, pipeline.stats().retries(), "4 initial + 4 forced attempts");
    }

    @Test
    void retryAfterIsCappedAtMaxBackoff() {
        Tuning.maxBackoffMillis = 100L;
        FakeCollector.Response limited = FakeCollector.Response.status(429);
        limited.headers.put("Retry-After", "10");
        collector.handler(scripted(limited, FakeCollector.Response.accepted(1)));
        pipeline = start(10);
        pipeline.log(LogEvent.of(Level.INFO, "x"));
        assertTrue(pipeline.flush(1000));
        await("capped Retry-After retry", 2000, () -> collector.requestCount() == 2);
        assertEquals(2, collector.requestCount());
        // The fake collector counts a request as soon as it answered; the sender still
        // has to read the response and update the counters, so wait instead of racing it.
        await("sent record counted", 2000, () -> pipeline.stats().sentRecords() == 1);
        assertEquals(1, pipeline.stats().sentRecords());
    }

    @Test
    void retryAfterBeyondMaxRetryAgeDropsTheBatch() {
        Tuning.maxBackoffMillis = 1000L;
        FakeCollector.Response limited = FakeCollector.Response.status(429);
        limited.headers.put("Retry-After", "10");
        collector.handler(always(limited));
        pipeline = Pipeline.start(GologConfig.builder()
                .endpoint(collector.endpoint()).apiKey("k").service("svc").instance("i").host("h")
                .batchMaxRecords(10).flushIntervalMillis(20L)
                .maxRetries(5).maxRetryAgeMillis(50L).build());
        pipeline.log(LogEvent.of(Level.INFO, "x"));
        assertTrue(pipeline.flush(2000));
        assertEquals(1, collector.requestCount(), "next attempt would exceed max_retry_age");
        assertEquals(1, pipeline.stats().droppedRetry());
        assertEquals(0, pipeline.stats().retries());
        assertTrue(pipeline.stats().lastError().contains("older than"),
                pipeline.stats().lastError());
    }
}
