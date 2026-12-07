package cn.wyeye.golog.internal;

import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.LogEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Concurrency stress: many producer threads, one sender, no losses. */
class ConcurrencyTest {

    private FakeCollector collector;
    private Pipeline pipeline;

    @BeforeEach
    void setUp() throws Exception {
        TestSupport.resetTuning();
        collector = new FakeCollector();
    }

    @AfterEach
    void tearDown() {
        if (pipeline != null) {
            pipeline.close(3000);
            pipeline = null;
        }
        if (collector != null) {
            collector.close();
            collector = null;
        }
        TestSupport.resetTuning();
    }

    @Test
    void thirtyTwoThreadsProduceWithoutLossOrExceptions() throws Exception {
        GologConfig cfg = GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("svc")
                .instance("inst")
                .host("host")
                .queueSize(100000)
                .batchMaxRecords(500)
                .flushIntervalMillis(20L)
                .build();
        pipeline = Pipeline.start(cfg);

        final int threads = 32;
        final int perThread = 200;
        final CountDownLatch start = new CountDownLatch(1);
        final CountDownLatch done = new CountDownLatch(threads);
        final AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
        final AtomicInteger accepted = new AtomicInteger();
        List<Thread> workers = new ArrayList<Thread>();
        for (int t = 0; t < threads; t++) {
            final int id = t;
            Thread worker = new Thread(new Runnable() {
                @Override
                public void run() {
                    try {
                        start.await();
                        for (int i = 0; i < perThread; i++) {
                            LogEvent event = LogEvent.builder()
                                    .level((i % 10 == 0) ? Level.WARN : Level.INFO)
                                    .message("thread-" + id + "-" + i)
                                    .logger("ConcurrencyTest")
                                    .thread(Thread.currentThread().getName())
                                    .field("i", i)
                                    .field("t", id)
                                    .build();
                            if (pipeline.log(event)) {
                                accepted.incrementAndGet();
                            }
                        }
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    } finally {
                        done.countDown();
                    }
                }
            }, "producer-" + t);
            workers.add(worker);
            worker.start();
        }
        start.countDown();
        assertTrue(done.await(30, TimeUnit.SECONDS), "producers must finish");
        assertNull(failure.get(), "no producer may see an exception");

        assertTrue(pipeline.flush(10000), "flush must drain everything");
        cn.wyeye.golog.Stats stats = pipeline.stats();
        assertEquals(0, stats.droppedTotal(), stats.toString());
        assertEquals(threads * perThread, stats.enqueued(), stats.toString());
        assertEquals(threads * perThread, accepted.get());
        assertEquals(threads * perThread, stats.sentRecords(), stats.toString());
        assertEquals(threads * perThread, collector.recordsReceived());
        assertEquals(0, stats.queued());
        for (FakeCollector.Request r : collector.requests()) {
            assertTrue(r.records().size() <= 500);
        }
    }
}
