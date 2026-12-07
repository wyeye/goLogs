package cn.wyeye.golog.internal;

import cn.wyeye.golog.Level;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Bounded queue reservation behaviour (docs/sdk-design.md §1.3). */
class RecordQueueTest {

    @Test
    void concurrentInfoOffersCannotConsumeTheWarnReserve() throws Exception {
        final RecordQueue queue = new RecordQueue(5);
        final AtomicInteger accepted = new AtomicInteger();
        final int threads = 8;
        final CountDownLatch start = new CountDownLatch(1);
        final CountDownLatch done = new CountDownLatch(threads);
        for (int t = 0; t < threads; t++) {
            new Thread(new Runnable() {
                @Override
                public void run() {
                    try {
                        start.await();
                        for (int i = 0; i < 100; i++) {
                            if (queue.offer(new Entry(EntryKind.LOG, Level.INFO,
                                    new byte[]{1}), false)) {
                                accepted.incrementAndGet();
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                }
            }, "queue-producer-" + t).start();
        }
        start.countDown();
        assertTrue(done.await(10, TimeUnit.SECONDS));
        assertEquals(5, accepted.get(), "INFO must stop at the nominal capacity");
        assertEquals(5, queue.size());
        assertEquals(1, queue.capacity() - queue.size(), "reserve remains available to WARN+");

        assertTrue(queue.offer(new Entry(EntryKind.LOG, Level.WARN, new byte[]{1}), true),
                "WARN may use the reserve");
        assertEquals(false, queue.offer(new Entry(EntryKind.LOG, Level.WARN, new byte[]{1}), true));
    }
}
