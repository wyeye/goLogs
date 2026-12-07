package cn.wyeye.golog;

import cn.wyeye.golog.internal.FakeCollector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The JVM shutdown hook flushes and is removed on explicit close. */
class ShutdownHookTest {

    private FakeCollector collector;

    @BeforeEach
    void setUp() throws Exception {
        Golog.shutdown(1000);
        collector = new FakeCollector();
    }

    @AfterEach
    void tearDown() {
        Golog.shutdown(1000);
        if (collector != null) {
            collector.close();
            collector = null;
        }
    }

    private GologConfig config(boolean hook) {
        return GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("hook-svc")
                .instance("inst")
                .host("host")
                .flushIntervalMillis(60000L)
                .shutdownHook(hook)
                .shutdownTimeoutMillis(2000L)
                .build();
    }

    @Test
    void hookIsRegisteredAndFlushesOnDemand() {
        Golog client = Golog.init(config(true));
        assertNotNull(client.shutdownHookThread(), "a shutdown hook must be registered");
        client.log(LogEvent.of(Level.WARN, "before exit"));
        assertEquals(0, collector.requestCount(), "flush interval has not elapsed");

        // Simulate the JVM exit: run the hook; it closes the client and drains.
        client.shutdownHookThread().run();
        assertTrue(collector.requestCount() >= 1, "the hook must flush queued records");
        assertEquals(1, collector.recordsReceived());
        assertFalse(client.enabled(), "the hook must stop the client");
        assertNull(client.shutdownHookThread(), "the hook removes itself");
    }

    @Test
    void hookIsRemovedOnExplicitShutdown() {
        Golog client = Golog.init(config(true));
        assertNotNull(client.shutdownHookThread());
        assertTrue(client.close(2000));
        assertNull(client.shutdownHookThread());
        assertFalse(Golog.isInitialized());
    }

    @Test
    void hookCanBeDisabled() {
        Golog client = Golog.init(config(false));
        assertNull(client.shutdownHookThread(), "shutdownHook(false) must not register a hook");
        assertTrue(client.close(1000));
    }
}
