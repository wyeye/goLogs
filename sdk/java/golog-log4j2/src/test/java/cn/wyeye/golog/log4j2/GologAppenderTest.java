package cn.wyeye.golog.log4j2;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Scope;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.TraceContextHolder;
import cn.wyeye.golog.internal.FakeCollector;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.ThreadContext;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.ConfigurationSource;
import org.apache.logging.log4j.core.config.xml.XmlConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end tests of the log4j2 plugin through a real log4j2.xml. */
class GologAppenderTest {

    private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String SPAN_ID = "00f067aa0ba902b7";

    private FakeCollector collector;
    private LoggerContext context;

    @BeforeEach
    void setUp() throws Exception {
        Golog.shutdown(500);
        TraceContextHolder.clear();
        ThreadContext.clearAll();
        collector = new FakeCollector();
        System.setProperty("golog.endpoint", collector.endpoint());
        context = (LoggerContext) LogManager.getContext(false);
        context.stop();
        try (InputStream in = getClass().getResourceAsStream("/log4j2-appender-test.xml")) {
            assertNotNull(in, "test log4j2.xml must be on the classpath");
            ConfigurationSource source = new ConfigurationSource(in);
            Configuration configuration = new XmlConfiguration(context, source);
            configuration.start();
            context.start(configuration);
        }
        assertNotNull(context.getConfiguration().getAppender("GOLOG"),
                "the Golog plugin must be discovered and configured");
        assertTrue(Golog.isInitialized(), "appender must initialise the SDK");
    }

    @AfterEach
    void tearDown() {
        try {
            TraceContextHolder.clear();
            ThreadContext.clearAll();
            if (context != null) {
                // A custom (non-default) LoggerContext does not always stop
                // appenders on stop(); stop them explicitly so that no
                // ContextListener leaks between tests.
                Configuration configuration = context.getConfiguration();
                if (configuration != null) {
                    for (org.apache.logging.log4j.core.Appender appender
                            : configuration.getAppenders().values()) {
                        appender.stop();
                    }
                }
                context.stop();
                context = null;
            }
        } finally {
            Golog.shutdown(1000);
            System.clearProperty("golog.endpoint");
            if (collector != null) {
                collector.close();
                collector = null;
            }
        }
    }

    private Logger logger() {
        return context.getLogger("com.acme.Log4j2Test");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object o) {
        return o instanceof Map ? (Map<String, Object>) o : null;
    }

    private static Map<String, Object> find(List<Map<String, Object>> records, String prefix) {
        for (Map<String, Object> record : records) {
            Object msg = record.get("msg");
            if (msg != null && msg.toString().startsWith(prefix)) {
                return record;
            }
        }
        return null;
    }

    private List<Map<String, Object>> logs() {
        List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
        for (FakeCollector.Request request : collector.requests()) {
            out.addAll(request.records());
        }
        return out;
    }

    @Test
    void mapsLevelsMessageContextDataTraceCallerMaskingAndErrors() {
        Logger log = logger();
        TraceContext ctx = new TraceContext(TRACE_ID, SPAN_ID, true);
        try (Scope ignored = TraceContextHolder.attach(ctx)) {
            ThreadContext.put("order_id", "10086");
            ThreadContext.put("password", "secret-value");
            log.info("hello {}", "world");
            log.warn("careful");
            log.error("create order failed", new IllegalStateException("root cause"));
        } finally {
            ThreadContext.clearMap();
        }
        assertTrue(Golog.get().flush(5000), "appender client must flush");
        assertTrue(collector.recordsReceived() >= 3, "expected three records, got "
                + collector.recordsReceived());

        List<Map<String, Object>> records = logs();
        Map<String, Object> info = find(records, "hello");
        assertNotNull(info);
        assertEquals("INFO", info.get("level"));
        assertEquals("hello world", info.get("msg"));
        assertEquals("com.acme.Log4j2Test", info.get("logger"));
        assertNotNull(info.get("thread"));
        assertEquals(TRACE_ID, info.get("trace_id"));
        assertEquals(SPAN_ID, info.get("span_id"));
        Map<String, Object> fields = asMap(info.get("fields"));
        assertEquals("10086", fields.get("order_id"));
        assertEquals("***", fields.get("password"));
        assertFalse(fields.containsKey("trace_id"));
        assertFalse(fields.containsKey("span_id"));
        String caller = String.valueOf(info.get("caller"));
        assertTrue(caller.contains("GologAppenderTest.java:"), caller);

        Map<String, Object> warn = find(records, "careful");
        assertEquals("WARN", warn.get("level"));

        Map<String, Object> error = find(records, "create order failed");
        assertEquals("ERROR", error.get("level"));
        Map<String, Object> err = asMap(error.get("error"));
        assertNotNull(err);
        assertEquals("java.lang.IllegalStateException", err.get("type"));
        assertEquals("root cause", err.get("message"));
        String stack = String.valueOf(err.get("stack"));
        assertTrue(stack.contains("IllegalStateException"), stack);

        Map<String, Object> resource = collector.requests().get(0).resource();
        assertEquals("log4j2-test", resource.get("service"));
        assertEquals("pod-1", resource.get("instance"));
        assertEquals("test", resource.get("env"));
        assertEquals("9.9.9", resource.get("version"));
    }

    @Test
    void traceLevelMapsToDebug() {
        logger().trace("trace message");
        assertTrue(Golog.get().flush(5000));
        Map<String, Object> record = find(logs(), "trace message");
        assertNotNull(record);
        assertEquals("DEBUG", record.get("level"));
    }

    @Test
    void traceIdsAreMirroredIntoThreadContext() {
        TraceContext ctx = new TraceContext(TRACE_ID, SPAN_ID, true);
        try (Scope ignored = TraceContextHolder.attach(ctx)) {
            assertEquals(TRACE_ID, ThreadContext.get("trace_id"));
            assertEquals(SPAN_ID, ThreadContext.get("span_id"));
        }
        assertNull(ThreadContext.get("trace_id"));
        assertNull(ThreadContext.get("span_id"));

        ThreadContext.put("trace_id", TRACE_ID);
        ThreadContext.put("span_id", SPAN_ID);
        logger().info("from context data");
        ThreadContext.clearMap();
        assertTrue(Golog.get().flush(5000));
        Map<String, Object> record = find(logs(), "from context data");
        assertEquals(TRACE_ID, record.get("trace_id"));
        assertEquals(SPAN_ID, record.get("span_id"));
    }

    @Test
    void stopRemovesListenerAndShutsOwnClientDown() {
        GologAppender appender = (GologAppender) context.getConfiguration().getAppender("GOLOG");
        assertNotNull(appender);
        Golog client = Golog.get();
        assertSame(client, appender.client());
        appender.stop();
        assertNull(appender.client());
        assertFalse(Golog.isInitialized(), "appender-owned client must be shut down");

        TraceContext ctx = new TraceContext(TRACE_ID, SPAN_ID, true);
        try (Scope ignored = TraceContextHolder.attach(ctx)) {
            assertNull(ThreadContext.get("trace_id"), "listener must be removed on stop");
        }
        ThreadContext.clearMap();
    }

    @Test
    void reusesAnAlreadyInitialisedClient() {
        Golog preInitialised = Golog.init(GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("pre")
                .service("pre-svc")
                .instance("pre")
                .host("pre")
                .flushIntervalMillis(10L)
                .build());
        GologAppender appender = GologAppender.newBuilder()
                .setName("GOLOG2")
                .setIgnoreExceptions(true)
                .setEndpoint(collector.endpoint())
                .setApiKey("log4j2-test-key")
                .setService("ignored-because-reused")
                .build();
        appender.start();
        try {
            assertTrue(appender.isStarted());
            assertSame(preInitialised, appender.client());
            assertSame(preInitialised, Golog.get());
        } finally {
            appender.stop();
        }
        assertTrue(Golog.isInitialized(), "a reused client must not be shut down");
        Golog.shutdown(1000);
    }

    @Test
    void invalidConfigurationIsReportedWithoutThrowing() {
        Golog.shutdown(1000);
        System.clearProperty("golog.endpoint");
        GologAppender appender = GologAppender.newBuilder()
                .setName("BAD")
                .setIgnoreExceptions(true)
                .setApiKey("k")
                .setService("svc")
                .build();
        appender.start();
        assertFalse(appender.isStarted(), "invalid config must not start the appender");
        appender.stop();
    }

    /** Verifies that the annotation processor registered the plugin. */
    @Test
    void pluginIsRegisteredInTheGeneratedPluginCache() {
        assertNotNull(getClass().getClassLoader().getResource(
                        "META-INF/org/apache/logging/log4j/core/config/plugins/Log4j2Plugins.dat"),
                "the log4j annotation processor must package Log4j2Plugins.dat");
        // And the plugin is really usable from XML (setUp asserts the appender
        // was created by the Golog element, which requires plugin discovery).
        assertNotNull(context.getConfiguration().getAppender("GOLOG"));
    }
}
