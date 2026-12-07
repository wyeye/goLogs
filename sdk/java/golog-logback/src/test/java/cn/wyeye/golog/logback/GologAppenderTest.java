package cn.wyeye.golog.logback;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.joran.JoranConfigurator;
import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Scope;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.TraceContextHolder;
import cn.wyeye.golog.internal.FakeCollector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.io.InputStream;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end tests of the logback appender through a real logback.xml. */
class GologAppenderTest {

    private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String SPAN_ID = "00f067aa0ba902b7";

    private FakeCollector collector;
    private LoggerContext context;

    @BeforeEach
    void setUp() throws Exception {
        Golog.shutdown(500);
        TraceContextHolder.clear();
        MDC.clear();
        collector = new FakeCollector();
        System.setProperty("golog.endpoint", collector.endpoint());
        context = (LoggerContext) LoggerFactory.getILoggerFactory();
        context.reset();
        JoranConfigurator configurator = new JoranConfigurator();
        configurator.setContext(context);
        try (InputStream in = getClass().getResourceAsStream("/logback-appender-test.xml")) {
            assertNotNull(in, "test logback.xml must be on the classpath");
            configurator.doConfigure(in);
        }
        assertTrue(Golog.isInitialized(), "appender must initialise the SDK");
    }

    @AfterEach
    void tearDown() {
        try {
            TraceContextHolder.clear();
            MDC.clear();
            if (context != null) {
                context.reset();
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
        return context.getLogger("com.acme.OrderService");
    }

    private static Map<String, Object> find(List<Map<String, Object>> records, String msgPrefix) {
        for (Map<String, Object> record : records) {
            Object msg = record.get("msg");
            if (msg != null && msg.toString().startsWith(msgPrefix)) {
                return record;
            }
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object o) {
        return o instanceof Map ? (Map<String, Object>) o : null;
    }

    private List<Map<String, Object>> logs() {
        List<Map<String, Object>> out = new java.util.ArrayList<Map<String, Object>>();
        for (FakeCollector.Request request : collector.requests()) {
            out.addAll(request.records());
        }
        return out;
    }

    @Test
    void mapsLevelsMessageMdcTraceCallerMaskingAndErrors() {
        Logger log = logger();
        TraceContext ctx = new TraceContext(TRACE_ID, SPAN_ID, true);
        try (Scope ignored = TraceContextHolder.attach(ctx)) {
            MDC.put("order_id", "10086");
            MDC.put("password", "secret-value");
            log.info("hello {}", "world");
            log.warn("careful");
            log.error("create order failed", new IllegalStateException("root cause"));
        }
        assertTrue(Golog.get().flush(5000), "appender client must flush");
        assertTrue(collector.recordsReceived() >= 3, "expected three records, got "
                + collector.recordsReceived());

        List<Map<String, Object>> records = logs();
        Map<String, Object> info = find(records, "hello");
        assertNotNull(info);
        assertEquals("INFO", info.get("level"));
        assertEquals("hello world", info.get("msg"));
        assertEquals("com.acme.OrderService", info.get("logger"));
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
        assertTrue(stack.contains("GologAppenderTest"), stack);

        // Resource block comes from the appender configuration.
        Map<String, Object> resource = collector.requests().get(0).resource();
        assertEquals("logback-test", resource.get("service"));
        assertEquals("pod-1", resource.get("instance"));
        assertEquals("test", resource.get("env"));
        assertEquals("9.9.9", resource.get("version"));
    }

    @Test
    void traceLevelMapsToDebug() {
        logger().trace("trace message");
        assertTrue(Golog.get().flush(5000));
        List<Map<String, Object>> records = logs();
        Map<String, Object> trace = find(records, "trace message");
        assertNotNull(trace);
        assertEquals("DEBUG", trace.get("level"));
    }

    @Test
    void traceIdsAreMirroredIntoMdc() {
        TraceContext ctx = new TraceContext(TRACE_ID, SPAN_ID, true);
        try (Scope ignored = TraceContextHolder.attach(ctx)) {
            assertEquals(TRACE_ID, MDC.get("trace_id"));
            assertEquals(SPAN_ID, MDC.get("span_id"));
        }
        assertNull(MDC.get("trace_id"));
        assertNull(MDC.get("span_id"));

        // The appender also reads trace ids straight from MDC.
        MDC.put("trace_id", TRACE_ID);
        MDC.put("span_id", SPAN_ID);
        try {
            logger().info("from mdc");
        } finally {
            MDC.remove("trace_id");
            MDC.remove("span_id");
        }
        assertTrue(Golog.get().flush(5000));
        Map<String, Object> record = find(logs(), "from mdc");
        assertEquals(TRACE_ID, record.get("trace_id"));
        assertEquals(SPAN_ID, record.get("span_id"));
    }

    @Test
    void stopRemovesListenerAndShutsOwnClientDown() {
        GologAppender appender = (GologAppender) context.getLogger(Logger.ROOT_LOGGER_NAME)
                .getAppender("GOLOG");
        assertNotNull(appender);
        Golog client = Golog.get();
        assertSame(client, appender.client());
        appender.stop();
        assertNull(appender.client());
        assertFalse(Golog.isInitialized(), "appender-owned client must be shut down");

        TraceContext ctx = new TraceContext(TRACE_ID, SPAN_ID, true);
        try (Scope ignored = TraceContextHolder.attach(ctx)) {
            assertNull(MDC.get("trace_id"), "listener must be removed on stop");
        }
        MDC.clear();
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
        GologAppender appender = new GologAppender();
        appender.setContext(context);
        appender.setEndpoint(collector.endpoint());
        appender.setApiKey("logback-test-key");
        appender.setService("ignored-because-reused");
        appender.start();
        try {
            assertTrue(appender.isStarted());
            assertSame(preInitialised, appender.client());
            assertSame(preInitialised, Golog.get());
        } finally {
            appender.stop();
        }
        assertTrue(Golog.isInitialized(), "a reused client must not be shut down");
        assertSame(preInitialised, Golog.get());
        Golog.shutdown(1000);
    }

    @Test
    void picksUpAClientInitialisedAfterStart() {
        GologAppender appender = (GologAppender) context.getLogger(Logger.ROOT_LOGGER_NAME)
                .getAppender("GOLOG");
        assertNotNull(appender);
        Golog owned = Golog.get();
        assertSame(owned, appender.client());

        // The application (or a Spring Boot starter with a different
        // configuration) initialises the client later; Golog.init shuts the
        // appender's own client down. The appender must resolve the live client
        // per record instead of writing into the closed one.
        Golog replacement = Golog.init(GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("replacement-key")
                .service("replacement-svc")
                .instance("r1")
                .host("r")
                .flushIntervalMillis(10L)
                .shutdownHook(false)
                .build());
        assertFalse(owned == replacement);
        assertFalse(owned.enabled(), "the replaced client must be closed");

        logger().info("after re-init");
        assertTrue(replacement.flush(5000));
        Map<String, Object> record = find(logs(), "after re-init");
        assertNotNull(record, "the appender must report to the client registered later");
        assertEquals("replacement-svc", collector.requests().get(0).resource().get("service"));
        assertSame(replacement, Golog.liveOr(appender.client()));
    }

    @Test
    void invalidConfigurationIsReportedWithoutThrowing() {
        Golog.shutdown(1000);
        System.clearProperty("golog.endpoint");
        GologAppender appender = new GologAppender();
        appender.setContext(context);
        appender.setApiKey("k");
        appender.setService("svc");
        appender.start();
        assertFalse(appender.isStarted(), "invalid config must not start the appender");
        assertFalse(Golog.isInitialized());
        // Never throws when used anyway.
        appender.doAppend(logbackEvent("anything"));
        appender.stop();
    }

    private ch.qos.logback.classic.spi.ILoggingEvent logbackEvent(String message) {
        ch.qos.logback.classic.spi.LoggingEvent event =
                new ch.qos.logback.classic.spi.LoggingEvent();
        event.setMessage(message);
        event.setLevel(ch.qos.logback.classic.Level.INFO);
        event.setTimeStamp(System.currentTimeMillis());
        event.setLoggerName("test");
        event.setThreadName("main");
        return event;
    }
}
