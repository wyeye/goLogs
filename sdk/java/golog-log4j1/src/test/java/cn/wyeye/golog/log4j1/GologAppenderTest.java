package cn.wyeye.golog.log4j1;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Scope;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.TraceContextHolder;
import cn.wyeye.golog.internal.FakeCollector;
import org.apache.log4j.Appender;
import org.apache.log4j.LogManager;
import org.apache.log4j.Logger;
import org.apache.log4j.MDC;
import org.apache.log4j.PropertyConfigurator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end tests of the log4j 1.x appender through a real log4j.properties. */
class GologAppenderTest {

    private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String SPAN_ID = "00f067aa0ba902b7";

    private FakeCollector collector;
    private Appender appender;

    @BeforeEach
    void setUp() throws Exception {
        Golog.shutdown(500);
        TraceContextHolder.clear();
        clearMdc();
        LogManager.resetConfiguration();
        collector = new FakeCollector();
        System.setProperty("golog.endpoint", collector.endpoint());

        Properties properties = new Properties();
        try (InputStream in = getClass().getResourceAsStream("/log4j1-appender-test.properties")) {
            assertNotNull(in, "test log4j.properties must be on the classpath");
            properties.load(in);
        }
        PropertyConfigurator.configure(properties);

        appender = Logger.getRootLogger().getAppender("GOLOG");
        assertNotNull(appender, "the Golog appender must be created from log4j.properties");
        assertTrue(appender instanceof GologAppender);
        assertTrue(Golog.isInitialized(), "appender must initialise the SDK");
    }

    @AfterEach
    void tearDown() {
        try {
            TraceContextHolder.clear();
            clearMdc();
            if (appender != null) {
                appender.close();
                appender = null;
            }
            LogManager.resetConfiguration();
        } finally {
            Golog.shutdown(1000);
            System.clearProperty("golog.endpoint");
            if (collector != null) {
                collector.close();
                collector = null;
            }
        }
    }

    /** MDC.clear() only exists in log4j 1.2.12+; remove keys via the context. */
    private static void clearMdc() {
        java.util.Hashtable<?, ?> context = MDC.getContext();
        if (context == null) {
            return;
        }
        for (Object key : new java.util.ArrayList<Object>(context.keySet())) {
            MDC.remove(String.valueOf(key));
        }
    }

    private static Logger logger() {
        return Logger.getLogger("com.acme.OrderService");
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
        List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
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
            log.info("hello");
            log.warn("careful");
            log.error("create order failed",
                    new IllegalStateException("root cause", new IllegalArgumentException("inner")));
        } finally {
            MDC.remove("order_id");
            MDC.remove("password");
        }
        assertTrue(Golog.get().flush(5000), "appender client must flush");
        assertTrue(collector.recordsReceived() >= 3, "expected three records, got "
                + collector.recordsReceived());

        List<Map<String, Object>> records = logs();
        Map<String, Object> info = find(records, "hello");
        assertNotNull(info);
        assertEquals("INFO", info.get("level"));
        assertEquals("hello", info.get("msg"));
        assertEquals("com.acme.OrderService", info.get("logger"));
        assertNotNull(info.get("thread"));
        assertEquals(TRACE_ID, info.get("trace_id"));
        assertEquals(SPAN_ID, info.get("span_id"));
        long tsUs = ((Number) info.get("ts_us")).longValue();
        long nowUs = System.currentTimeMillis() * 1000L;
        assertTrue(Math.abs(nowUs - tsUs) < 300_000_000L,
                "ts_us must be the wall clock in microseconds: " + tsUs);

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
        assertTrue(stack.contains("Caused by: java.lang.IllegalArgumentException: inner"), stack);

        Map<String, Object> resource = collector.requests().get(0).resource();
        assertEquals("log4j1-test", resource.get("service"));
        assertEquals("pod-1", resource.get("instance"));
        assertEquals("test", resource.get("env"));
        assertEquals("9.9.9", resource.get("version"));
    }

    @Test
    void traceLevelMapsToDebug() {
        // TRACE does not exist in log4j 1.2.11, so resolve it at runtime.
        logger().log(org.apache.log4j.Level.toLevel("TRACE"), "trace message");
        assertTrue(Golog.get().flush(5000));
        Map<String, Object> record = find(logs(), "trace message");
        assertNotNull(record);
        assertEquals("DEBUG", record.get("level"));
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

        MDC.put("trace_id", TRACE_ID);
        MDC.put("span_id", SPAN_ID);
        logger().info("from mdc");
        MDC.remove("trace_id");
        MDC.remove("span_id");
        assertTrue(Golog.get().flush(5000));
        Map<String, Object> record = find(logs(), "from mdc");
        assertEquals(TRACE_ID, record.get("trace_id"));
        assertEquals(SPAN_ID, record.get("span_id"));
    }

    @Test
    void closeRemovesListenerAndShutsOwnClientDown() {
        GologAppender gologAppender = (GologAppender) appender;
        Golog client = Golog.get();
        assertSame(client, gologAppender.client());
        gologAppender.close();
        assertNull(gologAppender.client());
        assertFalse(Golog.isInitialized(), "appender-owned client must be shut down");

        TraceContext ctx = new TraceContext(TRACE_ID, SPAN_ID, true);
        try (Scope ignored = TraceContextHolder.attach(ctx)) {
            assertNull(MDC.get("trace_id"), "listener must be removed on close");
        }
        appender = null;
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
        GologAppender custom = new GologAppender();
        custom.setName("GOLOG2");
        custom.setEndpoint(collector.endpoint());
        custom.setApiKey("log4j1-test-key");
        custom.setService("ignored-because-reused");
        custom.activateOptions();
        try {
            assertSame(preInitialised, custom.client());
            assertSame(preInitialised, Golog.get());
        } finally {
            custom.close();
        }
        assertTrue(Golog.isInitialized(), "a reused client must not be shut down");
        Golog.shutdown(1000);
    }

    @Test
    void startsFromGologPropertiesWhenAppenderPropertiesAreOmitted() {
        // Simplest setup: log4j.properties only names the appender class and
        // GOLOG_* (here: golog.* system properties) supply endpoint/key/service.
        Logger.getRootLogger().removeAppender(appender);
        appender.close();
        appender = null;
        assertFalse(Golog.isInitialized());
        System.setProperty("golog.endpoint", collector.endpoint());
        System.setProperty("golog.api-key", "env-key");
        System.setProperty("golog.service", "env-svc");

        GologAppender bare = new GologAppender();
        bare.setName("BARE");
        bare.setFlushIntervalMillis(10L);
        bare.activateOptions();
        Logger root = Logger.getRootLogger();
        root.addAppender(bare);
        try {
            assertNotNull(bare.client(), "endpoint/key/service must come from GOLOG_*");
            Logger.getLogger("bare").warn("bare warn");
            assertTrue(Golog.get().flush(5000));
            Map<String, Object> record = find(logs(), "bare warn");
            assertNotNull(record);
            Map<String, Object> resource = collector.requests()
                    .get(collector.requestCount() - 1).resource();
            assertEquals("env-svc", resource.get("service"));
        } finally {
            root.removeAppender(bare);
            bare.close();
            System.clearProperty("golog.endpoint");
            System.clearProperty("golog.api-key");
            System.clearProperty("golog.service");
        }
    }

    @Test
    void configuresFromLog4jXml() throws Exception {
        // log4j.xml (DOMConfigurator) is the other configuration style used by
        // the legacy applications; it must map <param> elements to the setters.
        Logger.getRootLogger().removeAppender(appender);
        appender.close();
        appender = null;
        LogManager.resetConfiguration();
        assertFalse(Golog.isInitialized());

        try (InputStream in = getClass().getResourceAsStream("/log4j1-appender-test.xml")) {
            assertNotNull(in, "test log4j.xml must be on the classpath");
            java.io.File file = java.io.File.createTempFile("golog-log4j1-appender", ".xml");
            file.deleteOnExit();
            java.nio.file.Files.copy(in, file.toPath(),
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            org.apache.log4j.xml.DOMConfigurator.configure(file.toURI().toURL());
        }

        appender = Logger.getRootLogger().getAppender("GOLOG");
        assertNotNull(appender, "the Golog appender must be created from log4j.xml");
        assertTrue(Golog.isInitialized(), "log4j.xml must initialise the SDK");

        Logger.getLogger("xml").warn("xml warn");
        assertTrue(Golog.get().flush(5000));
        Map<String, Object> record = find(logs(), "xml warn");
        assertNotNull(record);
        assertEquals("WARN", record.get("level"));
        Map<String, Object> resource = collector.requests()
                .get(collector.requestCount() - 1).resource();
        assertEquals("log4j1-xml-test", resource.get("service"));
        assertEquals("pod-xml", resource.get("instance"));
    }

    @Test
    void invalidConfigurationIsReportedWithoutThrowing() {
        Golog.shutdown(1000);
        System.clearProperty("golog.endpoint");
        GologAppender custom = new GologAppender();
        custom.setName("BAD");
        custom.setApiKey("k");
        custom.setService("svc");
        custom.activateOptions();
        assertNull(custom.client(), "invalid config must not start the appender");
        custom.close();
    }

    @Test
    void addedWithoutActivationStillStartsLazily() {
        // A programmatic addAppender() does not call activateOptions(); append()
        // must start the appender on first use.
        GologAppender custom = new GologAppender();
        custom.setName("LAZY");
        custom.setEndpoint(collector.endpoint());
        custom.setApiKey("log4j1-test-key");
        custom.setService("lazy-svc");
        custom.setFlushIntervalMillis(10L);
        Logger root = Logger.getRootLogger();
        root.addAppender(custom);
        try {
            Logger.getLogger("lazy").warn("lazy warn");
            assertNotNull(custom.client(), "append() must start the appender");
            assertTrue(Golog.get().flush(5000));
            Map<String, Object> record = find(logs(), "lazy warn");
            assertNotNull(record);
        } finally {
            root.removeAppender(custom);
            custom.close();
        }
    }
}
