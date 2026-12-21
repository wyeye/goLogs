package cn.wyeye.golog;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Configuration defaults, precedence and validation tests (docs/sdk-design.md §1.2). */
class ConfigTest {

    private static GologConfig.Builder minimal() {
        return GologConfig.builder()
                .endpoint("https://logs.example.com/")
                .apiKey("gl_test_key")
                .service("order-svc");
    }

    @Test
    void defaultsMatchTheDesign() {
        GologConfig c = minimal().build();
        assertEquals("https://logs.example.com", c.endpoint());
        assertEquals("order-svc", c.service());
        assertEquals("gl_test_key", c.apiKey());
        assertNotNull(c.instance());
        assertFalse(c.instance().isEmpty());
        assertEquals("", c.env());
        assertEquals("", c.version());
        assertNotNull(c.host());
        assertEquals(Level.INFO, c.minLevel());
        assertEquals(500, c.batchMaxRecords());
        assertEquals(1 << 20, c.batchMaxBytes());
        assertEquals(1000L, c.flushIntervalMillis());
        assertEquals(10000, c.queueSize());
        assertEquals(Compress.GZIP, c.compress());
        assertEquals(5000L, c.timeoutMillis());
        assertEquals(5, c.maxRetries());
        assertEquals(120000L, c.maxRetryAgeMillis());
        assertEquals(1.0d, c.traceSampleRatio(), 0.0001d);
        assertTrue(c.alwaysReportErrorSpans());
        assertTrue(c.enabled());
        assertEquals(CallerMode.AUTO, c.captureCaller());
        assertTrue(c.shutdownHook());
        assertEquals(GologConfig.DEFAULT_MASK_KEYS, c.maskKeys());
        assertTrue(c.maskKeys().contains("password"));
        assertTrue(c.maskKeys().contains("authorization"));
    }

    @Test
    void requiredFieldsAreValidated() {
        assertThrows(IllegalArgumentException.class, () -> GologConfig.builder().build());
        assertThrows(IllegalArgumentException.class,
                () -> GologConfig.builder().endpoint("https://x.example").build());
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> GologConfig.builder().build());
        assertTrue(e.getMessage().contains("endpoint"), e.getMessage());
        assertTrue(e.getMessage().contains("apiKey"), e.getMessage());
        assertTrue(e.getMessage().contains("service"), e.getMessage());
    }

    @Test
    void invalidValuesAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> minimal().endpoint("ftp://x").build());
        assertThrows(IllegalArgumentException.class, () -> minimal().apiKey("k\rInjected: x").build());
        assertThrows(IllegalArgumentException.class, () -> minimal().apiKey("k\nInjected: x").build());
        assertThrows(IllegalArgumentException.class, () -> minimal().apiKey("k\r\n").build());
        assertThrows(IllegalArgumentException.class, () -> minimal().endpoint("not a url").build());
        assertThrows(IllegalArgumentException.class, () -> minimal().service("bad service!").build());
        assertThrows(IllegalArgumentException.class, () -> minimal().service(".").build());
        assertThrows(IllegalArgumentException.class, () -> minimal().service("..").build());
        assertThrows(IllegalArgumentException.class, () -> minimal().queueSize(0).build());
        assertThrows(IllegalArgumentException.class, () -> minimal().batchMaxRecords(0).build());
        assertThrows(IllegalArgumentException.class, () -> minimal().batchMaxRecords(5001).build());
        assertThrows(IllegalArgumentException.class, () -> minimal().batchMaxBytes(0).build());
        assertThrows(IllegalArgumentException.class, () -> minimal().flushIntervalMillis(0).build());
        assertThrows(IllegalArgumentException.class, () -> minimal().timeoutMillis(0).build());
        assertThrows(IllegalArgumentException.class, () -> minimal().maxRetries(-1).build());
        assertThrows(IllegalArgumentException.class, () -> minimal().maxRetryAgeMillis(0).build());
        assertThrows(IllegalArgumentException.class, () -> minimal().traceSampleRatio(1.5d).build());
        assertThrows(IllegalArgumentException.class, () -> minimal().traceSampleRatio(-0.1d).build());
        assertThrows(IllegalArgumentException.class, () -> minimal().instance(repeat("x", 200)).build());
        assertThrows(IllegalArgumentException.class, () -> minimal().captureCaller("sometimes").build());
        assertThrows(IllegalArgumentException.class, () -> minimal().compress("zip").build());
        assertThrows(IllegalArgumentException.class, () -> minimal().minLevel("LOUD").build());
    }

    private static String repeat(String s, int n) {
        StringBuilder sb = new StringBuilder(s.length() * n);
        for (int i = 0; i < n; i++) {
            sb.append(s);
        }
        return sb.toString();
    }

    @Test
    void setNameRejectsUnknownPropertyAtBuildTime() {
        GologConfig.Builder b = minimal().set("golog.nonsense", "1");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, b::build);
        assertTrue(e.getMessage().contains("nonsense"), e.getMessage());
        IllegalArgumentException e2 = assertThrows(IllegalArgumentException.class,
                () -> minimal().set("golog.query.size", "abc").build());
        assertTrue(e2.getMessage().contains("queue-size") || e2.getMessage().contains("queuesize")
                || e2.getMessage().contains("query.size"), e2.getMessage());
    }

    @Test
    void propertySourcesPrecedence() {
        Map<String, String> props = new LinkedHashMap<String, String>();
        Map<String, String> env = new LinkedHashMap<String, String>();
        env.put("GOLOG_SERVICE", "env-svc");
        env.put("GOLOG_ENDPOINT", "https://env.example");
        env.put("GOLOG_QUEUE_SIZE", "77");
        env.put("GOLOG_MIN_LEVEL", "warn");
        props.put("golog.service", "prop-svc");
        props.put("golog.endpoint", "https://prop.example");

        GologConfig fromSources = GologConfig.fromSources(props, env).apiKey("k").build();
        assertEquals("prop-svc", fromSources.service());
        assertEquals("https://prop.example", fromSources.endpoint());
        assertEquals(77, fromSources.queueSize());
        assertEquals(Level.WARN, fromSources.minLevel());

        // Explicit setters win over properties and environment.
        GologConfig explicit = GologConfig.fromSources(props, env)
                .apiKey("k")
                .service("explicit-svc")
                .endpoint("https://explicit.example")
                .queueSize(5)
                .build();
        assertEquals("explicit-svc", explicit.service());
        assertEquals("https://explicit.example", explicit.endpoint());
        assertEquals(5, explicit.queueSize());
    }

    @Test
    void malformedPropertyValuesAreReportedAtBuildTime() {
        Map<String, String> env = new LinkedHashMap<String, String>();
        env.put("GOLOG_ENDPOINT", "https://x.example");
        env.put("GOLOG_API_KEY", "k");
        env.put("GOLOG_SERVICE", "s");
        env.put("GOLOG_QUEUE_SIZE", "many");
        env.put("GOLOG_TRACE_SAMPLE_RATIO", "often");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                GologConfig.fromSources(null, env)::build);
        assertTrue(e.getMessage().contains("GOLOG_QUEUE_SIZE"), e.getMessage());
        assertTrue(e.getMessage().contains("GOLOG_TRACE_SAMPLE_RATIO"), e.getMessage());
    }

    @Test
    void systemPropertiesOverrideEnvironment() {
        System.setProperty("golog.service", "sys-svc");
        try {
            GologConfig c = GologConfig.fromEnv()
                    .endpoint("https://x.example")
                    .apiKey("k")
                    .build();
            assertEquals("sys-svc", c.service());
        } finally {
            System.clearProperty("golog.service");
        }
    }

    @Test
    void durationsAcceptUnitsAndSeconds() {
        assertEquals(Long.valueOf(1000L), GologConfig.parseDurationMillis("1s"));
        assertEquals(Long.valueOf(500L), GologConfig.parseDurationMillis("500ms"));
        assertEquals(Long.valueOf(120000L), GologConfig.parseDurationMillis("2m"));
        assertEquals(Long.valueOf(3600000L), GologConfig.parseDurationMillis("1h"));
        assertEquals(Long.valueOf(5000L), GologConfig.parseDurationMillis("5"));
        assertEquals(Long.valueOf(1500L), GologConfig.parseDurationMillis(" 1500ms "));
        assertEquals(null, GologConfig.parseDurationMillis("soon"));
        assertEquals(null, GologConfig.parseDurationMillis(null));
    }

    @Test
    void maskKeysCanBeDisabledAndReplaced() {
        List<String> empty = minimal().maskKeys("").build().maskKeys();
        assertTrue(empty.isEmpty());

        List<String> custom = minimal().maskKeys("one, two").build().maskKeys();
        assertEquals(2, custom.size());
        assertEquals("one", custom.get(0));

        Map<String, String> env = new LinkedHashMap<String, String>();
        env.put("GOLOG_MASK_KEYS", "");
        env.put("GOLOG_ENDPOINT", "https://x.example");
        env.put("GOLOG_API_KEY", "k");
        env.put("GOLOG_SERVICE", "s");
        assertTrue(GologConfig.fromSources(null, env).build().maskKeys().isEmpty());
    }

    @Test
    void propertyNamesAreRelaxed() {
        GologConfig c = minimal()
                .set("golog.batch-max-records", "17")
                .set("batchMaxBytes", "2048")
                .set("golog.flushInterval", "250ms")
                .set("golog.trace_sample_ratio", "0.5")
                .set("golog.always-report-error-spans", "false")
                .set("golog.captureCaller", "always")
                .set("golog.shutdown-hook", "off")
                .set("golog.compress", "none")
                .build();
        assertEquals(17, c.batchMaxRecords());
        assertEquals(2048, c.batchMaxBytes());
        assertEquals(250L, c.flushIntervalMillis());
        assertEquals(0.5d, c.traceSampleRatio(), 0.0001d);
        assertFalse(c.alwaysReportErrorSpans());
        assertEquals(CallerMode.ALWAYS, c.captureCaller());
        assertFalse(c.shutdownHook());
        assertEquals(Compress.NONE, c.compress());
    }
}
