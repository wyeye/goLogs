package cn.wyeye.golog.internal;

import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.LogEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Batching, headers, gzip and resource-block tests (docs/protocol.md §1–§2). */
class PipelineBatchingTest {

    private FakeCollector collector;
    private Pipeline pipeline;

    static GologConfig.Builder baseConfig(String endpoint) {
        return GologConfig.builder()
                .endpoint(endpoint)
                .apiKey("gl_test_key")
                .service("order-svc")
                .instance("pod-1")
                .env("test")
                .version("1.4.2")
                .flushIntervalMillis(20L)
                .batchMaxRecords(10)
                .queueSize(1000);
    }

    @BeforeEach
    void setUp() throws Exception {
        TestSupport.resetTuning();
        collector = new FakeCollector();
    }

    @AfterEach
    void tearDown() {
        if (pipeline != null) {
            pipeline.close(1000);
            pipeline = null;
        }
        if (collector != null) {
            collector.close();
            collector = null;
        }
    }

    private static LogEvent info(String msg) {
        return LogEvent.builder().level(Level.INFO).message(msg).build();
    }

    @Test
    void batchesByRecordCountAndSetsProtocolHeaders() {
        pipeline = Pipeline.start(baseConfig(collector.endpoint()).build());
        for (int i = 0; i < 25; i++) {
            pipeline.log(info("m" + i));
        }
        assertTrue(pipeline.flush(5000), "flush should drain the queue");

        List<FakeCollector.Request> requests = collector.requests();
        assertTrue(requests.size() >= 2, "expected several batches, got " + requests.size());
        int total = 0;
        Set<String> batchIds = new HashSet<String>();
        for (FakeCollector.Request r : requests) {
            assertEquals("/api/v1/ingest/logs", r.path);
            assertEquals("POST", r.method);
            assertEquals("Bearer gl_test_key", r.authorization);
            assertEquals("application/json; charset=utf-8", r.contentType);
            assertEquals("golog-java/0.1.0", r.userAgent);
            assertNotNull(r.batchId);
            assertEquals(r.batchId, r.bodyBatchId(), "header and body batch id must match");
            assertTrue(r.batchId.matches("[0-9A-HJKMNP-TV-Z]{26}"), r.batchId);
            assertTrue(batchIds.add(r.batchId), "batch ids must be unique");
            assertTrue(r.records().size() <= 10, "batch limit respected");
            assertTrue(r.payload.length > 0);
            Map<String, Object> resource = r.resource();
            assertEquals("order-svc", resource.get("service"));
            assertEquals("pod-1", resource.get("instance"));
            assertEquals("test", resource.get("env"));
            assertEquals("1.4.2", resource.get("version"));
            assertEquals("java", resource.get("lang"));
            assertEquals("golog-java/0.1.0", resource.get("sdk"));
            assertNotNull(resource.get("host"));
            assertEquals(1L, r.json.get("v"));
            total += r.records().size();
        }
        assertEquals(25, total);
        assertEquals(25, pipeline.stats().sentRecords());
        assertTrue(pipeline.stats().sentBatches() >= 2);
        assertEquals(0, pipeline.stats().droppedTotal());
    }

    @Test
    void batchesByByteBudget() {
        pipeline = Pipeline.start(baseConfig(collector.endpoint())
                .batchMaxRecords(500)
                .batchMaxBytes(200)
                .build());
        for (int i = 0; i < 6; i++) {
            pipeline.log(info("0123456789012345678901234567890123456789")); // ~85 bytes/item
        }
        assertTrue(pipeline.flush(5000));
        int total = 0;
        for (FakeCollector.Request r : collector.requests()) {
            assertTrue(r.records().size() <= 2, "byte budget should limit records per batch");
            total += r.records().size();
        }
        assertEquals(6, total);
    }

    @Test
    void gzipCompressionIsAppliedAndBodiesStayReadable() {
        pipeline = Pipeline.start(baseConfig(collector.endpoint()).compress(cn.wyeye.golog.Compress.GZIP).build());
        pipeline.log(info("compressed"));
        assertTrue(pipeline.flush(5000));
        FakeCollector.Request r = collector.requests().get(0);
        assertEquals("gzip", r.contentEncoding);
        assertTrue(r.payload.length < r.body.length + 50);
        assertEquals("compressed", r.records().get(0).get("msg"));
    }

    @Test
    void noCompressionSendsPlainJson() {
        pipeline = Pipeline.start(baseConfig(collector.endpoint()).compress(cn.wyeye.golog.Compress.NONE).build());
        pipeline.log(info("plain"));
        assertTrue(pipeline.flush(5000));
        FakeCollector.Request r = collector.requests().get(0);
        assertNull(r.contentEncoding);
        assertTrue(Arrays.equals(r.payload, r.body));
    }

    @Test
    void minLevelFiltersRecords() {
        pipeline = Pipeline.start(baseConfig(collector.endpoint()).minLevel(Level.WARN).build());
        assertFalse(pipeline.log(info("ignored")));
        pipeline.log(LogEvent.of(Level.WARN, "kept"));
        assertTrue(pipeline.flush(5000));
        List<FakeCollector.Request> requests = collector.requests();
        assertEquals(1, requests.size());
        assertEquals("kept", requests.get(0).records().get(0).get("msg"));
        assertEquals(1, pipeline.stats().enqueued());
    }

    @Test
    void maskingIsAppliedToLogFields() {
        pipeline = Pipeline.start(baseConfig(collector.endpoint()).build());
        Map<String, Object> fields = new LinkedHashMap<String, Object>();
        fields.put("Password", "hunter2");
        fields.put("db.token", "abc");
        fields.put("order_id", 42);
        fields.put("nested", nested());
        pipeline.log(LogEvent.builder().level(Level.INFO).message("mask")
                .fields(fields).build());
        assertTrue(pipeline.flush(5000));
        Map<String, Object> got = JsonTest.asMap(collector.requests().get(0).records().get(0).get("fields"));
        assertEquals("***", got.get("Password"));
        assertEquals("***", got.get("db.token"));
        assertEquals(42L, got.get("order_id"));
        assertEquals("{\"a\":1}", got.get("nested"));
    }

    private static Map<String, Object> nested() {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("a", 1);
        return m;
    }

    @Test
    void spansUseTheirOwnEndpointAndBatch() {
        pipeline = Pipeline.start(baseConfig(collector.endpoint()).build());
        WireSpan span = new WireSpan();
        span.traceId = "4bf92f3577b34da6a3ce929d0e0e4736";
        span.spanId = "00f067aa0ba902b7";
        span.name = "POST /orders";
        span.kind = cn.wyeye.golog.SpanKind.SERVER;
        span.startUs = 1735689600100000L;
        span.durationUs = 53456L;
        span.status = cn.wyeye.golog.SpanStatus.ERROR;
        span.statusMessage = "SQLTimeoutException";
        Map<String, Object> attrs = new LinkedHashMap<String, Object>();
        attrs.put("http.method", "POST");
        attrs.put("password", "x");
        span.attrs = Fields.build(attrs, GologConfig.DEFAULT_MASK_KEYS);
        pipeline.submitSpan(span, Level.WARN);
        pipeline.log(info("log"));
        assertTrue(pipeline.flush(5000));

        FakeCollector.Request logRequest = null;
        FakeCollector.Request spanRequest = null;
        for (FakeCollector.Request r : collector.requests()) {
            if (r.path.startsWith("/api/v1/ingest/spans")) {
                spanRequest = r;
            } else {
                logRequest = r;
            }
        }
        assertNotNull(spanRequest, "span batch expected");
        assertNotNull(logRequest, "log batch expected");
        Map<String, Object> got = spanRequest.records().get(0);
        assertEquals("4bf92f3577b34da6a3ce929d0e0e4736", got.get("trace_id"));
        assertEquals("00f067aa0ba902b7", got.get("span_id"));
        assertEquals("POST /orders", got.get("name"));
        assertEquals("SERVER", got.get("kind"));
        assertEquals(1735689600100000L, got.get("start_us"));
        assertEquals(53456L, got.get("duration_us"));
        assertEquals("ERROR", got.get("status"));
        assertEquals("SQLTimeoutException", got.get("status_message"));
        Map<String, Object> gotAttrs = JsonTest.asMap(got.get("attrs"));
        assertEquals("POST", gotAttrs.get("http.method"));
        assertEquals("***", gotAttrs.get("password"));
        assertEquals(2, pipeline.stats().sentRecords());
    }

    @Test
    void closeStillHonoursBatchMaxBytes() {
        pipeline = Pipeline.start(baseConfig(collector.endpoint())
                .batchMaxRecords(500)
                .batchMaxBytes(100)
                .build());
        for (int i = 0; i < 5; i++) {
            pipeline.log(info(repeat("x", 200)));
        }
        assertTrue(pipeline.close(5000));
        assertTrue(collector.requestCount() >= 5,
                "close must not merge oversized records into one 413 batch");
        for (FakeCollector.Request r : collector.requests()) {
            assertEquals(1, r.records().size());
        }
        assertEquals(5, pipeline.stats().sentRecords());
    }

    private static String repeat(String s, int n) {
        StringBuilder sb = new StringBuilder(s.length() * n);
        for (int i = 0; i < n; i++) {
            sb.append(s);
        }
        return sb.toString();
    }

    @Test
    void disabledPipelineIgnoresEverything() {
        pipeline = Pipeline.start(baseConfig(collector.endpoint()).enabled(false).build());
        assertFalse(pipeline.log(info("x")));
        assertTrue(pipeline.flush(1000));
        assertTrue(pipeline.close(1000));
        assertEquals(0, collector.requestCount());
        assertEquals(0, pipeline.stats().enqueued());
    }

    @Test
    void endpointPathPrefixIsKept() {
        // A Collector behind a path prefix (server http.base_path) is addressed
        // with it: the endpoint path is part of the base URL.
        pipeline = Pipeline.start(baseConfig(collector.endpoint() + "/gologs").build());
        pipeline.log(info("prefixed"));
        assertTrue(pipeline.flush(5000), "flush should drain the queue");

        List<FakeCollector.Request> requests = collector.requests();
        assertEquals(1, requests.size());
        assertEquals("/gologs/api/v1/ingest/logs", requests.get(0).path);
    }
}
