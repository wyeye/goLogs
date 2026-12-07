package cn.wyeye.golog.spring.boot2.itest;

import cn.wyeye.golog.internal.FakeCollector;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end test of the starter in a real Spring Boot application: servlet
 * filter, automatic logback appender, RestTemplate propagation,
 * {@code @Traced}, {@code @Async} propagation and the actuator endpoint.
 */
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(classes = DemoApp.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "golog.api-key=itest-key",
                "golog.service=integration-svc",
                "golog.instance=itest-1",
                "golog.flush-interval=30ms",
                "golog.shutdown-hook=false",
                "golog.shutdown-timeout=2s",
                "golog.web.exclude-paths=/actuator/**,/health",
                "management.endpoints.web.exposure.include=golog",
                "spring.application.name=starter-itest",
        })
class GologApplicationIntegrationTest {

    private static FakeCollector collector;

    @DynamicPropertySource
    static void gologProperties(DynamicPropertyRegistry registry) {
        registry.add("golog.endpoint", () -> collector().endpoint());
    }

    private static synchronized FakeCollector collector() {
        if (collector == null) {
            try {
                collector = new FakeCollector();
            } catch (java.io.IOException e) {
                throw new IllegalStateException(e);
            }
        }
        return collector;
    }

    @AfterAll
    static void closeCollector() {
        if (collector != null) {
            collector.close();
            collector = null;
        }
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void filterCreatesSpansAndCorrelatesLogs() throws Exception {
        String traceId = "5bd66ef5095369c7b0d1f8f4bd33716a";
        String parentSpanId = "c53292cdba81f85c";

        // Use a plain JDK client here: TestRestTemplate is built from the
        // application's RestTemplateBuilder, so the starter's interceptor would
        // create its own CLIENT span and replace the traceparent header.
        HttpURLConnection connection = (HttpURLConnection) new URL(
                restTemplate.getRootUri() + "/hello").openConnection();
        connection.setRequestProperty("traceparent",
                "00-" + traceId + "-" + parentSpanId + "-01");
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(5000);
        int status = connection.getResponseCode();
        String traceIdHeader = connection.getHeaderField("X-Trace-Id");
        String body = readBody(connection);
        connection.disconnect();

        assertEquals(200, status);
        assertEquals("hello", body);
        assertEquals(traceId, traceIdHeader);

        Map<String, Object> serverSpan = awaitSpan(traceId, "GET /hello");
        assertEquals(parentSpanId, serverSpan.get("parent_span_id"));
        assertEquals("SERVER", serverSpan.get("kind"));
        assertEquals(Long.valueOf(200L), attrs(serverSpan).get("http.status_code"));

        Map<String, Object> log = awaitLog(traceId, "hello from controller");
        assertEquals(serverSpan.get("span_id"), log.get("span_id"),
                "the log record must carry the SERVER span id");
    }

    @Test
    void restTemplateCreatesAClientSpanInTheSameTrace() {
        ResponseEntity<String> response = restTemplate.getForEntity("/call", String.class);
        assertEquals("call:hello:order-7", response.getBody());
        String traceId = response.getHeaders().getFirst("X-Trace-Id");
        assertNotNull(traceId, "the response must expose the trace id");

        Map<String, Object> serverSpan = awaitSpan(traceId, "GET /call");
        Map<String, Object> clientSpan = awaitSpanKind(traceId, "CLIENT");
        Map<String, Object> downstream = awaitSpan(traceId, "GET /hello");
        Map<String, Object> traced = awaitSpan(traceId, "OrderService.place");

        assertEquals(serverSpan.get("span_id"), clientSpan.get("parent_span_id"),
                "the CLIENT span must be a child of the /call SERVER span");
        assertEquals("GET 127.0.0.1", clientSpan.get("name"));
        assertEquals(clientSpan.get("span_id"), downstream.get("parent_span_id"),
                "the downstream SERVER span must continue the CLIENT span");
        assertEquals(serverSpan.get("span_id"), traced.get("parent_span_id"),
                "@Traced must create a child of the current span");
    }

    @Test
    void asyncWorkKeepsTheTraceContext() {
        ResponseEntity<String> response = restTemplate.getForEntity("/async", String.class);
        String traceId = response.getHeaders().getFirst("X-Trace-Id");
        assertNotNull(traceId);
        assertEquals("async:" + traceId, response.getBody(),
                "the @Async worker must see the request's trace context");

        Map<String, Object> log = awaitLog(traceId, "async work in trace " + traceId);
        assertNotNull(log.get("span_id"), "the async log must still carry the SERVER span id");
    }

    @Test
    void actuatorEndpointExposesTheCounters() {
        String body = restTemplate.getForObject("/actuator/golog", String.class);
        assertNotNull(body);
        assertTrue(body.contains("\"enqueued\""), body);
        assertTrue(body.contains("\"sent_records\""), body);
        assertTrue(body.contains("\"service\":\"integration-svc\""), body);
        assertFalse(body.contains("\"error\":\"unavailable\""), body);
    }

    // --- helpers ------------------------------------------------------------

    private static String readBody(HttpURLConnection connection) throws java.io.IOException {
        StringBuilder body = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                connection.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                body.append(line);
            }
        }
        return body.toString();
    }

    private static Map<String, Object> awaitSpan(String traceId, String name) {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (System.nanoTime() < deadline) {
            for (Map<String, Object> span : spans()) {
                if (traceId.equals(span.get("trace_id")) && name.equals(span.get("name"))) {
                    return span;
                }
            }
            FakeCollector.sleep(20L);
        }
        throw new AssertionError("span " + name + " of trace " + traceId + " not received; got " + spans());
    }

    private static Map<String, Object> awaitSpanKind(String traceId, String kind) {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (System.nanoTime() < deadline) {
            for (Map<String, Object> span : spans()) {
                if (traceId.equals(span.get("trace_id")) && kind.equals(span.get("kind"))) {
                    return span;
                }
            }
            FakeCollector.sleep(20L);
        }
        throw new AssertionError("span of kind " + kind + " not received; got " + spans());
    }

    private static Map<String, Object> awaitLog(String traceId, String message) {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (System.nanoTime() < deadline) {
            for (Map<String, Object> record : logs()) {
                if (traceId.equals(record.get("trace_id")) && message.equals(record.get("msg"))) {
                    return record;
                }
            }
            FakeCollector.sleep(20L);
        }
        throw new AssertionError("log \"" + message + "\" of trace " + traceId + " not received; got " + logs());
    }

    private static List<Map<String, Object>> spans() {
        return records("/spans");
    }

    private static List<Map<String, Object>> logs() {
        return records("/logs");
    }

    private static List<Map<String, Object>> records(String suffix) {
        List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
        for (FakeCollector.Request request : collector().requests()) {
            if (request.path.endsWith(suffix)) {
                out.addAll(request.records());
            }
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> attrs(Map<String, Object> span) {
        Object attrs = span.get("attrs");
        return attrs instanceof Map ? (Map<String, Object>) attrs : new HashMap<String, Object>();
    }
}
