package cn.wyeye.golog.spring.boot2.itest;

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import cn.wyeye.golog.Golog;
import cn.wyeye.golog.internal.FakeCollector;
import cn.wyeye.golog.logback.GologAppender;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.annotation.DirtiesContext;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression test for the "logback appender + Spring Boot starter" double
 * initialisation (docs/examples.md §5 of the T15 report).
 *
 * <p>The logging configuration ({@code logback-golog-bootstrap.xml}) declares a
 * {@link GologAppender}, which logback starts <em>before</em> the Spring context
 * exists: the appender initialises the process-wide client. The starter must
 * then reuse that client ({@code Golog.initOrReuse}) instead of calling
 * {@code Golog.init} again — which shuts the previous client down and leaves the
 * appender with a closed client that silently drops every record.</p>
 *
 * <p>The test therefore asserts that <b>spans and logs</b> arrive and that the
 * appender still reports to the registered client.</p>
 */
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(classes = DemoApp.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                // Logback declares the GologAppender (bootstraps before Spring).
                "logging.config=classpath:logback-golog-bootstrap.xml",
                // The starter's configuration must match the appender's exactly,
                // so that Golog.initOrReuse shares the appender's client.
                "golog.api-key=itest-key",
                "golog.service=bootstrap-svc",
                "golog.instance=itest-bootstrap",
                "golog.env=dev",
                "golog.version=1.0.0",
                "golog.capture-caller=always",
                "golog.flush-interval=30ms",
                // The appender comes from the logging configuration, not the starter.
                "golog.appender.enabled=false",
                "golog.web.exclude-paths=/actuator/**,/health",
                "spring.application.name=bootstrap-itest",
        })
class GologAppenderBootstrapTest {

    private static final FakeCollector COLLECTOR = startCollector();

    static {
        // A system property is visible both to logback (when it starts the
        // appender during logging bootstrap, before any Spring context exists)
        // and to Boot's relaxed binding of golog.endpoint, so the starter and the
        // appender build the same configuration.
        System.setProperty("golog.endpoint", COLLECTOR.endpoint());
    }

    private static FakeCollector startCollector() {
        try {
            return new FakeCollector();
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @AfterAll
    static void stopCollector() {
        // Detach the appender declared in the logging configuration so that it
        // does not leak into the other test classes of this JVM.
        try {
            LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
            ch.qos.logback.classic.Logger root =
                    context.getLogger(Logger.ROOT_LOGGER_NAME);
            Appender<ILoggingEvent> appender = root.getAppender("GOLOG");
            if (appender != null) {
                root.detachAppender(appender);
            }
        } catch (Throwable ignored) {
            // Best effort: the JVM is going away anyway.
        }
        COLLECTOR.close();
        System.clearProperty("golog.endpoint");
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void appenderAndStarterShareOneClientSoLogsAndSpansArrive() throws Exception {
        String traceId = "5bd66ef5095369c7b0d1f8f4bd33716a";
        String parentSpanId = "c53292cdba81f85c";

        // Plain JDK client: TestRestTemplate would add a CLIENT span of its own.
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

        // 1) spans arrive (the servlet filter uses the shared client)
        Map<String, Object> span = awaitSpan(traceId, "GET /hello");
        assertEquals("SERVER", span.get("kind"));
        assertEquals(parentSpanId, span.get("parent_span_id"));

        // 2) logs arrive (the logback appender uses the very same client)
        Map<String, Object> log = awaitLog(traceId, "hello from controller");
        assertEquals(span.get("span_id"), log.get("span_id"),
                "the log record must carry the SERVER span id");
    }

    @Test
    void theDeclaredAppenderIsStillBoundToTheRegisteredClient() {
        Golog appenderClient = declaredAppender().client();
        assertNotNull(appenderClient, "the appender must have a client");
        assertTrue(appenderClient.enabled(),
                "a re-initialised client would have closed the appender's client");
        assertSame(Golog.get(), appenderClient,
                "the appender and the starter must share one client");
        assertTrue(appenderClient.isRegistered(),
                "the appender's client must still be the process-wide client");
        assertEquals("bootstrap-svc", appenderClient.service());
    }

    private static GologAppender declaredAppender() {
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        Appender<ILoggingEvent> appender =
                context.getLogger(Logger.ROOT_LOGGER_NAME).getAppender("GOLOG");
        assertNotNull(appender, "logback-golog-bootstrap.xml must declare the GOLOG appender");
        assertTrue(appender instanceof GologAppender,
                "expected a GologAppender, got " + appender.getClass());
        return (GologAppender) appender;
    }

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
            for (Map<String, Object> span : records("/spans")) {
                if (traceId.equals(span.get("trace_id")) && name.equals(span.get("name"))) {
                    return span;
                }
            }
            FakeCollector.sleep(20L);
        }
        throw new AssertionError("span " + name + " of trace " + traceId + " not received");
    }

    private static Map<String, Object> awaitLog(String traceId, String message) {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (System.nanoTime() < deadline) {
            for (Map<String, Object> record : records("/logs")) {
                if (traceId.equals(record.get("trace_id")) && message.equals(record.get("msg"))) {
                    return record;
                }
            }
            FakeCollector.sleep(20L);
        }
        throw new AssertionError("log \"" + message + "\" of trace " + traceId
                + " not received (records: " + records("/logs") + ")");
    }

    private static List<Map<String, Object>> records(String suffix) {
        List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
        for (FakeCollector.Request request : COLLECTOR.requests()) {
            if (request.path.endsWith(suffix)) {
                out.addAll(request.records());
            }
        }
        return out;
    }
}
