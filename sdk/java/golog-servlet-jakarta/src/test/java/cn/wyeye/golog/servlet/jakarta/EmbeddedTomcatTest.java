package cn.wyeye.golog.servlet.jakarta;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.internal.FakeCollector;
import cn.wyeye.golog.logback.GologAppender;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.Logger;
import org.apache.catalina.Context;
import org.apache.catalina.startup.Tomcat;
import org.apache.tomcat.util.descriptor.web.FilterDef;
import org.apache.tomcat.util.descriptor.web.FilterMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end test in a real servlet container (embedded Tomcat 9): the filter
 * runs as a real {@code Filter}, a servlet logs through logback, and the spans
 * and log records must reach a fake Collector with the propagated parent.
 */
class EmbeddedTomcatTest {

    private static final String TRACE_ID = "0af7651916cd43dd8448eb211c80319c";
    private static final String PARENT_SPAN_ID = "b7ad6b7169203331";

    private FakeCollector collector;
    private Golog client;
    private Tomcat tomcat;
    private LoggerContext loggerContext;
    private Logger rootLogger;
    private GologAppender appender;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        collector = new FakeCollector();
        client = Golog.init(GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("test-key")
                .service("tomcat-itest")
                .instance("i1")
                .host("localhost")
                .flushIntervalMillis(50L)
                .batchMaxRecords(100)
                .shutdownHook(false)
                .build());

        loggerContext = (LoggerContext) LoggerFactory.getILoggerFactory();
        rootLogger = loggerContext.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        appender = new GologAppender();
        // Even when the appender reuses the initialised client it validates its
        // own configuration, so the mandatory options are set explicitly.
        appender.setEndpoint(collector.endpoint());
        appender.setApiKey("test-key");
        appender.setService("tomcat-itest");
        appender.setContext(loggerContext);
        appender.start();
        rootLogger.addAppender(appender);

        File baseDir = new File("target/tomcat-" + System.nanoTime());
        File docBase = new File(baseDir, "docbase");
        assertTrue(docBase.mkdirs() || docBase.isDirectory());

        tomcat = new Tomcat();
        tomcat.setBaseDir(baseDir.getAbsolutePath());
        tomcat.setPort(0);
        tomcat.getConnector();
        Context context = tomcat.addContext("", docBase.getAbsolutePath());
        Tomcat.addServlet(context, "hello", new HelloServlet());
        context.addServletMappingDecoded("/hello", "hello");

        FilterDef filterDef = new FilterDef();
        filterDef.setFilterName("golog");
        filterDef.setFilter(new GologFilter(client));
        context.addFilterDef(filterDef);
        FilterMap filterMap = new FilterMap();
        filterMap.setFilterName("golog");
        filterMap.addURLPattern("/*");
        context.addFilterMap(filterMap);

        tomcat.start();
        port = tomcat.getConnector().getLocalPort();
    }

    @AfterEach
    void tearDown() throws Exception {
        try {
            if (appender != null) {
                rootLogger.detachAppender(appender);
                appender.stop();
            }
        } finally {
            if (tomcat != null) {
                tomcat.stop();
                tomcat.destroy();
            }
            if (client != null) {
                client.close(1000L);
            }
            if (collector != null) {
                collector.close();
            }
        }
    }

    @Test
    void servletRequestProducesServerSpanAndCorrelatedLog() throws Exception {
        HttpURLConnection connection = (HttpURLConnection) new URL("http://127.0.0.1:" + port + "/hello?x=1")
                .openConnection();
        connection.setRequestMethod("GET");
        connection.setRequestProperty("traceparent",
                FilterTestSupport.traceparent(TRACE_ID, PARENT_SPAN_ID, true));
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(5000);

        int status = connection.getResponseCode();
        String traceIdHeader = connection.getHeaderField("X-Trace-Id");
        StringBuilder body = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(connection.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                body.append(line);
            }
        }
        connection.disconnect();

        assertEquals(200, status);
        assertEquals("hello", body.toString());
        assertEquals(TRACE_ID, traceIdHeader, "X-Trace-Id must be exposed to the caller");

        client.flush(5000L);

        Map<String, Object> serverSpan = null;
        for (FakeCollector.Request request : collector.requests()) {
            if (!request.path.endsWith("/spans")) {
                continue;
            }
            for (Map<String, Object> record : request.records()) {
                if ("GET /hello".equals(record.get("name"))) {
                    serverSpan = record;
                }
            }
        }
        assertNotNull(serverSpan, "SERVER span must reach the collector: " + collector.requests());
        assertEquals(TRACE_ID, serverSpan.get("trace_id"));
        assertEquals(PARENT_SPAN_ID, serverSpan.get("parent_span_id"));
        assertEquals("SERVER", serverSpan.get("kind"));
        assertEquals(Long.valueOf(200L), FilterTestSupport.attrs(serverSpan).get("http.status_code"));

        String spanId = String.valueOf(serverSpan.get("span_id"));
        Map<String, Object> logRecord = null;
        for (FakeCollector.Request request : collector.requests()) {
            if (!request.path.endsWith("/logs")) {
                continue;
            }
            for (Map<String, Object> record : request.records()) {
                if ("handled inside the servlet".equals(record.get("msg"))) {
                    logRecord = record;
                }
            }
        }
        assertNotNull(logRecord, "the servlet log must reach the collector: " + collector.requests());
        assertEquals(TRACE_ID, logRecord.get("trace_id"));
        assertEquals(spanId, logRecord.get("span_id"),
                "the log must carry the SERVER span id (MDC mirroring)");
        assertTrue(logRecord.containsKey("ts_us"));

        List<Map<String, Object>> spans = new java.util.ArrayList<Map<String, Object>>();
        for (FakeCollector.Request request : collector.requests()) {
            if (request.path.endsWith("/spans")) {
                spans.addAll(request.records());
            }
        }
        assertEquals(1, spans.size(), "one request must produce exactly one SERVER span");
    }

    /** Servlet that logs one line (through logback) and answers {@code hello}. */
    private static final class HelloServlet extends HttpServlet {

        @Override
        protected void doGet(HttpServletRequest request, HttpServletResponse response)
                throws java.io.IOException {
            LoggerFactory.getLogger("itest.HelloServlet").info("handled inside the servlet");
            response.setStatus(200);
            response.setContentType("text/plain");
            response.getWriter().write("hello");
            assertNotNull(request.getHeader("traceparent"));
        }
    }
}
