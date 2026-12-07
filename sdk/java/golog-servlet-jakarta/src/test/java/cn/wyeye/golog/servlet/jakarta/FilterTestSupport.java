package cn.wyeye.golog.servlet.jakarta;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.internal.FakeCollector;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Test harness: a goLogs client pointed at an in-process fake Collector, plus
 * helpers to read the spans/logs that actually reached the wire.
 */
final class FilterTestSupport implements AutoCloseable {

    final FakeCollector collector;
    final Golog client;

    FilterTestSupport() throws IOException {
        this(GologConfig.builder());
    }

    FilterTestSupport(GologConfig.Builder builder) throws IOException {
        collector = new FakeCollector();
        client = Golog.init(builder
                .endpoint(collector.endpoint())
                .apiKey("test-key")
                .service("itest")
                .instance("i1")
                .host("localhost")
                .flushIntervalMillis(50L)
                .batchMaxRecords(100)
                .queueSize(1000)
                .shutdownHook(false)
                .build());
    }

    /** Flushes the client so that everything queued reached the collector. */
    void flush() {
        client.flush(5000L);
    }

    /** All span records received so far (flushes first). */
    List<Map<String, Object>> spans() {
        flush();
        List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
        for (FakeCollector.Request request : collector.requests()) {
            if (request.path.endsWith("/spans")) {
                out.addAll(request.records());
            }
        }
        return out;
    }

    /** All log records received so far (flushes first). */
    List<Map<String, Object>> logs() {
        flush();
        List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
        for (FakeCollector.Request request : collector.requests()) {
            if (request.path.endsWith("/logs")) {
                out.addAll(request.records());
            }
        }
        return out;
    }

    /** The single expected span. */
    Map<String, Object> onlySpan() {
        List<Map<String, Object>> spans = spans();
        if (spans.size() != 1) {
            throw new AssertionError("expected exactly one span, got " + spans);
        }
        return spans.get(0);
    }

    /** The span with the given name, or {@code null}. */
    Map<String, Object> spanNamed(String name) {
        for (Map<String, Object> span : spans()) {
            if (name.equals(span.get("name"))) {
                return span;
            }
        }
        return null;
    }

    /** The {@code attrs} map of a span record. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> attrs(Map<String, Object> span) {
        Object attrs = span.get("attrs");
        return attrs instanceof Map ? (Map<String, Object>) attrs : new LinkedHashMap<String, Object>();
    }

    /** A valid W3C traceparent value. */
    static String traceparent(String traceId, String spanId, boolean sampled) {
        return "00-" + traceId + "-" + spanId + "-" + (sampled ? "01" : "00");
    }

    @Override
    public void close() {
        try {
            client.close(1000L);
        } finally {
            collector.close();
        }
    }
}
