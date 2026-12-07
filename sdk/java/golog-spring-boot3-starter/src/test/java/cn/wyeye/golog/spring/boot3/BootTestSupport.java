package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.internal.FakeCollector;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Shared helpers for the starter tests (fake Collector access, spans, logging). */
final class BootTestSupport {

    private BootTestSupport() {
    }

    /** Creates and registers a client pointed at {@code collector}. */
    static Golog client(FakeCollector collector) {
        return client(collector, GologConfig.builder());
    }

    /** Creates and registers a client pointed at {@code collector}. */
    static Golog client(FakeCollector collector, GologConfig.Builder builder) {
        return Golog.init(builder
                .endpoint(collector.endpoint())
                .apiKey("test-key")
                .service("boot-itest")
                .instance("i1")
                .host("localhost")
                .flushIntervalMillis(30L)
                .batchMaxRecords(100)
                .queueSize(1000)
                .shutdownHook(false)
                .build());
    }

    /** Flushes {@code client} and returns every span that reached the collector. */
    static List<Map<String, Object>> spans(FakeCollector collector, Golog client) {
        flush(client);
        List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
        for (FakeCollector.Request request : collector.requests()) {
            if (request.path.endsWith("/spans")) {
                out.addAll(request.records());
            }
        }
        return out;
    }

    /** Flushes {@code client} and returns every log record that reached the collector. */
    static List<Map<String, Object>> logs(FakeCollector collector, Golog client) {
        flush(client);
        List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
        for (FakeCollector.Request request : collector.requests()) {
            if (request.path.endsWith("/logs")) {
                out.addAll(request.records());
            }
        }
        return out;
    }

    /**
     * Reads the log records that reached the collector without flushing a client
     * (used to prove that the context shutdown flushed the queue).
     */
    static List<Map<String, Object>> logsFrom(FakeCollector collector) {
        List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
        for (FakeCollector.Request request : collector.requests()) {
            if (request.path.endsWith("/logs")) {
                out.addAll(request.records());
            }
        }
        return out;
    }

    /** Waits until exactly one span arrived and returns it. */
    static Map<String, Object> onlySpan(FakeCollector collector, Golog client) {
        List<Map<String, Object>> spans = spans(collector, client);
        if (spans.size() != 1) {
            throw new AssertionError("expected exactly one span, got " + spans);
        }
        return spans.get(0);
    }

    /** The first span with the given name, or {@code null}. */
    static Map<String, Object> spanNamed(FakeCollector collector, Golog client, String name) {
        for (Map<String, Object> span : spans(collector, client)) {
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

    static void flush(Golog client) {
        try {
            client.flush(5000L);
        } catch (Throwable ignored) {
            // ignore
        }
    }

    static void sleep(long millis) {
        FakeCollector.sleep(millis);
    }

    static FakeCollector collector() {
        try {
            return new FakeCollector();
        } catch (IOException e) {
            throw new IllegalStateException("cannot start the fake collector", e);
        }
    }
}
