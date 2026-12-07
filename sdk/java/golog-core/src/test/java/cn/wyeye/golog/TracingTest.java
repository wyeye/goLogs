package cn.wyeye.golog;

import cn.wyeye.golog.internal.FakeCollector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tracing API: scopes, listeners, propagation, sampling and span reporting. */
class TracingTest {

    private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String SPAN_ID = "00f067aa0ba902b7";

    private FakeCollector collector;
    private ExecutorService pool;

    @BeforeEach
    void setUp() throws Exception {
        Golog.shutdown(1000);
        TraceContextHolder.clear();
        collector = new FakeCollector();
        pool = Executors.newFixedThreadPool(2);
    }

    @AfterEach
    void tearDown() {
        Golog.shutdown(1000);
        TraceContextHolder.clear();
        if (pool != null) {
            pool.shutdownNow();
            pool = null;
        }
        if (collector != null) {
            collector.close();
            collector = null;
        }
    }

    private Golog start(double ratio, boolean alwaysReportErrors) {
        return Golog.init(GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("svc")
                .instance("inst")
                .host("host")
                .traceSampleRatio(ratio)
                .alwaysReportErrorSpans(alwaysReportErrors)
                .flushIntervalMillis(20L)
                .build());
    }

    @Test
    void scopesRestoreAndNest() {
        TraceContext a = new TraceContext(TRACE_ID, SPAN_ID, true);
        TraceContext b = new TraceContext("11111111111111111111111111111111",
                "1111111111111111", false);
        assertNull(TraceContextHolder.current());
        Scope outer = TraceContextHolder.attach(a);
        assertEquals(a, TraceContextHolder.current());
        Scope inner = TraceContextHolder.attach(b);
        assertEquals(b, TraceContextHolder.current());
        inner.close();
        assertEquals(a, TraceContextHolder.current());
        inner.close(); // idempotent
        assertEquals(a, TraceContextHolder.current());
        outer.close();
        assertNull(TraceContextHolder.current());
        outer.close();
        assertNull(TraceContextHolder.current());

        // Invalid contexts are ignored (cleared).
        Tracer tracer = Golog.get().tracer();
        assertNull(tracer.currentContext());
        Scope invalid = TraceContextHolder.attach(new TraceContext("bad", "bad", true));
        assertNull(TraceContextHolder.current());
        invalid.close();
    }

    @Test
    void listenersAreNotifiedAndRemoved() {
        final List<String> events = new ArrayList<String>();
        ContextListener listener = new ContextListener() {
            @Override
            public void onContextChange(TraceContext previous, TraceContext current) {
                events.add((previous == null ? "-" : previous.traceId().substring(0, 4))
                        + "->" + (current == null ? "-" : current.traceId().substring(0, 4)));
            }
        };
        ContextListener broken = new ContextListener() {
            @Override
            public void onContextChange(TraceContext previous, TraceContext current) {
                throw new IllegalStateException("listener must not break logging");
            }
        };
        TraceContextHolder.addListener(listener);
        TraceContextHolder.addListener(broken);
        TraceContext a = new TraceContext(TRACE_ID, SPAN_ID, true);
        TraceContext b = new TraceContext("11111111111111111111111111111111",
                "1111111111111111", false);
        try (Scope ignored = TraceContextHolder.attach(a)) {
            assertEquals(1, events.size());
            assertEquals("-->4bf9", events.get(0));
            try (Scope inner = TraceContextHolder.attach(b)) {
                assertEquals(2, events.size());
            }
        }
        assertEquals(4, events.size());
        assertEquals("4bf9->-", events.get(3));
        TraceContextHolder.removeListener(listener);
        TraceContextHolder.removeListener(broken);
        try (Scope ignored = TraceContextHolder.attach(a)) {
            assertEquals(4, events.size(), "removed listeners must not be called");
        }
    }

    @Test
    void executorAndCallableWrappingPropagateContext() throws Exception {
        final TraceContext ctx = new TraceContext(TRACE_ID, SPAN_ID, true);
        java.util.concurrent.Executor wrapped = TraceContextHolder.wrap(pool);
        final List<TraceContext> seen = new ArrayList<TraceContext>();
        try (Scope ignored = TraceContextHolder.attach(ctx)) {
            wrapped.execute(new Runnable() {
                @Override
                public void run() {
                    synchronized (seen) {
                        seen.add(TraceContextHolder.current());
                    }
                }
            });
            Callable<String> callable = TraceContextHolder.wrap(new Callable<String>() {
                @Override
                public String call() {
                    TraceContext c = TraceContextHolder.current();
                    return c == null ? "null" : c.traceId();
                }
            });
            assertEquals(TRACE_ID, pool.submit(callable).get(5, TimeUnit.SECONDS));
            pool.submit(new Runnable() {
                @Override
                public void run() {
                }
            }).get(5, TimeUnit.SECONDS);
        }
        assertEquals(ctx, seen.get(0));

        // Submitting from a thread without a context clears it in the pool.
        Future<String> cleared = pool.submit(TraceContextHolder.wrap(new Callable<String>() {
            @Override
            public String call() {
                return TraceContextHolder.current() == null ? "null" : "stale";
            }
        }));
        assertEquals("null", cleared.get(5, TimeUnit.SECONDS));
    }

    @Test
    void extractAndInjectUseW3cTraceparent() {
        Tracer tracer = Golog.get().tracer();
        final Map<String, String> headers = new LinkedHashMap<String, String>();
        headers.put(Tracer.HEADER_TRACEPARENT, "00-" + TRACE_ID + "-" + SPAN_ID + "-01");
        TraceContext extracted = tracer.extract(new java.util.function.Function<String, String>() {
            @Override
            public String apply(String name) {
                return headers.get(name);
            }
        });
        assertNotNull(extracted);
        assertEquals(TRACE_ID, extracted.traceId());
        assertEquals(SPAN_ID, extracted.spanId());
        assertTrue(extracted.sampled());

        tracer.inject(extracted, new java.util.function.BiConsumer<String, String>() {
            @Override
            public void accept(String name, String value) {
                headers.put(name, value);
            }
        });
        assertEquals("00-" + TRACE_ID + "-" + SPAN_ID + "-01", headers.get("traceparent"));

        assertNull(tracer.extract(new java.util.function.Function<String, String>() {
            @Override
            public String apply(String name) {
                return null;
            }
        }));
        assertNull(tracer.extract(null));
        // Case-sensitive header maps find "Traceparent".
        final Map<String, String> capitalized = new LinkedHashMap<String, String>();
        capitalized.put("Traceparent", "00-" + TRACE_ID + "-" + SPAN_ID + "-00");
        TraceContext c = tracer.extract(new java.util.function.Function<String, String>() {
            @Override
            public String apply(String name) {
                return capitalized.get(name);
            }
        });
        assertNotNull(c);
        assertFalse(c.sampled());
    }

    @Test
    void traceparentToleratesFutureVersionsAndTrailingFields() {
        String base = "-" + TRACE_ID + "-" + SPAN_ID;
        for (String accepted : new String[]{
                "01" + base + "-01",
                "0a" + base + "-00",
                "01" + base + "-01-future-field",
                "01" + base + "-01-whatever-the-future-looks-like"}) {
            TraceContext context = TraceContext.parse(accepted);
            assertNotNull(context, accepted);
            assertEquals(TRACE_ID, context.traceId());
            assertEquals(SPAN_ID, context.spanId());
        }
        assertTrue(TraceContext.parse("01" + base + "-01").sampled());
        assertFalse(TraceContext.parse("0a" + base + "-00").sampled());
        assertNull(TraceContext.parse("00" + base + "-01-extra"));
        assertNull(TraceContext.parse("ff" + base + "-01"));
        assertNull(TraceContext.parse("FF" + base + "-01"));
        assertNull(TraceContext.parse("01" + base + "-0G"));
    }

    @Test
    void tracestateIsPropagatedOpaquely() {
        Tracer tracer = Golog.get().tracer();
        final Map<String, String> inbound = new LinkedHashMap<String, String>();
        inbound.put(TraceContext.HEADER_TRACEPARENT,
                "00-" + TRACE_ID + "-" + SPAN_ID + "-01");
        inbound.put(TraceContext.HEADER_TRACESTATE, "congo=t61rcWkgMzE,rojo=00f067aa0ba902b7");
        TraceContext remote = tracer.extract(new java.util.function.Function<String, String>() {
            @Override
            public String apply(String name) {
                return inbound.get(name);
            }
        });
        assertNotNull(remote);
        assertEquals("congo=t61rcWkgMzE,rojo=00f067aa0ba902b7", remote.tracestate());

        Span server = tracer.startServerSpan("GET /orders", remote);
        assertEquals(remote.tracestate(), server.context().tracestate());
        try (Scope ignored = server.makeCurrent()) {
            Span child = tracer.startSpan("work");
            assertEquals(remote.tracestate(), child.context().tracestate());
            child.end();
        }

        final Map<String, String> outbound = new LinkedHashMap<String, String>();
        tracer.inject(server.context(), new java.util.function.BiConsumer<String, String>() {
            @Override
            public void accept(String name, String value) {
                outbound.put(name, value);
            }
        });
        assertEquals("00-" + TRACE_ID + "-" + server.spanId() + "-01",
                outbound.get(TraceContext.HEADER_TRACEPARENT));
        assertEquals(remote.tracestate(), outbound.get(TraceContext.HEADER_TRACESTATE));
        server.end();
    }

    @Test
    void serverSpanWithoutValidRemoteParentStartsANewTrace() {
        Golog client = start(1.0d, true);
        Tracer tracer = client.tracer();
        TraceContext ambient = new TraceContext(
                "11111111111111111111111111111111", "1111111111111111", true);
        Span span;
        try (Scope ignored = TraceContextHolder.attach(ambient)) {
            span = tracer.startServerSpan("GET /new", null);
            assertFalse(ambient.traceId().equals(span.traceId()),
                    "an invalid/missing inbound traceparent must start a new trace");
            assertNull(span.parentSpanId());
            assertEquals(ambient, TraceContextHolder.current(),
                    "startServerSpan must not modify the ambient thread-local context");
        }
        span.end();
        assertNull(TraceContextHolder.current());
    }

    @Test
    void unsampledRemoteParentKeepsTraceAndParentAndFlags() {
        Golog client = start(1.0d, true);
        Tracer tracer = client.tracer();
        TraceContext remote = TraceContext.parse(
                "00-" + TRACE_ID + "-" + SPAN_ID + "-00");
        assertNotNull(remote);
        Span span = tracer.startServerSpan("GET /quiet", remote);
        assertFalse(span.isSampled());
        assertEquals(TRACE_ID, span.traceId());
        assertEquals(SPAN_ID, span.parentSpanId());
        final Map<String, String> outbound = new LinkedHashMap<String, String>();
        tracer.inject(span.context(), new java.util.function.BiConsumer<String, String>() {
            @Override
            public void accept(String name, String value) {
                outbound.put(name, value);
            }
        });
        assertEquals("00-" + TRACE_ID + "-" + span.spanId() + "-00",
                outbound.get(TraceContext.HEADER_TRACEPARENT));
        span.end();
    }

    @Test
    void serverSpanContinuesRemoteTraceAndChildrenLinkToIt() {
        Golog client = start(0.0d, true);
        Tracer tracer = client.tracer();
        TraceContext remote = TraceContext.parse("00-" + TRACE_ID + "-" + SPAN_ID + "-01");
        Span server = tracer.startServerSpan("POST /orders", remote);
        assertEquals(TRACE_ID, server.traceId());
        assertEquals(SpanKind.SERVER, server.kind());
        assertTrue(server.isSampled(), "sampling is inherited from the remote parent");
        try (Scope ignored = server.makeCurrent()) {
            assertEquals(server, Span.current());
            assertEquals(remote.traceId(), tracer.currentTraceId());
            Span child = tracer.startClientSpan("db.query");
            assertEquals(TRACE_ID, child.traceId());
            assertEquals(server.spanId(), child.parentSpanId());
            child.end();
            child.end(); // idempotent

            Span internal = tracer.startSpan("work");
            assertEquals(server.spanId(), internal.parentSpanId());
            internal.end();
        }
        assertEquals(null, Span.current());
        server.end();
        assertTrue(client.flush(5000));

        List<Map<String, Object>> spans = spansFromCollector();
        assertEquals(3, spans.size(), "two children and one finished-once server span");
        Map<String, Object> serverRecord = findBySpanId(spans, server.spanId());
        assertNotNull(serverRecord);
        assertEquals("SERVER", serverRecord.get("kind"));
        assertEquals(SPAN_ID, serverRecord.get("parent_span_id"));
        assertEquals("POST /orders", serverRecord.get("name"));
        assertEquals(1, countBySpanId(spans, server.spanId()));
    }

    @Test
    void rootSamplingIsDeterministicAndRespectsTheRatio() {
        Golog client = start(0.5d, true);
        Tracer tracer = client.tracer();
        List<Span> spans = new ArrayList<Span>();
        for (int i = 0; i < 20; i++) {
            spans.add(tracer.startSpan("root-" + i));
        }
        int sampled = 0;
        for (Span span : spans) {
            boolean expected = cn.wyeye.golog.internal.Sampling.sample(span.traceId(), 0.5d);
            assertEquals(expected, span.isSampled(), "sampling must be deterministic per trace id");
            if (span.isSampled()) {
                sampled++;
            }
            assertEquals(span.isSampled(),
                    cn.wyeye.golog.internal.Sampling.sample(span.traceId(), 0.5d));
            span.end();
        }
        assertTrue(client.flush(5000));
        assertEquals(sampled, spansFromCollector().size());
    }

    @Test
    void unsampledSpansAreOnlyReportedWhenTheyFail() {
        Golog client = start(0.0d, false);
        Span span = client.tracer().startSpan("quiet");
        assertFalse(span.isSampled());
        span.end();
        assertTrue(client.flush(3000));
        assertEquals(0, collector.recordsReceived(), "unsampled spans are not reported");

        Span failed = client.tracer().startSpan("failed");
        failed.recordException(new IllegalStateException("boom"));
        failed.end();
        assertTrue(client.flush(3000));
        assertEquals(0, collector.recordsReceived(),
                "alwaysReportErrorSpans=false suppresses unsampled error spans");

        Golog client2 = start(0.0d, true);
        Span errorSpan = client2.tracer().startSpan("reported");
        errorSpan.recordException(new IllegalStateException("boom"));
        errorSpan.end();
        assertTrue(client2.flush(3000));
        List<Map<String, Object>> spans = spansFromCollector();
        assertEquals(1, spans.size());
        Map<String, Object> record = spans.get(0);
        assertEquals("ERROR", record.get("status"));
        assertEquals("java.lang.IllegalStateException: boom", record.get("status_message"));
        Map<String, Object> attrs = asMap(record.get("attrs"));
        assertEquals("java.lang.IllegalStateException", attrs.get("error.type"));
        assertEquals("boom", attrs.get("error.message"));
    }

    @Test
    void exceptionMessagesDoNotLeakUrlQueryStrings() {
        Golog client = start(1.0d, true);
        Span span = client.tracer().startSpan("leaky");
        span.recordException(new IllegalStateException(
                "GET http://user:hunter2@h/p?token=SECRET failed; retry /p?token=SECRET"));
        span.end();
        assertTrue(client.flush(3000));
        Map<String, Object> record = spansFromCollector().get(0);
        String statusMessage = String.valueOf(record.get("status_message"));
        assertFalse(statusMessage.contains("SECRET"), statusMessage);
        assertFalse(statusMessage.contains("hunter2"), statusMessage);
        assertEquals("java.lang.IllegalStateException: GET http://user@h/p failed; retry /p",
                statusMessage);
        Map<String, Object> attrs = asMap(record.get("attrs"));
        assertEquals("java.lang.IllegalStateException", attrs.get("error.type"));
        assertEquals("GET http://user@h/p failed; retry /p", attrs.get("error.message"));
    }

    @Test
    void spanAttributesAreMaskedLimitedAndSerialized() {
        Golog client = start(1.0d, true);
        Span span = client.tracer().startSpan("attrs");
        span.setAttribute("http.method", "POST")
                .setAttribute("password", "secret")
                .setAttribute("db.token", "t")
                .setAttribute("count", 3)
                .setAttribute("nested", nested())
                .setStatus(SpanStatus.OK, "all good");
        span.end();
        assertTrue(client.flush(3000));
        Map<String, Object> record = spansFromCollector().get(0);
        assertEquals("OK", record.get("status"));
        assertEquals("all good", record.get("status_message"));
        Map<String, Object> attrs = asMap(record.get("attrs"));
        assertEquals("POST", attrs.get("http.method"));
        assertEquals("***", attrs.get("password"));
        assertEquals("***", attrs.get("db.token"));
        assertEquals(3L, attrs.get("count"));
        assertEquals("{\"a\":1}", attrs.get("nested"));
    }

    @Test
    void logsCarryTheCurrentSpanTraceIds() {
        Golog client = start(1.0d, true);
        Span span = client.tracer().startSpan("op");
        try (Scope ignored = span.makeCurrent()) {
            client.log(LogEvent.of(Level.INFO, "inside"));
        }
        span.end();
        client.log(LogEvent.builder().level(Level.INFO).message("outside")
                .traceId(TRACE_ID).spanId(SPAN_ID).build());
        client.log(LogEvent.builder().level(Level.INFO).message("invalid")
                .traceId("nope").spanId("nope").build());
        assertTrue(client.flush(5000));

        List<Map<String, Object>> logs = logsFromCollector();
        assertEquals(3, logs.size());
        Map<String, Object> inside = findByMsg(logs, "inside");
        assertNotNull(inside);
        assertEquals(span.traceId(), inside.get("trace_id"));
        assertEquals(span.spanId(), inside.get("span_id"));
        Map<String, Object> outside = findByMsg(logs, "outside");
        assertEquals(TRACE_ID, outside.get("trace_id"));
        assertEquals(SPAN_ID, outside.get("span_id"));
        Map<String, Object> invalid = findByMsg(logs, "invalid");
        assertFalse(invalid.containsKey("trace_id"));
        assertFalse(invalid.containsKey("span_id"));
    }

    @Test
    void disabledClientBeforeInitIsSafe() {
        assertFalse(Golog.isInitialized());
        Golog client = Golog.get();
        assertFalse(client.enabled());
        Span span = client.tracer().startSpan("noop");
        assertFalse(span.isSampled());
        span.setAttribute("a", 1);
        span.end();
        client.log(LogEvent.of(Level.ERROR, "ignored"));
        assertTrue(client.flush(100));
        assertEquals(0, client.stats().enqueued());
        assertEquals(0, Stats.EMPTY.enqueued());
    }

    private List<Map<String, Object>> spansFromCollector() {
        List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
        for (FakeCollector.Request r : collector.requests()) {
            if (r.path.endsWith("/spans")) {
                out.addAll(r.records());
            }
        }
        return out;
    }

    private List<Map<String, Object>> logsFromCollector() {
        List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
        for (FakeCollector.Request r : collector.requests()) {
            if (r.path.endsWith("/logs")) {
                out.addAll(r.records());
            }
        }
        return out;
    }

    private static Map<String, Object> findBySpanId(List<Map<String, Object>> spans, String spanId) {
        for (Map<String, Object> span : spans) {
            if (spanId.equals(span.get("span_id"))) {
                return span;
            }
        }
        return null;
    }

    private static int countBySpanId(List<Map<String, Object>> spans, String spanId) {
        int n = 0;
        for (Map<String, Object> span : spans) {
            if (spanId.equals(span.get("span_id"))) {
                n++;
            }
        }
        return n;
    }

    private static Map<String, Object> findByMsg(List<Map<String, Object>> logs, String msg) {
        for (Map<String, Object> log : logs) {
            if (msg.equals(log.get("msg"))) {
                return log;
            }
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object o) {
        return (Map<String, Object>) o;
    }

    private static Map<String, Object> nested() {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("a", 1);
        return m;
    }
    private Map<String, Object> onlySpan(Golog client) {
        client.flush(5000L);
        List<Map<String, Object>> spans = new ArrayList<Map<String, Object>>();
        for (FakeCollector.Request request : collector.requests()) {
            if (request.path.endsWith("/spans")) {
                spans.addAll(request.records());
            }
        }
        assertEquals(1, spans.size(), "expected exactly one reported span: " + spans);
        return spans.get(0);
    }

    @Test
    void updateNameRenamesTheSpanUntilItEnds() {
        Golog client = start(1.0d, true);
        Span span = client.tracer().startServerSpan("GET /orders/12345", null);
        assertEquals("GET /orders/12345", span.name());
        span.updateName("GET /orders/{id}");
        assertEquals("GET /orders/{id}", span.name());

        // The name used for the report is the one at end() time; renames after
        // end() are ignored because the span is already reported.
        span.end();
        span.updateName("GET /late");
        assertEquals("GET /orders/{id}", span.name());
        assertEquals("GET /orders/{id}", onlySpan(client).get("name"));
    }

    @Test
    void updateNameFromAnotherThreadIsThreadSafe() throws Exception {
        Golog client = start(1.0d, true);
        for (int i = 0; i < 20; i++) {
            final Span span = client.tracer().startSpan("initial");
            pool.submit(new Runnable() {
                @Override
                public void run() {
                    span.updateName("renamed");
                }
            }).get(5, TimeUnit.SECONDS);
            assertEquals("renamed", span.name());
            pool.submit(new Runnable() {
                @Override
                public void run() {
                    span.end();
                }
            }).get(5, TimeUnit.SECONDS);
            String name = span.name();
            assertTrue("initial".equals(name) || "renamed".equals(name), name);
        }
    }

    @Test
    void initOrReuseSharesAnEquivalentClient() {
        GologConfig config = GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("svc")
                .instance("inst")
                .host("host")
                .flushIntervalMillis(20L)
                .shutdownHook(false)
                .build();
        Golog first = Golog.initOrReuse(config);
        assertTrue(first.isRegistered());

        GologConfig equivalent = GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("svc")
                .instance("inst")
                .host("host")
                .flushIntervalMillis(20L)
                .shutdownHook(false)
                .build();
        assertTrue(config.sameAs(equivalent));
        assertEquals(first, Golog.initOrReuse(equivalent), "an identical config must reuse the client");
        assertEquals(first, Golog.get());

        // A differing option re-initialises (and shuts the previous client down).
        GologConfig different = GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("other-svc")
                .instance("inst")
                .host("host")
                .flushIntervalMillis(20L)
                .shutdownHook(false)
                .build();
        assertFalse(config.sameAs(different));
        Golog second = Golog.initOrReuse(different);
        assertFalse(first == second);
        assertEquals(second, Golog.get());
        assertFalse(first.enabled(), "the replaced client must be closed");
    }

    @Test
    void liveOrPrefersTheRegisteredClient() {
        Golog disposed = Golog.init(GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("first")
                .instance("i1")
                .host("h")
                .shutdownHook(false)
                .build());
        Golog registered = Golog.init(GologConfig.builder()
                .endpoint(collector.endpoint())
                .apiKey("k")
                .service("second")
                .instance("i2")
                .host("h")
                .shutdownHook(false)
                .build());

        assertEquals(registered, Golog.liveOr(disposed),
                "appenders must pick up a client registered after their start()");
        assertEquals(registered, Golog.liveOr(null));
        assertTrue(registered.isRegistered());
        assertFalse(disposed.isRegistered());

        Golog.shutdown(1000);
        assertNull(Golog.liveOr(null));
        assertEquals(disposed, Golog.liveOr(disposed),
                "without a registered client the caller's own client is used");
    }

}
