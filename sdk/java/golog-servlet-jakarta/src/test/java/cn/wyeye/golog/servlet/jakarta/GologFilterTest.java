package cn.wyeye.golog.servlet.jakarta;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Span;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.TraceContextHolder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import jakarta.servlet.AsyncContext;
import jakarta.servlet.AsyncEvent;
import jakarta.servlet.AsyncListener;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletContext;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests of the servlet filter using Spring's servlet mocks. */
class GologFilterTest {

    private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String PARENT_SPAN_ID = "00f067aa0ba902b7";

    private FilterTestSupport harness;

    @AfterEach
    void tearDown() {
        if (harness != null) {
            harness.close();
            harness = null;
        }
        Golog.shutdown(0L);
    }

    @Test
    void nullFilterChainIsHandledWithoutNpe() {
        GologFilter filter = new GologFilter();
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/orders");
        MockHttpServletResponse response = new MockHttpServletResponse();
        assertDoesNotThrow(() -> filter.doFilter(request, response, null));
    }

    @Test
    void continuesInboundTraceAndSetsResponseHeaderBeforeChain() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/orders");
        request.addHeader("traceparent", FilterTestSupport.traceparent(TRACE_ID, PARENT_SPAN_ID, true));
        MockHttpServletResponse response = new MockHttpServletResponse();

        final AtomicReference<String> headerInsideChain = new AtomicReference<String>();
        final AtomicReference<TraceContext> contextInsideChain = new AtomicReference<TraceContext>();
        final AtomicReference<Span> spanInsideChain = new AtomicReference<Span>();

        filter.doFilter(request, response, new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                headerInsideChain.set(((MockHttpServletResponse) res).getHeader("X-Trace-Id"));
                contextInsideChain.set(TraceContextHolder.current());
                spanInsideChain.set(Span.current());
            }
        });

        assertEquals(TRACE_ID, headerInsideChain.get(), "X-Trace-Id must be set before the chain runs");
        assertEquals(TRACE_ID, response.getHeader("X-Trace-Id"));
        assertNotNull(spanInsideChain.get(), "the SERVER span must be current inside the chain");
        assertEquals(TRACE_ID, contextInsideChain.get().traceId());
        assertNull(TraceContextHolder.current(), "the context must be restored after the request");
        assertNull(Span.current());

        Map<String, Object> span = harness.onlySpan();
        assertEquals(TRACE_ID, span.get("trace_id"));
        assertEquals(PARENT_SPAN_ID, span.get("parent_span_id"));
        assertEquals("SERVER", span.get("kind"));
        assertEquals("GET /orders", span.get("name"));
        assertNull(span.get("status"), "a 2xx request leaves the status UNSET");

        Map<String, Object> attrs = FilterTestSupport.attrs(span);
        assertEquals("GET", attrs.get("http.method"));
        assertEquals("/orders", attrs.get("http.target"));
        assertEquals("/orders", attrs.get("http.route"));
        assertEquals(Long.valueOf(200L), attrs.get("http.status_code"));
    }

    @Test
    void renamesTheSpanToTheMatchedHandlerPattern() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/order/42");
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                // Spring MVC sets this attribute while dispatching the request.
                ((MockHttpServletRequest) req).setAttribute(
                        GologFilter.ATTR_BEST_MATCHING_PATTERN, "/api/order/{id}");
            }
        });

        Map<String, Object> span = harness.onlySpan();
        assertEquals("GET /api/order/{id}", span.get("name"),
                "SERVER spans must be renamed to the low-cardinality handler pattern");
        Map<String, Object> attrs = FilterTestSupport.attrs(span);
        assertEquals("/api/order/{id}", attrs.get("http.route"));
        assertEquals("/api/order/42", attrs.get("http.target"));
    }

    @Test
    void keepsTheProvisionalNameWhenNoPatternMatched() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/unmatched/12345");
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, noop());

        Map<String, Object> span = harness.onlySpan();
        assertEquals("GET /unmatched/12345", span.get("name"));
        assertEquals("/unmatched/12345", FilterTestSupport.attrs(span).get("http.route"));
    }

    @Test
    void startsNewRootTraceWithoutTraceparent() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/jobs");
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, noop());

        Map<String, Object> span = harness.onlySpan();
        String traceId = String.valueOf(span.get("trace_id"));
        assertTrue(traceId.matches("[0-9a-f]{32}"), "new trace id must be 32 lowercase hex chars: " + traceId);
        assertFalse(traceId.equals(TRACE_ID));
        assertNull(span.get("parent_span_id"));
        assertEquals(traceId, response.getHeader("X-Trace-Id"));
        assertEquals("POST /jobs", span.get("name"));
    }

    @Test
    void ignoresInvalidTraceparentAndStartsNewRoot() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/orders");
        request.addHeader("traceparent", "00-NOT-A-TRACE-ID-00f067aa0ba902b7-01");
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, noop());

        Map<String, Object> span = harness.onlySpan();
        assertNull(span.get("parent_span_id"));
        assertFalse(TRACE_ID.equals(span.get("trace_id")));
    }

    @Test
    void mapsServerErrorsToErrorStatus() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/boom");
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                ((MockHttpServletResponse) res).setStatus(503);
            }
        });

        Map<String, Object> span = harness.onlySpan();
        assertEquals("ERROR", span.get("status"));
        assertEquals(Long.valueOf(503L), FilterTestSupport.attrs(span).get("http.status_code"));
    }

    @Test
    void clientErrorsKeepUnsetStatus() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/missing");
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                ((MockHttpServletResponse) res).setStatus(404);
            }
        });

        Map<String, Object> span = harness.onlySpan();
        assertNull(span.get("status"));
        assertEquals(Long.valueOf(404L), FilterTestSupport.attrs(span).get("http.status_code"));
    }

    @Test
    void recordsExceptionAndRethrows() {
        harness = newHarness();
        GologFilter filter = new GologFilter(harness.client);

        MockHttpServletRequest request = new MockHttpServletRequest("PUT", "/orders/7");
        MockHttpServletResponse response = new MockHttpServletResponse();
        final IllegalStateException boom = new IllegalStateException("kaboom");

        IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> filter.doFilter(
                request, response, new FilterChain() {
                    @Override
                    public void doFilter(ServletRequest req, ServletResponse res) {
                        throw boom;
                    }
                }));
        assertTrue(thrown == boom, "the original exception instance must be rethrown");

        Map<String, Object> span = harness.onlySpan();
        assertEquals("ERROR", span.get("status"));
        assertEquals("java.lang.IllegalStateException: kaboom", span.get("status_message"));
        Map<String, Object> attrs = FilterTestSupport.attrs(span);
        assertEquals("java.lang.IllegalStateException", attrs.get("error.type"));
        assertEquals("kaboom", attrs.get("error.message"));
    }

    @Test
    void excludedPathsAreNotTraced() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        String[] excluded = {"/actuator/health", "/actuator", "/health", "/favicon.ico", "/static/app.css",
                "/js/main.js"};
        for (String path : excluded) {
            MockHttpServletRequest request = new MockHttpServletRequest("GET", path);
            MockHttpServletResponse response = new MockHttpServletResponse();
            filter.doFilter(request, response, noop());
            assertNull(response.getHeader("X-Trace-Id"), "excluded path must not be traced: " + path);
        }
        assertTrue(harness.spans().isEmpty(), "no span expected for excluded paths");

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/orders");
        filter.doFilter(request, new MockHttpServletResponse(), noop());
        assertEquals(1, harness.spans().size());
    }

    @Test
    void customExcludePathsReplaceTheDefaults() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);
        filter.setExcludePaths("/internal/**", "/ping");

        filter.doFilter(new MockHttpServletRequest("GET", "/internal/metrics"), new MockHttpServletResponse(), noop());
        filter.doFilter(new MockHttpServletRequest("GET", "/ping"), new MockHttpServletResponse(), noop());
        assertTrue(harness.spans().isEmpty());

        // The defaults no longer apply.
        filter.doFilter(new MockHttpServletRequest("GET", "/health"), new MockHttpServletResponse(), noop());
        assertEquals(1, harness.spans().size());
    }

    @Test
    void usesSpringBestMatchingPatternForNameAndRouteAttribute() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/orders/42/items");
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                ((MockHttpServletRequest) req).setAttribute(GologFilter.ATTR_BEST_MATCHING_PATTERN,
                        "/orders/{id}/items");
                ((MockHttpServletResponse) res).setStatus(200);
            }
        });

        Map<String, Object> span = harness.onlySpan();
        Map<String, Object> attrs = FilterTestSupport.attrs(span);
        assertEquals("/orders/{id}/items", attrs.get("http.route"));
        assertEquals("/orders/42/items", attrs.get("http.target"));
        assertEquals("GET /orders/{id}/items", span.get("name"),
                "the span is renamed to the handler pattern once the chain ran");
    }

    @Test
    void customRouteNamerNormalisesTheSpanName() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client, new RouteNamer() {
            @Override
            public String route(jakarta.servlet.http.HttpServletRequest request) {
                return request.getRequestURI().replaceAll("[0-9]+", ":id");
            }
        });

        filter.doFilter(new MockHttpServletRequest("DELETE", "/orders/4711"), new MockHttpServletResponse(), noop());

        Map<String, Object> span = harness.onlySpan();
        assertEquals("DELETE /orders/:id", span.get("name"));
        assertEquals("/orders/:id", FilterTestSupport.attrs(span).get("http.route"));
    }

    @Test
    void brokenRouteNamerFallsBackToTheUri() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client, new RouteNamer() {
            @Override
            public String route(jakarta.servlet.http.HttpServletRequest request) {
                throw new IllegalStateException("namer is broken");
            }
        });

        filter.doFilter(new MockHttpServletRequest("GET", "/ok"), new MockHttpServletResponse(), noop());
        assertEquals("GET /ok", harness.onlySpan().get("name"));
    }

    @Test
    void asynchronousRequestEndsTheSpanOnCompletion() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        AsyncFixture request = new AsyncFixture("GET", "/async");
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                ((AsyncFixture) req).startAsync();
            }
        });

        assertEquals(TRACE_ID.length(), response.getHeader("X-Trace-Id").length());
        assertEquals(1, request.asyncContext.listeners.size(), "an AsyncListener must be registered");
        assertTrue(harness.spans().isEmpty(), "the span must stay open while the request is asynchronous");

        request.asyncContext.completeFromTest();
        Map<String, Object> span = harness.onlySpan();
        assertEquals("GET /async", span.get("name"));
        assertNull(span.get("status"));
        assertEquals(Long.valueOf(200L), FilterTestSupport.attrs(span).get("http.status_code"));

        // Completing twice must not report the span twice.
        request.asyncContext.completeFromTest();
        assertEquals(1, harness.spans().size());
    }

    @Test
    void asynchronousErrorMarksTheSpanAsFailed() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        AsyncFixture request = new AsyncFixture("GET", "/async-error");
        filter.doFilter(request, new MockHttpServletResponse(), new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                ((AsyncFixture) req).startAsync();
            }
        });

        request.asyncContext.errorFromTest(new IllegalStateException("async boom"));
        Map<String, Object> span = harness.onlySpan();
        assertEquals("ERROR", span.get("status"));
        assertEquals("java.lang.IllegalStateException", FilterTestSupport.attrs(span).get("error.type"));
    }

    @Test
    void asyncDispatchDoesNotCreateASecondServerSpan() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/async-dispatch");
        request.setDispatcherType(jakarta.servlet.DispatcherType.ASYNC);
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, noop());

        assertNull(response.getHeader("X-Trace-Id"));
        assertTrue(harness.spans().isEmpty());
    }

    @Test
    void disabledClientIsAPassThrough() throws Exception {
        harness = new FilterTestSupport();
        GologFilter filter = new GologFilter(harness.client);
        harness.client.close(0L);

        MockHttpServletResponse response = new MockHttpServletResponse();
        final boolean[] invoked = {false};
        filter.doFilter(new MockHttpServletRequest("GET", "/orders"), response, new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                invoked[0] = true;
            }
        });

        assertTrue(invoked[0]);
        assertNull(response.getHeader("X-Trace-Id"));
        assertTrue(harness.spans().isEmpty());
    }

    @Test
    void unsampledTraceIsNotReportedButErrorSpansAre() throws Exception {
        harness = new FilterTestSupport(GologConfig.builder().traceSampleRatio(0.0d));
        GologFilter filter = new GologFilter(harness.client);
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/orders");
        request.addHeader("traceparent", FilterTestSupport.traceparent(TRACE_ID, PARENT_SPAN_ID, false));
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, noop());
        assertEquals(TRACE_ID, response.getHeader("X-Trace-Id"), "the id is exposed even when unsampled");
        assertTrue(harness.spans().isEmpty(), "unsampled request must not report a span");

        MockHttpServletResponse failedResponse = new MockHttpServletResponse();
        filter.doFilter(new MockHttpServletRequest("GET", "/failed"), failedResponse, new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                ((MockHttpServletResponse) res).setStatus(500);
            }
        });
        List<Map<String, Object>> spans = harness.spans();
        assertEquals(1, spans.size(), "alwaysReportErrorSpans reports the failed span anyway");
        assertEquals("ERROR", spans.get(0).get("status"));
    }

    @Test
    void initParametersConfigureExcludesAndRouteNamer() throws Exception {
        harness = new FilterTestSupport();
        final GologFilter filter = new GologFilter(harness.client);
        filter.init(new jakarta.servlet.FilterConfig() {
            @Override
            public String getFilterName() {
                return "golog";
            }

            @Override
            public ServletContext getServletContext() {
                return null;
            }

            @Override
            public String getInitParameter(String name) {
                if (GologFilter.INIT_PARAM_EXCLUDE_PATHS.equals(name)) {
                    return "/skip/**, *.png";
                }
                if (GologFilter.INIT_PARAM_ROUTE_NAMER.equals(name)) {
                    return UpperCaseRouteNamer.class.getName();
                }
                return null;
            }

            @Override
            public java.util.Enumeration<String> getInitParameterNames() {
                return java.util.Collections.enumeration(
                        java.util.Arrays.asList(GologFilter.INIT_PARAM_EXCLUDE_PATHS,
                                GologFilter.INIT_PARAM_ROUTE_NAMER));
            }
        });

        filter.doFilter(new MockHttpServletRequest("GET", "/skip/me"), new MockHttpServletResponse(), noop());
        filter.doFilter(new MockHttpServletRequest("GET", "/logo.png"), new MockHttpServletResponse(), noop());
        assertTrue(harness.spans().isEmpty());

        filter.doFilter(new MockHttpServletRequest("GET", "/orders"), new MockHttpServletResponse(), noop());
        Map<String, Object> span = harness.onlySpan();
        assertEquals("GET /ORDERS", span.get("name"));
    }

    /** Test route namer instantiated by {@code GologFilter#init}. */
    public static final class UpperCaseRouteNamer implements RouteNamer {
        @Override
        public String route(jakarta.servlet.http.HttpServletRequest request) {
            return request.getRequestURI().toUpperCase(java.util.Locale.ROOT);
        }
    }

    private static FilterChain noop() {
        return new FilterChain() {
            @Override
            public void doFilter(ServletRequest request, ServletResponse response) {
                // no-op
            }
        };
    }

    private FilterTestSupport newHarness() {
        try {
            return new FilterTestSupport();
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Mock request whose {@code startAsync()} returns a directly completable context. */
    private static final class AsyncFixture extends MockHttpServletRequest {

        final FakeAsyncContext asyncContext;
        private boolean started;

        AsyncFixture(String method, String uri) {
            super(method, uri);
            this.asyncContext = new FakeAsyncContext(this);
        }

        @Override
        public AsyncContext startAsync() {
            started = true;
            return asyncContext;
        }

        @Override
        public AsyncContext getAsyncContext() {
            return asyncContext;
        }

        @Override
        public boolean isAsyncStarted() {
            return started;
        }
    }

    /** Minimal {@link AsyncContext} that exposes the registered listeners. */
    private static final class FakeAsyncContext implements AsyncContext {

        private final ServletRequest request;
        final List<AsyncListener> listeners = new ArrayList<AsyncListener>();
        private long timeout = 30000L;

        FakeAsyncContext(ServletRequest request) {
            this.request = request;
        }

        void completeFromTest() {
            for (AsyncListener listener : new ArrayList<AsyncListener>(listeners)) {
                try {
                    listener.onComplete(new AsyncEvent(this));
                } catch (java.io.IOException ignored) {
                    // test helper
                }
            }
        }

        void errorFromTest(Throwable error) {
            for (AsyncListener listener : new ArrayList<AsyncListener>(listeners)) {
                try {
                    listener.onError(new AsyncEvent(this, error));
                } catch (java.io.IOException ignored) {
                    // test helper
                }
            }
        }

        @Override
        public ServletRequest getRequest() {
            return request;
        }

        @Override
        public ServletResponse getResponse() {
            return new MockHttpServletResponse();
        }

        @Override
        public boolean hasOriginalRequestAndResponse() {
            return true;
        }

        @Override
        public void dispatch() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dispatch(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dispatch(ServletContext context, String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void complete() {
            completeFromTest();
        }

        @Override
        public <T extends AsyncListener> T createListener(Class<T> clazz) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setTimeout(long timeout) {
            this.timeout = timeout;
        }

        @Override
        public long getTimeout() {
            return timeout;
        }

        @Override
        public void addListener(AsyncListener listener) {
            listeners.add(listener);
        }

        @Override
        public void addListener(AsyncListener listener, ServletRequest servletRequest,
                                ServletResponse servletResponse) {
            listeners.add(listener);
        }

        @Override
        public void start(Runnable run) {
            throw new UnsupportedOperationException();
        }
    }
}
