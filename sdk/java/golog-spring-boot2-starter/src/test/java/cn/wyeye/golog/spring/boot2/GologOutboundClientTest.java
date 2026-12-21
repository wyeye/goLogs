package cn.wyeye.golog.spring.boot2;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.Scope;
import cn.wyeye.golog.Span;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.TraceContextHolder;
import cn.wyeye.golog.Tracer;
import cn.wyeye.golog.internal.FakeCollector;
import feign.Feign;
import feign.RequestLine;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Functional tests of the outbound integrations against a local HTTP server:
 * every client must create a CLIENT span and propagate its {@code traceparent}.
 */
class GologOutboundClientTest {

    private FakeCollector collector;
    private Golog client;
    private RecordingHttpServer server;

    /** Tiny Feign API for the feign-core test. */
    interface PingApi {
        @RequestLine("GET /ping")
        String ping();
    }

    /** Feign API with a query string to verify http.target is path-only. */
    interface QueryPingApi {
        @RequestLine("GET /ping?token=SECRET")
        String ping();
    }

    @BeforeEach
    void setUp() throws Exception {
        collector = new FakeCollector();
        client = BootTestSupport.client(collector);
        server = new RecordingHttpServer();
    }

    @AfterEach
    void tearDown() {
        if (client != null) {
            client.close(1000L);
        }
        Golog.shutdown(0L);
        if (server != null) {
            server.close();
        }
        if (collector != null) {
            collector.close();
        }
    }

    @Test
    void restTemplateCreatesClientSpanAndPropagatesTraceparent() {
        RestTemplate template = new RestTemplate();
        new GologRestTemplateCustomizer(new GologRestTemplateInterceptor(client)).customize(template);

        Span parent = client.tracer().startSpan("parent-operation");
        try (Scope ignored = parent.makeCurrent()) {
            assertEquals("ok", template.getForObject(server.baseUrl() + "/ping", String.class));
        } finally {
            parent.end();
        }

        RecordingHttpServer.Record record = server.awaitRequest(3000L);
        assertEquals("/ping", record.path);

        Map<String, Object> clientSpan = clientSpan();
        assertEquals("GET 127.0.0.1", clientSpan.get("name"));
        assertEquals(parent.traceId(), clientSpan.get("trace_id"));
        assertEquals(parent.spanId(), clientSpan.get("parent_span_id"));
        assertEquals(Long.valueOf(200L), BootTestSupport.attrs(clientSpan).get("http.status_code"));

        String traceparent = record.header(Tracer.HEADER_TRACEPARENT);
        assertNotNull(traceparent, "the traceparent header must be propagated");
        assertTrue(traceparent.startsWith("00-" + parent.traceId() + "-"));
        assertTrue(traceparent.contains(String.valueOf(clientSpan.get("span_id"))),
                "the CLIENT span id must be the propagated parent: " + traceparent);
    }

    /** The one CLIENT span that reached the collector. */
    private Map<String, Object> clientSpan() {
        List<Map<String, Object>> spans = BootTestSupport.spans(collector, client);
        Map<String, Object> found = null;
        for (Map<String, Object> span : spans) {
            if ("CLIENT".equals(span.get("kind"))) {
                found = span;
            }
        }
        if (found == null) {
            throw new AssertionError("expected a CLIENT span: " + spans);
        }
        return found;
    }

    @Test
    void restTemplateRecordsDownstreamPeerAttributes() {
        RestTemplate template = new RestTemplate();
        new GologRestTemplateCustomizer(new GologRestTemplateInterceptor(client)).customize(template);
        assertEquals("ok", template.getForObject(
                "http://user:pw@" + serverHostPort() + "/ping?token=SECRET", String.class));

        Map<String, Object> span = clientSpan();
        Map<String, Object> attrs = BootTestSupport.attrs(span);
        assertEquals("127.0.0.1", attrs.get("net.peer.name"),
                "net.peer.name must be host-only (no userinfo/port/query)");
        assertEquals(Long.valueOf(server.port()), attrs.get("net.peer.port"));
        assertEquals("/ping", attrs.get("http.target"),
                "http.target must be the path only (no query/userinfo)");
        assertFalse(String.valueOf(attrs.get("net.peer.name")).contains("SECRET"));
        assertFalse(String.valueOf(attrs.get("net.peer.name")).contains("pw"));
    }

    @Test
    void restTemplatePeerServiceOverrideIsRecorded() {
        RestTemplate template = new RestTemplate();
        new GologRestTemplateCustomizer(
                new GologRestTemplateInterceptor(client, "inventory-api")).customize(template);
        assertEquals("ok", template.getForObject(server.baseUrl() + "/ping", String.class));
        Map<String, Object> attrs = BootTestSupport.attrs(clientSpan());
        assertEquals("inventory-api", attrs.get("peer.service"));
        assertEquals("127.0.0.1", attrs.get("net.peer.name"));
    }

    @Test
    void restTemplateReplacesAnExistingTraceparentInsteadOfAppendingOne() {
        RestTemplate template = new RestTemplate();
        new GologRestTemplateCustomizer(new GologRestTemplateInterceptor(client)).customize(template);
        org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
        String stale = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";
        headers.set(Tracer.HEADER_TRACEPARENT, stale);
        headers.set("tracestate", "congo=stale");
        TraceContext parent = new TraceContext(
                "11111111111111111111111111111111", "1111111111111111", true,
                "congo=t61rcWkgMzE");
        try (Scope ignored = TraceContextHolder.attach(parent)) {
            template.exchange(server.baseUrl() + "/ping", HttpMethod.GET,
                    new org.springframework.http.HttpEntity<Void>(headers), String.class);
        }

        RecordingHttpServer.Record record = server.awaitRequest(3000L);
        assertEquals(1, record.headerCount(Tracer.HEADER_TRACEPARENT));
        assertFalse(stale.equals(record.header(Tracer.HEADER_TRACEPARENT)));
        assertEquals(1, record.headerCount("tracestate"));
        assertEquals("congo=t61rcWkgMzE", record.header("tracestate"),
                "the inherited tracestate replaces the stale one, opaquely");
    }

    private String serverHostPort() {
        return "127.0.0.1:" + server.port();
    }

    @Test
    void okHttpRecordsPeerAttributesAndReplacesTraceparent() throws Exception {
        OkHttpClient http = new OkHttpClient.Builder()
                .addInterceptor(GologOkHttp.interceptor(client))
                .build();
        String stale = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";
        Request request = new Request.Builder().url(server.baseUrl() + "/ping?token=SECRET")
                .header(Tracer.HEADER_TRACEPARENT, stale)
                .build();
        assertEquals(200, http.newCall(request).execute().code());

        RecordingHttpServer.Record record = server.awaitRequest(3000L);
        assertEquals(1, record.headerCount(Tracer.HEADER_TRACEPARENT));
        assertFalse(stale.equals(record.header(Tracer.HEADER_TRACEPARENT)));
        Map<String, Object> attrs = BootTestSupport.attrs(clientSpan());
        assertEquals("127.0.0.1", attrs.get("net.peer.name"));
        assertEquals(Long.valueOf(server.port()), attrs.get("net.peer.port"));
        assertEquals("/ping", attrs.get("http.target"));
    }

    @Test
    void feignPeerServiceOverrideIsRecorded() {
        PingApi api = Feign.builder()
                .client(new feign.Client.Default(null, null))
                .addCapability(new GologFeignCapability(client, "pricing-api"))
                .target(PingApi.class, server.baseUrl());
        assertEquals("ok", api.ping());
        Map<String, Object> attrs = BootTestSupport.attrs(clientSpan());
        assertEquals("pricing-api", attrs.get("peer.service"));
        assertEquals("127.0.0.1", attrs.get("net.peer.name"));
        assertEquals(Long.valueOf(server.port()), attrs.get("net.peer.port"));
        assertEquals("/ping", attrs.get("http.target"));
    }

    @Test
    void feignReplacesAnExistingTraceparentInsteadOfDuplicatingIt() {
        final String stale = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";
        PingApi api = Feign.builder()
                .client(new feign.Client.Default(null, null))
                .addCapability(new GologFeignCapability(client))
                .requestInterceptor(template -> template.header(Tracer.HEADER_TRACEPARENT, stale))
                .requestInterceptor(new GologFeignInterceptor(client))
                .target(PingApi.class, server.baseUrl());
        assertEquals("ok", api.ping());

        RecordingHttpServer.Record record = server.awaitRequest(3000L);
        assertEquals(1, record.headerCount(Tracer.HEADER_TRACEPARENT),
                "exactly one traceparent header must be sent: " + record.headerValues);
        assertFalse(stale.equals(record.header(Tracer.HEADER_TRACEPARENT)));
    }

    @Test
    void webClientRecordsPeerAttributes() {
        WebClient webClient = WebClient.builder()
                .filter(new GologWebClientFilter(client))
                .build();
        assertEquals("ok", webClient.get().uri(server.baseUrl() + "/ping?token=SECRET")
                .retrieve().bodyToMono(String.class).block());
        Map<String, Object> attrs = BootTestSupport.attrs(clientSpan());
        assertEquals("127.0.0.1", attrs.get("net.peer.name"));
        assertEquals(Long.valueOf(server.port()), attrs.get("net.peer.port"));
        assertEquals("/ping", attrs.get("http.target"));
    }

    @Test
    void feignTargetDropsQueryAndUserinfo() {
        QueryPingApi api = Feign.builder()
                .client(new feign.Client.Default(null, null))
                .addCapability(new GologFeignCapability(client))
                .target(QueryPingApi.class, "http://user:pw@" + serverHostPort());
        assertEquals("ok", api.ping());
        RecordingHttpServer.Record record = server.awaitRequest(3000L);
        assertEquals("/ping", record.path);
        Map<String, Object> attrs = BootTestSupport.attrs(clientSpan());
        assertEquals("/ping", attrs.get("http.target"));
        assertEquals("127.0.0.1", attrs.get("net.peer.name"));
        assertFalse(String.valueOf(attrs.get("http.target")).contains("SECRET"));
        assertFalse(String.valueOf(attrs.get("http.target")).contains("user"));
    }

    @Test
    void restTemplateResponseErrorsMarkTheSpanFailed() {
        server.status(503);
        RestTemplate template = new RestTemplate();
        new GologRestTemplateCustomizer(new GologRestTemplateInterceptor(client)).customize(template);

        try {
            template.getForObject(server.baseUrl() + "/unavailable", String.class);
        } catch (RuntimeException expected) {
            // RestTemplate translates the 5xx into an exception.
        }

        Map<String, Object> span = BootTestSupport.onlySpan(collector, client);
        assertEquals("ERROR", span.get("status"));
        assertEquals(Long.valueOf(503L), BootTestSupport.attrs(span).get("http.status_code"));
    }

    @Test
    void restTemplateTransportErrorsMarkTheSpanFailed() {
        RestTemplate template = new RestTemplate();
        new GologRestTemplateCustomizer(new GologRestTemplateInterceptor(client)).customize(template);
        try {
            template.getForObject("http://127.0.0.1:1/nowhere", String.class);
        } catch (RuntimeException expected) {
            // connection refused
        }
        Map<String, Object> span = BootTestSupport.onlySpan(collector, client);
        assertEquals("ERROR", span.get("status"));
        assertNotNull(BootTestSupport.attrs(span).get("error.type"));
    }

    @Test
    void okHttpCreatesClientSpanAndPropagatesTraceparent() throws Exception {
        OkHttpClient http = new OkHttpClient.Builder()
                .addInterceptor(GologOkHttp.interceptor(client))
                .build();
        Request request = new Request.Builder().url(server.baseUrl() + "/ping").build();
        assertEquals(200, http.newCall(request).execute().code());

        RecordingHttpServer.Record record = server.awaitRequest(3000L);
        Map<String, Object> span = BootTestSupport.onlySpan(collector, client);
        assertEquals("GET 127.0.0.1", span.get("name"));
        assertEquals("CLIENT", span.get("kind"));
        assertEquals(Long.valueOf(200L), BootTestSupport.attrs(span).get("http.status_code"));
        assertTrue(record.header(Tracer.HEADER_TRACEPARENT).contains(String.valueOf(span.get("span_id"))));
    }

    @Test
    void okHttpErrorsMarkTheSpanFailed() throws Exception {
        server.status(500);
        OkHttpClient http = new OkHttpClient.Builder()
                .addInterceptor(GologOkHttp.interceptor(client))
                .build();
        assertEquals(500, http.newCall(new Request.Builder().url(server.baseUrl() + "/boom").build())
                .execute().code());
        Map<String, Object> span = BootTestSupport.onlySpan(collector, client);
        assertEquals("ERROR", span.get("status"));
    }

    @Test
    void webClientCreatesClientSpanAndPropagatesTraceparent() {
        WebClient webClient = WebClient.builder()
                .filter(new GologWebClientFilter(client))
                .build();
        assertEquals("ok", webClient.get().uri(server.baseUrl() + "/ping")
                .retrieve().bodyToMono(String.class).block());

        RecordingHttpServer.Record record = server.awaitRequest(3000L);
        Map<String, Object> span = BootTestSupport.onlySpan(collector, client);
        assertEquals("GET 127.0.0.1", span.get("name"));
        assertEquals("CLIENT", span.get("kind"));
        assertEquals(Long.valueOf(200L), BootTestSupport.attrs(span).get("http.status_code"));
        assertTrue(record.header(Tracer.HEADER_TRACEPARENT).contains(String.valueOf(span.get("span_id"))));
    }

    @Test
    void webClientReplacesAnInboundTraceparentInsteadOfAppendingOne() {
        WebClient webClient = WebClient.builder()
                .filter(new GologWebClientFilter(client))
                .build();
        String stale = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";
        assertEquals("ok", webClient.get().uri(server.baseUrl() + "/ping")
                .header(Tracer.HEADER_TRACEPARENT, stale)
                .retrieve().bodyToMono(String.class).block());

        RecordingHttpServer.Record record = server.awaitRequest(3000L);
        assertEquals(1, record.headerCount(Tracer.HEADER_TRACEPARENT),
                "traceparent must be set, not appended");
        assertTrue(record.header(Tracer.HEADER_TRACEPARENT).contains(
                String.valueOf(BootTestSupport.onlySpan(collector, client).get("span_id"))));
    }

    @Test
    void webClientUsesTheParentCapturedWhenTheFilterRuns() {
        GologWebClientFilter filter = new GologWebClientFilter(client);
        ClientRequest request = ClientRequest.create(HttpMethod.GET,
                java.net.URI.create("http://127.0.0.1/ping")).build();
        Span parent = client.tracer().startSpan("assembled-parent");
        Mono<ClientResponse> pending;
        try (Scope ignored = parent.makeCurrent()) {
            pending = filter.filter(request, req -> Mono.just(
                    ClientResponse.create(HttpStatus.OK).build()));
        }
        // Subscribed after the parent scope is gone (a different thread would
        // have the same empty thread-local).
        assertNotNull(pending.block());
        parent.end();

        Map<String, Object> span = clientSpan();
        assertEquals(parent.traceId(), span.get("trace_id"));
        assertEquals(parent.spanId(), span.get("parent_span_id"));
    }

    @Test
    void feignCreatesClientSpanAndPropagatesTraceparent() {
        PingApi api = Feign.builder()
                .client(new feign.Client.Default(null, null))
                .addCapability(new GologFeignCapability(client))
                .requestInterceptor(new GologFeignInterceptor(client))
                .target(PingApi.class, server.baseUrl());

        // The RequestInterceptor propagates the parent context first; the client
        // decorator must replace it with the CLIENT span context.
        Span parent = client.tracer().startSpan("parent-operation");
        try (Scope ignored = parent.makeCurrent()) {
            assertEquals("ok", api.ping());
        } finally {
            parent.end();
        }

        RecordingHttpServer.Record record = server.awaitRequest(3000L);
        Map<String, Object> span = clientSpan();
        assertEquals("GET 127.0.0.1", span.get("name"));
        assertEquals(parent.traceId(), span.get("trace_id"));
        assertEquals(parent.spanId(), span.get("parent_span_id"));
        assertEquals(Long.valueOf(200L), BootTestSupport.attrs(span).get("http.status_code"));
        String traceparent = record.header(Tracer.HEADER_TRACEPARENT);
        assertNotNull(traceparent);
        assertEquals("00-" + parent.traceId() + "-" + span.get("span_id") + "-01", traceparent,
                "exactly one traceparent header carrying the CLIENT span must be sent");
    }

    @Test
    void feignClientErrorsMarkTheSpanFailed() {
        server.status(502);
        PingApi api = Feign.builder()
                .client(new feign.Client.Default(null, null))
                .addCapability(new GologFeignCapability(client))
                .target(PingApi.class, server.baseUrl());
        try {
            api.ping();
        } catch (RuntimeException expected) {
            // Feign throws for non-2xx without an error decoder
        }
        Map<String, Object> span = BootTestSupport.onlySpan(collector, client);
        assertEquals("ERROR", span.get("status"));
        assertEquals(Long.valueOf(502L), BootTestSupport.attrs(span).get("http.status_code"));
    }
}
