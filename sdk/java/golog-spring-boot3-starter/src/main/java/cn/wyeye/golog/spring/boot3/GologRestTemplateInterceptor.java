package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.Scope;
import cn.wyeye.golog.Span;
import cn.wyeye.golog.SpanStatus;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.Tracer;
import cn.wyeye.golog.internal.Peer;
import org.springframework.http.HttpRequest;
import org.springframework.http.client.ClientHttpRequestExecution;
import org.springframework.http.client.ClientHttpRequestInterceptor;
import org.springframework.http.client.ClientHttpResponse;

import java.io.IOException;
import java.net.URI;

/**
 * {@code RestTemplate} interceptor that creates a CLIENT span and propagates
 * the W3C {@code traceparent} header (docs/protocol.md §7).
 *
 * <p>The span is named {@code "<METHOD> <host>"} and is a child of the current
 * context; without a current context a new root trace is started (and sampled
 * according to {@code golog.trace-sample-ratio}). {@code http.method},
 * {@code http.host} and {@code http.status_code} are recorded; transport
 * exceptions and {@code 5xx} responses mark the span ERROR.</p>
 *
 * <p>It is applied to every {@code RestTemplate} through
 * {@link GologRestTemplateCustomizer} (templates built by
 * {@code RestTemplateBuilder}) and a bean post-processor (templates built with
 * {@code new RestTemplate()}).</p>
 */
public class GologRestTemplateInterceptor implements ClientHttpRequestInterceptor {

    private final Golog client;
    private final String peerService;

    public GologRestTemplateInterceptor(Golog client) {
        this(client, null);
    }

    /**
     * @param peerService optional logical downstream name recorded as
     *                    {@code peer.service} (never inferred)
     */
    public GologRestTemplateInterceptor(Golog client, String peerService) {
        this.client = client;
        this.peerService = peerService;
    }

    @Override
    public ClientHttpResponse intercept(HttpRequest request, byte[] body,
                                        ClientHttpRequestExecution execution) throws IOException {
        Tracer tracer = tracer();
        if (tracer == null) {
            return execution.execute(request, body);
        }
        URI uri = request.getURI();
        String method = String.valueOf(request.getMethod());
        Span span;
        try {
            span = tracer.startClientSpan(method + " " + host(uri));
        } catch (Throwable t) {
            return execution.execute(request, body);
        }
        if (span == null) {
            return execution.execute(request, body);
        }
        Scope scope = null;
        try {
            try {
                scope = span.makeCurrent();
            } catch (Throwable ignored) {
                // Tracing context propagation is best effort.
            }
            span.setAttribute("http.method", method);
            span.setAttribute("http.host", host(uri));
            span.setAttribute("http.target", Peer.target(uri));
            annotatePeer(span, uri);
            inject(tracer, span, request);
            ClientHttpResponse response = execution.execute(request, body);
            int status = statusOf(response);
            span.setAttribute("http.status_code", Integer.valueOf(status));
            if (status >= 500) {
                span.setStatus(SpanStatus.ERROR);
            }
            return response;
        } catch (IOException e) {
            record(span, e);
            throw e;
        } catch (RuntimeException e) {
            record(span, e);
            throw e;
        } finally {
            close(scope);
            try {
                span.end();
            } catch (Throwable ignored) {
                // Reporting must never break the outbound call.
            }
        }
    }

    private Tracer tracer() {
        try {
            return client == null ? null : client.tracer();
        } catch (Throwable t) {
            return null;
        }
    }

    private void inject(Tracer tracer, Span span, HttpRequest request) {
        try {
            // Set, not add: an existing traceparent is replaced, never duplicated.
            request.getHeaders().remove(TraceContext.HEADER_TRACEPARENT);
            request.getHeaders().remove(TraceContext.HEADER_TRACESTATE);
            tracer.inject(span.context(), (name, value) -> request.getHeaders().set(name, value));
        } catch (Throwable ignored) {
            // Header injection must never break the outbound call.
        }
    }

    private void annotatePeer(Span span, URI uri) {
        try {
            String peer = Peer.host(uri);
            if (peer != null && !peer.isEmpty()) {
                span.setAttribute("net.peer.name", peer);
            }
            int port = Peer.port(uri);
            if (port > 0) {
                span.setAttribute("net.peer.port", Integer.valueOf(port));
            }
            if (peerService != null && !peerService.isEmpty()) {
                span.setAttribute("peer.service", peerService);
            }
        } catch (Throwable ignored) {
            // Attributes must never break the outbound call.
        }
    }

    private static int statusOf(ClientHttpResponse response) {
        try {
            return response.getStatusCode().value();
        } catch (Throwable t) {
            return 0;
        }
    }

    private static void record(Span span, Throwable error) {
        try {
            span.recordException(error);
        } catch (Throwable ignored) {
            // ignore
        }
    }

    private static void close(Scope scope) {
        if (scope != null) {
            try {
                scope.close();
            } catch (Throwable ignored) {
                // ignore
            }
        }
    }

    private static String host(URI uri) {
        if (uri == null) {
            return "unknown";
        }
        if (uri.getHost() != null && !uri.getHost().isEmpty()) {
            return uri.getHost();
        }
        if (uri.getAuthority() != null && !uri.getAuthority().isEmpty()) {
            return uri.getAuthority();
        }
        return "unknown";
    }
}
