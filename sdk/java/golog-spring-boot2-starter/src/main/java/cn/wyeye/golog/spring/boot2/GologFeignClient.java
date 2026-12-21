package cn.wyeye.golog.spring.boot2;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.Scope;
import cn.wyeye.golog.Span;
import cn.wyeye.golog.SpanStatus;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.Tracer;
import cn.wyeye.golog.internal.Peer;
import feign.Client;
import feign.Request;
import feign.Response;

import java.io.IOException;
import java.net.URI;
import java.util.Collection;

/**
 * {@code feign.Client} decorator that creates a CLIENT span with the full
 * request/response lifecycle (docs/sdk-design.md §3).
 *
 * <p>The span is named {@code "<METHOD> <host>"}, is a child of the current
 * context and carries {@code http.method}, {@code http.host} and
 * {@code http.status_code}; transport errors and {@code 5xx} responses mark it
 * ERROR. The W3C {@code traceparent} header is written on the built request
 * (replacing a value that {@link GologFeignInterceptor} may have propagated),
 * so downstream services continue the CLIENT span.</p>
 *
 * <p>Register it with {@link GologFeignCapability}.</p>
 */
public class GologFeignClient implements Client {

    private final Golog golog;
    private final Client delegate;
    private final String peerService;

    public GologFeignClient(Golog golog, Client delegate) {
        this(golog, delegate, null);
    }

    /**
     * @param peerService optional logical downstream name recorded as
     *                    {@code peer.service} (never inferred)
     */
    public GologFeignClient(Golog golog, Client delegate, String peerService) {
        this.golog = golog;
        this.delegate = delegate;
        this.peerService = peerService;
    }

    @Override
    public Response execute(Request request, Request.Options options) throws IOException {
        Tracer tracer = tracer();
        if (tracer == null || request == null) {
            return delegate.execute(request, options);
        }
        String method = request.httpMethod() == null ? "HTTP" : request.httpMethod().name();
        String host = host(request.url());
        Span span;
        try {
            span = tracer.startClientSpan(method + " " + host);
        } catch (Throwable t) {
            return delegate.execute(request, options);
        }
        if (span == null) {
            return delegate.execute(request, options);
        }
        Scope scope = null;
        try {
            try {
                scope = span.makeCurrent();
            } catch (Throwable ignored) {
                // best effort
            }
            span.setAttribute("http.method", method);
            span.setAttribute("http.host", host);
            span.setAttribute("http.target", Peer.target(request.url()));
            annotatePeer(span, request.url());
            inject(tracer, span, request);
            Response response = delegate.execute(request, options);
            if (response != null) {
                span.setAttribute("http.status_code", Integer.valueOf(response.status()));
                if (response.status() >= 500) {
                    span.setStatus(SpanStatus.ERROR);
                }
            }
            return response;
        } catch (IOException e) {
            record(span, e);
            throw e;
        } catch (RuntimeException e) {
            record(span, e);
            throw e;
        } finally {
            if (scope != null) {
                try {
                    scope.close();
                } catch (Throwable ignored) {
                    // ignore
                }
            }
            try {
                span.end();
            } catch (Throwable ignored) {
                // Reporting must never break the call.
            }
        }
    }

    private Tracer tracer() {
        try {
            return golog == null ? null : golog.tracer();
        } catch (Throwable t) {
            return null;
        }
    }

    private void inject(Tracer tracer, Span span, Request request) {
        try {
            clear(request, TraceContext.HEADER_TRACEPARENT);
            clear(request, TraceContext.HEADER_TRACESTATE);
            tracer.inject(span.context(), (name, value) -> request.header(name, value));
        } catch (Throwable ignored) {
            // Header injection must never break the call.
        }
    }

    private static void clear(Request request, String name) {
        Collection<String> existing = request.headers().get(name);
        if (existing != null) {
            existing.clear();
        }
    }

    private void annotatePeer(Span span, String url) {
        try {
            String peer = Peer.host(url);
            if (peer != null && !peer.isEmpty()) {
                span.setAttribute("net.peer.name", peer);
            }
            int port = Peer.port(url);
            if (port > 0) {
                span.setAttribute("net.peer.port", Integer.valueOf(port));
            }
            if (peerService != null && !peerService.isEmpty()) {
                span.setAttribute("peer.service", peerService);
            }
        } catch (Throwable ignored) {
            // Attributes must never break the call.
        }
    }

    private static void record(Span span, Throwable error) {
        try {
            span.recordException(error);
        } catch (Throwable ignored) {
            // ignore
        }
    }

    private static String host(String url) {
        if (url == null || url.isEmpty()) {
            return "unknown";
        }
        try {
            URI uri = URI.create(url);
            if (uri.getHost() != null && !uri.getHost().isEmpty()) {
                return uri.getHost();
            }
            if (uri.getAuthority() != null && !uri.getAuthority().isEmpty()) {
                return uri.getAuthority();
            }
        } catch (RuntimeException ignored) {
            // fall through
        }
        return "unknown";
    }

    /** The decorated client. */
    public Client delegate() {
        return delegate;
    }
}
