package cn.wyeye.golog.spring.boot2;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.Span;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.TraceContextHolder;
import cn.wyeye.golog.SpanStatus;
import cn.wyeye.golog.Tracer;
import cn.wyeye.golog.internal.Peer;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.ExchangeFilterFunction;
import org.springframework.web.reactive.function.client.ExchangeFunction;
import reactor.core.publisher.Mono;

import java.net.URI;

/**
 * {@code WebClient} exchange filter that creates a CLIENT span and injects the
 * W3C {@code traceparent} header (docs/protocol.md §7,
 * docs/sdk-design.md §3).
 *
 * <p>The span is named {@code "<METHOD> <host>"} and starts when the exchange is
 * subscribed (inside {@link Mono#defer}, so reactive callers do not pay for
 * spans they never run). {@code http.method}, {@code http.host} and
 * {@code http.status_code} are recorded; errors and {@code 5xx} responses mark
 * the span ERROR. The span is ended in {@code doFinally}, i.e. also on
 * cancellation.</p>
 *
 * <p>Note that Reactor context propagation of the <em>goLogs</em> thread local
 * is not supported: the span is a child of the context that is current on the
 * assembling thread, and it is not made current (Reactor may execute the
 * subscription on another thread). Use {@code @Traced} or explicit spans for
 * async code.</p>
 */
public final class GologWebClientFilter implements ExchangeFilterFunction {

    private final Golog client;
    private final String peerService;

    public GologWebClientFilter(Golog client) {
        this(client, null);
    }

    /**
     * @param peerService optional logical downstream name recorded as
     *                    {@code peer.service} (never inferred)
     */
    public GologWebClientFilter(Golog client, String peerService) {
        this.client = client;
        this.peerService = peerService;
    }

    @Override
    public Mono<ClientResponse> filter(ClientRequest request, ExchangeFunction next) {
        Tracer tracer = tracer();
        if (tracer == null) {
            return next.exchange(request);
        }
        // Capture the parent on the assembling thread: Reactor may subscribe on
        // a different thread where the goLogs thread local is no longer set.
        final TraceContext parent = TraceContextHolder.current();
        return Mono.defer(() -> {
            String method = request.method() == null ? "HTTP" : request.method().name();
            String host = host(request.url());
            Span span;
            try {
                span = tracer.startClientSpan(method + " " + host, parent);
            } catch (Throwable t) {
                return next.exchange(request);
            }
            if (span == null) {
                return next.exchange(request);
            }
            ClientRequest outbound;
            try {
                ClientRequest.Builder builder = ClientRequest.from(request);
                // set, not add: an existing traceparent/tracestate must be
                // replaced, not duplicated.
                builder.headers(headers -> {
                    headers.remove(TraceContext.HEADER_TRACEPARENT);
                    headers.remove(TraceContext.HEADER_TRACESTATE);
                    tracer.inject(span.context(), (name, value) -> headers.set(name, value));
                });
                outbound = builder.build();
            } catch (Throwable t) {
                span.end();
                return next.exchange(request);
            }
            span.setAttribute("http.method", method);
            span.setAttribute("http.host", host);
            span.setAttribute("http.target", Peer.target(request.url()));
            annotatePeer(span, request.url());
            return next.exchange(outbound)
                    .doOnNext(response -> {
                        try {
                            int status = statusOf(response);
                            span.setAttribute("http.status_code", Integer.valueOf(status));
                            if (status >= 500) {
                                span.setStatus(SpanStatus.ERROR);
                            }
                        } catch (Throwable ignored) {
                            // Attributes must never break the exchange.
                        }
                    })
                    .doOnError(error -> {
                        try {
                            span.recordException(error);
                        } catch (Throwable ignored) {
                            // ignore
                        }
                    })
                    .doFinally(signal -> {
                        try {
                            span.end();
                        } catch (Throwable ignored) {
                            // ignore
                        }
                    });
        });
    }

    private Tracer tracer() {
        try {
            return client == null ? null : client.tracer();
        } catch (Throwable t) {
            return null;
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
            // Attributes must never break the exchange.
        }
    }

    private static int statusOf(ClientResponse response) {
        try {
            return response.statusCode().value();
        } catch (Throwable t) {
            return 0;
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
