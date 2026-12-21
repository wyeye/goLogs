package cn.wyeye.golog.spring.boot2;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.Scope;
import cn.wyeye.golog.Span;
import cn.wyeye.golog.SpanStatus;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.Tracer;
import cn.wyeye.golog.internal.Peer;
import okhttp3.Interceptor;
import okhttp3.Request;
import okhttp3.Response;

import java.io.IOException;

/**
 * OkHttp {@link Interceptor} that creates a CLIENT span and injects the W3C
 * {@code traceparent} header (docs/sdk-design.md §3, docs/protocol.md §7).
 *
 * <p>Usable without Spring:</p>
 *
 * <pre>{@code
 * OkHttpClient http = new OkHttpClient.Builder()
 *         .addInterceptor(GologOkHttp.interceptor())
 *         .build();
 * }</pre>
 *
 * <p>The span is named {@code "<METHOD> <host>"} and is made current while the
 * call runs, so logs emitted by OkHttp event listeners carry the CLIENT ids.
 * {@code http.method}, {@code http.host} and {@code http.status_code} are
 * recorded; IO errors and {@code 5xx} responses mark the span ERROR.</p>
 */
public class GologOkHttp implements Interceptor {

    private final Golog client;
    private final String peerService;

    public GologOkHttp(Golog client) {
        this(client, null);
    }

    /**
     * @param peerService optional logical downstream name recorded as
     *                    {@code peer.service} (never inferred)
     */
    public GologOkHttp(Golog client, String peerService) {
        this.client = client;
        this.peerService = peerService;
    }

    /**
     * A new interceptor bound to the process-wide client
     * ({@link Golog#get()}, resolved lazily on every call).
     */
    public static Interceptor interceptor() {
        return new GologOkHttp(null, null);
    }

    /**
     * A new interceptor bound to an explicit client.
     *
     * @param client the client to report to
     */
    public static Interceptor interceptor(Golog client) {
        return new GologOkHttp(client, null);
    }

    /**
     * An interceptor with an explicit logical downstream name.
     *
     * @param client      the client to report to, or {@code null} for the
     *                    process-wide client
     * @param peerService recorded as {@code peer.service}
     */
    public static Interceptor interceptor(Golog client, String peerService) {
        return new GologOkHttp(client, peerService);
    }

    @Override
    public Response intercept(Chain chain) throws IOException {
        Request request = chain.request();
        Tracer tracer = tracer();
        if (tracer == null || request == null) {
            return chain.proceed(request);
        }
        String method = request.method();
        String host = request.url() == null ? "unknown" : request.url().host();
        Span span;
        try {
            span = tracer.startClientSpan(method + " " + host);
        } catch (Throwable t) {
            return chain.proceed(request);
        }
        if (span == null) {
            return chain.proceed(request);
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
            span.setAttribute("http.target", Peer.target(request.url() == null ? null : request.url().uri()));
            annotatePeer(span, request.url() == null ? null : request.url().uri());
            Request.Builder builder = request.newBuilder();
            try {
                // header() replaces the value for a name; removing first also
                // drops a stale tracestate from another trace.
                builder.removeHeader(TraceContext.HEADER_TRACEPARENT);
                builder.removeHeader(TraceContext.HEADER_TRACESTATE);
                tracer.inject(span.context(), (name, value) -> builder.header(name, value));
            } catch (Throwable ignored) {
                // Header injection must never break the call.
            }
            Response response = chain.proceed(builder.build());
            int status = response.code();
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
            Golog target = client != null ? client : Golog.get();
            return target == null ? null : target.tracer();
        } catch (Throwable t) {
            return null;
        }
    }

    private void annotatePeer(Span span, java.net.URI uri) {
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
}
