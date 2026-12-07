package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.TraceContextHolder;
import cn.wyeye.golog.Tracer;
import feign.RequestInterceptor;
import feign.RequestTemplate;

/**
 * OpenFeign {@link RequestInterceptor} that propagates the current goLogs
 * tracing context into the outgoing request
 * (docs/protocol.md §7, docs/sdk-design.md §3).
 *
 * <p>It injects the W3C {@code traceparent} header of the thread's current
 * context. The CLIENT span itself is created one layer deeper, by
 * {@link GologFeignClient} (registered through
 * {@link GologFeignCapability}), because a {@code RequestInterceptor} only runs
 * before the request and cannot observe the response status or transport
 * errors; the client decorator overwrites the header with its own CLIENT span
 * context. Registration as a bean keeps plain {@code feign.RequestInterceptor}
 * setups propagating at least the caller's context.</p>
 */
public class GologFeignInterceptor implements RequestInterceptor {

    private final Golog client;

    public GologFeignInterceptor(Golog client) {
        this.client = client;
    }

    @Override
    public void apply(RequestTemplate template) {
        if (template == null) {
            return;
        }
        try {
            TraceContext current = TraceContextHolder.current();
            if (current == null || !current.isValid()) {
                return;
            }
            Tracer tracer = client == null ? null : client.tracer();
            if (tracer == null) {
                return;
            }
            // removeHeader first: header() appends, and a stale traceparent
            // from an earlier interceptor must be replaced, not duplicated.
            template.removeHeader(TraceContext.HEADER_TRACEPARENT);
            template.removeHeader(TraceContext.HEADER_TRACESTATE);
            tracer.inject(current, (name, value) -> template.header(name, value));
        } catch (Throwable ignored) {
            // Propagation must never break the outbound call.
        }
    }
}
