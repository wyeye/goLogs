package cn.wyeye.golog.servlet.jakarta;

import jakarta.servlet.http.HttpServletRequest;

/**
 * Pluggable normalisation of the HTTP request path into a low-cardinality
 * route name (docs/sdk-design.md §3, docs/protocol.md §7).
 *
 * <p>{@link GologFilter} uses the returned value for the SERVER span name
 * ({@code "<METHOD> <route>"}) and for the {@code http.route} attribute. When
 * no namer is configured, or the namer returns {@code null}/blank, the raw
 * {@link HttpServletRequest#getRequestURI() request URI} is used.</p>
 *
 * <p>Typical implementations drop path parameters, e.g. mapping
 * {@code /orders/42/items} to {@code /orders/:id/items}. The namer must be
 * fast, side-effect free and must never throw; exceptions thrown by a namer
 * are caught by the filter and the raw URI is used instead.</p>
 */
public interface RouteNamer {

    /**
     * Returns the route name of a request.
     *
     * @param request the current request (never {@code null})
     * @return the route name, or {@code null} to fall back to the request URI
     */
    String route(HttpServletRequest request);

    /**
     * The default namer: uses {@link HttpServletRequest#getRequestURI()}.
     */
    static RouteNamer identity() {
        return new RouteNamer() {
            @Override
            public String route(HttpServletRequest request) {
                return request == null ? null : request.getRequestURI();
            }
        };
    }
}
