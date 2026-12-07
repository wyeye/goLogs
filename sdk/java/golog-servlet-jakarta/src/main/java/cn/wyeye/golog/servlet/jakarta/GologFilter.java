package cn.wyeye.golog.servlet.jakarta;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.Scope;
import cn.wyeye.golog.Span;
import cn.wyeye.golog.SpanKind;
import cn.wyeye.golog.SpanStatus;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.Tracer;

import jakarta.servlet.AsyncContext;
import jakarta.servlet.AsyncEvent;
import jakarta.servlet.AsyncListener;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.FilterConfig;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Servlet {@link Filter} that integrates an application into goLogs tracing
 * (docs/sdk-design.md §3, docs/protocol.md §7).
 *
 * <p>For every request it</p>
 * <ol>
 *   <li>extracts the strict W3C {@code traceparent} ({@link Tracer#extract}) —
 *       an inbound trace is continued, otherwise a new root trace is started
 *       and sampled according to {@code trace_sample_ratio};</li>
 *   <li>starts a SERVER span named {@code "<METHOD> <route>"}
 *       ({@link #setRouteNamer}, default: the raw URI) and makes it current, so
 *       that
 *       {@code GologAppender} mirrors {@code trace_id}/{@code span_id} into
 *       {@code MDC}/{@code ThreadContext} and every record logged inside the
 *       request carries them;</li>
 *   <li>sets the {@code X-Trace-Id} response header <em>before</em> the chain
 *       runs, so the application/gateway can always read it;</li>
 *   <li>records {@code http.method}, {@code http.target}, {@code http.route}
 *       and {@code http.status_code}; {@code >= 500} and thrown exceptions mark
 *       the span ERROR (exceptions are re-thrown unchanged);</li>
 *   <li>for asynchronous requests ({@link HttpServletRequest#isAsyncStarted()})
 *       finishes the span from an {@link AsyncListener} instead of the filter
 *       thread.</li>
 * </ol>
 *
 * <p><b>Never breaks the request.</b> Every SDK interaction is wrapped in
 * {@code catch (Throwable)}; only the application's own exception leaves the
 * filter. When no client is initialised ({@link Golog#get()} returns the
 * disabled instance) or the client is disabled, the filter is a pass-through.</p>
 *
 * <p>Register it in {@code web.xml} (or
 * {@code AbstractAnnotationConfigDispatcherServletInitializer#getServletFilters}):</p>
 *
 * <pre>{@code
 * <filter>
 *   <filter-name>golog</filter-name>
 *   <filter-class>cn.wyeye.golog.servlet.jakarta.GologFilter</filter-class>
 *   <init-param><param-name>excludePaths</param-name>
 *       <param-value>/actuator/**,/health,*.css</param-value></init-param>
 * </filter>
 * <filter-mapping>
 *   <filter-name>golog</filter-name>
 *   <url-pattern>/*</url-pattern>
 *   <dispatcher>REQUEST</dispatcher>
 *   <dispatcher>ASYNC</dispatcher>
 * </filter-mapping>
 * }</pre>
 *
 * <p>Only {@link DispatcherType#REQUEST} dispatches create a span; ASYNC and
 * ERROR dispatches of the same request are traced by the original span
 * (avoiding duplicate SERVER spans).</p>
 */
public class GologFilter implements Filter {

    /** Request attribute set by Spring MVC to the best matching handler pattern. */
    public static final String ATTR_BEST_MATCHING_PATTERN =
            "org.springframework.web.servlet.HandlerMapping.bestMatchingPattern";

    /** Init parameter name for the comma separated exclude list. */
    public static final String INIT_PARAM_EXCLUDE_PATHS = "excludePaths";
    /** Init parameter name for a {@link RouteNamer} implementation class. */
    public static final String INIT_PARAM_ROUTE_NAMER = "routeNamer";

    /** Paths ignored by default (health probes, actuator, static resources). */
    public static final String[] DEFAULT_EXCLUDE_PATHS = {
            "/actuator/**",
            "/health",
            "/healthz",
            "/readyz",
            "/livez",
            "/metrics",
            "/favicon.ico",
            "*.css",
            "*.js",
            "*.map",
            "*.png",
            "*.jpg",
            "*.jpeg",
            "*.gif",
            "*.ico",
            "*.svg",
            "*.woff",
            "*.woff2",
            "*.ttf",
            "*.eot",
    };

    private volatile Golog client;
    private volatile ExcludeMatcher excludeMatcher = ExcludeMatcher.of(DEFAULT_EXCLUDE_PATHS);
    private volatile RouteNamer routeNamer;

    /**
     * Creates a filter that uses the process-wide client ({@link Golog#get()}),
     * resolved lazily on the first request so that the filter can be created
     * before {@link Golog#init}.
     */
    public GologFilter() {
    }

    /**
     * Creates a filter backed by an explicit client (used by the Spring Boot
     * starters and by tests).
     */
    public GologFilter(Golog client) {
        this.client = client;
    }

    /** Creates a filter backed by an explicit client and a route namer. */
    public GologFilter(Golog client, RouteNamer routeNamer) {
        this.client = client;
        this.routeNamer = routeNamer;
    }

    /**
     * Replaces the exclude list; {@code null} or an empty list keeps the
     * {@linkplain #DEFAULT_EXCLUDE_PATHS defaults}, blank entries are ignored.
     */
    public void setExcludePaths(String... patterns) {
        if (patterns != null && patterns.length > 0) {
            this.excludeMatcher = ExcludeMatcher.of(patterns);
        }
    }

    /** Replaces the exclude list with a comma separated value. */
    public void setExcludePaths(String csv) {
        if (csv != null && !csv.trim().isEmpty()) {
            this.excludeMatcher = ExcludeMatcher.of(csv);
        }
    }

    /** Replaces the exclude list with the given collection. */
    public void setExcludePaths(Collection<String> patterns) {
        if (patterns != null && !patterns.isEmpty()) {
            this.excludeMatcher = ExcludeMatcher.of(patterns);
        }
    }

    /** Replaces the exclude list entirely ({@link ExcludeMatcher#empty()} to trace everything). */
    public void setExcludeMatcher(ExcludeMatcher matcher) {
        this.excludeMatcher = matcher == null ? ExcludeMatcher.empty() : matcher;
    }

    /** The active exclude matcher (never {@code null}). */
    public ExcludeMatcher excludeMatcher() {
        return excludeMatcher;
    }

    /** Sets the route namer; {@code null} uses the raw request URI. */
    public void setRouteNamer(RouteNamer routeNamer) {
        this.routeNamer = routeNamer;
    }

    /** The configured route namer, or {@code null}. */
    public RouteNamer routeNamer() {
        return routeNamer;
    }

    /** Sets the client explicitly ({@code null} falls back to {@link Golog#get()}). */
    public void setClient(Golog client) {
        this.client = client;
    }

    /**
     * The client used by this filter: the explicitly configured one, otherwise
     * the process-wide client of the current thread's class loader.
     */
    public Golog client() {
        Golog explicit = client;
        if (explicit != null) {
            return explicit;
        }
        try {
            return Golog.get();
        } catch (Throwable t) {
            return null;
        }
    }

    @Override
    public void init(FilterConfig config) throws ServletException {
        if (config == null) {
            return;
        }
        try {
            String excludePaths = config.getInitParameter(INIT_PARAM_EXCLUDE_PATHS);
            if (excludePaths != null && !excludePaths.trim().isEmpty()) {
                setExcludePaths(excludePaths);
            }
            String namerClass = config.getInitParameter(INIT_PARAM_ROUTE_NAMER);
            if (namerClass != null && !namerClass.trim().isEmpty()) {
                Class<?> type = Class.forName(namerClass.trim(), true, classLoader());
                setRouteNamer((RouteNamer) type.getDeclaredConstructor().newInstance());
            }
        } catch (Throwable ignored) {
            // A broken init parameter must not fail the application start; the
            // defaults are kept.
        }
    }

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        if (!(request instanceof HttpServletRequest) || !(response instanceof HttpServletResponse)
                || chain == null) {
            if (chain != null) {
                chain.doFilter(request, response);
            }
            return;
        }
        HttpServletRequest httpRequest = (HttpServletRequest) request;
        HttpServletResponse httpResponse = (HttpServletResponse) response;

        Golog target = client();
        String uri = safeUri(httpRequest);
        if (!shouldTrace(httpRequest, target, uri)) {
            chain.doFilter(request, response);
            return;
        }

        Tracer tracer = tracerOf(target);
        Span span = tracer == null ? null : startSpan(tracer, httpRequest, uri);
        Scope scope = attach(span);
        if (span != null) {
            setTraceIdHeader(httpResponse, span);
        }

        Throwable failure = null;
        boolean asyncStarted = false;
        try {
            chain.doFilter(request, response);
            asyncStarted = isAsyncStarted(httpRequest);
        } catch (IOException e) {
            failure = e;
            throw e;
        } catch (ServletException e) {
            failure = e;
            throw e;
        } catch (RuntimeException e) {
            failure = e;
            throw e;
        } catch (Error e) {
            failure = e;
            throw e;
        } finally {
            if (span != null) {
                Finisher finisher = new Finisher(span, httpRequest, httpResponse, uri);
                if (asyncStarted) {
                    finisher.finishAfterAsync(httpRequest);
                } else {
                    finisher.finish(failure, false);
                }
            }
            close(scope);
        }
    }

    @Override
    public void destroy() {
        // Nothing to release: the client is owned by the application.
    }

    // --- span handling ------------------------------------------------------

    private boolean shouldTrace(HttpServletRequest request, Golog target, String uri) {
        if (target == null || uri == null) {
            return false;
        }
        try {
            if (!target.enabled()) {
                return false;
            }
        } catch (Throwable t) {
            return false;
        }
        DispatcherType dispatcherType = dispatcherType(request);
        if (dispatcherType != null && dispatcherType != DispatcherType.REQUEST) {
            // ASYNC/ERROR/INCLUDE/FORWARD dispatches belong to the span created
            // for the original REQUEST dispatch.
            return false;
        }
        try {
            return !excludeMatcher.matches(uri);
        } catch (Throwable t) {
            return true;
        }
    }

    private Span startSpan(Tracer tracer, HttpServletRequest request, String uri) {
        try {
            TraceContext remote = tracer.extract(new java.util.function.Function<String, String>() {
                @Override
                public String apply(String name) {
                    return request.getHeader(name);
                }
            });
            return tracer.startServerSpan(name(request, uri), remote);
        } catch (Throwable t) {
            return null;
        }
    }

    /**
     * Builds the SERVER span name: {@code "<METHOD> <route>"} where the route
     * comes from the {@linkplain #setRouteNamer configured namer} (default: the
     * request URI).
     *
     * <p>The span is named with this provisional name before the chain runs,
     * because Spring's {@code bestMatchingPattern} attribute only exists
     * afterwards; {@link Finisher} then renames the span to
     * {@code "<METHOD> <pattern>"} through {@link Span#updateName(String)} so
     * that span names stay low cardinality.</p>
     */
    private String name(HttpServletRequest request, String uri) {
        return spanName(request, route(request, uri));
    }

    /** {@code "<METHOD> <route>"}, the SERVER span name of this filter. */
    private static String spanName(HttpServletRequest request, String route) {
        String method = request.getMethod() == null ? "HTTP" : request.getMethod();
        return method + " " + route;
    }

    private String route(HttpServletRequest request, String uri) {
        RouteNamer namer = routeNamer;
        if (namer != null) {
            try {
                String named = namer.route(request);
                if (named != null && !named.trim().isEmpty()) {
                    return named.trim();
                }
            } catch (Throwable ignored) {
                // fall through to the raw URI
            }
        }
        return uri;
    }

    private Scope attach(Span span) {
        if (span == null) {
            return null;
        }
        try {
            return span.makeCurrent();
        } catch (Throwable t) {
            return null;
        }
    }

    private void close(Scope scope) {
        if (scope == null) {
            return;
        }
        try {
            scope.close();
        } catch (Throwable ignored) {
            // Restoring the thread local context must never break a request.
        }
    }

    private void setTraceIdHeader(HttpServletResponse response, Span span) {
        try {
            if (!response.isCommitted()) {
                response.setHeader(Tracer.HEADER_TRACE_ID_RESPONSE, span.traceId());
            }
        } catch (Throwable ignored) {
            // Response headers are best effort.
        }
    }

    private static Tracer tracerOf(Golog target) {
        try {
            return target == null ? null : target.tracer();
        } catch (Throwable t) {
            return null;
        }
    }

    private static String safeUri(HttpServletRequest request) {
        try {
            String uri = request.getRequestURI();
            return uri == null || uri.isEmpty() ? null : uri;
        } catch (Throwable t) {
            return null;
        }
    }

    private static boolean isAsyncStarted(HttpServletRequest request) {
        try {
            return request.isAsyncStarted();
        } catch (Throwable t) {
            return false;
        }
    }

    private static DispatcherType dispatcherType(HttpServletRequest request) {
        try {
            return request.getDispatcherType();
        } catch (Throwable t) {
            return null;
        }
    }

    private static ClassLoader classLoader() {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        return loader != null ? loader : GologFilter.class.getClassLoader();
    }

    /**
     * Sets the span end attributes and reports the span exactly once, either on
     * the filter thread (synchronous request) or from an
     * {@link AsyncListener} (asynchronous request).
     */
    private final class Finisher {

        private final Span span;
        private final HttpServletRequest request;
        private final HttpServletResponse response;
        private final String uri;
        private final AtomicBoolean done = new AtomicBoolean();

        Finisher(Span span, HttpServletRequest request, HttpServletResponse response, String uri) {
            this.span = span;
            this.request = request;
            this.response = response;
            this.uri = uri;
        }

        void finish(Throwable failure, boolean forceError) {
            if (!done.compareAndSet(false, true)) {
                return;
            }
            String route = null;
            try {
                // Spring MVC only knows the handler pattern after the chain ran:
                // rename the span from the provisional raw URI to the route
                // template so span names stay low cardinality.
                route = finalRoute();
                span.updateName(spanName(request, route));
            } catch (Throwable ignored) {
                // Renaming must never affect the response.
            }
            try {
                set("http.method", request.getMethod());
                set("http.target", uri);
                if (route != null) {
                    set("http.route", route);
                }
                int status = status();
                set("http.status_code", Integer.valueOf(status));
                if (failure != null) {
                    // recordException also sets the status to ERROR and keeps the
                    // status message; a following setStatus would clear it.
                    span.recordException(failure);
                } else if (forceError || status >= 500) {
                    span.setStatus(SpanStatus.ERROR);
                }
                // SERVER spans carry the kind on the wire already; setting it
                // again is harmless and documents the intent for readers.
                if (span.kind() != SpanKind.SERVER) {
                    span.setAttribute("golog.kind", span.kind().name());
                }
            } catch (Throwable ignored) {
                // Attribute collection must never affect the response.
            }
            try {
                span.end();
            } catch (Throwable ignored) {
                // Reporting must never affect the response.
            }
        }

        /**
         * The route for {@code http.route}: Spring MVC's best matching handler
         * pattern when the dispatch already set it (it only exists after the
         * chain ran), otherwise the configured {@link RouteNamer}/raw URI.
         */
        private String finalRoute() {
            try {
                Object pattern = request.getAttribute(ATTR_BEST_MATCHING_PATTERN);
                if (pattern != null && !pattern.toString().trim().isEmpty()) {
                    return pattern.toString().trim();
                }
            } catch (Throwable ignored) {
                // fall through
            }
            return route(request, uri);
        }

        void finishAfterAsync(HttpServletRequest httpRequest) {
            AsyncContext asyncContext;
            try {
                asyncContext = httpRequest.getAsyncContext();
            } catch (Throwable t) {
                asyncContext = null;
            }
            if (asyncContext == null) {
                finish(null, false);
                return;
            }
            AsyncListener listener = new AsyncListener() {
                @Override
                public void onComplete(AsyncEvent event) {
                    finish(null, false);
                }

                @Override
                public void onTimeout(AsyncEvent event) {
                    finish(event.getThrowable(), true);
                }

                @Override
                public void onError(AsyncEvent event) {
                    finish(event.getThrowable(), true);
                }

                @Override
                public void onStartAsync(AsyncEvent event) {
                    // Re-register for a following dispatch/redispatch cycle.
                    try {
                        event.getAsyncContext().addListener(this);
                    } catch (Throwable ignored) {
                        finish(null, false);
                    }
                }
            };
            try {
                asyncContext.addListener(listener);
            } catch (IllegalStateException e) {
                // The asynchronous cycle already completed before we could
                // listen to it.
                finish(null, false);
            } catch (Throwable t) {
                finish(null, false);
            }
        }

        private void set(String key, Object value) {
            if (value != null) {
                span.setAttribute(key, value);
            }
        }

        private int status() {
            try {
                return response.getStatus();
            } catch (Throwable t) {
                return 0;
            }
        }
    }
}
