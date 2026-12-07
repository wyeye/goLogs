package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.Scope;
import cn.wyeye.golog.Span;
import cn.wyeye.golog.SpanKind;
import cn.wyeye.golog.Tracer;
import cn.wyeye.golog.spring.Traced;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;

import java.lang.reflect.Method;
import java.util.concurrent.CompletableFuture;

/**
 * Aspect that turns {@link Traced} methods into goLogs spans
 * (docs/sdk-design.md §3).
 *
 * <ul>
 *   <li>the span name is {@code name}, then {@code value}, then
 *       {@code SimpleClassName.methodName};</li>
 *   <li>the span kind comes from {@link Traced#kind()} and the span is a child
 *       of the current context (a new root when there is none);</li>
 *   <li>the span is current while the method runs, so logs carry its ids;</li>
 *   <li>exceptions mark the span ERROR ({@code error.type}/{@code error.message})
 *       and are re-thrown unchanged;</li>
 *   <li>a {@link CompletableFuture} result keeps the span open until the future
 *       completes; other asynchronous result types end the span when the method
 *       returns.</li>
 * </ul>
 *
 * <p>Requires AspectJ auto-proxying; the starter only registers this aspect when
 * {@code org.aspectj.lang.annotation.Aspect} is on the classpath (add
 * {@code spring-boot-starter-aop}).</p>
 */
@Aspect
public class TracedAspect {

    private final Golog client;

    public TracedAspect(Golog client) {
        this.client = client;
    }

    /** Wraps {@link Traced} methods (method or class level) in a span. */
    @Around("@annotation(cn.wyeye.golog.spring.Traced) || @within(cn.wyeye.golog.spring.Traced)")
    public Object around(ProceedingJoinPoint joinPoint) throws Throwable {
        Traced traced = annotation(joinPoint);
        Tracer tracer = tracer();
        if (traced == null || tracer == null) {
            return joinPoint.proceed();
        }
        Span span;
        try {
            span = tracer.startSpan(name(joinPoint, traced), kind(traced));
        } catch (Throwable t) {
            return joinPoint.proceed();
        }
        if (span == null) {
            return joinPoint.proceed();
        }
        Scope scope = null;
        boolean deferred = false;
        try {
            try {
                scope = span.makeCurrent();
            } catch (Throwable ignored) {
                // best effort
            }
            Object result = joinPoint.proceed();
            if (result instanceof CompletableFuture) {
                deferred = true;
                ((CompletableFuture<?>) result).whenComplete((value, error) -> finish(span, error));
            }
            return result;
        } catch (Throwable error) {
            record(span, error);
            throw error;
        } finally {
            if (scope != null) {
                try {
                    scope.close();
                } catch (Throwable ignored) {
                    // ignore
                }
            }
            if (!deferred) {
                end(span);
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

    private static void finish(Span span, Throwable error) {
        if (error != null) {
            record(span, error);
        }
        end(span);
    }

    private static void record(Span span, Throwable error) {
        try {
            span.recordException(error);
        } catch (Throwable ignored) {
            // ignore
        }
    }

    private static void end(Span span) {
        try {
            span.end();
        } catch (Throwable ignored) {
            // Reporting must never affect the method.
        }
    }

    /** The method- or class-level annotation of the join point, or {@code null}. */
    private static Traced annotation(ProceedingJoinPoint joinPoint) {
        try {
            MethodSignature signature = joinPoint.getSignature() instanceof MethodSignature
                    ? (MethodSignature) joinPoint.getSignature()
                    : null;
            if (signature != null) {
                Method method = signature.getMethod();
                Traced traced = method == null ? null : method.getAnnotation(Traced.class);
                if (traced != null) {
                    return traced;
                }
                Class<?> declaring = signature.getDeclaringType();
                if (declaring != null) {
                    traced = declaring.getAnnotation(Traced.class);
                    if (traced != null) {
                        return traced;
                    }
                }
            }
            Object target = joinPoint.getTarget();
            return target == null ? null : target.getClass().getAnnotation(Traced.class);
        } catch (Throwable t) {
            return null;
        }
    }

    /** The span name of a join point. */
    static String name(ProceedingJoinPoint joinPoint, Traced traced) {
        if (traced != null) {
            if (traced.name() != null && !traced.name().trim().isEmpty()) {
                return traced.name().trim();
            }
            if (traced.value() != null && !traced.value().trim().isEmpty()) {
                return traced.value().trim();
            }
        }
        try {
            MethodSignature signature = (MethodSignature) joinPoint.getSignature();
            Class<?> declaring = signature.getDeclaringType();
            String type = declaring == null ? "Traced" : declaring.getSimpleName();
            return type + "." + signature.getName();
        } catch (Throwable t) {
            return "Traced";
        }
    }

    /** The kind of a join point (never {@code null}). */
    static SpanKind kind(Traced traced) {
        return traced == null || traced.kind() == null ? SpanKind.INTERNAL : traced.kind();
    }
}
